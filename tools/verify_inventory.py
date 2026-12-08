#!/usr/bin/env python3
"""Inventory acceptance: offline regression plus the fixed online narrative.

Runs the full offline suite (``unittest discover``) and then executes the exact
fixed inventory scenario once as a warmup and three times as formal rounds in
independent directories, over the same transport detection as
``tools/verify_baseline.py`` (TCP when loopback bind is allowed, otherwise the
socket-pair fixture).  Each formal round judges progress by the strict ordering
of the page/apply/query success responses versus the compaction resume signal.

The last stdout line is a JSON report whose ``kind`` is
``systems-inventory-v1``.
"""
import json
import os
from pathlib import Path
import platform
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.harness import PYTHON  # noqa: E402
from tools.inventory_scenario import run_fixed_narrative  # noqa: E402


def read_limit(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def transport():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
    except OSError as exc:
        if exc.errno not in (1, 13):  # EPERM / EACCES
            raise
        return 'socketpair', str(exc)
    return 'tcp', None


def run_command(command, timeout, env):
    started = time.monotonic()
    with subprocess.Popen(command, cwd=ROOT, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        stdout, stderr = process.communicate(timeout=timeout)
    return dict(command=command, exit_status=process.returncode,
                seconds=time.monotonic() - started,
                stdout=stdout.decode(errors='replace'),
                stderr=stderr.decode(errors='replace'))


def main():
    os.chdir(ROOT)
    outcome = 1
    report = dict(kind='systems-inventory-v1',
                  command=['python3', '-B', 'tools/verify_inventory.py'],
                  rounds=[], checks=[])
    with tempfile.TemporaryDirectory(prefix='mvr-inventory-') as tmp_name:
        tmp = Path(tmp_name)
        try:
            mode, denied = transport()
            report['environment'] = dict(
                machine=platform.node(), platform=sys.platform, python=platform.python_version(),
                transport=mode, tcp_probe_error=denied,
                limits=dict(cpu_max=read_limit('cpu.max'), memory_max=read_limit('memory.max'),
                            pids_max=read_limit('pids.max')))
            env = dict(os.environ, MVR_VERIFY_TRANSPORT=mode, MVR_TEST_TMP=str(tmp),
                       PYTHONPYCACHEPREFIX=str(tmp / 'bytecode'))

            compile_result = run_command(
                [PYTHON, '-B', '-m', 'compileall', '-q', 'metric_vector_runs', 'tests', 'tools'],
                30, env)
            report['compile'] = {k: compile_result[k] for k in ('exit_status', 'seconds')}
            assert compile_result['exit_status'] == 0, compile_result['stderr']

            offline = run_command([PYTHON, '-B', '-m', 'unittest', 'discover', '-v'], 180, env)
            report['offline'] = {k: offline[k] for k in
                                 ('exit_status', 'seconds', 'stdout', 'stderr')}
            assert offline['exit_status'] == 0, 'offline regression suite failed'
            ran_match = re.search(r'^Ran (\d+) tests', offline['stdout'] + offline['stderr'],
                                  re.MULTILINE)
            ran_count = int(ran_match.group(1)) if ran_match else 'unknown'
            report['checks'].append(f'full offline unittest discovery ({ran_count} tests) passed')

            for index in range(4):
                round_dir = tmp / f'round-{index}'
                evidence = run_fixed_narrative(round_dir, label=f'round-{index}')
                assert evidence['passed'], evidence
                assert evidence['ordering_ok'], evidence['ordering']
                summary = dict(
                    round=index, warmup=index == 0,
                    elapsed_seconds=evidence['elapsed_seconds'],
                    peak_rss_kib=evidence['peak_rss_kib'],
                    inventory_id=evidence['inventory_id'],
                    checks=len(evidence['checks']),
                    ordering=evidence['ordering'],
                    page_first=[[r['id'], r['revision']]
                                for r in evidence['pages']['first']],
                    page_restart_2=[[r['id'], r['revision']]
                                    for r in evidence['pages']['restart_after_2']],
                    page_restart_4=[[r['id'], r['revision']]
                                    for r in evidence['pages']['restart_after_4']],
                    page_reread=[[r['id'], r['revision']]
                                 for r in evidence['pages']['reread_first']])
                report['rounds'].append(summary)
                print(json.dumps(dict(inventory_round=summary, warmup=index == 0)), flush=True)

            formal = report['rounds'][1:]
            assert len(formal) == 3
            for row in formal:
                assert row['ordering']['page_before_resume']
                assert row['ordering']['apply_before_resume']
                assert row['ordering']['knn_before_resume']
                assert row['page_first'] == [[1, 6], [2, 3]], row['page_first']
                assert row['page_restart_2'] == [[3, 4], [4, 7]], row['page_restart_2']
                assert row['page_restart_4'] == [[5, 8]], row['page_restart_4']
                assert row['page_reread'] == [[1, 6], [2, 3]], row['page_reread']
            report['checks'].append('one warmup and three formal fixed-narrative rounds passed '
                                    'with all responses before resume and restart continuation')
            outcome = 0
        except Exception:
            report['failure'] = traceback.format_exc()
        finally:
            report['outcome'] = outcome
            print(json.dumps(report, ensure_ascii=True, allow_nan=False,
                             separators=(',', ':')), flush=True)
    return outcome


def _alarm_handler(signum, frame):
    raise TimeoutError('inventory verify total deadline exceeded')


if __name__ == '__main__':
    signal.signal(signal.SIGALRM, _alarm_handler)
    signal.alarm(420)
    sys.exit(main())
