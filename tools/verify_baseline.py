#!/usr/bin/env python3
"""Compile offline, verify real recovery, and emit a measured systems baseline."""
import ast
import base64
from contextlib import redirect_stdout, redirect_stderr
import errno
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import platform
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import metric_vector_runs
from tools.harness import PYTHON
from tools.workload import SEED, fixed_input, run_round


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
        if exc.errno not in (errno.EPERM, errno.EACCES):
            raise
        return 'socketpair', str(exc)
    return 'tcp', None


def run_command(command, timeout, logs, env):
    entry = {'command': command}
    logs.append(entry)
    with subprocess.Popen(command, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except BaseException:
            # A timed-out test may own services of its own. Reap the test and stop its group.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = process.communicate(timeout=5)
            entry.update(stdout=stdout.decode(errors='replace'), stderr=stderr.decode(errors='replace'),
                         exit_status=process.returncode, interrupted=True)
            raise
    entry.update(stdout=stdout.decode(errors='replace'), stderr=stderr.decode(errors='replace'),
                 exit_status=process.returncode)
    if process.returncode:
        raise RuntimeError(f'command exited {process.returncode}: {command}')


def deadline(*args):
    raise TimeoutError('baseline total deadline exceeded')


def main():
    os.chdir(ROOT)
    signal.signal(signal.SIGALRM, deadline)
    signal.alarm(510)
    commands = []
    rounds = []
    checks = []
    measurements = []
    report = dict(kind='systems-baseline-v1', command=['python3', '-B', 'tools/verify_baseline.py'],
                  checks=checks, measurements=measurements, commands=commands, rounds=rounds)
    logs = io.StringIO()
    outcome = 1
    with tempfile.TemporaryDirectory(prefix='mvr-baseline-') as tmp:
        path = Path(tmp)
        try:
            module = Path(metric_vector_runs.__file__).resolve()
            assert module.is_relative_to(ROOT), module
            mode, denied = transport()
            report['environment'] = dict(role='execution environment; distinct from target Mac Runner',
                                         machine=platform.node(), architecture=platform.machine(),
                                         process_platform=sys.platform, kernel=platform.release(),
                                         host_platform='unknown', image='unknown', image_digest='unknown',
                                         target_runtime_execution='unknown', python=platform.python_version(),
                                         module=str(module), transport=mode, tcp_probe_error=denied,
                                         limits=dict(cpu_max=read_limit('cpu.max'), memory_max=read_limit('memory.max'),
                                                     pids_max=read_limit('pids.max')),
                                         external_network='required disabled by runner; no external access attempted')
            source_files = [ROOT / 'README.md']
            for package in ('metric_vector_runs', 'tests', 'tools'):
                source_files.extend(sorted((ROOT / package).glob('*.py')))
            report['source_sha256'] = {str(file.relative_to(ROOT)): hashlib.sha256(file.read_bytes()).hexdigest()
                                       for file in source_files}
            for file in source_files:
                if file.suffix == '.py':
                    ast.parse(file.read_text(encoding='utf-8'), filename=str(file), feature_version=(3, 11))
            inputs = fixed_input()
            normalized = json.dumps(inputs, ensure_ascii=True, sort_keys=True, separators=(',', ':')).encode()
            (path / 'input.json').write_bytes(normalized)
            report['workload'] = dict(records=96, record_unit='durable batches per round', concurrency=3,
                                      warmup=1, repetitions=3, seed=SEED, preload_vectors=2048,
                                      input_sha256=hashlib.sha256(normalized).hexdigest(), plan=inputs['plan'])
            report['input_gzip_base64'] = base64.b64encode(gzip.compress(normalized, mtime=0)).decode()
            os.environ['MVR_VERIFY_TRANSPORT'] = mode
            env = dict(os.environ, MVR_TEST_TMP=str(path), PYTHONPYCACHEPREFIX=str(path / 'bytecode'))
            run_command([PYTHON, '-B', '-m', 'compileall', '-q', 'metric_vector_runs', 'tests', 'tools'],
                        20, commands, env)
            assert any((path / 'bytecode').rglob('segment.*.pyc')), 'compiled module artifact missing'
            checks.append(dict(name='offline source compilation, Python 3.11 syntax and local module resolution', passed=True))
            run_command([PYTHON, '-B', '-m', 'unittest', 'discover', '-v'], 65, commands, env)
            checks.extend(dict(name=name, passed=True) for name in (
                'normal queries, deterministic ties and real disk block pruning agree with oracle',
                'concurrent compaction preserves old and new views and reclaims released files',
                'invalid input, capacity and expiry preserve atomicity and explicit view semantics',
                'corrupt manifest, truncated and malformed segments refuse startup and preserve evidence',
                'SIGKILL at both apply and compaction boundaries recovers the exact committed manifest'))
            with redirect_stdout(logs), redirect_stderr(logs):
                for index in range(4):
                    round_data = run_round(path / f'round-{index}', inputs)
                    round_data.update(round=index, warmup=index == 0)
                    rounds.append(round_data)
            assert len(rounds) == 4 and all(len(row['planned_compactions']) == 6 for row in rounds)
            checks.append(dict(name='three independent concurrent clients: all 24 waves overlap and all 192 queries per round match oracle', passed=True))
            formal = rounds[1:]
            for name, unit, aggregate in [('throughput', 'batches/s', statistics.median),
                                          ('latency', 'ms', statistics.median), ('peak_rss', 'KiB', max)]:
                value = aggregate(row[name] for row in formal)
                assert math.isfinite(value) and value > 0
                measurements.append(dict(name=name, value=value, unit=unit))
            report['measurement_scope'] = dict(
                throughput='median of durable batches per mixed-phase wall-clock second for three formal runs',
                latency='median of nearest-rank p95 request-to-complete-response latency across formal runs',
                peak_rss='max across three formal service PIDs; each PID uniquely reaped by direct controller wait4; Linux KiB, Darwin bytes divided by 1024')
            assert all(hashlib.sha256(file.read_bytes()).hexdigest() ==
                       report['source_sha256'][str(file.relative_to(ROOT))] for file in source_files)
            chunked_base = path / 'chunked'
            run_command([PYTHON, '-B', 'tools/verify_chunked.py', 'all',
                         '--base', str(chunked_base)], 300, commands, env)
            chunked_report = json.loads((chunked_base / 'chunked-report.json').read_text())
            assert chunked_report.get('kind') == 'chunked-verification-v1' and chunked_report.get('ok'), \
                chunked_report.get('drill_failure') or chunked_report.get('kill_cases')
            report['chunked'] = dict(
                kind=chunked_report['kind'], ok=chunked_report['ok'],
                drill_summary=chunked_report.get('drill_summary'),
                drill_rounds=[dict(round=r['round'], warmup=r['warmup'],
                                   ordering_ok=r['ordering_ok'],
                                   advances=r['advances'], peak_rss_kib=r['peak_rss_kib'])
                              for r in chunked_report.get('drill_rounds', [])],
                kill_cases=[dict(case=c.get('case'), ok=c.get('ok'),
                                 recovered=c.get('recovered'),
                                 continuation=c.get('continuation'),
                                 final=c.get('final_restart'))
                            for c in chunked_report.get('kill_cases', [])])
            checks.append(dict(name='chunked resumable compaction: one warmup + three formal drills '
                                    'and four SIGKILL boundaries (0/72/144) pass', passed=True))
            outcome = 0
        except Exception:
            error = traceback.format_exc()
            report['failure'] = error
            checks.append(dict(name='baseline completed', passed=False))
        finally:
            signal.alarm(0)
            report['round_process_logs'] = logs.getvalue()
            # Log exact stdout/stderr in the report, including when any assertion fails.
            print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')), flush=True)
    return outcome


if __name__ == '__main__':
    sys.exit(main())
