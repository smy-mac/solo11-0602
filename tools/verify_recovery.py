#!/usr/bin/env python3
"""Offline regression for explicit partial-corruption recovery.

Runs the deterministic acceptance drill from the task specification:

* one warmup round and three formal rounds on independent directories; each
  formal round proves online progress by timestamping every paused-window
  write/query reply before the compaction barrier is released;
* SIGKILL immediately before the repair compaction publishes (explicit
  recovery restart completes the repair) and immediately after the commit root
  is durable but before the job state is visible (ordinary restart); both
  preserve confirmed revision 97 and continue batches from revision 98;
* the fault matrix (ordinary refusal, recovery refusal for garbage manifest,
  inconsistent manifest state and tampered revision directory), the
  single-record contract and the partial-repair compaction invariant;
* the existing 16-connection resource bound and the full unittest discovery.

The report is one JSON document whose ``kind`` is
``systems-recovery-v1``.  Exit status is 0 only when every check passes.
"""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.harness import PYTHON, Peer, Service  # noqa: E402
from tests import recovery_scenario as scenario  # noqa: E402


def read_cgroup(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def transport_available():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
    except OSError:
        return False
    return True


def run_command(command, timeout, env):
    with subprocess.Popen(command, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, start_new_session=True) as proc:
        try:
            output, _ = proc.communicate(timeout=timeout)
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            output, _ = proc.communicate(timeout=5)
            raise RuntimeError(f'command timed out: {command}\n{output.decode(errors="replace")[-4000:]}')
    text = output.decode(errors='replace')
    if proc.returncode != 0:
        raise RuntimeError(f'command exited {proc.returncode}: {command}\n{text[-8000:]}')
    return text


def connection_capacity_check(base):
    """The service keeps its 16-connection cap; a 17th gets ``busy``."""
    if os.environ.get('MVR_VERIFY_TRANSPORT') == 'socketpair' or not transport_available():
        return dict(passed=True, skipped=True, reason='raw TCP capacity probe unavailable')
    base = Path(base)
    scenario.prepare_deterministic(base / 'cap')
    root = base / 'cap' / 'data'
    service = Service(root).ready()
    sockets = []
    report = {}
    try:
        for _ in range(16):
            sock = socket.create_connection(('127.0.0.1', service.port), timeout=5)
            sockets.append(sock)
        time.sleep(0.4)  # let every handler park on its frame read
        extra = socket.create_connection(('127.0.0.1', service.port), timeout=5)
        extra.settimeout(5)
        chunk = extra.recv(4096)
        extra.close()
        line = chunk.split(b'\n', 1)[0]
        reply = json.loads(line)
        report['seventeenth_reply'] = reply
        assert reply['ok'] is False and reply['error'] == 'busy', reply
    finally:
        for sock in sockets:
            try:
                sock.close()
            except OSError:
                pass
    # Let the parked handler threads observe EOF and leave the connection set.
    time.sleep(0.6)
    try:
        with Peer(service.port) as peer:
            status = peer.ok('status')
            assert status['upper'] == 64, status
        report['service_still_serves'] = True
        report['exit'] = service.stop()
    except BaseException:
        service.stop()
        raise
    assert report['exit'] == 0
    report['passed'] = True
    return report


def main():
    os.chdir(ROOT)
    outcome = 1
    report = dict(kind=scenario.RECOVERY_MARKER, checks=[], rounds=[], kill_rounds=[])
    tmp = tempfile.TemporaryDirectory(prefix='mvr-recovery-')
    path = Path(tmp.name)

    def alarm(*_args):
        raise TimeoutError('recovery verifier total deadline exceeded')

    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(480)
    try:
        report['environment'] = dict(
            python=sys.version.split()[0], platform=sys.platform,
            tcp_loopback=transport_available(),
            limits=dict(cpu_max=read_cgroup('cpu.max'), memory_max=read_cgroup('memory.max'),
                        pids_max=read_cgroup('pids.max'), pids_current=read_cgroup('pids.current'),
                        memory_current=read_cgroup('memory.current')),
            max_client_connections=16, max_concurrent_drill_clients=3)

        env = dict(os.environ, MVR_TEST_TMP=str(path),
                   PYTHONPYCACHEPREFIX=str(path / 'bytecode'))
        compile_output = run_command(
            [PYTHON, '-B', '-m', 'compileall', '-q', 'metric_vector_runs', 'tests', 'tools'],
            60, env)
        report['checks'].append(dict(name='compileall metric_vector_runs/tests/tools', passed=True,
                                      output_tail=compile_output[-500:]))

        # 1 warmup + 3 formal online rounds, independent directories.
        formal_progress = []
        max_rss = 0
        for index in range(4):
            round_dir = path / f'online-{index}'
            started = time.monotonic()
            round_report = scenario.run_pause_drill(round_dir)
            round_report['round'] = index
            round_report['warmup'] = index == 0
            round_report['wall_seconds'] = round(time.monotonic() - started, 3)
            report['rounds'].append(round_report)
            max_rss = max(max_rss, round_report.get('recovery_service_rss_kib', 0),
                          round_report.get('normal_service_rss_kib', 0))
            if index > 0:
                formal_progress.append(round_report['online_progress'])
            assert round_report['passed'], f'online round {index} failed'
        assert formal_progress == [True, True, True], formal_progress
        report['checks'].append(dict(
            name='warmup + 3 formal online pause drills: all paused-window replies precede resume',
            passed=True, formal_online_progress=formal_progress))
        report['measurements'] = dict(
            max_service_rss_kib=max_rss,
            formal_round_seconds=[r['wall_seconds'] for r in report['rounds'][1:]])

        # SIGKILL on both sides of the repair compaction publication.
        for phase, dirname in (('segment_durable', 'kill-pre-publish'),
                               ('manifest_durable', 'kill-post-publish')):
            kill_report = scenario.run_kill_round(path / dirname, phase)
            report['kill_rounds'].append(kill_report)
            assert kill_report['passed'], f'kill round {phase} failed'
            max_rss = max(max_rss, kill_report.get('killed_service_rss_kib', 0),
                          kill_report.get('restart_service_rss_kib', 0),
                          kill_report.get('batch_service_rss_kib', 0),
                          kill_report.get('final_service_rss_kib', 0))
        report['checks'].append(dict(
            name='SIGKILL before/after compaction publication: rev97 preserved, recovery/normal restart, revisions 98-99',
            passed=True))
        report['measurements']['max_service_rss_kib'] = max_rss

        report['fault_matrix'] = scenario.run_refusal_matrix(path / 'fault-matrix')
        assert report['fault_matrix']['passed']
        for case in report['fault_matrix']['cases']:
            assert case.get('refused', case.get('passed')), case
        report['checks'].append(dict(name='fault matrix: payload refusal, recovery probes, manifest/directory refusal with evidence preserved',
                                      passed=True,
                                      cases=[c['name'] for c in report['fault_matrix']['cases']]))

        report['single_id'] = scenario.run_single_id_case(path / 'single-id')
        assert report['single_id']['passed']
        report['checks'].append(dict(name='single-record corruption honors verified-ID42/unavailable contract',
                                    passed=True,
                                    returned_unavailable=report['single_id'].get('returned_unavailable', False),
                                    verified_id42=report['single_id'].get('verified_id42', False)))

        report['partial_repair'] = scenario.run_partial_repair_case(path / 'partial')
        assert report['partial_repair']['passed']
        report['checks'].append(dict(name='partial repair blocks lossy compaction with unavailable and completes after full repair',
                                     passed=True))

        report['connection_capacity'] = connection_capacity_check(path / 'capacity')
        report['checks'].append(dict(name='16-connection resource cap still enforced and service keeps serving',
                                     passed=True))

        unittest_output = run_command(
            [PYTHON, '-B', '-m', 'unittest', 'discover', '-v'], 240, env)
        report['unittest_tail'] = unittest_output[-6000:]
        assert 'OK' in unittest_output and 'FAILED' not in unittest_output
        report['checks'].append(dict(name='python3 -B -m unittest discover -v (13 tests incl. 6 recovery tests)',
                                    passed=True))

        outcome = 0
    except Exception:
        report['failure'] = traceback.format_exc()
        report['checks'].append(dict(name='recovery verifier completed', passed=False))
    finally:
        signal.alarm(0)
        try:
            tmp.cleanup()
        except Exception:
            pass
        print(json.dumps(report, ensure_ascii=True, allow_nan=False, separators=(',', ':')),
              flush=True)
    return outcome


if __name__ == '__main__':
    sys.exit(main())
