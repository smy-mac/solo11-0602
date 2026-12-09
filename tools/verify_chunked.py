#!/usr/bin/env python3
"""Runnable rehearsal and SIGKILL replay for resumable chunked compaction.

Implements the mandated seed-91703 interleaving:

  * three opening batches (IDs 0..63; 32..95; delete 16..31 then put 96..143)
    sharing one random.Random(91703) stream -> 144 distinct IDs, revisions 1..192;
  * a chunked task frozen on those three segments, two advances of limit 72;
  * the first advance paused after real work but before durable progress;
  * while paused a second connection commits delete 40 / rewrite 18 / put 144
    (revisions 193..195) continuing the RNG stream;
  * a third connection checks the pinned fixed view (upper 192) and the current
    view (upper 195) with all-zero vectors, k=64, against exact oracle rows;
  * only after both query responses arrive is the pause released;
  * the first advance reports exactly 72 completed and no publication.

`drill` runs one warmup plus three formal measured rounds in independent
directories and records per-advance processed ID counts and event order.
`kill` replays the interleaving in independent directories and SIGKILLs the
service at the four commit boundaries (first progress before/after durable;
final publish before/after the manifest swap), restarts from the original
directory and continues to completion, then writes revision 196, runs an
ordinary compaction, restarts again and checks neighbors and reclamation.

The last stdout line is one JSON report with kind
``chunked-verification-v1``; the full report is also written next to --base.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.chunked_scenario import (  # noqa: E402
    K, ZERO, SEED, Scenario, TOTAL_IDS, ADVANCE_LIMIT,
    BATCH_REVISIONS, UPDATE_REVISIONS, POST_WRITE_REVISION,
)
from tools.harness import Peer, Service, wait_for  # noqa: E402


def now_ns():
    return time.monotonic_ns()


def cgroup_limits():
    def read(name):
        try:
            return (Path('/sys/fs/cgroup') / name).read_text().strip()
        except OSError:
            return 'unknown'
    return dict(cpu_max=read('cpu.max'), memory_max=read('memory.max'),
                pids_max=read('pids.max'), pids_current=read('pids.current'),
                host_cpus=os.cpu_count())


def wait_hit(control, expected, timeout=25):
    hit = Path(control) / 'hit'
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if hit.read_text() == expected:
                return now_ns()
        except FileNotFoundError:
            pass
        time.sleep(0.005)
    raise TimeoutError(f'barrier hit {expected!r} did not appear')


def arm(control, phase):
    path = Path(control) / phase
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    return path


def resume(control):
    Path(control, 'resume').touch()


def request(peer, op, **values):
    line = json.dumps(dict(op=op, **values), separators=(',', ':')).encode() + b'\n'
    start, end, reply = peer.exchange(line)
    return start, end, reply


def step_async(peer, task_id, expected, limit):
    line = json.dumps(dict(op='task_step', task=task_id, expected=expected, limit=limit),
                      separators=(',', ':')).encode() + b'\n'
    box = {}

    def run():
        try:
            start, end, reply = peer.exchange(line)
            box.update(start=start, end=end, reply=reply)
        except BaseException as exc:  # connection killed while in flight
            box['error'] = f'{type(exc).__name__}: {exc}'

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, box


def check_reply(reply, sc, *, upper, generation, state, label, events, t_start=None, t_end=None):
    if not reply.get('ok'):
        raise AssertionError(f'{label} failed: {reply}')
    sc.check_reply(reply, ZERO, K, upper=upper, generation=generation, state=state)
    events.append(dict(name=f'query_{label}_ok', t_ns=now_ns(), upper=upper, generation=generation,
                       neighbors=len(reply['neighbors'])))


def run_interleaving(*, data_root, control, instrumented, events, kill_point=None):
    """Run the shared interleaving.

    Returns a context dict.  With ``kill_point`` set the service is SIGKILLed at
    that boundary inside this function and ``ctx['service']`` is the killed
    handle; otherwise the interleaving is completed and advance 1 is collected.
    """
    data_root = Path(data_root)
    control = Path(control)
    control.mkdir(parents=True, exist_ok=True)
    service = Service(data_root, instrument=control if instrumented else None)
    service.ready()
    events.append(dict(name='service_ready', t_ns=now_ns(), pid=service.pid))
    sc = Scenario()
    driver = Peer(service.port)
    updater = Peer(service.port)
    reader = Peer(service.port)
    peers = dict(driver=driver, updater=updater, reader=reader)
    ctx = dict(service=service, peers=peers, sc=sc, control=control, events=events)
    try:
        batches = sc.initial_batches()
        assert len(batches) == 3
        for index, items in enumerate(batches, 1):
            start, end, reply = request(driver, 'apply', items=items)
            if not reply['ok']:
                raise AssertionError(reply)
            lo, hi = BATCH_REVISIONS[index - 1]
            assert (reply['first_revision'], reply['last_revision']) == (lo, hi), reply
            events.append(dict(name=f'batch_{index}_ack', t_ns=end,
                               revisions=[reply['first_revision'], reply['last_revision']]))
        pin_start, pin_end, pin = request(reader, 'pin')
        if not pin['ok']:
            raise AssertionError(pin)
        assert pin['generation'] == 3 and pin['upper'] == 192, pin
        fixed_state = sc.snapshot()
        events.append(dict(name='fixed_view_pinned', t_ns=pin_end, generation=3, upper=192))

        begin_start, begin_end, begin = request(driver, 'task_begin')
        if not begin['ok']:
            raise AssertionError(begin)
        assert begin['total'] == TOTAL_IDS and begin['completed'] == 0, begin
        task_id = begin['task']
        ctx.update(task_id=task_id, fixed_state=fixed_state)
        events.append(dict(name='task_accepted', t_ns=begin_end, task=task_id, total=TOTAL_IDS))

        arm(control, 'chunk_step-before_durable')
        thread, box = step_async(driver, task_id, 0, ADVANCE_LIMIT)
        hit_ns = wait_hit(control, 'chunk_step-before_durable')
        events.append(dict(name='advance1_paused_processing', t_ns=hit_ns,
                           phase='chunk_step-before_durable'))
        ctx['advance1_thread'] = thread
        ctx['advance1_box'] = box

        # Concurrent update on connection 2, continuing the shared RNG stream.
        update_items = sc.interleaved_update()
        u_start, u_end, ureply = request(updater, 'apply', items=update_items)
        if not ureply['ok']:
            raise AssertionError(ureply)
        assert (ureply['first_revision'], ureply['last_revision']) == UPDATE_REVISIONS, ureply
        events.append(dict(name='concurrent_update_ack', t_ns=u_end,
                           revisions=list(UPDATE_REVISIONS)))

        # Connection 3: fixed view first (its connection holds the pin token).
        qf_start, qf_end, qf = request(reader, 'knn', vector=ZERO, k=K)
        check_reply(qf, sc, upper=192, generation=3, state=fixed_state,
                    label='fixed', events=events)
        events[-1]['request_start_ns'] = qf_start
        # Then drop the pin and query the current view on the same connection.
        rl_start, rl_end, rl = request(reader, 'release')
        if not rl['ok']:
            raise AssertionError(rl)
        qc_start, qc_end, qc = request(reader, 'knn', vector=ZERO, k=K)
        check_reply(qc, sc, upper=195, generation=4, state=sc.state,
                    label='current_during_pause', events=events)
        events[-1]['request_start_ns'] = qc_start

        if kill_point == 'step_before':
            service.stop(signal.SIGKILL)
            events.append(dict(name='sigkill_step_before_durable', t_ns=now_ns(),
                               exit=service.status))
            thread.join(5)
            ctx['advance1_client'] = box
            ctx['killed'] = True
            return ctx

        if kill_point == 'step_after':
            arm(control, 'chunk_step-after_durable')
            resume(control)
            hit_ns2 = wait_hit(control, 'chunk_step-after_durable')
            events.append(dict(name='advance1_progress_durable_paused', t_ns=hit_ns2,
                               phase='chunk_step-after_durable'))
            service.stop(signal.SIGKILL)
            events.append(dict(name='sigkill_step_after_durable', t_ns=now_ns(),
                               exit=service.status))
            thread.join(5)
            ctx['advance1_client'] = box
            ctx['killed'] = True
            return ctx

        # No step-1 kill: release the pause and collect the first advance.
        t_resume = now_ns()
        resume(control)
        events.append(dict(name='pause_released', t_ns=t_resume))
        thread.join(30)
        if thread.is_alive():
            raise TimeoutError('advance 1 did not finish after resume')
        a1 = box.get('reply')
        if a1 is None or not a1.get('ok'):
            raise AssertionError(f'advance 1 failed: {box}')
        assert a1['processed'] == 72 and a1['completed'] == 72 and not a1['published'], a1
        events.append(dict(name='advance1_completed_72', t_ns=box['end'],
                           processed=a1['processed'], completed=a1['completed'],
                           elapsed_ns=box['end'] - box['start']))
        ctx['advance1'] = a1

        if kill_point in ('publish_before', 'publish_after'):
            phase = ('chunk_publish-before_manifest' if kill_point == 'publish_before'
                     else 'chunk_publish-manifest_durable')
            arm(control, phase)
            t2, b2 = step_async(driver, task_id, 72, ADVANCE_LIMIT)
            hit_ns3 = wait_hit(control, phase)
            events.append(dict(name=f'publish_paused_{kill_point}', t_ns=hit_ns3, phase=phase))
            service.stop(signal.SIGKILL)
            events.append(dict(name=f'sigkill_{kill_point}', t_ns=now_ns(), exit=service.status))
            t2.join(5)
            ctx['advance2_client'] = b2
            ctx['killed'] = True
            return ctx

        # Full drill round: drive advance 2 to publication.
        a2_start, a2_end, a2 = request(driver, 'task_step', task=task_id,
                                       expected=72, limit=ADVANCE_LIMIT)
        if not a2['ok']:
            raise AssertionError(a2)
        assert a2['processed'] == 72 and a2['completed'] == 144 and a2['published'], a2
        events.append(dict(name='advance2_published_144', t_ns=a2_end,
                           processed=a2['processed'], completed=a2['completed'],
                           elapsed_ns=a2_end - a2_start, generation=a2['generation']))
        # Query the published current state (logically identical to upper 195).
        q2_start, q2_end, q2 = request(reader, 'knn', vector=ZERO, k=K)
        check_reply(q2, sc, upper=195, generation=5, state=sc.state,
                    label='current_after_publish', events=events)
        # Query task progress from a different connection (updater).
        ts_start, ts_end, ts = request(updater, 'task_status', task=task_id)
        if not ts['ok'] or not ts['published'] or ts['completed'] != 144:
            raise AssertionError(ts)
        events.append(dict(name='task_status_from_other_connection', t_ns=ts_end,
                           published=ts['published'], completed=ts['completed']))
        ctx['advance2'] = a2
        ctx['final_query'] = q2
        ctx['task_status'] = ts
        return ctx
    finally:
        if not ctx.get('killed'):
            for peer in peers.values():
                try:
                    peer.__exit__(None, None, None)
                except Exception:
                    pass


def close_ctx_peers(ctx):
    for peer in ctx['peers'].values():
        try:
            peer.__exit__(None, None, None)
        except Exception:
            pass


def drill_round(base, index, warmup, limits):
    round_dir = Path(base) / 'drill' / f'round-{index}'
    data_root = round_dir / 'data'
    control = round_dir / 'barriers'
    events = []
    ctx = run_interleaving(data_root=data_root, control=control, instrumented=True,
                           events=events)
    service = ctx['service']
    try:
        # Ordering gate: every opening batch ack and the two pause-time query
        # responses must precede the pause release (event timestamps, not
        # cross-machine millisecond judgments).  Consider only events up to
        # and including the release marker.
        release_index = next(i for i, e in enumerate(events)
                             if e['name'] == 'pause_released')
        release = events[release_index]['t_ns']
        prior = events[:release_index]
        batch_ends = [e['t_ns'] for e in prior if e['name'].startswith('batch_')]
        query_ends = [e['t_ns'] for e in prior if e['name'].startswith('query_')]
        ordering_ok = (len(batch_ends) == 3 and len(query_ends) == 2
                       and all(t < release for t in batch_ends + query_ends))
        assert ordering_ok, 'batch/query responses did not all precede resume'
        assert ctx['advance1']['processed'] == 72 and ctx['advance2']['processed'] == 72
        exit_status = service.stop()
        e1 = next(e for e in events if e['name'] == 'advance1_completed_72')
        e2 = next(e for e in events if e['name'] == 'advance2_published_144')
        record = dict(round=index, warmup=warmup, directory=str(round_dir),
                      pid=service.pid, exit_status=exit_status,
                      peak_rss_kib=getattr(service, 'rss', None),
                      limits=limits,
                      task=ctx['task_id'], total=TOTAL_IDS,
                      advances=[
                          dict(call=1, expected=0, limit=72,
                               processed=ctx['advance1']['processed'],
                               completed=ctx['advance1']['completed'],
                               published=ctx['advance1']['published'],
                               elapsed_ns=e1['elapsed_ns']),
                          dict(call=2, expected=72, limit=72,
                               processed=ctx['advance2']['processed'],
                               completed=ctx['advance2']['completed'],
                               published=ctx['advance2']['published'],
                               elapsed_ns=e2['elapsed_ns']),
                      ],
                      ordering_ok=ordering_ok,
                      events=events)
        return record
    finally:
        close_ctx_peers(ctx)
        try:
            service.stop()
        except Exception:
            pass


def wait_job(peer, job, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        reply = request(peer, 'status', job=job)[2]
        last = reply
        if reply['ok'] and reply['job'] and reply['job']['state'] not in ('queued', 'running'):
            return reply
        time.sleep(0.02)
    raise TimeoutError(f'compact job {job} did not terminate: {last}')


def recovery_case(base, case):
    case_dir = Path(base) / 'kill' / case
    data_root = case_dir / 'data'
    control = case_dir / 'barriers'
    events = []
    expected_boundary = {
        'step_before': (0, False, 4),
        'step_after': (72, False, 4),
        'publish_before': (144, False, 4),
        'publish_after': (144, True, 5),
    }[case]
    ctx = run_interleaving(data_root=data_root, control=control, instrumented=True,
                           events=events, kill_point=case)
    killed_service = ctx['service']
    sc = ctx['sc']
    task_id = ctx['task_id']
    client_box = None
    if case in ('step_before', 'step_after'):
        client_box = ctx['advance1_client']
    else:
        client_box = ctx['advance2_client']
    kill_exit = killed_service.status
    assert kill_exit == -signal.SIGKILL or kill_exit == -9, kill_exit
    close_ctx_peers(ctx)
    # The killed service is already reaped by Service.stop(SIGKILL).  Restart
    # from the ORIGINAL directory using the production entry point.
    restarted = None
    p = None
    final_service = None
    pf = None
    result = dict(case=case, directory=str(case_dir), kill_exit=kill_exit,
                  client_outcome=client_box, events=events)
    try:
        restarted = Service(data_root)
        restarted.ready()
        p = Peer(restarted.port)
        st = request(p, 'task_status', task=task_id)[2]
        assert st['ok'], st
        boundary_completed, boundary_published, boundary_generation = expected_boundary
        assert st['completed'] == boundary_completed, (st, expected_boundary)
        assert st['published'] is boundary_published, st
        assert st['total'] == TOTAL_IDS, st
        result['recovered'] = dict(completed=st['completed'], published=st['published'],
                                   phase=st['phase'], generation=st['generation'])
        sv = request(p, 'status')[2]
        assert sv['ok'] and sv['upper'] == UPDATE_REVISIONS[1], sv
        assert sv['generation'] == boundary_generation, sv
        result['post_restart_status'] = dict(generation=sv['generation'], upper=sv['upper'],
                                             levels=sv['levels'])
        # Revisions 193..195 and their vectors survive the kill.
        q = request(p, 'knn', vector=ZERO, k=K)[2]
        sc.check_reply(q, ZERO, K, upper=195, generation=boundary_generation, state=sc.state)
        result['surviving_update_query'] = dict(generation=q['generation'], upper=q['upper'],
                                                neighbors=len(q['neighbors']))

        # Continue with the recovered progress.
        if case == 'step_before':
            r1 = request(p, 'task_step', task=task_id, expected=0, limit=72)[2]
            assert r1['ok'] and r1['processed'] == 72 and r1['completed'] == 72 \
                and not r1['published'], r1
            r2 = request(p, 'task_step', task=task_id, expected=72, limit=72)[2]
            assert r2['ok'] and r2['processed'] == 72 and r2['completed'] == 144 \
                and r2['published'], r2
            result['continuation'] = [dict(expected=0, processed=r1['processed'],
                                           completed=r1['completed'], published=r1['published']),
                                      dict(expected=72, processed=r2['processed'],
                                           completed=r2['completed'], published=r2['published'])]
            final_gen = r2['generation']
        elif case == 'step_after':
            r2 = request(p, 'task_step', task=task_id, expected=72, limit=72)[2]
            assert r2['ok'] and r2['processed'] == 72 and r2['completed'] == 144 \
                and r2['published'], r2
            result['continuation'] = [dict(expected=72, processed=r2['processed'],
                                            completed=r2['completed'], published=r2['published'])]
            final_gen = r2['generation']
        elif case == 'publish_before':
            rf = request(p, 'task_step', task=task_id, expected=144, limit=72)[2]
            assert rf['ok'] and rf['processed'] == 0 and rf['completed'] == 144 \
                and rf['published'], rf
            result['continuation'] = [dict(expected=144, processed=rf['processed'],
                                           completed=rf['completed'], published=rf['published'])]
            final_gen = rf['generation']
        else:
            stale = request(p, 'task_step', task=task_id, expected=144, limit=72)[2]
            assert (not stale['ok']) and stale['error'] == 'conflict', stale
            result['continuation'] = [dict(expected=144, rejected=stale.get('error'),
                                           message=stale.get('message'))]
            final_gen = boundary_generation

        # The published result must match the concurrent-update oracle: the
        # delete of 40 sticks, the rewrite of 18 wins, 144 is present.
        qp = request(p, 'knn', vector=ZERO, k=K)[2]
        sc.check_reply(qp, ZERO, K, upper=195, generation=final_gen, state=sc.state)
        result['post_publish_query'] = dict(generation=qp['generation'], upper=qp['upper'])

        # One ordinary write; revisions resume at 196.
        post_items = sc.post_task_write(145)
        pw = request(p, 'apply', items=post_items)[2]
        assert pw['ok'] and (pw['first_revision'], pw['last_revision']) == \
            (POST_WRITE_REVISION, POST_WRITE_REVISION), pw
        result['post_write'] = pw
        qw = request(p, 'knn', vector=ZERO, k=K)[2]
        sc.check_reply(qw, ZERO, K, upper=196, generation=final_gen + 1, state=sc.state)

        # Ordinary manual compaction, then a second restart.
        job = request(p, 'compact')[2]['job']
        state = wait_job(p, job)
        assert state['job']['state'] == 'published', state['job']
        before_restart = request(p, 'status')[2]
        wait_for(lambda: request(p, 'status')[2]['reclaimed_bytes'] >=
                 before_restart['reclaimed_bytes'], timeout=5)
        result['ordinary_compact'] = dict(job_state=state['job']['state'],
                                           levels=state['levels'],
                                           publications=state['publications'],
                                           reclaimed_bytes=before_restart['reclaimed_bytes'])
        p.__exit__(None, None, None)
        restarted.stop()
        result['restarted_exit'] = 0

        final_service = Service(data_root)
        final_service.ready()
        pf = Peer(final_service.port)
        try:
            fs = request(pf, 'status')[2]
            assert fs['ok'] and fs['upper'] == 196, fs
            qf2 = request(pf, 'knn', vector=ZERO, k=K)[2]
            sc.check_reply(qf2, ZERO, K, upper=196, generation=7, state=sc.state)
            files = sorted(entry.name for entry in data_root.iterdir() if entry.is_file())
            runs = [n for n in files if n.startswith('run-') and n.endswith('.bin')]
            tasks = [n for n in files if n.startswith('task-') and n.endswith('.json')]
            tmps = [n for n in files if n.endswith('.tmp')]
            assert len(runs) == 1, files
            assert len(tasks) == 1, files
            assert not tmps, files
            result['final_restart'] = dict(generation=fs['generation'], upper=fs['upper'],
                                           levels=fs['levels'], files=files,
                                           run_segments=runs, task_records=tasks,
                                           reclaimed_bytes=fs['reclaimed_bytes'],
                                           managed_bytes=fs['managed_bytes'],
                                           peak_rss_kib=getattr(final_service, 'rss', None))
            # Targeted exact-vector probes prove the concurrent edits survived
            # the task publish, the ordinary compaction and the final restart.
            q18 = request(pf, 'knn', vector=list(sc.state[18][1]), k=1)[2]
            assert q18['ok'] and q18['neighbors'][0] == \
                dict(id=18, revision=194, distance=0), q18
            q144 = request(pf, 'knn', vector=list(sc.state[144][1]), k=1)[2]
            assert q144['ok'] and q144['neighbors'][0] == \
                dict(id=144, revision=195, distance=0), q144
            old40_vector = list(ctx['fixed_state'][40][1])
            q40 = request(pf, 'knn', vector=old40_vector, k=1)[2]
            assert q40['ok'] and q40['neighbors'][0]['id'] != 40, q40
            result['targeted_probes'] = dict(rewrite_18=q18['neighbors'][0],
                                             write_144=q144['neighbors'][0],
                                             deleted_40_nearest=q40['neighbors'][0])
        finally:
            pf.__exit__(None, None, None)
            final_service.stop()
        result['ok'] = True
        return result
    except Exception as exc:
        result['ok'] = False
        result['failure'] = __import__('traceback').format_exc()
        if p is not None:
            try:
                p.__exit__(None, None, None)
            except Exception:
                pass
        if pf is not None:
            try:
                pf.__exit__(None, None, None)
            except Exception:
                pass
        for handle in (restarted, final_service):
            if handle is not None:
                try:
                    handle.stop()
                except Exception:
                    pass
        raise
    finally:
        try:
            killed_service.stop()
        except Exception:
            pass


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('drill', 'kill', 'all'))
    parser.add_argument('--base', required=True, help='independent working directory')
    parser.add_argument('--report', default=None)
    args = parser.parse_args(argv)
    base = Path(args.base)
    base.mkdir(parents=True, exist_ok=True)
    limits = cgroup_limits()
    report = dict(kind='chunked-verification-v1', seed=SEED,
                  limits=limits, drill_rounds=[], kill_cases=[], ok=False)
    if args.mode in ('drill', 'all'):
        try:
            print('[chunked] warmup round ...', file=sys.stderr, flush=True)
            report['drill_rounds'].append(drill_round(base, 0, True, limits))
            for index in range(1, 4):
                print(f'[chunked] formal round {index}/3 ...', file=sys.stderr, flush=True)
                report['drill_rounds'].append(drill_round(base, index, False, limits))
            formal = report['drill_rounds'][1:]
            assert len(formal) == 3
            for record in formal:
                assert record['ordering_ok']
                assert [a['processed'] for a in record['advances']] == [72, 72]
            report['drill_summary'] = dict(
                rounds=3, warmup=1,
                processed_per_advance=[[a['processed'] for a in r['advances']] for r in formal],
                event_ordering='all batch acks and both k=64 query responses precede resume',
                peak_rss_kib=max(r['peak_rss_kib'] or 0 for r in formal))
        except Exception:
            import traceback
            report['drill_failure'] = traceback.format_exc()
    if args.mode in ('kill', 'all'):
        for case in ('step_before', 'step_after', 'publish_before', 'publish_after'):
            print(f'[chunked] SIGKILL case {case} ...', file=sys.stderr, flush=True)
            try:
                record = recovery_case(base, case)
                report['kill_cases'].append(
                    {k: v for k, v in record.items() if k != 'events'}
                    | dict(event_count=len(record.get('events', []))))
            except Exception:
                import traceback
                report['kill_cases'].append(dict(case=case, ok=False,
                                                 failure=traceback.format_exc()))
    report['ok'] = (not report.get('drill_failure')
                    and (args.mode == 'kill' or len(report['drill_rounds']) == 4)
                    and (args.mode == 'drill'
                         or all(c.get('ok') for c in report['kill_cases'])
                         and len(report['kill_cases']) == 4))
    report_path = Path(args.report) if args.report else base / 'chunked-report.json'
    report_path.write_text(json.dumps(report, ensure_ascii=True, indent=2, sort_keys=True) + '\n')
    print(json.dumps(report, ensure_ascii=True, separators=(',', ':')))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    sys.exit(main())
