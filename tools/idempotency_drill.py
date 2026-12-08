#!/usr/bin/env python3
"""Online drill for producer-numbered idempotent batches.

One warm-up and three formal runs in independent directories.  Each formal run
reproduces the paused-compaction acceptance scenario with at most three
concurrent client connections, fixed resource limits and explicit counters for
managed-file writes and durable syncs caused by replays.  A stress phase fills
a producer window, proves another producer keeps writing, settles one slot and
re-submits the previously rejected ninth batch under its original number.
"""
import argparse
import json
import os
from pathlib import Path
import random
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.harness import Peer, Service, delete, put, wait_for

SEED = 91703
LIMITS = dict(cpus=2, memory_mib=2048, nproc=128)
ZERO = [0] * 16
FAR = [32767] * 16
PRODUCER_ITEMS = [delete(0), put(192, ZERO)]


def cgroup_limit(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def preload(service):
    rng = random.Random(SEED)
    rows = {}
    with Peer(service.port) as writer:
        for start in range(0, 192, 64):
            items = []
            for object_id in range(start, start + 64):
                vector = [rng.randint(-32768, 32767) for _ in range(16)]
                rows[object_id] = vector
                items.append(put(object_id, vector))
            writer.ok('apply', items=items)
    return rows


def expect_knn(rows, query, k):
    return sorted((sum((query[i] - value[i]) ** 2 for i in range(16)), object_id)
                  for object_id, value in rows.items())[:k]


def check_knn(peer, rows, query, k, upper=None):
    reply = peer.ok('knn', vector=query, k=k)
    actual = [(neighbor['id'], neighbor['distance']) for neighbor in reply['neighbors']]
    expected = [(object_id, distance) for distance, object_id in expect_knn(rows, query, k)]
    assert actual == expected, (actual[:5], expected[:5])
    if upper is not None:
        assert reply['upper'] == upper, reply
    return reply


def counters_for(events, tag):
    writes = sum(1 for event in events if event['tag'] == tag and event['kind'] == 'managed_write')
    syncs = sum(1 for event in events if event['tag'] == tag and event['kind'] == 'durable_sync')
    return writes, syncs


def run_once(directory, warmup):
    directory.mkdir()
    root = directory / 'data'
    barriers = directory / 'barriers'
    barriers.mkdir()
    events_path = directory / 'events.jsonl'
    timeline = []

    def stamp(event, **detail):
        entry = dict(event=event, time_ns=time.monotonic_ns(), **detail)
        timeline.append(entry)
        return entry

    service = Service(root, instrument=barriers, events=events_path, limits=LIMITS,
                      max_connections=3)
    try:
        service.ready()
        rows = preload(service)
        pin_peer = Peer(service.port)
        writer = Peer(service.port)
        applier = Peer(service.port)
        try:
            pin_info = pin_peer.ok('pin')
            pinned_rows = dict(rows)
            (barriers / 'compact-segment_durable').touch()
            job = writer.ok('compact')['job']
            wait_for(lambda: (barriers / 'hit').exists())
            stamp('compaction_paused', job=job)

            submit = writer.ok('submit', producer=1, batch=1, items=PRODUCER_ITEMS)
            assert (submit['first_revision'], submit['last_revision']) == (193, 194), submit
            stamp('submit_reply', revisions=(193, 194))

            applied = applier.ok('apply', items=[put(192, FAR)])
            assert (applied['first_revision'], applied['last_revision']) == (195, 195), applied
            stamp('apply_reply', revision=195)
            current_rows = dict(rows)
            del current_rows[0]
            current_rows[192] = FAR
        finally:
            applier.file.close()
            applier.socket.close()
        # Give the server handler thread time to notice the close and release the slot.
        time.sleep(0.2)

        # Exactly three connections remain possible: pin, writer and the replay peer.
        with Peer(service.port) as replayer:
            replay_marker = len(events_path.read_text().splitlines()) if events_path.exists() else 0
            replay = replayer.ok('submit', producer=1, batch=1, items=[
                dict(op='delete', id=0), dict(vector=ZERO, id=192, op='put')])
            assert (replay['first_revision'], replay['last_revision']) == (193, 194), replay
            assert replay['replayed'] is True
            stamp('replay_reply', revisions=(193, 194))
            replay_events = [json.loads(line)
                             for line in events_path.read_text().splitlines()[replay_marker:]]
            replay_writes, replay_syncs = counters_for(replay_events, 'submit:1:1')
            result_marker = len(events_path.read_text().splitlines())
            result = writer.ok('result', producer=1, batch=1)
            assert (result['first_revision'], result['last_revision']) == (193, 194)
            check_knn(writer, current_rows, ZERO, 64, upper=195)
            result_events = [json.loads(line)
                             for line in events_path.read_text().splitlines()[result_marker:]]
            result_writes, result_syncs = counters_for(result_events, 'result:1:1')
            check_knn(pin_peer, pinned_rows, ZERO, 64, upper=pin_info['upper'])
            stamp('views_verified_before_resume')

            (barriers / 'resume').touch()
            stamp('resume_released')
            final = wait_for(lambda: (s if (s := writer.ok('status', job=job))['job']['state']
                                      in ('published', 'noop', 'capacity', 'stale') else None))
            assert final['job']['state'] == 'published', final
            stamp('compaction_published', generation=final['generation'])
            check_knn(writer, current_rows, ZERO, 64, upper=195)
        pin_peer.file.close()
        pin_peer.socket.close()
        writer.file.close()
        writer.socket.close()

        # Restart and verify the answer survives compaction plus restart.
        service.stop()
        restarted = Service(root, events=events_path, limits=LIMITS, max_connections=3)
        try:
            restarted.ready()
            with Peer(restarted.port) as peer:
                again = peer.ok('submit', producer=1, batch=1, items=PRODUCER_ITEMS)
                assert (again['first_revision'], again['last_revision']) == (193, 194), again
                assert again['replayed'] is True
                point = peer.ok('knn', vector=FAR, k=1)
                assert point['neighbors'][0]['id'] == 192
                assert point['neighbors'][0]['revision'] == 195
                stress = stress_window(peer)
                stamp('stress_complete', **stress)
        finally:
            restarted.stop()
        all_events = [json.loads(line) for line in events_path.read_text().splitlines()]
        replay_writes_total, replay_syncs_total = counters_for(all_events, 'submit:1:1')
        # Only the initial commit may carry the tag; every later call is a replay.
        tagged = [event for event in all_events if event['tag'] == 'submit:1:1']
        initial_writes = sum(1 for event in tagged if event['kind'] == 'managed_write')
        initial_syncs = sum(1 for event in tagged if event['kind'] == 'durable_sync')
        return dict(warmup=warmup, timeline=timeline,
                    replay_zero_io=dict(managed_writes=replay_writes, durable_syncs=replay_syncs,
                                        result_writes=result_writes, result_syncs=result_syncs),
                    initial_commit_io=dict(managed_writes=initial_writes,
                                           durable_syncs=initial_syncs),
                    lifetime_tagged_io=dict(managed_writes=replay_writes_total,
                                            durable_syncs=replay_syncs_total),
                    stress=stress,
                    events=all_events,
                    limits=LIMITS)
    finally:
        service.stop()


def stress_window(peer):
    """Fill producer 5, isolate producer 6, settle one slot and reuse batch nine."""
    trace = []
    for batch_no in range(1, 9):
        peer.ok('submit', producer=5, batch=batch_no, items=[put(900 + batch_no, ZERO)])
    rejected = peer.call('submit', producer=5, batch=9, items=[put(999, ZERO)])
    assert rejected['error'] == 'window_full', rejected
    upper_after_reject = peer.ok('status')['upper']
    # Another producer still commits.
    other = peer.ok('submit', producer=6, batch=1, items=[put(1100, ZERO)])
    assert other['first_revision'] == upper_after_reject + 1
    # Plain apply remains available too.
    plain = peer.ok('apply', items=[put(1101, ZERO)])
    assert plain['first_revision'] == upper_after_reject + 2
    peer.ok('settle', producer=5, batch=1)
    ninth = peer.ok('submit', producer=5, batch=9, items=[put(999, ZERO)])
    assert ninth['first_revision'] == upper_after_reject + 3, ninth
    assert ninth['replayed'] is False
    trace.append(dict(filled=8, rejected='window_full', other_producer='committed',
                      settled=1, ninth_batch_revision=ninth['first_revision']))
    # The rejected attempt left no ledger slot behind and result retrieval still works.
    assert peer.ok('result', producer=5, batch=9)['last_revision'] == ninth['last_revision']
    producers = peer.ok('status')['producers']
    assert producers['5']['open_batches'] == 8, producers
    assert producers['6']['committed'] == 1, producers
    return dict(steps=trace, producers=producers)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workdir', type=Path)
    args = parser.parse_args()
    base = args.workdir or Path(tempfile.mkdtemp(prefix='mvr-drill-'))
    base.mkdir(parents=True, exist_ok=True)
    report = dict(kind='idempotency-drill-v1', seed=SEED, limits=LIMITS,
                  enforcement=dict(
                      cpus='sched_setaffinity in the service preexec',
                      memory_mib='RLIMIT_AS in the service preexec',
                      nproc=f"cgroup pids.max={cgroup_limit('pids.max')} "
                            f"(current={cgroup_limit('pids.current')}); per-uid rlimit omitted to avoid double counting"),
                  max_concurrent_clients=3, rounds=[])
    failures = []
    for index in range(4):
        directory = base / f'round-{index}'
        try:
            result = run_once(directory, warmup=(index == 0))
            zero = result['replay_zero_io']
            assert zero['managed_writes'] == 0 and zero['durable_syncs'] == 0, zero
            assert zero['result_writes'] == 0 and zero['result_syncs'] == 0, zero
            result['passed'] = True
        except Exception as exc:  # keep going so all rounds are reported
            import traceback
            result = dict(warmup=(index == 0), passed=False,
                          error=traceback.format_exc())
            failures.append((index, str(exc)))
        report['rounds'].append(result)
        print(json.dumps(dict(round=index, warmup=index == 0,
                              passed=result.get('passed'),
                              zero_io=result.get('replay_zero_io'),
                              stress=result.get('stress', {}).get('steps')),
                         ensure_ascii=True), flush=True)
    formal = report['rounds'][1:]
    report['all_formal_passed'] = (not failures and all(round_data.get('passed')
                                                        for round_data in formal))
    print(json.dumps(report, ensure_ascii=True, separators=(',', ':')))
    return 0 if report['all_formal_passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
