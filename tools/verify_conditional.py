#!/usr/bin/env python3
"""Warmup plus three formal runs of the conditional-batch dedup drill.

Each run uses an independent data directory and at most three client
connections.  Online progress (four ordinary batches, manual compaction
publication, fixed-view query) is asserted to happen before the paused
conditional request is released.  The deciding request may read at most one
persistent payload block, measured against a frozen-start ordinary query on the
same input.  Conflict, transient-change and SIGKILL recovery scenarios follow.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import signal
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.conditional_workload import (  # noqa: E402
    AsyncExchange, ZERO, compact_until_published, conditional_request, drill_modifications,
    drill_vectors, expected_neighbors, far_batches, initial_batches,
)
from tools.harness import Peer, Service, put, wait_for  # noqa: E402

FORMAL_RUNS = 3
MAX_CONNECTIONS = 3


def measure_frozen_query(root):
    """Frozen-start ordinary query on identical input; returns its payload block count."""
    service = Service(root / 'frozen')
    service.ready()
    reads = 0
    try:
        with Peer(service.port) as peer:
            for items in initial_batches(drill_vectors()):
                peer.ok('apply', items=items)
            # visited_blocks counts payload block reads for the ordinary query path.
            result = peer.ok('knn', vector=ZERO, k=2)
            reads = result['visited_blocks']
            assert reads == 1, result
    finally:
        service.stop()
    return reads


def success_run(base, name, frozen_reads):
    root = base / name / 'db'
    barriers = base / name / 'barriers'
    barriers.mkdir(parents=True)
    service = Service(root, instrument=barriers)
    service.ready()
    connections = 0
    max_seen = 0
    try:
        with Peer(service.port) as writer, Peer(service.port) as pinned:
            connections = 2
            for items in initial_batches(drill_vectors()):
                writer.ok('apply', items=items)
            neighbors = expected_neighbors(writer)
            assert [row['id'] for row in neighbors] == [0, 1]
            pin = pinned.ok('pin')
            (barriers / 'block_reads').write_text('0')
            (barriers / 'apply_if-first_block_read').touch()
            exchange = AsyncExchange(service.port)
            connections += 1
            max_seen = connections
            assert max_seen <= MAX_CONNECTIONS
            started = time.monotonic()
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                hit = barriers / 'hit'
                wait_for(lambda: hit.exists()
                         and hit.read_text() == 'apply_if-first_block_read', timeout=20)
                for items in far_batches():
                    writer.ok('apply', items=items)
                compaction = compact_until_published(writer)
                old = pinned.ok('knn', vector=ZERO, k=2)
                assert old['upper'] == pin['upper']
                assert [row['id'] for row in old['neighbors']] == [0, 1]
                assert not (barriers / 'resume').exists()
                decision_reads = int((barriers / 'block_reads').read_text())
                assert decision_reads <= frozen_reads == 1, decision_reads
                (barriers / 'resume').touch()
                reply = exchange.result()
            finally:
                connections -= 1
                exchange.close()
            elapsed = time.monotonic() - started
            assert reply['ok'], reply
            assert reply['first_revision'] == 2048 + 64 + 1, reply
            assert reply['last_revision'] == reply['first_revision'] + 1, reply
            current = expected_neighbors(writer)
            assert [row['id'] for row in current] == [2048, 1]
            old = pinned.ok('knn', vector=ZERO, k=2)
            assert [row['id'] for row in old['neighbors']] == [0, 1]
            pinned.ok('release')
            assert int((barriers / 'block_reads').read_text()) <= frozen_reads
            return dict(decision_block_reads=decision_reads, frozen_query_block_reads=frozen_reads,
                        compaction=compaction, elapsed_seconds=elapsed,
                        max_client_connections=max_seen,
                        revision_interval=[reply['first_revision'], reply['last_revision']])
    finally:
        service.stop()


def conflict_runs(base):
    outcomes = {}
    scenarios = {
        'move_to_zero': [put(2, ZERO)],
        'rewrite_same_coordinates': [put(1, [1] * 16)],
    }
    for name, interference in scenarios.items():
        root = base / name / 'db'
        barriers = base / name / 'barriers'
        barriers.mkdir(parents=True)
        service = Service(root, instrument=barriers)
        service.ready()
        try:
            with Peer(service.port) as writer:
                for items in initial_batches(drill_vectors()):
                    writer.ok('apply', items=items)
                neighbors = expected_neighbors(writer)
                upper = writer.ok('status')['upper']
                (barriers / 'apply_if-first_block_read').touch()
                exchange = AsyncExchange(service.port)
                try:
                    exchange.start(conditional_request(neighbors, drill_modifications()))
                    hit = barriers / 'hit'
                    wait_for(lambda: hit.exists()
                             and hit.read_text() == 'apply_if-first_block_read', timeout=20)
                    writer.ok('apply', items=interference)
                    (barriers / 'resume').touch()
                    reply = exchange.result()
                finally:
                    exchange.close()
                assert reply['error'] == 'conflict', reply
                assert writer.ok('status')['upper'] == upper + 1
                current = expected_neighbors(writer)
                outcomes[name] = dict(
                    current_ids=[row['id'] for row in current],
                    current_revisions=[row['revision'] for row in current],
                    upper=writer.ok('status')['upper'])
        finally:
            service.stop()
    assert outcomes['move_to_zero']['current_ids'] == [0, 2]
    assert outcomes['rewrite_same_coordinates']['current_ids'] == [0, 1]
    return outcomes


def transient_run(base):
    root = base / 'transient' / 'db'
    barriers = base / 'transient' / 'barriers'
    barriers.mkdir(parents=True)
    service = Service(root, instrument=barriers)
    service.ready()
    try:
        with Peer(service.port) as writer:
            for items in initial_batches(drill_vectors()):
                writer.ok('apply', items=items)
            neighbors = expected_neighbors(writer)
            upper = writer.ok('status')['upper']
            (barriers / 'apply_if-first_block_read').touch()
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                hit = barriers / 'hit'
                wait_for(lambda: hit.exists()
                         and hit.read_text() == 'apply_if-first_block_read', timeout=20)
                writer.ok('apply', items=[put(2, ZERO)])
                writer.ok('apply', items=[put(2, [1500] * 16)])
                (barriers / 'resume').touch()
                reply = exchange.result()
            finally:
                exchange.close()
            current = expected_neighbors(writer)
            outcome = 'completed' if reply.get('ok') else reply['error']
            if outcome == 'completed':
                assert [row['id'] for row in current] == [2048, 1]
                final_upper = upper + 4
            else:
                assert outcome == 'conflict'
                assert [row['id'] for row in current] == [0, 1]
                final_upper = upper + 2
            assert writer.ok('status')['upper'] == final_upper
            return dict(outcome=outcome,
                        current_ids=[row['id'] for row in current],
                        current_revisions=[row['revision'] for row in current],
                        upper=final_upper)
    finally:
        service.stop()


def kill_run(base, name, phase):
    root = base / name / 'db'
    barriers = base / name / 'barriers'
    barriers.mkdir(parents=True)
    (barriers / f'apply_if-{phase}').touch()
    service = Service(root, instrument=barriers)
    service.ready()
    try:
        with Peer(service.port) as writer:
            for items in initial_batches(drill_vectors()):
                writer.ok('apply', items=items)
            neighbors = expected_neighbors(writer)
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                hit = barriers / 'hit'
                wait_for(lambda: hit.exists() and hit.read_text() == f'apply_if-{phase}',
                         timeout=20)
                service.stop(signal.SIGKILL)
                try:
                    exchange.result()
                    raised = None
                except OSError as exc:
                    raised = type(exc).__name__
            finally:
                exchange.close()
    finally:
        if service.status is None:
            service.stop()
    return root, barriers, neighbors, raised


def recovery_runs(base):
    results = {}
    # Kill before the manifest root is durable: no replacement survives.
    root, barriers, neighbors, raised = kill_run(base, 'kill-segment', 'segment_durable')
    assert raised in ('ConnectionError', 'OSError'), raised
    service = Service(root, instrument=barriers)
    service.ready()
    try:
        with Peer(service.port) as peer:
            assert peer.ok('status')['upper'] == 2048
            assert [row['id'] for row in expected_neighbors(peer)] == [0, 1]
            retry = peer.ok('apply_if', vector=ZERO, k=2, neighbors=neighbors,
                            items=drill_modifications())
            assert retry['ok'], retry
            assert [row['id'] for row in expected_neighbors(peer)] == [2048, 1]
            results['pre_manifest_retry'] = retry
    finally:
        service.stop()

    # Kill after the manifest root is durable: the full batch is present.
    root, barriers, original, raised = kill_run(base, 'kill-manifest', 'manifest_durable')
    assert raised in ('ConnectionError', 'OSError'), raised
    service = Service(root, instrument=barriers)
    service.ready()
    try:
        with Peer(service.port) as peer:
            assert peer.ok('status')['upper'] == 2050
            current = expected_neighbors(peer)
            assert [row['id'] for row in current] == [2048, 1]
            assert peer.call('apply_if', vector=ZERO, k=2, neighbors=original,
                             items=drill_modifications())['error'] == 'conflict'
            follow = peer.ok('apply_if', vector=ZERO, k=2, neighbors=current,
                             items=[put(3000, ZERO)])
            assert follow['ok'], follow
            status = compact_until_published(peer)
            assert status['state'] == 'published'
            upper = peer.ok('status')['upper']
            neighbors_after = expected_neighbors(peer)
        service.stop()
        final = Service(root)
        final.ready()
        try:
            with Peer(final.port) as probe:
                assert probe.ok('status')['upper'] == upper
                restored = expected_neighbors(probe)
                assert [(row['id'], row['revision']) for row in restored] == \
                    [(row['id'], row['revision']) for row in neighbors_after]
        finally:
            final.stop()
    finally:
        if service.status is None:
            service.stop()
    results['post_manifest_conflict_and_restart'] = dict(upper=upper, neighbors=neighbors_after)
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workdir')
    parser.add_argument('--deadline', type=float, default=480)
    args = parser.parse_args()
    deadline = time.monotonic() + args.deadline
    report = dict(kind='conditional-dedup-v1',
                  environment=dict(machine=platform.node(), python=platform.python_version(),
                                   cpu_limit='2 CPUs (runner enforced)',
                                   memory_limit='2048 MiB (runner enforced)',
                                   pid_limit=128, max_client_connections=MAX_CONNECTIONS),
                  rounds=[])
    with tempfile.TemporaryDirectory(dir=args.workdir, prefix='mvr-conditional-') as tmp:
        base = Path(tmp)
        try:
            frozen_reads = measure_frozen_query(base)
            for index in range(FORMAL_RUNS + 1):
                assert time.monotonic() < deadline
                run_base = base / f'round-{index}'
                run_base.mkdir()
                round_report = dict(round=index, warmup=index == 0)
                round_report['success'] = success_run(run_base, 'success', frozen_reads)
                round_report['conflicts'] = conflict_runs(run_base)
                round_report['transient'] = transient_run(run_base)
                round_report['recovery'] = recovery_runs(run_base)
                report['rounds'].append(round_report)
            report['frozen_query_block_reads'] = frozen_reads
            report['passed'] = True
        except Exception:
            report['passed'] = False
            report['failure'] = traceback.format_exc()
        print(json.dumps(report, ensure_ascii=False, indent=2, default=str), flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
