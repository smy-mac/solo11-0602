"""Offline regression for resumable, chunked compaction tasks.

Covers the workload boundary (each advance adjudicates exactly
min(limit, remaining) distinct IDs, tombstones included), compare-and-set
progress with concurrent/stale/invalid requests, durable continuation across
Store reopen and real SIGKILL at the first-progress boundary, quota rejection
with preserved progress, exclusion from automatic/manual compaction, and
fixed-view stability plus reclamation.  The exact seed-91703 interleaving and
the four-way SIGKILL matrix live in tools/verify_chunked.py and are exercised
end to end by that runnable rehearsal.
"""
import json
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from metric_vector_runs import Store, StoreError
from tools.chunked_scenario import Scenario, ZERO
from tools.harness import Oracle, Peer, Service, wait_for


def wait_store_job(store, job, timeout=10):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = store.status(job=job)['job']
        if last['state'] not in ('queued', 'running'):
            return last
        time.sleep(0.02)
    raise TimeoutError(f'job {job} did not terminate: {last}')


class ChunkedEmbedded(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / 'db'

    def test_exact_seed_scenario_two_advances_and_concurrent_update(self):
        sc = Scenario()
        expected_ranges = [(1, 64), (65, 128), (129, 192)]
        with Store(self.root) as store:
            for index, items in enumerate(sc.initial_batches()):
                reply = store.apply(items)
                self.assertEqual((reply['first_revision'], reply['last_revision']),
                                 expected_ranges[index])
            begin = store.task_begin()
            self.assertEqual(begin['total'], 144)
            self.assertEqual(begin['completed'], 0)
            task = begin['task']
            first = store.task_step(task, 0, 72)
            self.assertEqual((first['processed'], first['completed']), (72, 72))
            self.assertFalse(first['published'])
            # The paused-window concurrent batch lands between the advances.
            update = sc.interleaved_update()
            reply = store.apply(update)
            self.assertEqual((reply['first_revision'], reply['last_revision']), (193, 195))
            second = store.task_step(task, 72, 72)
            self.assertEqual((second['processed'], second['completed']), (72, 144))
            self.assertTrue(second['published'])
            # The task itself consumes no revision numbers.
            self.assertEqual(store.status()['upper'], 195)
            self.assertEqual(store.task_status(task)['published'], True)
            sc.check_reply(store.knn(ZERO, 64), ZERO, 64, upper=195, generation=5,
                           state=sc.state)

    def test_restart_continues_at_72_and_never_readjudicates(self):
        sc = Scenario()
        decisions = []
        original = Store._adjudicate_chunk

        def counting(self, task, object_ids):
            decisions.extend(object_ids)
            return original(self, task, object_ids)

        with patch.object(Store, '_adjudicate_chunk', counting):
            with Store(self.root) as first:
                for items in sc.initial_batches():
                    first.apply(items)
                task = first.task_begin()['task']
                step = first.task_step(task, 0, 72)
                self.assertEqual(step['completed'], 72)
                self.assertEqual(len(decisions), 72)
            # Graceful close releases the directory lock; reopen from disk.
            with Store(self.root) as second:
                status = second.task_status(task)
                self.assertEqual((status['completed'], status['total']), (72, 144))
                step = second.task_step(task, 72, 72)
                self.assertEqual((step['processed'], step['completed']), (72, 144))
                self.assertTrue(step['published'])
                # No concurrent update in this test: upper stays 192; the chunk
                # publish only advances the manifest generation to 4.
                sc.check_reply(second.knn(ZERO, 64), ZERO, 64, upper=192, generation=4,
                               state=sc.state)
        # Exactly the frozen 144 IDs were adjudicated once, in two disjoint slices.
        self.assertEqual(sorted(decisions), list(range(144)))
        self.assertEqual(len(decisions), 144)

    def test_concurrent_same_expected_progress_has_one_effect(self):
        sc = Scenario()
        entered = threading.Event()
        release = threading.Event()

        def hook(operation, phase):
            if (operation, phase) == ('chunk_step', 'before_durable'):
                entered.set()
                release.wait(10)

        with Store(self.root, _test_hook=hook) as store:
            for items in sc.initial_batches():
                store.apply(items)
            task = store.task_begin()['task']
            with ThreadPoolExecutor(2) as pool:
                winner = pool.submit(store.task_step, task, 0, 72)
                self.assertTrue(entered.wait(5))
                loser = pool.submit(store.task_step, task, 0, 72)
                with self.assertRaises(StoreError) as caught:
                    loser.result(10)
                self.assertEqual(caught.exception.code, 'busy')
                release.set()
                reply = winner.result(10)
            self.assertEqual(reply['completed'], 72)
            self.assertFalse(reply['published'])
            # A duplicate late request carrying the same expected count is stale.
            with self.assertRaises(StoreError) as stale:
                store.task_step(task, 0, 72)
            self.assertEqual(stale.exception.code, 'conflict')
            self.assertEqual(store.task_status(task)['completed'], 72)

    def test_stale_and_invalid_requests_change_nothing(self):
        with Store(self.root) as store:
            store.apply([dict(op='put', id=i, vector=[i] * 16) for i in range(4)])
            task = store.task_begin()['task']
            store.task_step(task, 0, 2)
            for expected in (1, 3, 99):
                with self.assertRaises(StoreError) as caught:
                    store.task_step(task, expected, 2)
                self.assertEqual(caught.exception.code, 'conflict')
            for limit in (0, 32769, 1.0, True, '7', None):
                with self.assertRaises(StoreError) as caught:
                    store.task_step(task, 2, limit)
                self.assertEqual(caught.exception.code, 'invalid')
            with self.assertRaises(StoreError) as caught:
                store.task_step('nope', 2, 2)
            self.assertEqual(caught.exception.code, 'invalid')
            self.assertEqual(store.task_status(task)['completed'], 2)
            result = store.knn(ZERO, 64)
            self.assertEqual([n['id'] for n in result['neighbors']], [0, 1, 2, 3])

    def test_quota_rejection_keeps_confirmed_progress(self):
        with Store(self.root) as store:
            store.apply([dict(op='put', id=i, vector=[i] * 16) for i in range(10)])
            task = store.task_begin()['task']
            first = store.task_step(task, 0, 4)
            self.assertEqual(first['completed'], 4)
            with patch('metric_vector_runs.store.QUOTA', 1):
                with self.assertRaises(StoreError) as caught:
                    store.task_step(task, 4, 4)
                self.assertEqual(caught.exception.code, 'capacity')
                self.assertEqual(store.task_status(task)['completed'], 4)
            # Space freed (quota restored): retry the same expected progress.
            second = store.task_step(task, 4, 4)
            self.assertEqual(second['processed'], 4)
            self.assertEqual(second['completed'], 8)
            final = store.task_step(task, 8, 32768)
            self.assertEqual((final['processed'], final['completed']), (2, 10))
            self.assertTrue(final['published'])
            self.assertEqual(len(store.knn(ZERO, 64)['neighbors']), 10)

    def test_auto_and_manual_compaction_skip_active_task_inputs(self):
        oracle = Oracle()
        with Store(self.root) as store:
            # Three L0 segments below the auto threshold; overlapping IDs and
            # a tombstone make the frozen scope seven distinct IDs (0..6).
            batches = [
                [dict(op='put', id=i, vector=[i + 1] * 16) for i in range(0, 3)],
                [dict(op='put', id=i, vector=[10 + i] * 16) for i in range(2, 5)],
                [dict(op='delete', id=1)]
                + [dict(op='put', id=i, vector=[20 + i] * 16) for i in range(5, 7)],
            ]
            for items in batches:
                reply = store.apply(items)
                oracle.apply(items, reply)
            task = store.task_begin()['task']
            # A post-acceptance batch adds a fourth L0 segment; the auto worker
            # sees four L0 but three are frozen task inputs and must not merge.
            later = [dict(op='put', id=20, vector=[77] * 16)]
            oracle.apply(later, store.apply(later))
            wait_for(lambda: store.status()['levels'] == [4, 0, 0], timeout=2)
            time.sleep(0.4)
            self.assertEqual(store.status()['levels'], [4, 0, 0])
            # Manual compaction finds only the single post-task segment eligible
            # (below the two-segment manual floor) and reports noop.
            job = store.compact()
            state = wait_store_job(store, job)
            self.assertEqual(state['state'], 'noop')
            r1 = store.task_step(task, 0, 3)
            self.assertEqual((r1['processed'], r1['completed']), (3, 3))
            r2 = store.task_step(task, 3, 4)
            self.assertEqual((r2['processed'], r2['completed']), (4, 7))
            self.assertTrue(r2['published'])
            # Manifest is now (post-acceptance L0 run, consolidated L1 run).
            self.assertEqual(store.status()['levels'], [1, 1, 0])
            oracle.check(store.knn(ZERO, 64), ZERO, 64)
            # With two current segments an ordinary manual compaction runs and
            # folds the consolidated task output together with the later write.
            job = store.compact()
            state = wait_store_job(store, job)
            self.assertEqual(state['state'], 'published')
            self.assertEqual(store.status()['levels'], [0, 0, 1])
            oracle.check(store.knn(ZERO, 64), ZERO, 64)

    def test_task_begin_after_four_l0_batches_races_auto_compaction(self):
        # Four one-item batches reach the auto-compaction threshold before the
        # task is accepted; acceptance must serialize with that merge and the
        # task must still consolidate all four IDs correctly afterwards.
        oracle = Oracle()
        with Store(self.root) as store:
            for i in range(4):
                items = [dict(op='put', id=i, vector=[i + 1] * 16)]
                oracle.apply(items, store.apply(items))
            task = store.task_begin()['task']
            status = store.task_status(task)
            self.assertEqual(status['total'], 4)
            r1 = store.task_step(task, 0, 2)
            self.assertEqual((r1['processed'], r1['completed']), (2, 2))
            r2 = store.task_step(task, 2, 2)
            self.assertTrue(r2['published'])
            oracle.check(store.knn(ZERO, 64), ZERO, 64)
            self.assertEqual(store.status()['upper'], 4)

    def test_fixed_view_survives_publish_and_inputs_reclaim_after_release(self):
        oracle = Oracle()
        with Store(self.root) as store:
            items = [dict(op='put', id=i, vector=[i + 1] * 16) for i in range(8)]
            oracle.apply(items, store.apply(items))
            token, info = store.pin()
            self.assertEqual((info['generation'], info['upper']), (1, 8))
            old = Oracle()
            old.rows = dict(oracle.rows)
            old.upper = oracle.upper
            task = store.task_begin()['task']
            result = store.task_step(task, 0, 8)
            self.assertTrue(result['published'])
            # The pinned view still reads the open-time segments.
            old.check(store.knn(ZERO, 64, token), ZERO, 64)
            self.assertGreater(store.status()['protected_bytes'], 0)
            input_files = list(self.root.glob('run-*.bin'))
            self.assertTrue(input_files)
            store.release(token)
            wait_for(lambda: store.status()['reclaimed_bytes'] > 0, timeout=5)
            oracle.check(store.knn(ZERO, 64), ZERO, 64)


class ChunkedSigkill(unittest.TestCase):
    def setUp(self):
        self.base = Path(tempfile.mkdtemp(dir=os.environ.get('MVR_TEST_TMP')))
        self.addCleanup(lambda: __import__('shutil').rmtree(self.base, ignore_errors=True))
        self.barriers = self.base / 'barriers'
        self.barriers.mkdir()

    def service(self, root, instrument=False):
        service = Service(root, instrument=self.barriers if instrument else None)
        self.addCleanup(lambda: service.stop())
        return service

    def build_small_interleaving(self, peer, oracle):
        batches = [
            [dict(op='put', id=i, vector=[i] * 16) for i in range(0, 6)],
            [dict(op='put', id=i, vector=[100 + i] * 16) for i in range(3, 9)],
            [dict(op='delete', id=i) for i in range(1, 3)]
            + [dict(op='put', id=i, vector=[200 + i] * 16) for i in range(9, 12)],
        ]
        for items in batches:
            reply = peer.ok('apply', items=items)
            oracle.apply(items, reply)
        return oracle

    def kill_boundary(self, phase, expected_completed):
        root = self.base / phase
        service = self.service(root, instrument=True).ready()
        oracle = Oracle()
        with Peer(service.port) as peer:
            self.build_small_interleaving(peer, oracle)
            task = peer.ok('task_begin')['task']
            (self.barriers / f'chunk_step-{phase}').touch()
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(peer.ok, 'task_step', task=task, expected=0, limit=6)
                hit = self.barriers / 'hit'
                wait_for(lambda: hit.exists()
                         and hit.read_text() == f'chunk_step-{phase}', timeout=15)
                self.assertEqual(hit.read_text(), f'chunk_step-{phase}')
                service.stop(signal.SIGKILL)
                with self.assertRaises((OSError, ConnectionError, Exception)):
                    pending.result(15)
        # Restart from the original directory with the production entry point.
        restarted = self.service(root)
        restarted.ready()
        with Peer(restarted.port) as reader:
            status = reader.ok('task_status', task=task)
            self.assertEqual(status['completed'], expected_completed, status)
            self.assertFalse(status['published'])
            oracle.check(reader.ok('knn', vector=ZERO, k=64), ZERO, 64)
            if expected_completed == 0:
                first = reader.ok('task_step', task=task, expected=0, limit=6)
                self.assertEqual((first['processed'], first['completed']), (6, 6))
                second = reader.ok('task_step', task=task, expected=6, limit=6)
            else:
                second = reader.ok('task_step', task=task, expected=6, limit=6)
            self.assertEqual((second['processed'], second['completed']), (6, 12))
            self.assertTrue(second['published'])
            oracle.check(reader.ok('knn', vector=ZERO, k=64), ZERO, 64)
            files = {p.name for p in root.iterdir()}
            self.assertIn('manifest', files)
            self.assertFalse(any(name.endswith('.tmp') for name in files))

    def test_sigkill_before_progress_durable_recovers_at_zero(self):
        self.kill_boundary('before_durable', 0)

    def test_sigkill_after_progress_durable_recovers_at_six(self):
        self.kill_boundary('after_durable', 6)


if __name__ == '__main__':
    unittest.main(verbosity=2)
