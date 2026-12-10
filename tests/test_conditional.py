"""In-process tests for the conditional batch write (apply_if / apply_conditional)."""
import os
import tempfile
import threading
import time
import unittest
from unittest import mock
from concurrent.futures import ThreadPoolExecutor

from metric_vector_runs import Store, StoreError

ZERO = [0] * 16
ONE = [1] * 16


def put(key, value):
    return dict(op='put', id=key, vector=value)


def delete(key):
    return dict(op='delete', id=key)


def vec(value):
    return [value] * 16


class Conditional(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.root = directory.name

    def store(self, hook=None):
        store = Store(self.root, _test_hook=hook)
        self.addCleanup(store.close)
        return store

    def test_success_replaces_neighbors_and_returns_revision_interval(self):
        store = self.store()
        store.apply([put(0, ZERO), put(1, ONE), put(2, vec(9))])
        neighbors = store.knn(ZERO, 2)['neighbors']
        before = store.status()['upper']
        reply = store.apply_conditional(ZERO, 2, neighbors, [delete(0), put(2048, ZERO)])
        self.assertEqual(reply, dict(first_revision=before + 1, last_revision=before + 2))
        current = store.knn(ZERO, 2)['neighbors']
        self.assertEqual([row['id'] for row in current], [2048, 1])
        self.assertEqual(current[0]['distance'], 0)
        self.assertEqual(current[1]['distance'], 16)

    def test_conflict_consumes_no_revision_and_changes_nothing(self):
        store = self.store()
        store.apply([put(0, ZERO), put(1, ONE), put(2, vec(9))])
        neighbors = store.knn(ZERO, 2)['neighbors']
        upper = store.status()['upper']
        generation = store.status()['generation']
        store.apply([put(2, ZERO)])
        with self.assertRaises(StoreError) as failure:
            store.apply_conditional(ZERO, 2, neighbors, [delete(0), put(2048, ZERO)])
        self.assertEqual(failure.exception.code, 'conflict')
        status = store.status()
        self.assertEqual(status['upper'], upper + 1)
        self.assertEqual([row['id'] for row in store.knn(ZERO, 2)['neighbors']], [0, 2])
        # A generation bump alone never invalidates an otherwise intact condition.
        fresh = store.knn(ZERO, 2)['neighbors']
        compacted = store.compact()
        deadline = time.monotonic() + 10
        while store.status(compacted)['job']['state'] in ('queued', 'running'):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.01)
        reply = store.apply_conditional(ZERO, 2, fresh, [put(99, vec(12000))])
        self.assertEqual(reply['first_revision'], status['upper'] + 1)
        self.assertGreater(store.status()['generation'], generation)

    def test_empty_and_partial_neighbor_expectations(self):
        store = self.store()
        reply = store.apply_conditional(ZERO, 4, [], [put(7, ZERO)])
        self.assertEqual(reply, dict(first_revision=1, last_revision=1))
        neighbors = store.knn(ZERO, 4)['neighbors']
        self.assertEqual(len(neighbors), 1)
        store.apply_conditional(ZERO, 4, neighbors, [put(8, vec(5))])
        self.assertEqual([row['id'] for row in store.knn(ZERO, 4)['neighbors']], [7, 8])

    def test_invalid_requests_are_rejected_before_any_effect(self):
        store = self.store()
        store.apply([put(0, ZERO), put(1, ONE)])
        good = store.knn(ZERO, 2)['neighbors']
        upper = store.status()['upper']
        cases = [
            (ZERO, 0, good, [delete(0)]),
            (ZERO, 65, good, [delete(0)]),
            (ZERO, 2, good, []),
            (ZERO, 2, good, [put(2, ZERO)] * 65),
            (ZERO, 2, good, [put(2**31, ZERO)]),
            (ZERO, 2, good, [put(2, [0] * 15)]),
            (ZERO, 2, [dict(row, extra=1) for row in good], [delete(0)]),
            (ZERO, 2, [dict(good[0], distance=-1), good[1]], [delete(0)]),
            (ZERO, 2, [dict(good[0], revision=0), good[1]], [delete(0)]),
            (ZERO, 2, [good[1], good[0]], [delete(0)]),
            (ZERO, 2, [good[0], dict(good[1], id=good[0]['id'])], [delete(0)]),
        ]
        for query, k, neighbors, items in cases:
            with self.subTest(case=(k, neighbors, items)):
                with self.assertRaises(StoreError) as failure:
                    store.apply_conditional(query, k, neighbors, items)
                self.assertEqual(failure.exception.code, 'invalid')
                self.assertEqual(store.status()['upper'], upper)
        # Well-formed expectations with wrong content are conflicts, not invalid.
        tampered = [
            [dict(good[0], revision=good[0]['revision'] + 100), good[1]],
            [dict(good[0], distance=good[0]['distance'] + 1), good[1]],
        ]
        for neighbors in tampered:
            with self.subTest(case=('conflict', neighbors)):
                with self.assertRaises(StoreError) as failure:
                    store.apply_conditional(ZERO, 2, neighbors, [delete(0)])
                self.assertEqual(failure.exception.code, 'conflict')
                self.assertEqual(store.status()['upper'], upper)

    def test_decision_reads_at_most_one_payload_block_on_drill_input(self):
        store = self.store()
        for start in range(0, 2048, 64):
            store.apply([put(key, vec(1000 + (key % 7))) for key in range(start, start + 64)])
        store.apply([put(0, ZERO), put(1, ONE)])
        neighbors = store.knn(ZERO, 2)['neighbors']
        reads = []

        def observer(segment, block_index, rows):
            reads.append((segment.path.name, block_index))

        # The frozen-start ordinary query itself touches exactly one payload block.
        ordinary = []
        store.knn(ZERO, 2, observer=lambda *args: ordinary.append(args))
        self.assertEqual(len(ordinary), 1)
        events = []

        def hook(operation, phase):
            if operation == 'apply_if':
                events.append(phase)

        store.hook = hook
        result = store.apply_conditional(ZERO, 2, neighbors, [delete(0), put(2048, ZERO)])
        self.assertEqual(result['first_revision'], 2051)
        self.assertEqual(result['last_revision'], 2052)
        self.assertEqual(events.count('block_read'), 1)
        self.assertEqual(events.count('first_block_read'), 1)
        self.assertIn('segment_durable', events)
        self.assertIn('manifest_durable', events)
        self.assertEqual(len(reads), 0)  # observer belongs to the standalone measurement only

    def test_pause_then_compaction_and_far_writes_keep_coherent_state(self):
        first_block = threading.Event()
        resume = threading.Event()

        def hook(operation, phase):
            if operation == 'apply_if' and phase == 'first_block_read':
                first_block.set()
                resume.wait(10)

        store = self.store(hook)
        for start in range(0, 256, 64):
            store.apply([put(key, vec(500 + key // 16)) for key in range(start, start + 64)])
        store.apply([put(0, ZERO), put(1, ONE), put(2, vec(100)), put(3, vec(101))])
        neighbors = store.knn(ZERO, 2)['neighbors']
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(store.apply_conditional, ZERO, 2, neighbors,
                                  [delete(0), put(2048, ZERO)])
            self.assertTrue(first_block.wait(5))
            # A generation advance on its own never invalidates the condition.
            job = store.compact()
            deadline = time.monotonic() + 10
            while store.status(job)['job']['state'] in ('queued', 'running'):
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
            self.assertEqual(store.status(job)['job']['state'], 'published')
            # Far-away writes may conservatively conflict; either outcome is coherent.
            for value, start in ((3000, 4), (3001, 12)):
                store.apply([put(key, vec(value)) for key in range(start, start + 8)])
            resume.set()
            try:
                reply = pending.result(10)
                completed = True
            except StoreError as failure:
                self.assertEqual(failure.code, 'conflict')
                completed = False
        current = [row['id'] for row in store.knn(ZERO, 2)['neighbors']]
        if completed:
            self.assertEqual(current, [2048, 1])
            self.assertEqual(reply['last_revision'], store.status()['upper'])
        else:
            self.assertEqual(current, [0, 1])

    def test_same_coordinate_rewrite_invalidates_expected_neighbor(self):
        first_block = threading.Event()
        resume = threading.Event()

        def hook(operation, phase):
            if operation == 'apply_if' and phase == 'first_block_read':
                first_block.set()
                resume.wait(10)

        store = self.store(hook)
        store.apply([put(0, ZERO), put(1, ONE)])
        neighbors = store.knn(ZERO, 2)['neighbors']
        upper = store.status()['upper']
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(store.apply_conditional, ZERO, 2, neighbors, [delete(0)])
            self.assertTrue(first_block.wait(5))
            store.apply([put(1, ONE)])
            resume.set()
            with self.assertRaises(StoreError) as failure:
                pending.result(10)
        self.assertEqual(failure.exception.code, 'conflict')
        self.assertEqual(store.status()['upper'], upper + 1)

    def test_transient_invalidation_may_complete_or_conflict_but_state_is_coherent(self):
        first_block = threading.Event()
        resume = threading.Event()

        def hook(operation, phase):
            if operation == 'apply_if' and phase == 'first_block_read':
                first_block.set()
                resume.wait(10)

        store = self.store(hook)
        store.apply([put(0, ZERO), put(1, ONE), put(2, vec(100))])
        neighbors = store.knn(ZERO, 2)['neighbors']
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(store.apply_conditional, ZERO, 2, neighbors, [delete(0)])
            self.assertTrue(first_block.wait(5))
            store.apply([put(2, ZERO)])
            time.sleep(0.05)
            store.apply([put(2, vec(100))])
            resume.set()
            try:
                pending.result(10)
                completed = True
            except StoreError as failure:
                self.assertEqual(failure.code, 'conflict')
                completed = False
        current = store.knn(ZERO, 2)['neighbors']
        if completed:
            self.assertEqual([row['id'] for row in current], [1, 2])
        else:
            self.assertEqual([row['id'] for row in current], [0, 1])

    def test_partial_result_rejects_any_unvisited_new_winner(self):
        first_block = threading.Event()
        resume = threading.Event()

        def hook(operation, phase):
            if operation == 'apply_if' and phase == 'first_block_read':
                first_block.set()
                resume.wait(10)

        store = self.store(hook)
        store.apply([put(0, ZERO)])  # one live row, k=2 -> result shorter than k
        neighbors = store.knn(ZERO, 2)['neighbors']
        self.assertEqual(len(neighbors), 1)
        upper = store.status()['upper']
        with ThreadPoolExecutor(1) as pool:
            pending = pool.submit(store.apply_conditional, ZERO, 2, neighbors,
                                  [put(9, vec(7))])
            self.assertTrue(first_block.wait(5))
            store.apply([put(10, vec(2))])  # would enter the second neighbor slot
            resume.set()
            with self.assertRaises(StoreError) as failure:
                pending.result(10)
        self.assertEqual(failure.exception.code, 'conflict')
        self.assertEqual(store.status()['upper'], upper + 1)

    def test_capacity_failure_inside_conditional_leaves_no_partial_effect(self):
        store = self.store()
        store.apply([put(0, ZERO), put(1, ONE)])
        neighbors = store.knn(ZERO, 2)['neighbors']
        upper = store.status()['upper']
        with mock.patch('metric_vector_runs.store.MAX_IDS', 2):
            with self.assertRaises(StoreError) as failure:
                store.apply_conditional(ZERO, 2, neighbors, [put(9, ZERO)])
        self.assertEqual(failure.exception.code, 'capacity')
        self.assertEqual(store.status()['upper'], upper)
        self.assertEqual([row['id'] for row in store.knn(ZERO, 2)['neighbors']], [0, 1])


if __name__ == '__main__':
    unittest.main()
