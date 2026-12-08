"""Offline regression for producer-numbered, idempotent batch commits."""
import json
import os
from pathlib import Path
import random
import signal
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from metric_vector_runs import Store, StoreError
from metric_vector_runs.ledger import WINDOW, PRODUCERS
from tools.harness import Peer, Service, delete, put, wait_for

ZERO = [0] * 16
FAR = [32767] * 16
SEED = 91703


def preload_vectors(root, service, count=192, batch_size=64):
    """The frozen-directory workload: IDs 0..count-1, three apply batches."""
    rng = random.Random(SEED)
    rows = {}
    with Peer(service.port) as writer:
        for start in range(0, count, batch_size):
            items = []
            for object_id in range(start, min(start + batch_size, count)):
                vector = [rng.randint(-32768, 32767) for _ in range(16)]
                rows[object_id] = vector
                items.append(put(object_id, vector))
            writer.ok('apply', items=items)
    return rows


def read_events(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def event_counts(events, tag):
    writes = syncs = 0
    for event in events:
        if event['tag'] == tag:
            if event['kind'] == 'managed_write':
                writes += 1
            elif event['kind'] == 'durable_sync':
                syncs += 1
    return writes, syncs


class NumberedBatches(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / 'db'
        self.barriers = self.base / 'barriers'
        self.barriers.mkdir()
        self.events = self.base / 'events.jsonl'
        self.services = []

    def stop_services(self):
        for service in self.services:
            service.stop()

    def service(self, *, instrument=False, events=False, limits=None):
        if self.services and self.services[-1].root_arg == self.root and self.services[-1].alive():
            self.services[-1].stop()
        service = Service(self.root,
                          instrument=self.barriers if instrument else None,
                          events=self.events if events else None,
                          limits=limits)
        service.root_arg = self.root
        self.services.append(service)

        def cleanup():
            try:
                service.stop()
            finally:
                print(json.dumps(service.logs()), flush=True)

        self.addCleanup(cleanup)
        return service.ready()

    # ------------------------------------------------------------------
    # The acceptance scenario with a paused manual compaction.
    # ------------------------------------------------------------------
    def test_paused_compaction_replay_views_and_restart(self):
        service = self.service(instrument=True, events=True)
        rows = preload_vectors(self.root, service)
        producer_one = [delete(0), put(192, ZERO)]
        with Peer(service.port) as pin_peer, Peer(service.port) as writer, \
                Peer(service.port) as applier, Peer(service.port) as replayer, \
                Peer(service.port) as reader:
            pin_info = pin_peer.ok('pin')
            pinned_rows = dict(rows)
            # Start a manual compaction and pause it once the input is being built.
            (self.barriers / 'compact-segment_durable').touch()
            job = writer.ok('compact')['job']
            wait_for(lambda: (self.barriers / 'hit').exists())
            # Producer 1, batch 1: delete ID 0, put zero vector at ID 192 -> revisions 193..194.
            submit_reply = writer.ok('submit', producer=1, batch=1, items=producer_one)
            self.assertEqual((submit_reply['first_revision'], submit_reply['last_revision']), (193, 194))
            self.assertFalse(submit_reply['replayed'])
            current_rows = dict(rows)
            del current_rows[0]
            current_rows[192] = ZERO
            # A second connection uses a normal apply to make ID 192 all 32767 -> revision 195.
            apply_reply = applier.ok('apply', items=[put(192, FAR)])
            self.assertEqual((apply_reply['first_revision'], apply_reply['last_revision']), (195, 195))
            current_rows[192] = FAR
            # The third connection resends batch 1 and must get the original range back.
            replay_marker = len(read_events(self.events))
            replay_reply = replayer.ok('submit', producer=1, batch=1, items=[
                dict(op='delete', id=0), dict(vector=ZERO, id=192, op='put')])
            self.assertEqual((replay_reply['first_revision'], replay_reply['last_revision']), (193, 194))
            self.assertTrue(replay_reply['replayed'])
            replay_events = read_events(self.events)[replay_marker:]
            tagged = [event for event in replay_events if event['tag'] == 'submit:1:1']
            self.assertEqual(tagged, [], replay_events)
            # result fetch is another pure in-memory replay path.
            result_marker = len(read_events(self.events))
            result_reply = reader.ok('result', producer=1, batch=1)
            self.assertEqual((result_reply['first_revision'], result_reply['last_revision']), (193, 194))
            result_events = read_events(self.events)[result_marker:]
            self.assertEqual([event for event in result_events
                              if event['tag'] == 'result:1:1'], [])
            # Both views answer k=64 all-zero queries before the compaction resumes.
            for peer, view_rows in ((pin_peer, pinned_rows), (reader, current_rows)):
                reply = peer.ok('knn', vector=ZERO, k=64)
                actual = [(neighbor['id'], neighbor['revision'], neighbor['distance'])
                          for neighbor in reply['neighbors']]
                pinned = peer is pin_peer
                expected = [(object_id,
                             self._revision_for(object_id, pinned=pinned,
                                                deleted_zero=0 not in current_rows),
                             distance)
                            for distance, object_id in
                            sorted((d, object_id) for object_id, d in
                                   ((object_id, sum((ZERO[i] - value[i]) ** 2 for i in range(16)))
                                    for object_id, value in view_rows.items()))[:64]]
                self.assertEqual(actual, expected)
                self.assertEqual(reply['upper'], pin_info['upper'] if pinned else 195)
            # Release the compaction and wait for publication.
            before = writer.ok('status')
            (self.barriers / 'resume').touch()
            final_status = wait_for(
                lambda: (s if (s := writer.ok('status', job=job))['job']['state']
                         in ('published', 'noop') else None))
            self.assertEqual(final_status['job']['state'], 'published')
            self.assertGreater(final_status['generation'], before['generation'])
            # After publication the same checks still hold for both views.
            current_reply = reader.ok('knn', vector=ZERO, k=64)
            actual = [(neighbor['id'], neighbor['revision'], neighbor['distance'])
                      for neighbor in current_reply['neighbors']]
            expected = [(object_id,
                         self._revision_for(object_id, pinned=False,
                                            deleted_zero=0 not in current_rows),
                         distance)
                        for distance, object_id in
                        sorted((d, object_id) for object_id, d in
                               ((object_id, sum((ZERO[i] - value[i]) ** 2 for i in range(16)))
                                for object_id, value in current_rows.items()))[:64]]
            self.assertEqual(actual, expected)
            pinned_reply = pin_peer.ok('knn', vector=ZERO, k=64)
            self.assertEqual(pinned_reply['generation'], pin_info['generation'])
            pin_peer.ok('release')
        # Restart: replay still yields the original range and ID 192 keeps the normal apply.
        restarted = self.service()
        with Peer(restarted.port) as peer:
            again = peer.ok('submit', producer=1, batch=1, items=producer_one)
            self.assertEqual((again['first_revision'], again['last_revision']), (193, 194))
            self.assertTrue(again['replayed'])
            point = peer.ok('knn', vector=FAR, k=1)
            self.assertEqual(point['neighbors'][0]['id'], 192)
            self.assertEqual(point['neighbors'][0]['revision'], 195)
            self.assertEqual(point['neighbors'][0]['distance'], 0)

    @staticmethod
    def _revision_for(object_id, *, pinned, deleted_zero):
        # Preload apply batches assign revision object_id + 1.
        # The numbered batch deletes ID 0 (revision 193) and puts ID 192 (194);
        # the plain apply overwrites ID 192 at revision 195.
        if pinned:
            return object_id + 1
        if object_id == 192:
            return 195
        return object_id + 1

    # ------------------------------------------------------------------
    # Conflict, gap and input validation.
    # ------------------------------------------------------------------
    def test_conflict_gap_and_invalid_inputs(self):
        service = self.service()
        with Peer(service.port) as peer:
            first = [put(1, ZERO), delete(2)]
            reply = peer.ok('submit', producer=1, batch=1, items=first)
            self.assertEqual((reply['first_revision'], reply['last_revision']), (1, 2))
            # Same operations with shuffled JSON key order compare equal.
            shuffled = [dict(vector=ZERO, id=1, op='put'), dict(id=2, op='delete')]
            self.assertEqual(peer.ok('submit', producer=1, batch=1, items=shuffled)['first_revision'], 1)
            # Same number, different ordered operations is a conflict.
            conflict = peer.call('submit', producer=1, batch=1,
                                 items=[delete(2), put(1, ZERO)])
            self.assertEqual(conflict['error'], 'conflict')
            conflict2 = peer.call('submit', producer=1, batch=1,
                                  items=[put(1, FAR), delete(2)])
            self.assertEqual(conflict2['error'], 'conflict')
            # A skipped number is rejected and does not consume the number.
            gap = peer.call('submit', producer=1, batch=3, items=[put(3, ZERO)])
            self.assertEqual(gap['error'], 'gap')
            upper_before = peer.ok('status')['upper']
            good = peer.ok('submit', producer=1, batch=2, items=[put(3, ZERO)])
            self.assertEqual((good['first_revision'], good['last_revision']),
                             (upper_before + 1, upper_before + 1))
            # Now batch 3 follows directly and succeeds with the same payload as the rejected one.
            recovered = peer.ok('submit', producer=1, batch=3, items=[put(3, ZERO)])
            self.assertEqual(recovered['first_revision'], upper_before + 2)
            # Illegal producer and batch values.
            for bad_producer in (0, 17, -1, True, '1', 1.0):
                self.assertEqual(peer.call('submit', producer=bad_producer, batch=1,
                                           items=[put(1, ZERO)])['error'], 'invalid')
            for bad_batch in (0, -1, 2**63, True, '1', 1.0):
                self.assertEqual(peer.call('submit', producer=2, batch=bad_batch,
                                           items=[put(1, ZERO)])['error'], 'invalid')
            # Malformed operation payloads reuse the strict apply validation.
            self.assertEqual(peer.call('submit', producer=2, batch=1,
                                       items=[put(1, [0])])['error'], 'invalid')
            self.assertEqual(peer.call('submit', producer=2, batch=1,
                                       items=[])['error'], 'invalid')
            # Unknown result and settle boundaries.
            self.assertEqual(peer.call('result', producer=9, batch=1)['error'], 'unknown')
            self.assertEqual(peer.call('settle', producer=1, batch=99)['error'], 'invalid')

    # ------------------------------------------------------------------
    # Window of eight and producer isolation, including reclamation.
    # ------------------------------------------------------------------
    def test_window_isolation_settlement_and_reclamation(self):
        service = self.service()
        with Peer(service.port) as peer:
            for batch_no in range(1, WINDOW + 1):
                peer.ok('submit', producer=1, batch=batch_no,
                        items=[put(100 + batch_no, ZERO)])
            full = peer.call('submit', producer=1, batch=WINDOW + 1,
                             items=[put(200, ZERO)])
            self.assertEqual(full['error'], 'window_full')
            # Rejections consume neither a batch number nor a revision.
            status = peer.ok('status')
            self.assertEqual(status['upper'], WINDOW)
            # Replays of old answers still work while the window is full.
            old = peer.ok('result', producer=1, batch=1)
            self.assertEqual((old['first_revision'], old['last_revision']), (1, 1))
            # Other producers and plain apply keep writing.
            other = peer.ok('submit', producer=2, batch=1, items=[put(300, ZERO)])
            self.assertEqual(other['first_revision'], WINDOW + 1)
            plain = peer.ok('apply', items=[put(301, ZERO)])
            self.assertEqual(plain['first_revision'], WINDOW + 2)
            rejected_revision = peer.ok('status')['upper']
            # Settle one slot, then the rejected ninth batch goes through with its number.
            peer.ok('settle', producer=1, batch=1)
            ninth = peer.ok('submit', producer=1, batch=WINDOW + 1, items=[put(200, ZERO)])
            self.assertEqual(ninth['first_revision'], rejected_revision + 1)
            # Settled numbers answer explicitly and cannot be re-executed.
            self.assertEqual(peer.call('result', producer=1, batch=1)['error'], 'settled')
            self.assertEqual(peer.call('submit', producer=1, batch=1,
                                       items=[put(101, ZERO)])['error'], 'settled')
            # Repeated settlement succeeds, including out-of-order older numbers.
            duplicate = peer.ok('settle', producer=1, batch=1)
            self.assertEqual(duplicate['settled'], 1)
            # Settle the remaining range; obsolete ledger files must be reclaimed.
            ledgers_before = set(self.root.glob('ledger-*.bin'))
            for batch_no in range(2, WINDOW + 2):
                peer.ok('settle', producer=1, batch=batch_no)
            peer.ok('settle', producer=2, batch=1)
            ledgers_after = set(self.root.glob('ledger-*.bin'))
            self.assertTrue(ledgers_after)
            self.assertTrue(ledgers_after.isdisjoint(ledgers_before))
            status = peer.ok('status')
            self.assertEqual(status['producers']['1'],
                             dict(settled=WINDOW + 1, committed=WINDOW + 1, open_batches=0))
            # A fresh batch sequence continues from the next consecutive number.
            cont = peer.ok('submit', producer=1, batch=WINDOW + 2, items=[put(400, ZERO)])
            self.assertEqual(cont['replayed'], False)

    def test_all_sixteen_producers_are_independent(self):
        with Store(self.root) as store:
            for producer in range(1, PRODUCERS + 1):
                reply = store.submit(producer, 1, [put(producer, ZERO)])
                self.assertEqual(reply['first_revision'], producer)
            for producer in range(1, PRODUCERS + 1):
                self.assertEqual(store.result(producer, 1)['last_revision'], producer)
            # Producer seventeen does not exist.
            with self.assertRaises(StoreError) as failure:
                store.submit(17, 1, [put(1, ZERO)])
            self.assertEqual(failure.exception.code, 'invalid')

    def test_disk_accounting_tracks_ledger_swaps_and_reclamation(self):
        def physical_bytes():
            return sum(path.stat().st_size for path in self.root.iterdir() if path.is_file())

        def settle_accounting(store):
            # Two empty snapshots a reaper period apart bound any async retirement.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                with store.condition:
                    empty = not store.retired
                if empty:
                    time.sleep(0.3)
                    with store.condition:
                        if not store.retired:
                            break
                time.sleep(0.02)
            self.assertEqual(store.status()['managed_bytes'], physical_bytes())

        with Store(self.root) as store:
            batch_no = 0
            for cycle in range(3):
                for _ in range(WINDOW):
                    batch_no += 1
                    store.submit(1, batch_no, [put(batch_no, ZERO)])
                    settle_accounting(store)
                store.submit(2, cycle + 1, [put(500 + cycle, ZERO)])
                settle_accounting(store)
                store.settle(1, batch_no)
                settle_accounting(store)
            store.settle(2, 3)
            settle_accounting(store)
            job = store.compact()
            wait_for(lambda: store.status(job)['job']['state']
                     in ('published', 'noop', 'capacity', 'stale', 'timeout', 'unavailable'))
            settle_accounting(store)
        # Recovery recomputes the total from the directory itself.
        with Store(self.root) as store:
            self.assertEqual(store.status()['managed_bytes'], physical_bytes())

    # ------------------------------------------------------------------
    # At-most-one commit under concurrent resends, including an in-flight one.
    # ------------------------------------------------------------------
    def test_concurrent_resends_commit_once(self):
        with Store(self.root) as store:
            items = [put(7, ZERO), delete(8)]
            barrier = threading.Event()
            started = threading.Event()

            def first_call():
                def hook(operation, phase):
                    if operation == 'submit' and phase == 'segment_durable':
                        started.set()
                        barrier.wait(5)
                store.hook = hook
                return store.submit(1, 1, items)

            with ThreadPoolExecutor(2) as pool:
                first = pool.submit(first_call)
                self.assertTrue(started.wait(5))
                second = pool.submit(store.submit, 1, 1,
                                     [dict(vector=ZERO, id=7, op='put'), delete(8)])
                barrier.set()
                replies = [first.result(5), second.result(5)]
            self.assertEqual({(reply['first_revision'], reply['last_revision']) for reply in replies},
                             {(1, 2)})
            self.assertEqual(len({(reply['first_revision'], reply['last_revision'])
                                  for reply in replies}), 1)
            self.assertEqual(store.status()['upper'], 2)
            # A conflicting concurrent payload loses with conflict.
            with ThreadPoolExecutor(2) as pool:
                results = [
                    pool.submit(store.submit, 2, 1, [put(9, ZERO)]),
                    pool.submit(store.submit, 2, 1, [put(9, FAR)]),
                ]
                codes = sorted(self._code_or_reply(future) for future in results)
            self.assertEqual(codes[0][0], 'conflict')
            self.assertEqual(codes[1], ('ok', 3, 3))

    @staticmethod
    def _code_or_reply(future):
        try:
            reply = future.result(5)
            return 'ok', reply['first_revision'], reply['last_revision']
        except StoreError as exc:
            return exc.code,

    # ------------------------------------------------------------------
    # Compaction, deletion and overwrite never invalidate stored answers.
    # ------------------------------------------------------------------
    def test_answer_survives_overwrite_delete_compaction_and_restart(self):
        service = self.service()
        with Peer(service.port) as peer:
            items = [put(50, ZERO), put(51, FAR)]
            reply = peer.ok('submit', producer=3, batch=1, items=items)
            self.assertEqual((reply['first_revision'], reply['last_revision']), (1, 2))
            for _ in range(4):
                peer.ok('apply', items=[put(60, FAR)])
            peer.ok('apply', items=[put(50, FAR), delete(51)])
            job = peer.ok('compact')['job']
            wait_for(lambda: peer.ok('status', job=job)['job']['state']
                     in ('published', 'noop', 'capacity'))
            replayed = peer.ok('submit', producer=3, batch=1, items=items)
            self.assertEqual((replayed['first_revision'], replayed['last_revision']), (1, 2))
        restarted = self.service()
        with Peer(restarted.port) as peer:
            replayed = peer.ok('result', producer=3, batch=1)
            self.assertEqual((replayed['first_revision'], replayed['last_revision']), (1, 2))
            # The current data still reflects the later overwrite and delete.
            near = peer.ok('knn', vector=FAR, k=4)
            ids = [neighbor['id'] for neighbor in near['neighbors']]
            self.assertIn(50, ids)
            self.assertNotIn(51, ids)

    # ------------------------------------------------------------------
    # Rejections never consume revisions; quota rejections keep the number.
    # ------------------------------------------------------------------
    def test_rejections_do_not_consume_revisions(self):
        with Store(self.root) as store:
            store.submit(1, 1, [put(1, ZERO)])
            before = store.status()['upper']
            with self.assertRaises(StoreError) as gap:
                store.submit(1, 5, [put(2, ZERO)])
            self.assertEqual(gap.exception.code, 'gap')
            with self.assertRaises(StoreError) as conflict:
                store.submit(1, 1, [put(2, ZERO)])
            self.assertEqual(conflict.exception.code, 'conflict')
            self.assertEqual(store.status()['upper'], before)
            store.submit(1, 2, [put(2, ZERO)])
            self.assertEqual(store.status()['upper'], before + 1)

    # ------------------------------------------------------------------
    # SIGKILL at both durability boundaries of submit.
    # ------------------------------------------------------------------
    def test_sigkill_submit_on_both_sides_of_commit(self):
        for phase in ('segment_durable', 'ledger_durable', 'manifest_durable'):
            with self.subTest(phase=phase):
                self.crash_submit(phase)

    def crash_submit(self, phase):
        self.root = self.base / f'submit-{phase}'
        hit = self.barriers / 'hit'
        hit.unlink(missing_ok=True)
        service = self.service(instrument=True)
        with Peer(service.port) as writer:
            writer.ok('apply', items=[put(10, FAR)])
            before = writer.ok('status')
            items = [delete(10), put(11, ZERO)]
            (self.barriers / f'submit-{phase}').touch()
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(writer.ok, 'submit', producer=1, batch=1, items=items)
                wait_for(hit.exists)
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                with self.assertRaises((OSError, ConnectionError)):
                    pending.result()
        restarted = self.service()
        with Peer(restarted.port) as peer:
            status = peer.ok('status')
            durable = phase == 'manifest_durable'
            self.assertEqual(status['generation'], before['generation'] + int(durable))
            if durable:
                # Full new state is visible; the original range is directly retrievable.
                reply = peer.ok('result', producer=1, batch=1)
                self.assertEqual((reply['first_revision'], reply['last_revision']), (2, 3))
                near = peer.ok('knn', vector=ZERO, k=64)
                self.assertEqual([row['id'] for row in near['neighbors']], [11])
                far = peer.ok('knn', vector=FAR, k=64)
                self.assertNotIn(10, [row['id'] for row in far['neighbors']])
            else:
                # Old state preserved before the number is retried.
                self.assertEqual(peer.call('result', producer=1, batch=1)['error'], 'unknown')
                old_far = peer.ok('knn', vector=FAR, k=64)
                self.assertIn(10, [row['id'] for row in old_far['neighbors']])
                # The same number can now complete the commit exactly once.
                reply = peer.ok('submit', producer=1, batch=1, items=items)
                self.assertEqual((reply['first_revision'], reply['last_revision']), (2, 3))
                self.assertFalse(reply['replayed'])
                near = peer.ok('knn', vector=ZERO, k=64)
                self.assertEqual([row['id'] for row in near['neighbors']], [11])
                # Retrying the completed batch returns the stored answer without new revisions.
                upper_now = peer.ok('status')['upper']
                again = peer.ok('submit', producer=1, batch=1, items=items)
                self.assertTrue(again['replayed'])
                self.assertEqual(peer.ok('status')['upper'], upper_now)
            # No half-written managed artifacts survive recovery.
            self.assertFalse(list(self.root.glob('*.tmp')))

    # ------------------------------------------------------------------
    # SIGKILL at both durability boundaries of settle.
    # ------------------------------------------------------------------
    def test_sigkill_settle_on_both_sides_of_commit(self):
        for phase in ('ledger_durable', 'manifest_durable'):
            with self.subTest(phase=phase):
                self.crash_settle(phase)

    def crash_settle(self, phase):
        self.root = self.base / f'settle-{phase}'
        hit = self.barriers / 'hit'
        hit.unlink(missing_ok=True)
        service = self.service(instrument=True)
        with Peer(service.port) as writer:
            for batch_no in range(1, WINDOW + 1):
                writer.ok('submit', producer=4, batch=batch_no,
                          items=[put(500 + batch_no, ZERO)])
            original = writer.ok('result', producer=4, batch=1)
            (self.barriers / f'settle-{phase}').touch()
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(writer.ok, 'settle', producer=4, batch=1)
                wait_for(hit.exists)
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                with self.assertRaises((OSError, ConnectionError)):
                    pending.result()
        restarted = self.service()
        with Peer(restarted.port) as peer:
            durable = phase == 'manifest_durable'
            if durable:
                self.assertEqual(peer.call('result', producer=4, batch=1)['error'], 'settled')
                self.assertEqual(peer.call('submit', producer=4, batch=1,
                                           items=[put(501, ZERO)])['error'], 'settled')
                producers = peer.ok('status')['producers']['4']
                self.assertEqual(producers, dict(settled=1, committed=WINDOW,
                                                 open_batches=WINDOW - 1))
            else:
                reply = peer.ok('result', producer=4, batch=1)
                self.assertEqual((reply['first_revision'], reply['last_revision']),
                                 (original['first_revision'], original['last_revision']))
                producers = peer.ok('status')['producers']['4']
                self.assertEqual(producers, dict(settled=0, committed=WINDOW,
                                                 open_batches=WINDOW))
                # Recovery can now perform the settlement with its original number.
                peer.ok('settle', producer=4, batch=1)
                self.assertEqual(peer.call('result', producer=4, batch=1)['error'], 'settled')
            # Use the recovered capacity to keep writing, then compact and restart.
            peer.ok('submit', producer=4, batch=WINDOW + 1, items=[put(700, ZERO)])
            for _ in range(3):
                peer.ok('apply', items=[put(800, FAR)])
            job = peer.ok('compact')['job']
            wait_for(lambda: peer.ok('status', job=job)['job']['state']
                     in ('published', 'noop', 'capacity'))
        final = self.service()
        with Peer(final.port) as peer:
            if durable:
                self.assertEqual(peer.call('result', producer=4, batch=1)['error'], 'settled')
            reply = peer.ok('result', producer=4, batch=WINDOW + 1)
            self.assertTrue(reply['replayed'])
            point = peer.ok('knn', vector=ZERO, k=64)
            self.assertIn(700, [row['id'] for row in point['neighbors']])
            self.assertEqual(peer.ok('knn', vector=FAR, k=4)['upper'],
                             peer.ok('status')['upper'])

    # ------------------------------------------------------------------
    # Ledger corruption refuses startup and preserves evidence.
    # ------------------------------------------------------------------
    def test_corrupt_ledger_refuses_startup_and_orphan_temps_are_reaped(self):
        from metric_vector_runs import Corruption
        with Store(self.root) as store:
            store.submit(1, 1, [put(1, ZERO)])
            store.submit(1, 2, [put(2, ZERO)])
        ledger_name = next(name for name in os.listdir(self.root) if name.startswith('ledger'))
        ledger_path = self.root / ledger_name
        data = bytearray(ledger_path.read_bytes())
        data[-40] ^= 0xFF  # flip a payload byte; the trailing checksum now mismatches
        ledger_path.write_bytes(data)
        with self.assertRaises(Corruption):
            Store(self.root)
        self.assertTrue(ledger_path.exists())  # evidence is preserved
        # Orphan temporary artifacts of every managed kind are removed on recovery.
        good_root = self.base / 'orphans'
        with Store(good_root) as store:
            store.submit(1, 1, [put(1, ZERO)])
        (good_root / ('ledger-' + 'c' * 32 + '.bin.tmp')).write_bytes(b'half')
        (good_root / ('run-' + 'd' * 32 + '.bin.tmp')).write_bytes(b'half')
        (good_root / 'manifest.tmp').write_bytes(b'half')
        with Store(good_root) as store:
            names = os.listdir(good_root)
            self.assertFalse(any(name.endswith('.tmp') for name in names))
            self.assertEqual(store.result(1, 1)['last_revision'], 1)

    # ------------------------------------------------------------------
    # A directory written by the frozen version keeps working.
    # ------------------------------------------------------------------
    def test_frozen_directory_without_ledger_keeps_working(self):
        frozen = self.base / 'frozen'
        service = Service(frozen)
        with service.ready(), Peer(service.port) as peer:
            peer.ok('apply', items=[put(1, ZERO)])
            manifest = json.loads((frozen / 'manifest').read_bytes().split(b'\n', 1)[1])
            self.assertNotIn('ledger', manifest)
        # The new code opens the old directory, serves reads and accepts new features.
        with Store(frozen) as store:
            self.assertEqual(store.knn(ZERO, 1)['neighbors'][0]['id'], 1)
            reply = store.submit(1, 1, [put(2, FAR)])
            self.assertEqual(reply['first_revision'], 2)
            self.assertEqual(store.result(1, 1)['last_revision'], 2)
            store.settle(1, 1)
        with Store(frozen) as store:
            self.assertEqual(store.knn(FAR, 1)['neighbors'][0]['id'], 2)
            with self.assertRaises(StoreError) as settled:
                store.result(1, 1)
            self.assertEqual(settled.exception.code, 'settled')


if __name__ == '__main__':
    unittest.main()
