"""Offline regression for durable, resumable directory inventories.

Covers page semantics (boundaries, empty tail, max ID, stable rereads),
protocol aliases, concurrent open exclusion, the fixed barrier narrative with
restart continuity, SIGKILL recovery at both durable boundaries of open and
end, space reclamation after end, capacity refusal without a half inventory,
and the end -> write -> new inventory -> compact -> restart cycle.
"""
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from metric_vector_runs import Store, StoreError
from tools.harness import PYTHON, Peer, Service, delete, put, wait_for
from tools.inventory_scenario import FAR, ONES, ZERO, run_fixed_narrative


def subprocess_run_cli(port, requests):
    data = ''.join(json.dumps(row) + '\n' for row in requests)
    completed = subprocess.run(
        [PYTHON, '-B', '-m', 'metric_vector_runs', 'client', '--port', str(port)],
        input=data, capture_output=True, text=True, timeout=15)
    assert completed.returncode == 0, completed.stderr
    return [json.loads(line) for line in completed.stdout.splitlines()]


class InventoryEmbeddedPaging(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / 'db'

    def test_empty_database_and_page_validation(self):
        with Store(self.root) as store:
            opened = store.inventory_open()
            self.assertEqual(set(opened), {'inventory', 'generation', 'upper'})
            self.assertEqual(opened['upper'], 0)
            page = store.inventory_page(opened['inventory'], limit=64)
            self.assertEqual(page['records'], [])
            self.assertFalse(page['has_next'])
            tail = store.inventory_page(opened['inventory'], after=0, limit=4)
            self.assertEqual(tail['records'], [])
            self.assertFalse(tail['has_next'])
            for bad_limit in (0, 65, -1, True, 1.0, '2'):
                with self.assertRaises(StoreError) as caught:
                    store.inventory_page(opened['inventory'], limit=bad_limit)
                self.assertEqual(caught.exception.code, 'invalid')
            for bad_cursor in (-1, 2**31, '1', 1.0):
                with self.assertRaises(StoreError) as caught:
                    store.inventory_page(opened['inventory'], after=bad_cursor)
                self.assertEqual(caught.exception.code, 'invalid')
            with self.assertRaises(StoreError) as caught:
                store.inventory_page('not-a-hex-id')
            self.assertEqual(caught.exception.code, 'invalid')
            store.inventory_end(opened['inventory'])

    def test_full_paging_boundaries_stable_reread_and_max_id(self):
        rows = {}
        with Store(self.root) as store:
            batches = [
                [put(0, ZERO)],
                [put(1, [1] * 16), delete(2), put(2, [2] * 16)],
                [put(3, FAR), put(100, ONES)],
                [delete(1), put(2**31 - 1, [-7] * 16)],
                [put(50, [5] * 16), put(100, [100] * 16)],
            ]
            upper = 0
            for items in batches:
                reply = store.apply(items)
                upper = reply['last_revision']
                for offset, item in enumerate(items, reply['first_revision']):
                    if item['op'] == 'put':
                        rows[item['id']] = (offset, item['vector'])
                    else:
                        rows.pop(item['id'], None)
            expected = [(kid, rev, list(vec)) for kid, (rev, vec) in sorted(rows.items())]
            opened = store.inventory_open()
            iid = opened['inventory']
            self.assertEqual(opened['upper'], upper)
            self.assertEqual(store.status()['upper'], upper)

            for page_size in (1, 2, 3, 7, 64):
                seen = []
                after = None
                while True:
                    page = store.inventory_page(iid, after=after, limit=page_size)
                    self.assertEqual(page['limit'], page_size)
                    self.assertEqual(page['inventory'], iid)
                    seen.extend((r['id'], r['revision'], r['vector']) for r in page['records'])
                    if page['has_next']:
                        self.assertTrue(page['records'])
                        after = page['records'][-1]['id']
                    else:
                        break
                self.assertEqual(seen, expected, f'page_size={page_size}')
                last_id = expected[-1][0]
                tail = store.inventory_page(iid, after=last_id, limit=page_size)
                self.assertEqual(tail['records'], [])
                self.assertFalse(tail['has_next'])
                first_again = store.inventory_page(iid, limit=page_size)
                first_now = store.inventory_page(iid, limit=page_size)
                self.assertEqual(first_again, first_now)
                self.assertEqual(
                    [(r['id'], r['revision'], r['vector']) for r in first_again['records']],
                    expected[:page_size])
            whole = store.inventory_page(iid, limit=64)
            self.assertEqual(len(whole['records']), len(expected))
            self.assertFalse(whole['has_next'])
            store.inventory_end(iid)
            self.assertEqual(store.status()['upper'], upper)
            with self.assertRaises(StoreError) as caught:
                store.inventory_page(iid)
            self.assertEqual(caught.exception.code, 'inventory_ended')

    def test_snapshot_is_frozen_against_writes_and_compaction(self):
        with Store(self.root) as store:
            for i in range(4):
                store.apply([put(i, ZERO)])
            wait_for(lambda: store.status()['levels'] == [0, 1, 0])
            inv = store.inventory_open()
            before = store.inventory_page(inv['inventory'], limit=64)
            before_records = [(r['id'], r['revision'], tuple(r['vector']))
                              for r in before['records']]
            store.apply([delete(0), put(1, FAR), put(10, ONES)])
            job = store.compact()
            wait_for(lambda: store.status(job=job)['job']['state'] in ('published', 'noop'))
            wait_for(lambda: store.status()['publications'] >= 2)
            after = store.inventory_page(inv['inventory'], limit=64)
            after_records = [(r['id'], r['revision'], tuple(r['vector']))
                             for r in after['records']]
            self.assertEqual(before_records, after_records)
            self.assertEqual([row[0] for row in after_records], [0, 1, 2, 3])
            live = store.knn(ZERO, 10)
            self.assertEqual([(n['id'], n['revision']) for n in live['neighbors']],
                             [(2, 3), (3, 4), (10, 7), (1, 6)])
            store.inventory_end(inv['inventory'])


class InventoryProtocol(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / 'db'

    def start_service(self, root):
        service = Service(root)
        self.addCleanup(lambda: (service.stop(), print(json.dumps(service.logs()), flush=True)))
        return service.ready()

    def test_protocol_fields_aliases_and_response_aliases(self):
        service = self.start_service(self.root)
        with Peer(service.port) as peer:
            self.assertEqual(peer.call('inventory_status')['inventory'], None)
            peer.ok('apply', items=[put(0, ZERO), put(1, FAR)])
            opened = peer.ok('inventory_open')
            iid = opened['inventory']
            self.assertEqual(opened['upper'], 2)
            self.assertEqual(peer.ok('inventory_info')['inventory_id'], iid)

            page = peer.ok('inventory_page', inventory_id=iid, page_size=2)
            self.assertEqual([r['id'] for r in page['records']], [0, 1])
            self.assertFalse(page['has_next'])
            self.assertEqual(page['items'], page['records'])
            self.assertEqual(page['has_more'], page['has_next'])

            first = peer.ok('scan_page', snapshot_id=iid, size=1)
            self.assertEqual([r['id'] for r in first['records']], [0])
            self.assertTrue(first['has_next'])
            self.assertEqual(first['next_after'], 0)
            second = peer.ok('inventory_scan', inventory=iid, after_id=0, limit=1)
            self.assertEqual([r['id'] for r in second['records']], [1])
            self.assertEqual(second['records'][0]['vector'], FAR)

            generic = peer.ok('inventory', action='status')
            self.assertEqual(generic['inventory'], iid)
            ended = peer.ok('inventory_close', inventory_id=iid)
            self.assertTrue(ended['ended'])
            stale = peer.call('inventory_read', inventory=iid)
            self.assertFalse(stale['ok'])
            self.assertEqual(stale['error'], 'inventory_ended')

            reopened = peer.ok('inventory_start')
            self.assertNotEqual(reopened['inventory'], iid)
            self.assertEqual(peer.ok('inventory_stop', inventory=reopened['inventory'])['ended'], True)

    @unittest.skipIf(os.environ.get('MVR_VERIFY_TRANSPORT') == 'socketpair',
                      'CLI client requires TCP')
    def test_shipped_cli_client_drives_inventory(self):
        service = self.start_service(self.base / 'cli-db')
        try:
            seeded = subprocess_run_cli(service.port, [{'op': 'apply', 'items': [put(7, ZERO)]}])
            self.assertTrue(all(row['ok'] for row in seeded))
            opened = subprocess_run_cli(service.port, [{'op': 'inventory_open'}])[0]
            self.assertTrue(opened['ok'], opened)
            iid = opened['inventory']
            page = subprocess_run_cli(
                service.port,
                [{'op': 'inventory_page', 'inventory': iid, 'limit': 10}])[0]
            self.assertEqual(page['records'], [{'id': 7, 'revision': 1, 'vector': ZERO}])
            self.assertFalse(page['has_next'])
            ended = subprocess_run_cli(
                service.port, [{'op': 'inventory_end', 'inventory': iid}])[0]
            self.assertTrue(ended['ended'])
        finally:
            service.stop()

    def test_concurrent_open_has_single_winner(self):
        service = self.start_service(self.root)
        barrier = threading.Barrier(2)

        def open_one():
            barrier.wait()
            with Peer(service.port) as peer:
                return peer.call('inventory_open')

        with ThreadPoolExecutor(2) as pool:
            futures = [pool.submit(open_one) for _ in range(2)]
            results = [future.result(timeout=15) for future in futures]
        oks = [r for r in results if r.get('ok')]
        failures = [r for r in results if not r.get('ok')]
        self.assertEqual(len(oks), 1, results)
        self.assertEqual(len(failures), 1, results)
        self.assertEqual(failures[0]['error'], 'busy', failures[0])
        iid = oks[0]['inventory']
        with Peer(service.port) as peer:
            self.assertEqual(peer.ok('inventory_status')['inventory'], iid)
            self.assertEqual(peer.call('inventory_open')['error'], 'busy')
            peer.ok('inventory_end', inventory=iid)
            after_end = peer.ok('inventory_open')
            self.assertNotEqual(after_end['inventory'], iid)
            peer.ok('inventory_end', inventory=after_end['inventory'])

    def test_continue_from_a_different_connection_using_saved_boundary(self):
        service = self.start_service(self.root)
        with Peer(service.port) as first:
            first.ok('apply', items=[put(i, ZERO) for i in range(6)])
            iid = first.ok('inventory_open')['inventory']
            page = first.ok('inventory_page', inventory=iid, limit=2)
            self.assertEqual([r['id'] for r in page['records']], [0, 1])
            boundary = page['records'][-1]['id']
        # First connection is gone; a brand-new connection resumes from the
        # client-saved boundary with no server-side cursor state.
        with Peer(service.port) as second:
            status = second.ok('inventory_status')
            self.assertEqual(status['inventory'], iid)
            page = second.ok('inventory_page', inventory=iid, after=boundary, limit=2)
            self.assertEqual([r['id'] for r in page['records']], [2, 3])
            page = second.ok('inventory_page', inventory=iid, after=3, limit=2)
            self.assertEqual([r['id'] for r in page['records']], [4, 5])
            self.assertFalse(page['has_next'])
            # Re-reading the first page on the new connection is identical.
            first_page = second.ok('inventory_page', inventory=iid, limit=2)
            self.assertEqual([r['id'] for r in first_page['records']], [0, 1])
            second.ok('inventory_end', inventory=iid)


class FixedNarrative(unittest.TestCase):
    def test_exact_fixed_scenario_with_barrier_and_restart(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        evidence = run_fixed_narrative(Path(directory.name) / 'round', label='unittest')
        self.assertTrue(evidence['passed'])
        order = evidence['ordering']
        self.assertTrue(order['page_before_resume'])
        self.assertTrue(order['apply_before_resume'])
        self.assertTrue(order['knn_before_resume'])


class InventoryCrashRecovery(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.barriers = self.base / 'barriers'
        self.barriers.mkdir()

    def instrumented(self, root):
        service = Service(root, instrument=self.barriers)
        self.addCleanup(lambda: print(json.dumps(service.logs()), flush=True))
        return service

    def plain(self, root):
        service = Service(root)
        self.addCleanup(lambda: (service.stop(), print(json.dumps(service.logs()), flush=True)))
        return service

    def arm_and_kill(self, operation, phase, request_factory):
        root = self.base / f'{operation}-{phase}'
        hit = self.barriers / 'hit'
        hit.unlink(missing_ok=True)
        arm = self.barriers / f'{operation}-{phase}'
        arm.unlink(missing_ok=True)
        arm.touch()
        service = self.instrumented(root).ready()
        iid = None
        with Peer(service.port) as peer:
            peer.ok('apply', items=[put(0, ZERO), put(1, ZERO), put(2, ZERO)])
            if operation == 'inventory_end':
                iid = peer.ok('inventory_open')['inventory']
                peer.ok('inventory_page', inventory=iid, limit=2)
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(request_factory, peer, iid)
                wait_for(hit.exists)
                self.assertEqual(hit.read_text(), f'{operation}-{phase}')
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                with self.assertRaises((OSError, ConnectionError)):
                    pending.result(timeout=15)
        return root, iid

    def test_open_kill_before_durable_leaves_no_inventory(self):
        root, _ = self.arm_and_kill(
            'inventory_open', 'before_durable',
            lambda peer, iid: peer.call('inventory_open'))
        self.assertEqual(list(root.glob('inventory-*.json')), [])
        restarted = self.plain(root).ready()
        with Peer(restarted.port) as reader:
            self._assert_seeded_writes(reader)
            self.assertIsNone(reader.ok('inventory_status')['inventory'])
            opened = reader.ok('inventory_open')
            self.assertEqual(opened['upper'], 3)
            page = reader.ok('inventory_page', inventory=opened['inventory'], limit=64)
            self.assertEqual([(r['id'], r['revision']) for r in page['records']],
                             [(0, 1), (1, 2), (2, 3)])
            reader.ok('inventory_end', inventory=opened['inventory'])
        self.assertEqual(restarted.stop(), 0)

    def test_open_kill_after_durable_before_reply_resumes(self):
        root, _ = self.arm_and_kill(
            'inventory_open', 'durable',
            lambda peer, iid: peer.call('inventory_open'))
        self.assertEqual(len(list(root.glob('inventory-*.json'))), 1)
        restarted = self.plain(root).ready()
        with Peer(restarted.port) as reader:
            self._assert_seeded_writes(reader)
            status = reader.ok('inventory_status')
            self.assertIsNotNone(status['inventory'], status)
            self.assertEqual(status['upper'], 3)
            page = reader.ok('inventory_page', inventory=status['inventory'], limit=64)
            self.assertEqual([(r['id'], r['revision'], r['vector']) for r in page['records']],
                             [(0, 1, ZERO), (1, 2, ZERO), (2, 3, ZERO)])
            reader.ok('inventory_end', inventory=status['inventory'])
        self.assertEqual(restarted.stop(), 0)

    def test_end_kill_before_durable_keeps_old_pages_readable(self):
        root, iid = self.arm_and_kill(
            'inventory_end', 'before_durable',
            lambda peer, inv_id: peer.call('inventory_end', inventory=inv_id))
        self.assertTrue((root / f'inventory-{iid}.json').exists())
        restarted = self.plain(root).ready()
        with Peer(restarted.port) as reader:
            self._assert_seeded_writes(reader)
            self.assertEqual(reader.ok('inventory_status')['inventory'], iid)
            page = reader.ok('inventory_page', inventory=iid, limit=64)
            self.assertEqual([r['id'] for r in page['records']], [0, 1, 2])
            reader.ok('inventory_end', inventory=iid)
            self.assertEqual(reader.call('inventory_page', inventory=iid)['error'],
                             'inventory_ended')
            new = reader.ok('inventory_open')
            self.assertNotEqual(new['inventory'], iid)
            reader.ok('inventory_end', inventory=new['inventory'])
        self.assertEqual(restarted.stop(), 0)

    def test_end_kill_after_durable_makes_old_id_invalid(self):
        root, iid = self.arm_and_kill(
            'inventory_end', 'durable',
            lambda peer, inv_id: peer.call('inventory_end', inventory=inv_id))
        self.assertFalse((root / f'inventory-{iid}.json').exists())
        restarted = self.plain(root).ready()
        with Peer(restarted.port) as reader:
            self._assert_seeded_writes(reader)
            self.assertIsNone(reader.ok('inventory_status')['inventory'])
            stale = reader.call('inventory_page', inventory=iid, limit=64)
            self.assertFalse(stale['ok'])
            self.assertEqual(stale['error'], 'inventory_ended', stale)
            new = reader.ok('inventory_open')
            self.assertNotEqual(new['inventory'], iid)
            page = reader.ok('inventory_page', inventory=new['inventory'], limit=64)
            self.assertEqual([r['id'] for r in page['records']], [0, 1, 2])
            reader.ok('inventory_end', inventory=new['inventory'])
        self.assertEqual(restarted.stop(), 0)

    def _assert_seeded_writes(self, reader):
        reply = reader.ok('knn', vector=ZERO, k=10)
        self.assertEqual([(n['id'], n['revision'], n['distance']) for n in reply['neighbors']],
                         [(0, 1, 0), (1, 2, 0), (2, 3, 0)])


class InventoryReclaimAndCapacity(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name) / 'db'

    def test_ended_inventory_releases_only_its_retained_segments(self):
        entered = threading.Event()
        release = threading.Event()

        def hook(operation, phase):
            if operation == 'compact' and phase == 'segment_durable':
                entered.set()
                self.assertTrue(release.wait(10), 'compaction gate timed out')

        with Store(self.root, _test_hook=hook) as store:
            for i in range(4):
                store.apply([put(i, ZERO)])
            self.assertTrue(entered.wait(10))
            inv = store.inventory_open()
            iid = inv['inventory']
            page = store.inventory_page(iid, limit=64)
            self.assertEqual([r['id'] for r in page['records']], [0, 1, 2, 3])
            l0_names = {segment.path.name for segment in store.current.segments}
            self.assertEqual(len(l0_names), 4)
            release.set()
            wait_for(lambda: store.status()['publications'] >= 1)
            status = store.status()
            retained_sizes = sum((self.root / name).stat().st_size
                                 for name in l0_names if (self.root / name).exists())
            self.assertEqual(sum(1 for name in l0_names if (self.root / name).exists()), 4)
            self.assertGreaterEqual(status['protected_bytes'], retained_sizes)

            stop_readers = threading.Event()
            rejected = []

            def reader_loop():
                while not stop_readers.is_set():
                    try:
                        reply = store.inventory_page(iid, limit=2)
                        self.assertTrue(reply['records'])
                    except StoreError as exc:
                        rejected.append(exc.code)
                        if exc.code != 'inventory_ended':
                            raise

            threads = [threading.Thread(target=reader_loop) for _ in range(4)]
            for thread in threads:
                thread.start()
            time.sleep(0.05)
            self.assertTrue(store.inventory_end(iid)['ended'])
            stop_readers.set()
            for thread in threads:
                thread.join(5)
            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertTrue(all(code == 'inventory_ended' for code in rejected))
            wait_for(lambda: not any((self.root / name).exists() for name in l0_names), timeout=10)
            self.assertFalse((self.root / f'inventory-{iid}.json').exists())
            self.assertGreater(store.status()['reclaimed_bytes'], 0)
            self.assertEqual(len(list(self.root.glob('run-*.bin'))), 1)

    def test_capacity_refusal_leaves_no_half_inventory(self):
        with Store(self.root) as store:
            store.apply([put(1, ZERO)])
            managed = store.status()['managed_bytes']
            with patch('metric_vector_runs.store.QUOTA', managed):
                with self.assertRaises(StoreError) as caught:
                    store.inventory_open()
                self.assertEqual(caught.exception.code, 'capacity')
                self.assertEqual(list(self.root.glob('inventory-*')), [])
                self.assertIsNone(store.inventory_status()['inventory'])
            opened = store.inventory_open()
            self.assertEqual(opened['upper'], 1)
            store.inventory_end(opened['inventory'])
            self.assertEqual(list(self.root.glob('inventory-*')), [])


class NewInventoryCycleAfterEnd(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / 'db'

    def test_update_new_inventory_compact_restart_full_read(self):
        service = Service(self.root)
        self.addCleanup(lambda: print(json.dumps(service.logs()), flush=True))
        service.ready()
        try:
            with Peer(service.port) as client:
                for i in range(4):
                    client.ok('apply', items=[put(i, ZERO)])
                wait_for(lambda: client.ok('status')['levels'] == [0, 1, 0])
                old = client.ok('inventory_open')['inventory']
                self.assertEqual(
                    [r['id'] for r in client.ok('inventory_page', inventory=old, limit=64)['records']],
                    [0, 1, 2, 3])
                client.ok('inventory_end', inventory=old)
                self.assertEqual(client.call('inventory_page', inventory=old)['error'],
                                 'inventory_ended')
                client.ok('apply', items=[put(1, FAR), put(4, ONES), delete(2)])
                new_id = client.ok('inventory_open')['inventory']
                self.assertNotEqual(new_id, old)
                job = client.ok('compact')['job']
                wait_for(lambda: client.ok('status', job=job)['job']['state']
                         in ('published', 'noop'))
            self.assertEqual(service.stop(), 0)
        finally:
            try:
                service.stop()
            except Exception:
                pass

        restarted = Service(self.root)
        self.addCleanup(lambda: (restarted.stop(), print(json.dumps(restarted.logs()), flush=True)))
        restarted.ready()
        with Peer(restarted.port) as reader:
            stale = reader.call('inventory_page', inventory=old, limit=64)
            self.assertFalse(stale['ok'])
            self.assertEqual(stale['error'], 'inventory_ended')
            self.assertEqual(reader.ok('inventory_status')['inventory'], new_id)
            all_records = []
            after = None
            while True:
                page = reader.ok('inventory_page', inventory=new_id, after=after, limit=2)
                all_records.extend(page['records'])
                if not page['has_next']:
                    break
                after = page['records'][-1]['id']
            expected = [(0, 1, ZERO), (1, 5, FAR), (3, 4, ZERO), (4, 6, ONES)]
            actual = [(r['id'], r['revision'], r['vector']) for r in all_records]
            self.assertEqual(actual, expected, actual)
            reader.ok('inventory_end', inventory=new_id)
            # The two segments retained only by the ended inventory (K1 and the
            # pre-compaction L0) are reclaimed; the published L2 survives.
            wait_for(lambda: len(list(self.root.glob('run-*.bin'))) == 1, timeout=10)
            self.assertEqual(list(self.root.glob('inventory-*.json')), [])
        self.assertEqual(restarted.stop(), 0)


if __name__ == '__main__':
    unittest.main()
