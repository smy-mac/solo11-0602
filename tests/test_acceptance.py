import copy
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import metric_vector_runs
from metric_vector_runs import Store, StoreError
from metric_vector_runs.segment import HEADER, ENTRY
from tools.harness import PYTHON, Oracle, Peer, Service, delete, put, wait_for

ZERO = [0] * 16
FAR = [32767] * 16
LOW = [-32768] * 16


class Acceptance(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / 'db'
        self.barriers = self.base / 'barriers'
        self.barriers.mkdir()

    def service(self, instrument=False):
        service = Service(self.root, instrument=self.barriers if instrument else None)

        def cleanup():
            try:
                service.stop()
            finally:
                print(json.dumps(service.logs()), flush=True)

        self.addCleanup(cleanup)
        return service

    def test_normal_oracle_pruning_and_invalid_batch(self):
        self.assertTrue(Path(metric_vector_runs.__file__).resolve().is_relative_to(Path.cwd()))
        oracle = Oracle()
        service = self.service().ready()
        with Peer(service.port) as writer, Peer(service.port) as pinned:
            oracle.check(writer.ok('knn', vector=ZERO, k=64), ZERO, 64)
            for items in ([put(100 - i, [(-1 if i < 32 else 1)] * 16) for i in range(64)],
                          [put(200 + i, FAR) for i in range(32)], [put(300, LOW)]):
                oracle.apply(items, writer.ok('apply', items=items))
            result = writer.ok('knn', vector=ZERO, k=10)
            oracle.check(result, ZERO, 10)
            self.assertGreater(result['skipped_blocks'], 0)
            self.assertEqual(result['distance_calculations'], 64)
            oracle.check(writer.ok('knn', vector=LOW, k=64), LOW, 64)
            pinned.ok('pin')
            old = copy.deepcopy(oracle)
            items = [put(37, FAR), delete(38), delete(999), put(999, ZERO), delete(999), put(1000, ZERO)]
            oracle.apply(items, writer.ok('apply', items=items))
            for bad in (put(True, ZERO), put(1, [False] * 16), put(1, [0.0] * 16),
                        put(1, [float('nan')] * 16), put(1, [32768] * 16), put(1, [0]),
                        put(2**31, ZERO), {'op': 'what', 'id': 1}):
                self.assertEqual(writer.call('apply', items=[put(500, ZERO), bad])['error'], 'invalid')
            self.assertEqual(writer.call('knn', vector=ZERO, k=True)['error'], 'invalid')
            self.assertEqual(writer.raw(b'\xff\n')['error'], 'invalid')
            self.assertEqual(pinned.call('pin')['error'], 'busy')
            old.check(pinned.ok('knn', vector=ZERO, k=64), ZERO, 64)
            oracle.check(writer.ok('knn', vector=ZERO, k=64), ZERO, 64)
            pinned.ok('release')
            oracle.check(pinned.ok('knn', vector=ZERO, k=64), ZERO, 64)
            with Peer(service.port) as oversized:
                self.assertEqual(oversized.raw(b' ' * (128 * 1024 + 1))['error'], 'frame_limit')
        duplicate = self.service()
        self.assertEqual(duplicate.reap(), 1)
        self.assertIn('already locked', duplicate.stderr.read_text())

    def test_limits_expired_and_atomic_capacity(self):
        with patch('metric_vector_runs.store.MAX_IDS', 2), patch('metric_vector_runs.store.LEASE', 0.05):
            with Store(self.root) as store:
                store.apply([delete(1), put(2, ZERO)])
                with self.assertRaises(StoreError) as cap:
                    store.apply([delete(2), put(3, ZERO)])
                self.assertEqual(cap.exception.code, 'capacity')
                self.assertEqual(store.status()['upper'], 2)
                self.assertEqual(store.knn(ZERO, 4)['neighbors'][0]['id'], 2)
                tokens = [store.pin()[0] for _ in range(8)]
                with self.assertRaises(StoreError) as busy:
                    store.pin()
                self.assertEqual(busy.exception.code, 'busy')
                wait_for(lambda: store.status()['protected_bytes'] == 0)
                with self.assertRaises(StoreError) as expired:
                    store.knn(ZERO, 1, tokens[0])
                self.assertEqual(expired.exception.code, 'expired')
                with patch('metric_vector_runs.store.QUERY_TIMEOUT', 0):
                    with self.assertRaises(StoreError) as timeout:
                        store.knn(ZERO, 1)
                    self.assertEqual(timeout.exception.code, 'timeout')
                self.assertEqual(store.status()['protected_bytes'], 0)

    def test_registration_capacity_with_public_limit(self):
        with Store(self.root) as store:
            for start in range(0, 32768, 64):
                wait_for(lambda: sum(store.status()['levels']) < 100)
                store.apply([delete(key) for key in range(start, start + 64)])
            with self.assertRaises(StoreError) as failure:
                store.apply([put(1, ZERO), put(32768, ZERO)])
            self.assertEqual(failure.exception.code, 'capacity')
            self.assertEqual(store.status()['upper'], 32768)
            self.assertEqual(store.knn(ZERO, 1)['neighbors'], [])
        with Store(self.root) as store:
            self.assertEqual(store.status()['registered_ids'], 32768)
            store.apply([put(1, ZERO)])
            self.assertEqual(store.knn(ZERO, 1)['neighbors'], [{'id': 1, 'distance': 0, 'revision': 32769}])

    @unittest.skipIf(os.environ.get('MVR_VERIFY_TRANSPORT') == 'socketpair', 'TCP unavailable in this sandbox')
    def test_tcp_client_single_connection(self):
        service = self.service().ready()
        requests = [dict(op='apply', items=[put(3, ZERO)]), dict(op='pin'),
                    dict(op='knn', vector=ZERO, k=1), dict(op='release')]
        command = [PYTHON, '-B', '-m', 'metric_vector_runs', 'client', '--port', str(service.port)]
        output = subprocess.run(command, input=''.join(json.dumps(row) + '\n' for row in requests),
                                capture_output=True, text=True, timeout=12)
        print(json.dumps(dict(command=command, stdout=output.stdout, stderr=output.stderr,
                              exit_status=output.returncode)), flush=True)
        self.assertEqual(output.returncode, 0)
        results = [json.loads(line) for line in output.stdout.splitlines()]
        self.assertEqual(len(results), 4)
        self.assertTrue(all(reply['ok'] for reply in results))
        self.assertEqual(results[2]['neighbors'], [{'id': 3, 'distance': 0, 'revision': 1}])

    def test_compaction_concurrent_publish_and_release(self):
        service = self.service(instrument=True).ready()
        oracle = Oracle()
        with Peer(service.port) as writer, Peer(service.port) as old:
            # One threshold merge puts the original values in an unselected L1 run.
            for key in range(4):
                items = [put(key, ZERO)]
                oracle.apply(items, writer.ok('apply', items=items))
            wait_for(lambda: writer.ok('status')['levels'] == [0, 1, 0])
            old_snapshot = copy.deepcopy(oracle)
            pinned = old.ok('pin')
            (self.barriers / 'compact-segment_durable').touch()
            for items in ([delete(0)], [put(1, FAR)], [put(4, LOW)], [put(5, FAR)]):
                oracle.apply(items, writer.ok('apply', items=items))
            wait_for(lambda: (self.barriers / 'hit').exists())
            middle = copy.deepcopy(oracle)
            with Peer(service.port) as building:
                building.ok('pin')
                items = [put(2, FAR), delete(3), put(6, ZERO)]
                oracle.apply(items, writer.ok('apply', items=items))
                before = writer.ok('status')
                old_snapshot.check(old.ok('knn', vector=ZERO, k=64), ZERO, 64)
                (self.barriers / 'resume').touch()
                after = wait_for(lambda: (s if (s := writer.ok('status'))['publications'] >
                                          before['publications'] else None))
                self.assertGreater(after['generation'], pinned['generation'])
                self.assertEqual(after['levels'], [1, 2, 0])
                oracle.check(writer.ok('knn', vector=ZERO, k=64), ZERO, 64)
                middle.check(building.ok('knn', vector=ZERO, k=64), ZERO, 64)
                self.assertEqual(after['reclaimed_bytes'], before['reclaimed_bytes'])
                building.ok('release')
                self.assertGreater(writer.ok('status')['reclaimed_bytes'], after['reclaimed_bytes'])
                old_snapshot.check(old.ok('knn', vector=ZERO, k=64), ZERO, 64)
                old.ok('release')

    def test_corrupt_root_segment_and_bounds_preserve_evidence(self):
        for case in ('root', 'missing_root', 'short', 'bounds', 'missing_run'):
            with self.subTest(case=case):
                self.root = self.base / case
                with Store(self.root) as store:
                    store.apply([put(1, ZERO)])
                manifest = self.root / 'manifest'
                run = next(self.root.glob('run-*.bin'))
                if case == 'root':
                    manifest.write_bytes(b'bad root')
                elif case == 'missing_root':
                    manifest.unlink()
                elif case == 'short':
                    run.write_bytes(run.read_bytes()[:-1])
                elif case == 'missing_run':
                    run.unlink()
                else:
                    segment = bytearray(run.read_bytes())
                    # Alter min[0] and recompute both checksums to exercise semantic validation.
                    segment[HEADER.size + ENTRY.size + 8] = 1
                    digest = hashlib.sha256(segment[:-32]).digest()
                    segment[-32:] = digest
                    run.write_bytes(segment)
                    doc = json.loads(manifest.read_bytes().split(b'\n', 1)[1])
                    doc['segments'][0][2] = digest.hex()
                    data = json.dumps(doc).encode()
                    manifest.write_bytes(hashlib.sha256(data).hexdigest().encode() + b'\n' + data)
                (self.root / ('run-' + 'a' * 32 + '.bin.tmp')).write_bytes(b'half')
                before = {p.name: p.read_bytes() for p in self.root.iterdir()}
                broken = self.service()
                self.assertEqual(broken.reap(), 1)
                self.assertEqual(broken.stdout.read_text(), '')
                if case == 'bounds':
                    self.assertIn('block bounds disagree', broken.stderr.read_text())
                self.assertEqual(before, {p.name: p.read_bytes() for p in self.root.iterdir()})

    def test_sigkill_write_and_compaction_on_both_sides_of_commit(self):
        for op in ('apply', 'compact'):
            for phase in ('segment_durable', 'manifest_durable'):
                with self.subTest(operation=op, phase=phase):
                    self.crash(op, phase)

    def crash(self, op, phase):
        self.root = self.base / f'{op}-{phase}'
        hit = self.barriers / 'hit'
        hit.unlink(missing_ok=True)
        service = self.service(instrument=True).ready()
        oracle = Oracle()
        with Peer(service.port) as writer:
            for i in range(2):
                items = [put(i, LOW if i else ZERO)]
                oracle.apply(items, writer.ok('apply', items=items))
            before = writer.ok('status')
            runs = {p.name for p in self.root.glob('*.bin')}
            (self.barriers / f'{op}-{phase}').touch()
            items = [delete(0), put(1, FAR), put(4, ZERO)]
            request = dict(items=items) if op == 'apply' else {}
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(writer.ok, op, **request)
                wait_for(hit.exists)
                self.assertEqual(hit.read_text(), f'{op}-{phase}')
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                if op == 'apply':
                    with self.assertRaises((OSError, ConnectionError)):
                        pending.result()
                else:
                    self.assertIn('job', pending.result())
        half = self.root / ('run-' + 'b' * 32 + '.bin.tmp')
        half.write_bytes(b'partially written')
        restarted = self.service().ready()
        with Peer(restarted.port) as reader:
            state = reader.ok('status')
            durable = phase == 'manifest_durable'
            self.assertEqual(state['generation'], before['generation'] + int(durable))
            if op == 'apply' and durable:
                first = oracle.upper + 1
                oracle.apply(items, dict(first_revision=first, last_revision=first + len(items) - 1))
            oracle.check(reader.ok('knn', vector=ZERO, k=64), ZERO, 64)
            present = {p.name for p in self.root.glob('*.bin')}
            if not durable:
                self.assertEqual(present, runs)
            elif op == 'compact':
                self.assertEqual(len(present), 1)
                self.assertFalse(runs & present)
            self.assertFalse(half.exists())
            items = [put(10, ZERO)]
            oracle.apply(items, reader.ok('apply', items=items))
            oracle.check(reader.ok('knn', vector=LOW, k=64), LOW, 64)
        self.assertEqual(restarted.stop(), 0)
