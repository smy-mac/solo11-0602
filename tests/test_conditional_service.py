"""Service-level regression: conditional batch interleaving, block-read cap and SIGKILL."""
import os
from pathlib import Path
import signal
import tempfile
import unittest

from concurrent.futures import ThreadPoolExecutor

from tools.conditional_workload import (
    AsyncExchange, ZERO, compact_until_published, conditional_request, drill_modifications,
    drill_vectors, expected_neighbors, far_batches, initial_batches, load,
)
from tools.harness import Peer, Service, delete, put, wait_for


class ConditionalService(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.root = self.base / 'db'
        self.barriers = self.base / 'barriers'
        self.barriers.mkdir()

    def service(self, instrument=True):
        service = Service(self.root, instrument=self.barriers if instrument else None)
        self.addCleanup(lambda: service.stop() if service.status is None else None)
        return service.ready()

    def arm(self, name):
        (self.barriers / name).touch()

    def hit(self, name):
        return wait_for(lambda: (self.barriers / 'hit').exists()
                        and (self.barriers / 'hit').read_text() == name, timeout=20)

    def resume(self):
        (self.barriers / 'resume').touch()

    def block_reads(self):
        path = self.barriers / 'block_reads'
        return int(path.read_text()) if path.exists() else 0

    def reset_counter(self):
        (self.barriers / 'block_reads').write_text('0')

    def load(self, service):
        with Peer(service.port) as writer:
            for items in initial_batches(drill_vectors()):
                writer.ok('apply', items=items)

    def test_protocol_validation_and_conflict_over_the_wire(self):
        service = self.service(instrument=False)
        with Peer(service.port) as peer:
            self.load(service)
            neighbors = expected_neighbors(peer)
            self.assertEqual([row['id'] for row in neighbors], [0, 1])
            # Unknown field shape is invalid.
            reply = peer.call('apply_if', vector=ZERO, k=2, neighbors=neighbors,
                              items=[delete(0)], extra=1)
            self.assertEqual(reply['error'], 'invalid')
            # Bad k.
            reply = peer.call('apply_if', vector=ZERO, k=0, neighbors=[], items=[put(9, ZERO)])
            self.assertEqual(reply['error'], 'invalid')
            upper = peer.ok('status')['upper']
            # Stale expectation conflicts without consuming a revision.
            stale = [dict(neighbors[0], revision=neighbors[0]['revision'] + 5), neighbors[1]]
            reply = peer.call('apply_if', vector=ZERO, k=2, neighbors=stale,
                              items=drill_modifications())
            self.assertEqual(reply['error'], 'conflict')
            self.assertEqual(peer.ok('status')['upper'], upper)
            # Happy path over the wire.
            reply = peer.call('apply_if', vector=ZERO, k=2, neighbors=neighbors,
                              items=drill_modifications())
            self.assertTrue(reply['ok'], reply)
            self.assertEqual(reply['first_revision'], upper + 1)
            self.assertEqual(reply['last_revision'], upper + 2)
            current = expected_neighbors(peer)
            self.assertEqual([row['id'] for row in current], [2048, 1])

    def test_condition_uses_current_state_not_the_connection_view(self):
        service = self.service(instrument=False)
        with Peer(service.port) as peer:
            self.load(service)
            peer.ok('pin')
            old = expected_neighbors(peer)
            with Peer(service.port) as writer:
                writer.ok('apply', items=[put(500, ZERO)])  # tie-zero enters the top two
            pinned = peer.ok('knn', vector=ZERO, k=2)['neighbors']
            self.assertEqual([row['id'] for row in pinned], [0, 1])
            reply = peer.call('apply_if', vector=ZERO, k=2, neighbors=old,
                              items=drill_modifications())
            self.assertEqual(reply['error'], 'conflict')
            with Peer(service.port) as reader:
                current = expected_neighbors(reader)
            ok = peer.call('apply_if', vector=ZERO, k=2, neighbors=current,
                           items=drill_modifications())
            self.assertTrue(ok['ok'], ok)
            peer.ok('release')

    def test_success_interleave_with_online_progress_and_single_block_read(self):
        service = self.service()
        self.load(service)
        with Peer(service.port) as writer, Peer(service.port) as pinned:
            neighbors = expected_neighbors(writer)
            pin = pinned.ok('pin')
            self.reset_counter()
            self.arm('apply_if-first_block_read')
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                self.hit('apply_if-first_block_read')
                # While the decision is parked, ordinary traffic keeps advancing.
                for items in far_batches():
                    writer.ok('apply', items=items)
                compact_until_published(writer)
                old = pinned.ok('knn', vector=ZERO, k=2)['neighbors']
                self.assertEqual([row['id'] for row in old], [0, 1])
                self.assertEqual(old[0]['revision'], neighbors[0]['revision'])
                # The deciding request read at most one payload block.
                self.assertLessEqual(self.block_reads(), 1)
                self.resume()
                reply = exchange.result()
            finally:
                exchange.close()
            self.assertTrue(reply['ok'], reply)
            # New current query returns 2048 then 1; the pinned view keeps 0 then 1.
            self.assertEqual([row['id'] for row in expected_neighbors(writer)], [2048, 1])
            old = pinned.ok('knn', vector=ZERO, k=2)
            self.assertEqual([row['id'] for row in old['neighbors']], [0, 1])
            self.assertEqual(old['upper'], pin['upper'])
            pinned.ok('release')
            # Recheck performs no additional payload reads for the decision.
            self.assertLessEqual(self.block_reads(), 1)

    def test_conflict_when_neighbor_moves_to_query_point_during_pause(self):
        service = self.service()
        self.load(service)
        with Peer(service.port) as writer:
            neighbors = expected_neighbors(writer)
            upper = writer.ok('status')['upper']
            self.reset_counter()
            self.arm('apply_if-first_block_read')
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                self.hit('apply_if-first_block_read')
                writer.ok('apply', items=[put(2, ZERO)])
                self.resume()
                reply = exchange.result()
            finally:
                exchange.close()
            self.assertEqual(reply['error'], 'conflict')
            current = expected_neighbors(writer)
            self.assertEqual([row['id'] for row in current], [0, 2])
            self.assertEqual(writer.ok('status')['upper'], upper + 1)

    def test_conflict_when_expected_neighbor_is_rewritten_with_same_coordinates(self):
        service = self.service()
        self.load(service)
        with Peer(service.port) as writer:
            neighbors = expected_neighbors(writer)
            upper = writer.ok('status')['upper']
            self.arm('apply_if-first_block_read')
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                self.hit('apply_if-first_block_read')
                writer.ok('apply', items=[put(1, [1] * 16)])
                self.resume()
                reply = exchange.result()
            finally:
                exchange.close()
            self.assertEqual(reply['error'], 'conflict')
            self.assertEqual(writer.ok('status')['upper'], upper + 1)
            self.assertEqual([row['id'] for row in expected_neighbors(writer)], [0, 1])

    def test_transient_invalidation_returns_coherent_outcome(self):
        service = self.service()
        self.load(service)
        with Peer(service.port) as writer:
            neighbors = expected_neighbors(writer)
            upper = writer.ok('status')['upper']
            self.arm('apply_if-first_block_read')
            exchange = AsyncExchange(service.port)
            try:
                exchange.start(conditional_request(neighbors, drill_modifications()))
                self.hit('apply_if-first_block_read')
                writer.ok('apply', items=[put(2, ZERO)])
                writer.ok('apply', items=[put(2, [1500] * 16)])
                self.resume()
                reply = exchange.result()
            finally:
                exchange.close()
            current = expected_neighbors(writer)
            if reply.get('ok'):
                self.assertEqual([row['id'] for row in current], [2048, 1])
                self.assertEqual(writer.ok('status')['upper'], upper + 4)
            else:
                self.assertEqual(reply['error'], 'conflict')
                self.assertEqual([row['id'] for row in current], [0, 1])
                self.assertEqual(writer.ok('status')['upper'], upper + 2)

    def crash_restart(self, name, phase, expect_replaced):
        root = self.base / name
        barriers = self.base / f'{name}-barriers'
        barriers.mkdir()
        (barriers / f'apply_if-{phase}').touch()
        service = Service(root, instrument=barriers)
        service.ready()
        try:
            with Peer(service.port) as writer:
                for items in initial_batches(drill_vectors()):
                    writer.ok('apply', items=items)
                neighbors = expected_neighbors(writer)
                with ThreadPoolExecutor(1) as pool:
                    pending = pool.submit(writer.raw,
                                          conditional_request(neighbors, drill_modifications()))
                    hit = barriers / 'hit'
                    wait_for(lambda: hit.exists() and hit.read_text() == f'apply_if-{phase}')
                    self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                    with self.assertRaises((OSError, ConnectionError)):
                        pending.result()
        finally:
            if service.status is None:
                service.stop()
        restarted = Service(root, instrument=barriers)
        restarted.ready()
        return restarted, neighbors
    def test_sigkill_before_durable_commit_leaves_no_replacement(self):
        service, neighbors = self.crash_restart('precommit', 'segment_durable', False)
        with Peer(service.port) as reader:
            self.assertEqual([row['id'] for row in expected_neighbors(reader)], [0, 1])
            # Ordinary batches confirmed before the crash are all retained.
            self.assertEqual(reader.ok('status')['upper'], 2048)
            retry = reader.call('apply_if', vector=ZERO, k=2, neighbors=neighbors,
                                items=drill_modifications())
            self.assertTrue(retry['ok'], retry)
            self.assertEqual([row['id'] for row in expected_neighbors(reader)], [2048, 1])

    def test_sigkill_after_durable_commit_keeps_full_replacement(self):
        service, original_neighbors = self.crash_restart('postcommit', 'manifest_durable', True)
        with Peer(service.port) as reader:
            current = expected_neighbors(reader)
            self.assertEqual([row['id'] for row in current], [2048, 1])
            self.assertEqual(reader.ok('status')['upper'], 2050)
            # Reissuing the original request now conflicts.
            retry = reader.call('apply_if', vector=ZERO, k=2, neighbors=original_neighbors,
                                items=drill_modifications())
            self.assertEqual(retry['error'], 'conflict')
            # Another conditional batch built from recovered current neighbors succeeds.
            reply = reader.ok('apply_if', vector=ZERO, k=2, neighbors=current,
                              items=[put(3000, ZERO)])
            self.assertTrue(reply['ok'], reply)
            self.assertEqual([row['id'] for row in expected_neighbors(reader)], [2048, 3000])
            status = compact_until_published(reader)
            self.assertEqual(status['state'], 'published')
            upper = reader.ok('status')['upper']
            neighbors_after = expected_neighbors(reader)
        # Restart again and check neighbors and revisions survive.
        service.stop()
        final = Service(self.base / 'postcommit')
        final.ready()
        try:
            with Peer(final.port) as probe:
                self.assertEqual(probe.ok('status')['upper'], upper)
                restored = expected_neighbors(probe)
                self.assertEqual(
                    [(row['id'], row['revision'], row['distance']) for row in restored],
                    [(row['id'], row['revision'], row['distance']) for row in neighbors_after])
        finally:
            final.stop()


if __name__ == '__main__':
    unittest.main()
