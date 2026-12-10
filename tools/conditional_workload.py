"""Fixed inputs and barrier-controlled scenarios for the conditional batch drill."""
import json
import random
import threading
import time

from tools.harness import Peer, delete, put

SEED = 91703
ZERO = [0] * 16
DIMENSIONS = 16
TOTAL = 2048
BATCH = 64
NEW_ID = 2048


def drill_vectors():
    """2,048 vectors: ID 0 all zero, ID 1 all one, rest from one Random(91703)."""
    rng = random.Random(SEED)
    vectors = {}
    vectors[0] = ZERO
    vectors[1] = [1] * DIMENSIONS
    for object_id in range(2, TOTAL):
        vectors[object_id] = [rng.randint(1000, 2000) for _ in range(DIMENSIONS)]
    return vectors


def initial_batches(vectors):
    for start in range(0, TOTAL, BATCH):
        yield [put(key, vectors[key]) for key in range(start, start + BATCH)]


def load(service):
    with Peer(service.port) as writer:
        for items in initial_batches(drill_vectors()):
            writer.ok('apply', items=items)


def expected_neighbors(peer, k=2):
    return peer.ok('knn', vector=ZERO, k=k)['neighbors']


def conditional_request(neighbors, items):
    return json.dumps(dict(op='apply_if', vector=ZERO, k=2, neighbors=neighbors,
                           items=items)).encode() + b'\n'


def drill_modifications():
    return [delete(0), put(NEW_ID, ZERO)]


def far_batches():
    """The four ordinary update batches committed while the request is paused."""
    ranges = (range(2, 18), range(18, 34), range(34, 50), range(50, 66))
    values = (3000, 3001, 3002, 3003)
    return [[put(key, [value] * DIMENSIONS) for key in span] for span, value in zip(ranges, values)]


def compact_until_published(peer):
    """A manual compaction must reach the published terminal state."""
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        job = peer.ok('compact')['job']
        while True:
            status = peer.ok('status', job=job)['job']
            if status['state'] not in ('queued', 'running'):
                break
            time.sleep(0.005)
        if status['state'] == 'published':
            return status
        time.sleep(0.01)
    raise TimeoutError('manual compaction never published')


class AsyncExchange:
    """Send one request on a dedicated peer and expose the reply later."""

    def __init__(self, port):
        self.peer = Peer(port)
        self.thread = None
        self.reply = None
        self.error = None

    def start(self, line):
        def run():
            try:
                self.reply = self.peer.raw(line)
            except Exception as exc:  # surfaced through result()
                self.error = exc

        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()

    def result(self, timeout=20):
        self.thread.join(timeout)
        if self.thread.is_alive():
            raise TimeoutError('conditional request did not finish')
        if self.error is not None:
            raise self.error
        return self.reply

    def close(self):
        self.peer.file.close()
        self.peer.socket.close()


def assert_online_progress_before_resume(barriers, writer, pinned_peer, old_neighbors):
    """The four ordinary batches, compaction and pinned-view query all land first."""
    for items in far_batches():
        writer.ok('apply', items=items)
    compact_until_published(writer)
    old = pinned_peer.ok('knn', vector=ZERO, k=2)['neighbors']
    assert [(row['id'], row['revision'], row['distance']) for row in old] == \
        [(row['id'], row['revision'], row['distance']) for row in old_neighbors], old
    assert not (barriers / 'resume').exists()
