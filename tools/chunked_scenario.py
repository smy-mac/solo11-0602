"""Deterministic seed-91703 interleaving for the chunked-compaction drill.

A single ``random.Random(91703)`` instance owns every vector drawn across the
three opening batches, the paused concurrent update and the final post-task
write, exactly as the rehearsal specifies.  Deletes draw no random numbers.

The module is side-effect free on import and is shared by the runnable
``tools/verify_chunked.py`` rehearsal and the offline regression tests.
"""
import random

SEED = 91703
ZERO = [0] * 16
K = 64

# Revision boundaries produced by the opening three batches.
BATCH_REVISIONS = ((1, 64), (65, 128), (129, 192))
UPDATE_REVISIONS = (193, 195)
POST_WRITE_REVISION = 196
TOTAL_IDS = 144
ADVANCE_LIMIT = 72


def put(object_id, vector):
    return dict(op='put', id=object_id, vector=list(vector))


def delete(object_id):
    return dict(op='delete', id=object_id)


class Scenario:
    """Generates the scripted operations and tracks the authoritative state."""

    def __init__(self, seed=SEED):
        self.rng = random.Random(seed)
        # id -> [revision, vector tuple or None]; None means a durable tombstone.
        self.state = {}
        self.upper = 0

    def vector(self):
        return [self.rng.randint(-32768, 32767) for _ in range(16)]

    def _bookkeep(self, items):
        first = self.upper + 1
        for item in items:
            self.upper += 1
            if item['op'] == 'put':
                self.state[item['id']] = [self.upper, tuple(item['vector'])]
            else:
                self.state[item['id']] = [self.upper, None]
        return dict(first_revision=first, last_revision=self.upper)

    def batch_one(self):
        items = [put(object_id, self.vector()) for object_id in range(0, 64)]
        self._bookkeep(items)
        return items

    def batch_two(self):
        items = [put(object_id, self.vector()) for object_id in range(32, 96)]
        self._bookkeep(items)
        return items

    def batch_three(self):
        # Deletes 16..31 in ascending ID order, then writes 96..143.
        items = [delete(object_id) for object_id in range(16, 32)]
        items += [put(object_id, self.vector()) for object_id in range(96, 144)]
        self._bookkeep(items)
        return items

    def initial_batches(self):
        return [self.batch_one(), self.batch_two(), self.batch_three()]

    def interleaved_update(self):
        # Delete 40, rewrite 18, write 144; vectors continue the same RNG stream.
        items = [delete(40), put(18, self.vector()), put(144, self.vector())]
        self._bookkeep(items)
        return items

    def post_task_write(self, object_id=145):
        items = [put(object_id, self.vector())]
        self._bookkeep(items)
        return items

    def snapshot(self):
        """Deep, immutable-enough copy of the current authoritative state."""
        return {key: (revision, vector) for key, (revision, vector) in self.state.items()}

    @staticmethod
    def expected_neighbors(query, k, state):
        rows = []
        for object_id, (revision, vector) in state.items():
            if vector is None:
                continue
            distance = sum((query[i] - vector[i]) ** 2 for i in range(16))
            rows.append((distance, object_id, revision))
        return sorted(rows)[:k]

    def check_reply(self, reply, query=ZERO, k=K, *, upper, generation=None, state=None):
        state = self.state if state is None else state
        expected = self.expected_neighbors(query, k, state)
        actual = [(row['distance'], row['id'], row['revision']) for row in reply['neighbors']]
        assert actual == expected, f'neighbor mismatch\nactual={actual}\nexpected={expected}'
        assert reply['upper'] == upper, (reply['upper'], upper)
        if generation is not None:
            assert reply['generation'] == generation, (reply['generation'], generation)
        return actual
