"""Immutable, little-endian vector runs."""
import hashlib
import os
import struct

MAX_IDS = 32768
BLOCK_SIZE = 32
TOMBSTONE = 0xffffffff
HEADER = struct.Struct('<8s7I')
ENTRY = struct.Struct('<IQI')
VECTOR = struct.Struct('<I16h')
BOX = struct.Struct('<II32h32s')
MAGIC = b'MVRSEG01'
MAX_SIZE = HEADER.size + MAX_IDS * (ENTRY.size + VECTOR.size) + 1024 * BOX.size + 32


class Corruption(Exception):
    pass


def box_lower(box, query):
    """Squared Euclidean lower bound of a block's bounding box for ``query``."""
    return sum(max(a - x, x - b, 0) ** 2
               for x, a, b in zip(query, box[2:18], box[18:34]))


def write_segment(path, rows):
    """Consume an ID-ordered stream; buffer only the bounded output run for spatial sort."""
    directory, vectors = [], []
    for object_id, revision, vector in rows:
        directory.append((object_id, revision, vector is None))
        if vector is not None:
            vectors.append((vector, object_id))
    vectors.sort()
    positions = {object_id: i for i, (_, object_id) in enumerate(vectors)}
    count = len(vectors)
    blocks = (count + BLOCK_SIZE - 1) // BLOCK_SIZE
    digest = hashlib.sha256()
    with path.open('xb') as out:
        def emit(data):
            out.write(data)
            digest.update(data)

        emit(HEADER.pack(MAGIC, 1, len(directory), count, blocks,
                         len(directory) * ENTRY.size, blocks * BOX.size, count * VECTOR.size))
        for object_id, revision, deleted in directory:
            emit(ENTRY.pack(object_id, revision, TOMBSTONE if deleted else positions[object_id]))
        for start in range(0, count, BLOCK_SIZE):
            group = vectors[start:start + BLOCK_SIZE]
            columns = list(zip(*(vector for vector, _ in group)))
            payload = b''.join(VECTOR.pack(object_id, *vector) for vector, object_id in group)
            emit(BOX.pack(start, len(group), *map(min, columns), *map(max, columns),
                          hashlib.sha256(payload).digest()))
        for vector, object_id in vectors:
            emit(VECTOR.pack(object_id, *vector))
        out.write(digest.digest())
        out.flush()
        os.fsync(out.fileno())
    return digest.hexdigest()


class Segment:
    def __init__(self, path, level, upper, expected, *, recovery=False):
        self.path, self.level, self.digest = path, level, expected
        self.recovery = recovery
        # Per-block verdict: 'ok' means the payload checksum and every semantic
        # cross-check passed; 'damaged' means the block's vectors cannot be
        # trusted and must never be presented as exact data.
        self.block_status = ()
        self.damage = {}
        self.whole_digest_ok = False
        with path.open('rb') as file:
            self.size = os.fstat(file.fileno()).st_size
            if self.size < HEADER.size or self.size > MAX_SIZE:
                raise Corruption(f'invalid segment size: {path.name}')
            header = file.read(HEADER.size)
            if len(header) != HEADER.size:
                raise Corruption(f'truncated segment header: {path.name}')
            magic, version, rows, live, blocks, dlen, blen, vlen = HEADER.unpack(header)
            consistent = (magic == MAGIC and version == 1 and 1 <= rows <= MAX_IDS and live <= rows
                    and blocks == (live + 31) // 32 and dlen == rows * ENTRY.size
                    and blen == blocks * BOX.size and vlen == live * VECTOR.size)
            expected_size = HEADER.size + dlen + blen + vlen + 32
            # The header and its section lengths describe the revision directory,
            # which is the trusted commit relationship; those checks are fatal
            # even in recovery.  A wrong total size only means payload/tail
            # bytes were lost and is downgraded to per-block damage.
            if not consistent or (not recovery and expected_size != self.size) or (
                    recovery and self.size < HEADER.size + dlen + blen):
                raise Corruption(f'invalid segment header: {path.name}')
            self.offset = HEADER.size + dlen + blen
            ids = [None] * live
            directory_data = file.read(dlen)
            if len(directory_data) != dlen:
                raise Corruption(f'truncated revision directory: {path.name}')
            self.directory = directory_data
            previous = -1
            revisions = set()
            for object_id, revision, pos in ENTRY.iter_unpack(self.directory):
                if (not previous < object_id < 2**31 or not 0 < revision <= upper
                        or revision in revisions):
                    raise Corruption('invalid ID or revision directory')
                previous = object_id
                revisions.add(revision)
                if pos != TOMBSTONE:
                    if pos >= live or ids[pos] is not None:
                        raise Corruption('invalid vector position')
                    ids[pos] = object_id
            self.max_revision = max(revisions)
            boxes_data = file.read(blen)
            if len(boxes_data) != blen:
                if not recovery:
                    raise Corruption('truncated bounds directory')
                # Revision relationships are still credible; without bounds every
                # block is treated as damaged with an uninformative lower bound.
                self.blocks = ()
                self.block_status = tuple('damaged' for _ in range(blocks))
                self.damage = {index: 'bounds section truncated' for index in range(blocks)}
            else:
                self.blocks = tuple(BOX.iter_unpack(boxes_data))
                status = []
                chain_key = None
                for index, box in enumerate(self.blocks):
                    start, count = box[:2]
                    try:
                        if start != index * BLOCK_SIZE or count != min(BLOCK_SIZE, live - start):
                            raise Corruption('invalid block extent')
                        vectors = self.read_block(file, box)
                        if any(row[0] != ids[start + i] for i, row in enumerate(vectors)):
                            raise Corruption('vector and directory disagree')
                        local_previous = None
                        for object_id, *coords in vectors:
                            key = tuple(coords), object_id
                            if local_previous is not None and key <= local_previous:
                                raise Corruption('vector payload is out of spatial order')
                            local_previous = key
                        if vectors:
                            first_key = (tuple(vectors[0][1:]), vectors[0][0])
                            if chain_key is not None and first_key <= chain_key:
                                raise Corruption('vector payload is out of spatial order')
                        columns = list(zip(*(row[1:] for row in vectors)))
                        if tuple(map(min, columns)) != box[2:18] or tuple(map(max, columns)) != box[18:34]:
                            raise Corruption('block bounds disagree with vectors')
                        status.append('ok')
                        if vectors:
                            chain_key = (tuple(vectors[-1][1:]), vectors[-1][0])
                    except Corruption as exc:
                        if not recovery:
                            raise
                        status.append('damaged')
                        self.damage[index] = str(exc)
                self.block_status = tuple(status)
            file.seek(0)
            digest = hashlib.sha256()
            remaining = self.size - 32
            digest_complete = True
            while remaining > 0:
                data = file.read(min(65536, remaining))
                if not data:
                    digest_complete = False
                    break
                digest.update(data)
                remaining -= len(data)
            tail = file.read(32)
            whole_ok = digest_complete and len(tail) == 32 and tail == digest.digest()
            self.whole_digest_ok = whole_ok
            if not recovery and (not whole_ok or digest.hexdigest() != expected):
                raise Corruption('segment checksum mismatch')

    @property
    def damaged_blocks(self):
        return tuple(index for index, state in enumerate(self.block_status) if state == 'damaged')

    def block_is_ok(self, index):
        return index < len(self.block_status) and self.block_status[index] == 'ok'

    def rows(self):
        return ENTRY.iter_unpack(self.directory)

    def lookup(self, object_id):
        lo, hi = 0, len(self.directory) // ENTRY.size
        while lo < hi:
            mid = (lo + hi) // 2
            key, revision, pos = ENTRY.unpack_from(self.directory, mid * ENTRY.size)
            if key == object_id:
                return revision, pos
            if key < object_id:
                lo = mid + 1
            else:
                hi = mid
        return 0, TOMBSTONE

    def read_block(self, file, box):
        start, count = box[:2]
        file.seek(self.offset + start * VECTOR.size)
        data = file.read(count * VECTOR.size)
        if len(data) != count * VECTOR.size or hashlib.sha256(data).digest() != box[-1]:
            raise Corruption('block checksum mismatch')
        return tuple(VECTOR.iter_unpack(data))

    def read_vector(self, file, position):
        if position == TOMBSTONE:
            return None
        return self.read_block(file, self.blocks[position // BLOCK_SIZE])[position % BLOCK_SIZE][1:]
