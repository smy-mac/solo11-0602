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
    def __init__(self, path, level, upper, expected):
        self.path, self.level, self.digest = path, level, expected
        with path.open('rb') as file:
            self.size = os.fstat(file.fileno()).st_size
            if not HEADER.size + 32 <= self.size <= MAX_SIZE:
                raise Corruption(f'invalid segment size: {path.name}')
            magic, version, rows, live, blocks, dlen, blen, vlen = HEADER.unpack(file.read(HEADER.size))
            if (magic != MAGIC or version != 1 or not 1 <= rows <= MAX_IDS or live > rows
                    or blocks != (live + 31) // 32 or dlen != rows * ENTRY.size
                    or blen != blocks * BOX.size or vlen != live * VECTOR.size
                    or HEADER.size + dlen + blen + vlen + 32 != self.size):
                raise Corruption(f'invalid segment header: {path.name}')
            self.offset = HEADER.size + dlen + blen
            ids = [None] * live
            self.directory = file.read(dlen)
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
            self.blocks = tuple(BOX.iter_unpack(file.read(blen)))
            previous_vector = None
            for index, box in enumerate(self.blocks):
                start, count = box[:2]
                if start != index * BLOCK_SIZE or count != min(BLOCK_SIZE, live - start):
                    raise Corruption('invalid block extent')
                self.live = live
                self._positions = None
                vectors = self.read_block(file, box)
                if any(row[0] != ids[start + i] for i, row in enumerate(vectors)):
                    raise Corruption('vector and directory disagree')
                for object_id, *coords in vectors:
                    key = tuple(coords), object_id
                    if previous_vector is not None and key <= previous_vector:
                        raise Corruption('vector payload is out of spatial order')
                    previous_vector = key
                columns = list(zip(*(row[1:] for row in vectors)))
                if tuple(map(min, columns)) != box[2:18] or tuple(map(max, columns)) != box[18:34]:
                    raise Corruption('block bounds disagree with vectors')
            file.seek(0)
            digest = hashlib.sha256()
            remaining = self.size - 32
            while remaining:
                data = file.read(min(65536, remaining))
                if not data:
                    raise Corruption('truncated segment')
                digest.update(data)
                remaining -= len(data)
            if file.read(32) != digest.digest() or digest.hexdigest() != expected:
                raise Corruption('segment checksum mismatch')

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

    def position_records(self):
        """Live (position, id, revision) rows derived from the in-memory directory only."""
        if self._positions is None:
            records = [None] * self.live
            for object_id, revision, pos in ENTRY.iter_unpack(self.directory):
                if pos != TOMBSTONE:
                    records[pos] = (pos, object_id, revision)
            self._positions = tuple(records)
        return self._positions

    def read_vector(self, file, position):
        if position == TOMBSTONE:
            return None
        return self.read_block(file, self.blocks[position // BLOCK_SIZE])[position % BLOCK_SIZE][1:]
