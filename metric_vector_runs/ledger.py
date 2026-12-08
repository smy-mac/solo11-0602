"""Durable per-producer numbered batch records.

A ledger is a small, checksummed managed file referenced by the manifest.  It
holds, for every producer that has ever been active, the settled/committed
frontiers and the at-most-eight unsettled successful batches (canonical
operation payload plus the revision range originally allocated).
"""
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import struct

MAGIC = b'MVRLG01\x00'
PRODUCERS = 16
WINDOW = 8
MAX_BATCH = 2**63 - 1
MAX_LEDGER_SIZE = 256 * 1024

HEADER = struct.Struct('<8sIII')            # magic, version, producer count, record count
PRODUCER_ENTRY = struct.Struct('<BQQ')      # producer, settled frontier, committed frontier
RECORD_ENTRY = struct.Struct('<BQQQI')      # producer, batch, first revision, last revision, payload length


class LedgerError(Exception):
    pass


@dataclass(frozen=True)
class Record:
    producer: int
    batch: int
    first: int
    last: int
    payload: bytes


@dataclass(frozen=True)
class LedgerState:
    """Immutable snapshot; every commit builds a fresh replacement."""
    producers: tuple = ()       # sorted (producer, settled, committed)
    records: tuple = ()         # sorted Record by (producer, batch)

    def _row(self, producer):
        for candidate in self.producers:
            if candidate[0] == producer:
                return candidate
        return None

    def settled(self, producer):
        row = self._row(producer)
        return 0 if row is None else row[1]

    def committed(self, producer):
        row = self._row(producer)
        return 0 if row is None else row[2]

    def record(self, producer, batch):
        for candidate in self.records:
            if candidate.producer == producer and candidate.batch == batch:
                return candidate
        return None

    def open_count(self, producer):
        return self.committed(producer) - self.settled(producer)

    def add(self, producer, batch, first, last, payload):
        rows = {pid: [settled, committed] for pid, settled, committed in self.producers}
        settled, committed = rows.get(producer, [0, 0])
        rows[producer] = [settled, committed + 1]
        records = list(self.records)
        records.append(Record(producer, batch, first, last, payload))
        records.sort(key=lambda item: (item.producer, item.batch))
        return LedgerState(tuple((pid, values[0], values[1])
                                 for pid, values in sorted(rows.items())),
                           tuple(records))

    def settle_to(self, producer, frontier):
        rows = tuple((pid, frontier if pid == producer else settled, committed)
                     for pid, settled, committed in self.producers)
        records = tuple(item for item in self.records
                        if not (item.producer == producer and item.batch <= frontier))
        return LedgerState(rows, records)


def write_ledger(path, state):
    digest = hashlib.sha256()
    with path.open('xb') as out:
        def emit(data):
            out.write(data)
            digest.update(data)

        emit(HEADER.pack(MAGIC, 1, len(state.producers), len(state.records)))
        for producer, settled, committed in state.producers:
            emit(PRODUCER_ENTRY.pack(producer, settled, committed))
        for item in state.records:
            emit(RECORD_ENTRY.pack(item.producer, item.batch, item.first, item.last,
                                   len(item.payload)))
            emit(item.payload)
        out.write(digest.digest())
        out.flush()
        os.fsync(out.fileno())
    return digest.hexdigest()


def load_ledger(path, expected, upper):
    try:
        raw = Path(path).read_bytes()
    except OSError as exc:
        raise LedgerError(str(exc)) from exc
    if not HEADER.size + 32 <= len(raw) <= MAX_LEDGER_SIZE:
        raise LedgerError('invalid ledger length')
    if hashlib.sha256(raw[:-32]).digest() != raw[-32:] or hashlib.sha256(raw[:-32]).hexdigest() != expected:
        raise LedgerError('ledger checksum mismatch')
    try:
        magic, version, producer_count, record_count = HEADER.unpack(raw[:HEADER.size])
        if magic != MAGIC or version != 1 or producer_count > PRODUCERS or record_count > PRODUCERS * WINDOW:
            raise LedgerError('invalid ledger header')
        offset = HEADER.size
        producers = []
        previous = 0
        for _ in range(producer_count):
            producer, settled, committed = PRODUCER_ENTRY.unpack_from(raw, offset)
            offset += PRODUCER_ENTRY.size
            if not previous < producer <= PRODUCERS or not 0 <= settled <= committed:
                raise LedgerError('invalid producer frontier')
            producers.append((producer, settled, committed))
            previous = producer
        records = []
        previous_key = (0, 0)
        for _ in range(record_count):
            producer, batch, first, last, length = RECORD_ENTRY.unpack_from(raw, offset)
            offset += RECORD_ENTRY.size
            payload = raw[offset:offset + length]
            offset += length
            if len(payload) != length or not 1 <= length <= 128 * 1024:
                raise LedgerError('truncated ledger payload')
            key = (producer, batch)
            if key <= previous_key or not 1 <= batch <= MAX_BATCH or not 1 <= first <= last <= upper:
                raise LedgerError('invalid ledger record')
            previous_key = key
            records.append(Record(producer, batch, first, last, payload))
        if offset + 32 != len(raw):
            raise LedgerError('ledger length disagrees with sections')
    except struct.error as exc:
        raise LedgerError(f'truncated ledger: {exc}') from exc
    rows = {producer: [settled, committed, set()] for producer, settled, committed in producers}
    for item in records:
        if item.producer not in rows:
            raise LedgerError('record without producer frontier')
        settled, committed, batches = rows[item.producer]
        if not settled < item.batch <= committed:
            raise LedgerError('record outside producer window')
        batches.add(item.batch)
        try:
            operations = json.loads(item.payload.decode('utf-8'))
        except (ValueError, UnicodeDecodeError) as exc:
            raise LedgerError(f'invalid record payload: {exc}') from exc
        if not isinstance(operations, list) or not 1 <= len(operations) <= 64:
            raise LedgerError('invalid record payload shape')
    for producer, settled, committed, batches in (
            (pid, values[0], values[1], values[2]) for pid, values in rows.items()):
        if len(batches) != committed - settled or batches != set(range(settled + 1, committed + 1)):
            raise LedgerError(f'producer {producer} window is not consecutive')
        if len(batches) > WINDOW:
            raise LedgerError(f'producer {producer} exceeds the batch window')
    return LedgerState(tuple(producers), tuple(records))
