"""Durable, directory-global inventory records.

An inventory is a frozen, ID-ordered scan of one complete committed state.  The
record only names the immutable segment files that make up that state; the
segments themselves stay in place and are protected from compaction reclaim
while the inventory is active.  Records are written atomically with the same
checksum-envelope convention as ``manifest`` so a SIGKILL at any point leaves
either no record (open did not take effect) or one complete record.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

INVENTORY_VERSION = 1
INVENTORY_ID_RE = re.compile(r'[0-9a-f]{32}\Z')
INVENTORY_FILE_RE = re.compile(r'inventory-([0-9a-f]{32})\.json\Z')
INVENTORY_TMP_RE = re.compile(r'inventory-[0-9a-f]{32}\.json\.tmp\Z')

# The record is a few hundred bytes; the reserve also covers its temporary
# file and the directory entry accounting during the atomic replace.
META_RESERVE = 8192
RECORD_LIMIT = 65536


def canonical_json(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()


def envelope(doc) -> bytes:
    payload = canonical_json(doc)
    return hashlib.sha256(payload).hexdigest().encode() + b'\n' + payload


def record_name(inv_id: str) -> str:
    return f'inventory-{inv_id}.json'


@dataclass
class Inventory:
    id: str
    generation: int
    upper: int
    path: Path
    view: object
    record_size: int = 0
    # Lazily materialized, ID-sorted snapshot contents:
    # tuple of (object_id, revision, coords_tuple).
    entries: tuple | None = None
    ids: tuple = field(default=())


def write_record(root: Path, inv_id: str, doc: dict, dir_fd: int) -> int:
    """Durably write ``inventory-<id>.json`` via a fsynced tmp + atomic rename.

    Returns the number of bytes in the final record.  On failure the temporary
    file is removed and the exception propagates; no final record exists.
    """
    payload = envelope(doc)
    tmp = root / f'inventory-{inv_id}.json.tmp'
    try:
        with tmp.open('xb') as out:
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, root / record_name(inv_id))
        os.fsync(dir_fd)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
            os.fsync(dir_fd)
        except OSError:
            pass
        raise
    return len(payload)


def read_record(path: Path) -> dict:
    raw = path.read_bytes()
    if not 0 < len(raw) <= RECORD_LIMIT or b'\n' not in raw:
        raise ValueError('invalid inventory record length')
    digest, payload = raw.split(b'\n', 1)
    if hashlib.sha256(payload).hexdigest().encode() != digest:
        raise ValueError('inventory checksum mismatch')
    doc = json.loads(payload)
    if not isinstance(doc, dict):
        raise ValueError('inventory document is not an object')
    return doc
