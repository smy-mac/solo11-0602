"""Durable manifest, snapshot leases and the single compaction worker."""
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import bisect
import errno
import fcntl
import hashlib
import heapq
import itertools
import json
import os
from pathlib import Path
import re
import threading
import time
import uuid

from .inventory import (INVENTORY_FILE_RE, INVENTORY_ID_RE, INVENTORY_VERSION,
                        META_RESERVE, RECORD_LIMIT, Inventory, read_record,
                        write_record)
from .segment import (Corruption, MAX_IDS, MAX_SIZE, Segment, TOMBSTONE,
                      write_segment)

QUOTA = 256 * 1024**2
ROOT_SIZE = 65536
MAX_SEGMENTS = 128
LEASE = 30
QUERY_TIMEOUT = 10
JOB_TIMEOUT = 30
UINT64 = 2**64 - 1
MANAGED = re.compile(r'(?:run-[0-9a-f]{32}\.bin(?:\.tmp)?|manifest\.tmp)\Z')
ROOT_ENTRY = re.compile(
    r'(?:run-[0-9a-f]{32}\.bin(?:\.tmp)?|manifest\.tmp|'
    r'inventory-[0-9a-f]{32}\.json(?:\.tmp)?)\Z')
FINAL = re.compile(r'run-[0-9a-f]{32}\.bin\Z')
INVENTORY_FINAL = INVENTORY_FILE_RE


class StoreError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def integer(value, minimum, maximum):
    return type(value) is int and minimum <= value <= maximum


def vector(value):
    if not isinstance(value, (list, tuple)) or len(value) != 16 or not all(
        integer(item, -32768, 32767) for item in value
    ):
        raise StoreError('invalid', 'expected 16 signed 16-bit integer coordinates')
    return tuple(value)


def batch(items):
    if not isinstance(items, list) or not 1 <= len(items) <= 64:
        raise StoreError('invalid', 'expected 1 to 64 operations')
    result = []
    for item in items:
        if not isinstance(item, dict) or not integer(item.get('id'), 0, 2**31 - 1):
            raise StoreError('invalid', 'invalid object ID')
        if item.get('op') == 'put' and item.keys() == {'op', 'id', 'vector'}:
            result.append((item['id'], vector(item['vector'])))
        elif item.get('op') == 'delete' and item.keys() == {'op', 'id'}:
            result.append((item['id'], None))
        else:
            raise StoreError('invalid', 'invalid batch operation')
    return result


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()


@dataclass(frozen=True, eq=False)
class View:
    generation: int
    upper: int
    segments: tuple


class Store:
    def __init__(self, root, *, _test_hook=None):
        self.root = Path(root)
        self.root.mkdir(exist_ok=True)
        self.fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        self.condition = threading.Condition()
        self.views = {}
        self.readers = {}
        self.inventories = {}
        self.job_inputs = ()
        self.retired = set()
        self.jobs = {}
        self.queue = None
        self.job_number = self.reclaimed = self.publications = 0
        self.closing = self.failed = self.closed = False
        self.close_lock = threading.Lock()
        self.reserved = 0
        self.manifest_size = 0
        self.hook = _test_hook or (lambda operation, phase: None)
        try:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise StoreError('busy', 'directory already locked') from exc
            (self.current, self.ids, self.disk,
             recovered_inventories, inventory_only) = self._recover()
            self.inventories = recovered_inventories
            # Segments retained only by a restarted inventory were removed from
            # the manifest; track them as retired so ending the inventory lets
            # the normal collector reclaim them.
            self.retired.update(inventory_only)
        except BaseException:
            os.close(self.fd)
            raise
        self.worker = threading.Thread(target=self._compact_loop, daemon=True)
        self.reaper = threading.Thread(target=self._reap_loop, daemon=True)
        self.worker.start()
        self.reaper.start()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _recover(self):
        entries = {}
        total = 0
        with os.scandir(self.root) as listing:
            for item in listing:
                if (len(entries) >= 1024 or not item.is_file(follow_symlinks=False)
                        or (item.name != 'manifest' and not ROOT_ENTRY.fullmatch(item.name))):
                    raise Corruption('unexpected directory entry or entry limit exceeded')
                entries[item.name] = item.stat(follow_symlinks=False).st_size
                total += entries[item.name]
                if total > QUOTA:
                    raise Corruption('directory exceeds quota')
        if 'manifest' not in entries:
            if entries:
                raise Corruption('manifest missing from nonempty directory')
            # Persist the directory entry before its first commit can be acknowledged.
            parent_fd = os.open(self.root.absolute().parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent_fd)
            finally:
                os.close(parent_fd)
            view = View(0, 0, ())
            self.manifest_size = self._manifest(view)
            return view, set(), self.manifest_size, {}, ()
        if not 0 < entries['manifest'] <= ROOT_SIZE:
            raise Corruption('invalid manifest length')
        try:
            with (self.root / 'manifest').open('rb') as file:
                raw = file.read(ROOT_SIZE + 1)
            digest, payload = raw.split(b'\n', 1)
            if len(raw) > ROOT_SIZE or hashlib.sha256(payload).hexdigest().encode() != digest:
                raise ValueError('manifest checksum')
            doc = json.loads(payload)
            if (not isinstance(doc, dict) or doc.keys() != {'version', 'generation', 'upper', 'segments'}
                    or type(doc['version']) is not int or doc['version'] != 1
                    or not integer(doc['generation'], 0, UINT64)
                    or not integer(doc['upper'], 0, UINT64)
                    or not isinstance(doc['segments'], list) or len(doc['segments']) > MAX_SEGMENTS):
                raise ValueError('manifest fields')
            segments = []
            by_name = {}
            referenced = {'manifest'}
            ids = set()
            for name, level, checksum in doc['segments']:
                if (not FINAL.fullmatch(name) or name not in entries or name in referenced
                        or not integer(level, 0, 2) or not re.fullmatch('[0-9a-f]{64}', checksum)):
                    raise ValueError('manifest segment entry')
                segment = Segment(self.root / name, level, doc['upper'], checksum)
                segments.append(segment)
                by_name[name] = segment
                referenced.add(name)
                ids.update(row[0] for row in segment.rows())
                if len(ids) > MAX_IDS:
                    raise ValueError('registered ID limit')
            if ((doc['generation'] == 0) != (doc['upper'] == 0)
                    or max((s.max_revision for s in segments), default=0) != doc['upper']):
                raise ValueError('invalid manifest state')
        except (ValueError, TypeError, KeyError, RecursionError, OSError) as exc:
            raise Corruption(f'invalid manifest or referenced file: {exc}') from exc
        inventories, inventory_only = self._recover_inventories(entries, by_name, referenced)
        for name in entries.keys() - referenced:
            (self.root / name).unlink()
            total -= entries[name]
        os.fsync(self.fd)
        self.manifest_size = entries['manifest']
        return View(doc['generation'], doc['upper'], tuple(segments)), ids, total, \
            inventories, tuple(inventory_only)

    def _recover_inventories(self, entries, manifest_segments, referenced):
        """Load active inventory records; canonicalize shared segment objects.

        Returns ``(inventories_by_id, inventory_only_segments)``.  Segments
        named by an inventory but absent from the recovered manifest are kept
        (they are the frozen snapshot's history) and seeded into ``retired`` so
        ending the inventory makes the ordinary collector reclaim them.
        """
        names = sorted(name for name in entries if INVENTORY_FINAL.fullmatch(name))
        if len(names) > 1:
            raise Corruption('more than one active inventory record')
        inventories = {}
        inventory_only = []
        for name in names:
            inv_path = self.root / name
            try:
                if not 0 < entries[name] <= RECORD_LIMIT:
                    raise ValueError('invalid inventory record length')
                doc = read_record(inv_path)
                inv_id = INVENTORY_FINAL.fullmatch(name).group(1)
                if (not isinstance(doc, dict)
                        or doc.keys() != {'version', 'id', 'generation', 'upper', 'state', 'segments'}
                        or doc['version'] != INVENTORY_VERSION
                        or doc['id'] != inv_id or not INVENTORY_ID_RE.fullmatch(inv_id)
                        or doc['state'] != 'active'
                        or not integer(doc['generation'], 0, UINT64)
                        or not integer(doc['upper'], 0, UINT64)
                        or not isinstance(doc['segments'], list)
                        or len(doc['segments']) > MAX_SEGMENTS):
                    raise ValueError('inventory document fields')
                view_segments = []
                for ref in doc['segments']:
                    if (not isinstance(ref, (list, tuple)) or len(ref) != 3):
                        raise ValueError('inventory segment entry')
                    seg_name, level, checksum = ref
                    if (not FINAL.fullmatch(seg_name) or seg_name not in entries
                            or not integer(level, 0, 2)
                            or not re.fullmatch('[0-9a-f]{64}', checksum)):
                        raise ValueError('inventory segment reference')
                    shared = manifest_segments.get(seg_name)
                    if shared is not None:
                        if shared.digest != checksum:
                            raise ValueError('inventory segment checksum mismatch')
                        segment = shared
                    else:
                        segment = Segment(self.root / seg_name, level, doc['upper'], checksum)
                        inventory_only.append(segment)
                    view_segments.append(segment)
                    referenced.add(seg_name)
                view = View(doc['generation'], doc['upper'], tuple(view_segments))
                inventories[inv_id] = Inventory(
                    inv_id, doc['generation'], doc['upper'], inv_path, view,
                    record_size=entries[name])
                referenced.add(name)
            except (ValueError, TypeError, KeyError, RecursionError, OSError) as exc:
                raise Corruption(f'invalid inventory record or referenced file {name}: {exc}') from exc
        return inventories, inventory_only

    def _manifest(self, view):
        data = canonical(dict(version=1, generation=view.generation, upper=view.upper,
                              segments=[(s.path.name, s.level, s.digest) for s in view.segments]))
        payload = hashlib.sha256(data).hexdigest().encode() + b'\n' + data
        tmp = self.root / 'manifest.tmp'
        with tmp.open('xb') as file:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
        os.replace(tmp, self.root / 'manifest')
        os.fsync(self.fd)
        return len(payload)

    def _build(self, rows, level, upper):
        path = self.root / f'run-{uuid.uuid4().hex}.bin'
        tmp = path.with_suffix('.bin.tmp')
        try:
            digest = write_segment(tmp, rows)
        except StoreError:
            tmp.unlink(missing_ok=True)
            os.fsync(self.fd)
            raise
        os.replace(tmp, path)
        os.fsync(self.fd)
        return Segment(path, level, upper, digest)

    @contextmanager
    def _request_lock(self, deadline=None):
        timeout = QUERY_TIMEOUT if deadline is None else max(0, deadline - time.monotonic())
        if not self.condition.acquire(timeout=timeout):
            raise StoreError('timeout', 'publication lock deadline exceeded')
        try:
            yield
        finally:
            self.condition.release()

    def _check(self):
        if self.failed or self.closing:
            raise StoreError('unavailable', 'store stopped; reopen to recover')

    def _publish(self, segments, upper, operation):
        if self.current.generation == UINT64:
            raise Corruption('manifest generation exhausted')
        view = View(self.current.generation + 1, upper, segments)
        size = self._manifest(view)
        self.hook(operation, 'manifest_durable')
        self.disk += size - self.manifest_size
        self.manifest_size = size
        self.current = view
        self.condition.notify_all()

    def apply(self, items):
        operations = batch(items)
        with self._request_lock():
            self._check()
            ids = {key for key, _ in operations} - self.ids
            if len(self.ids) + len(ids) > MAX_IDS or self.current.upper + len(operations) > UINT64:
                raise StoreError('capacity', 'registered ID or revision limit')
            if (len(self.current.segments) >= MAX_SEGMENTS
                    or len(self.retired) + len(self.current.segments) >= 1020 or
                    self.disk + self.reserved + 2 * (MAX_SIZE + ROOT_SIZE) > QUOTA):
                raise StoreError('capacity', 'segment or disk quota; release views or compact')
            first = self.current.upper + 1
            upper = first + len(operations) - 1
            winners = {key: (revision, value) for revision, (key, value) in enumerate(operations, first)}
            # The writer owns the publication lock, so its reservation cannot be reused.
            try:
                segment = self._build(((key, *winners[key]) for key in sorted(winners)), 0, upper)
                self.hook('apply', 'segment_durable')
                self.disk += segment.size
                self._publish(self.current.segments + (segment,), upper, 'apply')
                self.ids.update(ids)
            except (OSError, Corruption) as exc:
                self.failed = True
                raise StoreError('unavailable', str(exc)) from exc
            return dict(first_revision=first, last_revision=upper)

    def _expire(self):
        now = time.monotonic()
        for token, (_, deadline) in list(self.views.items()):
            if deadline <= now:
                del self.views[token]

    def pin(self):
        with self._request_lock():
            self._check()
            self._expire()
            if len(self.views) >= 8:
                raise StoreError('busy', 'explicit view limit')
            token = uuid.uuid4().hex
            self.views[token] = self.current, time.monotonic() + LEASE
            return token, self._view_info(self.current)

    def release(self, token):
        with self._request_lock():
            self.views.pop(token, None)
            self._collect()

    # ------------------------------------------------------------------
    # Durable directory-global inventories: a resumable, ID-ordered scan
    # of one complete committed state.  These operations never append
    # revisions and never change the manifest upper bound.
    # ------------------------------------------------------------------

    def inventory_open(self):
        with self._request_lock():
            self._check()
            self._expire()
            if self.inventories:
                raise StoreError('busy', 'an inventory is already active for this directory')
            if self.disk + self.reserved + META_RESERVE > QUOTA:
                raise StoreError('capacity', 'disk quota exceeded; end the inventory or free managed space')
            inv_id = uuid.uuid4().hex
            view = self.current
            doc = dict(version=INVENTORY_VERSION, id=inv_id,
                       generation=view.generation, upper=view.upper, state='active',
                       segments=[[segment.path.name, segment.level, segment.digest]
                                 for segment in view.segments])
            # Test hooks bracket the durable boundary: killing at the first
            # point leaves no record; killing at the second leaves a complete
            # record that recovery loads and can continue.
            self.hook('inventory_open', 'before_durable')
            try:
                size = write_record(self.root, inv_id, doc, self.fd)
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    raise StoreError('capacity', f'cannot persist inventory: {exc}') from exc
                self.failed = True
                raise StoreError('unavailable', f'cannot persist inventory: {exc}') from exc
            self.hook('inventory_open', 'durable')
            inv = Inventory(inv_id, view.generation, view.upper,
                            self.root / f'inventory-{inv_id}.json', view,
                            record_size=size)
            self.inventories[inv_id] = inv
            self.disk += size
            self.condition.notify_all()
            return dict(inventory=inv_id, generation=view.generation, upper=view.upper)

    def inventory_status(self):
        with self._request_lock():
            self._check()
            if not self.inventories:
                return dict(inventory=None, generation=self.current.generation,
                            upper=self.current.upper)
            inv = next(iter(self.inventories.values()))
            return dict(inventory=inv.id, generation=inv.generation, upper=inv.upper)

    def inventory_end(self, inv_id):
        if not isinstance(inv_id, str) or not INVENTORY_ID_RE.fullmatch(inv_id):
            raise StoreError('invalid', 'invalid inventory identifier')
        with self._request_lock():
            self._check()
            inv = self.inventories.get(inv_id)
            if inv is None:
                raise StoreError('inventory_ended',
                                 'inventory is not active; it was ended or never opened')
            self.hook('inventory_end', 'before_durable')
            try:
                inv.path.unlink()
                os.fsync(self.fd)
            except OSError as exc:
                self.failed = True
                raise StoreError('unavailable', f'cannot end inventory: {exc}') from exc
            self.hook('inventory_end', 'durable')
            del self.inventories[inv_id]
            self.disk = max(0, self.disk - inv.record_size)
            self._collect()
            self.condition.notify_all()
            return dict(inventory=inv_id, ended=True,
                        generation=inv.generation, upper=inv.upper)

    def inventory_page(self, inv_id, after=None, limit=64):
        if not isinstance(inv_id, str) or not INVENTORY_ID_RE.fullmatch(inv_id):
            raise StoreError('invalid', 'invalid inventory identifier')
        if type(limit) is not int or not 1 <= limit <= 64:
            raise StoreError('invalid', 'page size must be an integer between 1 and 64')
        if after is not None and (type(after) is not int or not 0 <= after <= 2**31 - 1):
            raise StoreError('invalid', 'cursor must be an integer ID in 0..2147483647')
        deadline = time.monotonic() + QUERY_TIMEOUT
        with self._request_lock(deadline):
            self._check()
            inv = self.inventories.get(inv_id)
            if inv is None:
                raise StoreError('inventory_ended',
                                 'inventory ended or unknown; open a new inventory to scan again')
            # Pin the frozen view for the duration of the read so ending the
            # inventory concurrently cannot unlink its segment files mid-page.
            self.readers[inv.view] = self.readers.get(inv.view, 0) + 1
        try:
            entries = self._inventory_entries(inv, deadline)
            start = bisect.bisect_right(inv.ids, after if after is not None else -1)
            page = entries[start:start + limit]
            has_next = start + limit < len(entries)
            records = [dict(id=object_id, revision=revision, vector=list(coords))
                       for object_id, revision, coords in page]
            return dict(inventory=inv.id, generation=inv.generation, upper=inv.upper,
                        after=after, limit=limit, records=records, has_next=has_next)
        except StoreError:
            raise
        except (OSError, Corruption) as exc:
            with self.condition:
                self.failed = True
            raise StoreError('unavailable', str(exc)) from exc
        finally:
            with self.condition:
                remaining = self.readers.get(inv.view, 1) - 1
                if remaining <= 0:
                    self.readers.pop(inv.view, None)
                else:
                    self.readers[inv.view] = remaining
                self._collect()
                self.condition.notify_all()

    def _inventory_entries(self, inv, deadline):
        if inv.entries is not None:
            return inv.entries

        def indexed_rows(index, segment):
            return ((key, revision, pos, index)
                    for key, revision, pos in segment.rows())

        streams = [indexed_rows(i, segment)
                   for i, segment in enumerate(inv.view.segments)]
        entries = []
        with ExitStack() as stack:
            files = [stack.enter_context(segment.path.open('rb'))
                     for segment in inv.view.segments]
            for key, group in itertools.groupby(heapq.merge(*streams),
                                                key=lambda row: row[0]):
                if time.monotonic() >= deadline:
                    raise StoreError('timeout', 'inventory scan deadline exceeded')
                _key, revision, pos, index = max(group, key=lambda row: row[1])
                if pos == TOMBSTONE:
                    continue
                coords = inv.view.segments[index].read_vector(files[index], pos)
                entries.append((key, revision, coords))
        inv.ids = tuple(row[0] for row in entries)
        inv.entries = tuple(entries)
        return inv.entries

    @staticmethod
    def _view_info(view):
        return dict(generation=view.generation, upper=view.upper)

    def knn(self, query, k, token=None):
        query = vector(query)
        if not integer(k, 1, 64):
            raise StoreError('invalid', 'k must be an integer between 1 and 64')
        deadline = time.monotonic() + QUERY_TIMEOUT
        with self._request_lock(deadline):
            self._check()
            self._expire()
            if sum(self.readers.values()) >= 16:
                raise StoreError('busy', 'query concurrency limit')
            if token is not None and token not in self.views:
                raise StoreError('expired', 'view expired; release before pinning again')
            view = self.current if token is None else self.views[token][0]
            self.readers[view] = self.readers.get(view, 0) + 1
        try:
            result = self._search(view, query, k, deadline)
            with self._request_lock(deadline):
                self._check()
                if time.monotonic() >= deadline:
                    raise StoreError('timeout', 'query deadline exceeded')
            return result
        except (OSError, Corruption) as exc:
            with self.condition:
                self.failed = True
            raise StoreError('unavailable', str(exc)) from exc
        finally:
            with self.condition:
                self.readers[view] -= 1
                if not self.readers[view]:
                    del self.readers[view]
                self._collect()
                self.condition.notify_all()

    def _search(self, view, query, k, deadline):
        def lower(box):
            return sum(max(a - x, x - b, 0)**2 for x, a, b in zip(query, box[2:18], box[18:34]))

        pending = []
        for index, segment in enumerate(view.segments):
            if time.monotonic() >= deadline:
                raise StoreError('timeout', 'query deadline exceeded')
            pending.extend((lower(box), index, i) for i, box in enumerate(segment.blocks))
        pending.sort()
        best = []
        visited = skipped = distances = 0
        with ExitStack() as stack:
            files = {}
            for bound, index, block_index in pending:
                if time.monotonic() >= deadline:
                    raise StoreError('timeout', 'query deadline exceeded')
                if len(best) == k and bound > -best[0][0]:
                    skipped = len(pending) - visited
                    break
                segment = view.segments[index]
                if index not in files:
                    files[index] = stack.enter_context(segment.path.open('rb'))
                visited += 1
                for key, *coords in segment.read_block(files[index], segment.blocks[block_index]):
                    revision, _ = segment.lookup(key)
                    if any(other.lookup(key)[0] > revision for other in view.segments if other is not segment):
                        continue
                    distances += 1
                    distance = sum((a - b)**2 for a, b in zip(query, coords))
                    candidate = (-distance, -key, revision)
                    if len(best) < k:
                        heapq.heappush(best, candidate)
                    elif candidate > best[0]:
                        heapq.heapreplace(best, candidate)
        if time.monotonic() >= deadline:
            raise StoreError('timeout', 'query deadline exceeded')
        return dict(**self._view_info(view), visited_blocks=visited, skipped_blocks=skipped,
                    distance_calculations=distances,
                    neighbors=[dict(id=-key, revision=rev, distance=-dist)
                               for dist, key, rev in sorted(best, reverse=True)])

    def _protected(self):
        protected = set(self.job_inputs)
        views = itertools.chain(self.readers,
                                (view for view, _ in self.views.values()),
                                (inv.view for inv in self.inventories.values()))
        for view in views:
            protected.update(view.segments)
        return protected

    def _collect(self):
        if self.failed or self.closed:
            return
        obsolete = self.retired - self._protected()
        try:
            for segment in obsolete:
                segment.path.unlink()
            if obsolete:
                os.fsync(self.fd)
            reclaimed = sum(segment.size for segment in obsolete)
            self.reclaimed += reclaimed
            self.disk -= reclaimed
            self.retired.difference_update(obsolete)
        except OSError:
            self.failed = True

    def _reap_loop(self):
        with self.condition:
            while not self.closing:
                self._expire()
                self._collect()
                wait = min((deadline for _, deadline in self.views.values()),
                           default=time.monotonic() + 0.25) - time.monotonic()
                self.condition.wait(max(0, min(wait, 0.25)))

    def compact(self):
        with self._request_lock():
            self._check()
            if self.queue is not None:
                raise StoreError('busy', 'a manual job is already queued')
            self.job_number += 1
            self.queue = self.job_number, time.monotonic() + JOB_TIMEOUT
            self.jobs[self.job_number] = {'state': 'queued'}
            while len(self.jobs) > 64:
                del self.jobs[next(iter(self.jobs))]
            self.condition.notify_all()
            return self.job_number

    def status(self, job=None):
        with self._request_lock():
            self._check()
            if job is not None and (not integer(job, 1, UINT64) or job not in self.jobs):
                raise StoreError('invalid', 'unknown job')
            active_inventory = next(iter(self.inventories.values()), None)
            return dict(**self._view_info(self.current),
                        levels=[sum(s.level == i for s in self.current.segments) for i in range(3)],
                        active=bool(self.job_inputs), queued=self.queue is not None,
                        job=self.jobs[job].copy() if job is not None else None,
                        publications=self.publications,
                        inventory=active_inventory.id if active_inventory else None,
                        inventory_upper=active_inventory.upper if active_inventory else None,
                        protected_bytes=sum(s.size for s in self._protected()),
                        reclaimed_bytes=self.reclaimed, managed_bytes=self.disk,
                        reserved_bytes=self.reserved, registered_ids=len(self.ids))

    def _select(self, manual):
        segments = self.current.segments
        for level in (2, 1, 0):
            group = tuple(s for s in segments if s.level == level)
            if len(group) >= 4:
                return group[:4], min(level + 1, 2)
        if manual and len(segments) >= 2:
            group = segments[:4]
            return group, min(max(s.level for s in group) + 1, 2)
        return (), 0

    @staticmethod
    def _merge(inputs, deadline):
        with ExitStack() as stack:
            files = [stack.enter_context(s.path.open('rb')) for s in inputs]

            def indexed_rows(index, segment):
                return ((key, revision, pos, index) for key, revision, pos in segment.rows())

            merged = heapq.merge(*(indexed_rows(i, s) for i, s in enumerate(inputs)))
            for key, group in itertools.groupby(merged, key=lambda row: row[0]):
                if time.monotonic() >= deadline:
                    raise StoreError('timeout', 'compaction deadline exceeded')
                _, revision, pos, index = max(group, key=lambda row: row[1])
                yield key, revision, inputs[index].read_vector(files[index], pos)

    def _compact_loop(self):
        while True:
            with self.condition:
                if self.closing:
                    return
                if self.failed:
                    self.condition.wait()
                    continue
                job, deadline = self.queue or (None, time.monotonic() + JOB_TIMEOUT)
                inputs, level = self._select(job is not None)
                if self.disk + MAX_SIZE + ROOT_SIZE > QUOTA or not inputs:
                    if job is not None:
                        self.jobs[job] = {'state': 'capacity' if inputs else 'noop'}
                        self.queue = None
                    self.condition.wait(0.1)
                    continue
                self.queue = None
                if job is not None:
                    self.jobs[job] = {'state': 'running'}
                self.job_inputs = inputs
                self.reserved = MAX_SIZE + ROOT_SIZE
                upper = self.current.upper
            candidate = None
            state = 'failed'
            try:
                candidate = self._build(self._merge(inputs, deadline), level, upper)
                self.hook('compact', 'segment_durable')
                with self.condition:
                    self._check()
                    if time.monotonic() >= deadline:
                        raise StoreError('timeout', 'compaction deadline exceeded')
                    if not all(s in self.current.segments for s in inputs):
                        raise StoreError('stale', 'compaction inputs changed')
                    survivors = tuple(s for s in self.current.segments if s not in inputs)
                    self.disk += candidate.size
                    self._publish(survivors + (candidate,), self.current.upper, 'compact')
                    self.retired.update(inputs)
                    self.publications += 1
                    state = 'published'
            except StoreError as exc:
                state = exc.code
                with self.condition:
                    if not self.failed:
                        # A timed-out stream may have left an incomplete temporary file.
                        # Its path is cleaned in _build before the reservation is released.
                        if candidate is not None:
                            try:
                                candidate.path.unlink()
                                os.fsync(self.fd)
                            except OSError:
                                self.failed = True
            except (OSError, Corruption):
                with self.condition:
                    self.failed = True
            finally:
                with self.condition:
                    if job is not None:
                        self.jobs[job] = {'state': state, 'generation': self.current.generation}
                    self.job_inputs = ()
                    self.reserved = 0
                    self._collect()
                    self.condition.notify_all()

    def close(self):
        deadline = time.monotonic() + QUERY_TIMEOUT + JOB_TIMEOUT
        with self.close_lock:
            if self.closed:
                return
            with self._request_lock(deadline):
                self.closing = True
                self.views.clear()
                self.condition.notify_all()
                if not self.condition.wait_for(lambda: not self.readers,
                                               timeout=max(0, deadline - time.monotonic())):
                    raise StoreError('timeout', 'readers did not stop')
            for thread in (self.worker, self.reaper):
                thread.join(max(0, deadline - time.monotonic()))
                if thread.is_alive():
                    raise StoreError('timeout', 'worker did not stop')
            with self.condition:
                self._collect()
                self.closed = True
                os.close(self.fd)


# Alternative embedded-API spellings for the inventory surface.
Store.open_inventory = Store.inventory_open
Store.start_inventory = Store.inventory_open
Store.begin_inventory = Store.inventory_open
Store.snapshot_open = Store.inventory_open
Store.scan_open = Store.inventory_open
Store.inventory_start = Store.inventory_open
Store.inventory_begin = Store.inventory_open
Store.inventory_scan = Store.inventory_page
Store.inventory_read = Store.inventory_page
Store.scan_page = Store.inventory_page
Store.inventory_close = Store.inventory_end
Store.inventory_stop = Store.inventory_end
Store.inventory_info = Store.inventory_status
