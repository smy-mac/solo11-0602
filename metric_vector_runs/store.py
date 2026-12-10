"""Durable manifest, snapshot leases and the single compaction worker."""
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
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

from .segment import BLOCK_SIZE, Corruption, MAX_IDS, MAX_SIZE, Segment, write_segment

QUOTA = 256 * 1024**2
ROOT_SIZE = 65536
MAX_SEGMENTS = 128
LEASE = 30
QUERY_TIMEOUT = 10
JOB_TIMEOUT = 30
UINT64 = 2**64 - 1
MANAGED = re.compile(r'(?:run-[0-9a-f]{32}\.bin(?:\.tmp)?|manifest\.tmp)\Z')
FINAL = re.compile(r'run-[0-9a-f]{32}\.bin\Z')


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


def expected_neighbors(items, k):
    if not isinstance(items, list) or not 0 <= len(items) <= k:
        raise StoreError('invalid', 'expected between 0 and k neighbors')
    result = []
    previous = None
    seen = set()
    for item in items:
        if not isinstance(item, dict) or item.keys() != {'id', 'revision', 'distance'}:
            raise StoreError('invalid', 'invalid expected neighbor')
        object_id, revision, distance = item['id'], item['revision'], item['distance']
        if not integer(object_id, 0, 2**31 - 1) or not integer(revision, 1, UINT64) \
                or not integer(distance, 0, UINT64) or object_id in seen:
            raise StoreError('invalid', 'invalid expected neighbor')
        ordering = (-distance, -object_id)
        if previous is not None and ordering >= previous:
            raise StoreError('invalid', 'neighbors must follow kNN distance then ID order')
        previous = ordering
        seen.add(object_id)
        result.append((object_id, revision, distance))
    return tuple(result)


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
            self.current, self.ids, self.disk = self._recover()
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
                        or (item.name != 'manifest' and not MANAGED.fullmatch(item.name))):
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
            return view, set(), self.manifest_size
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
            referenced = {'manifest'}
            ids = set()
            for name, level, checksum in doc['segments']:
                if (not FINAL.fullmatch(name) or name not in entries or name in referenced
                        or not integer(level, 0, 2) or not re.fullmatch('[0-9a-f]{64}', checksum)):
                    raise ValueError('manifest segment entry')
                segment = Segment(self.root / name, level, doc['upper'], checksum)
                segments.append(segment)
                referenced.add(name)
                ids.update(row[0] for row in segment.rows())
                if len(ids) > MAX_IDS:
                    raise ValueError('registered ID limit')
            if ((doc['generation'] == 0) != (doc['upper'] == 0)
                    or max((s.max_revision for s in segments), default=0) != doc['upper']):
                raise ValueError('invalid manifest state')
        except (ValueError, TypeError, KeyError, RecursionError, OSError) as exc:
            raise Corruption(f'invalid manifest or referenced file: {exc}') from exc
        for name in entries.keys() - referenced:
            (self.root / name).unlink()
            total -= entries[name]
        os.fsync(self.fd)
        self.manifest_size = entries['manifest']
        return View(doc['generation'], doc['upper'], tuple(segments)), ids, total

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
            return self._commit(operations, 'apply')

    def _commit(self, operations, operation):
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
            self.hook(operation, 'segment_durable')
            self.disk += segment.size
            self._publish(self.current.segments + (segment,), upper, operation)
            self.ids.update(ids)
        except (OSError, Corruption) as exc:
            self.failed = True
            raise StoreError('unavailable', str(exc)) from exc
        return dict(first_revision=first, last_revision=upper)

    def apply_conditional(self, query, k, neighbors, items):
        query = vector(query)
        if not integer(k, 1, 64):
            raise StoreError('invalid', 'k must be an integer between 1 and 64')
        expected = expected_neighbors(neighbors, k)
        operations = batch(items)
        deadline = time.monotonic() + QUERY_TIMEOUT
        scanned_revisions = set()
        block_reads = 0

        def observer(segment, block_index, _rows):
            nonlocal block_reads
            block_reads += 1
            # Capture every live revision housed in this block from directory
            # metadata; payload contents themselves never need re-reading.
            scanned_revisions.update(row[2] for row in segment.position_records()
                                     if row is not None
                                     and row[0] // BLOCK_SIZE == block_index)
            self.hook('apply_if', 'block_read')
            if block_reads == 1:
                self.hook('apply_if', 'first_block_read')

        with self._request_lock(deadline):
            self._check()
            self._expire()
            if sum(self.readers.values()) >= 16:
                raise StoreError('busy', 'query concurrency limit')
            view = self.current
            self.readers[view] = self.readers.get(view, 0) + 1
        try:
            result = self._search(view, query, k, deadline, observer=observer)
            actual = tuple((row['id'], row['revision'], row['distance'])
                           for row in result['neighbors'])
            if actual != expected:
                raise StoreError('conflict', 'neighbors no longer match the pinned expectation')
            with self._request_lock(deadline):
                self._check()
                if time.monotonic() >= deadline:
                    raise StoreError('timeout', 'conditional request deadline exceeded')
                self._recheck_condition(view, query, k, expected, scanned_revisions)
                return self._commit(operations, 'apply_if')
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

    def _recheck_condition(self, view, query, k, expected, scanned_revisions):
        """Metadata-only re-evaluation against the current committed manifest.

        Revisions are immutable: a revision whose payload block was visited during
        the deciding search still describes exactly the same vectors even after a
        compaction rewrote its segment, so segment merges and generation advances
        cannot by themselves invalidate the condition. A live winner carrying an
        unvisited revision is always suspicious; when the result was shorter than k
        any such winner can enter, otherwise only blocks whose bounding-box lower
        bound could beat the worst expected neighbor need to reject the request.
        """
        def lower(box):
            return sum(max(a - x, x - b, 0)**2 for x, a, b in zip(query, box[2:18], box[18:34]))

        view_revisions = set()
        for segment in view.segments:
            for _, revision, _ in segment.rows():
                view_revisions.add(revision)
        current_winners = {}
        for segment in self.current.segments:
            for object_id, revision, pos in segment.rows():
                if pos != 0xffffffff and (object_id not in current_winners
                                          or revision > current_winners[object_id]):
                    current_winners[object_id] = revision
        expected_ids = {object_id for object_id, _, _ in expected}
        full = len(expected) == k
        worst = expected[-1][2] if expected else None
        for object_id, revision in current_winners.items():
            if revision in scanned_revisions or revision in view_revisions:
                continue
            if object_id in expected_ids:
                raise StoreError('conflict', 'expected neighbor was rewritten')
            # A result shorter than k admits every live vector, so any unvisited
            # winner can change it; the bounding-box shortcut only applies to full
            # results, where a block unable to reach the worst entry is irrelevant.
            if not full:
                raise StoreError('conflict', 'unvisited vector can enter the result')
            for segment in self.current.segments:
                found = segment.lookup(object_id)
                if found[0] != revision or found[1] == 0xffffffff:
                    continue
                block_index = found[1] // BLOCK_SIZE
                if lower(segment.blocks[block_index]) <= worst:
                    raise StoreError('conflict', 'a closer vector may have appeared')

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

    @staticmethod
    def _view_info(view):
        return dict(generation=view.generation, upper=view.upper)

    def knn(self, query, k, token=None, *, observer=None):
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
            result = self._search(view, query, k, deadline, observer=observer)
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

    def _search(self, view, query, k, deadline, *, observer=None):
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
                box = segment.blocks[block_index]
                rows = segment.read_block(files[index], box)
                if observer is not None:
                    observer(segment, block_index, rows)
                for key, *coords in rows:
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
        for view in itertools.chain(self.readers, (view for view, _ in self.views.values())):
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
            return dict(**self._view_info(self.current),
                        levels=[sum(s.level == i for s in self.current.segments) for i in range(3)],
                        active=bool(self.job_inputs), queued=self.queue is not None,
                        job=self.jobs[job].copy() if job is not None else None,
                        publications=self.publications,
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
