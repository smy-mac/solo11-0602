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

from .segment import Corruption, MAX_IDS, MAX_SIZE, Segment, write_segment

QUOTA = 256 * 1024**2
ROOT_SIZE = 65536
TASK_STATE_LIMIT = 1 << 20
MAX_SEGMENTS = 128
LEASE = 30
QUERY_TIMEOUT = 10
JOB_TIMEOUT = 30
TASK_LIMIT_MIN = 1
TASK_LIMIT_MAX = 32768
UINT64 = 2**64 - 1
MANAGED = re.compile(
    r'(?:run-[0-9a-f]{32}\.bin(?:\.tmp)?|task-[0-9a-f]{32}\.json(?:\.tmp)?|manifest\.tmp)\Z')
FINAL = re.compile(r'run-[0-9a-f]{32}\.bin\Z')
TASK_STATE = re.compile(r'task-([0-9a-f]{32})\.json\Z')
TASK_PHASES = ('running', 'ready', 'publishing', 'published')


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


class ChunkTask:
    """A resumable consolidation over a frozen tuple of input segments.

    ``completed`` is the number of leading distinct input IDs whose winner
    adjudication has been durably committed in ``parts``.  The task is driven
    one advance at a time; nothing advances it without a client request.
    """

    def __init__(self, task_id, path, doc=None):
        self.id = task_id
        self.path = Path(path)
        self.size = 0
        self.total = 0
        self.completed = 0
        self.phase = 'running'
        self.upper = 0
        self.inputs = ()        # runtime tuple[Segment]
        self.input_doc = ()     # durable [[name, level, digest], ...]
        self.order = ()         # frozen ascending distinct input IDs
        self.parts = ()         # durable part segment names
        self.part_segments = () # runtime tuple[Segment]
        self.final = None       # runtime Segment while publishing/published
        self.final_name = None
        self.flight = None      # nonce of the advance currently running in-process

    def doc(self):
        return dict(version=1, id=self.id, total=self.total, completed=self.completed,
                    phase=self.phase, upper=self.upper, inputs=list(self.input_doc),
                    parts=list(self.parts), final=self.final_name)

    def info(self, view):
        return dict(task=self.id, total=self.total, completed=self.completed,
                    remaining=self.total - self.completed,
                    published=self.phase == 'published', phase=self.phase,
                    advancing=self.flight is not None,
                    generation=view.generation, upper=view.upper)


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
        self.chunk_tasks = {}
        self.entry_count = 0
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
        self.entry_count = len(entries)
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
            self.entry_count = 1
            self.disk = self.manifest_size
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
            segments_by_name = {}
            for name, level, checksum in doc['segments']:
                if (not FINAL.fullmatch(name) or name not in entries or name in referenced
                        or not integer(level, 0, 2) or not re.fullmatch('[0-9a-f]{64}', checksum)):
                    raise ValueError('manifest segment entry')
                segment = Segment(self.root / name, level, doc['upper'], checksum)
                segments.append(segment)
                segments_by_name[name] = segment
                referenced.add(name)
                ids.update(row[0] for row in segment.rows())
                if len(ids) > MAX_IDS:
                    raise ValueError('registered ID limit')
            if ((doc['generation'] == 0) != (doc['upper'] == 0)
                    or max((s.max_revision for s in segments), default=0) != doc['upper']):
                raise ValueError('invalid manifest state')
        except (ValueError, TypeError, KeyError, RecursionError, OSError) as exc:
            raise Corruption(f'invalid manifest or referenced file: {exc}') from exc

        task_docs = []
        for name in sorted(entries):
            match = TASK_STATE.fullmatch(name)
            if match:
                task_docs.append((name, match.group(1), self._read_task_doc(name, entries[name])))
        task_referenced = set()
        for name, _task_id, tdoc in task_docs:
            # The state record itself is always kept.  Task-owned run artifacts
            # are only protected while the task still needs them; a published
            # record's final segment is owned by the manifest afterwards.
            task_referenced.add(name)
            if tdoc['phase'] != 'published':
                task_referenced.update(tdoc['parts'])
                if tdoc['final'] is not None:
                    task_referenced.add(tdoc['final'])
        referenced |= task_referenced

        removed = 0
        for name in entries.keys() - referenced:
            (self.root / name).unlink()
            total -= entries[name]
            removed += 1
        if removed:
            os.fsync(self.fd)
        self.entry_count -= removed
        self.manifest_size = entries['manifest']
        self.disk = total

        tasks = {}
        for name, task_id, tdoc in task_docs:
            task = ChunkTask(task_id, self.root / name)
            task.size = entries[name]
            task.total = tdoc['total']
            task.completed = tdoc['completed']
            task.phase = tdoc['phase']
            task.upper = tdoc['upper']
            task.input_doc = tuple(tuple(item) for item in tdoc['inputs'])
            task.parts = tuple(tdoc['parts'])
            task.final_name = tdoc['final']

            if tdoc['phase'] == 'published':
                # Historical input segment names may already be reclaimed by a
                # later compaction/restart; the record is only a progress token.
                task.order = ()
                task.inputs = ()
                task.final = segments_by_name.get(tdoc['final']) if tdoc['final'] else None
                tasks[task.id] = task
                continue

            if tdoc['phase'] == 'publishing' and tdoc['final'] in segments_by_name:
                # Killed after the manifest swap (the publish commit is durable)
                # but before the task record was marked published.  Reconcile;
                # the frozen inputs have just been replaced and may be deleted.
                task.phase = 'published'
                task.completed = task.total
                task.parts = ()
                task.part_segments = ()
                task.inputs = ()
                task.final = segments_by_name[tdoc['final']]
                self._write_task_state(task)
                for pname in tdoc['parts']:
                    try:
                        (self.root / pname).unlink()
                    except FileNotFoundError:
                        pass
                    self.disk -= entries.get(pname, 0)
                    self.entry_count -= 1
                if tdoc['parts']:
                    os.fsync(self.fd)
                tasks[task.id] = task
                continue

            # Unfinished: every frozen input must still be a current segment.
            input_segments = []
            for iname, level, checksum in task.input_doc:
                segment = segments_by_name.get(iname)
                if segment is None or segment.level != level or segment.digest != checksum:
                    raise Corruption(f'chunk task {task_id} input segment missing or changed: {iname}')
                input_segments.append(segment)
            task.inputs = tuple(input_segments)

            order = sorted({row[0] for segment in task.inputs for row in segment.rows()})
            if len(order) != task.total or not 0 <= task.completed <= task.total:
                raise Corruption(f'chunk task {task_id} progress does not match its frozen input')
            task.order = tuple(order)
            part_segments = []
            covered = 0
            for pname in task.parts:
                if not FINAL.fullmatch(pname) or pname not in entries:
                    raise Corruption(f'chunk task {task_id} durable part missing: {pname}')
                part = Segment(self.root / pname, 0, doc['upper'], None)
                part_segments.append(part)
                part_ids = [row[0] for row in part.rows()]
                if part_ids != list(task.order[covered:covered + len(part_ids)]):
                    raise Corruption(f'chunk task {task_id} part does not match its progress slice')
                covered += len(part_ids)
            if covered != task.completed:
                raise Corruption(f'chunk task {task_id} completed count disagrees with durable parts')
            task.part_segments = tuple(part_segments)
            if task.final_name is not None:
                if not FINAL.fullmatch(task.final_name) or task.final_name not in entries:
                    raise Corruption(f'chunk task {task_id} final artifact missing')
                task.final = Segment(self.root / task.final_name, 2, doc['upper'], None)
            tasks[task.id] = task
        self.chunk_tasks = tasks
        return View(doc['generation'], doc['upper'], tuple(segments)), ids, self.disk

    def _read_task_doc(self, name, size):
        if not 0 < size <= TASK_STATE_LIMIT:
            raise Corruption('invalid chunk task state length')
        try:
            with (self.root / name).open('rb') as file:
                raw = file.read(TASK_STATE_LIMIT + 1)
            digest, payload = raw.split(b'\n', 1)
            if (len(raw) > TASK_STATE_LIMIT
                    or hashlib.sha256(payload).hexdigest().encode() != digest):
                raise ValueError('task state checksum')
            tdoc = json.loads(payload)
            expected_keys = {'version', 'id', 'total', 'completed', 'phase', 'upper',
                             'inputs', 'parts', 'final'}
            match = TASK_STATE.fullmatch(name)
            if (not isinstance(tdoc, dict) or set(tdoc) != expected_keys
                    or type(tdoc['version']) is not int or tdoc['version'] != 1
                    or type(tdoc['id']) is not str or match is None or tdoc['id'] != match.group(1)
                    or not integer(tdoc['total'], 0, MAX_IDS)
                    or not integer(tdoc['completed'], 0, MAX_IDS)
                    or tdoc['completed'] > tdoc['total']
                    or tdoc['phase'] not in TASK_PHASES
                    or not integer(tdoc['upper'], 0, UINT64)
                    or not isinstance(tdoc['inputs'], list) or not tdoc['inputs']
                    or not isinstance(tdoc['parts'], list)
                    or not all(isinstance(p, str) and FINAL.fullmatch(p) for p in tdoc['parts'])
                    or len(set(tdoc['parts'])) != len(tdoc['parts'])
                    or (tdoc['final'] is not None
                        and (not isinstance(tdoc['final'], str) or not FINAL.fullmatch(tdoc['final'])))):
                raise ValueError('task state fields')
            input_names = set()
            for item in tdoc['inputs']:
                if (not isinstance(item, list) or len(item) != 3
                        or not isinstance(item[0], str) or not FINAL.fullmatch(item[0])
                        or not integer(item[1], 0, 2)
                        or not isinstance(item[2], str) or not re.fullmatch('[0-9a-f]{64}', item[2])
                        or item[0] in input_names):
                    raise ValueError('task input entry')
                input_names.add(item[0])
            if tdoc['phase'] == 'published' and (tdoc['completed'] != tdoc['total']
                                                 or tdoc['final'] is None):
                raise ValueError('published task state')
            return tdoc
        except (ValueError, TypeError, KeyError, RecursionError, OSError) as exc:
            raise Corruption(f'invalid chunk task state: {name}: {exc}') from exc

    def _write_task_state(self, task):
        data = canonical(task.doc())
        payload = hashlib.sha256(data).hexdigest().encode() + b'\n' + data
        tmp = task.path.with_name(task.path.name + '.tmp')
        with tmp.open('xb') as file:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
        os.replace(tmp, task.path)
        os.fsync(self.fd)
        new_size = len(payload)
        self.disk += new_size - task.size
        task.size = new_size
        return new_size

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
        for task in self.chunk_tasks.values():
            # Frozen inputs stay on disk for the whole unfinished task even if
            # another publication retires them; selection excludes them too.
            if task.phase != 'published':
                protected.update(task.inputs)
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
                        reserved_bytes=self.reserved, registered_ids=len(self.ids),
                        active_chunk_task=self._active_chunk_id())

    def _active_chunk_id(self):
        for task in self.chunk_tasks.values():
            if task.phase != 'published':
                return task.id
        return None

    def task_begin(self):
        """Accept one resumable consolidation over the segments current now.

        The frozen input is the manifest segment tuple at acceptance; later
        batches create new segments and never enlarge this task's scope.
        """
        deadline = time.monotonic() + QUERY_TIMEOUT
        with self._request_lock(deadline):
            self._check()
            # An ordinary compaction may have selected the current segments just
            # before acceptance and be building outside the lock.  Wait for the
            # single worker to reach quiescence so the frozen tuple never shares
            # inputs with a merge that is about to publish and retire them.
            if not self.condition.wait_for(
                    lambda: self.queue is None and not self.job_inputs,
                    timeout=max(0.0, deadline - time.monotonic())):
                raise StoreError('busy', 'a compaction is in progress; retry task_begin')
            self._check()
            if self._active_chunk_id() is not None:
                raise StoreError('busy', 'a chunked compaction task is already unfinished')
            inputs = tuple(self.current.segments)
            if not inputs:
                raise StoreError('invalid', 'no segment input available for a chunked task')
            if self.entry_count >= 1024:
                raise StoreError('capacity', 'directory entry limit reached')
            if self.disk + self.reserved + 2 * (MAX_SIZE + ROOT_SIZE) > QUOTA:
                raise StoreError('capacity', 'disk quota; release views or reclaim files first')
            order = tuple(sorted({row[0] for segment in inputs for row in segment.rows()}))
            task_id = uuid.uuid4().hex
            task = ChunkTask(task_id, self.root / f'task-{task_id}.json')
            task.total = len(order)
            task.order = order
            task.upper = self.current.upper
            task.inputs = inputs
            task.input_doc = tuple((s.path.name, s.level, s.digest) for s in inputs)
            self._write_task_state(task)
            self.chunk_tasks[task.id] = task
            self.condition.notify_all()
            return task.info(self.current)

    def task_status(self, task_id=None):
        with self._request_lock():
            self._check()
            if task_id is None:
                task = next((t for t in self.chunk_tasks.values()
                              if t.phase != 'published'), None)
                if task is None:
                    return dict(task=None, total=0, completed=0, remaining=0,
                                published=True, phase='none', advancing=False,
                                generation=self.current.generation, upper=self.current.upper)
            else:
                if not isinstance(task_id, str) or not re.fullmatch(r'[0-9a-f]{32}', task_id):
                    raise StoreError('invalid', 'unknown chunked task')
                task = self.chunk_tasks.get(task_id)
                if task is None:
                    raise StoreError('invalid', 'unknown chunked task')
            return task.info(self.current)

    def task_step(self, task_id, expected, limit):
        """Advance one chunk.

        ``expected`` is the durably completed count the caller believes in; the
        claim is compare-and-set under the publication lock, so concurrent or
        stale advances cannot move progress.  The call processes exactly
        ``min(limit, remaining)`` distinct frozen IDs and commits their
        adjudicated rows durably before returning.  The final advance also
        publishes the consolidated segment.
        """
        if not isinstance(task_id, str) or not re.fullmatch(r'[0-9a-f]{32}', task_id):
            raise StoreError('invalid', 'unknown chunked task')
        if not integer(expected, 0, UINT64):
            raise StoreError('invalid', 'expected completed count is invalid')
        if not integer(limit, TASK_LIMIT_MIN, TASK_LIMIT_MAX):
            raise StoreError('invalid', 'limit must be an integer from 1 to 32768')
        with self._request_lock():
            self._check()
            task = self.chunk_tasks.get(task_id)
            if task is None:
                raise StoreError('invalid', 'unknown chunked task')
            if task.phase == 'published':
                raise StoreError('conflict', 'chunked task is already published')
            if task.flight is not None:
                raise StoreError('busy', 'another advance for this task is in progress')
            if expected != task.completed:
                raise StoreError(
                    'conflict',
                    f'stale expected progress: task has {task.completed} durable completed IDs, '
                    f'request carried {expected}')
            remaining = task.total - task.completed
            count = min(limit, remaining)
            start = task.completed
            artifacts = (1 if count else 0) + (1 if start + count == task.total else 0)
            if self.entry_count + artifacts > 1024:
                raise StoreError('capacity', 'directory entry limit would be exceeded')
            if self.disk + self.reserved + 2 * (MAX_SIZE + ROOT_SIZE) > QUOTA:
                # Prior committed progress is untouched; the client may retry
                # after space is freed.
                raise StoreError('capacity', 'disk quota insufficient for this advance')
            nonce = uuid.uuid4().hex
            task.flight = nonce
            slice_ids = task.order[start:start + count]
        try:
            if count == 0:
                # Recovery reached the full count but the publish did not commit.
                return self._chunk_finalize(task)
            rows = self._adjudicate_chunk(task, slice_ids)
            # Test/control boundary: real work has happened; progress is not yet
            # durable.  A pause or SIGKILL here leaves the boundary at ``start``.
            self.hook('chunk_step', 'before_durable')
            try:
                part = self._build(rows, 0, task.upper)
            except (OSError, Corruption) as exc:
                with self.condition:
                    self.failed = True
                raise StoreError('unavailable', str(exc)) from exc
            with self._request_lock():
                self._check()
                if task.flight != nonce:
                    raise StoreError('busy', 'advance claim was superseded')
                new_completed = start + count
                task.part_segments = task.part_segments + (part,)
                task.parts = task.parts + (part.path.name,)
                task.completed = new_completed
                task.phase = 'running' if new_completed < task.total else 'ready'
                self.disk += part.size
                self.entry_count += 1
                self._write_task_state(task)  # durable progress boundary
                result = dict(task=task.id, total=task.total, completed=new_completed,
                              remaining=task.total - new_completed, processed=count,
                              limit=limit, published=False,
                              generation=self.current.generation, upper=self.current.upper)
            # Kill boundary after progress is durable but before the reply.
            self.hook('chunk_step', 'after_durable')
            if new_completed < task.total:
                return result
            final = self._chunk_finalize(task)
            final['processed'] = count
            final['limit'] = limit
            return final
        except StoreError:
            raise
        except (OSError, Corruption) as exc:
            with self.condition:
                self.failed = True
            raise StoreError('unavailable', str(exc)) from exc
        finally:
            with self.condition:
                if task.flight == nonce:
                    task.flight = None
                self.condition.notify_all()

    def _adjudicate_chunk(self, task, object_ids):
        """Decide the winning revision for each frozen ID; every ID counts."""
        rows = []
        with ExitStack() as stack:
            files = [stack.enter_context(segment.path.open('rb')) for segment in task.inputs]
            for object_id in object_ids:
                best_revision = 0
                best_index = -1
                best_position = 0
                for index, segment in enumerate(task.inputs):
                    revision, position = segment.lookup(object_id)
                    if revision > best_revision:
                        best_revision, best_index, best_position = revision, index, position
                if best_index < 0:
                    raise Corruption(f'chunk task input lost ID {object_id}')
                winner = task.inputs[best_index]
                vector = winner.read_vector(files[best_index], best_position)
                rows.append((object_id, best_revision, vector))
        return rows

    def _chunk_finalize(self, task):
        """Assemble committed slices into one segment and publish the swap."""
        rows = []
        for part in task.part_segments:
            with part.path.open('rb') as handle:
                for object_id, revision, position in part.rows():
                    rows.append((object_id, revision, part.read_vector(handle, position)))
        if len(rows) != task.total:
            raise StoreError('stale', 'committed chunk results are incomplete')
        level = min(2, max((segment.level for segment in task.inputs), default=0) + 1)
        try:
            candidate = self._build(rows, level, self.current.upper)
        except (OSError, Corruption) as exc:
            with self.condition:
                self.failed = True
            raise StoreError('unavailable', str(exc)) from exc
        self.hook('chunk_publish', 'segment_durable')
        input_names = {segment.path.name for segment in task.inputs}
        with self._request_lock():
            self._check()
            if any(name not in {s.path.name for s in self.current.segments} for name in input_names):
                raise StoreError('stale', 'chunk task input segments are no longer current')
            old_final = task.final
            replacing = old_final is not None and old_final.path.name != candidate.path.name
            if self.entry_count + (0 if replacing else 1) > 1024:
                candidate.path.unlink(missing_ok=True)
                raise StoreError('capacity', 'directory entry limit would be exceeded')
            task.final = candidate
            task.final_name = candidate.path.name
            task.phase = 'publishing'
            self.disk += candidate.size
            self.entry_count += 1
            self._write_task_state(task)
            if replacing:
                # Superseded candidate from an attempt that died before publish.
                try:
                    old_final.path.unlink()
                    os.fsync(self.fd)
                except OSError:
                    self.failed = True
                self.disk -= old_final.size
                self.entry_count -= 1
        # Kill boundary immediately before the manifest swap becomes durable.
        self.hook('chunk_publish', 'before_manifest')
        with self._request_lock():
            self._check()
            if any(name not in {s.path.name for s in self.current.segments} for name in input_names):
                raise StoreError('stale', 'chunk task input segments are no longer current')
            survivors = tuple(s for s in self.current.segments if s.path.name not in input_names)
            # _publish durably replaces the manifest; its manifest_durable hook
            # is the kill boundary immediately after publication takes effect.
            self._publish(survivors + (candidate,), self.current.upper, 'chunk_publish')
            self.retired.update(task.inputs)
            self.publications += 1
            part_names = task.parts
            part_sizes = {part.path.name: part.size for part in task.part_segments}
            task.phase = 'published'
            task.completed = task.total
            task.parts = ()
            task.part_segments = ()
            self._write_task_state(task)
            for name in part_names:
                try:
                    (self.root / name).unlink()
                except OSError:
                    self.failed = True
                    raise StoreError('unavailable', f'failed to remove chunk artifact {name}')
                self.disk -= part_sizes.get(name, 0)
                self.entry_count -= 1
            os.fsync(self.fd)
            self._collect()
            self.condition.notify_all()
            return dict(task=task.id, total=task.total, completed=task.total, remaining=0,
                        processed=0, published=True,
                        generation=self.current.generation, upper=self.current.upper,
                        segment=candidate.path.name)

    def _chunk_input_names(self):
        return {segment.path.name for task in self.chunk_tasks.values()
                if task.phase != 'published' for segment in task.inputs}

    def _select(self, manual):
        segments = self.current.segments
        locked = self._chunk_input_names()
        for level in (2, 1, 0):
            group = tuple(s for s in segments if s.level == level and s.path.name not in locked)
            if len(group) >= 4:
                return group[:4], min(level + 1, 2)
        if manual and len(segments) >= 2:
            group = tuple(s for s in segments if s.path.name not in locked)
            if len(group) >= 2:
                return group[:4], min(max(s.level for s in group) + 1, 2)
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
