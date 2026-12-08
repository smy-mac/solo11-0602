"""Deterministic partial-corruption drill scenarios shared by the unittest
regression (``tests.test_recovery``) and the standalone offline verifier
(``tools/verify_recovery.py``).

All scenarios use the fixed 64-vector dataset from the task specification:

* IDs 0..31:  (1000, 0, 0, ...)              revision id + 1
* IDs 32..63: (-1000, id - 32, 0, ...)       revision id + 1

The spatial layout puts IDs 32..63 in payload block 0 and IDs 0..31 in
block 1, so corrupting the committed payloads of IDs 32..63 damages exactly
the first block while the revision directory and the manifest stay intact.
"""
import hashlib
import json
import os
import signal
import time
from pathlib import Path

from tools.harness import Oracle, Peer, Service, put, wait_for
from metric_vector_runs.segment import ENTRY, HEADER, TOMBSTONE, VECTOR

ZERO = [0] * 16
Q_POS = [1000] + [0] * 15
Q_NEG10 = [-1000, 10] + [0] * 14
Q_3000 = [3000] + [0] * 15

RECOVERY_MARKER = 'systems-recovery-v1'


# ---------------------------------------------------------------------------
# Deterministic data
# ---------------------------------------------------------------------------

def deterministic_items():
    """One 64-item batch, IDs increasing; revisions 1..64."""
    items = []
    for object_id in range(64):
        if object_id < 32:
            vector = [1000] + [0] * 15
        else:
            vector = [-1000, object_id - 32] + [0] * 14
        items.append(put(object_id, vector))
    return items


def repair_items():
    """Canonical repair batch for IDs 32..63 (32 ops, revisions 65..96 when
    it is the first batch after the initial 64).

    Even IDs are deleted; odd IDs keep their second coordinate and move the
    first coordinate to -2000.
    """
    items = []
    for object_id in range(32, 64):
        if object_id % 2 == 0:
            items.append(dict(op='delete', id=object_id))
        else:
            items.append(put(object_id, [-2000, object_id - 32] + [0] * 14))
    return items


def id64_item():
    return put(64, Q_3000)


def expected_oracle():
    """Oracle pre-fed with the canonical history through revision 97."""
    oracle = Oracle()
    oracle.apply(deterministic_items(), dict(first_revision=1, last_revision=64))
    oracle.apply(repair_items(), dict(first_revision=65, last_revision=96))
    oracle.apply([id64_item()], dict(first_revision=97, last_revision=97))
    return oracle


# ---------------------------------------------------------------------------
# Corruption helpers (run while the service is stopped)
# ---------------------------------------------------------------------------

def find_run(root):
    runs = [p for p in Path(root).glob('run-*.bin') if p.is_file()]
    if len(runs) != 1:
        raise AssertionError(f'expected exactly one committed segment in {root}, got {runs}')
    return runs[0]


def segment_layout(run):
    data = run.read_bytes()
    magic, version, rows, live, blocks, dlen, blen, vlen = HEADER.unpack(data[:HEADER.size])
    if magic != b'MVRSEG01':
        raise AssertionError('bad segment magic during corruption setup')
    payload_offset = HEADER.size + dlen + blen
    directory = data[HEADER.size:HEADER.size + dlen]
    entries = {oid: (revision, pos) for oid, revision, pos in ENTRY.iter_unpack(directory)}
    return data, entries, payload_offset


def corrupt_id_payloads(root, target_ids, *, fill=b'\x00'):
    """Overwrite the coordinate bytes of the named committed payload records.

    The revision directory is used to locate each record's spatial position,
    so the corruption hits exactly the requested IDs.  Block checksums, the
    segment tail digest and the manifest are left untouched: commit state is
    preserved while vector payloads become unverifiable.
    """
    root = Path(root)
    run = find_run(root)
    _, entries, payload_offset = segment_layout(run)
    data = bytearray(run.read_bytes())
    damaged = []
    for object_id in target_ids:
        revision, pos = entries[object_id]
        if pos == TOMBSTONE:
            continue
        record_offset = payload_offset + pos * VECTOR.size
        # VECTOR = <u32 ID><16 i16 coordinates>; destroy coordinates only.
        data[record_offset + 4:record_offset + VECTOR.size] = fill * (VECTOR.size - 4)
        damaged.append(dict(id=object_id, revision=revision, position=pos))
    run.write_bytes(data)
    return dict(path=run, size=run.stat().st_size, damaged=damaged)


def corrupt_manifest_garbage(root):
    """Replace the commit root with bytes that fail checksum/JSON validation."""
    manifest = Path(root) / 'manifest'
    manifest.write_bytes(b'corrupt commit root without a valid checksum line\n')


def rewrite_manifest(root, mutate):
    manifest = Path(root) / 'manifest'
    digest, payload = manifest.read_bytes().split(b'\n', 1)
    doc = json.loads(payload)
    mutate(doc)
    data = json.dumps(doc, sort_keys=True, separators=(',', ':')).encode()
    manifest.write_bytes(hashlib.sha256(data).hexdigest().encode() + b'\n' + data)


def corrupt_manifest_upper(root, upper):
    """A manifest with a valid outer checksum but untrustworthy state."""
    rewrite_manifest(root, lambda doc: doc.update(upper=upper))


def corrupt_revision_directory(root, object_id=42):
    """Tamper one revision-directory entry and repair the segment + manifest
    checksums, so only the revision relationship is untrustworthy."""
    root = Path(root)
    run = find_run(root)
    data = bytearray(run.read_bytes())
    _, entries, _ = segment_layout(run)
    revision, pos = entries[object_id]
    # Locate the exact ENTRY record by iterating with offsets.
    header = HEADER.unpack(bytes(data[:HEADER.size]))
    dlen = header[5]  # directory section bytes (tuple: magic, version, rows, live, blocks, dlen, ...)
    directory_start = HEADER.size
    found = None
    for index, (oid, rev, p) in enumerate(ENTRY.iter_unpack(
            bytes(data[directory_start:directory_start + dlen]))):
        if oid == object_id:
            found = directory_start + index * ENTRY.size
            break
    assert found is not None
    # XOR the revision u64 (ENTRY offset 4..12); it becomes out of range or
    # duplicate relative to the remaining directory.
    data[found + 4:found + 12] = bytes(b ^ 0xFF for b in data[found + 4:found + 12])
    tail_digest = hashlib.sha256(bytes(data[:-32])).digest()
    data[-32:] = tail_digest
    run.write_bytes(data)
    rewrite_manifest(root, lambda doc: doc['segments'].__setitem__(
        0, [run.name, doc['segments'][0][1], tail_digest.hex()]))


def snapshot(root):
    root = Path(root)
    return {p.name: p.read_bytes() for p in root.iterdir() if p.is_file()}


# ---------------------------------------------------------------------------
# Small process/protocol helpers
# ---------------------------------------------------------------------------

def wait_hit(path, expected, timeout=25):
    path = Path(path)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            text = path.read_text()
            if text == expected:
                return text
        time.sleep(0.005)
    raise TimeoutError(f'barrier hit {path} ({expected}) not reached')


def wait_job(peer, job, timeout=30):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        reply = peer.ok('status', job=job)
        last = reply['job']
        if last['state'] not in ('queued', 'running'):
            return reply
        time.sleep(0.01)
    raise TimeoutError(f'job {job} did not terminate: {last}')


def timed_call(peer, op, **values):
    line = json.dumps(dict(op=op, **values)).encode() + b'\n'
    start, end, reply = peer.exchange(line)
    return reply, end


def stop_service(service):
    try:
        return service.stop()
    except Exception:
        try:
            service.stop(signal.SIGKILL)
        except Exception:
            pass
        raise


# ---------------------------------------------------------------------------
# Setup: healthy deterministic directory written by the production service
# ---------------------------------------------------------------------------

def prepare_deterministic(base):
    """Create ``base/data`` with the 64-vector dataset and stop cleanly."""
    base = Path(base)
    base.mkdir(parents=True, exist_ok=True)
    root = base / 'data'
    service = Service(root).ready()
    try:
        with Peer(service.port) as peer:
            reply = peer.ok('apply', items=deterministic_items())
            assert (reply['first_revision'], reply['last_revision']) == (1, 64), reply
    finally:
        code = service.stop()
    assert code == 0, code
    return root


# ---------------------------------------------------------------------------
# Main online pause drill (one independent round)
# ---------------------------------------------------------------------------

def run_pause_drill(base):
    """The full controlled-pause online progress scenario.

    Uses exactly three client connections: pinned fixed-view reader, writer
    (repair batch before the pause; ID 64 during the pause) and current-view
    querier.  The compaction is held at the ``compact-segment_durable``
    barrier (candidate durable, manifest not switched) while all paused-window
    replies are collected and timestamped.
    """
    base = Path(base)
    barriers = base / 'barriers'
    barriers.mkdir(parents=True, exist_ok=True)
    root = prepare_deterministic(base)
    damage = corrupt_id_payloads(root, range(32, 64))
    s0_path = damage['path']
    s0_size = damage['size']

    service = Service(root, instrument=barriers, recovery=True).ready()
    report = dict(kind=RECOVERY_MARKER, round_dir=str(base), checks=[], events=[])
    pinned = writer = querier = None
    try:
        pinned = Peer(service.port)
        writer = Peer(service.port)
        querier = Peer(service.port)

        pin = pinned.ok('pin')
        assert pin['generation'] == 1 and pin['upper'] == 64, pin
        report['pin'] = pin

        repair = writer.ok('apply', items=repair_items())
        assert (repair['first_revision'], repair['last_revision']) == (65, 96), repair
        report['repair_batch'] = repair

        pre = querier.ok('knn', vector=Q_NEG10, k=1)
        assert pre['neighbors'][0] == dict(id=41, revision=74, distance=1000001), pre
        report['pre_pause_current_top1'] = pre['neighbors'][0]

        arm = barriers / 'compact-segment_durable'
        arm.touch()
        job = writer.ok('compact')['job']
        wait_hit(barriers / 'hit', 'compact-segment_durable')
        pause_started = time.monotonic_ns()

        replies = {}
        r, end = timed_call(pinned, 'knn', vector=Q_POS, k=1)
        replies['fixed_pos'] = (r, end)
        report['events'].append(dict(name='fixed_pos', end_ns=end, ok=r.get('ok'),
                                     error=r.get('error')))
        assert r['ok'] and r['neighbors'][0] == dict(id=0, revision=1, distance=0), r
        assert r['generation'] == pin['generation'] and r['upper'] == pin['upper'], r

        r, end = timed_call(pinned, 'knn', vector=Q_NEG10, k=1)
        replies['fixed_neg'] = (r, end)
        report['events'].append(dict(name='fixed_neg', end_ns=end, ok=r.get('ok'),
                                     error=r.get('error')))
        assert not r['ok'] and r['error'] == 'unavailable', r

        r, end = timed_call(writer, 'apply', items=[id64_item()])
        replies['write_id64'] = (r, end)
        report['events'].append(dict(name='write_id64', end_ns=end, ok=r.get('ok'),
                                     first=r.get('first_revision'), last=r.get('last_revision')))
        assert r['ok'] and (r['first_revision'], r['last_revision']) == (97, 97), r

        r, end = timed_call(querier, 'knn', vector=Q_NEG10, k=1)
        replies['current_neg'] = (r, end)
        report['events'].append(dict(name='current_neg', end_ns=end, ok=r.get('ok'),
                                     top=r['neighbors'][0] if r.get('ok') else None,
                                     error=r.get('error')))
        assert r['ok'] and r['neighbors'][0] == dict(id=41, revision=74, distance=1000001), r

        r, end = timed_call(querier, 'knn', vector=Q_3000, k=1)
        replies['current_3000'] = (r, end)
        report['events'].append(dict(name='current_3000', end_ns=end, ok=r.get('ok'),
                                     top=r['neighbors'][0] if r.get('ok') else None))
        assert r['ok'] and r['neighbors'][0] == dict(id=64, revision=97, distance=0), r

        resume_ns = time.monotonic_ns()
        (barriers / 'resume').touch()
        report['pause_started_ns'] = pause_started
        report['resume_ns'] = resume_ns
        report['online_progress'] = all(end_ns < resume_ns for _, end_ns in replies.values())
        assert report['online_progress'], report['events']

        final_job = wait_job(writer, job)
        assert final_job['job']['state'] == 'published', final_job
        report['compaction_job'] = final_job['job']

        status = writer.ok('status')
        report['status_after_compact'] = {k: status[k] for k in (
            'generation', 'upper', 'levels', 'recovery', 'damaged_blocks',
            'degraded_segments', 'protected_bytes', 'reclaimed_bytes', 'publications')}
        # The pinned fixed view still occupies the damaged original segment.
        assert s0_path.exists(), 'damaged segment vanished while still pinned'
        assert status['protected_bytes'] >= s0_size, status
        report['damaged_segment_protected_by_pin'] = True

        pinned.ok('release')
        wait_for(lambda: not s0_path.exists(), timeout=10)
        status = writer.ok('status')
        assert status['protected_bytes'] == 0, status
        assert status['reclaimed_bytes'] >= s0_size, status
        report['reclaimed_after_release_bytes'] = status['reclaimed_bytes']
        report['damaged_segment_reclaimed'] = True
    finally:
        for peer in (pinned, writer, querier):
            if peer is not None:
                peer.__exit__(None, None, None)
        code = stop_service(service)
        report['recovery_service_exit'] = code
        report['recovery_service_rss_kib'] = getattr(service, 'rss', 0)
    assert code == 0, code

    # Ordinary startup (no recovery flag) must read the fully repaired state.
    normal = Service(root)
    normal.ready()
    oracle = expected_oracle()
    try:
        with Peer(normal.port) as peer:
            full = peer.ok('knn', vector=ZERO, k=64)
            oracle.check(full, ZERO, 64)
            assert peer.ok('knn', vector=Q_POS, k=1)['neighbors'][0] == \
                dict(id=0, revision=1, distance=0)
            assert peer.ok('knn', vector=Q_NEG10, k=1)['neighbors'][0] == \
                dict(id=41, revision=74, distance=1000001)
            assert peer.ok('knn', vector=Q_3000, k=1)['neighbors'][0] == \
                dict(id=64, revision=97, distance=0)
            report['normal_restart_status'] = {k: peer.ok('status')[k] for k in (
                'generation', 'upper', 'levels', 'recovery', 'damaged_blocks')}
    finally:
        report['normal_service_exit'] = normal.stop()
        report['normal_service_rss_kib'] = getattr(normal, 'rss', 0)
    assert report['normal_service_exit'] == 0
    report['passed'] = True
    return report


# ---------------------------------------------------------------------------
# SIGKILL on both sides of the repair compaction publication
# ---------------------------------------------------------------------------

def run_kill_round(base, phase):
    """phase is 'segment_durable' (before publication) or
    'manifest_durable' (after the commit root is durable but before the job
    state is visible as terminal)."""
    base = Path(base)
    barriers = base / 'barriers'
    barriers.mkdir(parents=True, exist_ok=True)
    root = prepare_deterministic(base)
    corrupt_id_payloads(root, range(32, 64))

    service = Service(root, instrument=barriers, recovery=True).ready()
    report = dict(kind=RECOVERY_MARKER, phase=phase)
    try:
        with Peer(service.port) as writer:
            repair = writer.ok('apply', items=repair_items())
            assert (repair['first_revision'], repair['last_revision']) == (65, 96), repair
            id64 = writer.ok('apply', items=[id64_item()])
            assert (id64['first_revision'], id64['last_revision']) == (97, 97), id64

            (barriers / f'compact-{phase}').touch()
            job = writer.ok('compact')['job']
            wait_hit(barriers / 'hit', f'compact-{phase}')
            report['hit'] = (barriers / 'hit').read_text()
            code = service.stop(signal.SIGKILL)
            report['kill_exit'] = code
            report['killed_service_rss_kib'] = getattr(service, 'rss', 0)
            assert code == -signal.SIGKILL, code
    except BaseException:
        stop_service(service)
        raise

    if phase == 'segment_durable':
        restarted = Service(root, recovery=True)
        restart_mode = 'recovery'
    else:
        restarted = Service(root)
        restart_mode = 'normal'
    restarted.ready()
    report['restart_mode'] = restart_mode
    try:
        with Peer(restarted.port) as peer:
            status = peer.ok('status')
            report['after_restart'] = {k: status[k] for k in (
                'generation', 'upper', 'recovery', 'damaged_blocks', 'levels')}
            assert status['upper'] == 97, status
            assert peer.ok('knn', vector=Q_3000, k=1)['neighbors'][0] == \
                dict(id=64, revision=97, distance=0)
            assert peer.ok('knn', vector=Q_POS, k=1)['neighbors'][0] == \
                dict(id=0, revision=1, distance=0)
            top = peer.ok('knn', vector=Q_NEG10, k=1)['neighbors'][0]
            assert top == dict(id=41, revision=74, distance=1000001), top

            if phase == 'segment_durable':
                job = peer.ok('compact')['job']
                final = wait_job(peer, job)
                assert final['job']['state'] == 'published', final
                report['repair_compaction'] = final['job']
        assert restarted.stop() == 0
        report['restart_service_rss_kib'] = getattr(restarted, 'rss', 0)

        normal = Service(root)
        normal.ready()
        oracle = expected_oracle()
        extra = [put(70, [7000, 0] + [0] * 14), put(71, [7001, 0] + [0] * 14)]
        with Peer(normal.port) as peer:
            oracle.check(peer.ok('knn', vector=ZERO, k=64), ZERO, 64)
            batch = peer.ok('apply', items=extra)
            assert (batch['first_revision'], batch['last_revision']) == (98, 99), batch
            oracle.apply(extra, batch)
            job = peer.ok('compact')['job']
            final = wait_job(peer, job)
            assert final['job']['state'] == 'published', final
        assert normal.stop() == 0
        report['batch_service_rss_kib'] = getattr(normal, 'rss', 0)

        again = Service(root)
        again.ready()
        try:
            with Peer(again.port) as peer:
                oracle.check(peer.ok('knn', vector=ZERO, k=64), ZERO, 64)
                assert peer.ok('knn', vector=[7000, 0] + [0] * 14, k=1)['neighbors'][0] == \
                    dict(id=70, revision=98, distance=0)
                assert peer.ok('knn', vector=[7001, 0] + [0] * 14, k=1)['neighbors'][0] == \
                    dict(id=71, revision=99, distance=0)
                report['final_status'] = {k: peer.ok('status')[k] for k in (
                    'generation', 'upper', 'levels', 'recovery', 'damaged_blocks')}
                assert peer.ok('status')['upper'] == 99
        finally:
            report['final_service_exit'] = again.stop()
            report['final_service_rss_kib'] = getattr(again, 'rss', 0)
    finally:
        try:
            restarted.stop()
        except Exception:
            pass
    report['passed'] = True
    return report


# ---------------------------------------------------------------------------
# Refusal matrix: normal startup always refuses damage; recovery startup still
# refuses when the commit root or revision relationships are not credible.
# ---------------------------------------------------------------------------

def run_refusal_matrix(base):
    base = Path(base)
    cases = []

    # 1. Payload damage, ordinary startup: must refuse and preserve evidence.
    root = prepare_deterministic(base / 'normal-refuse')
    damage = corrupt_id_payloads(root, range(32, 64))
    before = snapshot(root)
    service = Service(root)
    code = service.reap(20)
    stderr = service.stderr.read_text()
    markers = ('checksum mismatch', 'invalid', 'corrupt', 'manifest', 'revision directory')
    cases.append(dict(name='normal_start_refuses_payload_damage', exit=code,
                      stderr=stderr[-400:],
                      refused=code == 1 and any(marker in stderr.lower() for marker in markers)))
    assert code == 1, stderr
    assert before == snapshot(root), 'startup mutated the damaged directory'
    try:
        service.stop()
    except Exception:
        pass

    # 2. Same damage with explicit recovery: opens and serves intact data.
    root2 = prepare_deterministic(base / 'recovery-opens')
    corrupt_id_payloads(root2, range(32, 64))
    service2 = Service(root2, recovery=True).ready()
    try:
        with Peer(service2.port) as peer:
            reply = peer.ok('knn', vector=Q_POS, k=1)
            assert reply['neighbors'][0] == dict(id=0, revision=1, distance=0), reply
            bad = peer.call('knn', vector=Q_NEG10, k=1)
            assert not bad['ok'] and bad['error'] == 'unavailable', bad
        cases.append(dict(name='recovery_opens_damaged_payload', passed=True))
    finally:
        service2.stop()

    # 3. Garbage manifest even with recovery enabled: refuse + preserve.
    root3 = prepare_deterministic(base / 'manifest-garbage')
    corrupt_id_payloads(root3, range(32, 64))
    corrupt_manifest_garbage(root3)
    before3 = snapshot(root3)
    service3 = Service(root3, recovery=True)
    code3 = service3.reap(20)
    stderr3 = service3.stderr.read_text()
    cases.append(dict(name='recovery_refuses_garbage_manifest', exit=code3,
                      stderr=stderr3[-400:], refused=code3 == 1))
    assert code3 == 1, stderr3
    assert before3 == snapshot(root3)
    try:
        service3.stop()
    except Exception:
        pass

    # 4. Valid outer manifest checksum but inconsistent commit state.
    root4 = prepare_deterministic(base / 'manifest-state')
    corrupt_id_payloads(root4, range(32, 64))
    corrupt_manifest_upper(root4, 999)
    before4 = snapshot(root4)
    service4 = Service(root4, recovery=True)
    code4 = service4.reap(20)
    stderr4 = service4.stderr.read_text()
    cases.append(dict(name='recovery_refuses_inconsistent_manifest_state', exit=code4,
                      stderr=stderr4[-400:], refused=code4 == 1 and 'invalid manifest state' in stderr4))
    assert code4 == 1, stderr4
    assert before4 == snapshot(root4)
    try:
        service4.stop()
    except Exception:
        pass

    # 5. Tampered revision directory with recomputed checksums.
    root5 = prepare_deterministic(base / 'directory-tamper')
    corrupt_id_payloads(root5, range(32, 64))
    corrupt_revision_directory(root5, 42)
    before5 = snapshot(root5)
    service5 = Service(root5, recovery=True)
    code5 = service5.reap(20)
    stderr5 = service5.stderr.read_text()
    cases.append(dict(name='recovery_refuses_tampered_revision_directory', exit=code5,
                      stderr=stderr5[-400:], refused=code5 == 1
                      and ('invalid ID or revision directory' in stderr5
                           or 'revision' in stderr5.lower())))
    assert code5 == 1, stderr5
    assert before5 == snapshot(root5)
    try:
        service5.stop()
    except Exception:
        pass

    return dict(kind=RECOVERY_MARKER, cases=cases, passed=True)


# ---------------------------------------------------------------------------
# Single-record damage: the contract allows either a verified ID 42 answer or
# an explicit unavailable; this implementation quarantines the whole block.
# ---------------------------------------------------------------------------

def run_single_id_case(base):
    base = Path(base)
    root = prepare_deterministic(base)
    damage = corrupt_id_payloads(root, [63])
    service = Service(root, recovery=True).ready()
    report = dict(kind=RECOVERY_MARKER, damaged=damage['damaged'])
    try:
        with Peer(service.port) as peer:
            good = peer.ok('knn', vector=Q_POS, k=1)
            assert good['neighbors'][0] == dict(id=0, revision=1, distance=0), good
            neg = peer.call('knn', vector=Q_NEG10, k=1)
            report['negative_query'] = neg
            if neg.get('ok'):
                top = neg['neighbors'][0]
                report['verified_id42'] = top == dict(id=42, revision=43, distance=0)
                assert report['verified_id42'], top
            else:
                assert neg['error'] == 'unavailable', neg
                report['returned_unavailable'] = True
    finally:
        report['exit'] = service.stop()
    assert report['exit'] == 0
    report['passed'] = True
    return report


# ---------------------------------------------------------------------------
# Partial repair: an un-repaired damaged winner must block compaction rather
# than silently dropping its revision or letting older vectors resurface.
# ---------------------------------------------------------------------------

def run_partial_repair_case(base):
    base = Path(base)
    root = prepare_deterministic(base)
    corrupt_id_payloads(root, range(32, 64))
    service = Service(root, recovery=True).ready()
    report = dict(kind=RECOVERY_MARKER)
    oracle = Oracle()
    oracle.apply(deterministic_items(), dict(first_revision=1, last_revision=64))
    try:
        with Peer(service.port) as writer:
            # Repair only ID 42 first: its winning payload is healthy now, but
            # 31 other damaged winners remain unresolved.
            first = writer.ok('apply', items=[put(42, Q_NEG10)])
            assert (first['first_revision'], first['last_revision']) == (65, 65), first
            oracle.apply([put(42, Q_NEG10)], first)

            blocked = writer.call('knn', vector=Q_NEG10, k=1)
            assert not blocked['ok'] and blocked['error'] == 'unavailable', blocked
            report['query_after_partial_repair'] = blocked.get('error')

            job = writer.ok('compact')['job']
            final = wait_job(writer, job)
            assert final['job']['state'] == 'unavailable', final
            report['partial_compaction_state'] = final['job']['state']

            status = writer.ok('status')
            assert status['upper'] == 65 and status['damaged_blocks'] >= 1, status
            assert writer.ok('knn', vector=Q_POS, k=1)['neighbors'][0]['id'] == 0

            # The canonical 32-object repair batch is also the proof that the
            # instance stays writable after the rejected compaction.  It brings
            # the total L0 segments to three (below the automatic threshold).
            full = writer.ok('apply', items=repair_items())
            assert (full['first_revision'], full['last_revision']) == (66, 97), full
            oracle.apply(repair_items(), full)
            report['final_negative_top'] = writer.ok(
                'knn', vector=Q_NEG10, k=1)['neighbors'][0]
            oracle.check(writer.ok('knn', vector=Q_NEG10, k=64), Q_NEG10, 64)

            job = writer.ok('compact')['job']
            final = wait_job(writer, job)
            assert final['job']['state'] == 'published', final
            report['repair_compaction_state'] = final['job']['state']
            status = writer.ok('status')
            assert status['damaged_blocks'] == 0, status
    finally:
        report['exit'] = service.stop()
    assert report['exit'] == 0

    normal = Service(root)
    normal.ready()
    try:
        with Peer(normal.port) as peer:
            oracle.check(peer.ok('knn', vector=ZERO, k=64), ZERO, 64)
            report['normal_restart_ok'] = True
    finally:
        report['normal_exit'] = normal.stop()
    assert report['normal_exit'] == 0
    report['passed'] = True
    return report
