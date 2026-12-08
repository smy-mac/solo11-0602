"""The fixed inventory acceptance narrative.

Implements the exact input and ordering from the task specification:

* four single-zero batches for IDs 0..3, compacted;
* four one-item batches (delete 0, put 1=FAR, put 4=ONES, put 5=FAR) whose
  triggered compaction is paused after the candidate segment is durable and
  before publication;
* before resuming the barrier: inventory open + first two-record page
  (ID 1 rev 6 FAR, ID 2 rev 3 ZERO), then a normal batch
  (put 2=FAR, delete 3, put 6=ZERO), then an exact knn query -- all three
  responses must be received before the resume file appears;
* after publication the live query still shows the new batch;
* the inventory client disconnects, the service restarts, and paging from the
  saved boundary (after ID 2) yields ID 3 rev 4 ZERO, ID 4 rev 7 ONES,
  ID 5 rev 8 FAR; re-reading the first page returns the original page;
* the inventory is ended and its old id is rejected.

The function owns every subprocess it starts and always stops them.
"""
import json
import time
from pathlib import Path

from tools.harness import Peer, Service, put, wait_for

ZERO = [0] * 16
FAR = [32767] * 16
ONES = [1] * 16
BIG_DISTANCE = 16 * 32767 ** 2


def _exchange(peer, request):
    start, end, reply = peer.exchange(json.dumps(request).encode() + b'\n')
    return start, end, reply


def run_fixed_narrative(base, *, label='round'):
    base = Path(base)
    base.mkdir(parents=True, exist_ok=True)
    root = base / 'data'
    barriers = base / 'barriers'
    barriers.mkdir(exist_ok=True)
    evidence = dict(label=label, checks=[], ordering={}, pages={})

    def check(name, condition, detail=None):
        if not condition:
            raise AssertionError(f'[{label}] {name} failed: {detail}')
        evidence['checks'].append(name)

    started_ns = time.monotonic_ns()
    service = Service(root, instrument=barriers)
    restarted = None
    first_rss = restart_rss = 0
    try:
        service.ready()
        with Peer(service.port) as writer:
            # Phase A: four batches, one all-zero vector each, IDs 0..3.
            for index in range(4):
                reply = writer.ok('apply', items=[put(index, ZERO)])
                check(f'phaseA-apply-{index}',
                      reply['first_revision'] == index + 1 and reply['last_revision'] == index + 1,
                      reply)
            wait_for(lambda: writer.ok('status')['levels'] == [0, 1, 0])
            pub_before = writer.ok('status')['publications']

            # Arm the pause for the compaction triggered by the phase-B batches.
            arm = barriers / 'compact-segment_durable'
            arm.unlink(missing_ok=True)
            hit = barriers / 'hit'
            hit.unlink(missing_ok=True)
            arm.touch()

            phase_b = ([{'op': 'delete', 'id': 0}],
                       [put(1, FAR)],
                       [put(4, ONES)],
                       [put(5, FAR)])
            for items in phase_b:
                writer.ok('apply', items=items)
            wait_for(hit.exists)
            check('barrier-hit-phase', hit.read_text() == 'compact-segment_durable',
                  hit.read_text())

            # 1) Inventory client opens and reads the first two-record page.
            with Peer(service.port) as inv_client:
                _, open_end, opened = _exchange(inv_client, {'op': 'inventory_open'})
                check('open-ok', opened['ok'] is True, opened)
                iid = opened['inventory']
                check('open-upper-8', opened['upper'] == 8 and opened['generation'] >= 1, opened)
                _, page_end, page1 = _exchange(
                    inv_client, {'op': 'inventory_page', 'inventory': iid, 'limit': 2})
                check('page1-ok', page1['ok'] is True, page1)
                page1_records = [(r['id'], r['revision']) for r in page1['records']]
                check('page1-ids-revisions', page1_records == [(1, 6), (2, 3)], page1_records)
                check('page1-vectors',
                      page1['records'][0]['vector'] == FAR
                      and page1['records'][1]['vector'] == ZERO, page1['records'])
                check('page1-has-next', page1['has_next'] is True, page1)
                evidence['pages']['first'] = page1['records']

                # 2) A second client commits the ordinary update batch.
                update = [put(2, FAR), {'op': 'delete', 'id': 3}, put(6, ZERO)]
                _, apply_end, apply_reply = _exchange(
                    writer, {'op': 'apply', 'items': update})
                check('update-apply-ok', apply_reply['ok'] is True, apply_reply)
                check('update-revisions-9-11',
                      apply_reply['first_revision'] == 9 and apply_reply['last_revision'] == 11,
                      apply_reply)

                # 3) A third client queries the exact nearest neighbors.
                with Peer(service.port) as querier:
                    _, knn_end, knn_reply = _exchange(
                        querier, {'op': 'knn', 'vector': ZERO, 'k': 10})
                check('knn-ok', knn_reply['ok'] is True, knn_reply)
                actual = [(n['id'], n['distance'], n['revision'])
                          for n in knn_reply['neighbors']]
                expected = [(6, 0, 11), (4, 16, 7),
                            (1, BIG_DISTANCE, 6), (2, BIG_DISTANCE, 9),
                            (5, BIG_DISTANCE, 8)]
                check('knn-exact-after-update', actual == expected, actual)

                # All three success responses completed before the resume signal.
                resume_ns = time.monotonic_ns()
                (barriers / 'resume').write_text('go')
                evidence['ordering'] = dict(
                    page1_end_ns=page_end, apply_end_ns=apply_end, knn_end_ns=knn_end,
                    resume_ns=resume_ns,
                    page_before_resume=page_end < resume_ns,
                    apply_before_resume=apply_end < resume_ns,
                    knn_before_resume=knn_end < resume_ns)
                check('ordering-page', page_end < resume_ns)
                check('ordering-apply', apply_end < resume_ns)
                check('ordering-knn', knn_end < resume_ns)

                # Wait for the paused compaction to publish.
                def published():
                    status = writer.ok('status')
                    return status if status['publications'] > pub_before else None
                after = wait_for(published)
                check('compaction-levels', after['levels'] == [1, 2, 0], after['levels'])

                # The live query keeps the batch writes after publication.
                live = writer.ok('knn', vector=ZERO, k=10)
                live_ids = [(n['id'], n['revision']) for n in live['neighbors']]
                check('live-query-after-publish',
                      live_ids == [(6, 11), (4, 7), (1, 6), (2, 9), (5, 8)], live_ids)

                # The frozen first page is unchanged by the update/compaction.
                frozen = inv_client.ok('inventory_page', inventory=iid, limit=2)
                check('frozen-page-unchanged',
                      [(r['id'], r['revision']) for r in frozen['records']] == [(1, 6), (2, 3)]
                      and frozen['records'][0]['vector'] == FAR
                      and frozen['records'][1]['vector'] == ZERO, frozen)

            # Inventory client disconnected (its Peer context closed).
            check('service-stops-gracefully', service.stop() == 0)
            first_rss = getattr(service, 'rss', 0) or 0
            service = None

            # Restart with the same directory and continue from the saved boundary.
            restarted = Service(root)
            restarted.ready()
            with Peer(restarted.port) as continued:
                status = continued.ok('inventory_status')
                check('status-recovers-id',
                      status['inventory'] == iid and status['upper'] == 8, status)
                page_a = continued.ok('inventory_page', inventory=iid, after=2, limit=2)
                check('restart-page-3-4',
                      [(r['id'], r['revision']) for r in page_a['records']] == [(3, 4), (4, 7)],
                      page_a)
                check('restart-page-vectors-a',
                      page_a['records'][0]['vector'] == ZERO
                      and page_a['records'][1]['vector'] == ONES, page_a['records'])
                check('restart-page-has-next', page_a['has_next'] is True, page_a)
                evidence['pages']['restart_after_2'] = page_a['records']

                page_b = continued.ok('inventory_page', inventory=iid, after=4, limit=2)
                check('restart-page-5',
                      [(r['id'], r['revision']) for r in page_b['records']] == [(5, 8)], page_b)
                check('restart-page-vector-5', page_b['records'][0]['vector'] == FAR, page_b)
                check('restart-tail-has-no-next', page_b['has_next'] is False, page_b)
                evidence['pages']['restart_after_4'] = page_b['records']

                first_again = continued.ok('inventory_page', inventory=iid, limit=2)
                check('reread-first-page',
                      [(r['id'], r['revision']) for r in first_again['records']] == [(1, 6), (2, 3)]
                      and first_again['records'][0]['vector'] == FAR
                      and first_again['records'][1]['vector'] == ZERO, first_again)
                evidence['pages']['reread_first'] = first_again['records']

                ended = continued.ok('inventory_end', inventory=iid)
                check('end-ok', ended['ok'] is True and ended['ended'] is True, ended)
                stale = continued.call('inventory_page', inventory=iid, limit=2)
                check('old-id-rejected-after-end',
                      stale['ok'] is False and stale['error'] == 'inventory_ended', stale)

            check('restarted-service-stops', restarted.stop() == 0)
            restart_rss = getattr(restarted, 'rss', 0) or 0
            restarted = None
            evidence['inventory_id'] = iid
            evidence['elapsed_seconds'] = (time.monotonic_ns() - started_ns) / 1e9
            evidence['peak_rss_kib'] = max(first_rss, restart_rss)
            evidence['ordering_ok'] = bool(
                evidence['ordering'].get('page_before_resume')
                and evidence['ordering'].get('apply_before_resume')
                and evidence['ordering'].get('knn_before_resume'))
            evidence['passed'] = True
            return evidence
    finally:
        if restarted is not None:
            try:
                restarted.stop()
            except Exception:
                pass
        if service is not None:
            try:
                service.stop()
            except Exception:
                pass
