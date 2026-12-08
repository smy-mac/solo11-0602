"""Offline regression for explicit partial-corruption recovery.

Covers the acceptance drill from the task specification:

* healthy old directories open normally and also with the recovery flag;
* payload-only corruption makes ordinary startup refuse (evidence kept) while
  explicit recovery serves the intact region and returns ``unavailable`` when
  the complete exact result cannot be proven;
* a single damaged record follows the allowed verified-ID-42 / unavailable
  contract (this implementation quarantines the whole block);
* damaged commit state or revision relationships still refuse recovery
  startup and preserve the scene;
* the controlled-pause online drill: fixed view vs current view, revisions
  65..97, ID 41/74/1000001 and ID 64/97, replies before resume, compaction
  publication, ordinary restart readback and pinned-damage reclamation;
* SIGKILL immediately before compaction publication (recovery restart then
  repair) and immediately after durable publication but before job status is
  visible (ordinary restart); both preserve revision 97 and continue at 98;
* partial repair keeps damaged revisions authoritative: compaction reports
  ``unavailable`` and never drops or resurrects old vectors.
"""
import json
import os
import tempfile
import unittest
from pathlib import Path

from metric_vector_runs import Store
from tests import recovery_scenario as scenario
from tools.harness import Peer, Service, put


class RecoveryRegression(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir=os.environ.get('MVR_TEST_TMP'))
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)

    def test_healthy_directory_opens_with_and_without_recovery(self):
        root = scenario.prepare_deterministic(self.base / 'healthy')
        # Embedded API with the explicit opt-in on a fully intact directory.
        with Store(root, recovery=True) as store:
            reply = store.knn(scenario.Q_POS, 1)
            self.assertEqual(reply['neighbors'][0],
                             dict(id=0, revision=1, distance=0))
            self.assertTrue(store.status()['recovery'])
            self.assertEqual(store.status()['damaged_blocks'], 0)
        # Production CLI flag on a healthy old directory behaves identically.
        service = Service(root, recovery=True).ready()
        try:
            with Peer(service.port) as peer:
                reply = peer.ok('knn', vector=scenario.Q_NEG10, k=1)
                self.assertEqual(reply['neighbors'][0],
                                 dict(id=42, revision=43, distance=0))
                status = peer.ok('status')
                self.assertTrue(status['recovery'])
                self.assertEqual(status['damaged_blocks'], 0)
        finally:
            self.assertEqual(service.stop(), 0)
        # And the unflagged path still works on the same healthy directory.
        plain = Service(root).ready()
        try:
            with Peer(plain.port) as peer:
                self.assertEqual(
                    peer.ok('knn', vector=scenario.Q_POS, k=1)['neighbors'][0],
                    dict(id=0, revision=1, distance=0))
                self.assertFalse(peer.ok('status')['recovery'])
        finally:
            self.assertEqual(plain.stop(), 0)

    def test_refusal_matrix_and_recovery_probes(self):
        report = scenario.run_refusal_matrix(self.base / 'matrix')
        for case in report['cases']:
            with self.subTest(case=case['name']):
                self.assertTrue(case.get('refused', case.get('passed')), case)
        names = {case['name'] for case in report['cases']}
        self.assertIn('normal_start_refuses_payload_damage', names)
        self.assertIn('recovery_opens_damaged_payload', names)
        self.assertIn('recovery_refuses_garbage_manifest', names)
        self.assertIn('recovery_refuses_inconsistent_manifest_state', names)
        self.assertIn('recovery_refuses_tampered_revision_directory', names)

    def test_single_id_corruption_contract(self):
        report = scenario.run_single_id_case(self.base / 'single')
        self.assertTrue(report['passed'])
        neg = report['negative_query']
        self.assertTrue(neg.get('error') == 'unavailable' or report.get('verified_id42'))

    def test_online_pause_drill_replies_precede_resume(self):
        report = scenario.run_pause_drill(self.base / 'drill')
        self.assertTrue(report['passed'], json.dumps(report, indent=2))
        self.assertTrue(report['online_progress'])
        resume = report['resume_ns']
        for event in report['events']:
            self.assertLess(event['end_ns'], resume, event)
        self.assertEqual((report['repair_batch']['first_revision'],
                          report['repair_batch']['last_revision']), (65, 96))
        self.assertTrue(report['damaged_segment_protected_by_pin'])
        self.assertTrue(report['damaged_segment_reclaimed'])
        self.assertEqual(report['normal_restart_status']['upper'], 97)
        self.assertEqual(report['normal_restart_status']['damaged_blocks'], 0)
        self.assertEqual(report['recovery_service_exit'], 0)
        self.assertEqual(report['normal_service_exit'], 0)

    def test_sigkill_before_and_after_compaction_publish(self):
        pre = scenario.run_kill_round(self.base / 'kill-pre', 'segment_durable')
        self.assertTrue(pre['passed'], pre)
        self.assertEqual(pre['restart_mode'], 'recovery')
        self.assertEqual(pre['after_restart']['upper'], 97)
        self.assertEqual(pre['final_status']['upper'], 99)

        post = scenario.run_kill_round(self.base / 'kill-post', 'manifest_durable')
        self.assertTrue(post['passed'], post)
        self.assertEqual(post['restart_mode'], 'normal')
        self.assertEqual(post['after_restart']['upper'], 97)
        self.assertEqual(post['final_status']['upper'], 99)

    def test_partial_repair_compaction_preserves_damaged_revisions(self):
        report = scenario.run_partial_repair_case(self.base / 'partial')
        self.assertTrue(report['passed'], report)
        self.assertEqual(report['query_after_partial_repair'], 'unavailable')
        self.assertEqual(report['partial_compaction_state'], 'unavailable')
        self.assertEqual(report['repair_compaction_state'], 'published')
        self.assertTrue(report['normal_restart_ok'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
