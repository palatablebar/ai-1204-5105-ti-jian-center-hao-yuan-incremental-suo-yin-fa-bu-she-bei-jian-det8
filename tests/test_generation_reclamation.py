"""Tests for anchor-safe generation reclamation (M3 GC / M6 cleanup entry).

Verifies that retired generations beyond the retention window are physically
reclaimed while the active pointer and the full rollback ancestor chain are
never deleted, and that conservation audit + rollback remain healthy after GC.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
import tempfile
import unittest

from clinic_slot_index.clinic_ledger_audit import ClinicLedgerAuditService
from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index import DeviceShardIndexService
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.exam_query_planner.service import ExamQueryPlannerService
from clinic_slot_index.schedule_feed_parser import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher import (
    GenerationReclaimRequest,
    GenerationStatus,
    SlotGenerationSwitcherService,
)
from clinic_slot_index.stale_slot_reaper import StaleSlotReaperService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestGenerationReclamation(unittest.TestCase):
    """Retention planning, anchor protection, physical deletion, and post-GC health."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db = SlotWalDatabase(self.tmp / "gc.db")
        self.parser = ScheduleFeedParserService()
        self.shards = DeviceShardIndexService(self.db)
        self.switcher = SlotGenerationSwitcherService(self.db, self.shards)
        self.planner = ExamQueryPlannerService(self.shards, self.switcher)
        self.reaper = StaleSlotReaperService(self.db, self.shards, self.switcher)
        self.auditor = ClinicLedgerAuditService(self.db, self.switcher)

        payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        validation = self.parser.validate_batch(payload)
        self.seed_slots = validation.accepted_slots
        self.g1, _ = self.switcher.publish_generation(
            slots=self.seed_slots, source_batch_id="seed-full", actor="gc-test"
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _publish_variant(self, source_batch_id: str, mutate=None, *, incremental: bool = False):
        slots = list(self.seed_slots)
        if mutate is not None:
            slots = [mutate(slot) if mutate(slot) is not None else slot for slot in slots]
        record, receipt = self.switcher.publish_generation(
            slots=slots,
            source_batch_id=source_batch_id,
            actor="gc-test",
            incremental_shards=incremental,
        )
        return record, receipt

    def _build_side_branch_history(self) -> tuple[str, str, str, str]:
        """Create g2 good-ish, g3 bad rolled back, g4 orphan staging, g5 bad rolled back.

        Active ends on gen-0002 with chain gen-0000 -> gen-0001 -> gen-0002;
        gen-0003/gen-0005 are ROLLED_BACK side branches and gen-0004 is an
        orphan STAGING generation.
        """
        g2, _ = self._publish_variant("branch-g2")
        g3, _ = self._publish_variant(
            "bad-g3",
            mutate=lambda s: dataclasses.replace(s, booked_count=s.capacity)
            if s.slot_id == "NORTH-CT01-20260615-0800"
            else None,
        )
        self.switcher.rollback_to_generation(
            target_generation_id=g2.generation_id,
            expected_active_gen=g3.generation_id,
            actor="duty-ops",
            reason="bad-release-g3",
        )
        orphan = self.switcher.stage_generation(slots=self.seed_slots, source_batch_id="orphan-g4")

        g5, _ = self._publish_variant("bad-g5")
        self.switcher.rollback_to_generation(
            target_generation_id=g2.generation_id,
            expected_active_gen=g5.generation_id,
            actor="duty-ops",
            reason="bad-release-g5",
        )
        return g2.generation_id, g3.generation_id, orphan.generation_id, g5.generation_id

    def _artifact_counts(self, generation_id: str) -> tuple[int, int, int]:
        with self.db.read_conn() as conn:
            slots = conn.execute(
                "SELECT COUNT(*) AS c FROM slot_records WHERE generation_id=?", (generation_id,)
            ).fetchone()["c"]
            posts = conn.execute(
                "SELECT COUNT(*) AS c FROM shard_postings WHERE generation_id=?", (generation_id,)
            ).fetchone()["c"]
            sigs = conn.execute(
                "SELECT COUNT(*) AS c FROM shard_signatures WHERE generation_id=?", (generation_id,)
            ).fetchone()["c"]
        return int(slots), int(posts), int(sigs)

    def test_gc_reclaims_side_branches_and_orphans_but_keeps_anchor_chain(self) -> None:
        active, g3, g4, g5 = self._build_side_branch_history()
        self.assertEqual(self.switcher.get_active_pointer().generation_id, active)

        report = self.reaper.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, actor="gc-test")
        )

        self.assertFalse(report.dry_run)
        self.assertEqual(set(report.reclaimed_generation_ids), {g3, g4, g5})
        self.assertEqual(set(report.protected_generation_ids), {"gen-0000", "gen-0001", active})
        self.assertEqual(report.retained_generation_ids, ())

        remaining = {g.generation_id for g in self.switcher.list_generations()}
        self.assertEqual(remaining, {"gen-0000", "gen-0001", active})
        for gone in (g3, g4, g5):
            self.assertEqual(self._artifact_counts(gone), (0, 0, 0))
            with self.assertRaises(Exception):
                self.switcher.get_generation(gone)
        for kept in ("gen-0000", "gen-0001", active):
            self.assertGreater(self._artifact_counts(kept)[2], 0 if kept != "gen-0000" else -1)

        audit = self.auditor.run_audit()
        self.assertTrue(audit.passed, [f.message for f in audit.findings])
        self.assertEqual(audit.lineage_chain, ("gen-0000", "gen-0001", active))
        self.assertTrue(audit.conservation.conservation_balanced)

    def test_dry_run_plans_reclamation_without_deleting(self) -> None:
        _, g3, g4, g5 = self._build_side_branch_history()
        before = {g.generation_id for g in self.switcher.list_generations()}

        report = self.switcher.build_reclamation_report(
            GenerationReclaimRequest(retain_newest=0, dry_run=True)
        )
        self.assertTrue(report.dry_run)
        self.assertEqual(set(report.reclaimed_generation_ids), {g3, g4, g5})
        self.assertGreater(report.deleted_slot_records, 0)

        after = {g.generation_id for g in self.switcher.list_generations()}
        self.assertEqual(before, after)
        for gone in (g3, g4, g5):
            self.assertGreater(self._artifact_counts(gone)[0], 0)

    def test_retention_window_keeps_newest_candidates(self) -> None:
        _, g3, g4, g5 = self._build_side_branch_history()

        report = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=2, actor="gc-window")
        )
        # Oldest candidate (g3) is beyond the newest-2 window; g4/g5 retained.
        self.assertEqual(report.reclaimed_generation_ids, (g3,))
        self.assertEqual(set(report.retained_generation_ids), {g4, g5})
        self.assertEqual(self._artifact_counts(g3), (0, 0, 0))
        self.assertGreater(self._artifact_counts(g4)[0], 0)
        self.assertGreater(self._artifact_counts(g5)[0], 0)

        # A second pass with retain_newest=0 reclaims the remaining candidates.
        report2 = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, actor="gc-window-2")
        )
        self.assertEqual(set(report2.reclaimed_generation_ids), {g4, g5})
        remaining = {g.generation_id for g in self.switcher.list_generations()}
        self.assertEqual(remaining, {"gen-0000", "gen-0001", "gen-0002"})

    def test_age_based_retention(self) -> None:
        _, g3, g4, g5 = self._build_side_branch_history()

        # A 30-day window keeps every just-created candidate.
        young = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, retention_days=30)
        )
        self.assertEqual(young.reclaimed_generation_ids, ())
        self.assertEqual(set(young.retained_generation_ids), {g3, g4, g5})

        # A zero-day window treats all existing generations as beyond retention.
        old = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, retention_days=0)
        )
        self.assertEqual(set(old.reclaimed_generation_ids), {g3, g4, g5})

    def test_operator_pinned_anchor_is_never_reclaimed(self) -> None:
        _, g3, g4, g5 = self._build_side_branch_history()
        report = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, protected_generation_ids=(g3,))
        )
        self.assertNotIn(g3, report.reclaimed_generation_ids)
        self.assertIn(g3, report.protected_generation_ids)
        self.assertEqual(set(report.reclaimed_generation_ids), {g4, g5})
        self.assertGreater(self._artifact_counts(g3)[0], 0)

    def test_aggressive_gc_while_bad_release_is_active_keeps_parent_anchor(self) -> None:
        """The exact failure mode from the issue: GC must not delete the rollback parent."""
        g2, _ = self._publish_variant(
            "just-released-bad",
            mutate=lambda s: dataclasses.replace(s, booked_count=s.capacity)
            if s.slot_id == "NORTH-CT01-20260615-0800"
            else None,
        )
        pointer = self.switcher.get_active_pointer()
        self.assertEqual(pointer.generation_id, g2.generation_id)
        parent = self.switcher.get_generation(g2.generation_id).parent_gen_id
        self.assertEqual(parent, "gen-0001")

        # Maximally aggressive retention: every non-protected candidate is reclaimable.
        report = self.switcher.reclaim_generations(
            GenerationReclaimRequest(retain_newest=0, actor="aggressive-gc")
        )
        # Everything is on the active ancestor chain -> nothing may be deleted.
        self.assertEqual(report.reclaimed_generation_ids, ())
        self.assertIn("gen-0001", report.protected_generation_ids)
        self.assertIn("gen-0000", report.protected_generation_ids)
        self.assertGreater(self._artifact_counts("gen-0001")[2], 0)

        # Roll back to the preserved parent anchor and verify service restoration.
        receipt = self.switcher.rollback_to_generation(
            target_generation_id="gen-0001",
            expected_active_gen=g2.generation_id,
            actor="duty-ops",
            reason="post-gc-rollback",
        )
        self.assertEqual(receipt.active_generation_id, "gen-0001")
        mri = self.planner.query_one(
            SlotQueryRequest(query_id="q-mri", exam_query="brain_mri", modality="MRI", top_k=5)
        )
        self.assertEqual(len(mri.hits), 3)
        ct = self.planner.query_one(
            SlotQueryRequest(query_id="q-ct", exam_query="chest_ct", modality="CT", top_k=5)
        )
        self.assertIn("NORTH-CT01-20260615-0800", {h.slot_id for h in ct.hits})

        audit = self.auditor.run_audit()
        self.assertTrue(audit.passed, [f.message for f in audit.findings])
        self.assertEqual(audit.lineage_chain, ("gen-0000", "gen-0001"))

    def test_reclaim_is_idempotent_and_records_audit_event(self) -> None:
        _, g3, g4, g5 = self._build_side_branch_history()
        req = GenerationReclaimRequest(retain_newest=0)
        first = self.switcher.reclaim_generations(req)
        self.assertEqual(len(first.reclaimed_generation_ids), 3)
        second = self.switcher.reclaim_generations(req)
        self.assertEqual(second.reclaimed_generation_ids, ())
        with self.db.read_conn() as conn:
            events = conn.execute(
                "SELECT event_type, COUNT(*) AS c FROM audit_events "
                "WHERE event_type='GENERATION_RECLAIMED' GROUP BY event_type"
            ).fetchall()
        self.assertEqual(len(events), 1)
        self.assertEqual(int(events[0]["c"]), 2)


if __name__ == "__main__":
    unittest.main()
