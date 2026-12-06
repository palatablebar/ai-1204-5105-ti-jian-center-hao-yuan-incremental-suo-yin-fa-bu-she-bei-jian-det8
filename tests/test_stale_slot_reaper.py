"""Unit tests for M6 stale_slot_reaper."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index import DeviceShardIndexService
from clinic_slot_index.exam_query_planner import (
    ExamQueryPlannerService,
    SlotQueryRequest,
)
from clinic_slot_index.outage_revoke_ctrl import (
    OutageRevocationRequest,
    OutageRevokeControllerService,
)
from clinic_slot_index.schedule_feed_parser import (
    ScheduleFeedParserService,
    SlotStatus,
)
from clinic_slot_index.slot_gen_switcher import SlotGenerationSwitcherService
from clinic_slot_index.stale_slot_reaper import (
    ReaperRequest,
    StaleSlotReaperService,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestStaleSlotReaper(unittest.TestCase):
    """Tests for expired slot detection, tombstone compaction, and shard shrinkage."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SlotWalDatabase(Path(self._tmp.name) / "reaper.db")
        self.parser = ScheduleFeedParserService()
        self.shards = DeviceShardIndexService(self.db)
        self.switcher = SlotGenerationSwitcherService(self.db, self.shards)
        self.planner = ExamQueryPlannerService(self.shards, self.switcher)
        self.outage = OutageRevokeControllerService(self.db, self.shards, self.switcher)
        self.reaper = StaleSlotReaperService(self.db, self.shards, self.switcher)
        payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        self.slots = self.parser.validate_batch(payload).accepted_slots
        self.switcher.publish_generation(self.slots, source_batch_id="seed-normal")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_dry_run_identifies_expired_windows_at_half_open_boundary(self) -> None:
        """Slots with end_min <= 510 expire at cutoff 510 while [510, 540) survives."""
        plan = self.reaper.dry_run_scan(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=510)
        )
        self.assertTrue(plan.needs_compaction)
        self.assertIn("NORTH-CT01-20260615-0800", plan.newly_expired_ids)
        self.assertIn("EAST-US03-20260615-0800", plan.newly_expired_ids)
        self.assertNotIn("NORTH-CT01-20260615-0830", plan.newly_expired_ids)
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0001")

    def test_reap_and_compact_purges_expired_and_revoked_tombstones(self) -> None:
        """Compaction physically removes revoked tombstones and expired slots, shrinking postings."""
        self.outage.revoke_device_outage(
            OutageRevocationRequest(
                outage_ticket_id="MAINT-REAP-01",
                campus_id="NORTH",
                device_id="MRI-N02",
                service_date="2026-06-15",
                window_start_min=540,
                window_end_min=630,
                reason_code="COOLING_REPAIR",
            )
        )
        res = self.reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=520, purge_tombstones=True)
        )
        self.assertTrue(res.compacted)
        self.assertEqual(res.expired_reaped_count, 3)
        self.assertEqual(res.tombstones_purged_count, 2)
        self.assertEqual(res.surviving_active_count, 5)
        self.assertLess(res.posting_count_after, res.posting_count_before)
        self.assertLess(res.shard_count_after, res.shard_count_before)

    def test_grace_mode_marks_expired_in_place_without_physical_purge(self) -> None:
        """purge_tombstones=False marks expired slots EXPIRED while keeping rows for audit."""
        res = self.reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=510, purge_tombstones=False)
        )
        self.assertTrue(res.compacted)
        self.assertEqual(res.expired_reaped_count, 2)
        self.assertEqual(res.tombstones_purged_count, 0)

        persisted = self.shards.load_generation_slots(res.target_generation_id, include_inactive=True)
        status_by_id = {s.slot_id: s.status for s in persisted}
        self.assertEqual(status_by_id["NORTH-CT01-20260615-0800"], SlotStatus.EXPIRED)
        self.assertEqual(status_by_id["NORTH-CT01-20260615-0830"], SlotStatus.ACTIVE)

    def test_noop_compaction_does_not_create_unnecessary_generation(self) -> None:
        """When cutoff precedes all slots and no tombstones exist, no new generation is created."""
        res = self.reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=400, purge_tombstones=True)
        )
        self.assertFalse(res.compacted)
        self.assertEqual(res.source_generation_id, res.target_generation_id)
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0001")

    def test_future_slots_remain_queryable_after_compaction(self) -> None:
        """Compacting morning expired slots never harms afternoon search availability."""
        self.reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=600, purge_tombstones=True)
        )
        resp = self.planner.query_one(
            SlotQueryRequest(query_id="q-pm", exam_query="chest_ct", modality="CT", top_k=5)
        )
        hit_ids = {h.slot_id for h in resp.hits}
        self.assertIn("EAST-CT04-20260615-1330", hit_ids)
        self.assertIn("SOUTH-CT02-20260615-1000", hit_ids)
        self.assertNotIn("NORTH-CT01-20260615-0800", hit_ids)

    def test_invalid_cutoff_parameters_rejected(self) -> None:
        """Invalid date string or cutoff_minute > 1440 raises ValueError."""
        with self.assertRaises(ValueError):
            self.reaper.dry_run_scan(ReaperRequest(cutoff_date="2026-99-99", cutoff_minute=500))
        with self.assertRaises(ValueError):
            self.reaper.dry_run_scan(ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=1500))


if __name__ == "__main__":
    unittest.main()
