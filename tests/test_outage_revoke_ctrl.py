"""Unit tests for M5 outage_revoke_ctrl."""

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
    RevocationMode,
)
from clinic_slot_index.schedule_feed_parser import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher import (
    GenerationConflictError,
    SlotGenerationSwitcherService,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestOutageRevokeCtrl(unittest.TestCase):
    """Tests for surgical device outage revocation, generation rollback, and voucher idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SlotWalDatabase(Path(self._tmp.name) / "outage.db")
        self.parser = ScheduleFeedParserService()
        self.shards = DeviceShardIndexService(self.db)
        self.switcher = SlotGenerationSwitcherService(self.db, self.shards)
        self.planner = ExamQueryPlannerService(self.shards, self.switcher)
        self.outage = OutageRevokeControllerService(self.db, self.shards, self.switcher)
        payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        self.slots = self.parser.validate_batch(payload).accepted_slots
        self.switcher.publish_generation(self.slots, source_batch_id="seed-normal")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_surgical_revocation_withdraws_only_target_device_window(self) -> None:
        """Surgical outage revokes affected MRI-N02 slots while keeping SOUTH MRI-S01 live."""
        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-MRI-01",
            campus_id="NORTH",
            device_id="MRI-N02",
            service_date="2026-06-15",
            window_start_min=540,
            window_end_min=630,
            reason_code="HELIUM_QUENCH",
        )
        voucher = self.outage.revoke_device_outage(req)
        self.assertEqual(len(voucher.affected_slot_ids), 2)
        self.assertEqual(voucher.affected_booked_patients, 1)
        self.assertEqual(voucher.from_generation_id, "gen-0001")
        self.assertEqual(voucher.to_generation_id, "gen-0002")

        mri_resp = self.planner.query_one(
            SlotQueryRequest(query_id="q-mri", exam_query="brain_mri", modality="MRI", top_k=5)
        )
        self.assertEqual([h.slot_id for h in mri_resp.hits], ["SOUTH-MRI01-20260615-1400"])

    def test_half_open_outage_window_preserves_adjacent_slot(self) -> None:
        """Outage window [480, 510) revokes [480, 510) without revoking adjacent [510, 540)."""
        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-CT-ADJ",
            campus_id="NORTH",
            device_id="CT-N01",
            service_date="2026-06-15",
            window_start_min=480,
            window_end_min=510,
            reason_code="TUBE_CALIBRATION",
        )
        voucher = self.outage.revoke_device_outage(req)
        self.assertEqual(voucher.affected_slot_ids, ("NORTH-CT01-20260615-0800",))
        ct_resp = self.planner.query_one(
            SlotQueryRequest(query_id="q-ct", exam_query="chest_ct", campus_id="NORTH", modality="CT")
        )
        self.assertEqual([h.slot_id for h in ct_resp.hits], ["NORTH-CT01-20260615-0830"])

    def test_duplicate_ticket_replays_existing_voucher_idempotently(self) -> None:
        """Resubmitting the same outage_ticket_id returns the original voucher without bumping generation."""
        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-IDEM-01",
            campus_id="NORTH",
            device_id="MRI-N02",
            service_date="2026-06-15",
            window_start_min=540,
            window_end_min=630,
            reason_code="COIL_FAULT",
        )
        first = self.outage.revoke_device_outage(req)
        second = self.outage.revoke_device_outage(req)
        self.assertFalse(first.replayed_from_ticket)
        self.assertTrue(second.replayed_from_ticket)
        self.assertEqual(first.voucher_id, second.voucher_id)
        self.assertEqual(first.voucher_digest, second.voucher_digest)
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0002")

    def test_rollback_mode_reverts_to_prior_clean_generation(self) -> None:
        """ROLLBACK_GENERATION mode restores the parent clean generation and signs voucher."""
        without_mri = [s for s in self.slots if s.device_id != "MRI-N02"]
        clean_gen, _ = self.switcher.publish_generation(without_mri, source_batch_id="clean-no-mri")
        bad_gen, _ = self.switcher.publish_generation(self.slots, source_batch_id="reintroduced-mri")
        self.assertEqual(self.switcher.get_active_pointer().generation_id, bad_gen.generation_id)

        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-RB-01",
            campus_id="NORTH",
            device_id="MRI-N02",
            service_date="2026-06-15",
            window_start_min=540,
            window_end_min=630,
            reason_code="BAD_FEED_ROLLBACK",
            mode=RevocationMode.ROLLBACK_GENERATION,
            rollback_target_gen=clean_gen.generation_id,
        )
        voucher = self.outage.revoke_device_outage(req)
        self.assertEqual(voucher.to_generation_id, clean_gen.generation_id)
        self.assertEqual(self.switcher.get_active_pointer().generation_id, clean_gen.generation_id)
        self.assertEqual(len(voucher.affected_slot_ids), 2)

    def test_stale_expected_active_gen_raises_conflict_error(self) -> None:
        """Providing a stale expected_active_gen is rejected via M3 CAS lock."""
        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-CONFLICT-01",
            campus_id="NORTH",
            device_id="MRI-N02",
            service_date="2026-06-15",
            window_start_min=540,
            window_end_min=630,
            reason_code="SENSOR_FAULT",
            expected_active_gen="gen-0000",
        )
        with self.assertRaises(GenerationConflictError):
            self.outage.revoke_device_outage(req)
        self.assertEqual(len(self.outage.list_vouchers()), 0)

    def test_invalid_maintenance_window_raises_value_error(self) -> None:
        """Zero-length or inverted outage windows fail validation cleanly."""
        req = OutageRevocationRequest(
            outage_ticket_id="MAINT-BAD-WIN",
            campus_id="NORTH",
            device_id="MRI-N02",
            service_date="2026-06-15",
            window_start_min=600,
            window_end_min=600,
            reason_code="BAD_WINDOW",
        )
        with self.assertRaises(ValueError):
            self.outage.revoke_device_outage(req)


if __name__ == "__main__":
    unittest.main()
