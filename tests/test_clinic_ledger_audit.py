"""Unit tests for M7 clinic_ledger_audit."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from clinic_slot_index.clinic_ledger_audit import ClinicLedgerAuditService
from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index import DeviceShardIndexService
from clinic_slot_index.outage_revoke_ctrl import (
    OutageRevocationRequest,
    OutageRevokeControllerService,
)
from clinic_slot_index.schedule_feed_parser import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher import SlotGenerationSwitcherService
from clinic_slot_index.stale_slot_reaper import (
    ReaperRequest,
    StaleSlotReaperService,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestClinicLedgerAudit(unittest.TestCase):
    """Tests for conservation ledger, ghost-slot detection, lineage verification, and atomic JSON export."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SlotWalDatabase(Path(self._tmp.name) / "audit.db")
        self.parser = ScheduleFeedParserService()
        self.shards = DeviceShardIndexService(self.db)
        self.switcher = SlotGenerationSwitcherService(self.db, self.shards)
        self.outage = OutageRevokeControllerService(self.db, self.shards, self.switcher)
        self.reaper = StaleSlotReaperService(self.db, self.shards, self.switcher)
        self.auditor = ClinicLedgerAuditService(self.db, self.switcher)
        payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        self.slots = self.parser.validate_batch(payload).accepted_slots
        self.switcher.publish_generation(self.slots, source_batch_id="seed-normal")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_clean_publish_passes_all_conservation_and_digest_checks(self) -> None:
        """Published normal feed has balanced conservation, zero ghost slots, and valid digest."""
        report = self.auditor.run_audit()
        self.assertTrue(report.passed)
        self.assertTrue(report.digest_verified)
        self.assertTrue(report.conservation.conservation_balanced)
        self.assertEqual(report.ghost_slot_ids, ())
        self.assertEqual(report.overlap_pairs, ())
        self.assertEqual(report.lineage_chain, ("gen-0000", "gen-0001"))

    def test_audit_passes_after_outage_revoke_and_compaction(self) -> None:
        """Lineage and conservation stay valid across publish -> revoke -> reap."""
        self.outage.revoke_device_outage(
            OutageRevocationRequest(
                outage_ticket_id="MAINT-AUD-01",
                campus_id="NORTH",
                device_id="MRI-N02",
                service_date="2026-06-15",
                window_start_min=540,
                window_end_min=630,
                reason_code="MAGNET_FAULT",
            )
        )
        self.reaper.reap_and_compact(
            ReaperRequest(cutoff_date="2026-06-15", cutoff_minute=520, purge_tombstones=True)
        )
        report = self.auditor.run_audit()
        self.assertTrue(report.passed)
        self.assertEqual(report.lineage_chain, ("gen-0000", "gen-0001", "gen-0002", "gen-0003"))
        self.assertEqual(report.conservation.active_bookable_slots, 5)
        self.assertEqual(report.conservation.reaped_slots_recorded, 5)
        self.assertEqual(report.conservation.outage_voucher_count, 1)

    def test_detects_corrupted_ghost_posting_in_wal(self) -> None:
        """Injecting an orphan posting for a revoked/missing slot triggers GHOST_POSTING_DETECTED."""
        with self.db.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO shard_postings (
                    generation_id, shard_key, term, slot_id, tf, idf, bm25_weight
                ) VALUES ('gen-0001', 'NORTH:CT:EARLY', 'chest_ct', 'GHOST-SLOT-999', 1.0, 1.0, 1.0)
                """
            )
        report = self.auditor.run_audit()
        self.assertFalse(report.passed)
        self.assertIn("GHOST-SLOT-999", report.ghost_slot_ids)
        codes = {f.check_code for f in report.findings}
        self.assertIn("GHOST_POSTING_DETECTED", codes)

    def test_detects_tampered_generation_digest(self) -> None:
        """Tampering with index_generations.generation_digest fails digest verification."""
        with self.db.write_tx() as conn:
            conn.execute(
                "UPDATE index_generations SET generation_digest = 'deadbeef' WHERE generation_id = 'gen-0001'"
            )
        report = self.auditor.run_audit()
        self.assertFalse(report.passed)
        self.assertFalse(report.digest_verified)
        codes = {f.check_code for f in report.findings}
        self.assertIn("GENERATION_DIGEST_MISMATCH", codes)

    def test_detects_corrupted_active_interval_overlap(self) -> None:
        """Injecting an overlapping active slot directly in WAL triggers ACTIVE_INTERVAL_OVERLAP."""
        with self.db.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO slot_records (
                    generation_id, slot_id, event_seq, campus_id, device_id,
                    modality, service_date, start_min, end_min, capacity,
                    booked_count, exam_tags_json, requires_fasting,
                    contrast_capable, wheelchair_accessible, urgency_score,
                    device_load_affinity, travel_penalty_km, status, shard_key
                ) VALUES (
                    'gen-0001', 'CORRUPT-OV-01', 99, 'NORTH', 'CT-N01',
                    'CT', '2026-06-15', 495, 525, 3, 0, '["chest_ct"]',
                    0, 0, 1, 500.0, 1.0, 3.2, 'ACTIVE', 'NORTH:CT:EARLY'
                )
                """
            )
        report = self.auditor.run_audit()
        self.assertFalse(report.passed)
        self.assertGreaterEqual(len(report.overlap_pairs), 1)
        codes = {f.check_code for f in report.findings}
        self.assertIn("ACTIVE_INTERVAL_OVERLAP", codes)

    def test_atomic_json_snapshot_export_writes_verified_file(self) -> None:
        """export_release_snapshot atomically writes valid JSON with snapshot_digest and leaves no temp files."""
        out_dir = Path(self._tmp.name) / "exports"
        out_file = out_dir / "clinic_release_snapshot.json"
        receipt = self.auditor.export_release_snapshot(out_file)
        self.assertTrue(out_file.is_file())
        self.assertGreater(receipt.bytes_written, 100)
        data = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(data["snapshot_digest"], receipt.snapshot_digest)
        self.assertTrue(data["audit_report"]["passed"])
        tmp_leftovers = [p for p in out_dir.iterdir() if p.suffix == ".tmp"]
        self.assertEqual(tmp_leftovers, [])


if __name__ == "__main__":
    unittest.main()
