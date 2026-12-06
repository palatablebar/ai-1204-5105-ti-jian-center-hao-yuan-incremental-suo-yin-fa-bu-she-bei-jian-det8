"""Unit tests for M3 slot_gen_switcher covering ."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index import DeviceShardIndexService
from clinic_slot_index.schedule_feed_parser import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher import (
    GenerationConflictError,
    GenerationNotFoundError,
    GenerationStatus,
    SlotGenerationSwitcherService,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


class TestSlotGenSwitcher(unittest.TestCase):
    """Tests for SQLite WAL generation staging, CAS pointer switching, and rollback."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SlotWalDatabase(Path(self._tmp.name) / "gen.db")
        self.parser = ScheduleFeedParserService()
        self.shards = DeviceShardIndexService(self.db)
        self.switcher = SlotGenerationSwitcherService(self.db, self.shards)
        payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        self.slots = self.parser.validate_batch(payload).accepted_slots

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_mode_and_genesis_pointer_initialized(self) -> None:
        """SQLite runs in WAL mode and initializes genesis active pointer gen-0000."""
        self.assertEqual(self.db.journal_mode(), "wal")
        ptr = self.switcher.get_active_pointer()
        self.assertEqual(ptr.generation_id, "gen-0000")
        self.assertEqual(ptr.pointer_epoch, 0)

    def test_stage_does_not_move_active_pointer_until_cas_switch(self) -> None:
        """Staging a generation leaves active pointer intact until promoted."""
        staged = self.switcher.stage_generation(self.slots, source_batch_id="b1")
        self.assertEqual(staged.status, GenerationStatus.STAGING)
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0000")

        receipt = self.switcher.switch_active_generation(
            target_generation_id=staged.generation_id,
            expected_active_gen="gen-0000",
            expected_epoch=0,
            actor="tester",
        )
        self.assertEqual(receipt.active_generation_id, "gen-0001")
        self.assertEqual(receipt.new_epoch, 1)
        self.assertEqual(self.switcher.get_generation("gen-0000").status, GenerationStatus.SUPERSEDED)
        self.assertEqual(self.switcher.get_generation("gen-0001").status, GenerationStatus.ACTIVE)

    def test_stale_cas_writer_blocked_by_optimistic_lock(self) -> None:
        """concurrent writer holding stale expected_active_gen raises GenerationConflictError."""
        g1 = self.switcher.stage_generation(self.slots[:5], source_batch_id="writer-a")
        g2 = self.switcher.stage_generation(self.slots[5:], source_batch_id="writer-b")

        self.switcher.switch_active_generation(g1.generation_id, expected_active_gen="gen-0000")

        with self.assertRaises(GenerationConflictError) as ctx:
            self.switcher.switch_active_generation(g2.generation_id, expected_active_gen="gen-0000")
        self.assertEqual(ctx.exception.expected_generation, "gen-0000")
        self.assertEqual(ctx.exception.actual_generation, "gen-0001")
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0001")

    def test_stale_epoch_cas_blocked_even_on_same_generation(self) -> None:
        """ABA rollback increments pointer_epoch so stale epoch writer is rejected."""
        rec1, _ = self.switcher.publish_generation(self.slots[:5], source_batch_id="b1")
        rec2, _ = self.switcher.publish_generation(self.slots, source_batch_id="b2")
        self.switcher.rollback_to_generation(rec1.generation_id, expected_active_gen=rec2.generation_id)

        ptr = self.switcher.get_active_pointer()
        self.assertEqual(ptr.generation_id, "gen-0001")
        self.assertEqual(ptr.pointer_epoch, 3)

        g3 = self.switcher.stage_generation(self.slots, source_batch_id="b3")
        with self.assertRaises(GenerationConflictError):
            self.switcher.switch_active_generation(
                target_generation_id=g3.generation_id,
                expected_active_gen="gen-0001",
                expected_epoch=1,
            )

    def test_rollback_restores_historical_generation_and_marks_bad_gen(self) -> None:
        """Rollback marks bad generation ROLLED_BACK and restores parent ACTIVE."""
        rec1, _ = self.switcher.publish_generation(self.slots[:6], source_batch_id="clean-v1")
        rec2, _ = self.switcher.publish_generation(self.slots, source_batch_id="bad-v2")

        rb = self.switcher.rollback_to_generation(
            target_generation_id=rec1.generation_id,
            expected_active_gen=rec2.generation_id,
            actor="duty-ops",
            reason="corrupt-device-shift",
        )
        self.assertEqual(rb.previous_generation_id, "gen-0002")
        self.assertEqual(rb.active_generation_id, "gen-0001")
        self.assertEqual(self.switcher.get_generation("gen-0002").status, GenerationStatus.ROLLED_BACK)
        self.assertEqual(self.switcher.get_generation("gen-0001").status, GenerationStatus.ACTIVE)

    def test_switch_to_missing_generation_raises_not_found(self) -> None:
        """Switching to a non-existent generation fails cleanly without mutating pointer."""
        with self.assertRaises(GenerationNotFoundError):
            self.switcher.switch_active_generation("gen-9999", expected_active_gen="gen-0000")
        self.assertEqual(self.switcher.get_active_pointer().generation_id, "gen-0000")


if __name__ == "__main__":
    unittest.main()
