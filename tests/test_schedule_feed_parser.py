"""Unit tests for M1 schedule_feed_parser covering  and ."""

from __future__ import annotations

import math
from pathlib import Path
import unittest

from clinic_slot_index.schedule_feed_parser import (
    FeedBatchPayload,
    ScheduleFeedParserService,
)

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def _make_event(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "evt-base",
        "slot_id": "NORTH-CT01-20260615-0800",
        "event_seq": 10,
        "op_type": "UPSERT",
        "campus_id": "NORTH",
        "device_id": "CT-N01",
        "modality": "CT",
        "service_date": "2026-06-15",
        "start_min": 480,
        "end_min": 510,
        "capacity": 4,
        "booked_count": 1,
        "exam_tags": ["chest_ct", "low_dose"],
        "requires_fasting": False,
        "contrast_capable": False,
        "wheelchair_accessible": True,
        "urgency_score": 650.0,
        "device_load_affinity": 2.0,
        "travel_penalty_km": 3.0,
    }
    base.update(overrides)
    return base


class TestScheduleFeedParser(unittest.TestCase):
    """Tests for half-open window guards and seq idempotency."""

    def setUp(self) -> None:
        self.parser = ScheduleFeedParserService()

    def test_adjacent_half_open_windows_do_not_conflict(self) -> None:
        """[480, 510) and [510, 540) on same device are valid adjacent slots."""
        payload = FeedBatchPayload(
            feed_batch_id="feed_adj",
            source_system="HIS",
            service_date="2026-06-15",
            events=(
                _make_event(event_id="e1", slot_id="S-0800", start_min=480, end_min=510),
                _make_event(event_id="e2", slot_id="S-0830", start_min=510, end_min=540),
            ),
        )
        res = self.parser.validate_batch(payload)
        self.assertEqual(len(res.accepted_slots), 2)
        self.assertEqual(len(res.rejected_records), 0)

    def test_overlapping_and_zero_length_intervals_rejected(self) -> None:
        """overlapping [500, 530) and zero-length [600, 600) must be blocked."""
        payload = FeedBatchPayload(
            feed_batch_id="feed_ov",
            source_system="HIS",
            service_date="2026-06-15",
            events=(
                _make_event(event_id="e1", slot_id="S-0800", start_min=480, end_min=510),
                _make_event(event_id="e2", slot_id="S-0820", start_min=500, end_min=530),
                _make_event(event_id="e3", slot_id="S-ZERO", start_min=600, end_min=600),
            ),
        )
        res = self.parser.validate_batch(payload)
        self.assertEqual([s.slot_id for s in res.accepted_slots], ["S-0800"])
        reasons = {r.slot_id: r.reason_code for r in res.rejected_records}
        self.assertEqual(reasons["S-0820"], "INTERVAL_OVERLAP_CONFLICT")
        self.assertEqual(reasons["S-ZERO"], "INVALID_HALF_OPEN_INTERVAL")

    def test_out_of_order_and_equal_seq_delete_tiebreak(self) -> None:
        """higher event_seq wins; on equal event_seq, DELETE beats UPSERT."""
        payload = FeedBatchPayload(
            feed_batch_id="feed_seq",
            source_system="HIS",
            service_date="2026-06-15",
            events=(
                _make_event(event_id="e-new", slot_id="S-01", event_seq=25, urgency_score=900.0),
                _make_event(event_id="e-old", slot_id="S-01", event_seq=12, urgency_score=100.0),
                _make_event(event_id="e-up", slot_id="S-02", event_seq=40, op_type="UPSERT", start_min=540, end_min=570),
                _make_event(event_id="e-del", slot_id="S-02", event_seq=40, op_type="DELETE", start_min=540, end_min=570),
            ),
        )
        res = self.parser.validate_batch(payload)
        self.assertEqual(len(res.accepted_slots), 1)
        self.assertEqual(res.accepted_slots[0].slot_id, "S-01")
        self.assertEqual(res.accepted_slots[0].event_seq, 25)
        self.assertEqual(res.accepted_slots[0].urgency_score, 900.0)
        self.assertEqual(res.deleted_slot_ids, ("S-02",))
        self.assertIn("e-old", res.superseded_event_ids)
        self.assertIn("e-up", res.superseded_event_ids)

    def test_stale_event_below_baseline_seq_is_superseded(self) -> None:
        """incoming delta older than persisted baseline event_seq is ignored."""
        payload = FeedBatchPayload(
            feed_batch_id="feed_stale",
            source_system="HIS",
            service_date="2026-06-15",
            events=(
                _make_event(event_id="e-stale", slot_id="S-01", event_seq=8),
            ),
        )
        res = self.parser.validate_batch(payload, existing_seq_by_slot={"S-01": 15})
        self.assertEqual(len(res.accepted_slots), 0)
        self.assertEqual(res.superseded_event_ids, ("e-stale",))

    def test_quarantines_dirty_fields_and_non_finite_metrics(self) -> None:
        """Malformed modality, overbooked capacity, and NaN scores are quarantined."""
        payload = FeedBatchPayload(
            feed_batch_id="feed_dirty",
            source_system="HIS",
            service_date="2026-06-15",
            events=(
                _make_event(event_id="e-mod", slot_id="S-MOD", modality="PET_UNKNOWN"),
                _make_event(event_id="e-cap", slot_id="S-CAP", capacity=2, booked_count=5, start_min=540, end_min=570),
                _make_event(event_id="e-nan", slot_id="S-NAN", urgency_score=math.nan, start_min=600, end_min=630),
                _make_event(event_id="e-ok", slot_id="S-OK", start_min=660, end_min=690),
            ),
        )
        res = self.parser.validate_batch(payload)
        self.assertEqual([s.slot_id for s in res.accepted_slots], ["S-OK"])
        reasons = {r.slot_id: r.reason_code for r in res.rejected_records}
        self.assertEqual(reasons["S-MOD"], "UNKNOWN_MODALITY")
        self.assertEqual(reasons["S-CAP"], "INVALID_CAPACITY_QUOTA")
        self.assertEqual(reasons["S-NAN"], "NON_FINITE_METRIC")

    def test_sample_normal_and_degraded_feeds_parse_cleanly(self) -> None:
        """Bundled normal feed accepts all 10 slots; degraded feed quarantines bad rows."""
        normal_payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        normal_res = self.parser.validate_batch(normal_payload)
        self.assertEqual(len(normal_res.accepted_slots), 10)
        self.assertEqual(len(normal_res.rejected_records), 0)

        dirty_payload = self.parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_degraded.json")
        dirty_res = self.parser.validate_batch(dirty_payload)
        self.assertEqual(len(dirty_res.accepted_slots), 3)
        self.assertEqual(dirty_res.deleted_slot_ids, ("EAST-CT04-20260615-1330",))
        self.assertGreaterEqual(len(dirty_res.rejected_records), 4)


if __name__ == "__main__":
    unittest.main()
