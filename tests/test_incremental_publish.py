"""Tests for campus-level incremental shard publishing (copy-on-write inheritance).

Covers the requirement that a single-campus schedule delta only rebuilds the
affected shard(s); untouched campus shards are inherited verbatim with identical
signatures, and incremental results are query-equivalent to a full rebuild.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index import DeviceShardIndexService
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.exam_query_planner.service import ExamQueryPlannerService
from clinic_slot_index.schedule_feed_parser import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher import SlotGenerationSwitcherService

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"

NORTH_CT_UPDATE = {
    "event_id": "evt-north-tweak-1",
    "slot_id": "NORTH-CT01-20260615-0800",
    "event_seq": 100,
    "op_type": "UPDATE",
    "campus_id": "NORTH",
    "device_id": "CT-N01",
    "modality": "CT",
    "service_date": "2026-06-15",
    "start_min": 480,
    "end_min": 510,
    "capacity": 4,
    "booked_count": 3,
    "exam_tags": ["chest_ct", "low_dose", "lung_screening", "non_contrast", "pm_followup"],
    "requires_fasting": False,
    "contrast_capable": False,
    "wheelchair_accessible": True,
    "urgency_score": 700.0,
    "device_load_affinity": 2.4,
    "travel_penalty_km": 3.2,
}

EAST_US_DELETE = {
    "event_id": "evt-east-delete-1",
    "slot_id": "EAST-US03-20260615-0800",
    "event_seq": 200,
    "op_type": "DELETE",
    "campus_id": "EAST",
    "device_id": "US-E03",
    "modality": "ULTRASOUND",
    "service_date": "2026-06-15",
    "start_min": 480,
    "end_min": 500,
    "capacity": 6,
    "booked_count": 2,
    "exam_tags": ["abdominal_us"],
    "requires_fasting": True,
    "contrast_capable": False,
    "wheelchair_accessible": True,
    "urgency_score": 740.0,
    "device_load_affinity": 2.9,
    "travel_penalty_km": 6.5,
}


def make_runtime(db_path: Path) -> tuple[SlotWalDatabase, ScheduleFeedParserService, DeviceShardIndexService, SlotGenerationSwitcherService, ExamQueryPlannerService]:
    db = SlotWalDatabase(db_path)
    parser = ScheduleFeedParserService()
    shards = DeviceShardIndexService(db)
    switcher = SlotGenerationSwitcherService(db, shards)
    planner = ExamQueryPlannerService(shards, switcher)
    return db, parser, shards, switcher, planner


def seed_full_feed(parser: ScheduleFeedParserService, switcher: SlotGenerationSwitcherService) -> tuple:
    payload = parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
    validation = parser.validate_batch(payload)
    record, receipt = switcher.publish_generation(
        slots=validation.accepted_slots,
        source_batch_id=payload.feed_batch_id,
        actor="test-seed",
    )
    return payload, validation, record, receipt


def publish_delta_via_entry(
    parser: ScheduleFeedParserService,
    shards: DeviceShardIndexService,
    switcher: SlotGenerationSwitcherService,
    events: list[dict],
    batch_id: str,
    *,
    incremental: bool = True,
) -> tuple:
    """Mirror the CLI/HTTP publish orchestration for a synthetic delta batch."""
    payload = parser.build_payload({"feed_batch_id": batch_id, "events": events})
    pointer = switcher.get_active_pointer()
    baseline = shards.load_generation_slots(pointer.generation_id, include_inactive=True)
    existing_seq = {slot.slot_id: slot.event_seq for slot in baseline}
    validation = parser.validate_batch(
        payload,
        baseline_slots=baseline,
        existing_seq_by_slot=existing_seq,
    )
    merged = parser.merge_into_baseline(baseline, validation)
    changed_keys = shards.delta_changed_shard_keys(
        accepted_slots=validation.accepted_slots,
        deleted_slot_ids=validation.deleted_slot_ids,
        baseline_slots=baseline,
    )
    record, receipt = switcher.publish_generation(
        slots=merged,
        source_batch_id=batch_id,
        actor="test-delta",
        incremental_shards=incremental,
        changed_shard_keys=changed_keys if incremental else None,
    )
    summary = switcher.get_shard_build_summary(record.generation_id)
    return validation, record, receipt, summary


class TestIncrementalShardPublish(unittest.TestCase):
    """Single-campus deltas must rebuild only affected shards; others are inherited."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db, self.parser, self.shards, self.switcher, self.planner = make_runtime(
            self.tmp / "incremental.db"
        )
        seed_full_feed(self.parser, self.switcher)
        self.sig1 = {
            sig.shard_key: sig
            for sig in self.shards.list_shard_signatures("gen-0001")
        }
        self.assertEqual(len(self.sig1), 7)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_north_delta_rebuilds_only_north_ct_early_and_inherits_everything_else(self) -> None:
        """The changed shard is rebuilt; all other campus/band shards keep identical digests."""
        builder_calls = []
        real_builder = None
        import clinic_slot_index.device_shard_index.service as shard_service_module
        real_builder = shard_service_module.build_shard_postings

        def counting_builder(*args, **kwargs):
            builder_calls.append(kwargs.get("shard_key") or args[1])
            return real_builder(*args, **kwargs)

        with mock.patch.object(
            shard_service_module, "build_shard_postings", side_effect=counting_builder
        ):
            _, record, _, summary = publish_delta_via_entry(
                self.parser, self.shards, self.switcher,
                [NORTH_CT_UPDATE], "feed-north-tweak",
            )

        self.assertEqual(record.generation_id, "gen-0002")
        self.assertEqual(summary.rebuilt_shard_keys, ("NORTH:CT:EARLY",))
        self.assertIn("NORTH:MRI:MORNING", summary.inherited_shard_keys)
        self.assertIn("EAST:ULTRASOUND:EARLY", summary.inherited_shard_keys)
        self.assertIn("SOUTH:CT:MORNING", summary.inherited_shard_keys)
        self.assertIn("WEST:ENDOSCOPY:MORNING", summary.inherited_shard_keys)
        # The BM25 builder ran exactly once (only the affected physical shard).
        self.assertEqual(builder_calls, ["NORTH:CT:EARLY"])

        sig2 = {
            sig.shard_key: sig
            for sig in self.shards.list_shard_signatures("gen-0002")
        }
        for key, sig1 in self.sig1.items():
            sig2_entry = sig2[key]
            if key == "NORTH:CT:EARLY":
                self.assertNotEqual(sig1.shard_digest, sig2_entry.shard_digest)
                self.assertGreater(sig2_entry.posting_count, sig1.posting_count)
            else:
                # Inherited shards are byte-identical artifacts across generations.
                self.assertEqual(sig1.shard_digest, sig2_entry.shard_digest, key)
                self.assertEqual(sig1.slot_count, sig2_entry.slot_count, key)
                self.assertEqual(sig1.posting_count, sig2_entry.posting_count, key)
                self.assertEqual(sig1.tombstone_count, sig2_entry.tombstone_count, key)

    def test_incremental_publish_is_query_equivalent_to_full_rebuild(self) -> None:
        """Incremental copy-on-write yields exactly the same rankings as a full rebuild."""
        queries = [
            SlotQueryRequest(query_id="q1", exam_query="chest_ct low_dose", modality="CT", top_k=8),
            SlotQueryRequest(query_id="q2", exam_query="brain_mri 3t_high_res", modality="MRI", top_k=8),
            SlotQueryRequest(query_id="q3", exam_query="abdominal_us liver", modality="ULTRASOUND", top_k=8),
            SlotQueryRequest(query_id="q4", exam_query="gastroscopy painless_endo", modality="ENDOSCOPY", top_k=8),
            SlotQueryRequest(query_id="q5", exam_query="chest_ct", campus_id="NORTH", top_k=8),
            SlotQueryRequest(query_id="q6", exam_query="thyroid_us", campus_id="EAST", top_k=8),
        ]

        inc_resp = []
        publish_delta_via_entry(
            self.parser, self.shards, self.switcher, [NORTH_CT_UPDATE], "feed-north-inc"
        )
        for req in queries:
            inc_resp.append(self.planner.query_one(req).to_dict())

        # Mirror the exact same history in a second database using full rebuilds.
        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        db2, parser2, shards2, switcher2, planner2 = make_runtime(Path(tmp2.name) / "full.db")
        seed_full_feed(parser2, switcher2)
        publish_delta_via_entry(
            parser2, shards2, switcher2, [NORTH_CT_UPDATE], "feed-north-inc", incremental=False
        )
        full_resp = [planner2.query_one(req).to_dict() for req in queries]

        for inc, full in zip(inc_resp, full_resp):
            self.assertEqual(inc["generation_id"], full["generation_id"])
            self.assertEqual(
                [(h["slot_id"], h["rank"], h["scores"]) for h in inc["hits"]],
                [(h["slot_id"], h["rank"], h["scores"]) for h in full["hits"]],
            )

    def test_delete_delta_rebuilds_only_deleted_slot_shard(self) -> None:
        """A DELETE delta removes the slot from its shard; other campuses stay inherited."""
        _, record, _, summary = publish_delta_via_entry(
            self.parser, self.shards, self.switcher, [EAST_US_DELETE], "feed-east-delete"
        )
        self.assertEqual(record.generation_id, "gen-0002")
        self.assertEqual(summary.rebuilt_shard_keys, ("EAST:ULTRASOUND:EARLY",))
        self.assertNotIn("EAST:CT:AFTERNOON", summary.rebuilt_shard_keys)
        self.assertIn("EAST:CT:AFTERNOON", summary.inherited_shard_keys)

        resp = self.planner.query_one(
            SlotQueryRequest(query_id="q-del", exam_query="abdominal_us liver", modality="ULTRASOUND", top_k=10)
        )
        hit_ids = {hit.slot_id for hit in resp.hits}
        self.assertNotIn("EAST-US03-20260615-0800", hit_ids)

        thyroid = self.planner.query_one(
            SlotQueryRequest(query_id="q-thy", exam_query="thyroid_us carotid", modality="ULTRASOUND", top_k=10)
        )
        self.assertIn("EAST-US03-20260615-0820", {h.slot_id for h in thyroid.hits})

        north_ct = self.planner.query_one(
            SlotQueryRequest(query_id="q-north", exam_query="chest_ct", campus_id="NORTH", top_k=10)
        )
        self.assertEqual(len(north_ct.hits), 2)

    def test_content_drift_is_rebuilt_even_without_matching_hint(self) -> None:
        """The content-diff safety net rebuilds a drifted shard despite an empty hint."""
        pointer = self.switcher.get_active_pointer()
        baseline = self.shards.load_generation_slots(pointer.generation_id, include_inactive=True)
        updated = [
            dataclasses.replace(
                slot,
                booked_count=0,
                exam_tags=tuple(sorted(set(slot.exam_tags) | {"brand_new_protocol"})),
            )
            if slot.slot_id == "SOUTH-CT02-20260615-1000"
            else slot
            for slot in baseline
        ]
        with self.db.write_tx() as conn:
            summary = self.shards.write_generation_shards_incremental(
                conn=conn,
                generation_id="gen-9001",
                base_generation_id="gen-0001",
                slots=updated,
                changed_shard_keys=(),
            )
        self.assertEqual(summary.rebuilt_shard_keys, ("SOUTH:CT:MORNING",))
        self.assertIn("NORTH:CT:EARLY", summary.inherited_shard_keys)
        # The drifted shard signature must differ from the base.
        base_sig = self.sig1["SOUTH:CT:MORNING"]
        new_sig = next(s for s in summary.signatures if s.shard_key == "SOUTH:CT:MORNING")
        self.assertNotEqual(base_sig.shard_digest, new_sig.shard_digest)

    def test_first_publish_through_incremental_path_builds_all_shards(self) -> None:
        """Publishing the initial full feed against genesis inherits nothing and builds all."""
        fresh_tmp = tempfile.TemporaryDirectory()
        self.addCleanup(fresh_tmp.cleanup)
        _, parser, shards, switcher, _ = make_runtime(Path(fresh_tmp.name) / "first.db")
        payload = parser.load_batch_file(SAMPLE_DIR / "clinic_shift_feed_normal.json")
        validation = parser.validate_batch(payload)
        pointer = switcher.get_active_pointer()
        self.assertEqual(pointer.generation_id, "gen-0000")
        summary = switcher.stage_generation(
            slots=validation.accepted_slots,
            source_batch_id="initial",
            incremental_shards=True,
            changed_shard_keys=shards.delta_changed_shard_keys(
                validation.accepted_slots, (), ()
            ),
        )
        build = switcher.get_shard_build_summary(summary.generation_id)
        self.assertEqual(build.generation_id, "gen-0001")
        self.assertEqual(len(build.rebuilt_shard_keys), 7)
        self.assertEqual(build.inherited_shard_keys, ())

    def test_incremental_publish_keeps_audit_conservation_green(self) -> None:
        """Audit conservation/digest/lineage all pass after an incremental delta publish."""
        from clinic_slot_index.clinic_ledger_audit import ClinicLedgerAuditService

        publish_delta_via_entry(
            self.parser, self.shards, self.switcher, [NORTH_CT_UPDATE], "feed-north-tweak"
        )
        auditor = ClinicLedgerAuditService(self.db, self.switcher)
        report = auditor.run_audit()
        self.assertTrue(report.passed, [f.message for f in report.findings])
        self.assertTrue(report.digest_verified)
        self.assertTrue(report.conservation.conservation_balanced)
        self.assertEqual(report.lineage_chain, ("gen-0000", "gen-0001", "gen-0002"))
        self.assertEqual(report.ghost_slot_ids, ())


if __name__ == "__main__":
    unittest.main()
