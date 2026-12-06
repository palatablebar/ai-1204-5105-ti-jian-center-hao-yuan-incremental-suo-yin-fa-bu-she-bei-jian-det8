"""Public facade service for clinic shift feed parsing and validation (M1)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from clinic_slot_index.core.slot_wal_db import ClinicShardConfig, load_shard_config
from clinic_slot_index.schedule_feed_parser.contracts import (
    FeedBatchPayload,
    FeedValidationResult,
    NormalizedSlotRecord,
    RejectedFeedRecord,
    SlotOperation,
)
from clinic_slot_index.schedule_feed_parser.interval_validator import (
    collapse_by_monotonic_seq,
    parse_raw_events,
    sweep_device_overlaps,
    validate_single_slot_fields,
)


class ScheduleFeedParserService:
    """Validates incremental clinic exam shift feeds and enforces interval invariants."""

    def __init__(self, config: ClinicShardConfig | None = None) -> None:
        self.config = config or load_shard_config()

    def load_batch_file(self, feed_path: str | Path) -> FeedBatchPayload:
        """Read a JSON delta feed batch from disk into a FeedBatchPayload."""
        raw = json.loads(Path(feed_path).read_text(encoding="utf-8"))
        return self.build_payload(raw)

    def build_payload(self, raw: dict[str, Any]) -> FeedBatchPayload:
        """Convert an untrusted dictionary into a FeedBatchPayload envelope."""
        events = raw.get("events", [])
        if not isinstance(events, list):
            raise ValueError("Feed payload 'events' field must be a list")
        return FeedBatchPayload(
            feed_batch_id=str(raw.get("feed_batch_id", "feed_unnamed")).strip() or "feed_unnamed",
            source_system=str(raw.get("source_system", "UNKNOWN")).strip() or "UNKNOWN",
            service_date=str(raw.get("service_date", "")).strip(),
            events=tuple(events),
        )

    def validate_batch(
        self,
        payload: FeedBatchPayload,
        baseline_slots: Iterable[NormalizedSlotRecord] = (),
        existing_seq_by_slot: dict[str, int] | None = None,
    ) -> FeedValidationResult:
        """Parse, deduplicate by monotonic seq, validate fields, and block overlaps."""
        parsed_events, rejected = parse_raw_events(payload.events)
        winners, superseded_ids, seq_rejected = collapse_by_monotonic_seq(
            parsed_events,
            existing_seq_by_slot=existing_seq_by_slot,
        )
        rejected.extend(seq_rejected)

        deleted_slot_ids: list[str] = []
        valid_candidates: list[NormalizedSlotRecord] = []

        for slot_id in sorted(winners):
            event = winners[slot_id]
            if event.op_type == SlotOperation.DELETE.value:
                deleted_slot_ids.append(slot_id)
                continue
            record, err = validate_single_slot_fields(
                event=event,
                allowed_campuses=self.config.campuses,
                allowed_modalities=self.config.modalities,
                min_duration_min=self.config.min_slot_duration_min,
                max_duration_min=self.config.max_slot_duration_min,
            )
            if err is not None:
                rejected.append(err)
            elif record is not None:
                valid_candidates.append(record)

        accepted, overlap_rejected = sweep_device_overlaps(
            candidate_slots=valid_candidates,
            baseline_slots=baseline_slots,
            deleted_slot_ids=set(deleted_slot_ids),
        )
        rejected.extend(overlap_rejected)
        rejected.sort(key=lambda item: (item.slot_id, item.event_seq, item.reason_code, item.event_id))

        return FeedValidationResult(
            feed_batch_id=payload.feed_batch_id,
            total_events=len(payload.events),
            accepted_slots=tuple(accepted),
            deleted_slot_ids=tuple(sorted(deleted_slot_ids)),
            superseded_event_ids=tuple(superseded_ids),
            rejected_records=tuple(rejected),
        )

    def merge_into_baseline(
        self,
        baseline_slots: Iterable[NormalizedSlotRecord],
        validation: FeedValidationResult,
    ) -> tuple[NormalizedSlotRecord, ...]:
        """Apply validated delta slots and deletes onto a prior active slot set."""
        by_id: dict[str, NormalizedSlotRecord] = {slot.slot_id: slot for slot in baseline_slots}
        for slot_id in validation.deleted_slot_ids:
            by_id.pop(slot_id, None)
        for slot in validation.accepted_slots:
            by_id[slot.slot_id] = slot
        return tuple(sorted(by_id.values(), key=lambda s: (s.service_date, s.campus_id, s.device_id, s.start_min, s.slot_id)))
