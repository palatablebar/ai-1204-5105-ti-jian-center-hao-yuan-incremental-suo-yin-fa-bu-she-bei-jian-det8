"""Interval overlap detector and monotonic event-sequence collapse engine (M1)."""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Iterable

from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    RawSlotDeltaEvent,
    RejectedFeedRecord,
    SlotOperation,
    SlotStatus,
)

OP_PRIORITY: dict[str, int] = {
    SlotOperation.UPSERT.value: 1,
    SlotOperation.UPDATE.value: 2,
    SlotOperation.DELETE.value: 3,
}


def half_open_overlaps(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
    """Check half-open interval overlap [start_a, end_a) vs [start_b, end_b)."""
    return start_a < end_b and start_b < end_a


def is_valid_iso_date(value: str) -> bool:
    """Verify strict YYYY-MM-DD service date formatting."""
    if len(value) != 10:
        return False
    try:
        dt.date.fromisoformat(value)
    except ValueError:
        return False
    return True


def parse_raw_events(
    raw_items: Iterable[dict[str, Any]],
) -> tuple[list[RawSlotDeltaEvent], list[RejectedFeedRecord]]:
    """Safely convert JSON mappings into RawSlotDeltaEvent objects."""
    parsed: list[RawSlotDeltaEvent] = []
    rejected: list[RejectedFeedRecord] = []
    for idx, item in enumerate(raw_items):
        if not isinstance(item, dict):
            rejected.append(
                RejectedFeedRecord(
                    event_id=f"row-{idx}",
                    slot_id="",
                    event_seq=-1,
                    reason_code="MALFORMED_ROW",
                    detail="Event payload must be a JSON object",
                )
            )
            continue
        try:
            event = RawSlotDeltaEvent.from_mapping(item)
        except (TypeError, ValueError) as exc:
            rejected.append(
                RejectedFeedRecord(
                    event_id=str(item.get("event_id", f"row-{idx}")),
                    slot_id=str(item.get("slot_id", "")),
                    event_seq=-1,
                    reason_code="TYPE_CONVERSION_ERROR",
                    detail=str(exc),
                )
            )
            continue
        parsed.append(event)
    return parsed, rejected


def collapse_by_monotonic_seq(
    events: list[RawSlotDeltaEvent],
    existing_seq_by_slot: dict[str, int] | None = None,
) -> tuple[dict[str, RawSlotDeltaEvent], list[str], list[RejectedFeedRecord]]:
    """Collapse duplicate or out-of-order events by latest event_seq.

    On equal event_seq for the same slot_id, DELETE takes precedence over UPDATE
    and UPSERT so a concurrent cancellation is never masked by a stale upsert.
    """
    existing_seq = existing_seq_by_slot or {}
    winners: dict[str, RawSlotDeltaEvent] = {}
    superseded_ids: list[str] = []
    rejected: list[RejectedFeedRecord] = []

    for event in events:
        if not event.slot_id:
            rejected.append(
                RejectedFeedRecord(
                    event_id=event.event_id or "missing-id",
                    slot_id="",
                    event_seq=event.event_seq,
                    reason_code="MISSING_SLOT_ID",
                    detail="slot_id is required for delta deduplication",
                )
            )
            continue
        if event.event_seq < 0:
            rejected.append(
                RejectedFeedRecord(
                    event_id=event.event_id,
                    slot_id=event.slot_id,
                    event_seq=event.event_seq,
                    reason_code="INVALID_EVENT_SEQ",
                    detail="event_seq must be a non-negative integer",
                )
            )
            continue
        if event.op_type not in OP_PRIORITY:
            rejected.append(
                RejectedFeedRecord(
                    event_id=event.event_id,
                    slot_id=event.slot_id,
                    event_seq=event.event_seq,
                    reason_code="UNKNOWN_OP_TYPE",
                    detail=f"Unsupported op_type={event.op_type!r}",
                )
            )
            continue

        baseline_seq = existing_seq.get(event.slot_id, -1)
        if event.event_seq < baseline_seq:
            superseded_ids.append(event.event_id)
            continue

        incumbent = winners.get(event.slot_id)
        if incumbent is None:
            winners[event.slot_id] = event
            continue

        incumbent_key = (incumbent.event_seq, OP_PRIORITY[incumbent.op_type], incumbent.event_id)
        candidate_key = (event.event_seq, OP_PRIORITY[event.op_type], event.event_id)
        if candidate_key > incumbent_key:
            superseded_ids.append(incumbent.event_id)
            winners[event.slot_id] = event
        else:
            superseded_ids.append(event.event_id)

    return winners, sorted(superseded_ids), rejected


def validate_single_slot_fields(
    event: RawSlotDeltaEvent,
    allowed_campuses: tuple[str, ...],
    allowed_modalities: tuple[str, ...],
    min_duration_min: int,
    max_duration_min: int,
) -> tuple[NormalizedSlotRecord | None, RejectedFeedRecord | None]:
    """Validate domain constraints and half-open duration bounds for one slot."""
    if event.campus_id not in allowed_campuses:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="UNKNOWN_CAMPUS",
            detail=f"campus_id={event.campus_id!r} not in configured campuses",
        )
    if event.modality not in allowed_modalities:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="UNKNOWN_MODALITY",
            detail=f"modality={event.modality!r} not in configured modalities",
        )
    if not event.device_id:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="MISSING_DEVICE_ID",
            detail="device_id must be non-empty",
        )
    if not is_valid_iso_date(event.service_date):
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="INVALID_SERVICE_DATE",
            detail=f"service_date={event.service_date!r} must follow YYYY-MM-DD",
        )
    if event.start_min < 0 or event.end_min > 1440 or event.end_min <= event.start_min:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="INVALID_HALF_OPEN_INTERVAL",
            detail=f"Interval [{event.start_min}, {event.end_min}) must satisfy 0 <= start < end <= 1440",
        )
    duration = event.end_min - event.start_min
    if duration < min_duration_min or duration > max_duration_min:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="DURATION_OUT_OF_RANGE",
            detail=f"duration={duration}m outside [{min_duration_min}, {max_duration_min}]",
        )
    if event.capacity <= 0 or event.booked_count < 0 or event.booked_count > event.capacity:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="INVALID_CAPACITY_QUOTA",
            detail=f"booked_count={event.booked_count} invalid for capacity={event.capacity}",
        )
    for field_name, metric in (
        ("urgency_score", event.urgency_score),
        ("device_load_affinity", event.device_load_affinity),
        ("travel_penalty_km", event.travel_penalty_km),
    ):
        if not math.isfinite(metric):
            return None, RejectedFeedRecord(
                event_id=event.event_id,
                slot_id=event.slot_id,
                event_seq=event.event_seq,
                reason_code="NON_FINITE_METRIC",
                detail=f"{field_name} must be finite, got {metric}",
            )
    if event.travel_penalty_km < 0.0:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="NEGATIVE_TRAVEL_PENALTY",
            detail=f"travel_penalty_km={event.travel_penalty_km} must be >= 0",
        )
    cleaned_tags = tuple(sorted({tag for tag in event.exam_tags if tag}))
    if not cleaned_tags:
        return None, RejectedFeedRecord(
            event_id=event.event_id,
            slot_id=event.slot_id,
            event_seq=event.event_seq,
            reason_code="EMPTY_EXAM_TAGS",
            detail="At least one exam tag is required for slot indexing",
        )

    record = NormalizedSlotRecord(
        slot_id=event.slot_id,
        event_seq=event.event_seq,
        campus_id=event.campus_id,
        device_id=event.device_id,
        modality=event.modality,
        service_date=event.service_date,
        start_min=event.start_min,
        end_min=event.end_min,
        capacity=event.capacity,
        booked_count=event.booked_count,
        exam_tags=cleaned_tags,
        requires_fasting=event.requires_fasting,
        contrast_capable=event.contrast_capable,
        wheelchair_accessible=event.wheelchair_accessible,
        urgency_score=event.urgency_score,
        device_load_affinity=event.device_load_affinity,
        travel_penalty_km=event.travel_penalty_km,
        status=SlotStatus.ACTIVE,
    )
    return record, None


def sweep_device_overlaps(
    candidate_slots: list[NormalizedSlotRecord],
    baseline_slots: Iterable[NormalizedSlotRecord] = (),
    deleted_slot_ids: set[str] | None = None,
) -> tuple[list[NormalizedSlotRecord], list[RejectedFeedRecord]]:
    """Reject any candidate slot overlapping an earlier or baseline device window.

    Adjacent half-open slots [480, 510) and [510, 540) are permitted because
    half_open_overlaps(480, 510, 510, 540) evaluates to False.
    """
    deleted = deleted_slot_ids or set()
    candidate_ids = {slot.slot_id for slot in candidate_slots}
    occupied_by_device: dict[tuple[str, str, str], list[NormalizedSlotRecord]] = {}

    for base in baseline_slots:
        if base.status != SlotStatus.ACTIVE:
            continue
        if base.slot_id in deleted or base.slot_id in candidate_ids:
            continue
        occupied_by_device.setdefault(base.device_day_key, []).append(base)

    accepted: list[NormalizedSlotRecord] = []
    rejected: list[RejectedFeedRecord] = []

    ordered = sorted(
        candidate_slots,
        key=lambda s: (s.device_day_key, s.start_min, s.end_min, s.event_seq, s.slot_id),
    )
    for slot in ordered:
        existing = occupied_by_device.setdefault(slot.device_day_key, [])
        conflict = next(
            (
                other
                for other in existing
                if half_open_overlaps(slot.start_min, slot.end_min, other.start_min, other.end_min)
            ),
            None,
        )
        if conflict is not None:
            rejected.append(
                RejectedFeedRecord(
                    event_id=f"seq-{slot.event_seq}",
                    slot_id=slot.slot_id,
                    event_seq=slot.event_seq,
                    reason_code="INTERVAL_OVERLAP_CONFLICT",
                    detail=(
                        f"[{slot.start_min}, {slot.end_min}) overlaps "
                        f"{conflict.slot_id} [{conflict.start_min}, {conflict.end_min}) "
                        f"on {slot.campus_id}/{slot.device_id}/{slot.service_date}"
                    ),
                )
            )
            continue
        existing.append(slot)
        accepted.append(slot)

    return accepted, rejected
