"""Expiration evaluator and tombstone shard compaction engine (M6)."""

from __future__ import annotations

import dataclasses
import datetime as dt
from typing import Iterable

from clinic_slot_index.core.slot_wal_db import ClinicShardConfig
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)
from clinic_slot_index.stale_slot_reaper.contracts import (
    CompactionPlan,
    ReaperRequest,
)


def validate_reaper_request(req: ReaperRequest) -> None:
    """Validate cutoff date and minute-of-day bounds."""
    try:
        dt.date.fromisoformat(req.cutoff_date)
    except ValueError as exc:
        raise ValueError(f"Invalid cutoff_date={req.cutoff_date!r}: {exc}") from exc
    if req.cutoff_minute < 0 or req.cutoff_minute > 1440:
        raise ValueError(f"cutoff_minute={req.cutoff_minute} must be within [0, 1440]")


def is_slot_expired(
    slot: NormalizedSlotRecord,
    cutoff_date: str,
    cutoff_minute: int,
) -> bool:
    """Evaluate half-open slot expiration at (cutoff_date, cutoff_minute)."""
    if slot.service_date < cutoff_date:
        return True
    if slot.service_date > cutoff_date:
        return False
    return slot.end_min <= cutoff_minute


def build_compaction_plan(
    source_generation_id: str,
    slots: Iterable[NormalizedSlotRecord],
    req: ReaperRequest,
    config: ClinicShardConfig,
) -> tuple[CompactionPlan, list[NormalizedSlotRecord], int]:
    """Partition slots into surviving active, newly expired, and existing tombstones."""
    surviving_active_ids: list[str] = []
    newly_expired_ids: list[str] = []
    existing_tombstone_ids: list[str] = []
    affected_shards: set[str] = set()
    next_slots: list[NormalizedSlotRecord] = []
    purged_count = 0

    all_slots = sorted(slots, key=lambda s: s.slot_id)
    for slot in all_slots:
        band = config.resolve_time_band(slot.start_min)
        shard_key = f"{slot.campus_id}:{slot.modality}:{band}"
        if slot.status != SlotStatus.ACTIVE:
            existing_tombstone_ids.append(slot.slot_id)
            affected_shards.add(shard_key)
            if req.purge_tombstones:
                purged_count += 1
            else:
                next_slots.append(slot)
            continue

        if is_slot_expired(slot, req.cutoff_date, req.cutoff_minute):
            newly_expired_ids.append(slot.slot_id)
            affected_shards.add(shard_key)
            if req.purge_tombstones:
                purged_count += 1
            else:
                next_slots.append(
                    dataclasses.replace(
                        slot,
                        status=SlotStatus.EXPIRED,
                    )
                )
            continue

        surviving_active_ids.append(slot.slot_id)
        next_slots.append(slot)

    plan = CompactionPlan(
        source_generation_id=source_generation_id,
        cutoff_date=req.cutoff_date,
        cutoff_minute=req.cutoff_minute,
        total_input_slots=len(all_slots),
        surviving_active_ids=tuple(surviving_active_ids),
        newly_expired_ids=tuple(newly_expired_ids),
        existing_tombstone_ids=tuple(existing_tombstone_ids),
        affected_shards=tuple(sorted(affected_shards)),
    )
    return plan, next_slots, purged_count
