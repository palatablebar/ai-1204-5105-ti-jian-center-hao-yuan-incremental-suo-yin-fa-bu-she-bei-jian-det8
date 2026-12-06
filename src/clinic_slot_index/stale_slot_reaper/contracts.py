"""Public data contracts for stale slot reaping and shard compaction (M6)."""

from __future__ import annotations

import dataclasses
from typing import Any

from clinic_slot_index.slot_gen_switcher.contracts import (
    GenerationReclaimReport,
    GenerationReclaimRequest,
)

__all__ = [
    "CompactionPlan",
    "GenerationReclaimReport",
    "GenerationReclaimRequest",
    "ReaperRequest",
    "ReaperResult",
]


@dataclasses.dataclass(frozen=True)
class ReaperRequest:
    """Parameters controlling expired-window pruning and tombstone compaction."""

    cutoff_date: str
    cutoff_minute: int
    purge_tombstones: bool = True
    actor: str = "stale-slot-reaper"
    expected_active_gen: str | None = None

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> ReaperRequest:
        """Build a ReaperRequest from JSON payload."""
        return cls(
            cutoff_date=str(raw["cutoff_date"]).strip(),
            cutoff_minute=int(raw.get("cutoff_minute", 0)),
            purge_tombstones=bool(raw.get("purge_tombstones", True)),
            actor=str(raw.get("actor", "stale-slot-reaper")).strip() or "stale-slot-reaper",
            expected_active_gen=str(raw["expected_active_gen"]).strip()
            if raw.get("expected_active_gen")
            else None,
        )


@dataclasses.dataclass(frozen=True)
class CompactionPlan:
    """Dry-run breakdown of slots eligible for expiration or physical purge."""

    source_generation_id: str
    cutoff_date: str
    cutoff_minute: int
    total_input_slots: int
    surviving_active_ids: tuple[str, ...]
    newly_expired_ids: tuple[str, ...]
    existing_tombstone_ids: tuple[str, ...]
    affected_shards: tuple[str, ...]

    @property
    def needs_compaction(self) -> bool:
        """True if at least one expired or tombstoned slot requires cleanup."""
        return bool(self.newly_expired_ids or self.existing_tombstone_ids)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_generation_id": self.source_generation_id,
            "cutoff_date": self.cutoff_date,
            "cutoff_minute": self.cutoff_minute,
            "total_input_slots": self.total_input_slots,
            "surviving_active_count": len(self.surviving_active_ids),
            "newly_expired_ids": list(self.newly_expired_ids),
            "existing_tombstone_ids": list(self.existing_tombstone_ids),
            "affected_shards": list(self.affected_shards),
            "needs_compaction": self.needs_compaction,
        }


@dataclasses.dataclass(frozen=True)
class ReaperResult:
    """Summary emitted after executing stale slot reaping and shard compaction."""

    source_generation_id: str
    target_generation_id: str
    compacted: bool
    purge_tombstones: bool
    surviving_active_count: int
    expired_reaped_count: int
    tombstones_purged_count: int
    reaped_slot_ids: tuple[str, ...]
    shard_count_before: int
    shard_count_after: int
    posting_count_before: int
    posting_count_after: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_generation_id": self.source_generation_id,
            "target_generation_id": self.target_generation_id,
            "compacted": self.compacted,
            "purge_tombstones": self.purge_tombstones,
            "surviving_active_count": self.surviving_active_count,
            "expired_reaped_count": self.expired_reaped_count,
            "tombstones_purged_count": self.tombstones_purged_count,
            "reaped_slot_ids": list(self.reaped_slot_ids),
            "shard_count_before": self.shard_count_before,
            "shard_count_after": self.shard_count_after,
            "posting_count_before": self.posting_count_before,
            "posting_count_after": self.posting_count_after,
        }
