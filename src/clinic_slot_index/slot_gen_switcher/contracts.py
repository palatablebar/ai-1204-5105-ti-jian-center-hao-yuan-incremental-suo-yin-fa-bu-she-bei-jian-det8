"""Public data contracts and error types for WAL generation switching (M3)."""

from __future__ import annotations

import dataclasses
from enum import Enum
from typing import Any


class GenerationStatus(str, Enum):
    """Lifecycle states of an indexed clinic slot generation."""

    STAGING = "STAGING"
    ACTIVE = "ACTIVE"
    SUPERSEDED = "SUPERSEDED"
    ROLLED_BACK = "ROLLED_BACK"


class GenerationConflictError(RuntimeError):
    """Raised when optimistic CAS pointer switch fails due to stale expectations."""

    def __init__(
        self,
        expected_generation: str,
        actual_generation: str,
        expected_epoch: int | None,
        actual_epoch: int,
    ) -> None:
        self.expected_generation = expected_generation
        self.actual_generation = actual_generation
        self.expected_epoch = expected_epoch
        self.actual_epoch = actual_epoch
        super().__init__(
            f"CAS switch conflict: expected gen={expected_generation!r} "
            f"(epoch={expected_epoch}), actual gen={actual_generation!r} (epoch={actual_epoch})"
        )


class GenerationNotFoundError(KeyError):
    """Raised when a target generation does not exist in WAL storage."""


@dataclasses.dataclass(frozen=True)
class ActiveGenerationPointer:
    """Authoritative active generation pointer stored in SQLite WAL."""

    generation_id: str
    pointer_epoch: int
    updated_at: str
    updated_by: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class GenerationRecord:
    """Persisted metadata row for a staged, active, or historical generation."""

    generation_id: str
    parent_gen_id: str | None
    status: GenerationStatus
    source_batch_id: str
    generation_digest: str
    slot_count: int
    active_slot_count: int
    revoked_slot_count: int
    reaped_slot_count: int
    created_at: str
    notes: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "parent_gen_id": self.parent_gen_id,
            "status": self.status.value,
            "source_batch_id": self.source_batch_id,
            "generation_digest": self.generation_digest,
            "slot_count": self.slot_count,
            "active_slot_count": self.active_slot_count,
            "revoked_slot_count": self.revoked_slot_count,
            "reaped_slot_count": self.reaped_slot_count,
            "created_at": self.created_at,
            "notes": self.notes,
        }


@dataclasses.dataclass(frozen=True)
class GenerationSwitchReceipt:
    """Audit receipt returned after a successful CAS promotion or rollback."""

    previous_generation_id: str
    active_generation_id: str
    previous_epoch: int
    new_epoch: int
    operation: str
    actor: str
    generation_digest: str
    switched_at: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class GenerationReclaimRequest:
    """Parameters for retiring abandoned generations past the retention window.

    Safety anchors (the active pointer, the full active ancestor chain, and
    generations referenced by outage vouchers) are always protected regardless
    of the retention window.
    """

    retain_newest: int = 1
    retention_days: int | None = None
    dry_run: bool = False
    actor: str = "generation-gc"
    protected_generation_ids: tuple[str, ...] = ()

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> "GenerationReclaimRequest":
        """Build a reclaim request from a JSON/HTTP payload."""
        protected = raw.get("protected_generation_ids", ()) or ()
        retain_newest_raw = raw.get("retain_newest", raw.get("retention_count", 1))
        retention_days_raw = raw.get("retention_days")
        return cls(
            retain_newest=int(retain_newest_raw if retain_newest_raw is not None else 1),
            retention_days=int(retention_days_raw) if retention_days_raw is not None else None,
            dry_run=bool(raw.get("dry_run", False)),
            actor=str(raw.get("actor", "generation-gc")).strip() or "generation-gc",
            protected_generation_ids=tuple(str(item) for item in protected),
        )


@dataclasses.dataclass(frozen=True)
class GenerationReclaimReport:
    """Plan or execution summary for a generation retention reclamation pass."""

    dry_run: bool
    active_generation_id: str
    scanned_generation_count: int
    protected_generation_ids: tuple[str, ...]
    retained_generation_ids: tuple[str, ...]
    reclaimed_generation_ids: tuple[str, ...]
    skipped_generation_ids: tuple[str, ...]
    deleted_slot_records: int
    deleted_shard_postings: int
    deleted_shard_signatures: int
    retain_newest: int
    retention_days: int | None
    actor: str
    reclaimed_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "dry_run": self.dry_run,
            "active_generation_id": self.active_generation_id,
            "scanned_generation_count": self.scanned_generation_count,
            "protected_generation_ids": list(self.protected_generation_ids),
            "retained_generation_ids": list(self.retained_generation_ids),
            "reclaimed_generation_ids": list(self.reclaimed_generation_ids),
            "skipped_generation_ids": list(self.skipped_generation_ids),
            "deleted_slot_records": self.deleted_slot_records,
            "deleted_shard_postings": self.deleted_shard_postings,
            "deleted_shard_signatures": self.deleted_shard_signatures,
            "retain_newest": self.retain_newest,
            "retention_days": self.retention_days,
            "actor": self.actor,
            "reclaimed_at": self.reclaimed_at,
            "reclaimed_generation_count": len(self.reclaimed_generation_ids),
        }
