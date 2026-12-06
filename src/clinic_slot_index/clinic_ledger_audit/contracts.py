"""Public data contracts for clinic slot conservation auditing and snapshots (M7)."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class AuditFinding:
    """Single invariant violation or verification warning emitted by the auditor."""

    check_code: str
    severity: str
    message: str
    affected_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_code": self.check_code,
            "severity": self.severity,
            "message": self.message,
            "affected_ids": list(self.affected_ids),
        }


@dataclasses.dataclass(frozen=True)
class ConservationSummary:
    """Slot balance sheet for the active index generation."""

    generation_id: str
    total_persisted_slots: int
    active_bookable_slots: int
    active_full_slots: int
    revoked_slots: int
    expired_or_tombstoned_slots: int
    reaped_slots_recorded: int
    total_postings: int
    shard_count: int
    outage_voucher_count: int
    conservation_balanced: bool

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class LedgerAuditReport:
    """Comprehensive verification report across WAL generations, shards, and vouchers."""

    generation_id: str
    pointer_epoch: int
    journal_mode: str
    lineage_chain: tuple[str, ...]
    conservation: ConservationSummary
    ghost_slot_ids: tuple[str, ...]
    overlap_pairs: tuple[tuple[str, str], ...]
    digest_verified: bool
    passed: bool
    findings: tuple[AuditFinding, ...]
    report_digest: str
    audited_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "pointer_epoch": self.pointer_epoch,
            "journal_mode": self.journal_mode,
            "lineage_chain": list(self.lineage_chain),
            "conservation": self.conservation.to_dict(),
            "ghost_slot_ids": list(self.ghost_slot_ids),
            "overlap_pairs": [list(pair) for pair in self.overlap_pairs],
            "digest_verified": self.digest_verified,
            "passed": self.passed,
            "findings": [item.to_dict() for item in self.findings],
            "report_digest": self.report_digest,
            "audited_at": self.audited_at,
        }


@dataclasses.dataclass(frozen=True)
class SnapshotExportReceipt:
    """Confirmation metadata emitted after atomically exporting a release snapshot."""

    output_path: str
    generation_id: str
    pointer_epoch: int
    snapshot_digest: str
    bytes_written: int
    exported_at: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)
