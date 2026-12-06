"""Retention planning and physical reclamation of retired generations (M3 GC).

The reclaimer only removes generations that are both:

1. outside the safety-protected set — the active pointer, the complete
   ``parent_gen_id`` ancestor chain of the active generation (the rollbackable
   lineage), generations referenced by signed outage vouchers, and any
   operator-pinned anchors; and
2. past the configured retention window — the newest ``retain_newest``
   eligible retired generations are kept, and an optional age cutoff may
   additionally apply.

Everything runs inside the caller's ``BEGIN IMMEDIATE`` transaction so the
protection decision and the deletions are atomic with respect to concurrent
publishes and rollbacks.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import re
import sqlite3

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.slot_gen_switcher.contracts import (
    GenerationReclaimRequest,
    GenerationStatus,
)

GEN_ID_RE = re.compile(r"^gen-(\d+)$")

#: Only terminal/non-active metadata states are eligible for physical reclaim.
RECLAIMABLE_STATUSES: frozenset[str] = frozenset(
    {
        GenerationStatus.STAGING.value,
        GenerationStatus.SUPERSEDED.value,
        GenerationStatus.ROLLED_BACK.value,
    }
)

_CHILD_TABLES = ("shard_postings", "shard_signatures", "slot_records")


@dataclasses.dataclass(frozen=True)
class ReclamationPlan:
    """Immutable GC decision computed inside one write transaction."""

    active_generation_id: str
    scanned_generation_count: int
    protected_ids: tuple[str, ...]
    candidate_ids: tuple[str, ...]
    reclaimed_ids: tuple[str, ...]
    retained_ids: tuple[str, ...]
    skipped_ids: tuple[str, ...]
    projected_counts: dict[str, int]


def generation_sequence(generation_id: str) -> int:
    """Return the monotonic numeric suffix of a ``gen-NNNN`` id, or -1."""
    match = GEN_ID_RE.match(generation_id)
    return int(match.group(1)) if match else -1


def generation_order_key(row: sqlite3.Row) -> tuple[int, str, str]:
    """Chronological ordering key: monotonic sequence, then created_at, then id."""
    return (generation_sequence(row["generation_id"]), row["created_at"], row["generation_id"])


def parse_generation_timestamp(value: str) -> dt.datetime | None:
    """Parse the UTC ISO-8601 second-precision timestamp used by the store."""
    try:
        return dt.datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=dt.timezone.utc
        )
    except (TypeError, ValueError):
        return None


def collect_active_lineage(conn: sqlite3.Connection, active_generation_id: str) -> set[str]:
    """Walk ``parent_gen_id`` from the active generation to genesis with cycle guard."""
    protected: set[str] = set()
    cursor: str | None = active_generation_id
    seen: set[str] = set()
    while cursor is not None:
        if cursor in seen:
            break
        seen.add(cursor)
        row = conn.execute(
            "SELECT parent_gen_id FROM index_generations WHERE generation_id = ?",
            (cursor,),
        ).fetchone()
        if row is None:
            # Broken link: the missing ancestor is absent from the table and
            # therefore can never be selected for deletion anyway.
            break
        protected.add(cursor)
        cursor = row["parent_gen_id"]
    return protected


def collect_voucher_anchors(conn: sqlite3.Connection) -> set[str]:
    """Collect generation ids referenced by signed outage revocation vouchers."""
    anchors: set[str] = set()
    rows = conn.execute(
        "SELECT from_generation_id, to_generation_id FROM outage_vouchers"
    ).fetchall()
    for row in rows:
        if row["from_generation_id"]:
            anchors.add(str(row["from_generation_id"]))
        if row["to_generation_id"]:
            anchors.add(str(row["to_generation_id"]))
    return anchors


def compute_protected_generation_ids(
    conn: sqlite3.Connection,
    active_generation_id: str,
    extra_pinned: tuple[str, ...] | list[str] = (),
    protect_vouchers: bool = True,
) -> set[str]:
    """Build the never-reclaimable anchor set for a GC pass."""
    protected = {active_generation_id}
    protected.update(collect_active_lineage(conn, active_generation_id))
    if protect_vouchers:
        protected.update(collect_voucher_anchors(conn))
    protected.update(gid for gid in extra_pinned if gid)
    return protected


def count_artifacts_for_generations(
    conn: sqlite3.Connection,
    generation_ids: tuple[str, ...] | list[str],
) -> dict[str, int]:
    """Count child-table rows owned by the given generations."""
    counts = {"slot_records": 0, "shard_postings": 0, "shard_signatures": 0}
    if not generation_ids:
        return counts
    placeholders = ",".join("?" for _ in generation_ids)
    for table in _CHILD_TABLES:
        row = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE generation_id IN ({placeholders})",
            tuple(generation_ids),
        ).fetchone()
        counts[table] = int(row["cnt"]) if row else 0
    return counts


def build_reclamation_plan(
    conn: sqlite3.Connection,
    request: GenerationReclaimRequest,
    *,
    protect_vouchers: bool = True,
    now: dt.datetime | None = None,
) -> ReclamationPlan:
    """Classify every generation as protected / retained / reclaimable / skipped."""
    pointer_row = conn.execute(
        "SELECT generation_id FROM active_pointer WHERE singleton_id = 1"
    ).fetchone()
    if pointer_row is None:
        raise RuntimeError("WAL active_pointer row is missing")
    active_generation_id = str(pointer_row["generation_id"])

    rows = conn.execute("SELECT * FROM index_generations").fetchall()
    protected = compute_protected_generation_ids(
        conn,
        active_generation_id,
        extra_pinned=request.protected_generation_ids,
        protect_vouchers=protect_vouchers,
    )

    candidate_rows = [row for row in rows if row["generation_id"] not in protected]
    skipped_ids = tuple(
        sorted(
            row["generation_id"]
            for row in candidate_rows
            if row["status"] not in RECLAIMABLE_STATUSES
        )
    )
    retired_rows = [
        row for row in candidate_rows if row["status"] in RECLAIMABLE_STATUSES
    ]
    # Oldest first so the newest-K window is unambiguous.
    retired_rows.sort(key=generation_order_key)

    retain_newest = max(0, int(request.retain_newest))
    newest_window: set[str] = set()
    if retain_newest > 0:
        newest_window = {row["generation_id"] for row in retired_rows[-retain_newest:]}

    cutoff: dt.datetime | None = None
    if request.retention_days is not None:
        reference = now or dt.datetime.now(dt.timezone.utc)
        cutoff = reference - dt.timedelta(days=max(0, int(request.retention_days)))

    reclaimed: list[str] = []
    retained: list[str] = []
    for row in retired_rows:
        generation_id = row["generation_id"]
        if generation_id in newest_window:
            retained.append(generation_id)
            continue
        if cutoff is not None:
            created_at = parse_generation_timestamp(row["created_at"])
            # Unparseable timestamps are retained rather than risk deleting an
            # anchor we cannot date safely.
            if created_at is None or created_at > cutoff:
                retained.append(generation_id)
                continue
        reclaimed.append(generation_id)

    counts = count_artifacts_for_generations(conn, reclaimed)
    return ReclamationPlan(
        active_generation_id=active_generation_id,
        scanned_generation_count=len(rows),
        protected_ids=tuple(sorted(protected)),
        candidate_ids=tuple(sorted(row["generation_id"] for row in candidate_rows)),
        reclaimed_ids=tuple(reclaimed),
        retained_ids=tuple(sorted(retained)),
        skipped_ids=skipped_ids,
        projected_counts=counts,
    )


def execute_reclamation(
    db: SlotWalDatabase,
    conn: sqlite3.Connection,
    plan: ReclamationPlan,
    actor: str,
) -> dict[str, int]:
    """Delete all artifacts and metadata rows for the plan's reclaimed generations."""
    generation_ids = list(plan.reclaimed_ids)
    if generation_ids:
        placeholders = ",".join("?" for _ in generation_ids)
        # Child tables first, then the generation metadata row.
        for table in ("shard_postings", "shard_signatures", "slot_records"):
            conn.execute(
                f"DELETE FROM {table} WHERE generation_id IN ({placeholders})",
                tuple(generation_ids),
            )
        conn.execute(
            f"DELETE FROM index_generations WHERE generation_id IN ({placeholders})",
            tuple(generation_ids),
        )

    db.record_audit_event(
        conn=conn,
        generation_id=plan.active_generation_id,
        event_type="GENERATION_RECLAIMED",
        actor=actor,
        payload={
            "active_generation_id": plan.active_generation_id,
            "reclaimed_generation_ids": list(plan.reclaimed_ids),
            "protected_generation_ids": list(plan.protected_ids),
            "retained_generation_ids": list(plan.retained_ids),
            "deleted_slot_records": plan.projected_counts["slot_records"],
            "deleted_shard_postings": plan.projected_counts["shard_postings"],
            "deleted_shard_signatures": plan.projected_counts["shard_signatures"],
            "dry_run": False,
        },
    )
    return dict(plan.projected_counts)
