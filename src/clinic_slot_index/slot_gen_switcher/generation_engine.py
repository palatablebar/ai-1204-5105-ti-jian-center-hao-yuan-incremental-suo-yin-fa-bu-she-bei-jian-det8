"""SQLite WAL generation state machine and optimistic CAS pointer switcher (M3)."""

from __future__ import annotations

import re
import sqlite3
from typing import Iterable

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase, utc_now_iso
from clinic_slot_index.device_shard_index.contracts import ShardBuildSummary
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)
from clinic_slot_index.slot_gen_switcher.contracts import (
    ActiveGenerationPointer,
    GenerationConflictError,
    GenerationNotFoundError,
    GenerationRecord,
    GenerationStatus,
    GenerationSwitchReceipt,
)

GEN_ID_RE = re.compile(r"^gen-(\d+)$")


def allocate_next_generation_id(conn: sqlite3.Connection) -> str:
    """Allocate the next monotonic generation identifier (gen-0001, gen-0002, ...).

    The high-water mark is taken from both ``index_generations`` and the
    append-only ``audit_events`` log so that physical reclamation of old
    generations never causes a fresh generation to reuse a deleted id (which
    could otherwise collide with historical audit/voucher references).
    """
    highest = 0
    scans = (
        ("index_generations", "generation_id"),
        ("audit_events", "generation_id"),
    )
    for table, column in scans:
        try:
            rows = conn.execute(f"SELECT {column} AS generation_id FROM {table}").fetchall()
        except sqlite3.OperationalError:
            continue
        for row in rows:
            match = GEN_ID_RE.match(row["generation_id"] or "")
            if match:
                highest = max(highest, int(match.group(1)))
    return f"gen-{highest + 1:04d}"


def row_to_pointer(row: sqlite3.Row) -> ActiveGenerationPointer:
    """Convert an active_pointer SQLite row into ActiveGenerationPointer."""
    return ActiveGenerationPointer(
        generation_id=row["generation_id"],
        pointer_epoch=int(row["pointer_epoch"]),
        updated_at=row["updated_at"],
        updated_by=row["updated_by"],
    )


def row_to_generation(row: sqlite3.Row) -> GenerationRecord:
    """Convert an index_generations SQLite row into GenerationRecord."""
    return GenerationRecord(
        generation_id=row["generation_id"],
        parent_gen_id=row["parent_gen_id"],
        status=GenerationStatus(row["status"]),
        source_batch_id=row["source_batch_id"],
        generation_digest=row["generation_digest"],
        slot_count=int(row["slot_count"]),
        active_slot_count=int(row["active_slot_count"]),
        revoked_slot_count=int(row["revoked_slot_count"]),
        reaped_slot_count=int(row["reaped_slot_count"]),
        created_at=row["created_at"],
        notes=row["notes"],
    )


def count_slot_states(slots: Iterable[NormalizedSlotRecord]) -> tuple[int, int, int, int]:
    """Return (total, active, revoked, reaped_or_expired) counts for a generation."""
    total = 0
    active = 0
    revoked = 0
    reaped = 0
    for slot in slots:
        total += 1
        if slot.status == SlotStatus.ACTIVE:
            active += 1
        elif slot.status == SlotStatus.REVOKED:
            revoked += 1
        else:
            reaped += 1
    return total, active, revoked, reaped


def insert_staged_generation_row(
    conn: sqlite3.Connection,
    generation_id: str,
    parent_gen_id: str | None,
    source_batch_id: str,
    summary: ShardBuildSummary,
    total_count: int,
    active_count: int,
    revoked_count: int,
    reaped_count: int,
    notes: str,
) -> GenerationRecord:
    """Persist a STAGING generation metadata row inside the active write transaction."""
    now = utc_now_iso()
    conn.execute(
        """
        INSERT INTO index_generations (
            generation_id, parent_gen_id, status, source_batch_id,
            generation_digest, slot_count, active_slot_count,
            revoked_slot_count, reaped_slot_count, created_at, notes
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            generation_id,
            parent_gen_id,
            GenerationStatus.STAGING.value,
            source_batch_id,
            summary.generation_digest,
            total_count,
            active_count,
            revoked_count,
            reaped_count,
            now,
            notes,
        ),
    )
    return GenerationRecord(
        generation_id=generation_id,
        parent_gen_id=parent_gen_id,
        status=GenerationStatus.STAGING,
        source_batch_id=source_batch_id,
        generation_digest=summary.generation_digest,
        slot_count=total_count,
        active_slot_count=active_count,
        revoked_slot_count=revoked_count,
        reaped_slot_count=reaped_count,
        created_at=now,
        notes=notes,
    )


def execute_cas_pointer_switch(
    db: SlotWalDatabase,
    conn: sqlite3.Connection,
    target_generation_id: str,
    expected_active_gen: str,
    expected_epoch: int | None,
    actor: str,
    operation: str,
    previous_new_status: GenerationStatus,
    notes: str = "",
) -> GenerationSwitchReceipt:
    """Atomically execute optimistic-lock CAS pointer switch in SQLite WAL."""
    target_row = conn.execute(
        "SELECT * FROM index_generations WHERE generation_id = ?",
        (target_generation_id,),
    ).fetchone()
    if target_row is None:
        raise GenerationNotFoundError(f"Generation {target_generation_id!r} not found")

    ptr_row = conn.execute(
        "SELECT * FROM active_pointer WHERE singleton_id = 1"
    ).fetchone()
    if ptr_row is None:
        raise RuntimeError("WAL active_pointer row is missing")
    current_ptr = row_to_pointer(ptr_row)

    if current_ptr.generation_id != expected_active_gen or (
        expected_epoch is not None and current_ptr.pointer_epoch != expected_epoch
    ):
        raise GenerationConflictError(
            expected_generation=expected_active_gen,
            actual_generation=current_ptr.generation_id,
            expected_epoch=expected_epoch,
            actual_epoch=current_ptr.pointer_epoch,
        )

    now = utc_now_iso()
    new_epoch = current_ptr.pointer_epoch + 1
    if expected_epoch is not None:
        cursor = conn.execute(
            """
            UPDATE active_pointer
            SET generation_id = ?, pointer_epoch = ?, updated_at = ?, updated_by = ?
            WHERE singleton_id = 1 AND generation_id = ? AND pointer_epoch = ?
            """,
            (
                target_generation_id,
                new_epoch,
                now,
                actor,
                expected_active_gen,
                expected_epoch,
            ),
        )
    else:
        cursor = conn.execute(
            """
            UPDATE active_pointer
            SET generation_id = ?, pointer_epoch = ?, updated_at = ?, updated_by = ?
            WHERE singleton_id = 1 AND generation_id = ? AND pointer_epoch = ?
            """,
            (
                target_generation_id,
                new_epoch,
                now,
                actor,
                expected_active_gen,
                current_ptr.pointer_epoch,
            ),
        )

    if cursor.rowcount != 1:
        raise GenerationConflictError(
            expected_generation=expected_active_gen,
            actual_generation=current_ptr.generation_id,
            expected_epoch=expected_epoch,
            actual_epoch=current_ptr.pointer_epoch,
        )

    if current_ptr.generation_id != target_generation_id:
        conn.execute(
            "UPDATE index_generations SET status = ? WHERE generation_id = ?",
            (previous_new_status.value, current_ptr.generation_id),
        )
    conn.execute(
        "UPDATE index_generations SET status = ? WHERE generation_id = ?",
        (GenerationStatus.ACTIVE.value, target_generation_id),
    )

    db.record_audit_event(
        conn=conn,
        generation_id=target_generation_id,
        event_type=operation,
        actor=actor,
        payload={
            "previous_generation_id": current_ptr.generation_id,
            "active_generation_id": target_generation_id,
            "previous_epoch": current_ptr.pointer_epoch,
            "new_epoch": new_epoch,
            "notes": notes,
        },
    )

    return GenerationSwitchReceipt(
        previous_generation_id=current_ptr.generation_id,
        active_generation_id=target_generation_id,
        previous_epoch=current_ptr.pointer_epoch,
        new_epoch=new_epoch,
        operation=operation,
        actor=actor,
        generation_digest=target_row["generation_digest"],
        switched_at=now,
    )
