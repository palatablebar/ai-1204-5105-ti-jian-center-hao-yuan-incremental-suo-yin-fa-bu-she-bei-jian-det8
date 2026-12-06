"""Conservation checker, ghost-slot detector, and generation lineage verifier (M7)."""

from __future__ import annotations

import collections
import sqlite3
from typing import Any

from clinic_slot_index.clinic_ledger_audit.contracts import (
    AuditFinding,
    ConservationSummary,
)
from clinic_slot_index.core.slot_wal_db import stable_sha256
from clinic_slot_index.schedule_feed_parser.contracts import SlotStatus
from clinic_slot_index.slot_gen_switcher.contracts import GenerationRecord


def detect_ghost_postings(
    conn: sqlite3.Connection,
    generation_id: str,
) -> list[str]:
    """Find any slot_id present in shard_postings that is not ACTIVE and bookable."""
    rows = conn.execute(
        """
        SELECT DISTINCT p.slot_id
        FROM shard_postings AS p
        LEFT JOIN slot_records AS s
            ON p.generation_id = s.generation_id AND p.slot_id = s.slot_id
        WHERE p.generation_id = ?
          AND (
              s.slot_id IS NULL
              OR s.status != 'ACTIVE'
              OR (s.capacity - s.booked_count) <= 0
          )
        ORDER BY p.slot_id ASC
        """,
        (generation_id,),
    ).fetchall()
    return [row["slot_id"] for row in rows]


def detect_active_overlaps(
    conn: sqlite3.Connection,
    generation_id: str,
) -> list[tuple[str, str]]:
    """Verify zero half-open [start_min, end_min) overlaps among active device slots."""
    rows = conn.execute(
        """
        SELECT slot_id, campus_id, device_id, service_date, start_min, end_min
        FROM slot_records
        WHERE generation_id = ? AND status = 'ACTIVE'
        ORDER BY campus_id, device_id, service_date, start_min, end_min, slot_id
        """,
        (generation_id,),
    ).fetchall()

    by_device: dict[tuple[str, str, str], list[sqlite3.Row]] = collections.defaultdict(list)
    for row in rows:
        key = (row["campus_id"], row["device_id"], row["service_date"])
        by_device[key].append(row)

    overlaps: list[tuple[str, str]] = []
    for group in by_device.values():
        for idx in range(len(group)):
            cur = group[idx]
            for nxt_idx in range(idx + 1, len(group)):
                nxt = group[nxt_idx]
                if int(nxt["start_min"]) >= int(cur["end_min"]):
                    break
                if int(cur["start_min"]) < int(nxt["end_min"]) and int(nxt["start_min"]) < int(cur["end_min"]):
                    overlaps.append((cur["slot_id"], nxt["slot_id"]))
    return overlaps


def verify_generation_digest(
    conn: sqlite3.Connection,
    gen_record: GenerationRecord,
) -> bool:
    """Recompute generation digest from persisted shard signatures and compare."""
    sig_rows = conn.execute(
        """
        SELECT shard_key, shard_digest
        FROM shard_signatures
        WHERE generation_id = ?
        ORDER BY shard_key ASC
        """,
        (gen_record.generation_id,),
    ).fetchall()
    if gen_record.generation_id == "gen-0000" and not sig_rows:
        expected = stable_sha256({"generation_id": "gen-0000", "slots": []})
        return gen_record.generation_digest == expected

    recomputed = stable_sha256(
        {
            "generation_id": gen_record.generation_id,
            "shards": [(row["shard_key"], row["shard_digest"]) for row in sig_rows],
        }
    )
    return recomputed == gen_record.generation_digest


def trace_generation_lineage(
    generations_by_id: dict[str, GenerationRecord],
    start_generation_id: str,
) -> tuple[list[str], AuditFinding | None]:
    """Walk parent_gen_id links back to genesis and flag cycles or broken references."""
    chain: list[str] = []
    seen: set[str] = set()
    cursor: str | None = start_generation_id

    while cursor is not None:
        if cursor in seen:
            return chain, AuditFinding(
                check_code="LINEAGE_CYCLE",
                severity="ERROR",
                message=f"Cycle detected in generation lineage at {cursor}",
                affected_ids=(cursor,),
            )
        rec = generations_by_id.get(cursor)
        if rec is None:
            return chain, AuditFinding(
                check_code="BROKEN_LINEAGE",
                severity="ERROR",
                message=f"Parent generation {cursor!r} missing from index_generations",
                affected_ids=(cursor,),
            )
        seen.add(cursor)
        chain.append(cursor)
        cursor = rec.parent_gen_id

    chain.reverse()
    return chain, None


def compute_conservation_summary(
    conn: sqlite3.Connection,
    gen_record: GenerationRecord,
) -> tuple[ConservationSummary, list[AuditFinding]]:
    """Verify slot count conservation between index_generations and slot_records."""
    findings: list[AuditFinding] = []
    rows = conn.execute(
        """
        SELECT status, capacity, booked_count
        FROM slot_records
        WHERE generation_id = ?
        """,
        (gen_record.generation_id,),
    ).fetchall()

    total_persisted = len(rows)
    active_bookable = 0
    active_full = 0
    revoked = 0
    expired_or_tombstoned = 0
    for row in rows:
        status = row["status"]
        if status == SlotStatus.ACTIVE.value:
            if int(row["capacity"]) - int(row["booked_count"]) > 0:
                active_bookable += 1
            else:
                active_full += 1
        elif status == SlotStatus.REVOKED.value:
            revoked += 1
        else:
            expired_or_tombstoned += 1

    active_total = active_bookable + active_full
    posting_row = conn.execute(
        "SELECT COUNT(*) AS cnt FROM shard_postings WHERE generation_id = ?",
        (gen_record.generation_id,),
    ).fetchone()
    shard_row = conn.execute(
        "SELECT COUNT(*) AS cnt FROM shard_signatures WHERE generation_id = ?",
        (gen_record.generation_id,),
    ).fetchone()
    voucher_row = conn.execute("SELECT COUNT(*) AS cnt FROM outage_vouchers").fetchone()

    balanced = (
        total_persisted == gen_record.slot_count
        and active_total == gen_record.active_slot_count
        and revoked == gen_record.revoked_slot_count
        and (active_total + revoked + expired_or_tombstoned == total_persisted)
    )
    if not balanced:
        findings.append(
            AuditFinding(
                check_code="CONSERVATION_MISMATCH",
                severity="ERROR",
                message=(
                    f"Generation {gen_record.generation_id} slot counts mismatch: "
                    f"table_total={total_persisted} vs meta={gen_record.slot_count}, "
                    f"active={active_total} vs meta={gen_record.active_slot_count}, "
                    f"revoked={revoked} vs meta={gen_record.revoked_slot_count}"
                ),
                affected_ids=(gen_record.generation_id,),
            )
        )

    summary = ConservationSummary(
        generation_id=gen_record.generation_id,
        total_persisted_slots=total_persisted,
        active_bookable_slots=active_bookable,
        active_full_slots=active_full,
        revoked_slots=revoked,
        expired_or_tombstoned_slots=expired_or_tombstoned,
        reaped_slots_recorded=gen_record.reaped_slot_count,
        total_postings=int(posting_row["cnt"]) if posting_row else 0,
        shard_count=int(shard_row["cnt"]) if shard_row else 0,
        outage_voucher_count=int(voucher_row["cnt"]) if voucher_row else 0,
        conservation_balanced=balanced,
    )
    return summary, findings


def collect_snapshot_payload(
    conn: sqlite3.Connection,
    generation_id: str,
    audit_dict: dict[str, Any],
) -> dict[str, Any]:
    """Assemble full deterministic release snapshot dictionary for atomic export."""
    sig_rows = conn.execute(
        """
        SELECT shard_key, slot_count, tombstone_count, posting_count, shard_digest, updated_at
        FROM shard_signatures
        WHERE generation_id = ?
        ORDER BY shard_key ASC
        """,
        (generation_id,),
    ).fetchall()
    voucher_rows = conn.execute(
        """
        SELECT voucher_id, outage_ticket_id, campus_id, device_id, service_date,
               from_generation_id, to_generation_id, affected_booked_patients, voucher_digest
        FROM outage_vouchers
        ORDER BY created_at ASC, voucher_id ASC
        """
    ).fetchall()
    return {
        "schema_version": "1.0",
        "audit_report": audit_dict,
        "shard_signatures": [dict(row) for row in sig_rows],
        "outage_vouchers": [dict(row) for row in voucher_rows],
    }
