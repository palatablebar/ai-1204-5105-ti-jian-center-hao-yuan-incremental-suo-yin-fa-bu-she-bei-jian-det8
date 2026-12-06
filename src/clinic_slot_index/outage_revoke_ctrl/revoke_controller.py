"""Outage impact evaluation, surgical slot revocation, and voucher signing (M5)."""

from __future__ import annotations

import dataclasses
import json
import sqlite3
from typing import Iterable

from clinic_slot_index.core.slot_wal_db import stable_sha256, utc_now_iso
from clinic_slot_index.outage_revoke_ctrl.contracts import (
    OutageRevocationRequest,
    OutageRevocationVoucher,
    RevocationMode,
)
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)


def validate_outage_request(req: OutageRevocationRequest) -> None:
    """Validate mandatory outage ticket fields and half-open maintenance window."""
    if not req.outage_ticket_id:
        raise ValueError("outage_ticket_id must be non-empty")
    if not req.campus_id or not req.device_id or not req.service_date:
        raise ValueError("campus_id, device_id, and service_date are required")
    if req.window_start_min < 0 or req.window_end_min > 1440 or req.window_end_min <= req.window_start_min:
        raise ValueError(
            f"Maintenance window [{req.window_start_min}, {req.window_end_min}) is invalid"
        )


def slot_hit_by_outage(slot: NormalizedSlotRecord, req: OutageRevocationRequest) -> bool:
    """Determine if an active slot intersects the device maintenance window."""
    if slot.status != SlotStatus.ACTIVE:
        return False
    if slot.campus_id != req.campus_id or slot.device_id != req.device_id:
        return False
    if slot.service_date != req.service_date:
        return False
    return slot.start_min < req.window_end_min and req.window_start_min < slot.end_min


def apply_surgical_revocation(
    current_slots: Iterable[NormalizedSlotRecord],
    req: OutageRevocationRequest,
) -> tuple[list[NormalizedSlotRecord], list[str], int]:
    """Mark matching device slots REVOKED while leaving unaffected slots intact."""
    updated: list[NormalizedSlotRecord] = []
    affected_ids: list[str] = []
    affected_booked = 0

    for slot in current_slots:
        if slot_hit_by_outage(slot, req):
            affected_ids.append(slot.slot_id)
            affected_booked += slot.booked_count
            updated.append(
                dataclasses.replace(
                    slot,
                    status=SlotStatus.REVOKED,
                )
            )
        else:
            updated.append(slot)

    affected_ids.sort()
    return updated, affected_ids, affected_booked


def compute_rollback_impact(
    current_slots: Iterable[NormalizedSlotRecord],
    target_slots: Iterable[NormalizedSlotRecord],
    req: OutageRevocationRequest,
) -> tuple[list[str], int]:
    """Compute slots removed or deactivated when rolling back to a prior generation."""
    target_active_ids = {
        slot.slot_id for slot in target_slots if slot.status == SlotStatus.ACTIVE
    }
    affected_ids: list[str] = []
    affected_booked = 0

    for slot in current_slots:
        if slot.status != SlotStatus.ACTIVE:
            continue
        if slot.slot_id not in target_active_ids or slot_hit_by_outage(slot, req):
            if slot.campus_id == req.campus_id and slot.device_id == req.device_id:
                affected_ids.append(slot.slot_id)
                affected_booked += slot.booked_count

    affected_ids.sort()
    return affected_ids, affected_booked


def build_signed_voucher(
    req: OutageRevocationRequest,
    from_generation_id: str,
    to_generation_id: str,
    affected_slot_ids: list[str],
    affected_booked_patients: int,
) -> OutageRevocationVoucher:
    """Create a deterministic SHA-256 signed revocation voucher."""
    created_at = utc_now_iso()
    digest_body = {
        "outage_ticket_id": req.outage_ticket_id,
        "campus_id": req.campus_id,
        "device_id": req.device_id,
        "service_date": req.service_date,
        "window_start_min": req.window_start_min,
        "window_end_min": req.window_end_min,
        "reason_code": req.reason_code,
        "mode": req.mode.value,
        "from_generation_id": from_generation_id,
        "to_generation_id": to_generation_id,
        "affected_slot_ids": sorted(affected_slot_ids),
        "affected_booked_patients": affected_booked_patients,
    }
    voucher_digest = stable_sha256(digest_body)
    voucher_id = f"vch-{voucher_digest[:12]}"
    return OutageRevocationVoucher(
        voucher_id=voucher_id,
        outage_ticket_id=req.outage_ticket_id,
        campus_id=req.campus_id,
        device_id=req.device_id,
        service_date=req.service_date,
        window_start_min=req.window_start_min,
        window_end_min=req.window_end_min,
        reason_code=req.reason_code,
        mode=req.mode,
        from_generation_id=from_generation_id,
        to_generation_id=to_generation_id,
        affected_slot_ids=tuple(sorted(affected_slot_ids)),
        affected_booked_patients=affected_booked_patients,
        voucher_digest=voucher_digest,
        created_at=created_at,
        replayed_from_ticket=False,
    )


def row_to_voucher(row: sqlite3.Row, replayed: bool = False) -> OutageRevocationVoucher:
    """Convert an outage_vouchers SQLite row back into OutageRevocationVoucher."""
    return OutageRevocationVoucher(
        voucher_id=row["voucher_id"],
        outage_ticket_id=row["outage_ticket_id"],
        campus_id=row["campus_id"],
        device_id=row["device_id"],
        service_date=row["service_date"],
        window_start_min=int(row["window_start_min"]),
        window_end_min=int(row["window_end_min"]),
        reason_code=row["reason_code"],
        mode=RevocationMode(row["mode"]),
        from_generation_id=row["from_generation_id"],
        to_generation_id=row["to_generation_id"],
        affected_slot_ids=tuple(json.loads(row["affected_slots_json"])),
        affected_booked_patients=int(row["affected_booked_patients"]),
        voucher_digest=row["voucher_digest"],
        created_at=row["created_at"],
        replayed_from_ticket=replayed,
    )
