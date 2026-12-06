"""Public facade service for emergency clinic device outage revocation (M5)."""

from __future__ import annotations

import json

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService
from clinic_slot_index.outage_revoke_ctrl.contracts import (
    OutageRevocationRequest,
    OutageRevocationVoucher,
    RevocationMode,
)
from clinic_slot_index.outage_revoke_ctrl.revoke_controller import (
    apply_surgical_revocation,
    build_signed_voucher,
    compute_rollback_impact,
    row_to_voucher,
    validate_outage_request,
)
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService


class OutageRevokeControllerService:
    """Orchestrates surgical device-outage revocations and clean generation rollbacks."""

    def __init__(
        self,
        db: SlotWalDatabase,
        shard_service: DeviceShardIndexService,
        gen_switcher: SlotGenerationSwitcherService,
    ) -> None:
        self.db = db
        self.shard_service = shard_service
        self.gen_switcher = gen_switcher

    def find_voucher_by_ticket(self, outage_ticket_id: str) -> OutageRevocationVoucher | None:
        """Look up an existing voucher by outage ticket ID for idempotent replay."""
        with self.db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM outage_vouchers WHERE outage_ticket_id = ?",
                (outage_ticket_id,),
            ).fetchone()
        return row_to_voucher(row, replayed=True) if row is not None else None

    def list_vouchers(self) -> tuple[OutageRevocationVoucher, ...]:
        """Return all persisted outage revocation vouchers in chronological order."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM outage_vouchers ORDER BY created_at ASC, voucher_id ASC"
            ).fetchall()
        return tuple(row_to_voucher(row, replayed=False) for row in rows)

    def revoke_device_outage(self, req: OutageRevocationRequest) -> OutageRevocationVoucher:
        """Execute an emergency device outage revocation and issue a signed voucher."""
        validate_outage_request(req)
        existing = self.find_voucher_by_ticket(req.outage_ticket_id)
        if existing is not None:
            return existing

        pointer = self.gen_switcher.get_active_pointer()
        expected_gen = req.expected_active_gen or pointer.generation_id
        current_slots = self.shard_service.load_generation_slots(
            pointer.generation_id,
            include_inactive=True,
        )

        if req.mode == RevocationMode.REVOKE_SURGICAL:
            updated_slots, affected_ids, affected_booked = apply_surgical_revocation(
                current_slots,
                req,
            )
            _, receipt = self.gen_switcher.publish_generation(
                slots=updated_slots,
                source_batch_id=req.outage_ticket_id,
                expected_active_gen=expected_gen,
                expected_epoch=pointer.pointer_epoch if req.expected_active_gen is None else None,
                actor=req.operator_id,
                notes=f"Surgical outage revoke {req.campus_id}/{req.device_id} ({req.reason_code})",
            )
            from_gen = receipt.previous_generation_id
            to_gen = receipt.active_generation_id
        else:
            active_meta = self.gen_switcher.get_generation(pointer.generation_id)
            target_gen = req.rollback_target_gen or active_meta.parent_gen_id
            if not target_gen:
                raise ValueError("No rollback_target_gen or parent generation available for rollback")
            target_slots = self.shard_service.load_generation_slots(
                target_gen,
                include_inactive=True,
            )
            affected_ids, affected_booked = compute_rollback_impact(
                current_slots=current_slots,
                target_slots=target_slots,
                req=req,
            )
            receipt = self.gen_switcher.rollback_to_generation(
                target_generation_id=target_gen,
                expected_active_gen=expected_gen,
                actor=req.operator_id,
                expected_epoch=pointer.pointer_epoch if req.expected_active_gen is None else None,
                reason=f"Outage rollback {req.outage_ticket_id}: {req.reason_code}",
            )
            from_gen = receipt.previous_generation_id
            to_gen = receipt.active_generation_id

        voucher = build_signed_voucher(
            req=req,
            from_generation_id=from_gen,
            to_generation_id=to_gen,
            affected_slot_ids=affected_ids,
            affected_booked_patients=affected_booked,
        )
        self._persist_voucher(voucher, req.operator_id)
        return voucher

    def _persist_voucher(self, voucher: OutageRevocationVoucher, actor: str) -> None:
        with self.db.write_tx() as conn:
            conn.execute(
                """
                INSERT INTO outage_vouchers (
                    voucher_id, outage_ticket_id, campus_id, device_id, service_date,
                    window_start_min, window_end_min, reason_code, mode,
                    from_generation_id, to_generation_id, affected_slots_json,
                    affected_booked_patients, voucher_digest, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    voucher.voucher_id,
                    voucher.outage_ticket_id,
                    voucher.campus_id,
                    voucher.device_id,
                    voucher.service_date,
                    voucher.window_start_min,
                    voucher.window_end_min,
                    voucher.reason_code,
                    voucher.mode.value,
                    voucher.from_generation_id,
                    voucher.to_generation_id,
                    json.dumps(list(voucher.affected_slot_ids), ensure_ascii=False),
                    voucher.affected_booked_patients,
                    voucher.voucher_digest,
                    voucher.created_at,
                ),
            )
            self.db.record_audit_event(
                conn=conn,
                generation_id=voucher.to_generation_id,
                event_type="OUTAGE_VOUCHER_ISSUED",
                actor=actor,
                payload={
                    "voucher_id": voucher.voucher_id,
                    "outage_ticket_id": voucher.outage_ticket_id,
                    "affected_count": len(voucher.affected_slot_ids),
                    "affected_booked_patients": voucher.affected_booked_patients,
                    "voucher_digest": voucher.voucher_digest,
                },
            )
