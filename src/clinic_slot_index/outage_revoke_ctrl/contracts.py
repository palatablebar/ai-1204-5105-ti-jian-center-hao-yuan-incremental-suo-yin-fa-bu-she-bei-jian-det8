"""Public data contracts for emergency device outage revocation and rollback (M5)."""

from __future__ import annotations

import dataclasses
from enum import Enum
from typing import Any


class RevocationMode(str, Enum):
    """Execution mode when handling an unplanned clinic equipment outage."""

    REVOKE_SURGICAL = "REVOKE_SURGICAL"
    ROLLBACK_GENERATION = "ROLLBACK_GENERATION"


@dataclasses.dataclass(frozen=True)
class OutageRevocationRequest:
    """Emergency device maintenance / fault revocation directive."""

    outage_ticket_id: str
    campus_id: str
    device_id: str
    service_date: str
    window_start_min: int
    window_end_min: int
    reason_code: str
    operator_id: str = "radiology-duty"
    mode: RevocationMode = RevocationMode.REVOKE_SURGICAL
    rollback_target_gen: str | None = None
    expected_active_gen: str | None = None

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> OutageRevocationRequest:
        """Parse an outage revocation directive from JSON input."""
        mode_raw = str(raw.get("mode", RevocationMode.REVOKE_SURGICAL.value)).strip().upper()
        return cls(
            outage_ticket_id=str(raw["outage_ticket_id"]).strip(),
            campus_id=str(raw["campus_id"]).strip().upper(),
            device_id=str(raw["device_id"]).strip().upper(),
            service_date=str(raw["service_date"]).strip(),
            window_start_min=int(raw.get("window_start_min", 0)),
            window_end_min=int(raw.get("window_end_min", 1440)),
            reason_code=str(raw.get("reason_code", "DEVICE_FAULT")).strip().upper(),
            operator_id=str(raw.get("operator_id", "radiology-duty")).strip() or "radiology-duty",
            mode=RevocationMode(mode_raw),
            rollback_target_gen=str(raw["rollback_target_gen"]).strip()
            if raw.get("rollback_target_gen")
            else None,
            expected_active_gen=str(raw["expected_active_gen"]).strip()
            if raw.get("expected_active_gen")
            else None,
        )


@dataclasses.dataclass(frozen=True)
class OutageRevocationVoucher:
    """Signed voucher recording every clinic slot revoked during an equipment outage."""

    voucher_id: str
    outage_ticket_id: str
    campus_id: str
    device_id: str
    service_date: str
    window_start_min: int
    window_end_min: int
    reason_code: str
    mode: RevocationMode
    from_generation_id: str
    to_generation_id: str
    affected_slot_ids: tuple[str, ...]
    affected_booked_patients: int
    voucher_digest: str
    created_at: str
    replayed_from_ticket: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "outage_ticket_id": self.outage_ticket_id,
            "campus_id": self.campus_id,
            "device_id": self.device_id,
            "service_date": self.service_date,
            "window_start_min": self.window_start_min,
            "window_end_min": self.window_end_min,
            "reason_code": self.reason_code,
            "mode": self.mode.value,
            "from_generation_id": self.from_generation_id,
            "to_generation_id": self.to_generation_id,
            "affected_slot_ids": list(self.affected_slot_ids),
            "affected_slot_count": len(self.affected_slot_ids),
            "affected_booked_patients": self.affected_booked_patients,
            "voucher_digest": self.voucher_digest,
            "created_at": self.created_at,
            "replayed_from_ticket": self.replayed_from_ticket,
        }
