"""Public data contracts for clinic exam shift delta feeds (M1)."""

from __future__ import annotations

import dataclasses
from enum import Enum
from typing import Any


class SlotOperation(str, Enum):
    """Allowed mutation verb in a clinic scheduling delta stream."""

    UPSERT = "UPSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


class SlotStatus(str, Enum):
    """Lifecycle status of an indexed clinic exam slot."""

    ACTIVE = "ACTIVE"
    REVOKED = "REVOKED"
    EXPIRED = "EXPIRED"
    TOMBSTONED = "TOMBSTONED"


@dataclasses.dataclass(frozen=True)
class RawSlotDeltaEvent:
    """Unvalidated delta record parsed from external HIS scheduling JSON."""

    event_id: str
    slot_id: str
    event_seq: int
    op_type: str
    campus_id: str
    device_id: str
    modality: str
    service_date: str
    start_min: int
    end_min: int
    capacity: int
    booked_count: int
    exam_tags: tuple[str, ...]
    requires_fasting: bool
    contrast_capable: bool
    wheelchair_accessible: bool
    urgency_score: float
    device_load_affinity: float
    travel_penalty_km: float

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> RawSlotDeltaEvent:
        """Construct a raw event while preserving malformed values for inspection."""
        tags_raw = raw.get("exam_tags", [])
        tags = tuple(str(item).strip().lower() for item in tags_raw) if isinstance(tags_raw, list) else ()
        return cls(
            event_id=str(raw.get("event_id", "")).strip(),
            slot_id=str(raw.get("slot_id", "")).strip(),
            event_seq=int(raw.get("event_seq", -1)),
            op_type=str(raw.get("op_type", "")).strip().upper(),
            campus_id=str(raw.get("campus_id", "")).strip().upper(),
            device_id=str(raw.get("device_id", "")).strip().upper(),
            modality=str(raw.get("modality", "")).strip().upper(),
            service_date=str(raw.get("service_date", "")).strip(),
            start_min=int(raw.get("start_min", -1)),
            end_min=int(raw.get("end_min", -1)),
            capacity=int(raw.get("capacity", -1)),
            booked_count=int(raw.get("booked_count", -1)),
            exam_tags=tags,
            requires_fasting=bool(raw.get("requires_fasting", False)),
            contrast_capable=bool(raw.get("contrast_capable", False)),
            wheelchair_accessible=bool(raw.get("wheelchair_accessible", False)),
            urgency_score=float(raw.get("urgency_score", 0.0)),
            device_load_affinity=float(raw.get("device_load_affinity", 0.0)),
            travel_penalty_km=float(raw.get("travel_penalty_km", 0.0)),
        )


@dataclasses.dataclass(frozen=True)
class NormalizedSlotRecord:
    """Validated clinic exam slot eligible for shard indexing."""

    slot_id: str
    event_seq: int
    campus_id: str
    device_id: str
    modality: str
    service_date: str
    start_min: int
    end_min: int
    capacity: int
    booked_count: int
    exam_tags: tuple[str, ...]
    requires_fasting: bool
    contrast_capable: bool
    wheelchair_accessible: bool
    urgency_score: float
    device_load_affinity: float
    travel_penalty_km: float
    status: SlotStatus = SlotStatus.ACTIVE

    @property
    def available_quota(self) -> int:
        """Remaining bookable spots in this slot."""
        return max(0, self.capacity - self.booked_count)

    @property
    def duration_min(self) -> int:
        """Duration in minutes under half-open [start_min, end_min) semantics."""
        return self.end_min - self.start_min

    @property
    def device_day_key(self) -> tuple[str, str, str]:
        """Partition key for overlap checks: (campus_id, device_id, service_date)."""
        return (self.campus_id, self.device_id, self.service_date)

    def to_dict(self) -> dict[str, Any]:
        """Serialize into a JSON-compatible dictionary."""
        return {
            "slot_id": self.slot_id,
            "event_seq": self.event_seq,
            "campus_id": self.campus_id,
            "device_id": self.device_id,
            "modality": self.modality,
            "service_date": self.service_date,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "capacity": self.capacity,
            "booked_count": self.booked_count,
            "available_quota": self.available_quota,
            "exam_tags": list(self.exam_tags),
            "requires_fasting": self.requires_fasting,
            "contrast_capable": self.contrast_capable,
            "wheelchair_accessible": self.wheelchair_accessible,
            "urgency_score": self.urgency_score,
            "device_load_affinity": self.device_load_affinity,
            "travel_penalty_km": self.travel_penalty_km,
            "status": self.status.value,
        }


@dataclasses.dataclass(frozen=True)
class RejectedFeedRecord:
    """Quarantined feed event with deterministic reason code and diagnostic detail."""

    event_id: str
    slot_id: str
    event_seq: int
    reason_code: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class FeedBatchPayload:
    """Input envelope for a batch of clinic shift delta events."""

    feed_batch_id: str
    source_system: str
    service_date: str
    events: tuple[dict[str, Any], ...]


@dataclasses.dataclass(frozen=True)
class FeedValidationResult:
    """Output summary produced by ScheduleFeedParserService."""

    feed_batch_id: str
    total_events: int
    accepted_slots: tuple[NormalizedSlotRecord, ...]
    deleted_slot_ids: tuple[str, ...]
    superseded_event_ids: tuple[str, ...]
    rejected_records: tuple[RejectedFeedRecord, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "feed_batch_id": self.feed_batch_id,
            "total_events": self.total_events,
            "accepted_count": len(self.accepted_slots),
            "deleted_slot_ids": list(self.deleted_slot_ids),
            "superseded_event_ids": list(self.superseded_event_ids),
            "rejected_count": len(self.rejected_records),
            "accepted_slots": [item.to_dict() for item in self.accepted_slots],
            "rejected_records": [item.to_dict() for item in self.rejected_records],
        }
