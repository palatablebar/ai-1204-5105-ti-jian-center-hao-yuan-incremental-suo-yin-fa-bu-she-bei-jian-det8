"""Public data contracts for clinic exam slot retrieval and ranking (M4)."""

from __future__ import annotations

import dataclasses
from typing import Any


@dataclasses.dataclass(frozen=True)
class SlotQueryRequest:
    """Structured exam slot search request from booking frontends or triage rules."""

    query_id: str
    exam_query: str
    campus_id: str | None = None
    modality: str | None = None
    service_date: str | None = None
    earliest_min: int | None = None
    latest_min: int | None = None
    require_contrast: bool | None = None
    require_fasting: bool | None = None
    require_wheelchair: bool | None = None
    top_k: int = 5
    logit_temperature: float = 1.0
    logit_scale: float = 4.0

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> SlotQueryRequest:
        """Build a SlotQueryRequest from a JSON-decoded dictionary."""
        campus = raw.get("campus_id")
        modality = raw.get("modality")
        service_date = raw.get("service_date")
        return cls(
            query_id=str(raw.get("query_id", "q-anon")).strip() or "q-anon",
            exam_query=str(raw.get("exam_query", "")).strip(),
            campus_id=str(campus).strip().upper() if campus else None,
            modality=str(modality).strip().upper() if modality else None,
            service_date=str(service_date).strip() if service_date else None,
            earliest_min=int(raw["earliest_min"]) if raw.get("earliest_min") is not None else None,
            latest_min=int(raw["latest_min"]) if raw.get("latest_min") is not None else None,
            require_contrast=bool(raw["require_contrast"]) if raw.get("require_contrast") is not None else None,
            require_fasting=bool(raw["require_fasting"]) if raw.get("require_fasting") is not None else None,
            require_wheelchair=bool(raw["require_wheelchair"]) if raw.get("require_wheelchair") is not None else None,
            top_k=max(1, int(raw.get("top_k", 5))),
            logit_temperature=float(raw.get("logit_temperature", 1.0)),
            logit_scale=float(raw.get("logit_scale", 4.0)),
        )


@dataclasses.dataclass(frozen=True)
class ChannelScoreBreakdown:
    """Raw and scale-normalized per-channel scores for auditability."""

    lexical_raw: float
    urgency_raw: float
    load_balance_raw: float
    travel_affinity_raw: float
    lexical_norm: float
    urgency_norm: float
    load_balance_norm: float
    travel_affinity_norm: float
    fused_score: float
    selection_prob: float

    def to_dict(self) -> dict[str, float]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class RankedSlotHit:
    """Single ranked clinic exam slot returned to booking callers."""

    rank: int
    slot_id: str
    campus_id: str
    device_id: str
    modality: str
    service_date: str
    start_min: int
    end_min: int
    available_quota: int
    exam_tags: tuple[str, ...]
    shard_key: str
    scores: ChannelScoreBreakdown

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "slot_id": self.slot_id,
            "campus_id": self.campus_id,
            "device_id": self.device_id,
            "modality": self.modality,
            "service_date": self.service_date,
            "start_min": self.start_min,
            "end_min": self.end_min,
            "available_quota": self.available_quota,
            "exam_tags": list(self.exam_tags),
            "shard_key": self.shard_key,
            "scores": self.scores.to_dict(),
        }


@dataclasses.dataclass(frozen=True)
class SlotQueryResponse:
    """Single-query retrieval response pinned to one active WAL generation."""

    query_id: str
    generation_id: str
    pointer_epoch: int
    scanned_shards: tuple[str, ...]
    candidate_count: int
    hits: tuple[RankedSlotHit, ...]
    empty_reason: str | None = None
    alternative_modality_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "generation_id": self.generation_id,
            "pointer_epoch": self.pointer_epoch,
            "scanned_shards": list(self.scanned_shards),
            "candidate_count": self.candidate_count,
            "hit_count": len(self.hits),
            "empty_reason": self.empty_reason,
            "alternative_modality_count": self.alternative_modality_count,
            "hits": [hit.to_dict() for hit in self.hits],
        }


@dataclasses.dataclass(frozen=True)
class BatchQueryResponse:
    """Batch-invariant collection of per-query retrieval responses."""

    generation_id: str
    pointer_epoch: int
    responses: tuple[SlotQueryResponse, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "pointer_epoch": self.pointer_epoch,
            "query_count": len(self.responses),
            "responses": [resp.to_dict() for resp in self.responses],
        }
