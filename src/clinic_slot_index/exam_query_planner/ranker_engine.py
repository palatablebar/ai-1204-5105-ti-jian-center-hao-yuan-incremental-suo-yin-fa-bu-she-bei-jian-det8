"""Numerically stable multi-channel fusion ranker and empty-set guard (M4)."""

from __future__ import annotations

import math
from typing import Mapping, Sequence

from clinic_slot_index.device_shard_index.contracts import ShardSnapshot
from clinic_slot_index.exam_query_planner.contracts import (
    ChannelScoreBreakdown,
    RankedSlotHit,
    SlotQueryRequest,
)
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)


def stable_logsumexp(logits: Sequence[float]) -> float:
    """Compute log(sum(exp(x))) with max-shift stability guard."""
    if not logits:
        return float("-inf")
    finite = [float(x) for x in logits if math.isfinite(x)]
    if not finite:
        return float("-inf")
    anchor = max(finite)
    acc = sum(math.exp(x - anchor) for x in finite)
    return anchor + math.log(acc)


def stable_softmax_probs(
    logits: Sequence[float],
    temperature: float = 1.0,
) -> list[float]:
    """Compute overflow-free softmax probabilities with max-shift."""
    if not logits:
        return []
    temp = max(abs(float(temperature)), 1e-6)
    scaled = [float(x) / temp for x in logits]
    lse = stable_logsumexp(scaled)
    if not math.isfinite(lse):
        uniform = 1.0 / float(len(logits))
        return [uniform for _ in logits]
    raw_probs = [math.exp(x - lse) if math.isfinite(x) else 0.0 for x in scaled]
    total = sum(raw_probs)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / float(len(logits))
        return [uniform for _ in logits]
    return [p / total for p in raw_probs]


def normalize_channel_scores(values: Sequence[float]) -> list[float]:
    """Scale heterogeneous channel scores into [0.0, 1.0] with zero-span guard.

    Prevents large-magnitude channels (e.g., urgency in [0, 10000]) from drowning
    smaller-magnitude signals (e.g., BM25 in [0, 20] or load affinity in [-5, 5]).
    """
    if not values:
        return []
    floats = [float(v) for v in values]
    lo = min(floats)
    hi = max(floats)
    span = hi - lo
    if span <= 1e-12:
        return [0.5 for _ in floats]
    return [(v - lo) / span for v in floats]


def slot_matches_filters(slot: NormalizedSlotRecord, req: SlotQueryRequest) -> bool:
    """Apply hard clinical eligibility filters to an active slot candidate."""
    if slot.status != SlotStatus.ACTIVE or slot.available_quota <= 0:
        return False
    if req.campus_id and slot.campus_id != req.campus_id:
        return False
    if req.modality and slot.modality != req.modality:
        return False
    if req.service_date and slot.service_date != req.service_date:
        return False
    if req.earliest_min is not None and slot.start_min < req.earliest_min:
        return False
    if req.latest_min is not None and slot.end_min > req.latest_min:
        return False
    if req.require_contrast is not None and slot.contrast_capable != req.require_contrast:
        return False
    if req.require_fasting is not None and slot.requires_fasting != req.require_fasting:
        return False
    if req.require_wheelchair is not None and slot.wheelchair_accessible != req.require_wheelchair:
        return False
    return True


def collect_shard_candidates(
    snapshots: Sequence[ShardSnapshot],
    query_terms: Sequence[str],
    req: SlotQueryRequest,
) -> tuple[list[tuple[NormalizedSlotRecord, str, float]], int]:
    """Gather filtered active candidates and raw BM25 lexical scores from shards."""
    candidates: list[tuple[NormalizedSlotRecord, str, float]] = []
    alt_modality_count = 0

    for snapshot in snapshots:
        shard_key = snapshot.signature.shard_key
        lexical_by_slot: dict[str, float] = {}
        if query_terms:
            for term in query_terms:
                for posting in snapshot.matching_postings(term):
                    lexical_by_slot[posting.slot_id] = (
                        lexical_by_slot.get(posting.slot_id, 0.0) + posting.bm25_weight
                    )

        for slot_id in sorted(snapshot.active_slots):
            slot = snapshot.active_slots[slot_id]
            if req.modality and slot.modality == req.modality and slot.available_quota > 0:
                if req.service_date is None or slot.service_date == req.service_date:
                    alt_modality_count += 1
            if not slot_matches_filters(slot, req):
                continue
            lexical_raw = lexical_by_slot.get(slot_id, 0.0)
            if query_terms and lexical_raw <= 0.0:
                continue
            candidates.append((slot, shard_key, lexical_raw))

    candidates.sort(key=lambda item: item[0].slot_id)
    return candidates, alt_modality_count


def rank_candidates_isolated(
    candidates: Sequence[tuple[NormalizedSlotRecord, str, float]],
    weights: Mapping[str, float],
    req: SlotQueryRequest,
) -> tuple[tuple[RankedSlotHit, ...], str | None]:
    """Rank one query's candidates strictly in isolation."""
    if not candidates:
        return (), "NO_MATCHING_ACTIVE_SLOTS"

    lex_raws = [lex for _, _, lex in candidates]
    urg_raws = [slot.urgency_score for slot, _, _ in candidates]
    load_raws = [slot.device_load_affinity for slot, _, _ in candidates]
    travel_raws = [-slot.travel_penalty_km for slot, _, _ in candidates]

    lex_norms = normalize_channel_scores(lex_raws)
    urg_norms = normalize_channel_scores(urg_raws)
    load_norms = normalize_channel_scores(load_raws)
    travel_norms = normalize_channel_scores(travel_raws)

    w_lex = float(weights.get("lexical", 0.42))
    w_urg = float(weights.get("urgency", 0.28))
    w_load = float(weights.get("load_balance", 0.18))
    w_travel = float(weights.get("travel_affinity", 0.12))
    weight_sum = max(w_lex + w_urg + w_load + w_travel, 1e-9)

    fused_scores: list[float] = []
    logits: list[float] = []
    scale = float(req.logit_scale)
    for idx in range(len(candidates)):
        fused = (
            w_lex * lex_norms[idx]
            + w_urg * urg_norms[idx]
            + w_load * load_norms[idx]
            + w_travel * travel_norms[idx]
        ) / weight_sum
        fused_scores.append(fused)
        logits.append(fused * scale)

    probs = stable_softmax_probs(logits, temperature=req.logit_temperature)

    scored_rows: list[tuple[NormalizedSlotRecord, str, ChannelScoreBreakdown]] = []
    for idx, (slot, shard_key, lex_raw) in enumerate(candidates):
        breakdown = ChannelScoreBreakdown(
            lexical_raw=round(lex_raw, 6),
            urgency_raw=round(urg_raws[idx], 6),
            load_balance_raw=round(load_raws[idx], 6),
            travel_affinity_raw=round(travel_raws[idx], 6),
            lexical_norm=round(lex_norms[idx], 6),
            urgency_norm=round(urg_norms[idx], 6),
            load_balance_norm=round(load_norms[idx], 6),
            travel_affinity_norm=round(travel_norms[idx], 6),
            fused_score=round(fused_scores[idx], 6),
            selection_prob=round(probs[idx], 6),
        )
        scored_rows.append((slot, shard_key, breakdown))

    scored_rows.sort(
        key=lambda item: (-item[2].fused_score, item[0].start_min, item[0].slot_id)
    )
    limited = scored_rows[: req.top_k]
    hits = tuple(
        RankedSlotHit(
            rank=pos,
            slot_id=slot.slot_id,
            campus_id=slot.campus_id,
            device_id=slot.device_id,
            modality=slot.modality,
            service_date=slot.service_date,
            start_min=slot.start_min,
            end_min=slot.end_min,
            available_quota=slot.available_quota,
            exam_tags=slot.exam_tags,
            shard_key=shard_key,
            scores=breakdown,
        )
        for pos, (slot, shard_key, breakdown) in enumerate(limited, start=1)
    )
    return hits, None
