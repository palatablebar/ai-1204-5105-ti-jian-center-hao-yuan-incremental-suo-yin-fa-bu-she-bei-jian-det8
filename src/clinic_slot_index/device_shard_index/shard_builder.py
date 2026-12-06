"""Inverted posting builder, shard key router, and signature-checked cache (M2)."""

from __future__ import annotations

import collections
import math
import re
from typing import Iterable

from clinic_slot_index.core.slot_wal_db import (
    ClinicShardConfig,
    stable_sha256,
    utc_now_iso,
)
from clinic_slot_index.device_shard_index.contracts import (
    ShardCacheStats,
    ShardPostingEntry,
    ShardSignature,
    ShardSnapshot,
)
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)

TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9_]+")


def compute_shard_key(slot: NormalizedSlotRecord, config: ClinicShardConfig) -> str:
    """Assign a clinic slot to its physical modality/campus/time-band shard."""
    band = config.resolve_time_band(slot.start_min)
    return f"{slot.campus_id}:{slot.modality}:{band}"


def tokenize_slot_terms(slot: NormalizedSlotRecord) -> list[str]:
    """Extract normalized lexical and attribute tokens from an active clinic slot."""
    tokens: list[str] = [
        slot.campus_id.lower(),
        slot.modality.lower(),
        slot.device_id.lower(),
        f"campus:{slot.campus_id.lower()}",
        f"modality:{slot.modality.lower()}",
        f"contrast:{'yes' if slot.contrast_capable else 'no'}",
        f"fasting:{'yes' if slot.requires_fasting else 'no'}",
        f"wheelchair:{'yes' if slot.wheelchair_accessible else 'no'}",
    ]
    for tag in slot.exam_tags:
        cleaned = tag.strip().lower()
        if not cleaned:
            continue
        tokens.append(cleaned)
        tokens.append(f"tag:{cleaned}")
        for sub in cleaned.split("_"):
            if len(sub) >= 2 and sub != cleaned:
                tokens.append(sub)
    return tokens


def tokenize_query_text(query_text: str) -> list[str]:
    """Normalize free-form exam query text into index lookup terms."""
    lowered = query_text.strip().lower()
    if not lowered:
        return []
    raw_parts = [part for part in TOKEN_SPLIT_RE.split(lowered) if part]
    expanded: list[str] = []
    for part in raw_parts:
        expanded.append(part)
        if "_" in part:
            for sub in part.split("_"):
                if len(sub) >= 2:
                    expanded.append(sub)
    return list(dict.fromkeys(expanded))


def build_shard_postings(
    generation_id: str,
    shard_key: str,
    shard_slots: Iterable[NormalizedSlotRecord],
    bm25_k1: float,
    bm25_b: float,
) -> tuple[list[ShardPostingEntry], ShardSignature]:
    """Build deterministic BM25 inverted postings and SHA-256 signature for one shard."""
    all_slots = sorted(shard_slots, key=lambda s: s.slot_id)
    active_slots = [s for s in all_slots if s.status == SlotStatus.ACTIVE and s.available_quota > 0]
    tombstone_count = sum(1 for s in all_slots if s.status != SlotStatus.ACTIVE)

    doc_tokens: dict[str, list[str]] = {}
    doc_freq: collections.Counter[str] = collections.Counter()
    for slot in active_slots:
        terms = tokenize_slot_terms(slot)
        doc_tokens[slot.slot_id] = terms
        for unique_term in set(terms):
            doc_freq[unique_term] += 1

    num_docs = len(active_slots)
    avg_dl = (
        sum(len(terms) for terms in doc_tokens.values()) / float(num_docs)
        if num_docs > 0
        else 1.0
    )

    postings: list[ShardPostingEntry] = []
    for slot in active_slots:
        terms = doc_tokens[slot.slot_id]
        dl = float(len(terms))
        tf_counts = collections.Counter(terms)
        for term in sorted(tf_counts):
            tf = float(tf_counts[term])
            df = doc_freq[term]
            idf = math.log(1.0 + (num_docs - df + 0.5) / (df + 0.5))
            denom = tf + bm25_k1 * (1.0 - bm25_b + bm25_b * (dl / max(avg_dl, 1e-9)))
            bm25 = idf * ((tf * (bm25_k1 + 1.0)) / max(denom, 1e-9))
            postings.append(
                ShardPostingEntry(
                    generation_id=generation_id,
                    shard_key=shard_key,
                    term=term,
                    slot_id=slot.slot_id,
                    tf=round(tf, 6),
                    idf=round(idf, 6),
                    bm25_weight=round(bm25, 6),
                )
            )

    digest_payload = {
        "generation_id": generation_id,
        "shard_key": shard_key,
        "slots": [
            (s.slot_id, s.event_seq, s.status.value, s.start_min, s.end_min, s.capacity, s.booked_count)
            for s in all_slots
        ],
        "postings": [
            (p.term, p.slot_id, p.bm25_weight)
            for p in postings
        ],
    }
    signature = ShardSignature(
        generation_id=generation_id,
        shard_key=shard_key,
        slot_count=len(active_slots),
        tombstone_count=tombstone_count,
        posting_count=len(postings),
        shard_digest=stable_sha256(digest_payload),
        updated_at=utc_now_iso(),
    )
    return postings, signature


class ShardPostingCache:
    """In-memory shard cache with strict SHA-256 signature validation."""

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], ShardSnapshot] = {}
        self._hits = 0
        self._misses = 0
        self._stale_invalidations = 0
        self._explicit_invalidations = 0

    def get_if_fresh(
        self,
        generation_id: str,
        shard_key: str,
        expected_digest: str,
    ) -> ShardSnapshot | None:
        """Return cached snapshot only if its digest exactly matches WAL."""
        key = (generation_id, shard_key)
        cached = self._entries.get(key)
        if cached is None:
            self._misses += 1
            return None
        if cached.signature.shard_digest != expected_digest:
            del self._entries[key]
            self._stale_invalidations += 1
            self._misses += 1
            return None
        self._hits += 1
        return cached

    def put(self, snapshot: ShardSnapshot) -> None:
        """Store a verified shard snapshot keyed by (generation_id, shard_key)."""
        key = (snapshot.signature.generation_id, snapshot.signature.shard_key)
        self._entries[key] = snapshot

    def invalidate_shard(self, generation_id: str, shard_key: str) -> bool:
        """Explicitly evict a single shard from cache."""
        key = (generation_id, shard_key)
        if key in self._entries:
            del self._entries[key]
            self._explicit_invalidations += 1
            return True
        return False

    def invalidate_generation(self, generation_id: str) -> int:
        """Evict all cached shards belonging to a specific generation."""
        to_remove = [key for key in self._entries if key[0] == generation_id]
        for key in to_remove:
            del self._entries[key]
        self._explicit_invalidations += len(to_remove)
        return len(to_remove)

    def clear_all(self) -> int:
        """Drop all cached entries across every generation."""
        removed = len(self._entries)
        self._entries.clear()
        self._explicit_invalidations += removed
        return removed

    def stats(self) -> ShardCacheStats:
        """Return a snapshot of cache hit/miss and invalidation counters."""
        return ShardCacheStats(
            hits=self._hits,
            misses=self._misses,
            stale_invalidations=self._stale_invalidations,
            explicit_invalidations=self._explicit_invalidations,
            cached_shards=len(self._entries),
        )
