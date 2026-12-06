"""Public data contracts for clinic device shard inverted indexes (M2)."""

from __future__ import annotations

import dataclasses
from typing import Any

from clinic_slot_index.schedule_feed_parser.contracts import NormalizedSlotRecord


@dataclasses.dataclass(frozen=True)
class ShardPostingEntry:
    """Single inverted posting linking an exam search token to a bookable slot."""

    generation_id: str
    shard_key: str
    term: str
    slot_id: str
    tf: float
    idf: float
    bm25_weight: float

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class ShardSignature:
    """Deterministic digest metadata used to detect shard drift and expire cache."""

    generation_id: str
    shard_key: str
    slot_count: int
    tombstone_count: int
    posting_count: int
    shard_digest: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class ShardSnapshot:
    """Immutable in-memory view of one generation's shard postings and active slots."""

    signature: ShardSignature
    active_slots: dict[str, NormalizedSlotRecord]
    postings_by_term: dict[str, tuple[ShardPostingEntry, ...]]

    def matching_postings(self, term: str) -> tuple[ShardPostingEntry, ...]:
        """Return postings for a normalized token, or empty tuple if absent."""
        return self.postings_by_term.get(term, ())


@dataclasses.dataclass(frozen=True)
class ShardBuildSummary:
    """Aggregate metrics emitted after persisting shard indexes for a generation."""

    generation_id: str
    generation_digest: str
    shard_count: int
    total_slots: int
    active_slots: int
    tombstone_slots: int
    total_postings: int
    signatures: tuple[ShardSignature, ...]
    rebuilt_shard_keys: tuple[str, ...] = ()
    inherited_shard_keys: tuple[str, ...] = ()

    @property
    def rebuilt_shard_count(self) -> int:
        """Number of physical shards that were actually rebuilt from slot records."""
        return len(self.rebuilt_shard_keys)

    @property
    def inherited_shard_count(self) -> int:
        """Number of unchanged shards inherited verbatim from the base generation."""
        return len(self.inherited_shard_keys)

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "generation_digest": self.generation_digest,
            "shard_count": self.shard_count,
            "total_slots": self.total_slots,
            "active_slots": self.active_slots,
            "tombstone_slots": self.tombstone_slots,
            "total_postings": self.total_postings,
            "signatures": [sig.to_dict() for sig in self.signatures],
            "rebuilt_shards": list(self.rebuilt_shard_keys),
            "inherited_shards": list(self.inherited_shard_keys),
            "rebuilt_shard_count": self.rebuilt_shard_count,
            "inherited_shard_count": self.inherited_shard_count,
        }


@dataclasses.dataclass(frozen=True)
class ShardCacheStats:
    """Observability counters for signature-verified shard caching."""

    hits: int
    misses: int
    stale_invalidations: int
    explicit_invalidations: int
    cached_shards: int

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)
