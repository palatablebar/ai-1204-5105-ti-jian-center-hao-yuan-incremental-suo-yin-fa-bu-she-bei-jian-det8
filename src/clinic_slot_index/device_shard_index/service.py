"""Public facade service for device shard indexing and signature-checked reads (M2)."""

from __future__ import annotations

import collections
import json
import sqlite3
from typing import Iterable

from clinic_slot_index.core.slot_wal_db import (
    ClinicShardConfig,
    SlotWalDatabase,
    load_shard_config,
    stable_sha256,
)
from clinic_slot_index.device_shard_index.contracts import (
    ShardBuildSummary,
    ShardCacheStats,
    ShardPostingEntry,
    ShardSignature,
    ShardSnapshot,
)
from clinic_slot_index.device_shard_index.shard_builder import (
    ShardPostingCache,
    build_shard_postings,
    compute_shard_key,
    tokenize_query_text,
)
from clinic_slot_index.schedule_feed_parser.contracts import (
    NormalizedSlotRecord,
    SlotStatus,
)


class DeviceShardIndexService:
    """Builds, persists, and serves modality-partitioned clinic slot shards."""

    def __init__(
        self,
        db: SlotWalDatabase,
        config: ClinicShardConfig | None = None,
    ) -> None:
        self.db = db
        self.config = config or load_shard_config()
        self._cache = ShardPostingCache()

    def route_shard_key(self, slot: NormalizedSlotRecord) -> str:
        """Public helper exposing shard partitioning for a slot."""
        return compute_shard_key(slot, self.config)

    def normalize_query_terms(self, query_text: str) -> list[str]:
        """Public helper exposing index-compatible query tokenization."""
        return tokenize_query_text(query_text)

    def write_generation_shards(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        slots: Iterable[NormalizedSlotRecord],
    ) -> ShardBuildSummary:
        """Persist slot records, shard postings, and signatures inside caller's tx."""
        grouped: dict[str, list[NormalizedSlotRecord]] = collections.defaultdict(list)
        all_slots = sorted(slots, key=lambda s: s.slot_id)
        for slot in all_slots:
            shard_key = compute_shard_key(slot, self.config)
            grouped[shard_key].append(slot)

        conn.execute("DELETE FROM slot_records WHERE generation_id = ?", (generation_id,))
        conn.execute("DELETE FROM shard_postings WHERE generation_id = ?", (generation_id,))
        conn.execute("DELETE FROM shard_signatures WHERE generation_id = ?", (generation_id,))

        signatures: list[ShardSignature] = []
        total_postings = 0
        for shard_key in sorted(grouped):
            shard_slots = grouped[shard_key]
            for slot in shard_slots:
                conn.execute(
                    """
                    INSERT INTO slot_records (
                        generation_id, slot_id, event_seq, campus_id, device_id,
                        modality, service_date, start_min, end_min, capacity,
                        booked_count, exam_tags_json, requires_fasting,
                        contrast_capable, wheelchair_accessible, urgency_score,
                        device_load_affinity, travel_penalty_km, status, shard_key
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        generation_id,
                        slot.slot_id,
                        slot.event_seq,
                        slot.campus_id,
                        slot.device_id,
                        slot.modality,
                        slot.service_date,
                        slot.start_min,
                        slot.end_min,
                        slot.capacity,
                        slot.booked_count,
                        json.dumps(list(slot.exam_tags), ensure_ascii=False),
                        int(slot.requires_fasting),
                        int(slot.contrast_capable),
                        int(slot.wheelchair_accessible),
                        float(slot.urgency_score),
                        float(slot.device_load_affinity),
                        float(slot.travel_penalty_km),
                        slot.status.value,
                        shard_key,
                    ),
                )

            postings, sig = build_shard_postings(
                generation_id=generation_id,
                shard_key=shard_key,
                shard_slots=shard_slots,
                bm25_k1=self.config.bm25_k1,
                bm25_b=self.config.bm25_b,
            )
            signatures.append(sig)
            total_postings += len(postings)
            conn.executemany(
                """
                INSERT INTO shard_postings (
                    generation_id, shard_key, term, slot_id, tf, idf, bm25_weight
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        p.generation_id,
                        p.shard_key,
                        p.term,
                        p.slot_id,
                        p.tf,
                        p.idf,
                        p.bm25_weight,
                    )
                    for p in postings
                ],
            )
            conn.execute(
                """
                INSERT INTO shard_signatures (
                    generation_id, shard_key, slot_count, tombstone_count,
                    posting_count, shard_digest, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sig.generation_id,
                    sig.shard_key,
                    sig.slot_count,
                    sig.tombstone_count,
                    sig.posting_count,
                    sig.shard_digest,
                    sig.updated_at,
                ),
            )

        self._cache.invalidate_generation(generation_id)
        active_count = sum(1 for s in all_slots if s.status == SlotStatus.ACTIVE)
        tombstone_count = len(all_slots) - active_count
        gen_digest = stable_sha256(
            {
                "generation_id": generation_id,
                "shards": [(sig.shard_key, sig.shard_digest) for sig in signatures],
            }
        )
        return ShardBuildSummary(
            generation_id=generation_id,
            generation_digest=gen_digest,
            shard_count=len(signatures),
            total_slots=len(all_slots),
            active_slots=active_count,
            tombstone_slots=tombstone_count,
            total_postings=total_postings,
            signatures=tuple(signatures),
        )

    def build_and_persist_generation(
        self,
        generation_id: str,
        slots: Iterable[NormalizedSlotRecord],
    ) -> ShardBuildSummary:
        """Standalone transactional entry point for building shards for a generation."""
        with self.db.write_tx() as conn:
            return self.write_generation_shards(conn, generation_id, slots)

    def list_shard_signatures(self, generation_id: str) -> tuple[ShardSignature, ...]:
        """Read all persisted shard signatures for a generation from SQLite WAL."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT generation_id, shard_key, slot_count, tombstone_count,
                       posting_count, shard_digest, updated_at
                FROM shard_signatures
                WHERE generation_id = ?
                ORDER BY shard_key ASC
                """,
                (generation_id,),
            ).fetchall()
        return tuple(
            ShardSignature(
                generation_id=row["generation_id"],
                shard_key=row["shard_key"],
                slot_count=int(row["slot_count"]),
                tombstone_count=int(row["tombstone_count"]),
                posting_count=int(row["posting_count"]),
                shard_digest=row["shard_digest"],
                updated_at=row["updated_at"],
            )
            for row in rows
        )

    def load_generation_slots(
        self,
        generation_id: str,
        include_inactive: bool = True,
    ) -> tuple[NormalizedSlotRecord, ...]:
        """Load persisted slot records for a generation from SQLite WAL."""
        sql = (
            "SELECT * FROM slot_records WHERE generation_id = ? "
            + ("" if include_inactive else "AND status = 'ACTIVE' ")
            + "ORDER BY slot_id ASC"
        )
        with self.db.read_conn() as conn:
            rows = conn.execute(sql, (generation_id,)).fetchall()
        return tuple(self._row_to_slot(row) for row in rows)

    def fetch_shard_snapshot(self, generation_id: str, shard_key: str) -> ShardSnapshot | None:
        """Fetch a shard snapshot with live WAL digest verification."""
        with self.db.read_conn() as conn:
            sig_row = conn.execute(
                """
                SELECT generation_id, shard_key, slot_count, tombstone_count,
                       posting_count, shard_digest, updated_at
                FROM shard_signatures
                WHERE generation_id = ? AND shard_key = ?
                """,
                (generation_id, shard_key),
            ).fetchone()
            if sig_row is None:
                self._cache.invalidate_shard(generation_id, shard_key)
                return None

            signature = ShardSignature(
                generation_id=sig_row["generation_id"],
                shard_key=sig_row["shard_key"],
                slot_count=int(sig_row["slot_count"]),
                tombstone_count=int(sig_row["tombstone_count"]),
                posting_count=int(sig_row["posting_count"]),
                shard_digest=sig_row["shard_digest"],
                updated_at=sig_row["updated_at"],
            )
            cached = self._cache.get_if_fresh(generation_id, shard_key, signature.shard_digest)
            if cached is not None:
                return cached

            slot_rows = conn.execute(
                """
                SELECT * FROM slot_records
                WHERE generation_id = ? AND shard_key = ? AND status = 'ACTIVE'
                ORDER BY slot_id ASC
                """,
                (generation_id, shard_key),
            ).fetchall()
            active_slots = {row["slot_id"]: self._row_to_slot(row) for row in slot_rows}

            posting_rows = conn.execute(
                """
                SELECT generation_id, shard_key, term, slot_id, tf, idf, bm25_weight
                FROM shard_postings
                WHERE generation_id = ? AND shard_key = ?
                ORDER BY term ASC, slot_id ASC
                """,
                (generation_id, shard_key),
            ).fetchall()

        grouped_postings: dict[str, list[ShardPostingEntry]] = collections.defaultdict(list)
        for row in posting_rows:
            if row["slot_id"] not in active_slots:
                continue
            grouped_postings[row["term"]].append(
                ShardPostingEntry(
                    generation_id=row["generation_id"],
                    shard_key=row["shard_key"],
                    term=row["term"],
                    slot_id=row["slot_id"],
                    tf=float(row["tf"]),
                    idf=float(row["idf"]),
                    bm25_weight=float(row["bm25_weight"]),
                )
            )
        frozen_postings = {term: tuple(entries) for term, entries in grouped_postings.items()}
        snapshot = ShardSnapshot(
            signature=signature,
            active_slots=active_slots,
            postings_by_term=frozen_postings,
        )
        self._cache.put(snapshot)
        return snapshot

    def invalidate_generation_cache(self, generation_id: str) -> int:
        """Evict cached shards for a generation after commit or rollback."""
        return self._cache.invalidate_generation(generation_id)

    def cache_stats(self) -> ShardCacheStats:
        """Expose cache hit/miss and stale-invalidation counters."""
        return self._cache.stats()

    @staticmethod
    def _row_to_slot(row: sqlite3.Row) -> NormalizedSlotRecord:
        tags = tuple(json.loads(row["exam_tags_json"]))
        return NormalizedSlotRecord(
            slot_id=row["slot_id"],
            event_seq=int(row["event_seq"]),
            campus_id=row["campus_id"],
            device_id=row["device_id"],
            modality=row["modality"],
            service_date=row["service_date"],
            start_min=int(row["start_min"]),
            end_min=int(row["end_min"]),
            capacity=int(row["capacity"]),
            booked_count=int(row["booked_count"]),
            exam_tags=tags,
            requires_fasting=bool(row["requires_fasting"]),
            contrast_capable=bool(row["contrast_capable"]),
            wheelchair_accessible=bool(row["wheelchair_accessible"]),
            urgency_score=float(row["urgency_score"]),
            device_load_affinity=float(row["device_load_affinity"]),
            travel_penalty_km=float(row["travel_penalty_km"]),
            status=SlotStatus(row["status"]),
        )
