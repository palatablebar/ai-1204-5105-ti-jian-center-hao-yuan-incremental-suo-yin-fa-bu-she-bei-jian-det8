"""Public facade service for device shard indexing and signature-checked reads (M2)."""

from __future__ import annotations

import collections
import json
import sqlite3
from typing import Any, Iterable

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

SLOT_RECORD_COLUMNS = (
    "slot_id",
    "event_seq",
    "campus_id",
    "device_id",
    "modality",
    "service_date",
    "start_min",
    "end_min",
    "capacity",
    "booked_count",
    "exam_tags_json",
    "requires_fasting",
    "contrast_capable",
    "wheelchair_accessible",
    "urgency_score",
    "device_load_affinity",
    "travel_penalty_km",
    "status",
    "shard_key",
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

    def delta_changed_shard_keys(
        self,
        accepted_slots: Iterable[NormalizedSlotRecord],
        deleted_slot_ids: Iterable[str],
        baseline_slots: Iterable[NormalizedSlotRecord],
    ) -> tuple[str, ...]:
        """Resolve the physical shard keys touched by a validated delta batch.

        Upserted/updated slots route by their new coordinates; deleted slots are
        no longer present in the merged set, so their shard is resolved from the
        baseline snapshot.
        """
        changed: set[str] = {
            compute_shard_key(slot, self.config) for slot in accepted_slots
        }
        baseline_by_id = {slot.slot_id: slot for slot in baseline_slots}
        for slot_id in deleted_slot_ids:
            baseline_slot = baseline_by_id.get(slot_id)
            if baseline_slot is not None:
                changed.add(compute_shard_key(baseline_slot, self.config))
        return tuple(sorted(changed))

    def _insert_slot_record(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        slot: NormalizedSlotRecord,
        shard_key: str,
    ) -> None:
        """Insert one normalized slot row inside the caller's transaction."""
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

    def _persist_built_shard(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        shard_key: str,
        shard_slots: list[NormalizedSlotRecord],
    ) -> tuple[ShardSignature, int]:
        """Insert slot rows, rebuild BM25 postings, and persist one shard signature."""
        for slot in shard_slots:
            self._insert_slot_record(conn, generation_id, slot, shard_key)

        postings, sig = build_shard_postings(
            generation_id=generation_id,
            shard_key=shard_key,
            shard_slots=shard_slots,
            bm25_k1=self.config.bm25_k1,
            bm25_b=self.config.bm25_b,
        )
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
        return sig, len(postings)

    @staticmethod
    def _slot_row_content(row: sqlite3.Row) -> tuple[Any, ...]:
        """Canonical persisted content tuple for a slot_records row (excl. gen id)."""
        return tuple(row[column] for column in SLOT_RECORD_COLUMNS)

    @classmethod
    def _slot_record_content(
        cls,
        slot: NormalizedSlotRecord,
        shard_key: str,
    ) -> tuple[Any, ...]:
        """Canonical content tuple matching ``_slot_row_content`` for a record."""
        return (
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
        )

    def _load_slot_rows_by_shard(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
    ) -> dict[str, list[sqlite3.Row]]:
        """Load persisted slot rows of a generation grouped by shard key."""
        rows = conn.execute(
            """
            SELECT * FROM slot_records
            WHERE generation_id = ?
            ORDER BY slot_id ASC
            """,
            (generation_id,),
        ).fetchall()
        grouped: dict[str, list[sqlite3.Row]] = collections.defaultdict(list)
        for row in rows:
            grouped[row["shard_key"]].append(row)
        return dict(grouped)

    def _copy_shard_artifacts(
        self,
        conn: sqlite3.Connection,
        source_generation_id: str,
        target_generation_id: str,
        shard_key: str,
    ) -> int:
        """Copy an unchanged shard's slots/postings/signature to the new generation.

        Returns the inherited posting count. Rows are copied verbatim (with only
        the owning generation_id rewritten), so the inherited shard digest stays
        byte-identical to the base generation and no BM25 rebuild occurs.
        """
        sig_row = conn.execute(
            """
            SELECT posting_count FROM shard_signatures
            WHERE generation_id = ? AND shard_key = ?
            """,
            (source_generation_id, shard_key),
        ).fetchone()
        if sig_row is None:
            raise RuntimeError(
                f"Cannot inherit shard {shard_key!r}: signature missing in "
                f"base generation {source_generation_id!r}"
            )

        conn.execute(
            """
            INSERT INTO slot_records (
                generation_id, slot_id, event_seq, campus_id, device_id,
                modality, service_date, start_min, end_min, capacity,
                booked_count, exam_tags_json, requires_fasting,
                contrast_capable, wheelchair_accessible, urgency_score,
                device_load_affinity, travel_penalty_km, status, shard_key
            )
            SELECT ?, slot_id, event_seq, campus_id, device_id, modality,
                   service_date, start_min, end_min, capacity, booked_count,
                   exam_tags_json, requires_fasting, contrast_capable,
                   wheelchair_accessible, urgency_score, device_load_affinity,
                   travel_penalty_km, status, shard_key
            FROM slot_records
            WHERE generation_id = ? AND shard_key = ?
            """,
            (target_generation_id, source_generation_id, shard_key),
        )
        conn.execute(
            """
            INSERT INTO shard_postings (
                generation_id, shard_key, term, slot_id, tf, idf, bm25_weight
            )
            SELECT ?, shard_key, term, slot_id, tf, idf, bm25_weight
            FROM shard_postings
            WHERE generation_id = ? AND shard_key = ?
            """,
            (target_generation_id, source_generation_id, shard_key),
        )
        conn.execute(
            """
            INSERT INTO shard_signatures (
                generation_id, shard_key, slot_count, tombstone_count,
                posting_count, shard_digest, updated_at
            )
            SELECT ?, shard_key, slot_count, tombstone_count, posting_count,
                   shard_digest, updated_at
            FROM shard_signatures
            WHERE generation_id = ? AND shard_key = ?
            """,
            (target_generation_id, source_generation_id, shard_key),
        )
        return int(sig_row["posting_count"])

    def _build_summary_from_persisted(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        all_slots: list[NormalizedSlotRecord],
        rebuilt_keys: tuple[str, ...],
        inherited_keys: tuple[str, ...],
    ) -> ShardBuildSummary:
        """Re-read persisted signatures and assemble the authoritative build summary."""
        sig_rows = conn.execute(
            """
            SELECT generation_id, shard_key, slot_count, tombstone_count,
                   posting_count, shard_digest, updated_at
            FROM shard_signatures
            WHERE generation_id = ?
            ORDER BY shard_key ASC
            """,
            (generation_id,),
        ).fetchall()
        signatures = tuple(
            ShardSignature(
                generation_id=row["generation_id"],
                shard_key=row["shard_key"],
                slot_count=int(row["slot_count"]),
                tombstone_count=int(row["tombstone_count"]),
                posting_count=int(row["posting_count"]),
                shard_digest=row["shard_digest"],
                updated_at=row["updated_at"],
            )
            for row in sig_rows
        )
        gen_digest = stable_sha256(
            {
                "generation_id": generation_id,
                "shards": [(sig.shard_key, sig.shard_digest) for sig in signatures],
            }
        )
        active_count = sum(1 for slot in all_slots if slot.status == SlotStatus.ACTIVE)
        return ShardBuildSummary(
            generation_id=generation_id,
            generation_digest=gen_digest,
            shard_count=len(signatures),
            total_slots=len(all_slots),
            active_slots=active_count,
            tombstone_slots=len(all_slots) - active_count,
            total_postings=sum(sig.posting_count for sig in signatures),
            signatures=signatures,
            rebuilt_shard_keys=tuple(sorted(rebuilt_keys)),
            inherited_shard_keys=tuple(sorted(inherited_keys)),
        )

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
        rebuilt_keys: list[str] = []
        for shard_key in sorted(grouped):
            sig, posting_count = self._persist_built_shard(
                conn, generation_id, shard_key, grouped[shard_key]
            )
            signatures.append(sig)
            total_postings += posting_count
            rebuilt_keys.append(shard_key)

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
            rebuilt_shard_keys=tuple(rebuilt_keys),
            inherited_shard_keys=(),
        )

    def write_generation_shards_incremental(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        base_generation_id: str,
        slots: Iterable[NormalizedSlotRecord],
        changed_shard_keys: Iterable[str] | None = None,
    ) -> ShardBuildSummary:
        """Build a new generation by rebuilding only changed shards and inheriting the rest.

        Unchanged shards are copied verbatim from ``base_generation_id`` (slots,
        postings, and signature), so a single-campus delta never rebuilds the
        inverted indexes of untouched campuses. A shard is rebuilt whenever the
        caller hints it changed OR its persisted content differs from the base,
        so an incorrect hint can never produce a stale inherited shard.
        """
        grouped: dict[str, list[NormalizedSlotRecord]] = collections.defaultdict(list)
        all_slots = sorted(slots, key=lambda s: s.slot_id)
        for slot in all_slots:
            shard_key = compute_shard_key(slot, self.config)
            grouped[shard_key].append(slot)

        conn.execute("DELETE FROM slot_records WHERE generation_id = ?", (generation_id,))
        conn.execute("DELETE FROM shard_postings WHERE generation_id = ?", (generation_id,))
        conn.execute("DELETE FROM shard_signatures WHERE generation_id = ?", (generation_id,))

        base_rows_by_shard = self._load_slot_rows_by_shard(conn, base_generation_id)
        base_signature_keys = {
            row["shard_key"]
            for row in conn.execute(
                "SELECT shard_key FROM shard_signatures WHERE generation_id = ?",
                (base_generation_id,),
            ).fetchall()
        }
        hinted_changed = {key for key in (changed_shard_keys or ()) if key}

        rebuilt_keys: list[str] = []
        inherited_keys: list[str] = []
        for shard_key in sorted(grouped):
            new_shard_slots = grouped[shard_key]
            base_rows = base_rows_by_shard.get(shard_key, [])
            content_unchanged = (
                shard_key in base_signature_keys
                and len(base_rows) == len(new_shard_slots)
                and [self._slot_row_content(row) for row in sorted(
                    base_rows, key=lambda r: r["slot_id"]
                )]
                == [
                    self._slot_record_content(slot, shard_key)
                    for slot in sorted(new_shard_slots, key=lambda s: s.slot_id)
                ]
            )
            if shard_key in hinted_changed or not content_unchanged:
                self._persist_built_shard(conn, generation_id, shard_key, new_shard_slots)
                rebuilt_keys.append(shard_key)
            else:
                self._copy_shard_artifacts(
                    conn, base_generation_id, generation_id, shard_key
                )
                inherited_keys.append(shard_key)

        self._cache.invalidate_generation(generation_id)
        return self._build_summary_from_persisted(
            conn,
            generation_id,
            all_slots,
            rebuilt_keys=tuple(rebuilt_keys),
            inherited_keys=tuple(inherited_keys),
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
