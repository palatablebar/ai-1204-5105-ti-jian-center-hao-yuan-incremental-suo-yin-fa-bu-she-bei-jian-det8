"""SQLite WAL state store, configuration loader, and atomic snapshot writer."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any, Iterator


def utc_now_iso() -> str:
    """Return a UTC ISO-8601 timestamp with second precision."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def stable_sha256(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest for JSON-serializable data."""
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Persist JSON atomically via same-directory temp file, fsync, and os.replace."""
    dest = Path(target_path).resolve()
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


@dataclasses.dataclass(frozen=True)
class ClinicShardConfig:
    """Typed runtime configuration loaded from clinic_shard_cfg.json."""

    service_name: str
    schema_version: str
    campuses: tuple[str, ...]
    modalities: tuple[str, ...]
    time_bands: dict[str, tuple[int, int]]
    min_slot_duration_min: int
    max_slot_duration_min: int
    ranking_weights: dict[str, float]
    bm25_k1: float
    bm25_b: float
    retain_tombstone_generations: int
    default_cutoff_date: str
    default_cutoff_minute: int
    default_db_path: str
    generation_retention_count: int = 1
    generation_retention_days: int | None = None
    protect_voucher_generations: bool = False

    def resolve_time_band(self, start_min: int) -> str:
        """Map slot start minute-of-day into a configured shard time band."""
        for band_name, (low, high) in self.time_bands.items():
            if low <= start_min < high:
                return band_name
        return "OFF_PEAK"


def default_config_path() -> Path:
    """Locate the bundled clinic_shard_cfg.json relative to the package root."""
    env_path = os.environ.get("CLINIC_INDEX_CONFIG")
    if env_path:
        return Path(env_path)
    return Path(__file__).resolve().parents[3] / "configs" / "clinic_shard_cfg.json"


def load_shard_config(config_path: str | Path | None = None) -> ClinicShardConfig:
    """Load and validate ClinicShardConfig from disk."""
    path = Path(config_path) if config_path else default_config_path()
    raw = json.loads(path.read_text(encoding="utf-8"))
    bands = {
        str(k).upper(): (int(v[0]), int(v[1]))
        for k, v in raw["time_bands"].items()
    }
    bounds = raw["slot_duration_bounds_min"]
    weights = {str(k): float(v) for k, v in raw["ranking_weights"].items()}
    bm25 = raw["bm25"]
    reaper = raw["reaper"]
    gc_cfg = raw.get("generation_retention", {}) or {}
    retention_count = int(
        gc_cfg.get(
            "retain_newest_retired_generations",
            reaper.get("retain_tombstone_generations", 1),
        )
    )
    retention_days_raw = gc_cfg.get("retention_days")
    retention_days = int(retention_days_raw) if retention_days_raw is not None else None
    return ClinicShardConfig(
        service_name=str(raw["service_name"]),
        schema_version=str(raw["schema_version"]),
        campuses=tuple(str(c).upper() for c in raw["campuses"]),
        modalities=tuple(str(m).upper() for m in raw["modalities"]),
        time_bands=bands,
        min_slot_duration_min=int(bounds["min"]),
        max_slot_duration_min=int(bounds["max"]),
        ranking_weights=weights,
        bm25_k1=float(bm25["k1"]),
        bm25_b=float(bm25["b"]),
        retain_tombstone_generations=int(reaper["retain_tombstone_generations"]),
        default_cutoff_date=str(reaper["default_cutoff_date"]),
        default_cutoff_minute=int(reaper["default_cutoff_minute"]),
        default_db_path=str(raw["default_db_path"]),
        generation_retention_count=retention_count,
        generation_retention_days=retention_days,
        protect_voucher_generations=bool(gc_cfg.get("protect_voucher_generations", False)),
    )


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS active_pointer (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    generation_id TEXT NOT NULL,
    pointer_epoch INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS index_generations (
    generation_id TEXT PRIMARY KEY,
    parent_gen_id TEXT,
    status TEXT NOT NULL,
    source_batch_id TEXT NOT NULL,
    generation_digest TEXT NOT NULL,
    slot_count INTEGER NOT NULL,
    active_slot_count INTEGER NOT NULL,
    revoked_slot_count INTEGER NOT NULL,
    reaped_slot_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    notes TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS slot_records (
    generation_id TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    event_seq INTEGER NOT NULL,
    campus_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    modality TEXT NOT NULL,
    service_date TEXT NOT NULL,
    start_min INTEGER NOT NULL,
    end_min INTEGER NOT NULL,
    capacity INTEGER NOT NULL,
    booked_count INTEGER NOT NULL,
    exam_tags_json TEXT NOT NULL,
    requires_fasting INTEGER NOT NULL,
    contrast_capable INTEGER NOT NULL,
    wheelchair_accessible INTEGER NOT NULL,
    urgency_score REAL NOT NULL,
    device_load_affinity REAL NOT NULL,
    travel_penalty_km REAL NOT NULL,
    status TEXT NOT NULL,
    shard_key TEXT NOT NULL,
    PRIMARY KEY (generation_id, slot_id)
);

CREATE INDEX IF NOT EXISTS idx_slot_records_gen_shard
    ON slot_records (generation_id, shard_key, status);

CREATE INDEX IF NOT EXISTS idx_slot_records_gen_device
    ON slot_records (generation_id, campus_id, device_id, service_date);

CREATE TABLE IF NOT EXISTS shard_postings (
    generation_id TEXT NOT NULL,
    shard_key TEXT NOT NULL,
    term TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    tf REAL NOT NULL,
    idf REAL NOT NULL,
    bm25_weight REAL NOT NULL,
    PRIMARY KEY (generation_id, shard_key, term, slot_id)
);

CREATE INDEX IF NOT EXISTS idx_shard_postings_lookup
    ON shard_postings (generation_id, shard_key, term);

CREATE TABLE IF NOT EXISTS shard_signatures (
    generation_id TEXT NOT NULL,
    shard_key TEXT NOT NULL,
    slot_count INTEGER NOT NULL,
    tombstone_count INTEGER NOT NULL,
    posting_count INTEGER NOT NULL,
    shard_digest TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (generation_id, shard_key)
);

CREATE TABLE IF NOT EXISTS outage_vouchers (
    voucher_id TEXT PRIMARY KEY,
    outage_ticket_id TEXT NOT NULL,
    campus_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    service_date TEXT NOT NULL,
    window_start_min INTEGER NOT NULL,
    window_end_min INTEGER NOT NULL,
    reason_code TEXT NOT NULL,
    mode TEXT NOT NULL,
    from_generation_id TEXT NOT NULL,
    to_generation_id TEXT NOT NULL,
    affected_slots_json TEXT NOT NULL,
    affected_booked_patients INTEGER NOT NULL,
    voucher_digest TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_events (
    event_pk INTEGER PRIMARY KEY AUTOINCREMENT,
    generation_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    actor TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class SlotWalDatabase:
    """SQLite WAL backing store shared across clinic indexing subsystems."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def initialize(self) -> None:
        """Create WAL database tables and seed genesis pointer if absent."""
        conn = self._open_connection()
        try:
            conn.executescript(SCHEMA_SQL)
            now = utc_now_iso()
            row = conn.execute(
                "SELECT generation_id FROM active_pointer WHERE singleton_id = 1"
            ).fetchone()
            if row is None:
                genesis_digest = stable_sha256({"generation_id": "gen-0000", "slots": []})
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO index_generations (
                        generation_id, parent_gen_id, status, source_batch_id,
                        generation_digest, slot_count, active_slot_count,
                        revoked_slot_count, reaped_slot_count, created_at, notes
                    ) VALUES (?, ?, ?, ?, ?, 0, 0, 0, 0, ?, ?)
                    """,
                    (
                        "gen-0000",
                        None,
                        "ACTIVE",
                        "genesis",
                        genesis_digest,
                        now,
                        "Initial empty clinic slot index generation",
                    ),
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO active_pointer (
                        singleton_id, generation_id, pointer_epoch, updated_at, updated_by
                    ) VALUES (1, 'gen-0000', 0, ?, 'system-init')
                    """,
                    (now,),
                )
                conn.execute("COMMIT")
        finally:
            conn.close()

    @contextlib.contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        """Yield a read-oriented SQLite WAL connection."""
        conn = self._open_connection()
        try:
            yield conn
        finally:
            conn.close()

    @contextlib.contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Yield a connection wrapped in a serialized BEGIN IMMEDIATE transaction."""
        conn = self._open_connection()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def journal_mode(self) -> str:
        """Return the active SQLite journal mode (expected 'wal')."""
        with self.read_conn() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def record_audit_event(
        self,
        conn: sqlite3.Connection,
        generation_id: str,
        event_type: str,
        actor: str,
        payload: dict[str, Any],
    ) -> None:
        """Insert a structured audit event within the caller's transaction."""
        conn.execute(
            """
            INSERT INTO audit_events (generation_id, event_type, actor, payload_json, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                generation_id,
                event_type,
                actor,
                json.dumps(payload, ensure_ascii=False, sort_keys=True),
                utc_now_iso(),
            ),
        )
