#!/usr/bin/env python3
"""Black-box acceptance check for incremental campus shard publish + anchor-safe GC.

Drives the *existing* command-line entries exactly as an operator would:

    publish  (full feed) -> publish (single NORTH tweak) -> publish (single EAST tweak)
    publish  (bad release) -> revoke-device (ROLLBACK_GENERATION to safe anchor)
    publish  (stale CAS, expected-gen gen-0000) -> orphan STAGING
    gc-generations --dry-run / gc
    audit --export
    query
    reap (which also runs the safe generation GC pass) -> audit

Every result is checked against both the CLI JSON payload and the SQLite WAL
tables directly. Run:

    PYTHONPATH=src python3 scripts/acceptance_check.py
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DIR = ROOT / "sample_data"
SRC_DIR = ROOT / "src"
PYTHON = sys.executable

NORTH_EVENT = {
    "event_id": "acc-north-1",
    "slot_id": "NORTH-CT01-20260615-0800",
    "event_seq": 100,
    "op_type": "UPDATE",
    "campus_id": "NORTH",
    "device_id": "CT-N01",
    "modality": "CT",
    "service_date": "2026-06-15",
    "start_min": 480,
    "end_min": 510,
    "capacity": 4,
    "booked_count": 3,
    "exam_tags": ["chest_ct", "low_dose", "lung_screening", "non_contrast", "pm_followup"],
    "requires_fasting": False,
    "contrast_capable": False,
    "wheelchair_accessible": True,
    "urgency_score": 700.0,
    "device_load_affinity": 2.4,
    "travel_penalty_km": 3.2,
}

EAST_EVENT = {
    "event_id": "acc-east-1",
    "slot_id": "EAST-US03-20260615-0820",
    "event_seq": 200,
    "op_type": "UPDATE",
    "campus_id": "EAST",
    "device_id": "US-E03",
    "modality": "ULTRASOUND",
    "service_date": "2026-06-15",
    "start_min": 500,
    "end_min": 520,
    "capacity": 6,
    "booked_count": 2,
    "exam_tags": ["thyroid_us", "carotid_doppler", "vascular_checkup", "followup_scan"],
    "requires_fasting": False,
    "contrast_capable": False,
    "wheelchair_accessible": True,
    "urgency_score": 640.0,
    "device_load_affinity": 3.4,
    "travel_penalty_km": 6.5,
}

BAD_NORTH_EVENT = dict(NORTH_EVENT, event_id="acc-north-bad", event_seq=300, booked_count=4)


class Checker:
    def __init__(self) -> None:
        self.passed: list[str] = []
        self.failures: list[tuple[str, str]] = []

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        if condition:
            self.passed.append(name)
            print(f"  PASS  {name}")
        else:
            self.failures.append((name, detail))
            print(f"  FAIL  {name}  ::  {detail}")


def write_json(path: Path, payload: dict) -> Path:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def run_cli(db: Path, *args: str, expect_rc: int = 0) -> tuple[int, dict | None, str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(SRC_DIR) + os.pathsep + env.get("PYTHONPATH", "")
    proc = subprocess.run(
        [PYTHON, "-m", "clinic_slot_index.cli", "--db", str(db), *args],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    payload = None
    if proc.stdout.strip():
        try:
            payload = json.loads(proc.stdout)
        except json.JSONDecodeError:
            pass
    if proc.returncode != expect_rc:
        print(f"  [cli] {' '.join(args)} rc={proc.returncode} expected={expect_rc}")
        if proc.stderr:
            print(proc.stderr[-2000:])
    return proc.returncode, payload, proc.stdout, proc.stderr


def db_connect(db: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    return conn


def digest_map(conn: sqlite3.Connection, generation_id: str) -> dict[str, str]:
    rows = conn.execute(
        "SELECT shard_key, shard_digest FROM shard_signatures WHERE generation_id=?",
        (generation_id,),
    ).fetchall()
    return {row["shard_key"]: row["shard_digest"] for row in rows}


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="clinic-acceptance-"))
    db = work / "acceptance.db"
    north_feed = write_json(work / "north_delta.json",
                             {"feed_batch_id": "acc-north-batch", "events": [NORTH_EVENT]})
    east_feed = write_json(work / "east_delta.json",
                           {"feed_batch_id": "acc-east-batch", "events": [EAST_EVENT]})
    bad_feed = write_json(work / "north_bad.json",
                         {"feed_batch_id": "acc-north-bad", "events": [BAD_NORTH_EVENT]})
    ticket = write_json(work / "rollback_ticket.json", {
        "outage_ticket_id": "ACC-ROLLBACK-001",
        "campus_id": "NORTH", "device_id": "CT-N01", "service_date": "2026-06-15",
        "window_start_min": 480, "window_end_min": 510,
        "reason_code": "ACCEPTANCE_BAD_RELEASE",
        "mode": "ROLLBACK_GENERATION", "rollback_target_gen": "gen-0003",
        "operator_id": "acceptance-ops",
    })
    snapshot = work / "snapshot.json"

    print(f"[acceptance] workdir={work}")
    chk = Checker()

    print("\n== 1. 全量发布 (existing publish entry) ==")
    rc, pub1, _, err = run_cli(db, "publish", "--feed", str(SAMPLE_DIR / "clinic_shift_feed_normal.json"))
    chk.check("full publish exits 0", rc == 0, err[-500:])
    chk.check("first active generation is gen-0001",
              pub1 and pub1["receipt"]["active_generation_id"] == "gen-0001",
              str(pub1 and pub1.get("receipt")))

    print("\n== 2. 单院区(NORTH)微调 -> 仅 NORTH:CT:EARLY 重建 ==")
    rc, pub2, _, err = run_cli(db, "publish", "--feed", str(north_feed))
    chk.check("north delta publish exits 0", rc == 0, err[-500:])
    sb2 = pub2 and pub2.get("shard_build") or {}
    chk.check("only NORTH:CT:EARLY rebuilt", sb2.get("rebuilt_shards") == ["NORTH:CT:EARLY"],
              str(sb2.get("rebuilt_shards")))
    chk.check("six unchanged shards inherited", sb2.get("inherited_shard_count") == 6,
              str(sb2.get("inherited_shard_count")))
    with db_connect(db) as conn:
        d1, d2 = digest_map(conn, "gen-0001"), digest_map(conn, "gen-0002")
    inherited_same = all(d1[k] == d2[k] for k in d1 if k != "NORTH:CT:EARLY")
    chk.check("WAL digests identical for every non-NORTH-CT shard", inherited_same)
    chk.check("changed shard digest drifted", d1["NORTH:CT:EARLY"] != d2["NORTH:CT:EARLY"])

    print("\n== 3. 单院区(EAST)微调 -> EAST 分片重建, NORTH 分片继续继承 ==")
    rc, pub3, _, err = run_cli(db, "publish", "--feed", str(east_feed))
    chk.check("east delta publish exits 0", rc == 0, err[-500:])
    sb3 = pub3 and pub3.get("shard_build") or {}
    chk.check("only EAST:ULTRASOUND:EARLY rebuilt",
              sb3.get("rebuilt_shards") == ["EAST:ULTRASOUND:EARLY"], str(sb3.get("rebuilt_shards")))
    with db_connect(db) as conn:
        d3 = digest_map(conn, "gen-0003")
    chk.check("NORTH shard digest carried from gen-0002",
              d2["NORTH:CT:EARLY"] == d3["NORTH:CT:EARLY"])
    chk.check("EAST shard digest drifted", d2["EAST:ULTRASOUND:EARLY"] != d3["EAST:ULTRASOUND:EARLY"])

    print("\n== 4. 异常版本 gen-0004 -> revoke-device 整代回退到锚点 gen-0003 ==")
    rc, pub4, _, err = run_cli(db, "publish", "--feed", str(bad_feed))
    chk.check("bad release publish exits 0", rc == 0, err[-500:])
    chk.check("bad release is gen-0004",
              pub4 and pub4["receipt"]["active_generation_id"] == "gen-0004")
    rc, vch, _, err = run_cli(db, "revoke-device", "--ticket", str(ticket))
    chk.check("rollback ticket exits 0", rc == 0, err[-500:])
    chk.check("voucher rolls gen-0004 -> gen-0003",
              vch and vch.get("from_generation_id") == "gen-0004"
              and vch.get("to_generation_id") == "gen-0003", str(vch))
    rc, listed, _, err = run_cli(db, "list-generations")
    statuses = {g["generation_id"]: g["status"] for g in (listed or {}).get("generations", [])}
    chk.check("active pointer back on gen-0003",
              listed and listed.get("active_generation_id") == "gen-0003")
    chk.check("bad gen-0004 marked ROLLED_BACK", statuses.get("gen-0004") == "ROLLED_BACK",
              str(statuses))

    print("\n== 5. 陈旧 CAS 发布留下孤儿 STAGING gen-0005 ==")
    rc, _, _, err = run_cli(db, "publish", "--feed", str(north_feed),
                            "--expected-gen", "gen-0000", expect_rc=1)
    chk.check("stale CAS publish rejected (nonzero exit)", rc == 1, err[-300:])
    with db_connect(db) as conn:
        row = conn.execute("SELECT status FROM index_generations WHERE generation_id='gen-0005'").fetchone()
    chk.check("orphan STAGING gen-0005 persisted", row is not None and row["status"] == "STAGING",
              str(dict(row) if row else None))

    print("\n== 6. 清理入口: gc-generations dry-run  then real reclaim ==")
    rc, dry, _, err = run_cli(db, "gc-generations", "--dry-run", "--retain-newest", "0")
    chk.check("gc dry-run exits 0", rc == 0, err[-500:])
    dry_rep = (dry or {}).get("generation_reclaim", {})
    chk.check("dry-run targets exactly gen-0004/gen-0005",
              set(dry_rep.get("reclaimed_generation_ids", [])) == {"gen-0004", "gen-0005"},
              str(dry_rep.get("reclaimed_generation_ids")))
    chk.check("ancestor chain gen-0000..gen-0003 protected",
              set(dry_rep.get("protected_generation_ids", []))
              == {"gen-0000", "gen-0001", "gen-0002", "gen-0003"},
              str(dry_rep.get("protected_generation_ids")))
    with db_connect(db) as conn:
        gen_count = conn.execute("SELECT COUNT(*) AS c FROM index_generations").fetchone()["c"]
    chk.check("dry-run deleted nothing (6 generations remain)", gen_count == 6, str(gen_count))

    rc, gc, _, err = run_cli(db, "gc", "--retain-newest", "0", "--actor", "acceptance-check")
    chk.check("gc alias exits 0", rc == 0, err[-500:])
    gc_rep = (gc or {}).get("generation_reclaim", {})
    chk.check("real GC reclaims gen-0004/gen-0005",
              set(gc_rep.get("reclaimed_generation_ids", [])) == {"gen-0004", "gen-0005"},
              str(gc_rep.get("reclaimed_generation_ids")))
    chk.check("GC removed slot/posting/signature rows",
              gc_rep.get("deleted_slot_records", 0) > 0
              and gc_rep.get("deleted_shard_postings", 0) > 0
              and gc_rep.get("deleted_shard_signatures", 0) > 0,
              str({k: gc_rep.get(k) for k in ("deleted_slot_records", "deleted_shard_postings", "deleted_shard_signatures")}))
    with db_connect(db) as conn:
        remaining = [r["generation_id"] for r in conn.execute(
            "SELECT generation_id FROM index_generations ORDER BY generation_id").fetchall()]
        leftover = {g: conn.execute(
            "SELECT COUNT(*) AS c FROM slot_records WHERE generation_id=?", (g,)).fetchone()["c"]
            for g in ("gen-0004", "gen-0005")}
    chk.check("only anchor chain generations remain",
               remaining == ["gen-0000", "gen-0001", "gen-0002", "gen-0003"], str(remaining))
    chk.check("reclaimed generations have zero slot rows", all(c == 0 for c in leftover.values()),
              str(leftover))

    print("\n== 7. 回收后审计现行世代: 守恒核验照常通过 + 快照导出 ==")
    rc, aud, _, err = run_cli(db, "audit", "--export", str(snapshot))
    chk.check("audit exits 0", rc == 0, err[-500:])
    report = (aud or {}).get("audit_report", {})
    chk.check("audit passed after GC", report.get("passed") is True,
              str(report.get("findings")))
    cons = report.get("conservation", {})
    chk.check("current generation conservation balanced", cons.get("conservation_balanced") is True,
              str(cons))
    chk.check("lineage chain intact", report.get("lineage_chain")
              == ["gen-0000", "gen-0001", "gen-0002", "gen-0003"], str(report.get("lineage_chain")))
    chk.check("atomic snapshot exported", snapshot.is_file() and snapshot.stat().st_size > 0)

    print("\n== 8. 锚点世代 gen-0003 检索正常 ==")
    rc, query, _, err = run_cli(db, "query", "--q", "chest_ct low_dose",
                                "--modality", "CT", "--top-k", "10")
    chk.check("query exits 0", rc == 0, err[-500:])
    hit_ids = {h["slot_id"] for h in (query or {}).get("hits", [])}
    chk.check("NORTH tweak slot still served from anchor",
              "NORTH-CT01-20260615-0800" in hit_ids, str(sorted(hit_ids)))
    chk.check("query pinned to gen-0003", (query or {}).get("generation_id") == "gen-0003")

    print("\n== 9. 现有 reap 清理入口: 过期压缩 + 安全世代回收 ==")
    rc, reap, _, err = run_cli(db, "reap", "--cutoff-date", "2026-06-15", "--cutoff-minute", "520")
    chk.check("reap exits 0", rc == 0, err[-500:])
    chk.check("reap compacted", (reap or {}).get("compacted") is True, str(reap and reap.get("compacted")))
    chk.check("reap payload carries generation_reclaim",
              isinstance((reap or {}).get("generation_reclaim"), dict))
    chk.check("reap GC reclaims nothing on the linear active chain",
              (reap or {}).get("generation_reclaim", {}).get("reclaimed_generation_ids") == [])
    rc, final_aud, _, err = run_cli(db, "audit")
    final_report = (final_aud or {}).get("audit_report", {})
    chk.check("final audit passed after reap+GC", final_report.get("passed") is True,
              str(final_report.get("findings")))
    chk.check("lineage extends through reap generation gen-0006",
              final_report.get("lineage_chain")
              == ["gen-0000", "gen-0001", "gen-0002", "gen-0003", "gen-0006"],
              str(final_report.get("lineage_chain")))
    chk.check("final conservation balanced",
              final_report.get("conservation", {}).get("conservation_balanced") is True)

    print("\n" + "=" * 72)
    print(f"ACCEPTANCE RESULT: {len(chk.passed)} passed, {len(chk.failures)} failed")
    print(f"Artifacts (database/feeds/snapshot) kept at: {work}")
    if chk.failures:
        for name, detail in chk.failures:
            print(f"  FAILED: {name} :: {detail}")
        return 1
    print("All acceptance checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
