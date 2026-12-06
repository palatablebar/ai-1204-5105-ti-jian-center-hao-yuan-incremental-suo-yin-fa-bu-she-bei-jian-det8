"""Acceptance tests driven through the existing CLI and HTTP entries.

Narrative (the issue's acceptance path):
  1. publish the full multi-campus feed;
  2. publish a single-campus tweak -> only that campus shard rebuilds;
  3. publish a second campus tweak -> prior campus shards stay inherited;
  4. publish a bad release and roll back to the safe anchor via revoke-device;
  5. a stale-CAS publish leaves an orphan STAGING generation;
  6. the cleanup entry (gc-generations) reclaims only beyond-retention waste and
     never touches the rollback ancestor chain;
  7. audit on the current generation still passes conservation verification;
  8. the existing reap entry also runs the safe generation GC pass.
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from clinic_slot_index.cli import dispatch_cli
from clinic_slot_index.server import create_http_server
from clinic_slot_index.slot_gen_switcher.contracts import GenerationConflictError

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def write_feed(path: Path, batch_id: str, events: list[dict]) -> Path:
    path.write_text(
        json.dumps({"feed_batch_id": batch_id, "source_system": "ACCEPTANCE", "events": events},
                   ensure_ascii=False),
        encoding="utf-8",
    )
    return path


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


class TestCliIncrementalAndGcAcceptance(unittest.TestCase):
    """End-to-end acceptance through ``dispatch_cli`` (the console entrypoint)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db = self.tmp / "acceptance.db"
        self.north_feed = write_feed(self.tmp / "north_delta.json", "acc-north-batch", [NORTH_EVENT])
        self.east_feed = write_feed(self.tmp / "east_delta.json", "acc-east-batch", [EAST_EVENT])
        self.bad_feed = write_feed(self.tmp / "north_bad.json", "acc-north-bad-batch", [BAD_NORTH_EVENT])
        self.rollback_ticket = self.tmp / "rollback_ticket.json"
        self.rollback_ticket.write_text(
            json.dumps(
                {
                    "outage_ticket_id": "ACC-ROLLBACK-001",
                    "campus_id": "NORTH",
                    "device_id": "CT-N01",
                    "service_date": "2026-06-15",
                    "window_start_min": 480,
                    "window_end_min": 510,
                    "reason_code": "ACCEPTANCE_BAD_RELEASE",
                    "mode": "ROLLBACK_GENERATION",
                    "rollback_target_gen": "gen-0003",
                    "operator_id": "acceptance-ops",
                }
            ),
            encoding="utf-8",
        )
        self.snapshot = self.tmp / "snapshot.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _db_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db))
        conn.row_factory = sqlite3.Row
        return conn

    def _digest_map(self, generation_id: str) -> dict[str, str]:
        with self._db_conn() as conn:
            rows = conn.execute(
                "SELECT shard_key, shard_digest FROM shard_signatures WHERE generation_id=?",
                (generation_id,),
            ).fetchall()
        return {row["shard_key"]: row["shard_digest"] for row in rows}

    def test_publish_incremental_then_gc_then_audit_and_reap(self) -> None:
        # 1. Full multi-campus baseline publish.
        pub1 = dispatch_cli(
            ["--db", str(self.db), "publish", "--feed", str(SAMPLE_DIR / "clinic_shift_feed_normal.json")]
        )
        self.assertEqual(pub1["receipt"]["active_generation_id"], "gen-0001")

        # 2. Single NORTH campus tweak: only NORTH:CT:EARLY rebuilt.
        pub2 = dispatch_cli(
            ["--db", str(self.db), "publish", "--feed", str(self.north_feed)]
        )
        self.assertEqual(pub2["receipt"]["active_generation_id"], "gen-0002")
        self.assertEqual(pub2["shard_build"]["rebuilt_shards"], ["NORTH:CT:EARLY"])
        self.assertEqual(pub2["shard_build"]["inherited_shard_count"], 6)
        digest_g1 = self._digest_map("gen-0001")
        digest_g2 = self._digest_map("gen-0002")
        for key, digest in digest_g1.items():
            if key == "NORTH:CT:EARLY":
                self.assertNotEqual(digest, digest_g2[key])
            else:
                self.assertEqual(digest, digest_g2[key], f"unchanged shard {key} rebuilt")

        # 3. Single EAST campus tweak: EAST shard rebuilt; NORTH shard stays inherited.
        pub3 = dispatch_cli(
            ["--db", str(self.db), "publish", "--feed", str(self.east_feed)]
        )
        self.assertEqual(pub3["receipt"]["active_generation_id"], "gen-0003")
        self.assertEqual(pub3["shard_build"]["rebuilt_shards"], ["EAST:ULTRASOUND:EARLY"])
        digest_g3 = self._digest_map("gen-0003")
        self.assertEqual(digest_g2["NORTH:CT:EARLY"], digest_g3["NORTH:CT:EARLY"])
        self.assertNotEqual(digest_g2["EAST:ULTRASOUND:EARLY"], digest_g3["EAST:ULTRASOUND:EARLY"])
        # Every other shard (including the previously rebuilt NORTH shard's siblings) carries on.
        for key in ("NORTH:MRI:MORNING", "SOUTH:CT:MORNING", "WEST:ENDOSCOPY:MORNING"):
            self.assertEqual(digest_g2[key], digest_g3[key])

        # 4. Bad release gen-0004 then rollback to the gen-0003 safe anchor.
        pub4 = dispatch_cli(
            ["--db", str(self.db), "publish", "--feed", str(self.bad_feed)]
        )
        self.assertEqual(pub4["receipt"]["active_generation_id"], "gen-0004")
        voucher = dispatch_cli(
            ["--db", str(self.db), "revoke-device", "--ticket", str(self.rollback_ticket)]
        )
        self.assertEqual(voucher["mode"], "ROLLBACK_GENERATION")
        self.assertEqual(voucher["from_generation_id"], "gen-0004")
        self.assertEqual(voucher["to_generation_id"], "gen-0003")
        active = dispatch_cli(["--db", str(self.db), "list-generations"])
        self.assertEqual(active["active_generation_id"], "gen-0003")
        statuses = {g["generation_id"]: g["status"] for g in active["generations"]}
        self.assertEqual(statuses["gen-0004"], "ROLLED_BACK")

        # 5. Stale CAS publish leaves an orphan STAGING generation gen-0005.
        with self.assertRaises(GenerationConflictError):
            dispatch_cli(
                ["--db", str(self.db), "publish", "--feed", str(self.north_feed),
                 "--expected-gen", "gen-0000"]
            )
        with self._db_conn() as conn:
            orphan_status = conn.execute(
                "SELECT status FROM index_generations WHERE generation_id='gen-0005'"
            ).fetchone()
        self.assertIsNotNone(orphan_status)
        self.assertEqual(orphan_status["status"], "STAGING")

        # 6a. Dry-run GC previews exactly the two waste generations.
        dry = dispatch_cli(
            ["--db", str(self.db), "gc-generations", "--dry-run", "--retain-newest", "0"]
        )["generation_reclaim"]
        self.assertTrue(dry["dry_run"])
        self.assertEqual(set(dry["reclaimed_generation_ids"]), {"gen-0004", "gen-0005"})
        self.assertEqual(set(dry["protected_generation_ids"]),
                         {"gen-0000", "gen-0001", "gen-0002", "gen-0003"})
        # Dry run must not delete anything.
        with self._db_conn() as conn:
            count = conn.execute("SELECT COUNT(*) AS c FROM index_generations").fetchone()["c"]
        self.assertEqual(count, 6)  # gen-0000 .. gen-0005

        # 6b. Real GC via the cleanup entry alias.
        gc = dispatch_cli(
            ["--db", str(self.db), "gc", "--retain-newest", "0", "--actor", "acceptance-gc"]
        )["generation_reclaim"]
        self.assertFalse(gc["dry_run"])
        self.assertEqual(set(gc["reclaimed_generation_ids"]), {"gen-0004", "gen-0005"})
        self.assertGreater(gc["deleted_slot_records"], 0)
        self.assertGreater(gc["deleted_shard_postings"], 0)
        with self._db_conn() as conn:
            remaining = [
                row["generation_id"]
                for row in conn.execute(
                    "SELECT generation_id FROM index_generations ORDER BY generation_id"
                ).fetchall()
            ]
            for gone in ("gen-0004", "gen-0005"):
                self.assertEqual(
                    conn.execute(
                        "SELECT COUNT(*) AS c FROM slot_records WHERE generation_id=?", (gone,)
                    ).fetchone()["c"],
                    0,
                )
        self.assertEqual(remaining, ["gen-0000", "gen-0001", "gen-0002", "gen-0003"])

        # 7. Audit on the current generation still passes conservation + lineage.
        audit = dispatch_cli(
            ["--db", str(self.db), "audit", "--export", str(self.snapshot)]
        )["audit_report"]
        self.assertTrue(audit["passed"], audit["findings"])
        self.assertTrue(audit["conservation"]["conservation_balanced"])
        self.assertTrue(audit["digest_verified"])
        self.assertEqual(
            audit["lineage_chain"],
            ["gen-0000", "gen-0001", "gen-0002", "gen-0003"],
        )
        self.assertTrue(self.snapshot.is_file())
        snapshot = json.loads(self.snapshot.read_text(encoding="utf-8"))
        self.assertTrue(snapshot["audit_report"]["passed"])

        # Query against the preserved anchor gen-0003 still serves the tweak.
        query = dispatch_cli(
            ["--db", str(self.db), "query", "--q", "chest_ct low_dose", "--modality", "CT", "--top-k", "10"]
        )
        hit_ids = {hit["slot_id"] for hit in query["hits"]}
        self.assertIn("NORTH-CT01-20260615-0800", hit_ids)
        self.assertEqual(query["generation_id"], "gen-0003")

        # 8. The existing reap cleanup entry compacts and runs the safe GC pass.
        reap = dispatch_cli(
            ["--db", str(self.db), "reap", "--cutoff-date", "2026-06-15", "--cutoff-minute", "520"]
        )
        self.assertTrue(reap["compacted"])
        self.assertIn("generation_reclaim", reap)
        self.assertEqual(reap["generation_reclaim"]["reclaimed_generation_ids"], [])

        final_audit = dispatch_cli(["--db", str(self.db), "audit"])["audit_report"]
        self.assertTrue(final_audit["passed"], final_audit["findings"])
        # Reap published a fresh generation (monotonic id beyond reclaimed ids)
        # whose parent is the preserved anchor gen-0003.
        self.assertEqual(
            final_audit["lineage_chain"],
            ["gen-0000", "gen-0001", "gen-0002", "gen-0003", "gen-0006"],
        )
        self.assertTrue(final_audit["conservation"]["conservation_balanced"])

    def test_gc_http_endpoint_and_generations_list(self) -> None:
        """HTTP cleanup surface exposes generation listing and anchor-safe reclaim."""
        server = create_http_server("127.0.0.1", 0, self.db)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            feed = json.loads((SAMPLE_DIR / "clinic_shift_feed_normal.json").read_text(encoding="utf-8"))
            req = Request(
                f"{base}/api/index/publish",
                data=json.dumps(feed).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json"},
            )
            with urlopen(req, timeout=5) as resp:
                pub = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(pub["receipt"]["active_generation_id"], "gen-0001")
            self.assertGreaterEqual(pub["shard_build"]["rebuilt_shard_count"], 7)

            with urlopen(f"{base}/api/generations", timeout=5) as resp:
                listed = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(listed["active_generation_id"], "gen-0001")
            self.assertEqual(len(listed["generations"]), 2)

            gc_req = Request(
                f"{base}/api/generations/reclaim",
                data=json.dumps({"retain_newest": 0}).encode("utf-8"),
                method="POST",
                headers={"Content-Type": "application/json"},
            )
            with urlopen(gc_req, timeout=5) as resp:
                gc = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(gc["generation_reclaim"]["dry_run"] is False)
            # Linear history: every generation is on the active chain.
            self.assertEqual(gc["generation_reclaim"]["reclaimed_generation_ids"], [])

            routes_req = Request(f"{base}/routes")
            with urlopen(routes_req, timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))
            paths = {route["path"] for route in routes["routes"]}
            self.assertIn("/api/generations/reclaim", paths)
            self.assertIn("/api/generations", paths)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
