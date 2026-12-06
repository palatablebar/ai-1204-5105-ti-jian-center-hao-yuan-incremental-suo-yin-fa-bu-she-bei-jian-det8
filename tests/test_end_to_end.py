"""End-to-end integration tests: CLI, HTTP server, WAL propagation, and anti-naive proofs."""

from __future__ import annotations

import json
import math
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from clinic_slot_index.cli import dispatch_cli, run_degraded_scenario, run_demo_scenario
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.exam_query_planner.ranker_engine import (
    normalize_channel_scores,
    stable_softmax_probs,
)
from clinic_slot_index.server import create_http_server

SAMPLE_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def _http_json(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, object] | None = None,
) -> tuple[int, dict[str, object]]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = Request(f"{base_url}{path}", data=body, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndClinicSlotIndex(unittest.TestCase):
    """Full-stack verification across CLI, HTTP API, WAL propagation, and TRAP invariants."""

    def test_cli_demo_and_degraded_return_valid_audit_passing_json(self) -> None:
        """CLI demo and degraded workflows complete end-to-end with passed audit reports."""
        demo = run_demo_scenario()
        self.assertEqual(demo["scenario"], "demo")
        self.assertTrue(demo["audit_report"]["passed"])
        self.assertEqual(demo["outage_voucher"]["affected_slot_count"], 2)
        self.assertEqual(demo["reaper_result"]["surviving_active_count"], 5)

        degraded = run_degraded_scenario()
        self.assertEqual(degraded["scenario"], "degraded")
        self.assertTrue(degraded["audit_report"]["passed"])
        self.assertGreaterEqual(degraded["feed_validation"]["rejected_count"], 4)
        self.assertIn(
            degraded["empty_set_query"]["empty_reason"],
            ("NO_ELIGIBLE_SHARDS", "NO_MATCHING_ACTIVE_SLOTS"),
        )
        for hit in degraded["extreme_logit_query"]["hits"]:
            self.assertTrue(math.isfinite(hit["scores"]["selection_prob"]))

    def test_cli_persistent_wal_subcommands_propagate_across_all_modules(self) -> None:
        """CLI publish -> query -> revoke-device -> reap -> audit share WAL state cleanly."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "cli_e2e.db"
            snap_path = Path(tmp_dir) / "snap.json"

            pub = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "publish",
                    "--feed",
                    str(SAMPLE_DIR / "clinic_shift_feed_normal.json"),
                ]
            )
            self.assertEqual(pub["receipt"]["active_generation_id"], "gen-0001")

            q_before = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "query",
                    "--q",
                    "brain_mri",
                    "--modality",
                    "MRI",
                ]
            )
            self.assertEqual(q_before["hit_count"], 3)

            vch = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "revoke-device",
                    "--ticket",
                    str(SAMPLE_DIR / "clinic_outage_notice.json"),
                ]
            )
            self.assertEqual(vch["to_generation_id"], "gen-0002")

            q_after = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "query",
                    "--q",
                    "brain_mri",
                    "--modality",
                    "MRI",
                ]
            )
            self.assertEqual(q_after["hit_count"], 1)
            self.assertEqual(q_after["hits"][0]["slot_id"], "SOUTH-MRI01-20260615-1400")

            reap = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "reap",
                    "--cutoff-date",
                    "2026-06-15",
                    "--cutoff-minute",
                    "520",
                ]
            )
            self.assertTrue(reap["compacted"])

            audit = dispatch_cli(
                [
                    "--db",
                    str(db_path),
                    "audit",
                    "--export",
                    str(snap_path),
                ]
            )
            self.assertTrue(audit["audit_report"]["passed"])
            self.assertTrue(snap_path.is_file())

    def test_http_server_on_ephemeral_port_serves_full_workflow_and_cas_conflict(self) -> None:
        """ThreadingHTTPServer on port 0 serves all routes and returns 409 on stale CAS."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "http_e2e.db"
            server = create_http_server("127.0.0.1", 0, db_path)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base_url = f"http://127.0.0.1:{port}"
            try:
                code, health = _http_json(base_url, "GET", "/healthz")
                self.assertEqual(code, 200)
                self.assertEqual(health["journal_mode"], "wal")

                code, routes = _http_json(base_url, "GET", "/routes")
                self.assertEqual(code, 200)
                self.assertGreaterEqual(len(routes["routes"]), 8)

                normal_feed = json.loads(
                    (SAMPLE_DIR / "clinic_shift_feed_normal.json").read_text(encoding="utf-8")
                )
                code, pub = _http_json(base_url, "POST", "/api/index/publish", normal_feed)
                self.assertEqual(code, 200)
                self.assertEqual(pub["receipt"]["active_generation_id"], "gen-0001")

                # Stale CAS expectation returns 409 Conflict
                stale_feed = dict(normal_feed)
                stale_feed["expected_active_gen"] = "gen-0000"
                code, conflict = _http_json(base_url, "POST", "/api/index/publish", stale_feed)
                self.assertEqual(code, 409)
                self.assertEqual(conflict["actual_generation"], "gen-0001")

                code, q_res = _http_json(
                    base_url,
                    "POST",
                    "/api/query/slots",
                    {
                        "queries": [
                            {"query_id": "hb1", "exam_query": "chest_ct", "modality": "CT"},
                            {"query_id": "hb2", "exam_query": "brain_mri", "modality": "MRI"},
                        ]
                    },
                )
                self.assertEqual(code, 200)
                self.assertEqual(q_res["query_count"], 2)

                outage_doc = json.loads(
                    (SAMPLE_DIR / "clinic_outage_notice.json").read_text(encoding="utf-8")
                )
                code, vch = _http_json(base_url, "POST", "/api/outage/revoke", outage_doc)
                self.assertEqual(code, 200)
                self.assertEqual(vch["from_generation_id"], "gen-0001")
                self.assertNotEqual(vch["to_generation_id"], "gen-0001")

                code, comp = _http_json(
                    base_url,
                    "POST",
                    "/api/reaper/compact",
                    {"cutoff_date": "2026-06-15", "cutoff_minute": 520},
                )
                self.assertEqual(code, 200)
                self.assertTrue(comp["compacted"])

                code, ledger = _http_json(base_url, "GET", "/api/audit/ledger")
                self.assertEqual(code, 200)
                self.assertTrue(ledger["passed"])
                self.assertEqual(ledger["ghost_slot_ids"], [])
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)

    def test_anti_naive_counterexample_overflow_and_scale_domination(self) -> None:
        """Anti-naive proof: raw exp(1000) overflows while  succeeds; raw sum breaks ."""
        with self.assertRaises(OverflowError):
            math.exp(1000.0)
        probs = stable_softmax_probs([1000.0, 999.0, 995.0], temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=9)

        # Anti-naive raw weighted sum: urgency=9000 drowns BM25=8.5 vs BM25=1.0
        lex_raw = [8.5, 1.0]
        urg_raw = [100.0, 9000.0]
        naive_a = 0.6 * lex_raw[0] + 0.4 * urg_raw[0]
        naive_b = 0.6 * lex_raw[1] + 0.4 * urg_raw[1]
        self.assertGreater(naive_b, naive_a)

        # Normalized  fusion keeps higher-weighted lexical match on top
        lex_n = normalize_channel_scores(lex_raw)
        urg_n = normalize_channel_scores(urg_raw)
        norm_a = 0.6 * lex_n[0] + 0.4 * urg_n[0]
        norm_b = 0.6 * lex_n[1] + 0.4 * urg_n[1]
        self.assertGreater(norm_a, norm_b)

    def test_http_404_and_400_error_handling(self) -> None:
        """Unknown routes return 404 and invalid payloads return 400 cleanly."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            server = create_http_server("127.0.0.1", 0, Path(tmp_dir) / "err.db")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base_url = f"http://127.0.0.1:{port}"
            try:
                code, _ = _http_json(base_url, "GET", "/api/nonexistent")
                self.assertEqual(code, 404)
                code, _ = _http_json(base_url, "POST", "/api/outage/revoke", {"campus_id": "NORTH"})
                self.assertEqual(code, 400)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=3)

    def test_query_request_from_mapping_defaults(self) -> None:
        """SlotQueryRequest.from_mapping normalizes case and enforces top_k >= 1."""
        req = SlotQueryRequest.from_mapping(
            {"exam_query": "chest_ct", "campus_id": "north", "modality": "ct", "top_k": 0}
        )
        self.assertEqual(req.campus_id, "NORTH")
        self.assertEqual(req.modality, "CT")
        self.assertEqual(req.top_k, 1)


if __name__ == "__main__":
    unittest.main()
