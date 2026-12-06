"""Standard-library ThreadingHTTPServer exposing clinic slot index diagnostic APIs."""

from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from typing import Any, Sequence
from urllib.parse import urlparse

from clinic_slot_index.cli import ClinicIndexRuntime, build_runtime, publish_delta_feed
from clinic_slot_index.core.slot_wal_db import load_shard_config
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.outage_revoke_ctrl.contracts import OutageRevocationRequest
from clinic_slot_index.slot_gen_switcher.contracts import (
    GenerationConflictError,
    GenerationNotFoundError,
    GenerationReclaimRequest,
)
from clinic_slot_index.stale_slot_reaper.contracts import ReaperRequest

API_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and WAL mode check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP routes"},
    {"method": "GET", "path": "/api/generation/active", "summary": "Inspect active generation pointer"},
    {"method": "GET", "path": "/api/generations", "summary": "List all generations and lineage status"},
    {"method": "GET", "path": "/api/audit/ledger", "summary": "Run conservation and ghost-slot audit"},
    {"method": "POST", "path": "/api/feed/validate", "summary": "Validate delta feed without publishing"},
    {"method": "POST", "path": "/api/index/publish", "summary": "Validate and CAS-publish delta feed (incremental shards)"},
    {"method": "POST", "path": "/api/query/slots", "summary": "Query active bookable slots (single or batch)"},
    {"method": "POST", "path": "/api/outage/revoke", "summary": "Execute device outage revocation or rollback"},
    {"method": "POST", "path": "/api/reaper/compact", "summary": "Reap expired slots and compact shards"},
    {"method": "POST", "path": "/api/generations/reclaim", "summary": "Reclaim retired generations past retention (anchor-safe)"},
    {"method": "POST", "path": "/api/reaper/generations", "summary": "Reclaim retired generations via the cleanup subsystem"},
)


class ClinicSlotHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a ClinicIndexRuntime instance."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        runtime: ClinicIndexRuntime,
    ) -> None:
        self.runtime = runtime
        super().__init__(server_address, ClinicSlotRequestHandler)


class ClinicSlotRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler routing requests across M1..M7 services."""

    server: ClinicSlotHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return None

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        decoded = json.loads(raw.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("Request body must be a JSON object")
        return decoded

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        rt = self.server.runtime
        try:
            if path == "/healthz":
                ptr = rt.gen_switcher.get_active_pointer()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": rt.config.service_name,
                        "journal_mode": rt.db.journal_mode(),
                        "active_generation_id": ptr.generation_id,
                        "pointer_epoch": ptr.pointer_epoch,
                    },
                )
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": list(API_ROUTES)})
                return
            if path == "/api/generation/active":
                ptr = rt.gen_switcher.get_active_pointer()
                meta = rt.gen_switcher.get_generation(ptr.generation_id)
                sigs = rt.shard_index.list_shard_signatures(ptr.generation_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "pointer": ptr.to_dict(),
                        "generation": meta.to_dict(),
                        "shard_signatures": [sig.to_dict() for sig in sigs],
                        "cache_stats": rt.shard_index.cache_stats().to_dict(),
                    },
                )
                return
            if path == "/api/generations":
                ptr = rt.gen_switcher.get_active_pointer()
                generations = rt.gen_switcher.list_generations()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "active_generation_id": ptr.generation_id,
                        "pointer_epoch": ptr.pointer_epoch,
                        "generations": [record.to_dict() for record in generations],
                    },
                )
                return
            if path == "/api/audit/ledger":
                report = rt.ledger_audit.run_audit()
                self._send_json(HTTPStatus.OK, report.to_dict())
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        rt = self.server.runtime
        try:
            body = self._read_json_body()
            if path == "/api/feed/validate":
                payload = rt.feed_parser.build_payload(body)
                ptr = rt.gen_switcher.get_active_pointer()
                baseline = rt.shard_index.load_generation_slots(
                    ptr.generation_id,
                    include_inactive=True,
                )
                existing_seq = {slot.slot_id: slot.event_seq for slot in baseline}
                result = rt.feed_parser.validate_batch(
                    payload,
                    baseline_slots=baseline,
                    existing_seq_by_slot=existing_seq,
                )
                self._send_json(HTTPStatus.OK, result.to_dict())
                return

            if path == "/api/index/publish":
                payload = rt.feed_parser.build_payload(body)
                expected_gen = body.get("expected_active_gen")
                actor = str(body.get("actor", "http-publisher"))
                result = publish_delta_feed(
                    rt,
                    payload,
                    expected_active_gen=str(expected_gen) if expected_gen else None,
                    actor=actor,
                )
                self._send_json(HTTPStatus.OK, result)
                return

            if path == "/api/query/slots":
                if "queries" in body and isinstance(body["queries"], list):
                    reqs = [SlotQueryRequest.from_mapping(item) for item in body["queries"]]
                    self._send_json(HTTPStatus.OK, rt.query_planner.query_batch(reqs).to_dict())
                else:
                    req = SlotQueryRequest.from_mapping(body)
                    self._send_json(HTTPStatus.OK, rt.query_planner.query_one(req).to_dict())
                return

            if path == "/api/outage/revoke":
                req = OutageRevocationRequest.from_mapping(body)
                voucher = rt.outage_ctrl.revoke_device_outage(req)
                self._send_json(HTTPStatus.OK, voucher.to_dict())
                return

            if path == "/api/reaper/compact":
                req = ReaperRequest.from_mapping(body)
                res = rt.slot_reaper.reap_and_compact(req)
                self._send_json(HTTPStatus.OK, res.to_dict())
                return

            if path in ("/api/generations/reclaim", "/api/generations/gc", "/api/reaper/generations"):
                gc_req = GenerationReclaimRequest.from_mapping(body)
                if path == "/api/reaper/generations":
                    report = rt.slot_reaper.reclaim_generations(gc_req)
                else:
                    report = rt.gen_switcher.reclaim_generations(gc_req)
                self._send_json(HTTPStatus.OK, {"generation_reclaim": report.to_dict()})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except GenerationConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "expected_generation": exc.expected_generation,
                    "actual_generation": exc.actual_generation,
                    "actual_epoch": exc.actual_epoch,
                },
            )
        except GenerationNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
        except (KeyError, ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    db_path: str | Path,
    config_path: str | Path | None = None,
) -> ClinicSlotHTTPServer:
    """Create a configured ThreadingHTTPServer without starting serve_forever."""
    runtime = build_runtime(db_path=db_path, config_path=config_path)
    return ClinicSlotHTTPServer((host, port), runtime)


def main(argv: Sequence[str] | None = None) -> int:
    """Start the clinic slot index HTTP server."""
    parser = argparse.ArgumentParser(description="Clinic slot index HTTP diagnostic server")
    parser.add_argument("--host", default=os.environ.get("CLINIC_INDEX_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("CLINIC_INDEX_PORT", "8000")))
    parser.add_argument("--db", default=os.environ.get("CLINIC_INDEX_DB_PATH"))
    parser.add_argument("--config", default=os.environ.get("CLINIC_INDEX_CONFIG"))
    args = parser.parse_args(argv)

    cfg = load_shard_config(args.config)
    db_path = Path(args.db) if args.db else Path(cfg.default_db_path)
    server = create_http_server(args.host, args.port, db_path, args.config)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
