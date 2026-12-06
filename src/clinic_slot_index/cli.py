"""Command-line entrypoint for clinic exam slot indexing and outage rollback."""

from __future__ import annotations

import argparse
import dataclasses
import json
from pathlib import Path
import sys
import tempfile
from typing import Any, Sequence

from clinic_slot_index.clinic_ledger_audit.service import ClinicLedgerAuditService
from clinic_slot_index.core.slot_wal_db import (
    ClinicShardConfig,
    SlotWalDatabase,
    load_shard_config,
)
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService
from clinic_slot_index.exam_query_planner.contracts import SlotQueryRequest
from clinic_slot_index.exam_query_planner.service import ExamQueryPlannerService
from clinic_slot_index.outage_revoke_ctrl.contracts import OutageRevocationRequest
from clinic_slot_index.outage_revoke_ctrl.service import OutageRevokeControllerService
from clinic_slot_index.schedule_feed_parser.service import ScheduleFeedParserService
from clinic_slot_index.slot_gen_switcher.contracts import GenerationReclaimRequest
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService
from clinic_slot_index.stale_slot_reaper.contracts import ReaperRequest
from clinic_slot_index.stale_slot_reaper.service import StaleSlotReaperService

GC_COMMAND_NAMES = frozenset(
    {
        "gc-generations", "gc", "cleanup-generations", "reclaim-generations",
        "purge-generations", "cleanup", "reclaim", "gc-generation", "generation-gc",
        "prune-generations", "reap-generations",
    }
)


@dataclasses.dataclass
class ClinicIndexRuntime:
    """Wired service graph across M1..M7 backed by one SQLite WAL database."""

    db: SlotWalDatabase
    config: ClinicShardConfig
    feed_parser: ScheduleFeedParserService
    shard_index: DeviceShardIndexService
    gen_switcher: SlotGenerationSwitcherService
    query_planner: ExamQueryPlannerService
    outage_ctrl: OutageRevokeControllerService
    slot_reaper: StaleSlotReaperService
    ledger_audit: ClinicLedgerAuditService


def build_runtime(
    db_path: str | Path,
    config_path: str | Path | None = None,
) -> ClinicIndexRuntime:
    """Assemble all seven clinic slot indexing domain services."""
    cfg = load_shard_config(config_path)
    db = SlotWalDatabase(db_path)
    feed_parser = ScheduleFeedParserService(cfg)
    shard_index = DeviceShardIndexService(db, cfg)
    gen_switcher = SlotGenerationSwitcherService(db, shard_index)
    query_planner = ExamQueryPlannerService(shard_index, gen_switcher, cfg)
    outage_ctrl = OutageRevokeControllerService(db, shard_index, gen_switcher)
    slot_reaper = StaleSlotReaperService(db, shard_index, gen_switcher, cfg)
    ledger_audit = ClinicLedgerAuditService(db, gen_switcher)
    return ClinicIndexRuntime(
        db=db,
        config=cfg,
        feed_parser=feed_parser,
        shard_index=shard_index,
        gen_switcher=gen_switcher,
        query_planner=query_planner,
        outage_ctrl=outage_ctrl,
        slot_reaper=slot_reaper,
        ledger_audit=ledger_audit,
    )


def _sample_data_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


def publish_delta_feed(
    rt: ClinicIndexRuntime,
    payload: Any,
    expected_active_gen: str | None = None,
    actor: str = "cli-publisher",
) -> dict[str, Any]:
    """Validate a delta feed, merge onto the active baseline, and publish incrementally.

    The publish uses shard-level copy-on-write: shards untouched by the delta
    are inherited from the active generation instead of being rebuilt, so a
    single-campus adjustment only recompiles the affected campus/time-band
    shards. The returned ``shard_build`` block records rebuilt vs inherited
    shard keys for acceptance verification.
    """
    ptr = rt.gen_switcher.get_active_pointer()
    baseline = rt.shard_index.load_generation_slots(ptr.generation_id, include_inactive=True)
    existing_seq = {slot.slot_id: slot.event_seq for slot in baseline}
    validation = rt.feed_parser.validate_batch(
        payload,
        baseline_slots=baseline,
        existing_seq_by_slot=existing_seq,
    )
    merged = rt.feed_parser.merge_into_baseline(baseline, validation)
    changed_shard_keys = rt.shard_index.delta_changed_shard_keys(
        accepted_slots=validation.accepted_slots,
        deleted_slot_ids=validation.deleted_slot_ids,
        baseline_slots=baseline,
    )
    gen_rec, receipt = rt.gen_switcher.publish_generation(
        slots=merged,
        source_batch_id=payload.feed_batch_id,
        expected_active_gen=expected_active_gen,
        actor=actor,
        notes=f"Published incremental batch {payload.feed_batch_id}",
        incremental_shards=True,
        changed_shard_keys=changed_shard_keys,
    )
    summary = rt.gen_switcher.get_shard_build_summary(gen_rec.generation_id)
    return {
        "validation": validation.to_dict(),
        "generation": gen_rec.to_dict(),
        "receipt": receipt.to_dict(),
        "shard_build": summary.to_dict() if summary is not None else None,
    }


def build_gc_request_from_args(args: argparse.Namespace, *, dry_run: bool | None = None) -> GenerationReclaimRequest:
    """Translate CLI GC flags into a GenerationReclaimRequest using config defaults."""
    retain_newest = getattr(args, "retain_newest", None)
    if retain_newest is None:
        retain_newest = rt_config_default(args, "generation_retention_count", 1)
    retention_days = getattr(args, "retention_days", None)
    if retention_days is None:
        retention_days = rt_config_default(args, "generation_retention_days", None)
    pinned = tuple(getattr(args, "pin", None) or ())
    return GenerationReclaimRequest(
        retain_newest=int(retain_newest),
        retention_days=int(retention_days) if retention_days is not None else None,
        dry_run=bool(getattr(args, "dry_run", False) if dry_run is None else dry_run),
        actor=str(getattr(args, "actor", "cli-generation-gc") or "cli-generation-gc"),
        protected_generation_ids=pinned,
    )


def rt_config_default(args: argparse.Namespace, field: str, fallback: Any) -> Any:
    """Load the configured retention default for a CLI invocation (config may be set)."""
    try:
        cfg = load_shard_config(getattr(args, "config", None))
        return getattr(cfg, field, fallback)
    except Exception:
        return fallback


def run_demo_scenario(
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
    snapshot_out: str | Path | None = None,
) -> dict[str, Any]:
    """Execute end-to-end publish -> query -> outage revoke -> reap -> audit flow."""
    with tempfile.TemporaryDirectory(prefix="clinic-slot-demo-") as tmp_dir:
        resolved_db = Path(db_path) if db_path else Path(tmp_dir) / "demo_slots.db"
        resolved_snap = Path(snapshot_out) if snapshot_out else Path(tmp_dir) / "release_snapshot.json"
        rt = build_runtime(resolved_db, config_path)
        sample_dir = _sample_data_dir()

        payload = rt.feed_parser.load_batch_file(sample_dir / "clinic_shift_feed_normal.json")
        validation = rt.feed_parser.validate_batch(payload)
        gen_rec, switch_rec = rt.gen_switcher.publish_generation(
            slots=validation.accepted_slots,
            source_batch_id=payload.feed_batch_id,
            actor="cli-demo",
            notes="Initial morning clinic shift feed",
        )

        q_ct = SlotQueryRequest(
            query_id="demo-q-ct",
            exam_query="chest_ct low_dose",
            modality="CT",
            service_date="2026-06-15",
            top_k=5,
        )
        q_mri = SlotQueryRequest(
            query_id="demo-q-mri",
            exam_query="brain_mri 3t_high_res",
            modality="MRI",
            service_date="2026-06-15",
            top_k=5,
        )
        before_batch = rt.query_planner.query_batch([q_ct, q_mri])

        outage_raw = json.loads((sample_dir / "clinic_outage_notice.json").read_text(encoding="utf-8"))
        outage_req = OutageRevocationRequest.from_mapping(outage_raw)
        voucher = rt.outage_ctrl.revoke_device_outage(outage_req)

        after_mri = rt.query_planner.query_one(q_mri)

        reap_res = rt.slot_reaper.reap_and_compact(
            ReaperRequest(
                cutoff_date="2026-06-15",
                cutoff_minute=520,
                purge_tombstones=True,
                actor="cli-demo-reaper",
            )
        )
        audit_report = rt.ledger_audit.run_audit()
        snap_receipt = rt.ledger_audit.export_release_snapshot(resolved_snap)

        return {
            "scenario": "demo",
            "published_generation": gen_rec.to_dict(),
            "publish_receipt": switch_rec.to_dict(),
            "query_before_outage": before_batch.to_dict(),
            "outage_voucher": voucher.to_dict(),
            "mri_query_after_outage": after_mri.to_dict(),
            "reaper_result": reap_res.to_dict(),
            "audit_report": audit_report.to_dict(),
            "snapshot_receipt": snap_receipt.to_dict(),
        }


def run_degraded_scenario(
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Execute degraded/dirty feed quarantine, extreme-score stability, and empty-set guard."""
    with tempfile.TemporaryDirectory(prefix="clinic-slot-degraded-") as tmp_dir:
        resolved_db = Path(db_path) if db_path else Path(tmp_dir) / "degraded_slots.db"
        rt = build_runtime(resolved_db, config_path)
        sample_dir = _sample_data_dir()

        payload = rt.feed_parser.load_batch_file(sample_dir / "clinic_shift_feed_degraded.json")
        validation = rt.feed_parser.validate_batch(payload)
        gen_rec, switch_rec = rt.gen_switcher.publish_generation(
            slots=validation.accepted_slots,
            source_batch_id=payload.feed_batch_id,
            actor="cli-degraded",
            notes="Quarantined dirty delta batch",
        )

        extreme_query = SlotQueryRequest(
            query_id="degraded-q-extreme",
            exam_query="chest_ct",
            modality="CT",
            logit_scale=5000.0,
            logit_temperature=0.5,
            top_k=5,
        )
        empty_query = SlotQueryRequest(
            query_id="degraded-q-empty",
            exam_query="nonexistent_exam_protocol",
            campus_id="WEST",
            modality="ENDOSCOPY",
            top_k=5,
        )
        extreme_resp = rt.query_planner.query_one(extreme_query)
        empty_resp = rt.query_planner.query_one(empty_query)
        audit_report = rt.ledger_audit.run_audit()

        return {
            "scenario": "degraded",
            "feed_validation": validation.to_dict(),
            "published_generation": gen_rec.to_dict(),
            "publish_receipt": switch_rec.to_dict(),
            "extreme_logit_query": extreme_resp.to_dict(),
            "empty_set_query": empty_resp.to_dict(),
            "audit_report": audit_report.to_dict(),
        }


def build_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser with subcommands for all operational workflows."""
    parser = argparse.ArgumentParser(
        prog="clinic-slot-index",
        description="Multi-campus clinic exam slot shard index and outage rollback CLI",
    )
    parser.add_argument("--db", default=None, help="Path to SQLite WAL database file")
    parser.add_argument("--config", default=None, help="Path to clinic_shard_cfg.json")

    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full normal pipeline demo and print JSON")
    p_demo.add_argument("--snapshot-out", default=None, help="Optional snapshot export path")

    sub.add_parser("degraded", help="Run dirty/degraded feed validation and stability demo")

    p_pub = sub.add_parser("publish", help="Validate and publish a shift delta feed JSON file")
    p_pub.add_argument("--feed", required=True, help="Path to shift delta feed JSON file")
    p_pub.add_argument("--actor", default="cli-publisher", help="Operator identity")
    p_pub.add_argument("--expected-gen", default=None, help="Optional expected active generation")
    p_pub.add_argument(
        "--full-rebuild",
        action="store_true",
        help="Force full rebuild of every shard instead of campus-level incremental inheritance",
    )

    p_rev = sub.add_parser("revoke-device", help="Execute emergency device outage revocation")
    p_rev.add_argument("--ticket", required=True, help="Path to outage notice JSON file")

    p_q = sub.add_parser("query", help="Search active bookable exam slots")
    p_q.add_argument("--q", required=True, help="Exam search terms (e.g. 'chest_ct low_dose')")
    p_q.add_argument("--campus", default=None, help="Optional campus filter")
    p_q.add_argument("--modality", default=None, help="Optional modality filter")
    p_q.add_argument("--date", default=None, help="Optional service_date YYYY-MM-DD")
    p_q.add_argument("--top-k", type=int, default=5, help="Maximum hits to return")

    p_reap = sub.add_parser("reap", help="Reap expired slots and compact tombstoned shards")
    p_reap.add_argument("--cutoff-date", required=True, help="Cutoff YYYY-MM-DD")
    p_reap.add_argument("--cutoff-minute", type=int, required=True, help="Cutoff minute [0..1440]")
    p_reap.add_argument("--keep-tombstones", action="store_true", help="Retain tombstone rows")
    p_reap.add_argument(
        "--skip-generation-gc",
        action="store_true",
        help="Do not run the retired-generation reclamation pass after compaction",
    )
    p_reap.add_argument("--no-gc", action="store_true", dest="skip_generation_gc",
                        help="Alias for --skip-generation-gc")
    p_reap.add_argument("--retain-newest", "--retention-count", dest="retain_newest",
                        type=int, default=None,
                        help="Keep the newest N eligible retired generations (default from config)")
    p_reap.add_argument("--retention-days", "--older-than-days", dest="retention_days",
                        type=int, default=None,
                        help="Only reclaim generations older than N days")
    p_reap.add_argument("--gc-dry-run", action="store_true", help="Preview generation GC without deleting")
    p_reap.add_argument("--pin", action="append", default=None,
                        help="Generation id to protect from reclamation (repeatable)")

    p_gc = sub.add_parser(
        "gc-generations",
        aliases=[
            "gc", "cleanup-generations", "reclaim-generations", "purge-generations",
            "cleanup", "reclaim", "gc-generation", "generation-gc",
            "prune-generations", "reap-generations",
        ],
        help="Reclaim retired generations past retention while protecting rollback anchors",
    )
    p_gc.add_argument("--retain-newest", "--retention-count", "--keep", "--keep-generations",
                      dest="retain_newest", type=int, default=None,
                      help="Keep the newest N eligible retired generations (default: config retention count)")
    p_gc.add_argument("--retention-days", "--older-than-days", "--max-age-days",
                      dest="retention_days", type=int, default=None,
                      help="Only reclaim generations older than N days")
    p_gc.add_argument("--dry-run", action="store_true", help="Show the reclamation plan without deleting")
    p_gc.add_argument("--pin", action="append", default=None,
                     help="Generation id to protect from reclamation (repeatable)")
    p_gc.add_argument("--actor", default="cli-generation-gc", help="Operator identity")

    p_audit = sub.add_parser("audit", help="Run conservation ledger audit and optional export")
    p_audit.add_argument("--export", default=None, help="Optional atomic JSON snapshot path")

    p_list = sub.add_parser("list-generations", aliases=["generations"],
                            help="List all generations with status and lineage parent")

    return parser


def _resolve_persistent_db(args: argparse.Namespace) -> Path:
    if args.db:
        return Path(args.db)
    cfg = load_shard_config(args.config)
    return Path(cfg.default_db_path)


def dispatch_cli(argv: Sequence[str] | None = None) -> dict[str, Any]:
    """Parse CLI arguments, execute the selected command, and return JSON payload."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        return run_demo_scenario(
            db_path=args.db,
            config_path=args.config,
            snapshot_out=args.snapshot_out,
        )
    if args.command == "degraded":
        return run_degraded_scenario(db_path=args.db, config_path=args.config)

    rt = build_runtime(_resolve_persistent_db(args), args.config)

    if args.command == "publish":
        payload = rt.feed_parser.load_batch_file(args.feed)
        if getattr(args, "full_rebuild", False):
            # Explicit legacy full-rebuild path: merge onto baseline but rebuild
            # every shard instead of inheriting unchanged campuses.
            ptr = rt.gen_switcher.get_active_pointer()
            baseline = rt.shard_index.load_generation_slots(ptr.generation_id, include_inactive=True)
            existing_seq = {slot.slot_id: slot.event_seq for slot in baseline}
            validation = rt.feed_parser.validate_batch(
                payload,
                baseline_slots=baseline,
                existing_seq_by_slot=existing_seq,
            )
            merged = rt.feed_parser.merge_into_baseline(baseline, validation)
            gen_rec, receipt = rt.gen_switcher.publish_generation(
                slots=merged,
                source_batch_id=payload.feed_batch_id,
                expected_active_gen=args.expected_gen,
                actor=args.actor,
                notes=f"Published incremental batch {payload.feed_batch_id} (full shard rebuild)",
            )
            summary = rt.gen_switcher.get_shard_build_summary(gen_rec.generation_id)
            return {
                "validation": validation.to_dict(),
                "generation": gen_rec.to_dict(),
                "receipt": receipt.to_dict(),
                "shard_build": summary.to_dict() if summary is not None else None,
            }
        return publish_delta_feed(
            rt,
            payload,
            expected_active_gen=args.expected_gen,
            actor=args.actor,
        )

    if args.command == "revoke-device":
        raw = json.loads(Path(args.ticket).read_text(encoding="utf-8"))
        req = OutageRevocationRequest.from_mapping(raw)
        voucher = rt.outage_ctrl.revoke_device_outage(req)
        return voucher.to_dict()

    if args.command == "query":
        req = SlotQueryRequest(
            query_id="cli-query",
            exam_query=args.q,
            campus_id=args.campus.upper() if args.campus else None,
            modality=args.modality.upper() if args.modality else None,
            service_date=args.date,
            top_k=args.top_k,
        )
        return rt.query_planner.query_one(req).to_dict()

    if args.command == "reap":
        req = ReaperRequest(
            cutoff_date=args.cutoff_date,
            cutoff_minute=args.cutoff_minute,
            purge_tombstones=not args.keep_tombstones,
        )
        result = rt.slot_reaper.reap_and_compact(req).to_dict()
        if not args.skip_generation_gc:
            gc_req = build_gc_request_from_args(args, dry_run=args.gc_dry_run)
            gc_report = rt.slot_reaper.reclaim_generations(gc_req)
            result["generation_reclaim"] = gc_report.to_dict()
        return result

    if args.command in GC_COMMAND_NAMES:
        gc_req = build_gc_request_from_args(args)
        report = rt.slot_reaper.reclaim_generations(gc_req)
        return {"generation_reclaim": report.to_dict()}

    if args.command in ("list-generations", "generations"):
        pointer = rt.gen_switcher.get_active_pointer()
        generations = rt.gen_switcher.list_generations()
        return {
            "active_generation_id": pointer.generation_id,
            "pointer_epoch": pointer.pointer_epoch,
            "generations": [record.to_dict() for record in generations],
        }

    if args.command == "audit":
        report = rt.ledger_audit.run_audit()
        result: dict[str, Any] = {"audit_report": report.to_dict()}
        if args.export:
            result["snapshot_receipt"] = rt.ledger_audit.export_release_snapshot(args.export).to_dict()
        return result

    raise ValueError(f"Unsupported command: {args.command}")


def main(argv: Sequence[str] | None = None) -> int:
    """Main CLI entrypoint writing JSON output to stdout."""
    result = dispatch_cli(argv)
    sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
