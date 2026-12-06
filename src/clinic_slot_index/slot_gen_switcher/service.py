"""Public facade service for SQLite WAL generation staging, CAS switching, and rollback (M3)."""

from __future__ import annotations

from typing import Iterable

from clinic_slot_index.core.slot_wal_db import SlotWalDatabase, utc_now_iso
from clinic_slot_index.device_shard_index.contracts import ShardBuildSummary
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService
from clinic_slot_index.schedule_feed_parser.contracts import NormalizedSlotRecord
from clinic_slot_index.slot_gen_switcher.contracts import (
    ActiveGenerationPointer,
    GenerationReclaimRequest,
    GenerationReclaimReport,
    GenerationNotFoundError,
    GenerationRecord,
    GenerationStatus,
    GenerationSwitchReceipt,
)
from clinic_slot_index.slot_gen_switcher.generation_engine import (
    allocate_next_generation_id,
    count_slot_states,
    execute_cas_pointer_switch,
    insert_staged_generation_row,
    row_to_generation,
    row_to_pointer,
)
from clinic_slot_index.slot_gen_switcher.generation_reclaim_engine import (
    build_reclamation_plan,
    execute_reclamation,
)


class SlotGenerationSwitcherService:
    """Manages immutable slot index generations and optimistic-lock active pointer swaps."""

    def __init__(
        self,
        db: SlotWalDatabase,
        shard_service: DeviceShardIndexService,
    ) -> None:
        self.db = db
        self.shard_service = shard_service
        # Shard build summary per staged generation, exposing full rebuild vs
        # incremental shard inheritance to the publish entry points.
        self._shard_summaries: dict[str, ShardBuildSummary] = {}

    def get_active_pointer(self) -> ActiveGenerationPointer:
        """Read the current active generation pointer and epoch from SQLite WAL."""
        with self.db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM active_pointer WHERE singleton_id = 1"
            ).fetchone()
            if row is None:
                raise RuntimeError("WAL active_pointer not initialized")
            return row_to_pointer(row)

    def get_generation(self, generation_id: str) -> GenerationRecord:
        """Fetch metadata for a specific generation."""
        with self.db.read_conn() as conn:
            row = conn.execute(
                "SELECT * FROM index_generations WHERE generation_id = ?",
                (generation_id,),
            ).fetchone()
            if row is None:
                raise GenerationNotFoundError(f"Generation {generation_id!r} not found")
            return row_to_generation(row)

    def list_generations(self) -> tuple[GenerationRecord, ...]:
        """List all generations in chronological order."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM index_generations ORDER BY generation_id ASC"
            ).fetchall()
        return tuple(row_to_generation(row) for row in rows)

    def get_shard_build_summary(self, generation_id: str) -> ShardBuildSummary | None:
        """Return the shard build classification recorded when a generation was staged."""
        return self._shard_summaries.get(generation_id)

    def stage_generation(
        self,
        slots: Iterable[NormalizedSlotRecord],
        source_batch_id: str,
        parent_gen_id: str | None = None,
        notes: str = "",
        reaped_extra_count: int = 0,
        incremental_shards: bool = False,
        changed_shard_keys: Iterable[str] | None = None,
    ) -> GenerationRecord:
        """Build shards and persist a new STAGING generation without moving active pointer.

        When ``incremental_shards`` is True the writer rebuilds only the shards
        named in ``changed_shard_keys`` (plus any shard whose content actually
        drifted from the parent) and inherits the remaining shard artifacts
        verbatim from the resolved parent generation.
        """
        slot_list = list(slots)
        total, active, revoked, reaped = count_slot_states(slot_list)
        reaped_total = reaped + max(0, reaped_extra_count)
        with self.db.write_tx() as conn:
            resolved_parent = parent_gen_id
            if resolved_parent is None:
                ptr = conn.execute(
                    "SELECT generation_id FROM active_pointer WHERE singleton_id = 1"
                ).fetchone()
                resolved_parent = ptr["generation_id"] if ptr else None
            generation_id = allocate_next_generation_id(conn)
            if incremental_shards and resolved_parent is not None:
                summary = self.shard_service.write_generation_shards_incremental(
                    conn=conn,
                    generation_id=generation_id,
                    base_generation_id=resolved_parent,
                    slots=slot_list,
                    changed_shard_keys=changed_shard_keys,
                )
            else:
                summary = self.shard_service.write_generation_shards(
                    conn=conn,
                    generation_id=generation_id,
                    slots=slot_list,
                )
            self._shard_summaries[generation_id] = summary
            record = insert_staged_generation_row(
                conn=conn,
                generation_id=generation_id,
                parent_gen_id=resolved_parent,
                source_batch_id=source_batch_id,
                summary=summary,
                total_count=total,
                active_count=active,
                revoked_count=revoked,
                reaped_count=reaped_total,
                notes=notes,
            )
            self.db.record_audit_event(
                conn=conn,
                generation_id=generation_id,
                event_type="STAGE_GENERATION",
                actor="slot-gen-switcher",
                payload={
                    "parent_gen_id": resolved_parent,
                    "source_batch_id": source_batch_id,
                    "slot_count": total,
                    "active_slot_count": active,
                    "revoked_slot_count": revoked,
                    "reaped_slot_count": reaped_total,
                    "incremental_shards": bool(incremental_shards and resolved_parent),
                    "rebuilt_shards": list(summary.rebuilt_shard_keys),
                    "inherited_shards": list(summary.inherited_shard_keys),
                },
            )
            return record

    def switch_active_generation(
        self,
        target_generation_id: str,
        expected_active_gen: str,
        actor: str = "index-publisher",
        expected_epoch: int | None = None,
        notes: str = "",
    ) -> GenerationSwitchReceipt:
        """Promote a staged generation to ACTIVE using optimistic CAS."""
        with self.db.write_tx() as conn:
            receipt = execute_cas_pointer_switch(
                db=self.db,
                conn=conn,
                target_generation_id=target_generation_id,
                expected_active_gen=expected_active_gen,
                expected_epoch=expected_epoch,
                actor=actor,
                operation="PROMOTE_GENERATION",
                previous_new_status=GenerationStatus.SUPERSEDED,
                notes=notes,
            )
        self.shard_service.invalidate_generation_cache(receipt.previous_generation_id)
        self.shard_service.invalidate_generation_cache(receipt.active_generation_id)
        return receipt

    def rollback_to_generation(
        self,
        target_generation_id: str,
        expected_active_gen: str,
        actor: str = "outage-operator",
        expected_epoch: int | None = None,
        reason: str = "manual-rollback",
    ) -> GenerationSwitchReceipt:
        """Revert active pointer to a historical generation via CAS and invalidate caches."""
        with self.db.write_tx() as conn:
            receipt = execute_cas_pointer_switch(
                db=self.db,
                conn=conn,
                target_generation_id=target_generation_id,
                expected_active_gen=expected_active_gen,
                expected_epoch=expected_epoch,
                actor=actor,
                operation="ROLLBACK_GENERATION",
                previous_new_status=GenerationStatus.ROLLED_BACK,
                notes=reason,
            )
        self.shard_service.invalidate_generation_cache(receipt.previous_generation_id)
        self.shard_service.invalidate_generation_cache(receipt.active_generation_id)
        return receipt

    def publish_generation(
        self,
        slots: Iterable[NormalizedSlotRecord],
        source_batch_id: str,
        expected_active_gen: str | None = None,
        expected_epoch: int | None = None,
        actor: str = "index-publisher",
        notes: str = "",
        reaped_extra_count: int = 0,
        incremental_shards: bool = False,
        changed_shard_keys: Iterable[str] | None = None,
    ) -> tuple[GenerationRecord, GenerationSwitchReceipt]:
        """Stage a new generation and atomically promote it via optimistic CAS."""
        ptr = self.get_active_pointer()
        exp_gen = expected_active_gen if expected_active_gen is not None else ptr.generation_id
        exp_epoch = expected_epoch if expected_epoch is not None else ptr.pointer_epoch
        staged = self.stage_generation(
            slots=slots,
            source_batch_id=source_batch_id,
            parent_gen_id=exp_gen,
            notes=notes,
            reaped_extra_count=reaped_extra_count,
            incremental_shards=incremental_shards,
            changed_shard_keys=changed_shard_keys,
        )
        receipt = self.switch_active_generation(
            target_generation_id=staged.generation_id,
            expected_active_gen=exp_gen,
            expected_epoch=exp_epoch,
            actor=actor,
            notes=notes,
        )
        active_record = self.get_generation(staged.generation_id)
        return active_record, receipt

    def build_reclamation_report(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Compute the generation reclamation plan without writing (dry-run)."""
        req = request or self._default_reclaim_request()
        with self.db.read_conn() as conn:
            plan = build_reclamation_plan(
                conn,
                req,
                protect_vouchers=self.shard_service.config.protect_voucher_generations,
            )
        return self._report_from_plan(plan, req, dry_run=True)

    def reclaim_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Reclaim retired generations past retention while preserving rollback anchors.

        The active pointer, the full ancestor chain of the active generation,
        and operator-pinned ids are never deleted; generations referenced by
        outage vouchers are additionally protected when
        ``config.protect_voucher_generations`` is enabled. The plan and
        deletions commit in one ``BEGIN IMMEDIATE`` transaction; cache entries
        for reclaimed generations are evicted.
        """
        req = request or self._default_reclaim_request()
        with self.db.write_tx() as conn:
            plan = build_reclamation_plan(
                conn,
                req,
                protect_vouchers=self.shard_service.config.protect_voucher_generations,
            )
            if req.dry_run:
                report = self._report_from_plan(plan, req, dry_run=True)
            else:
                execute_reclamation(self.db, conn, plan, req.actor)
                report = self._report_from_plan(plan, req, dry_run=False)

        if not req.dry_run:
            for generation_id in plan.reclaimed_ids:
                self.shard_service.invalidate_generation_cache(generation_id)
                self._shard_summaries.pop(generation_id, None)
            self._checkpoint_wal()
        return report

    #: Convenience alias matching CLI/HTTP vocabulary.
    def gc_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def cleanup_retired_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def gc_old_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def cleanup_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def purge_retired_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def _default_reclaim_request(self) -> GenerationReclaimRequest:
        config = self.shard_service.config
        return GenerationReclaimRequest(
            retain_newest=int(config.generation_retention_count),
            retention_days=config.generation_retention_days,
            dry_run=False,
            actor="generation-gc",
        )

    @staticmethod
    def _report_from_plan(
        plan: object,
        request: GenerationReclaimRequest,
        *,
        dry_run: bool,
    ) -> GenerationReclaimReport:
        return GenerationReclaimReport(
            dry_run=dry_run,
            active_generation_id=plan.active_generation_id,
            scanned_generation_count=plan.scanned_generation_count,
            protected_generation_ids=plan.protected_ids,
            retained_generation_ids=plan.retained_ids,
            reclaimed_generation_ids=plan.reclaimed_ids,
            skipped_generation_ids=plan.skipped_ids,
            deleted_slot_records=int(plan.projected_counts["slot_records"]),
            deleted_shard_postings=int(plan.projected_counts["shard_postings"]),
            deleted_shard_signatures=int(plan.projected_counts["shard_signatures"]),
            retain_newest=request.retain_newest,
            retention_days=request.retention_days,
            actor=request.actor,
            reclaimed_at=utc_now_iso(),
        )

    def _checkpoint_wal(self) -> None:
        """Best-effort WAL truncation after bulk deletion; never fails the reclaim."""
        try:
            with self.db.read_conn() as conn:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        except Exception:
            pass
