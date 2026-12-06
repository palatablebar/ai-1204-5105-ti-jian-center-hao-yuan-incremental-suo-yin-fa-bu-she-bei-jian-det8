"""Public facade service for stale slot reaping and shard compaction (M6)."""

from __future__ import annotations

from clinic_slot_index.core.slot_wal_db import (
    ClinicShardConfig,
    SlotWalDatabase,
    load_shard_config,
)
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService
from clinic_slot_index.slot_gen_switcher.contracts import (
    GenerationReclaimReport,
    GenerationReclaimRequest,
)
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService
from clinic_slot_index.stale_slot_reaper.contracts import (
    CompactionPlan,
    ReaperRequest,
    ReaperResult,
)
from clinic_slot_index.stale_slot_reaper.reaper_engine import (
    build_compaction_plan,
    validate_reaper_request,
)


class StaleSlotReaperService:
    """Reaps expired clinic time slots and compacts tombstoned device shards."""

    def __init__(
        self,
        db: SlotWalDatabase,
        shard_service: DeviceShardIndexService,
        gen_switcher: SlotGenerationSwitcherService,
        config: ClinicShardConfig | None = None,
    ) -> None:
        self.db = db
        self.shard_service = shard_service
        self.gen_switcher = gen_switcher
        self.config = config or load_shard_config()

    def dry_run_scan(self, req: ReaperRequest) -> CompactionPlan:
        """Inspect expired and tombstoned slots on active generation without writing."""
        validate_reaper_request(req)
        pointer = self.gen_switcher.get_active_pointer()
        slots = self.shard_service.load_generation_slots(
            pointer.generation_id,
            include_inactive=True,
        )
        plan, _, _ = build_compaction_plan(
            source_generation_id=pointer.generation_id,
            slots=slots,
            req=req,
            config=self.config,
        )
        return plan

    def reap_and_compact(self, req: ReaperRequest) -> ReaperResult:
        """Prune expired slots / tombstones and CAS-publish compacted shards."""
        validate_reaper_request(req)
        pointer = self.gen_switcher.get_active_pointer()
        source_gen = pointer.generation_id
        sigs_before = self.shard_service.list_shard_signatures(source_gen)
        shard_count_before = len(sigs_before)
        posting_count_before = sum(sig.posting_count for sig in sigs_before)

        slots = self.shard_service.load_generation_slots(source_gen, include_inactive=True)
        plan, next_slots, purged_count = build_compaction_plan(
            source_generation_id=source_gen,
            slots=slots,
            req=req,
            config=self.config,
        )

        needs_write = bool(plan.newly_expired_ids) or (
            req.purge_tombstones and bool(plan.existing_tombstone_ids)
        )
        if not needs_write:
            return ReaperResult(
                source_generation_id=source_gen,
                target_generation_id=source_gen,
                compacted=False,
                purge_tombstones=req.purge_tombstones,
                surviving_active_count=len(plan.surviving_active_ids),
                expired_reaped_count=0,
                tombstones_purged_count=0,
                reaped_slot_ids=(),
                shard_count_before=shard_count_before,
                shard_count_after=shard_count_before,
                posting_count_before=posting_count_before,
                posting_count_after=posting_count_before,
            )

        expected_gen = req.expected_active_gen or source_gen
        _, receipt = self.gen_switcher.publish_generation(
            slots=next_slots,
            source_batch_id=f"reap-{req.cutoff_date}-{req.cutoff_minute:04d}",
            expected_active_gen=expected_gen,
            expected_epoch=pointer.pointer_epoch if req.expected_active_gen is None else None,
            actor=req.actor,
            notes=(
                f"Compact shards at {req.cutoff_date} {req.cutoff_minute}m "
                f"(purge_tombstones={req.purge_tombstones})"
            ),
            reaped_extra_count=purged_count,
        )
        target_gen = receipt.active_generation_id
        sigs_after = self.shard_service.list_shard_signatures(target_gen)
        reaped_ids = tuple(sorted(set(plan.newly_expired_ids) | (
            set(plan.existing_tombstone_ids) if req.purge_tombstones else set()
        )))
        return ReaperResult(
            source_generation_id=source_gen,
            target_generation_id=target_gen,
            compacted=True,
            purge_tombstones=req.purge_tombstones,
            surviving_active_count=len(plan.surviving_active_ids),
            expired_reaped_count=len(plan.newly_expired_ids),
            tombstones_purged_count=len(plan.existing_tombstone_ids) if req.purge_tombstones else 0,
            reaped_slot_ids=reaped_ids,
            shard_count_before=shard_count_before,
            shard_count_after=len(sigs_after),
            posting_count_before=posting_count_before,
            posting_count_after=sum(sig.posting_count for sig in sigs_after),
        )

    def reclaim_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Reclaim retired generations past retention via the M3 state machine.

        This is the cleanup-subsystem entry for generation GC; the safety
        policy (active pointer + rollback ancestor chain + voucher anchors)
        lives in ``SlotGenerationSwitcherService``.
        """
        return self.gen_switcher.reclaim_generations(request)

    def dry_run_generation_reclaim(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Preview generation reclamation without deleting anything."""
        return self.gen_switcher.build_reclamation_report(request)

    def reap_generations(
        self,
        request: GenerationReclaimRequest | None = None,
    ) -> GenerationReclaimReport:
        """Alias for :meth:`reclaim_generations`."""
        return self.reclaim_generations(request)

    def gc_generations(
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
