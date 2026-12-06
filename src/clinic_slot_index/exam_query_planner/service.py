"""Public facade service for active-generation clinic slot retrieval (M4)."""

from __future__ import annotations

from typing import Sequence

from clinic_slot_index.core.slot_wal_db import ClinicShardConfig, load_shard_config
from clinic_slot_index.device_shard_index.contracts import ShardSignature, ShardSnapshot
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService
from clinic_slot_index.exam_query_planner.contracts import (
    BatchQueryResponse,
    SlotQueryRequest,
    SlotQueryResponse,
)
from clinic_slot_index.exam_query_planner.ranker_engine import (
    collect_shard_candidates,
    rank_candidates_isolated,
)
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService


class ExamQueryPlannerService:
    """Executes single and batch invariant clinic slot queries against active WAL generation."""

    def __init__(
        self,
        shard_service: DeviceShardIndexService,
        gen_switcher: SlotGenerationSwitcherService,
        config: ClinicShardConfig | None = None,
    ) -> None:
        self.shard_service = shard_service
        self.gen_switcher = gen_switcher
        self.config = config or load_shard_config()

    def _select_target_shards(
        self,
        signatures: Sequence[ShardSignature],
        req: SlotQueryRequest,
    ) -> list[str]:
        """Prune shards using campus and modality predicates before reading postings."""
        selected: list[str] = []
        for sig in signatures:
            parts = sig.shard_key.split(":")
            shard_campus = parts[0] if len(parts) >= 1 else ""
            shard_modality = parts[1] if len(parts) >= 2 else ""
            if req.campus_id and shard_campus != req.campus_id:
                continue
            if req.modality and shard_modality != req.modality:
                continue
            selected.append(sig.shard_key)
        return sorted(selected)

    def _execute_on_generation(
        self,
        generation_id: str,
        pointer_epoch: int,
        all_signatures: Sequence[ShardSignature],
        req: SlotQueryRequest,
    ) -> SlotQueryResponse:
        """Run one isolated query against a pinned generation."""
        if not all_signatures:
            return SlotQueryResponse(
                query_id=req.query_id,
                generation_id=generation_id,
                pointer_epoch=pointer_epoch,
                scanned_shards=(),
                candidate_count=0,
                hits=(),
                empty_reason="ACTIVE_GENERATION_EMPTY",
                alternative_modality_count=0,
            )

        shard_keys = self._select_target_shards(all_signatures, req)
        snapshots: list[ShardSnapshot] = []
        for shard_key in shard_keys:
            snap = self.shard_service.fetch_shard_snapshot(generation_id, shard_key)
            if snap is not None:
                snapshots.append(snap)

        if not snapshots:
            return SlotQueryResponse(
                query_id=req.query_id,
                generation_id=generation_id,
                pointer_epoch=pointer_epoch,
                scanned_shards=tuple(shard_keys),
                candidate_count=0,
                hits=(),
                empty_reason="NO_ELIGIBLE_SHARDS",
                alternative_modality_count=0,
            )

        terms = self.shard_service.normalize_query_terms(req.exam_query)
        candidates, alt_count = collect_shard_candidates(snapshots, terms, req)
        hits, empty_reason = rank_candidates_isolated(
            candidates=candidates,
            weights=self.config.ranking_weights,
            req=req,
        )
        return SlotQueryResponse(
            query_id=req.query_id,
            generation_id=generation_id,
            pointer_epoch=pointer_epoch,
            scanned_shards=tuple(shard_keys),
            candidate_count=len(candidates),
            hits=hits,
            empty_reason=empty_reason,
            alternative_modality_count=alt_count,
        )

    def query_one(self, req: SlotQueryRequest) -> SlotQueryResponse:
        """Query the currently active WAL generation for a single patient request."""
        pointer = self.gen_switcher.get_active_pointer()
        signatures = self.shard_service.list_shard_signatures(pointer.generation_id)
        return self._execute_on_generation(
            generation_id=pointer.generation_id,
            pointer_epoch=pointer.pointer_epoch,
            all_signatures=signatures,
            req=req,
        )

    def query_batch(self, requests: Sequence[SlotQueryRequest]) -> BatchQueryResponse:
        """Execute a batch of queries pinned to one generation with strict batch invariance."""
        pointer = self.gen_switcher.get_active_pointer()
        signatures = self.shard_service.list_shard_signatures(pointer.generation_id)
        results = tuple(
            self._execute_on_generation(
                generation_id=pointer.generation_id,
                pointer_epoch=pointer.pointer_epoch,
                all_signatures=signatures,
                req=req,
            )
            for req in requests
        )
        return BatchQueryResponse(
            generation_id=pointer.generation_id,
            pointer_epoch=pointer.pointer_epoch,
            responses=results,
        )
