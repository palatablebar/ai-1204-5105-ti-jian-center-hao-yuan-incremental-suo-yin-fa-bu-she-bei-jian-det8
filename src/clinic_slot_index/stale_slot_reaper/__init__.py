"""M6 stale_slot_reaper: expired slot removal, tombstone cleanup, shard compaction, and generation GC."""

from clinic_slot_index.slot_gen_switcher.contracts import (
    GenerationReclaimReport,
    GenerationReclaimRequest,
)
from clinic_slot_index.stale_slot_reaper.contracts import (
    CompactionPlan,
    ReaperRequest,
    ReaperResult,
)
from clinic_slot_index.stale_slot_reaper.service import StaleSlotReaperService

__all__ = [
    "CompactionPlan",
    "GenerationReclaimReport",
    "GenerationReclaimRequest",
    "ReaperRequest",
    "ReaperResult",
    "StaleSlotReaperService",
]
