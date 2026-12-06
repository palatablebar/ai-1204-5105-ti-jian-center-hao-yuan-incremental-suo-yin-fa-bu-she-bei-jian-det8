"""M6 stale_slot_reaper: expired slot removal, tombstone cleanup, and shard compaction."""

from clinic_slot_index.stale_slot_reaper.contracts import (
    CompactionPlan,
    ReaperRequest,
    ReaperResult,
)
from clinic_slot_index.stale_slot_reaper.service import StaleSlotReaperService

__all__ = [
    "CompactionPlan",
    "ReaperRequest",
    "ReaperResult",
    "StaleSlotReaperService",
]
