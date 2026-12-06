"""M3 slot_gen_switcher: SQLite WAL generation pointer CAS switcher and rollback."""

from clinic_slot_index.slot_gen_switcher.contracts import (
    ActiveGenerationPointer,
    GenerationConflictError,
    GenerationNotFoundError,
    GenerationReclaimReport,
    GenerationReclaimRequest,
    GenerationRecord,
    GenerationStatus,
    GenerationSwitchReceipt,
)
from clinic_slot_index.slot_gen_switcher.service import SlotGenerationSwitcherService

__all__ = [
    "ActiveGenerationPointer",
    "GenerationConflictError",
    "GenerationNotFoundError",
    "GenerationReclaimReport",
    "GenerationReclaimRequest",
    "GenerationRecord",
    "GenerationStatus",
    "GenerationSwitchReceipt",
    "SlotGenerationSwitcherService",
]
