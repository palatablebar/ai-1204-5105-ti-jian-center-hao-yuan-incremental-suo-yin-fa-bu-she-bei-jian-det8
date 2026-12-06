"""M1 schedule_feed_parser: clinic device shift feed validation and interval guards."""

from clinic_slot_index.schedule_feed_parser.contracts import (
    FeedBatchPayload,
    FeedValidationResult,
    NormalizedSlotRecord,
    RawSlotDeltaEvent,
    RejectedFeedRecord,
    SlotOperation,
    SlotStatus,
)
from clinic_slot_index.schedule_feed_parser.service import ScheduleFeedParserService

__all__ = [
    "FeedBatchPayload",
    "FeedValidationResult",
    "NormalizedSlotRecord",
    "RawSlotDeltaEvent",
    "RejectedFeedRecord",
    "ScheduleFeedParserService",
    "SlotOperation",
    "SlotStatus",
]
