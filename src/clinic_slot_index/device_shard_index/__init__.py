"""M2 device_shard_index: modality shard inverted index and signature-guarded cache."""

from clinic_slot_index.device_shard_index.contracts import (
    ShardBuildSummary,
    ShardCacheStats,
    ShardPostingEntry,
    ShardSignature,
    ShardSnapshot,
)
from clinic_slot_index.device_shard_index.service import DeviceShardIndexService

__all__ = [
    "DeviceShardIndexService",
    "ShardBuildSummary",
    "ShardCacheStats",
    "ShardPostingEntry",
    "ShardSignature",
    "ShardSnapshot",
]
