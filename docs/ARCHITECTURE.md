# 架构与核心设计 · 体检中心号源增量索引发布与设备检修撤号回滚

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 排班增量流校验与时段拦截 | 排班增量流校验与时段拦截；半开时段 `[start, end)` 重叠拦截、按 `event_seq` 乱序去重合并、脏数据隔离 | `src/clinic_slot_index/schedule_feed_parser/contracts.py` `src/clinic_slot_index/schedule_feed_parser/interval_validator.py` `src/clinic_slot_index/schedule_feed_parser/service.py` | `tests/test_schedule_feed_parser.py` |
| 仪器分片倒排索引与签名缓存 | 仪器分片倒排索引与签名缓存；按院区/模态/时段带构建 BM25 倒排分片，以 SHA-256 分片签名驱动缓存失效 | `src/clinic_slot_index/device_shard_index/contracts.py` `src/clinic_slot_index/device_shard_index/shard_builder.py` `src/clinic_slot_index/device_shard_index/service.py` | `tests/test_device_shard_index.py` |
| WAL 世代指针乐观锁切换 | WAL 世代指针乐观锁切换；SQLite WAL 世代状态管理、CAS 乐观锁指针原子切换与历史世代回退 | `src/clinic_slot_index/slot_gen_switcher/contracts.py` `src/clinic_slot_index/slot_gen_switcher/generation_engine.py` `src/clinic_slot_index/slot_gen_switcher/service.py` | `tests/test_slot_gen_switcher.py` |
| 多路检索规划与数值稳定重排 | 多路检索规划与数值稳定重排；活跃世代检索、Log-Sum-Exp 稳定融合、空集退化、异构通道归一与批不变检索 | `src/clinic_slot_index/exam_query_planner/contracts.py` `src/clinic_slot_index/exam_query_planner/ranker_engine.py` `src/clinic_slot_index/exam_query_planner/service.py` | `tests/test_exam_query_planner.py` |
| 设备检修紧急撤号与回滚控制 | 设备检修紧急撤号与回滚控制；仪器突发故障定点撤号或回退至洁净世代，签发防重放 SHA-256 撤号凭单 | `src/clinic_slot_index/outage_revoke_ctrl/contracts.py` `src/clinic_slot_index/outage_revoke_ctrl/revoke_controller.py` `src/clinic_slot_index/outage_revoke_ctrl/service.py` | `tests/test_outage_revoke_ctrl.py` |
| 失效墓碑清理与分片压缩 | 失效墓碑清理与分片压缩；过期半开时段摘除、撤号墓碑物理清理与分片倒排压缩发布 | `src/clinic_slot_index/stale_slot_reaper/contracts.py` `src/clinic_slot_index/stale_slot_reaper/reaper_engine.py` `src/clinic_slot_index/stale_slot_reaper/service.py` | `tests/test_stale_slot_reaper.py` |
| 号源守恒台账与原子快照导出 | 号源守恒台账与原子快照导出；幽灵倒排检出、活跃时段重叠复验、血缘链重放校验与原子 JSON 快照导出 | `src/clinic_slot_index/clinic_ledger_audit/contracts.py` `src/clinic_slot_index/clinic_ledger_audit/ledger_auditor.py` `src/clinic_slot_index/clinic_ledger_audit/service.py` | `tests/test_clinic_ledger_audit.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 半开时段 `[start_min, end_min)` 边界：相邻号源 `[480, 510)` 与 `[510, 540)` 不冲突，重叠或零长时段必须拦截 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:25`, `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:269` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_adjacent_half_open_windows_do_not_conflict`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_overlapping_and_zero_length_intervals_rejected` |
| INV-02 | 增量事件乱序、重复或滞后到达：按 `event_seq` 单调收敛，同序号下 `DELETE > UPDATE > UPSERT` 幂等裁决 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:79` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_out_of_order_and_equal_seq_delete_tiebreak`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_stale_event_below_baseline_seq_is_superseded` |
| INV-03 | 并发发布或回滚写覆盖：SQLite `BEGIN IMMEDIATE` 内校验 `(generation_id, pointer_epoch)` 乐观锁 CAS，防止 ABA 覆盖 | `src/clinic_slot_index/slot_gen_switcher/generation_engine.py:144`, `src/clinic_slot_index/slot_gen_switcher/service.py:128` | `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_cas_writer_blocked_by_optimistic_lock`, `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_epoch_cas_blocked_even_on_same_generation` |
| INV-04 | 极端融合 Logit 导致指数溢出或 NaN：采用最大值平移的 `stable_logsumexp` 与稳定 Softmax 计算概率 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:21`, `src/clinic_slot_index/exam_query_planner/ranker_engine.py:36` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_extreme_logits_do_not_overflow_or_produce_nan` |
| INV-05 | 过滤后无号源或空索引查询触发空序列异常：返回结构化空结果与 `empty_reason` 及同模态备选计数 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:133`, `src/clinic_slot_index/exam_query_planner/service.py:60` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_filter_result_returns_graceful_response`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_genesis_generation_handled_safely` |
| INV-06 | 多路检索异构量纲（BM25 / 紧急度 / 负载亲和 / 路程惩罚）：每路独立做带零跨度保护的 `[0, 1]` 归一化，避免高量级通道淹没相关性 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:54` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_heterogeneous_channel_scale_normalization_preserves_bm25`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_zero_span_channel_normalizes_without_division_by_zero` |
| INV-07 | 批检索结果漂移：批量检索逐条隔离归一化与打分，确保 `query_batch` 与 `query_one` 在任意顺序下输出完全一致 | `src/clinic_slot_index/exam_query_planner/service.py:122` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_batch_invariance_matches_single_query_exactly` |
| INV-08 | 分片缓存陈旧命中返回已撤号槽位：每次读取对照 SQLite WAL 实时的 `shard_digest`，签名漂移即刻驱逐缓存并重载 | `src/clinic_slot_index/device_shard_index/shard_builder.py:165`, `src/clinic_slot_index/device_shard_index/service.py:228` | `tests/test_device_shard_index.py::TestDeviceShardIndex::test_stale_cache_auto_invalidates_when_wal_digest_changes`, `tests/test_device_shard_index.py::TestDeviceShardIndex::test_explicit_generation_invalidation_clears_cached_shards` |
