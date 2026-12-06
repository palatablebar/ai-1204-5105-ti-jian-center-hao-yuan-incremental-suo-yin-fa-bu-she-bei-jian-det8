# 系统设计文档 · 体检中心号源增量索引发布与设备检修撤号回滚（`clinic_slot_index`）

## 1. 系统定位与架构概览

- 项目名称：体检中心号源增量索引发布与设备检修撤号回滚
- 领域方向：AI/ML - 搜索与推荐
- 运行形态：纯后端（CLI + 标准库 HTTP API，Python 3.11 零第三方依赖）
- 规模档位：精简（compact）
- 核心业务对象：多院区体检中心仪器排班号源增量流与时段分片索引 → 一致性可约号源发布快照与设备检修撤号回滚单
- **业务对象与输出**：对象：多院区体检中心仪器排班号源增量流与时段分片索引；结果：一致性可约号源发布快照与设备检修撤号回滚单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 排班增量流校验与时段拦截 | 半开时段 `[start, end)` 重叠拦截、按 `event_seq` 乱序去重合并、脏数据隔离 | 模块门面 `service.py` | `src/clinic_slot_index/schedule_feed_parser/contracts.py`, `src/clinic_slot_index/schedule_feed_parser/interval_validator.py`, `src/clinic_slot_index/schedule_feed_parser/service.py` | `tests/test_schedule_feed_parser.py` |
| 仪器分片倒排索引与签名缓存 | 按院区/模态/时段带构建 BM25 倒排分片，以 SHA-256 分片签名驱动缓存失效 | 模块门面 `service.py` | `src/clinic_slot_index/device_shard_index/contracts.py`, `src/clinic_slot_index/device_shard_index/shard_builder.py`, `src/clinic_slot_index/device_shard_index/service.py` | `tests/test_device_shard_index.py` |
| WAL 世代指针乐观锁切换 | SQLite WAL 世代状态管理、CAS 乐观锁指针原子切换与历史世代回退 | 模块门面 `service.py` | `src/clinic_slot_index/slot_gen_switcher/contracts.py`, `src/clinic_slot_index/slot_gen_switcher/generation_engine.py`, `src/clinic_slot_index/slot_gen_switcher/service.py` | `tests/test_slot_gen_switcher.py` |
| 多路检索规划与数值稳定重排 | 活跃世代检索、Log-Sum-Exp 稳定融合、空集退化、异构通道归一与批不变检索 | 模块门面 `service.py` | `src/clinic_slot_index/exam_query_planner/contracts.py`, `src/clinic_slot_index/exam_query_planner/ranker_engine.py`, `src/clinic_slot_index/exam_query_planner/service.py` | `tests/test_exam_query_planner.py` |
| 设备检修紧急撤号与回滚控制 | 仪器突发故障定点撤号或回退至洁净世代，签发防重放 SHA-256 撤号凭单 | 模块门面 `service.py` | `src/clinic_slot_index/outage_revoke_ctrl/contracts.py`, `src/clinic_slot_index/outage_revoke_ctrl/revoke_controller.py`, `src/clinic_slot_index/outage_revoke_ctrl/service.py` | `tests/test_outage_revoke_ctrl.py` |
| 失效墓碑清理与分片压缩 | 过期半开时段摘除、撤号墓碑物理清理与分片倒排压缩发布 | 模块门面 `service.py` | `src/clinic_slot_index/stale_slot_reaper/contracts.py`, `src/clinic_slot_index/stale_slot_reaper/reaper_engine.py`, `src/clinic_slot_index/stale_slot_reaper/service.py` | `tests/test_stale_slot_reaper.py` |
| 号源守恒台账与原子快照导出 | 幽灵倒排检出、活跃时段重叠复验、血缘链重放校验与原子 JSON 快照导出 | 模块门面 `service.py` | `src/clinic_slot_index/clinic_ledger_audit/contracts.py`, `src/clinic_slot_index/clinic_ledger_audit/ledger_auditor.py`, `src/clinic_slot_index/clinic_ledger_audit/service.py` | `tests/test_clinic_ledger_audit.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 半开时段 `[start_min | end_min)` 边界：相邻号源 `[480, 510)` 与 `[510, 540)` 不冲突，重叠或零长时段必须拦截 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:25`, `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:269` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_adjacent_half_open_windows_do_not_conflict`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_overlapping_and_zero_length_intervals_rejected` |
| 版本生效时间窗重叠控制 | 增量事件乱序、重复或滞后到达：按 `event_seq` 单调收敛 | 同序号下 `DELETE > UPDATE > UPSERT` 幂等裁决 | `src/clinic_slot_index/schedule_feed_parser/interval_validator.py:79` | `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_out_of_order_and_equal_seq_delete_tiebreak`, `tests/test_schedule_feed_parser.py::TestScheduleFeedParser::test_stale_event_below_baseline_seq_is_superseded` |
| 并发更新乐观锁冲突拦截 | 并发发布或回滚写覆盖：SQLite `BEGIN IMMEDIATE` 内校验 `(generation_id | pointer_epoch)` 乐观锁 CAS，防止 ABA 覆盖 | `src/clinic_slot_index/slot_gen_switcher/generation_engine.py:144`, `src/clinic_slot_index/slot_gen_switcher/service.py:128` | `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_cas_writer_blocked_by_optimistic_lock`, `tests/test_slot_gen_switcher.py::TestSlotGenSwitcher::test_stale_epoch_cas_blocked_even_on_same_generation` |
| 极端得分数值溢出稳定性 | 边界输入与退化状态处理（极端得分数值溢出稳定性） | 极端融合 Logit 导致指数溢出或 NaN：采用最大值平移的 `stable_logsumexp` 与稳定 Softmax 计算概率 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:21`, `src/clinic_slot_index/exam_query_planner/ranker_engine.py:36` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_extreme_logits_do_not_overflow_or_produce_nan` |
| 空集与零正样本安全评测 | 边界输入与退化状态处理（空集与零正样本安全评测） | 过滤后无号源或空索引查询触发空序列异常：返回结构化空结果与 `empty_reason` 及同模态备选计数 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:133`, `src/clinic_slot_index/exam_query_planner/service.py:60` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_filter_result_returns_graceful_response`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_empty_genesis_generation_handled_safely` |
| 多路异构分数融合与位置纠偏 | 多路检索异构量纲（BM25 / 紧急度 / 负载亲和 / 路程惩罚）：每路独立做带零跨度保护的 `[0 | 1]` 归一化，避免高量级通道淹没相关性 | `src/clinic_slot_index/exam_query_planner/ranker_engine.py:54` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_heterogeneous_channel_scale_normalization_preserves_bm25`, `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_zero_span_channel_normalizes_without_division_by_zero` |
| 单条与拼批推理结果一致性 | 批检索结果漂移：批量检索逐条隔离归一化与打分 | 确保 `query_batch` 与 `query_one` 在任意顺序下输出完全一致 | `src/clinic_slot_index/exam_query_planner/service.py:122` | `tests/test_exam_query_planner.py::TestExamQueryPlanner::test_batch_invariance_matches_single_query_exactly` |
| 版本与参数变更缓存自动失效 | 分片缓存陈旧命中返回已撤号槽位：每次读取对照 SQLite WAL 实时的 `shard_digest` | 签名漂移即刻驱逐缓存并重载 | `src/clinic_slot_index/device_shard_index/shard_builder.py:165`, `src/clinic_slot_index/device_shard_index/service.py:228` | `tests/test_device_shard_index.py::TestDeviceShardIndex::test_stale_cache_auto_invalidates_when_wal_digest_changes`, `tests/test_device_shard_index.py::TestDeviceShardIndex::test_explicit_generation_invalidation_clears_cached_shards` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
