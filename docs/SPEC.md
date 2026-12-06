# 系统数据契约与状态规范

## 1. SQLite WAL 表结构

数据库默认以 `PRAGMA journal_mode=WAL`、`PRAGMA foreign_keys=ON` 与 `PRAGMA busy_timeout=5000` 运行，核心表如下：

| 表名 | 主键 | 用途 |
| --- | --- | --- |
| `active_pointer` | `singleton_id = 1` | 记录当前唯一活跃世代 `generation_id` 与单调递增乐观锁 `pointer_epoch` |
| `index_generations` | `generation_id` | 世代元数据、父世代指针 `parent_gen_id`、状态、汇总签名与号源计数 |
| `slot_records` | `(generation_id, slot_id)` | 某世代全部号源明细（含 `ACTIVE`、`REVOKED`、`EXPIRED`、`TOMBSTONED`） |
| `shard_postings` | `(generation_id, shard_key, term, slot_id)` | 仅包含 `ACTIVE` 且余号 `> 0` 的分片倒排 BM25 词项权重 |
| `shard_signatures` | `(generation_id, shard_key)` | 每个物理分片的槽位数、墓碑数、倒排数与 SHA-256 签名 `shard_digest` |
| `outage_vouchers` | `voucher_id` | 设备检修撤号凭单，按 `outage_ticket_id` 保证防重放幂等 |
| `audit_events` | `event_pk` | 世代暂存、切换、回滚、撤号、快照导出与 `GENERATION_RECLAIMED` 世代回收的结构化操作审计日志（只追加，回收世代不删除） |

## 2. 分片路由规则

- 分片键格式：`{campus_id}:{modality}:{time_band}`
- 支持院区：`NORTH`、`EAST`、`SOUTH`、`WEST`
- 支持设备模态：`CT`、`MRI`、`ULTRASOUND`、`ENDOSCOPY`、`MAMMOGRAPHY`
- 时段带映射（左闭右开 `[low, high)` 分钟）：
  - `EARLY`: `[420, 540)`（07:00-09:00）
  - `MORNING`: `[540, 720)`（09:00-12:00）
  - `AFTERNOON`: `[720, 1020)`（12:00-17:00）
  - `EVENING`: `[1020, 1260)`（17:00-21:00）

## 3. 核心不变式

1. **半开时段无重叠**：同一 `(campus_id, device_id, service_date)` 下任意两个 `ACTIVE` 号源必须满足 `a.end_min <= b.start_min` 或 `b.end_min <= a.start_min`。
2. **零幽灵倒排**：`shard_postings` 中出现的任意 `slot_id`，必须在同世代 `slot_records` 中处于 `ACTIVE` 状态且 `capacity - booked_count > 0`。
3. **世代切换单调防 ABA**：每次指针晋升或回滚均使 `pointer_epoch` 严格加 1，旧写入方持有过期的 `(generation_id, pointer_epoch)` 时必须返回冲突错误。
4. **号源守恒平衡**：`index_generations.slot_count == active_slot_count + revoked_slot_count + expired_or_tombstoned_slots`，且物理压缩移除的墓碑与过期号源计入 `reaped_slot_count`。
5. **批不变检索**：对同一活跃世代，`query_batch([q1, q2, ...])` 中每条查询的排序结果与分数必须与单独执行 `query_one(qi)` 完全一致。
6. **原子快照导出**：释放快照经同目录临时文件写入、`os.fsync` 落盘后 `os.replace` 替换目标路径，避免半写 JSON 损坏。
7. **院区级增量分片隔离**：增量发布时仅 `院区:模态:时段带` 内容发生变化（或被增量事件触及）的分片允许调用 BM25 构建器重编；未变动分片必须从父世代逐行继承 `slot_records` / `shard_postings` / `shard_signatures`，且继承分片的 `shard_digest` 与父世代完全一致。增量世代与全量重编世代在同一合并号源集上的检索结果必须逐条一致。
8. **世代回收锚点保护**：世代 GC 只能物理删除同时满足「不在保护集」且「超出保留窗口」的世代。保护集恒包含活跃指针世代、活跃世代沿 `parent_gen_id` 回溯到根的完整祖先链（可回退祖先链）以及 `--pin` / 请求显式锚点；保留窗口由 `retain_newest`（保留最新 N 个候选废弃世代，默认取 `reaper.retain_tombstone_generations` / `generation_retention.retain_newest_retired_generations`）与可选 `retention_days` 控制。回收提交后对现行活跃世代执行 `audit`，血缘重放不得出现 `BROKEN_LINEAGE`，守恒核验必须仍然平衡。

## 4. 命令行与 HTTP 接口映射

| 操作 | CLI 子命令 | HTTP 接口 |
| --- | --- | --- |
| 健康检查 | — | `GET /healthz` |
| 路由目录 | — | `GET /routes` |
| 增量流预检 | — | `POST /api/feed/validate` |
| 增量发布（默认院区级增量分片） | `publish --feed <file> [--full-rebuild] [--expected-gen <g>]` | `POST /api/index/publish` |
| 号源检索 | `query --q <terms>` | `POST /api/query/slots` |
| 设备检修撤号 | `revoke-device --ticket <file>` | `POST /api/outage/revoke` |
| 过期压缩（默认追加安全世代回收） | `reap --cutoff-date <d> --cutoff-minute <m> [--skip-generation-gc]` | `POST /api/reaper/compact` |
| 守恒对账 | `audit [--export <file>]` | `GET /api/audit/ledger` |
| 活跃世代查询 | — | `GET /api/generation/active` |
| 世代清单与血缘 | `list-generations`（别名 `generations`） | `GET /api/generations` |
| 保留期世代回收 | `gc-generations`（别名 `gc` / `cleanup-generations` / `reclaim-generations` / `purge-generations`，支持 `--dry-run` / `--retain-newest` / `--retention-days` / `--pin`） | `POST /api/generations/reclaim`（别名 `/api/generations/gc`、`POST /api/reaper/generations`） |
| 演示场景 | `demo` / `degraded` | — |
