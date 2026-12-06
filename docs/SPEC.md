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
| `audit_events` | `event_pk` | 世代暂存、切换、回滚、撤号与快照导出的结构化操作审计日志 |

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

## 4. 命令行与 HTTP 接口映射

| 操作 | CLI 子命令 | HTTP 接口 |
| --- | --- | --- |
| 健康检查 | — | `GET /healthz` |
| 路由目录 | — | `GET /routes` |
| 增量流预检 | — | `POST /api/feed/validate` |
| 增量发布 | `publish --feed <file>` | `POST /api/index/publish` |
| 号源检索 | `query --q <terms>` | `POST /api/query/slots` |
| 设备检修撤号 | `revoke-device --ticket <file>` | `POST /api/outage/revoke` |
| 过期压缩 | `reap --cutoff-date <d> --cutoff-minute <m>` | `POST /api/reaper/compact` |
| 守恒对账 | `audit [--export <file>]` | `GET /api/audit/ledger` |
| 活跃世代查询 | — | `GET /api/generation/active` |
| 演示场景 | `demo` / `degraded` | — |
