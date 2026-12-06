> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 体检中心号源增量索引发布与设备检修撤号回滚

多院区体检中心仪器（CT / MRI / 超声 / 内镜 / 乳腺）排班号源增量流与时段分片倒排索引系统，基于 Python 3.11 纯标准库与 SQLite WAL 实现一致性可约号源世代发布、设备突发检修撤号回滚、失效墓碑压缩及守恒对账快照导出。

## 架构概览

系统划分为 7 个物理独立的领域子包（严格 DAG，无跨模块私有穿透）与共享 WAL 存储层：

- `schedule_feed_parser`（M1）：排班增量流校验、半开时段 `[start_min, end_min)` 重叠拦截、按 `event_seq` 幂等合并与脏数据隔离。
- `device_shard_index`（M2）：按 `院区:设备模态:时段带` 构建 BM25 倒排分片索引，维护 SHA-256 分片签名与签名驱动缓存失效。
- `slot_gen_switcher`（M3）：SQLite WAL 世代状态机（`STAGING` / `ACTIVE` / `SUPERSEDED` / `ROLLED_BACK`）、乐观锁 CAS 指针切换与历史世代回退。
- `exam_query_planner`（M4）：绑定当前活跃世代的多路检索与重排（数值稳定 Softmax、空集安全退化、异构通道归一、批不变检索）。
- `outage_revoke_ctrl`（M5）：仪器突发故障或计划外检修撤号控制（支持定点撤号与整代回退两种模式），签发幂等撤号凭单。
- `stale_slot_reaper`（M6）：过期时段摘除、墓碑号源清理与分片压缩发布。
- `clinic_ledger_audit`（M7）：活跃世代幽灵号源核查、活跃时段重叠复验、世代血缘重放校验与原子 JSON 快照导出。

## 快速运行

### 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 运行 CLI 场景

```bash
# 正常全链路演示（发布 -> 批量检索 -> 设备故障撤号 -> 过期压缩 -> 守恒对账与快照导出）
PYTHONPATH=src python3 -m clinic_slot_index.cli demo

# 脏数据与极端数值退化演示（乱序重复事件、重叠时段隔离、极大 Logit 稳定概率、空集保护）
PYTHONPATH=src python3 -m clinic_slot_index.cli degraded

# 持久化 WAL 增量发布与查询
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db publish --feed sample_data/clinic_shift_feed_normal.json
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db query --q "chest_ct low_dose" --modality CT
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db revoke-device --ticket sample_data/clinic_outage_notice.json
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db reap --cutoff-date 2026-06-15 --cutoff-minute 520
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db audit --export /tmp/clinic_snapshot.json
```

### 院区级增量分片发布与世代回收

- **增量分片（`publish` 默认开启）**：CLI/HTTP 发布先把校验后的增量合并到当前活跃世代基线，再按 `院区:模态:时段带` 比对分片内容。只有增量触及（或内容确实漂移）的分片会调用 BM25 构建器重编；未变动院区分片的 `slot_records` / `shard_postings` / `shard_signatures` 从父世代逐行继承（`shard_digest` 保持一致），不再复制全院数据、不全量重编。发布返回的 `shard_build.rebuilt_shards` 与 `shard_build.inherited_shards` 给出核对清单；需要旧的全量重编语义时加 `--full-rebuild`。
- **世代保留与回收（`gc-generations`，别名 `gc` / `cleanup-generations` / `reclaim-generations` / `purge-generations`）**：只回收超出保留窗口（`--retain-newest` 与 `--retention-days`，默认取 `configs/clinic_shard_cfg.json` 的 `generation_retention`）的 `STAGING` 孤儿、`SUPERSEDED` / `ROLLED_BACK` 废弃世代。活跃指针、活跃世代的完整 `parent_gen_id` 祖先链（即回退锚点链）以及 `--pin` 指定世代永远受保护，因此回收后 `audit` 的血缘重放与现行世代守恒核验照常通过，回滚到锚点仍可用。`--dry-run` 只出计划不删除。
- **现有清理入口联动**：`reap` 在过期压缩发布后默认追加一次安全世代回收（输出新增 `generation_reclaim` 字段），可用 `--skip-generation-gc` 关闭，`--gc-dry-run` / `--retain-newest` / `--retention-days` / `--pin` 控制回收策略。
- **黑盒验收脚本**：`python3 scripts/acceptance_check.py` 会用子进程驱动上述现有 CLI 入口，覆盖单院区增量摘要值、跨世代签名一致性、坏版本回退、陈旧 CAS 孤儿、GC 保护集合与删除计数、回收后审计/检索/`reap` 全链路（43 项断言）。

```bash
# 世代回收示例
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db gc-generations --dry-run --retain-newest 1
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db gc-generations --retain-newest 0
PYTHONPATH=src python3 -m clinic_slot_index.cli --db /tmp/clinic_slots.db list-generations
```

### 启动 HTTP 诊断服务

```bash
PYTHONPATH=src python3 -m clinic_slot_index.server --host 127.0.0.1 --port 8000 --db /tmp/clinic_slots.db
```

主要接口：

- `GET /healthz`：健康检查与 SQLite WAL 状态
- `GET /routes`：路由清单
- `GET /api/generation/active`：当前活跃世代指针、分片签名与缓存统计
- `GET /api/generations`：全部世代元数据、状态与父世代血缘
- `GET /api/audit/ledger`：执行守恒对账与幽灵号源检查
- `POST /api/feed/validate`：预检增量号源流（不落盘）
- `POST /api/index/publish`：校验并 CAS 发布新世代（默认院区级增量分片继承，响应含 `shard_build.rebuilt_shards/inherited_shards`）
- `POST /api/query/slots`：单条或批量号源检索
- `POST /api/outage/revoke`：设备故障撤号或世代回滚
- `POST /api/reaper/compact`：过期时段摘除与分片压缩
- `POST /api/generations/reclaim`（别名 `/api/generations/gc`、`/api/reaper/generations`）：锚点安全的保留期世代回收，支持 `dry_run` / `retain_newest` / `retention_days` / `protected_generation_ids`

### Docker Compose

```bash
docker compose up --build
curl http://127.0.0.1:18305/healthz
```

