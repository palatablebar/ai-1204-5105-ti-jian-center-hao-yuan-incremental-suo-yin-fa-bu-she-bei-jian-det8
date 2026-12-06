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

### 启动 HTTP 诊断服务

```bash
PYTHONPATH=src python3 -m clinic_slot_index.server --host 127.0.0.1 --port 8000 --db /tmp/clinic_slots.db
```

主要接口：

- `GET /healthz`：健康检查与 SQLite WAL 状态
- `GET /routes`：路由清单
- `GET /api/generation/active`：当前活跃世代指针、分片签名与缓存统计
- `GET /api/audit/ledger`：执行守恒对账与幽灵号源检查
- `POST /api/feed/validate`：预检增量号源流（不落盘）
- `POST /api/index/publish`：校验并 CAS 发布新世代
- `POST /api/query/slots`：单条或批量号源检索
- `POST /api/outage/revoke`：设备故障撤号或世代回滚
- `POST /api/reaper/compact`：过期时段摘除与分片压缩

### Docker Compose

```bash
docker compose up --build
curl http://127.0.0.1:18305/healthz
```

