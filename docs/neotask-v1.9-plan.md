# NeoTask v1.9.0 实施计划（生产运维、调度增强与单机多进程）

> 状态：已发布 v1.9.0（2026-12-14；tag、PyPI 与 GitHub Release 已核实）
> 版本归属：v1.9.0（minor）
> 范围来源：[neotask-roadmap.md](./neotask-roadmap.md) 第七点六节（2026-12-11 用户确认）
> 关联文档：[neotask-execution-contract.md](./neotask-execution-contract.md)、[AGENTS.md](../AGENTS.md)
> 前置版本：v1.8.0 已发布（tag `v1.8.0`、PyPI 1.8.0，2026-12-13 核实）；`dev` 相对 `main` 的 `src/` 无差异，仅有文档提交，因此直接进入 1.9.0，不发 1.8.1。

## 实施进度（2026-12-13）

- C1 已落地：保留带 `SIGNAL=-3 / TIMEOUT=-2 / RECOVERY=-1`、公开入口严格校验
  （`InvalidPriorityError` / `INVALID_PRIORITY`）、signal/超时/回收/启动恢复接线、
  队列 `system` 深度桶与 `internal_requeues_total` 指标；契约已同步。
  新增 `tests/unit/test_internal_priority.py`，相关既有用例已适配。
- C2 已落地：Prometheus 新增事件水位 / 消费者 lag / 死信 / 投递计数，操作台新增
  “运行时状态”面板（事件、锁、队列分布含 `system` 桶与内部重排队）。已在
  528×563 视口实测：单列布局、无横向溢出、无控制台错误。
- C3 已落地：`neotask deadletters list|count|status|replay|purge`（事件死信全量支持；
  任务死信支持 list/count/status/purge，且要求 Redis）。重放返回逐条结果；
  purge 必须显式 `--yes`。新增 `tests/unit/test_cli_deadletters.py`。
- C4 已落地：`TaskPool.get_diagnostics[_async]`（版本、配置白名单、指标、健康、
  近期失败摘要；不含业务 data）与离线 `neotask diagnose`（JSON，Redis URL 脱敏）。
  新增 `tests/unit/test_diagnostics.py`。
- C5 已落地：包内 `neotask backup` / `restore` / `migrate`（`neotask.ops` + `cli/commands/storage.py`），`scripts/storage_*.py` 保留为兼容入口
  与共享 `storage_archive.py`；队列新增 `snapshot()`（含延迟剩余时间）。归档覆盖任务、
  队列、最新 checkpoint、周期任务与执行记录，显式排除事件存储/幂等记录；恢复默认
  把 RUNNING 重置为 PENDING 并重新入队，写操作需 `--apply`。SQLite 往返、预检不写、
  CLI 迁移均已测试；Redis 队列快照在隔离实例上验证；wheel/sdist 内容与干净安装已复验。
- C6/C7 已落地：`maintenance_enabled` / `event_dispatcher_enabled` /
  `startup_recovery_enabled` / `shutdown_drain_scope`、`draining` 节点状态与停机顺序、
  `neotask worker` + `ProcessSupervisor`（control + workers、崩溃重启、父进程死亡时子进程
  drain 退出）、聚合指标 state file 与 `worker status`、按进程日志文件。
  实测 3 进程 60 任务全部完成；`taskkill` worker 后自动重启并完成 40 任务；强杀父进程后
  子进程全部退出。新增 `tests/integration/test_process_supervisor.py` 覆盖真实进程启动、执行与优雅停机。
- 本轮测试报告：[neotask-v1.9-test-report-2026-12-13.md](./neotask-v1.9-test-report-2026-12-13.md)。
- C8 已完成：路线图状态/计划链接、契约 §15、部署文档、README 中英入口、AGENTS、
  ARCHITECTURE、skills/CLAUDE、`examples/29_multiprocess.py` 均已更新。门禁：
  unit 1188 passed / 20 skipped；integration 148 passed / 2 skipped；distributed 112；
  v.x 34；benchmark 12；`neotask worker` 3 进程、崩溃重启、父进程强杀与示例实测通过。
  过程中修复两个既有测试问题：e2e “提交后立即断言 PENDING” 的竞态（先 pause）与
  v.x 自定义执行器未接收 `executor_options` 的旧签名。

## 0. 一句话范围

在**不引入跨节点控制面**的前提下，补齐单节点生产运行所需的三块能力：只对系统开放的保留优先级带、可观测性与运维收口、单机多进程受管部署。

## 1. 目标与非目标

### 目标（P0）

1. **系统内部优先级**：在用户 `0–3` 之外新增仅系统内部可用的保留带，高于全部用户优先级；公开入口拒绝用户指定；只影响队列先后，不改变任务声明优先级、统计与重试策略。
2. **可观测与运维收尾**：事件消费滞后、死信巡检与重放状态可查；锁可靠性指标进入操作台；提供脱敏诊断信息包；迁移/备份脚本规范化并覆盖三个后端。
3. **单机多进程部署**：受管启动/回收 worker 进程，每进程唯一 `node_id`，共享 Redis 队列/锁/心跳；优雅停机；崩溃回收；进程级指标汇总与日志标识；部署文档与最小示例。

### 非目标

- 不做跨节点任务认领、分布式租约、远程控制面或租户配额。
- 不改变默认单进程运行方式；`memory` / `SQLite` 仍只支持单进程（SQLite 仍单写入者）。
- 不把沙箱资源模型并入核心（`neotask-sandbox` 仍是独立伴随组件）。
- 不扩展消费者组、跨实例周期认领或 exactly-once 副作用承诺。
- 1.9 不提供持久化的“重放审计历史”（见第 6 节开放问题）。

## 2. 现状与差距

### 2.1 系统内部优先级

| 现状 | 位置 | 问题 |
| :--- | :--- | :--- |
| 用户优先级只有 `CRITICAL=0 / HIGH=1 / NORMAL=2 / LOW=3` | `src/neotask/models/task.py` `TaskPriority` | 没有系统保留带；队列最小堆直接用该值 |
| 单条提交的优先级转换是“越界回退 NORMAL” | `src/neotask/core/dispatcher.py` `dispatch()` | `submit(priority=4)` 被静默改成 NORMAL，与批量入口 `TaskPriority(priority)` 抛 `ValueError` 不一致 |
| 生命周期/批量路径严格但抛内置 `ValueError` | `src/neotask/core/dispatcher.py`、`src/neotask/core/lifecycle.py` | 没有稳定错误码，无法被 CLI/Web 统一映射 |
| signal 唤醒、超时重派、回收恢复都按 `task.priority.value` 重新入队 | `src/neotask/api/task_pool.py` `signal_async()`、`src/neotask/worker/pool.py` `_handle_task_failure()`、`src/neotask/core/heartbeat.py`、`src/neotask/worker/reclaimer.py`、`src/neotask/core/lifecycle.py` | 系统动作与用户任务同档，恢复/续跑可能排在普通积压之后 |
| 预取回灌按任务声明优先级解析 | `src/neotask/worker/pool.py` `_resolve_task_priority()`、`src/neotask/worker/prefetcher.py` | 队列项不携带“有效优先级”，回灌会丢失内部带 |
| Redis 队列深度只统计 `0–3` 四档 | `src/neotask/storage/redis.py` `count_by_priority()` | 内部带任务在指标中不可见；Memory/SQLite 会自然出现负档 |
| 指标与事件都把 `task.priority` 当作用户档位 | `src/neotask/api/task_pool.py` `get_metrics_async()`、Prometheus 导出 | 没有“系统动作”与用户优先级的区分 |

### 2.2 可观测性与运维

| 现状 | 位置 | 差距 |
| :--- | :--- | :--- |
| 事件序号水位、消费者 lag、死信计数已在指标快照中 | `src/neotask/api/task_pool.py` `_event_metrics_snapshot()` | Prometheus 没有 lag/死信指标；CLI 与操作台不可见 |
| 事件死信提供 `list/count/replay/purge` | `src/neotask/storage/base.py` `EventRepository` | 只有 Python API；无 CLI/UI；`replay` 返回裸 bool，无重放结果汇总 |
| 任务级死信 `DeadLetterQueue` 提供 `list/replay/count/stats` | `src/neotask/queue/dead_letter.py` | 仅 Redis 后端；完全未暴露 |
| 锁续期失败/丢失/stale fence 计数已导出 | `src/neotask/lock/metrics.py`、`src/neotask/contrib/prometheus.py` | 操作台只有 4 个 KPI 卡片，无锁面板 |
| 操作台已有 `/api/stats`，并合并 `runtime_metrics` | `src/neotask/web/server.py` `_collect_stats()` | 前端未展示锁、lag、死信 |
| 没有诊断信息包；`monitor/collector.py` 是空壳 | `src/neotask/monitor/collector.py` | 无法一键导出配置/队列/存储健康/近期错误 |
| `scripts/` 下 5 个 Python 脚本 | `scripts/migrate_memory_to_sqlite.py` 等 | 3 个“迁移脚本”实际是写临时库的演示；2 个真运维脚本参数风格不统一；无备份/恢复 |
| CLI 只有 `webui/events/benchmark` | `src/neotask/cli/main.py` | 无死信、诊断、集群状态入口 |

### 2.3 单机多进程

| 已有能力 | 位置 | 缺口 |
| :--- | :--- | :--- |
| Redis 节点注册、心跳、死节点回收 | `src/neotask/distributed/node.py`、`src/neotask/core/heartbeat.py` | 两套节点视图并存；常量不一致；无 `draining` 状态 |
| 默认 `node_id = hostname-pid` | `src/neotask/models/config.py` `__post_init__` | 同一机器多进程天然唯一，但日志/指标未标识 |
| Redis 共享队列、锁、fencing | `src/neotask/storage/redis.py`、`src/neotask/lock/redis.py` | 缺少受管启动器；`TaskPoolConfig.redis()` 已强制 Redis 锁 |
| 单机进程崩溃后按 PID 恢复仅 SQLite | `src/neotask/core/lifecycle.py` `restore_abandoned_running_tasks()` | Redis 多进程只依赖心跳超时回收；启动路径与心跳路径语义需统一 |
| 周期任务 slot 确定性 ID 去重 | `src/neotask/scheduler/periodic.py` | 多进程可安全重复扫描，但扫描/清理/事件消费会重复 |
| 优雅停机顺序 | `src/neotask/api/task_pool.py` `_shutdown()` | 先停心跳/节点、再停 worker，存在“停机排空期间被同伴判为孤儿并抢回”的竞态 |
| 优雅停机等待共享队列清空 | `QueueScheduler.wait_until_empty()` | 多进程下会等待整个共享队列，而不是只排空本进程在途任务 |
| 事件消费者按名字键控 | `src/neotask/event/durable.py` | 两个进程同名会重复消费 |
| 日志共享 `logs/neotask_<date>.log` | `src/neotask/common/logger.py` | 多进程轮转/写入冲突，无 pid/node 标识 |
| 无 supervisor / `neotask worker` CLI | `src/neotask/cli/main.py` | 需要用户自己拼多进程；无优雅停机、重启、指标汇总 |
| 无多进程测试与部署文档 | `tests/distributed/` 为进程内多节点 | 缺真实子进程、崩溃、优雅停机验收 |

## 3. 设计

### 3.1 系统内部优先级

#### 3.1.1 保留带与常量

- 用户带保持 `TaskPriority = {0,1,2,3}`，**不新增枚举成员**，避免 `TaskPriority.SYSTEM` 成为公开可传值。
- 新增内部保留带 `-8..-1`，在 `src/neotask/common/constants.py` 定义（与 `EventType` / `FailureReason` 同风格）：

```python
class SystemPriority:
    """仅系统内部使用的保留优先级带，高于全部用户优先级。"""
    MIN = -8
    MAX = -1
    SIGNAL = -3      # signal 唤醒续跑（最高）
    TIMEOUT = -2     # 执行/等待超时后的重派
    RECOVERY = -1    # 启动恢复、死节点/孤儿回收
    ALL = range(MIN, MAX + 1)
```

- 档位相对顺序固定：`SIGNAL > TIMEOUT > RECOVERY > 全部用户优先级`（数值越小越先出队）。
- 内部带是**实现细节**：契约只承诺“高于用户带、仅系统可用”，不承诺具体数值；数值可随实现调整。

#### 3.1.2 公开入口统一校验

- 新增 `InvalidPriorityError`（`TaskSchedulerError` 子类，同时继承 `ValueError` 以兼容旧捕获），携带 `priority` 与 `allowed=(0,1,2,3)`；错误码 `INVALID_PRIORITY` 加入 `TaskErrorCode`。
- 在 `TaskPriority` 上增加严格转换入口（例如 `TaskPriority.coerce(value)`）：只接受枚举或 `0..3` 的整数；`bool`、负数、`>=4`、非整数一律抛 `InvalidPriorityError`。
- 替换现有三套转换：
  - `TaskDispatcher.dispatch()` 的 `from_value` 回退改为 `coerce`（**行为变更**：单条提交的非法整数不再静默变 NORMAL）；
  - `TaskDispatcher.dispatch_many()` 与 `TaskLifecycleManager` 的 `TaskPriority(...)` 改为 `coerce`；
  - `TaskScheduler.submit_interval / submit_cron` 在**定义期**校验，避免非法值到执行期才反复失败；
  - `TaskEngine.submit`、`TaskPool.submit_many / submit_batch`、`create_pending_task` 复用同一入口。
- 公开 API **不提供任何 `allow_system_priority` / `system=True` 开关**；系统带只能由内部路径直接入队。
- 当前 CLI 与 Web 操作台没有任务提交入口（只有查询、signal/cancel/retry 等操作）；本次仍以同一校验器兜底，未来新增提交入口不得绕过。

#### 3.1.3 内部入队 API 与来源

在 `QueueScheduler` 增加内部方法（`push_internal` / `restore_internal`，不属于公开 API）：

```python
async def push_internal(
    self, task_id: str, priority: int, *, source: str, delay: float = 0.0
) -> bool:
    if priority not in SystemPriority.ALL:
        raise InvalidPriorityError(priority)
    ...
```

- 内部方法记录 `internal_requeues_total{source}`，并登记“有效优先级提示”（见 3.1.4）。
- 内部调用点与档位：

| 来源 | 触发点 | 档位 |
| :--- | :--- | :--- |
| signal 唤醒 | `TaskPool.signal_async()` 入队失败回滚前 | `SIGNAL` |
| 执行超时重派 | `WorkerPool._handle_task_failure()` 的超时分支（有重试预算时） | `TIMEOUT` |
| 回收器超时重派 | `TaskReclaimer` 的 `TIMEOUT` 回收 | `TIMEOUT` |
| 死节点/孤儿回收 | `HeartbeatManager._reclaim_single_task()`、`TaskReclaimer` 的 `ORPHAN` | `RECOVERY` |
| 启动恢复 | `restore_abandoned_running_tasks()`、`restore_pending_tasks()` | `RECOVERY` |

- **不升级**：普通异常重试、手动 `retry`、锁丢失重试、分组限流回灌、停机 `drain_back` 仍按任务声明优先级入队。
- 超时重派只改变“这一次入队的队列项优先级”；`task.priority`、重试次数、延迟公式、是否最终失败均不变。

#### 3.1.4 声明优先级不变与回灌边界

- `Task.priority` 永远保存用户声明值（`0..3`），序列化、查询、统计、事件负载不变。
- `QueueScheduler` 维护进程内“有效优先级提示”：`task_id -> (priority, expire_at)`，仅在内部入队后登记，TTL 为 `delay + 600s`。
- `WorkerPool._resolve_task_priority()`（预取回灌、`_requeue_unstarted_task`）先查提示，再回退 `task.priority`；这样**同一进程内**的预取回灌不会丢失内部带。
- 跨进程边界：任务被 A 进程内部入队、B 进程预取后恰逢 B 优雅停机回灌时，提示不在 B 的进程内，回灌按声明优先级处理；若之后再次发生恢复/超时，恢复路径会重新提升到系统带。该边界写入部署文档，不作为 1.9 的强保证。
- 预取器不解析优先级数值、不缓存任务对象；只在回灌时通过现有 `priority_resolver` 查询提示。

#### 3.1.5 指标与可观测

- `get_metrics()` 新增：
  - `internal_requeues_total`：按 `source=signal|timeout|recovery` 计数；
  - `queue_depth_by_priority` 增加 `"system"` 桶（三后端一致）；用户四档键保持不变。
- 三后端 `count_by_priority()` 统一语义：
  - Memory：扫描堆，负值聚合为 `system`；
  - SQLite：`priority < 0` 的计数；
  - Redis：新增 `ZCOUNT -inf -1`（现有四档 `ZCOUNT` 保留）。
- Prometheus 新增 `neotask_queue_depth{priority="system"}` 与 `neotask_internal_requeues_total{source}`；`neotask_queue_size` 总量包含系统桶。
- 事件不伪装成用户优先级：`task.retry` 等负载不新增伪造的 priority；调试日志与指标带 `source` 字段。契约只补充“系统动作不改变任务声明优先级”的说明。

#### 3.1.6 三后端一致性

- 队列分数直接使用整数：Memory 最小堆、SQLite `ORDER BY priority ASC, created_at ASC`、Redis ZSET score 都支持负值；延迟队列的提升路径沿用同一 priority 字段，无需改序列化。
- 不修改任务表/任务 JSON schema；`Task.from_dict` 仍只接受 `0..3`。
- 增加三后端参数化用例：先提交 `LOW` 用户任务，再内部入队 `RECOVERY`/`TIMEOUT`/`SIGNAL`，验证出队顺序、同档 FIFO、延迟提升、重启恢复。

### 3.2 可观测与运维收尾

#### 3.2.1 指标与操作台

- Prometheus 增补事件指标：`neotask_event_latest_sequence`、`neotask_event_consumer_lag{consumer}`、`neotask_event_dead_letters{consumer}`、`neotask_event_delivery_total{result=success|retry|dead_letter}`、`neotask_event_replay_total`。
- 操作台（`web/static/index.html`）新增只读面板：
  - 事件：水位、各消费者 lag、死信数、最近重放结果；
  - 锁：续期失败（按 `transient|missing|mismatch`）、重取、丢失、stale fence；
  - 队列：用户四档 + 系统桶。
- 面板数据复用 `/api/stats.runtime_metrics`，不新增写接口；所有交互在窄视口/滚动/空状态下验证。
- 单进程默认行为不变；多进程指标汇总见 3.3.6。

#### 3.2.2 死信巡检与重放状态

- CLI 新增 `neotask deadletters`：
  - `list --kind event|task --storage sqlite|redis ... [--consumer] [--limit/--offset] [--json]`
  - `count`、`status`（lag + 活跃死信数 + 最近一次重放结果）
  - `replay --event-id ... [--consumer]`：逐条输出 `replayed|not_found|failed`；
    仅支持事件死信（任务死信重放需运行中任务池的 retry 或重新提交）
  - `purge [--consumer]`
- 事件死信走 `EventRepository`；任务死信走 `DeadLetterQueue`，并明确 `--kind task` 仅 Redis 可用。
- “重放状态”在 1.9 的口径：当前活跃死信、消费者 lag、本次重放的成功/失败结果与进程内累计重放计数；**不持久化历史审计**。
- 操作台只展示，不提供重放入口（重放仍走 CLI，保持最小权限）。

#### 3.2.3 诊断信息包

- 新增 `TaskPool.get_diagnostics[_async]()`：返回稳定 schema 的 JSON：
  - `diagnostics_version`、`generated_at`、`version`、`python`、`platform`、`node_id`
  - 配置白名单（后端、并发、重试、心跳/回收间隔、事件/锁开关），**不导出任意 metadata**
  - 队列深度（含系统桶）、任务状态计数、最老 PENDING 年龄、存储健康
  - 事件水位/lag/死信、锁指标、分组限流、预取统计
  - 最近 N 条失败任务摘要（task_id、error code、截断 error），不导出业务 `data`
- CLI `neotask diagnose --storage sqlite|redis ... [--output FILE] [--json]`：离线读取存储（任务/队列/事件/死信）；没有运行中进程时锁指标标记为 `unavailable`。
- 统一脱敏函数：`redis_url` 只保留 scheme/host/port/db，隐去密码；Web token 不入包；错误文本截断；测试用含密码 URL 断言不出现口令。
- 不生成 ZIP、不引入新依赖；输出单 JSON 文件，便于日志与工单附件。

#### 3.2.4 迁移/备份脚本规范化

- 目标：把演示脚本收敛为可重复执行的运维工具，统一参数、预演/执行、幂等与停机语义。
- 新增/改造：
  - `neotask backup --from {sqlite,redis} --output archive.json [--no-checkpoints] [--no-periodic] [--dry-run]`
  - `neotask restore --input archive.json --to {sqlite,redis} [--apply] [--keep-running]`
  - `neotask migrate --from {sqlite,redis} --to {sqlite,redis} [--apply] [--keep-running]`
  - `scripts/storage_{backup,restore,migrate}.py` 保留为兼容入口，实际实现随包发布在
    `neotask.ops.storage_archive` + `neotask.cli.commands.storage`。
- 归档含任务、队列（即时 + 延迟剩余时间）、最新 checkpoint、周期任务定义与执行记录；
  `format_version` / `tool_version` / `source_backend` / `created_at` 固定；恢复拒绝未知版本。
- 明确排除事件存储与幂等记录（恢复会改变事件序号且幂等记录是短期数据），归档内
  `excluded` 字段显式标注；这两块不承诺 1.9 逻辑备份。
- `memory` 不作为归档后端：内存态是进程私有，只能通过进程内 `migrate_memory_*`
  函数落盘；CLI 只覆盖 sqlite/redis。
- 恢复/迁移默认**预检不写**，必须显式 `--apply`；备份只读源存储并写归档。
  恢复默认把 RUNNING 重置为 PENDING 并重新入队（at-least-once），`--keep-running`
  可保留原状态。
- 旧的 `migrate_memory_* / migrate_sqlite_to_redis` 演示脚本保留为进程内示例，运维入口
  以新脚本为准；所有新脚本跨平台、纯 Python。

### 3.3 单机多进程部署

#### 3.3.1 受管启动器

- 新增 CLI：

```text
neotask worker --workers 4 --storage redis --redis-url redis://... \
  --executor myapp.tasks:handle --concurrency 8 \
  --shutdown-timeout 30 --metrics-interval 5 --state-file .neotask/cluster.json
neotask worker status --state-file .neotask/cluster.json [--json]
```

- 约束：
  - `--workers > 1` 只允许 `storage=redis` 且使用 Redis 锁；`memory` / `sqlite` 大于 1 直接拒绝并给出明确错误。
  - 子进程使用 `multiprocessing.get_context("spawn")`（Windows 兼容），执行器按 `MODULE:FUNC` 在每个子进程内导入。
  - 每个子进程 `node_id = hostname-pid`（沿用现有格式，保证 SQLite 本地恢复解析兼容）。
  - 父进程负责启动、就绪探测、重启（带退避与重启频率上限）、优雅停机、退出码。

#### 3.3.2 进程角色

| 能力 | control（1 个） | worker（N-1 个） |
| :--- | :--- | :--- |
| 拉取/执行任务、锁、心跳 | 是 | 是 |
| 启动恢复（PENDING/本地 abandoned） | 是 | 否 |
| 终态清理、等待超时扫描、事件清理 | 是 | 否 |
| 周期任务调度、时间轮 | 是 | 否 |
| 持久化事件消费者（dispatcher） | 是 | 否 |
| 回收器（超时/孤儿/僵尸锁） | 是 | 是（CAS 幂等） |

- `TaskPoolConfig` 新增可选开关：`maintenance_enabled: bool = True`、`event_dispatcher_enabled: bool = True`、`startup_recovery_enabled: bool = True`、`shutdown_drain_scope: "shared"|"local" = "shared"`；默认值保持单进程行为不变。
- `SchedulerConfig` 补齐到 `TaskPoolConfig` 的映射（`node_id`、预取、心跳/回收、维护开关），使 control 子进程可用 `TaskScheduler`。
- 周期任务仍依赖 slot 确定性 ID 去重；即使未来出现多个扫描者也不会重复执行同一 slot。

#### 3.3.3 优雅停机

顺序改为（同时修复现有单进程 Redis 的停机竞态）：

1. 父进程收到 `SIGINT`/`SIGTERM`（Windows 兼容 CTRL_C/CTRL_BREAK 与可用信号），向所有子进程发送 `drain`。
2. 子进程：本地 `QueueScheduler.disable()`（停止拉新，不影响其他进程）、节点状态置 `draining`。
3. 等待本进程在途任务完成；超时后对剩余任务取消并释放锁；预取本地队列回灌。**不等待共享队列清空**：未消费积压原样保留在 Redis 队列，供仍存活或下次启动的进程继续消费；`wait_until_empty()` 只保留给单进程 `shutdown_drain_scope="shared"`。
4. `WorkerPool.stop(graceful=True)` 完成后再停回收器/心跳/节点管理；节点注销（移除出活跃集合）。
5. 父进程 `join`；超时升级为 terminate，再超时 kill；返回非零退出码并说明。

- `NodeStatus` 增加 `draining`；`NodeManager.get_active_nodes()` 与回收器把 `draining` 视为存活，避免排空期间被同伴抢回。
- 子进程忽略父进程的 `SIGINT` 重复投递，只执行父进程下发的 `drain` 命令。

#### 3.3.4 崩溃与回收

- 子进程异常退出：父进程按退避重启；新进程使用新 PID/node_id。
- 旧节点任务：心跳超时后由同伴 `HeartbeatManager` 回收为 PENDING，按 `RECOVERY` 档重新入队；CAS 保证只回收一次。
- 单进程 Redis 重启：不依赖 `hostname-pid` 本地 PID 探测，统一走心跳超时回收；SQLite 保留现有本地 abandoned 恢复。
- 父进程被强杀：子进程通过控制管道 EOF/父 PID 检测触发 drain 并退出，避免孤儿进程长期占用锁。
- 重启频率超过阈值（例如 60s 内 5 次）时父进程停止重启并退出，避免崩溃循环。

#### 3.3.5 日志标识

- 新增进程级日志标签：子进程文件名为 `neotask_<date>_pid<pid>.log`，控制台前缀包含 `node_id`/worker 序号；单进程默认文件名与格式不变。
- 日志格式增加 `%(process)d` 或显式 tag 字段；不改变公共日志函数（仍统一走 `common/logger.py`）。
- 避免多进程 RotatingFileHandler 同时轮转同一文件。

#### 3.3.6 指标汇总

- 每个子进程按 `--metrics-interval` 通过 `multiprocessing.Queue` 上报 `get_metrics_async()` 快照与心跳。
- 父进程按语义合并，写入 `--state-file`（`os.replace` 原子更新），并打印周期性摘要：

| 类型 | 字段示例 | 合并规则 |
| :--- | :--- | :--- |
| 进程级累计 | 完成/失败/取消、内部重排队、锁计数、重放计数 | 求和 |
| 容量 | `active_workers`、`worker_concurrency` | 求和 |
| 共享存储 | pending/running/waiting、队列深度、最老 PENDING、存储健康、事件水位/lag/死信 | 取 control 快照，不求和 |
| 进程列表 | `node_id`、pid、序号、最后上报、重启次数 | 逐项保留 |

- `neotask worker status` 读取 state file 输出表格或 JSON；`neotask diagnose --state-file` 可附带聚合快照。
- 不与 Prometheus 多进程模式耦合；单进程导出保持现状。

## 4. 任务拆分与提交顺序

### 4.1 提交清单

| 编号 | 提交主题 | 主要内容 | 主要文件 |
| :--- | :--- | :--- | :--- |
| C1 | `feat(priority)` | 保留带、严格校验、内部入队、5 类来源接线、指标系统桶 | `models/task.py`、`common/constants.py`、`common/exceptions.py`、`common/error_codes.py`、`core/dispatcher.py`、`core/lifecycle.py`、`queue/queue_scheduler.py`、`worker/pool.py`、`worker/reclaimer.py`、`core/heartbeat.py`、`api/task_pool.py`、`api/task_scheduler.py`、`storage/*` |
| C2 | `feat(ops-metrics)` | 事件 lag/死信 Prometheus、锁面板、队列系统桶展示 | `contrib/prometheus.py`、`web/server.py`、`web/static/index.html` |
| C3 | `feat(ops-dlq)` | `neotask deadletters`、重放结果/状态、任务级死信暴露 | `cli/main.py`、`cli/commands/deadletters.py`、`api/task_pool.py` |
| C4 | `feat(diagnostics)` | `get_diagnostics`、脱敏、`neotask diagnose` | `monitor/`（新诊断模块）、`api/task_pool.py`、`cli/commands/diagnose.py` |
| C5 | `chore(scripts)` | 迁移/备份/恢复统一 CLI 与归档格式 | `scripts/storage_{migrate,backup,restore}.py`、抽取的共享模块 |
| C6 | `feat(multiprocess)` | 维护开关、draining 状态、停机顺序、supervisor、`neotask worker` | `models/config.py`、`distributed/node.py`、`core/heartbeat.py`、`worker/reclaimer.py`、`api/task_pool.py`、`worker/supervisor.py`、`cli/commands/worker.py` |
| C7 | `feat(multiprocess-metrics)` | 子进程指标上报、父进程聚合、日志标识 | `worker/supervisor.py`、`common/logger.py`、`cli/commands/worker.py` |
| C8 | `docs(v1.9)` | 契约/路线图/README 中英/AGENTS/skills/部署文档/示例 | 见第 7 节 |

### 4.2 依赖顺序

1. C1 独立先行，锁死优先级语义与测试基线。
2. C2/C3/C4/C5 可在 C1 后并行；C4 依赖 C3 的死信状态口径，建议 C3 → C4。
3. C6 依赖 C1（恢复优先级）与 C2（聚合指标字段）。
4. C7 依赖 C6。
5. C8 最后集中同步；契约变更与代码同一 PR 提交，避免文档漂移。

## 5. 验收标准

### 5.1 系统内部优先级

- 公开入口矩阵（`TaskPool.submit/submit_many`、`TaskScheduler.submit_delayed/at/interval/cron`、`TaskEngine.submit`、`create_pending_task`）对 `-1/4/True/1.5` 一致抛 `InvalidPriorityError`，错误码 `INVALID_PRIORITY`，任务不入库。
- 任务声明优先级在内部重派后仍为 `0..3`；`get_task`、`task.created/retry` 负载、按优先级统计不变。
- 三后端出队顺序：`SIGNAL > TIMEOUT > RECOVERY > CRITICAL > ... > LOW`；同档 FIFO；延迟提升保持档位。
- signal 唤醒、执行超时重派、回收器超时、死节点回收、启动恢复均进入对应系统档；普通重试/手动 retry/锁丢失重试/`drain_back` 不升级。
- Redis `count_by_priority` 与 Memory/SQLite 一致返回 `system` 桶；Prometheus 导出对应 gauge。
- 单进程预取回灌保留内部档（同一进程提示）；跨进程回灌边界有文档与用例说明。

### 5.2 可观测与运维

- Prometheus 文本包含事件 lag、死信、重放计数与系统队列深度，格式可被现有解析器读取。
- `neotask deadletters` 对 SQLite/Redis 事件死信完成 list/count/replay/purge 往返；`--kind task` 在非 Redis 后端给出明确错误。
- 操作台在窄视口、空状态、大量死信/消费者场景下显示正确；无新增写接口。
- `neotask diagnose` 输出 JSON schema 稳定；含密码的 Redis URL 不泄露口令；最近错误摘要不包含业务 `data`。
- 迁移/备份/恢复：`--dry-run` 零写入；`--apply` 幂等；SQLite/Redis 归档往返一致；memory 边界提示明确。

### 5.3 单机多进程

- `--workers 1` 可用 memory/SQLite/Redis；`--workers > 1` 仅 Redis，其他后端启动即拒绝。
- 3 个 worker 共享 Redis：300 个任务每个恰好执行一次；节点 ID 唯一；state file 中进程/容量/共享指标符合合并规则。
- `kill -9` 一个 worker：其余进程在心跳超时后回收其 RUNNING 任务并完成；无重复副作用（测试任务幂等）。
- 优雅停止：所有在途任务完成或回灌，队列无本节点残留，节点从活跃集合移除；无“停机期间被抢回”的重复执行；共享队列中尚未消费的积压不被误清空或误执行。
- 父进程被强杀：子进程在超时内 drain 并退出，无孤儿进程。
- 崩溃循环触发重启上限后父进程退出；日志按进程分文件并带 node/worker 标识。
- SQLite 多进程启动被明确拒绝；周期任务在多进程下每个 slot 只执行一次；事件消费者默认只在 control 进程运行。

### 5.4 全量门禁

- `pytest tests/ -q`（含 unit/integration）；`tests/distributed/` 与本次新增多进程用例在隔离 Redis 上通过；`tests/chaos/`、`tests/v.x/`、benchmark 不退步。
- `ruff check src/ tests/`、`ruff format --check src/ tests/`、`mypy src/neotask/` 无新增问题。
- `python examples/29_multiprocess.py` 在 Redis 环境可运行；无 Redis 时给出跳过说明。
- 聚焦性能：普通完成路径（`complete_noop` / sustained）不因优先级校验与指标新增出现超出噪声的回退；内部入队路径只在系统动作时多一次字典写入。

## 6. 风险、开放问题与决策

| 风险/问题 | 影响 | 决策与缓解 |
| :--- | :--- | :--- |
| 非法整数优先级从“静默 NORMAL”改为抛错 | 升级行为变更 | 写入契约与发布说明；错误码稳定；测试覆盖旧调用方式 |
| 预取回灌/跨进程丢失系统带 | 内部任务可能回落到用户档 | 进程内提示保证同进程回灌；跨进程边界写文档；恢复路径重新提升 |
| 停机期间被同伴判孤儿并抢回 | 重复执行 | 新增 `draining` 状态；worker 先停、节点后注销；两进程停机用例 |
| 多进程重复维护/事件消费 | 重复清理、副作用翻倍 | control 独占维护与事件消费者；配置开关默认兼容单进程 |
| 多进程按“共享队列清空”停机 | 停机被整库积压拖住，或误以为任务已完成 | `shutdown_drain_scope="local"`；只排空本进程在途，积压保留 |
| 指标汇总把共享队列深度求和 | 指标翻倍 | 明确“求和/取 control 快照”规则；聚合单测 |
| Windows 信号与 spawn 兼容 | 停机不可靠 | 父进程统一收信号；子进程用管道命令；集成测试用子进程方式 |
| 日志轮转冲突 | 丢日志/文件损坏 | 每进程独立文件；默认单进程文件名不变 |
| 重放历史不持久 | 审计能力不足 | 1.9 只承诺“当前状态 + 本次结果”；如出现审计需求在 1.9.x 增量补持久化 |
| 契约对超时的描述与现有重试不一致 | 文档误导 | 以现有“超时进入重试策略、耗尽后 failed”为准修正契约文案；不改行为 |
| 队列深度新增 `system` 键 | 指标消费者可能不识别 | 增量字段；Prometheus 与操作台同步；用户四档键不变 |

开放问题（需确认后再锁定）：

1. 是否需要在 1.9 就提供**持久化重放审计**（谁在何时重放了哪条死信）？建议后移到 1.9.x，避免事件存储 schema 扩展拖慢主线。
2. 优雅停机 `drain_back` 是否也应提升为 `RECOVERY` 档？建议保持声明优先级，只有启动恢复/超时/回收才提升。
3. 多进程是否允许用户自定义 Redis key 前缀（隔离多套集群）？当前前缀固定，建议 1.9 不做，避免键布局扩散。

## 7. 文档与发布清单

- [ ] `docs/neotask-roadmap.md`：第七点六状态改为“实施中”，链接本计划；验收后补实测结果。
- [ ] `docs/neotask-execution-contract.md`：§5/§9 补“内部优先级只影响队列顺序、不改变声明优先级”；修正超时与重试文案；不提升 `schema_version`。
- [ ] `README.md` / `README_zh.md`：v1.9 时间线补系统优先级、运维、单机多进程；增加部署文档入口。
- [ ] 新增多进程部署文档（建议 `docs/neotask-multiprocess-deployment.md`）：拓扑、配置、停机、崩溃回收、指标/日志、SQLite 边界。
- [ ] `AGENTS.md`：补充 `neotask worker`、诊断/死信 CLI、运维脚本目录约定；修正过时的 node_id 描述。
- [ ] `docs/ARCHITECTURE.md`：同步节点标识、supervisor、维护/事件角色划分。
- [ ] `.claude/CLAUDE.md` 与 `.claude/skills/neotask/SKILL.md`（及 `.agents/skills` 对应文件）：同步 1.9 能力与命令。
- [ ] `examples/29_multiprocess.py` 与 `examples/readme.txt`：最小多进程示例。
- [ ] CLI `neotask --help`：新增 `worker`、`deadletters`、`diagnose` 说明。
- [ ] CHANGELOG 由 release-please 生成；发布说明按 Minor 丰富口径整理。

## 8. 里程碑

| 阶段 | 内容 | 退出条件 |
| :--- | :--- | :--- |
| M1 | C1 优先级 | 公开拒绝矩阵、三后端顺序、来源接线测试全绿；契约草案完成 |
| M2 | C2–C5 运维 | Prometheus/CLI/操作台/诊断/脚本用例通过；脱敏与 dry-run 验收 |
| M3 | C6–C7 多进程 | 多进程启动/停机/崩溃/汇总/日志用例通过；SQLite 拒绝路径明确 |
| M4 | C8 文档与门禁 | 全量测试、lint/type、示例、性能聚焦通过；发布清单勾完 |

---

**实施建议**：先合并 M1（C1），锁定“声明优先级不变 + 系统带仅内部”的语义，再开始运维与多进程；M2 与 M3 可并行，但 C6 必须在 C1 合入后开发。