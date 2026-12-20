# NeoTask v1.12.0 实施计划（生产预设、事件驱动等待与扩展配方）

> 状态：已发布（v1.12.0，2026-12-18；C1–C6 已交付）
> 版本归属：v1.12.0（minor）
> 前置版本：v1.11.0（dev 基线 `1523946`）
> 范围来源：用户 2026-12-17 提出五条叠加建议并确认“根据建议执行”；按评估结论收窄为 1.12 范围（C1–C6）
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)、[neotask-execution-contract.md](./neotask-execution-contract.md)、[neotask-v1.11-plan.md](./neotask-v1.11-plan.md)、[agent-embedding.md](./agent-embedding.md)、[AGENTS.md](../AGENTS.md)
> 边界：核心依赖仍为单父；不做通用事件聚合引擎、核心多父 fan-in、核心逐任务执行器选择字段；执行器路由与进程内 fan-in 仅以示例/文档配方提供

## 0. 一句话范围

在不扩展单节点执行面边界的前提下，补齐生产嵌入体验与等待能力：新增
`TaskPoolConfig.production` / `SchedulerConfig.production` 生产预设；`wait_all` 增加本地完成
通知快路径并新增 `wait_any`；以示例/文档配方给出执行器路由与进程内轻量 fan-in；SQLite
写批处理先产出剖析报告，按门槛决定是否另立实现项。

## 实施进度

- C1 已落地（2026-12-18）：`TaskPoolConfig.production` / `SchedulerConfig.production`
  （仅 sqlite/redis；Redis 预设写 `lock_type="redis"`；`durable_events=True` 开启
  `EventStoreConfig(enabled=True)` 并固定 `running_persist_delay=0`；`node_id` 仅
  `TaskPoolConfig` 支持——`SchedulerConfig` 无该字段）。单测
  `tests/unit/test_production_preset.py` 23 项通过。
- C2 已落地（2026-12-18）：新增共享等待模块 `core/wait.py`（`wait_all_tasks` /
  `wait_any_task` / `build_result_view`）；`TaskFuture` 增加 `add_done_listener` /
  `remove_done_listener`，`TaskLifecycleManager` 增加 `completion_future`；`TaskPool`
  与 `TaskEngine` 的 `wait_all` 改为本地完成通知驱动（memory/sqlite 不再整批轮询），
  Redis 保留 0.05s 跨进程回查兜底；新增 `wait_any[_async]` 与
  `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`），`TaskScheduler` 转发 `wait_all` /
  `wait_any`。单测 `tests/unit/test_wait_notifications.py` 19 项通过，相关回归 110 通过。
  性能修复（2026-12-18）：初版逐任务扫描/重建 `asyncio.wait` 集合导致 2000 任务
  `wait_all` 吞吐较 v1.11 回退约 34%；改为 `_ReadyNotifier` 合并跨线程通知 +
  `add_done_listener` 后，与 HEAD 同进程交错 A/B 中位吞吐为 `2881 vs 3094` 与
  `2813 vs 2760 tasks/s`（持平），2000 任务门控唤醒中位 `537.5ms vs 468.2ms`，
  100 个 pending 等待 0.25s 的 `get_task` 次数由 500–600 降至 100。
- C6 已落地（2026-12-18）：执行契约新增 7.5 `wait_any`、7.1 本地通知实现说明、
  `WAIT_ANY_TIMEOUT` 错误码与检查清单项；路线图新增 v1.12 行与章节并同步 v1.11 发布
  状态；README 中英、agent-embedding（v1.12 标题、多任务等待、生产预设、路由/fan-in
  配方）、ARCHITECTURE 等待路径与 API 表、AGENTS/CLAUDE、`.agents` / `.claude` skills
  与示例索引均已同步。
- C5 已落地（2026-12-18）：新增 `examples/36_local_fan_in.py`（进程内
  `submit_when_all` 配方：`wait_all` 等待多个父任务，全部 success 后普通提交子任务，
  任一失败/取消则跳过并返回未成功父列表）与 `docs/agent-embedding.md`
  “轻量 fan-in 配方（进程内）”小节；`examples/readme.txt` 增加索引行。明确仅进程内、
  无重启恢复，核心未新增 API/字段/状态。
- C3 已落地（2026-12-18）：新增 `examples/35_executor_routing.py`（注册
  `example.routing` 工厂；`RoutingExecutor` 按逐任务 `executor_options["route"]`
  在 inline / thread 策略间路由，缓存内部执行器并在 `shutdown()` 关闭；示例实跑
  验证两条路由均成功且 `current_task()` 可见）与 `docs/agent-embedding.md`
  “执行器路由（配方）”小节；`examples/readme.txt` 增加索引行。核心未新增字段。
- C4 已落地（2026-12-18）：新增 `scripts/profile_sqlite_writes.py`（命令级计时 +
  合成批处理微基准，默认每场景 3 轮取中位数）与
  `docs/neotask-v1.12-sqlite-write-profile.md`；原始数据
  `benchmarks/sqlite_write_profile.json`。结果：四个默认场景写路径占比
  50.02%–51.54%、B=16 预计吞吐提升 39.23%–40.70%、1ms 合并窗口假设下延迟
  增加 1ms，门槛全部通过（`proceed_to_c4b = true`）。按决策 D4 不改写路径，
  建议另立 C4b 实施计划评审。

### 边界补注（2026-12-19，复查代码后补充）

- **高并发结果回收**：`wait_all` 已是批量聚合 API（顺序、重复 ID、缺失、超时语义完整），缺口是流式/增量回收（无 `as_completed`）；仅在需要“每完成一条即处理”时基于 `task.completed` 自封装，纯批量等待直接用 `wait_all`。Redis 路径每 0.05s 对全部 `pending` 任务回查（`core/wait.py`），数千任务时仓储压力为 O(N)/tick，建议分组等待或结合事件订阅；memory / sqlite 单进程只回查就绪与 `spent` 任务。
- **多父 fan-in**：保持仅进程内示例配方，无重启恢复、无多进程一致性；1.x 核心不提供多父依赖，强依赖多源汇总应评估 2.0 / NeoFlow 或自建。
- **执行器路由**：核心不解释 `executor_options`，路由键与稳定性取决于宿主注册的工厂；CPU 密集任务可直接设 `TaskPoolConfig.executor_type="process"` 使用内置 `ProcessExecutor`（不传 ContextVar，处理器与参数需可序列化），无需路由配方。
- **SQLite 写路径**：`production("sqlite")` 不调整 `worker_concurrency` / 重试 / TTL，不自动降并发；高并发写应手动调低并发或切换 Redis。`submit_many` 可减少事务数（剖面报告 900→601，4.3 节），但 p95 延迟由 49ms 升至 2570ms；`durable_events=True` 在 SQLite 下吞吐约减半（100.9→48.9/s）。
- **生产预设**：仅覆盖存储、Redis 锁、事件开关与 `running_persist_delay`，其余保持既有默认（默认 `sqlite_path`、`max_retries=3`、`worker_concurrency=10` 等），是起点配置而非完整生产调优；`SchedulerConfig.production` 的 Redis `lock_type="redis"` 由 `TaskScheduler` 组装内部配置时设置。

## 1. 目标与非目标

### 目标（P0）

1. **生产预设**：`TaskPoolConfig.production(...)` / `SchedulerConfig.production(...)`，强制持久化
   存储（sqlite / redis）、为 Redis 共享队列配置 `lock_type="redis"`、提供可选持久化事件开关，
   并在文档列清与默认值的差异。
2. **等待增强**：`wait_all` 在本地路径改为完成通知驱动（契约语义不变，保持跨进程回查兜底）；
   新增 `wait_any[_async]` 与 `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`）。
3. **配方而非核心**：执行器路由（基于 `neotask.executors` 注册表与 `TaskExecutor` 协议）、
   进程内轻量 fan-in（基于 `wait_all` / `wait_any` + 普通提交，明确非持久化边界）。
4. **SQLite 写批处理先剖析后决策**：产出可复现剖析报告；只有达到门槛才另立实现项，否则以
   文档与现有参数/批量 API 收口。
5. **文档与契约同步**：执行契约、README 中英、agent-embedding、路线图、AGENTS/CLAUDE、skills、示例索引。

### 非目标

- 不做核心多父依赖 / fan-in / 条件边 / DAG（维持 2.0 / NeoFlow 边界；v1.11 单父语义不变）。
- 不做通用事件聚合等待引擎、跨进程事件订阅或 Redis pub/sub。
- 核心不新增逐任务执行器选择字段；`WorkerPool` 仍为单 executor 模型。
- 不默认启用持久化事件，不改变任何既有默认配置行为。
- 不做无依据的 SQLite group commit；不改变 CAS、持久性与事件顺序语义。
- 不改变 `wait_all` 返回结构、超时契约与错误码。
- 除 `WAIT_ANY_TIMEOUT` 外不新增错误码；不新增任务字段、存储表/列/索引/Redis 键族，无需数据迁移。
- 不发布 Docker / Compose / Helm。

## 2. 现状与复用边界（代码核查，2026-12-18）

| 能力 | 当前状态 | 1.12 处理 |
| :--- | :--- | :--- |
| 配置工厂 | `TaskPoolConfig.memory/sqlite/redis`、`SchedulerConfig.memory/sqlite/redis/high_performance/lightweight`（`models/config.py`），无生产预设；存储默认 memory | 新增 `production(...)`，强制持久化存储并处理 Redis 锁口径 |
| Redis 共享锁 | `TaskScheduler` 构造内部 `TaskPoolConfig` 时对 Redis 自动 `lock_type="redis"`（`api/task_scheduler.py:101`）；直接用 `TaskPoolConfig(storage_type=REDIS)` 默认仍是 `"memory"` | 预设为 Redis 显式写 `lock_type="redis"`，文档点明这一踩坑点 |
| `wait_all` | `TaskPool` 与 `TaskEngine` 各有一份 50ms 轮询实现（`api/task_pool.py:1598`、`core/engine.py:836`），每 tick 对全部未结束任务 `get_task(refresh=True)`，O(N)/tick；`TaskScheduler` 无转发 | 抽出共享等待 helper；本地通知驱动，跨进程保留回查；`TaskScheduler` 补 `wait_all` / `wait_any` 转发 |
| 完成通知 | `TaskLifecycleManager.complete_task/fail_task/cancel_task` 先 CAS 写存储成功，再调用 `FutureManager.complete`（`core/lifecycle.py:1985` 等）；CAS 冲突不通知 | 以 `FutureManager` 的 future 作为本地唤醒信号；不依赖可丢弃的 `EventBus` 事件 |
| 等待回查兜底 | `wait_for_task` 使用 Future 即时通知 + 0.2s 仓储回查（`core/lifecycle.py:2360`） | 沿用同一思路；`wait_all` 回查间隔保持 0.05s 避免跨进程延迟回退 |
| 执行器扩展点 | `ExecutorType.AUTO` 仅构造期按 handler 形态选择（`executor/factory.py:72`）；稳定 `TaskExecutor` 协议（含 `execute_with_progress` 与逐任务 `executor_options` 透传）+ `neotask.executors` 注册表；示例见 `examples/28_custom_executor.py` | 不改核心；以注册表实现路由执行器示例与文档配方 |
| SQLite 写路径 | WAL + `synchronous=NORMAL` + `busy_timeout=30000`（`utils/sqlite_compat.py:32`）；专用 loop 串行化；`save_batch/push_batch/update_status_batch/update_progress_batch`；进度写回批处理与 `running_persist_delay`；事件与状态同事务 | 先扩展/新建剖析脚本量化 commit/execute 占比，再按门槛决策 |
| 等待错误码 | `TaskErrorCode.WAIT_ALL_TIMEOUT` 与 `WaitAllTimeoutError` 已存在（`common/exceptions.py:184`） | 追加 `WAIT_ANY_TIMEOUT` 与 `WaitAnyTimeoutError`，只追加 |

## 3. 设计

### 3.1 C1：生产配置预设

```python
TaskPoolConfig.production(
    storage: Union[str, StorageType],
    *,
    sqlite_path: str = "/data/neotask.db",
    redis_url: Optional[str] = None,
    node_id: Optional[str] = None,
    durable_events: bool = False,
) -> "TaskPoolConfig"

SchedulerConfig.production(
    storage: Union[str, StorageType],
    *,
    sqlite_path: str = "/data/neotask.db",
    redis_url: Optional[str] = None,
    durable_events: bool = False,
) -> "SchedulerConfig"
```

字段口径：

| 场景 | 预设行为 |
| :--- | :--- |
| `storage="sqlite"` | `storage_type=SQLITE`、`sqlite_path=...`、`persist_queue=True` |
| `storage="redis"` | `storage_type=REDIS`、要求 `redis_url` 非空；`TaskPoolConfig` 同时写 `lock_type="redis"` |
| `storage` 为 memory 或其他 | 抛 `ValueError`（生产预设不接受纯内存存储） |
| `durable_events=True` | `event_store=EventStoreConfig(enabled=True)`（沿用默认保留/容量策略）并确保 `running_persist_delay=0` 通过既有校验；`False` 保持持久化事件关闭 |
| `node_id` | 仅 `TaskPoolConfig` 支持（`SchedulerConfig` 无该字段）：传入则使用，未传沿用 `__post_init__` 的 `hostname-pid` 自动派生 |
| 其他字段 | 保持既有默认（指标/健康检查/终态清理/死信/回收器/检查点/启动恢复默认均为开启）；不引入 `**kwargs` 隐式覆盖，定制用 `dataclasses.replace(config, ...)` 或赋值 |

- 预设定性为“显式快照契约”：单测断言关键字段精确值（storage、sqlite_path、redis_url、`lock_type`、`event_store.enabled`、`running_persist_delay`、`node_id`），预设改动会触发测试提醒。
- `SchedulerConfig.production` 的 Redis 锁由 `TaskScheduler` 组装内部 `TaskPoolConfig` 时自动处理（见 `task_scheduler.py:101`），预设只负责存储、路径/URL 与持久化事件。
- 现有 `memory/sqlite/redis/high_performance/lightweight` 工厂与默认值全部不变。

### 3.2 C2：等待增强（事件驱动 `wait_all` 快路径 + `wait_any`）

#### 3.2.1 共享等待实现

- 抽出共享 helper（建议 `core/wait.py` 或 `TaskLifecycleManager` 方法），由 `TaskPool`、`TaskEngine`
  共用，`TaskScheduler` 转发到内部 `TaskPool`；同时收敛 `_result_view` 的重复实现，避免两处契约漂移。
- 本地快路径：为每个待等任务从 `FutureManager` 获取 future 并登记，先做一次仓储刷新（覆盖已终态、
  缺失与跨进程已完成），之后用 `asyncio.wait(..., timeout=min(remaining, poll_interval),
  return_when=FIRST_COMPLETED)` 等待唤醒；future 完成仅视为“该任务可能已终态”的提示，结果视图
  仍从存储/缓存读取。已完成或已异常结束的 future 在读出终态前不再重复等待，避免自旋。
- 跨进程兜底：Redis 共享队列可能由其它进程完成任务，等待超时片后按既有方式回查仓储中
  所有未结束任务，轮询间隔保持 0.05s（与现行 `wait_all` 一致）。memory / sqlite 属单进程
  执行，完成均由本实例 `FutureManager` 通知，不启用整批轮询；仅当通知已触发但存储仍非终态
  （如被重试重置）时，对该个别任务按 0.05s 回查，避免自旋。
- 失败/取消同样经 `FutureManager` 通知；`fail_task/cancel_task` 已先写存储再通知，读到的视图与
  契约一致。不订阅 `EventBus`（有界队列 `drop` 策略与无消费者回调都不适合作为等待源）。

#### 3.2.2 `wait_any`

新增公开 API（`TaskPool` / `TaskEngine`，`TaskScheduler` 同步转发）：

```python
wait_any(task_ids: List[str], timeout: Optional[float] = None) -> Optional[Dict[str, Any]]
await wait_any_async(task_ids: List[str], timeout: Optional[float] = None) -> Optional[Dict[str, Any]]
```

契约（写入执行契约新增 7.5 节）：

- 返回**第一个进入终态**任务的结果视图（第 7 节结构）；失败/取消同样视为终态并正常返回视图，不抛异常。
- 调用时已有多个任务终态：按输入顺序取第一个；并发完成的先后为 best-effort（谁先被观察到返回谁）。
- 不存在的任务忽略；空输入或全部不存在时立即返回 `None`；
- 重复 ID 去重后等待，结果取出对应视图；
- 共享截止时间：到截止仍无终态任务时抛 `WaitAnyTimeoutError`（`TaskSchedulerError` 子类，
  `code="WAIT_ANY_TIMEOUT"`），字段 `timed_out`（仍未结束且存在的唯一 task_id，输入顺序）与
  `timeout`；不取消任何任务；同步与异步行为一致。

#### 3.2.3 错误码

`TaskErrorCode` 追加（只追加）：`WAIT_ANY_TIMEOUT`；异常类 `WaitAnyTimeoutError` 加入
`common/exceptions.py` 并导出到 `neotask/__init__.py`。

### 3.3 C3：执行器路由配方（示例 + 文档，不改核心）

- 新增 `examples/35_executor_routing.py`：通过 `get_registry().register("example.routing", ...)`
  注册自定义路由工厂；`RoutingExecutor(TaskExecutor)` 在 `execute_with_progress` 中按逐任务
  `executor_options`（或 `task_data` 约定字段）把任务分发到内部 AsyncExecutor / ThreadExecutor
  子策略，示例覆盖：
  - `route="inline"`：async handler 直接执行；
  - `route="thread"`：同步阻塞 handler 走 `ThreadExecutor`（保留其 `copy_context` 行为，保证
    `current_task()` / 进度回调可见）；
  - `process` 路由只写入文档注意事项，不在示例中运行（ContextVar 不透传、处理器与数据需可序列化）。
- `RoutingExecutor` 按路由缓存内部执行器实例并在 `shutdown()` 统一关闭；逐路由并发由路由执行器
  内部控制，`TaskPoolConfig.executor_options` / 任务 `executor_options` 透传沿用 v1.8 契约。
- 文档：`docs/agent-embedding.md` 增加“执行器路由（配方）”小节，链接示例并写明：
  路由键由宿主自定义、核心不解释 `executor_options`；`WorkerPool` 仍是单 executor；
  `neotask.current_task()` 在 process 路由返回 `None`；需要独立并发/隔离时优先多池或多进程部署。
- 不新增任务字段、不修改 `WorkerPool`。

### 3.4 C4：SQLite 写批处理剖析与决策门槛

- 新增分析脚本 `scripts/profile_sqlite_writes.py`（一次性分析工具，遵循脚本目录约定），输出到
  `docs/neotask-v1.12-sqlite-write-profile.md`：
  - 场景：noop handler，N=300/1000，并发 8/16；覆盖默认、持久化事件开/关、批量提交入口；
  - 指标：端到端吞吐/延迟分布、任务状态迁移/队列/事件各自的写调用次数与耗时占比、
    aiosqlite execute/commit 的 cProfile 累计耗时、现有参数（`running_persist_delay`、
    `progress_flush_batch_interval`）影响。
- **门槛（待评审确认）**：仅当 commit/execute 写路径累计耗时占比 ≥ 40%，且按批次合并估算的
  端到端吞吐提升 ≥ 20%、同时不引入 > 5ms 的 p95 完成延迟（模拟/沙箱测量）时，才另立
  `C4b` 实施计划（group commit 范围、失败隔离、opt-in 配置默认关闭、确定性测试与 A/B 方案）。
- 未达门槛：报告记录结论与现有可用旋钮（批量 API、进度写回批处理、`running_persist_delay`），
  1.12 不改 SQLite 写路径。

### 3.5 C5：轻量 fan-in 配方（示例 + 文档，不改核心）

- 新增 `examples/36_local_fan_in.py`：演示进程内 `submit_when_all(parent_ids, ...)` 配方：
  先用 `wait_all`（或 `wait_any` 做快速失败）等待多个父任务，全部 `success` 后再以普通 `submit`
  提交子任务；任一父 `failed` / `cancelled` 时不提交子任务并返回失败父列表（示例内自定策略）。
- 文档：`docs/agent-embedding.md` 增加“轻量 fan-in 配方”小节，明确边界：
  - 仅在调用进程存活且事件循环运行期间有效，无重启恢复、无多进程/多实例一致性；
  - 需要重启可恢复的单父串联继续用 `submit_chain`；真正的多父扇入 / DAG 状态机归 2.0 / NeoFlow；
  - 不新增核心 API、任务字段或状态。

### 3.6 C6：契约、文档与示例收口

- 契约新增 7.5 节 `wait_any`；7.1 备注 `wait_all` 本地通知实现不改变语义；错误码表追加
  `WAIT_ANY_TIMEOUT`；实现检查清单追加 `wait_any` 行。
- 路线图版本表与 v1.12 小节、README 中英、AGENTS/CLAUDE、ARCHITECTURE、
  `docs/agent-embedding.md`、examples/readme.txt 与 skills 同步。
- 剖析报告落盘。

## 4. 契约与兼容

- 新增 API（additive）：`TaskPoolConfig.production`、`SchedulerConfig.production`、
  `wait_any[_async]`（TaskPool / TaskEngine / TaskScheduler）、`TaskScheduler.wait_all[_async]`
  转发、`WaitAnyTimeoutError`。
- `wait_all` 语义不变：输入顺序、缺失 `null`、重复位置、单项失败不取消、共享截止、超时抛
  `WaitAllTimeoutError`（含部分 `results` 与 `timed_out`）、空列表 `[]`。
- 不新增任务字段、存储列/索引/Redis 键；无迁移；老库/旧数据不受影响。
- 预设不改变既有配置默认值与工厂行为。
- `WAIT_ANY_TIMEOUT` 只追加，不重命名既有错误码。

## 5. 待评审关键决策

| 编号 | 决策点 | 推荐 | 权衡 |
| :--- | :--- | :--- | :--- |
| D1 | 生产预设覆盖哪些配置类 | 仅 `TaskPoolConfig` 与 `SchedulerConfig` | `TaskEngine` 是较低层显式入口且字段面不同；`TaskConfig` 为旧兼容类，均不预设，文档给配置片段 |
| D2 | `durable_events` 默认值 | `False` | 持久化事件在 SQLite 下实测明显更慢（v1.6 记录 ~1.87x）；需要可靠事件时显式开启更不易误伤 |
| D3 | 执行器路由交付形态 | 示例 + 文档配方，不进包 | 进 `neotask.contrib` 会形成需要维护承诺的公开面；示例已可实现同等能力 |
| D4 | SQLite 批处理门槛 | 采用 3.4 门槛，C4b 独立评审 | 先给可复现数据，避免无依据改造单写入者语义与延迟 |
| D5 | `wait_any` 返回形态 | 单个结果视图或 `None`；缺失 ID 忽略；空/全缺失立即返回 `None`；超时抛 `WaitAnyTimeoutError` | 比返回列表/字典更贴合“等最先完成者”；缺失与超时通过异常区分 |
| D6 | 轻量 fan-in 范围 | 仅进程内示例配方，核心多父不做 | 保持 1.11 单父边界与三后端原子路径不受牵动 |

## 6. 测试与验收

### 单元

- 生产预设：sqlite/redis 字段快照、memory 拒绝、redis 缺 URL 报错、Redis `lock_type="redis"`、
  `durable_events=True` 同时校验 `running_persist_delay=0`、`node_id` 自动/自定义、既有工厂行为不变。
- `wait_all`：既有契约用例全绿（顺序、缺失、重复、失败不取消、共享截止、超时部分结果、空列表）；
  本地通知快路径（完成到返回延迟、仓储刷新调用次数不再随等待时长 × N 放大）；跨进程模拟
  （直接写仓储终止任务）在兜底间隔内返回；完成早于/晚于 future 登记的竞态；失败/取消唤醒不自旋。
- `wait_any`：已终态按输入顺序取首、并发先到、失败/取消返回视图、缺失/空→`None`、重复 ID、
  超时抛 `WaitAnyTimeoutError`（字段齐全、不取消任务）、同步/异步一致、TaskScheduler 转发。
- 配方：示例 35/36 实跑通过；路由示例展示 inline/thread 两条路径与逐任务选项。

### 集成与性能

- `wait_all` / `wait_any` 在 memory、sqlite、redis（本机可用时）端到端；与 `TaskScheduler` /
  `TaskEngine` 行为一致。
- 现有吞吐基准与依赖路径回归（`pytest tests/`）；`wait_all` 本地路径对比 HEAD 交错轮次，
  验证延迟与存储读取次数改善且无回归。
- 剖析脚本可重复运行，报告数值附运行环境与命令。

### 退出条件

1. C1–C6 完成；C4 产出报告与决策结论（C4b 仅在门槛通过且另行评审后进入）。
2. `wait_all` 契约用例零变更全绿，新增 `wait_any` 用例通过。
3. 预设字段快照与校验用例通过，既有默认行为不变。
4. 全量 `pytest tests/`、`ruff check src/ tests/`、`ruff format --check`、`mypy src/neotask/` 通过。
5. 示例 35/36 可运行；文档入口齐全（契约、路线图、README 中英、AGENTS/CLAUDE、ARCHITECTURE、
   agent-embedding、示例索引、skills）。
6. 边界表述一致：核心仍单父依赖、无事件聚合引擎、无核心执行器自动路由字段。

## 7. 提交拆分

| 提交 | 范围 | FR / AC |
| :--- | :--- | :--- |
| `feat(config): 增加生产配置预设` | `models/config.py`、单测 | FR：`TaskPoolConfig/SchedulerConfig.production`；AC：sqlite/redis 校验、Redis 锁、持久化事件开关、字段快照 |
| `feat(wait): 事件驱动 wait_all 与 wait_any` | `core/lifecycle.py`、共享 wait helper、`api/task_pool.py`、`api/task_scheduler.py`、`core/engine.py`、exceptions/error_codes/`__init__` | FR：本地通知快路径、`wait_any`；AC：`wait_all` 语义不变、`wait_any` 契约与超时错误、跨进程兜底 |
| `docs(executor): 增加执行器路由示例与配方` | `examples/35_executor_routing.py`、`docs/agent-embedding.md` | FR：注册表路由示例；AC：示例可运行、边界与 process 限制写明 |
| `perf(sqlite): 增加写路径剖析脚本与决策报告` | `scripts/profile_sqlite_writes.py`、`docs/neotask-v1.12-sqlite-write-profile.md` | FR：可复现剖析；AC：报告含环境/命令/结论与门槛对照 |
| `docs(recipe): 增加进程内轻量 fan-in 配方` | `examples/36_local_fan_in.py`、`docs/agent-embedding.md` | FR：进程内 `submit_when_all` 配方；AC：示例可运行、非持久化/非多进程边界写明 |
| `docs(config): 同步 v1.12 契约与文档入口` | contract/roadmap/README 中英/AGENTS/CLAUDE/ARCHITECTURE/examples 索引/skills | FR：契约 7.5 与错误码、文档入口齐全；AC：检查清单与示例索引更新 |

建议顺序：C1 → C2 → C4 → C3 → C5 → C6（C4 只产出报告，可并行）。

## 8. 风险与注意事项

1. **等待唤醒竞态**：`FutureManager` 只在 future 已登记时通知，且 CAS 冲突不通知；实现必须先登记
   future 再读存储，并对已结束但未终态的 future 停止重复等待，否则可能漏唤醒或自旋。
2. **跨进程等待**：Redis 多进程下完成发生在其他实例，本进程 future 不会被唤醒；必须保留仓储回查
   兜底，且不能把回查间隔拉长导致延迟回退。
3. **预设漂移**：用精确字段快照测试锁定预设内容，并在文档说明“起点配置而非黑盒”。
4. **配方被误解为核心能力**：示例与文档必须显式写明路由由宿主定义、fan-in 仅进程内，避免与 2.0
   能力混淆。
5. **SQLite 剖析受环境影响**：报告记录 OS/Python/存储参数与命令，使用交错轮次中位数，避免单轮
   波动误导决策。

## 9. 文档更新清单

- `docs/neotask-execution-contract.md`：7.1 备注、新增 7.5 `wait_any`、错误码表 `WAIT_ANY_TIMEOUT`、检查清单。
- `docs/neotask-v1.12-plan.md`：本计划；实施后更新进度。
- `docs/neotask-v1.12-sqlite-write-profile.md`：C4 剖析与决策报告。
- `docs/neotask-roadmap.md`：版本总览增加 v1.12、新增 v1.12 章节。
- `README.md` / `README_zh.md`：v1.12 能力与示例入口。
- `docs/agent-embedding.md`：生产预设、`wait_any`、执行器路由配方、轻量 fan-in 配方。
- `docs/ARCHITECTURE.md`：等待通知路径（FutureManager 驱动 + 仓储兜底）。
- `AGENTS.md` / `CLAUDE.md`：预设、等待 API、配方边界。
- `examples/readme.txt` 与示例索引；`.agents/skills` / `.claude/skills` 同步。
