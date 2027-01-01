# 任务管理器（NeoTask）

轻量级 Python 异步任务队列管理器，无需额外服务，开箱即用。

NeoTask 是一个纯 Python 实现的异步任务调度系统，专为耗时任务（AI 生成、视频处理、数据爬取等）设计。无需部署 Redis、PostgreSQL 等外部服务，安装后即可在任意 Python 项目中直接使用。

[中文](../README_zh.md) | [English](../README.md) | [文档](https://pengline.cn/2026/04/243d5a536d064df59c2ec8668362b8b5/) | [PyPI](https://pypi.org/project/neotask/) | [官网](https://task.helpenx.com)

---

## 核心功能

| 功能 | 说明 |
|------|------|
| **无外部服务依赖** | 纯 Python 实现，内置 SQLite 支持，无需启动独立服务（基础包仅需 aiosqlite、croniter 两个依赖） |
| **即时任务** | 提交后立即进入队列，支持优先级调度 |
| **延时任务** | 指定延迟时间或具体时间点执行 |
| **周期任务** | 支持固定间隔和 Cron 表达式周期执行 |
| **异步并发调度** | 基于 asyncio，支持多 Worker 并发执行 |
| **优先级队列** | 高优先级任务优先执行 |
| **自动重试** | 失败任务自动重试，支持配置重试次数 |
| **持久化存储** | 内存/SQLite/Redis 多种存储后端 |
| **任务等待** | 支持同步/异步等待任务完成并获取结果 |
| **事件回调** | 支持任务创建、开始、完成、失败等事件回调 |
| **进度上报** | executor 内可发布进度（`task.progress` 事件），并持久化到任务记录 |
| **人工介入** | Handler 用 `wait_for_signal()` 挂起为 `WAITING`（释放 worker 槽位），`pool.signal()` 唤醒并从 checkpoint 重放；等待状态三后端持久化，支持超时 |

---

## 架构设计

```mermaid
graph TB
    subgraph User["用户应用层"]
        APP[用户代码]
    end
    
    subgraph NeoTask["NeoTask 核心"]
        TP[TaskPool<br/>即时任务入口]
        TS[TaskScheduler<br/>定时任务入口]
        
        subgraph Core["共享核心组件"]
            LM[LifecycleManager<br/>任务生命周期管理]
            QS[QueueScheduler<br/>优先级+延迟队列]
            WP[WorkerPool<br/>Worker池/并发控制]
            FM[FutureManager<br/>异步等待/结果回调]
        end
        
        subgraph Internal["内部组件"]
            EB[EventBus<br/>事件总线]
            MC[MetricsCollector<br/>指标收集]
            LF[LockFactory<br/>分布式锁]
        end
        
        EX[TaskExecutor<br/>用户业务逻辑]
    end
    
    subgraph Storage["存储层"]
        MEM[MemoryStorage]
        SQLITE[(SQLiteStorage)]
        REDIS[(RedisStorage)]
    end
    
    APP -->|即时任务| TP
    APP -->|定时任务| TS
    TS -->|委托| TP
    TP --> LM
    TP --> QS
    TP --> WP
    TP --> FM
    
    LM --> MEM
    LM --> SQLITE
    LM --> REDIS
    
    WP --> EX
    WP --> EB
    WP --> MC
    WP --> LF
```

### 即时任务数据流图

```mermaid
sequenceDiagram
    participant User
    participant Pool as TaskPool
    participant LM as LifecycleManager
    participant QS as QueueScheduler
    participant WP as WorkerPool
    participant FM as FutureManager
    participant Storage as Storage

    User->>Pool: submit(data, priority, delay)
    Pool->>LM: create_task()
    LM->>Storage: 保存任务(PENDING)
    LM-->>Pool: 返回 Task 对象
    Pool->>QS: push(task_id, priority, delay)
    Pool->>FM: get(task_id)
    Pool-->>User: 返回 task_id
    
    loop Worker 调度循环
        WP->>QS: pop() 获取任务
        WP->>LM: start_task(task_id)
        WP->>Storage: 更新状态(RUNNING)
        
        alt 任务执行成功
            WP->>WP: executor.execute(data)
            WP->>LM: complete_task(result)
            WP->>FM: complete(task_id, result)
            WP->>Storage: 更新状态(SUCCESS)
        else 任务执行失败
            WP->>LM: fail_task(error)
            WP->>FM: complete(task_id, error)
            WP->>Storage: 更新状态(FAILED)
            WP->>QS: push(重试入队)
        else 任务取消
            WP->>LM: cancel_task()
            WP->>FM: complete(task_id, error)
        end
    end
    
    User->>Pool: wait_for_result(task_id)
    Pool->>FM: wait()
    FM-->>Pool: 返回结果
    Pool-->>User: 任务结果
```

### 定时任务数据流图

```mermaid
sequenceDiagram
    participant User
    participant TS as TaskScheduler
    participant Pool as TaskPool
    participant Scheduler as 调度循环
    participant Storage as Storage

    User->>TS: submit_delayed(data, delay)
    TS->>Pool: submit(data, delay)
    Pool-->>TS: task_id
    TS-->>User: task_id
    
    User->>TS: submit_interval(data, interval, run_immediately)
    TS->>TS: 创建 PeriodicTask
    TS->>Storage: 保存周期任务配置
    TS-->>User: task_id
    
    alt run_immediately = True
        TS->>Pool: submit(data, task_id)
    end
    
    loop 调度循环扫描
        Scheduler->>Scheduler: 检查到期周期任务
        alt 任务到期
            Scheduler->>Pool: submit(data, task_id)
            Scheduler->>Scheduler: 更新 next_run
        end
    end
```



### 组件关系图

```mermaid
graph LR
    subgraph External["外部"]
        USER[用户代码]
        EXEC[业务执行函数]
    end
    
    subgraph Entry["入口层"]
        POOL[TaskPool<br/>即时任务]
        SCHED[TaskScheduler<br/>定时任务]
    end
    
    subgraph Core["共享核心"]
        LM[LifecycleManager]
        QS[QueueScheduler]
        WP[WorkerPool]
        FM[FutureManager]
    end
    
    subgraph Internal["内部组件"]
        EB[EventBus]
        MC[MetricsCollector]
        LF[LockFactory]
        DQ[DelayedQueue]
        PQ[PriorityQueue]
    end
    
    subgraph Storage["存储层"]
        MEM[Memory]
        SQL[SQLite]
        RDS[Redis]
    end
    
    USER -->|即时| POOL
    USER -->|定时| SCHED
    SCHED -->|委托| POOL
    
    POOL --> LM
    POOL --> QS
    POOL --> WP
    POOL --> FM
    
    LM --> MEM
    LM --> SQL
    LM --> RDS
    
    QS --> DQ
    QS --> PQ
    
    WP --> EB
    WP --> MC
    WP --> LF
```

### 事件循环隔离与存储客户端

`TaskPool` 在守护线程中运行自己的事件循环，同步方法通过 `run_coroutine_threadsafe` 投递协程；而 `ConnectionPool` 等异步原语一旦在某个 loop 中首次使用，就无法再从其它 loop 访问。为避免跨事件循环错误，Redis 与 SQLite 访问统一经过 `src/neotask/utils` 下的代理层：

| 组件 | 职责 |
| :--- | :--- |
| `DedicatedLoopRunner`（`utils/dedicated_loop.py`） | 进程内共享的专用事件循环线程（daemon，惰性启动，异常退出后自动重建）；Redis 与 SQLite 共用同一 loop |
| `LoopBoundRedisClient`（`utils/redis_compat.py`） | 首次使用时创建 `BlockingConnectionPool` 并缓存客户端（超过 `max_connections` 时等待空闲连接而非立即失败），所有命令投递到专用 loop 执行；检测到共享 loop 变化时丢弃旧客户端并重新建池 |
| `LoopBoundSQLiteConnection`（`utils/sqlite_compat.py`） | 同上，SQLite 连接与游标只在专用 loop 内使用 |

要点：

- 连接池仍然复用，不会每条命令新建连接；代价是每条命令一次跨线程投递（微秒级）。
- 每个仓储 / 锁 / 节点管理器实例持有独立的客户端与连接池，`max_connections` 默认 10。
- 专用 loop 线程异常退出并被重建时，代理会自动丢弃绑定在已关闭 loop 上的旧客户端，在新 loop 中重新建池。

### 分布式与高可用

| 组件 | 说明 |
| :--- | :--- |
| `NodeManager`（`distributed/node.py`） | 节点注册/注销、心跳上报、活跃节点查询 |
| `Coordinator`（`distributed/coordinator.py`） | 去中心化对等调度，支持 `round_robin` / `random` / `least_loaded`；无 Leader 选举（`Elector` 已移除） |
| 分片器（`distributed/sharding.py`） | `ConsistentHashSharder`（支持 md5 / sha1 / sha256 / sha3_256）、`ModuloSharder`（稳定 md5 取模）、`RangeSharder`（闭区间命中；高于末尾上界归末分片；其余返回 -1） |
| `HeartbeatManager`（`core/heartbeat.py`） | 节点心跳与超时判定 |
| `Reclaimer`（`worker/reclaimer.py`） | 回收离线节点的 RUNNING 任务并重新入队 |
| `DeadLetterQueue`（`queue/dead_letter.py`） | Redis 模式下默认启用，保留 7 天，支持 `replay` |

跨节点等待：`LifecycleManager.wait_for_task` 采用“Future 通知 + 0.2s 时间片仓储回查”，远端节点写入的终态会被及时拾取，不会等满 `timeout`。

多任务等待（v1.12）：`core/wait.py` 的 `wait_all_tasks` / `wait_any_task` 复用 `FutureManager`
完成通知作为本地唤醒信号（`TaskFuture.add_done_listener`），并通过 `_ReadyNotifier`
合并跨线程唤醒，避免逐任务切换事件循环与整批扫描。memory / sqlite 执行均在本实例内完成，
不再按时间片整批回查仓储；仅在通知已触发但存储仍非终态时对个别任务退化回查。Redis 共享
队列可能由其它进程完成任务，保留 0.05s 仓储回查兜底。`wait_all` 返回契约不变；`wait_any`
返回首个终态任务结果视图，超时抛 `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`）。

流式结果回收（v1.13 C1）：`core/wait.py` 另有 `iter_results_async`，与 `wait_all_tasks` /
`wait_any_task` 共享 `_ReadyNotifier`、`FutureManager` 完成通知与 `_fetch_tasks` 回查；
`TaskPool` / `TaskScheduler` 提供 `iter_results_async`（异步生成器）与 `as_completed`
（同步迭代，后台在 pool loop 运行异步流并通过线程安全队列回传，在 pool 事件循环线程内
调用抛 `RuntimeError`）；`TaskEngine` 仅提供 `iter_results_async`。超时抛
`WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`），不取消任务；提前关闭流清理完成监听器。
仓储新增内部可选原语 `TaskRepository.get_many(ids)`（默认逐条回退，memory 直接查，
SQLite / Redis 按 `get_many_chunk_size=500` 分块 `IN` / `MGET`），`TaskLifecycleManager.get_many`
接入等待回查，返回等长列表并保留重复 / 缺失位置；`wait_all` / `wait_any` 契约不变。

预算护栏（v1.13 C2）：`models/task.py` 新增 `max_cost` / `max_tokens`，`models/task_fields.py`
负责校验（非负、有限、拒绝 `bool` 与错误类型）及 `submit_batch` 结构化条目解析（仅当条目为
映射、`data` 为映射且包含 `max_cost` 或 `max_tokens`）；Memory / SQLite / Redis 直接持久化，
SQLite 老库启动时自动 `ALTER TABLE ADD COLUMN`。`core/lifecycle.py:apply_cost` 是唯一强制
执行点：合并并持久化成本后，对非终态任务按**严格大于**判定（`estimated_cost > max_cost` 或
`tokens_in + tokens_out > max_tokens`），越界经既有 `fail_task` CAS 以 `BUDGET_EXCEEDED`
（`retryable=false`、`failure_reason="budget_exceeded"`）终结，保留已累计成本，不重试、不进
死信；终态任务只追加成本并发布 `task.cost_reported`。Worker 成功 / 失败 / 重试 / 取消分支
统一经 `_persist_cost` 调用 `apply_cost`，`complete_task` / `fail_task` 的 `cost_applied`
避免重复累加；进程执行器通过 `pool.report_cost` 走同一路径。`core/budget.py` 提供只读快照
构造与 `remaining_budget()`（通过 ContextVar provider 绑定 worker 执行上下文，async / thread
可见，process 不可见，无预算或上下文外返回 `None`）；`core/explain.py` 仅在配置预算时附加
可选 `budget` 段（`schema_version` 仍为 1）。v1.14 P2 预算作用域：`models/task.py` 新增
`budget_scope_id` / `budget_scope_max_cost` / `budget_scope_max_tokens`（SQLite 自动补列并建
`idx_tasks_budget_scope`，Redis 维护 `budget_scope` 索引）；`TaskDispatcher.resolve_budget_scope`
按“链级显式作用域 > 父任务作用域 / 预算锚点 > 会话 `session_budgets` 配置”解析，父任务带
任务级上限时经 `lifecycle.ensure_budget_scope_anchor` 升级为锚点；`apply_cost` 在任务级上限
之后按作用域汇总（含锚点与终态成员）严格大于判定，越界任务以 `BUDGET_EXCEEDED` /
`failure_reason="budget_exceeded"` 终结。成本上报先经 `core/cost.py` 校验（非负有限金额、
非负整数 Token/API 次数，非法抛 `InvalidTaskFieldError`）并统一 4 位小数；作用域删除任务时
把其成本归档到后端台账（Memory 进程内、SQLite `budget_scope_retired`、Redis
`budget_scope:retired:`），汇总时合并，`ops/storage_archive.py` 备份/迁移同步导出恢复；
`session:` / `chain:` 保留前缀不参与 `task_id == scope_id` 旧式锚点回退；超长会话作用域使用
确定性 `session:<sha256>` 保持在 128 字符内；链级随机作用域 ID 不进入幂等摘要；
`TaskDispatcher._session_budgets` 来自
`TaskPoolConfig` / `SchedulerConfig` / `EngineConfig.session_budgets`（`BudgetLimit`），
`TaskPool.create_pending_task_async` 同样解析作用域；`core/explain.py` 追加可选
`budget_scope` 段。契约见 §7.7。

重试分类（v1.13 C3）：`common/exceptions.py` 新增 `NonRetryableError`（`code="NON_RETRYABLE_ERROR"`，
顶层导出），Worker 在 `except Exception` 之前经 `_fail_non_retryable` 捕获：先经 `_persist_cost`
落库成本，再直接 `fail_task`（`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=False`、
`failure_reason=None`），不重试、不进死信、不消耗 `retry_count`；预算越界时保持 `BUDGET_EXCEEDED`
终态。`core/failure.py:BusinessFailure` 记录 `retryable` 标志，`report_failure(reason, detail="", *,
retryable=False)` 默认仍走 `_fail_business`（零重试、零死信）；`retryable=True` 时 Worker 调用
`_handle_task_failure`，以 `BUSINESS_FAILURE`（`retryable=True`）、保留 `failure_reason` 进入既有
自动重试/退避与死信链路，重试成功由 `complete_task` 清除 `failure_reason`。按 D5，
`TaskPool.report_failure[_async]` / `TaskScheduler.report_failure[_async]` 不开放 `retryable` 参数，
仅接受 `RUNNING` 并直接终态。`core/explain.py` 为 `NON_RETRYABLE_ERROR` 输出确定性建议，
`contracts/helpenx.py` 将其映射为 `PERMANENT / retryable=False`。

已实现（v1.13 C4，仅文档与示例，不改核心）：`docs/agent-embedding.md` 第 15 节智能体实践与
`examples/37_streaming_results.py`、`38_budget_guard.py`、`39_retry_classification.py`。详见
[neotask-v1.13-plan.md](./neotask-v1.13-plan.md)。

### 智能体嵌入上下文与运维入口（v1.10）

| 能力 | 说明 |
| :--- | :--- |
| `TaskContext` / `current_task()` | `WorkerPool` 在执行 handler 前后绑定/重置 ContextVar；async/thread 可见，process 不跨进程 |
| 进度子步骤 | `report_progress(..., step, total_steps)` 写入任务记录并随 `task.progress` 事件发布 |
| `snapshot()` | 只读聚合计数，供智能体/UI 展示；详细监控仍用 `get_metrics()` / Prometheus |
| `rate_limit_key` | `group` 的 API 别名；沿用 `GroupLimit` 的进程内并发/速率限制 |
| `neotask cluster status` | 只读聚合 Redis 节点心跳与进程摘要，不执行任何写操作 |
| `/deadletters` | 事件死信筛选/批量重放/按消费者清理；任务死信只读 |

NeoTask 不发布官方 Docker 镜像、Compose 或 Helm Chart；宿主应用自行容器化，配方见
[agent-embedding.md](./agent-embedding.md)。

### 任务依赖与执行策略（v1.11）

| 阶段 | 组件 | 行为 |
| :--- | :--- | :--- |
| 提交校验 | `TaskDispatcher` / `task_fields.resolve_parent_trigger` | `depends_on=parent_id` 等价 `parent_task_id + parent_trigger="success"`；父不存在抛 `PARENT_NOT_FOUND`，父已失败/取消抛 `PARENT_NOT_SUCCESS`，父成功则正常入队 |
| 阻塞创建 | `TaskDispatcher` → `LifecycleManager.create_task` | 父未终态时子任务以 `PENDING` + `restore_pending=False` 落库且**不入队**；不新增状态，启动恢复不会误入队 |
| 成功释放 | `LifecycleManager.complete_task` → `DependencyManager.release_children` | 先 `prepare_dependency_release`（CAS 置 `restore_pending=True`，可选注入 `data["__parent_result__"]`），再 `enqueue_pending_task`；快路径失败由启动 `reconcile()` 补处理 |
| 失败传播 | `fail_task` / `cancel_task` → `propagate_children` | 父 `FAILED` → 子 `PARENT_FAILED`；父 `CANCELLED` → 子 `PARENT_CANCELLED`；父缺失 → `PARENT_MISSING`；`retryable=False`，沿父子关系级联 |
| 启动补偿与清理保护 | `DependencyManager.reconcile` / `_dependency_cleanup_gate` | 启动时处理父已成功未释放、父已失败未传播与父缺失；终态清理前先 reconcile，仍有未收口阻塞子任务时跳过删除父任务 |
| 链式提交 | `TaskPool.submit_chain` | 首段可依赖外部父，后续段依次 `depends_on` 前一段；`inject_parent_result=True` 通过保留键 `__inject_parent_result__` 在释放时注入父结果；不可序列化以 `PARENT_RESULT_INVALID` 终结子任务；幂等键只作用于首段，命中沿父索引恢复整链 |
| 重试策略 | `models/retry.py:RetryPolicy` / `compute_retry_delay` | `fixed / linear / exponential`，`max_delay` 所有模式封顶，无 jitter；默认 linear 兼容 1.10；worker 与 reclaimer 统一使用 |
| 解释与重排 | `core/explain.py` / `QueueScheduler.queue_state` / `QueueRepository.reprioritize` | `explain_task` 基于 queue/dependency/retry/last_error 生成确定性建议；`update_priority` 先 CAS 更新 `PENDING` 字段，再更新即时/延迟队列优先级（失败不回滚） |

边界：单父、线性、同存储；单机多进程（共享 Redis）释放与传播通过存储自然生效，不保证跨主机；Memory 仅进程内，SQLite 单写入者。阻塞子任务在统计中仍计入 `PENDING`，业务/运维应结合 `explain_task()["dependency"]["blocked"]` 或 Web 详情判断。延迟、周期与批量入口不接受依赖或 `retry_policy`；完整 DAG / 多父扇入 / 跨节点依赖归 2.0 / NeoFlow。

### NeoFlow 执行面接入（v2.0，可选）

v2.0 能力全部位于可选子包 `neotask.flow`，通过 `FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))` 在 `start()` 前显式装配；未 attach 时不导入子包、不创建组件/循环/连接，1.x 路径零额外开销。

| 组件 | 端口 | 职责 |
| :--- | :--- | :--- |
| `TaskConsumer`（`flow/inbound/consumer.py`） | `TaskSource` | 消费授权派发与控制消息；先持久化任务/入队再 ACK；查重/幂等冲突/容量退避/拒绝与死信分类；任务级 `PAUSED` 暂停/恢复 |
| `EventReporter`（`flow/outbound/reporter.py`） | `EventSink` + `EventSource` | 从 EventStore/额外来源扫描事件，按目标 Delivery State 至少一次转发；租约过期回收、退避、死信与重放；`FlowConfig.extra_outbounds` 多目标隔离 |
| `RegistryReporter`（`flow/registry.py`） | `InstanceRegistry` | 启动注册 + 周期心跳 + `draining/stopped` 收尾，上报能力与资源快照 |
| `ExecutionReporter`（`flow/execution.py`） | `ExecutionChannel` | Lease 续期、Checkpoint 上报、Inventory 上报与定向响应处理 |
| 传输适配器 | — | `flow/adapters/redis_stream.py`（NeoFlow Redis Streams）、`flow/adapters/webhook.py`（标准库 HTTPS Webhook：TLS 校验、防 SSRF、禁止重定向、凭证仅请求头） |
| 可观测性 | — | 各组件 `metrics_snapshot()`；`FlowIntegration.collect_metrics()` / `render_metrics()`；`flow/metrics.py` Prometheus 渲染；结构化日志 `log_with_context` |

- 端口彼此独立、可混用不同传输；单端口故障不影响本地执行与其他端口（`tests/integration/test_flow_resilience.py`）。
- 出站/注册凭证不入载荷与日志；错误按契约 §12.3/§12.4 分类；Webhook 默认仅 HTTPS、校验证书/主机名、阻断私网/回环/保留地址并可固定已校验 IP。
- 升级、混合传输配置、回退与边界见 [v2.0 升级指南](./neotask-v2.0-upgrade-guide.md) 与 [NeoFlow 联调说明](./neotask-v2.0-neoflow-integration.md)。

## 快速上手

### 安装

**环境要求**：Python ≥ 3.10。基础包依赖 `aiosqlite`（SQLite 存储）与 `croniter`（Cron 表达式）两个库；Redis、psutil 等为可选扩展，按需安装。

```sh
# 基础安装
pip install neotask

# 带 Redis 分布式支持
pip install neotask[redis]

# NeoFlow 执行面接入（v2.0 可选子包）
pip install "neotask[flow]"

# 完整安装
pip install neotask[full]
```



### 即时任务（TaskPool）

```python
from neotask import TaskPool, TaskPoolConfig

# 1. 定义任务处理函数（异步）
async def my_executor(data: dict) -> dict:
    """业务逻辑处理函数"""
    print(f"处理任务: {data}")
    # 模拟耗时操作
    import asyncio
    await asyncio.sleep(0.1)
    return {"result": "success", "input": data}

# 2. 创建任务池
pool = TaskPool(
    executor=my_executor,
    config=TaskPoolConfig(
        worker_concurrency=5,      # 并发 Worker 数
        max_retries=3,             # 最大重试次数
        storage_type="sqlite",     # 存储类型: memory/sqlite/redis
    )
)

# 3. 提交即时任务
task_id = pool.submit({"action": "process", "id": 123})

# 4. 等待结果（同步）
result = pool.wait_for_result(task_id, timeout=30)
print(f"任务结果: {result}")

# 5. 异步方式
import asyncio
async def main():
    task_id = await pool.submit_async({"action": "async_process"})
    result = await pool.wait_for_result_async(task_id)
    return result

# 6. 优雅关闭
pool.shutdown()
```

### 定时任务（TaskScheduler）

```python
from neotask import TaskScheduler, SchedulerConfig
from datetime import datetime, timedelta

async def my_executor(data: dict) -> dict:
    """业务逻辑处理函数"""
    print(f"定时任务执行: {data}")
    return {"status": "done", "timestamp": datetime.now().isoformat()}

# 创建调度器
scheduler = TaskScheduler(
    executor=my_executor,
    config=SchedulerConfig(
        storage_type="sqlite",
        worker_concurrency=5,
        max_retries=3
    )
)

# 延时执行（60秒后执行）
task_id = scheduler.submit_delayed(
    {"action": "delayed_task"},
    delay_seconds=60
)

# 指定时间点执行
tomorrow = datetime.now() + timedelta(days=1)
task_id = scheduler.submit_at(
    {"action": "scheduled_task"},
    execute_at=tomorrow
)

# 周期执行（每5分钟执行一次）
task_id = scheduler.submit_interval(
    {"action": "periodic_task"},
    interval_seconds=300,
    run_immediately=True   # 是否立即执行第一次
)

# Cron 表达式（每天9点执行）
task_id = scheduler.submit_cron(
    {"action": "daily_report"},
    cron_expr="0 9 * * *"
)

# 管理周期任务
scheduler.pause_periodic(task_id)   # 暂停
scheduler.resume_periodic(task_id)  # 恢复
scheduler.cancel_periodic(task_id)  # 取消

# 等待任务完成
result = scheduler.wait_for_result(task_id, timeout=300)

# 关闭调度器
scheduler.shutdown()
```



### 使用上下文管理器

```python
from neotask import TaskPool

# 自动启动和关闭
with TaskPool(executor=my_executor) as pool:
    task_id = pool.submit({"data": "value"})
    result = pool.wait_for_result(task_id)
    print(result)
# 退出上下文时自动关闭
```

### 使用事件回调

```python
from neotask import TaskPool

async def on_task_created(event):
    print(f"任务创建: {event.task_id}")

async def on_task_completed(event):
    print(f"任务完成: {event.task_id}, 结果: {event.data}")

async def on_task_failed(event):
    print(f"任务失败: {event.task_id}, 错误: {event.data}")

pool = TaskPool(executor=my_executor)
pool.start()

# 注册事件回调
pool.on_created(on_task_created)
pool.on_completed(on_task_completed)
pool.on_failed(on_task_failed)

task_id = pool.submit({"test": "event"})
result = pool.wait_for_result(task_id)
```



## API 参考

### TaskPool（即时任务）

| 方法                                                        | 说明                       |
| :---------------------------------------------------------- | :------------------------- |
| `submit(data, task_id=None, priority=2, delay=0, ttl=3600)` | 提交即时任务，返回 task_id |
| `submit_async(...)`                                         | 异步提交任务               |
| `submit_batch(tasks, priority=2, partial_on_error=False)`   | 批量提交任务（默认全有或全无，失败抛 `BatchSubmitError`） |
| `submit(..., max_cost=0.25, max_tokens=10_000)`             | 任务级成本 / Token 预算上限（v1.13 C2；`submit_many` / `submit_batch` 条目 / `submit_chain` / `create_pending_task` 同样支持；越界以 `BUDGET_EXCEEDED` 非重试终结） |
| `submit_chain(steps, chain_max_cost=1.0, chain_max_tokens=50_000)` | v1.14 P2 链级汇总预算（全部步骤共享作用域；`submit_chain_async` / 调度器同样支持；步骤级 `max_cost` / `max_tokens` 不变） |
| `TaskPoolConfig(session_budgets={"s1": {"max_cost": 1.0}})` | v1.14 P2 Session 级预算（`SchedulerConfig` / `EngineConfig` 同名配置；`BudgetLimit` 或字典；匹配 `session_id` 的任务自动加入 `session:<session_id>` 作用域） |
| `wait_for_result(task_id, timeout=300)`                     | 同步等待任务完成           |
| `wait_for_result_async(task_id, timeout)`                   | 异步等待任务完成           |
| `wait_all(task_ids, timeout)`                               | 等待所有任务完成           |
| `wait_any(task_ids, timeout)`                               | 等待首个终态任务，返回其视图（v1.12） |
| `iter_results_async(task_ids, timeout)`                     | 异步流式等待，按完成顺序逐条产出结果视图（v1.13 C1） |
| `as_completed(task_ids, timeout)`                           | 同步流式等待（跨线程队列）；事件循环线程内调用抛 `RuntimeError`（v1.13 C1） |
| `get_status(task_id)`                                       | 获取任务状态               |
| `get_result(task_id)`                                       | 获取任务结果               |
| `get_task(task_id)`                                         | 获取完整任务信息           |
| `task_exists(task_id)`                                      | 检查任务是否存在           |
| `cancel(task_id)`                                           | 取消任务                   |
| `delete(task_id)`                                           | 删除任务                   |
| `retry(task_id, delay=0)`                                   | 重试失败的任务             |
| `submit_chain(steps, parent_task_id=None, inject_parent_result=False)` | 顺序提交单父依赖链（v1.11） |
| `explain_task(task_id)`                                     | 只读任务解释 schema v1（v1.11；配置预算时含可选 `budget` 段，v1.13 C2；`NON_RETRYABLE_ERROR` 建议，v1.13 C3） |
| `neotask.remaining_budget()`                                 | 执行体内预算只读快照（v1.13 C2；async / thread 可见，无预算或上下文外返回 `None`） |
| `neotask.report_failure(reason, detail="", *, retryable=False)` / `NonRetryableError` | 执行体内重试分类（v1.13 C3；默认直接失败，`retryable=True` 走重试/死信，抛 `NonRetryableError` 零重试零死信）；`pool.report_failure[_async]` 不提供 `retryable` |
| `update_priority(task_id, priority)`                        | 修改 PENDING 任务优先级 0–3（v1.11） |
| `signal(task_id, payload=None)`                             | 唤醒 waiting 任务（先到先得） |
| `signal_async(task_id, payload=None)`                       | 异步唤醒 waiting 任务      |
| `cleanup_expired_waiting()`                                 | 立即处理等待超时任务       |
| `list_tasks(status=None, limit=100, offset=0)`              | 按状态列出任务             |
| `get_stats()`                                               | 获取实时统计               |
| `get_metrics()`                                             | 获取轻量监控快照           |
| `get_metrics_async()`                                       | 异步获取监控快照           |
| `on_metrics(handler, interval=1.0)`                         | 周期性推送监控快照         |
| `pause()`                                                   | 暂停处理新任务             |
| `resume()`                                                  | 恢复处理新任务             |
| `clear_queue()`                                             | 清空队列                   |
| `shutdown(graceful=True)`                                   | 关闭任务池                 |
| `on_created(handler)`                                       | 注册任务创建事件           |
| `on_started(handler)`                                       | 注册任务开始事件           |
| `on_completed(handler)`                                     | 注册任务完成事件           |
| `on_failed(handler)`                                        | 注册任务失败事件           |
| `on_cancelled(handler)`                                     | 注册任务取消事件           |
| `on_progress(handler)`                                      | 注册任务进度事件           |

### TaskScheduler（定时任务）

| 方法                                                         | 说明                |
| :----------------------------------------------------------- | :------------------ |
| `submit_delayed(data, delay_seconds, task_id=None, priority=2)` | 延时执行任务        |
| `submit_delayed / submit_at / submit / submit_many / submit_chain` | 接受 `max_cost` / `max_tokens` 预算字段（v1.13 C2）；`submit_chain` 还接受 `chain_max_cost` / `chain_max_tokens`（v1.14 P2） |
| `submit_at(data, execute_at, task_id=None, priority=2)`      | 指定时间点执行      |
| `submit_interval(data, interval_seconds, task_id=None, priority=2, run_immediately=True, max_runs=None, name="", missed_policy=None)` | 固定间隔周期执行    |
| `submit_cron(data, cron_expr, task_id=None, priority=2, max_runs=None, name="", missed_policy=None)` | Cron 表达式周期执行 |
| `cancel_periodic(task_id)`                                   | 取消周期任务        |
| `pause_periodic(task_id)`                                    | 暂停周期任务        |
| `resume_periodic(task_id)`                                   | 恢复周期任务        |
| `get_periodic_tasks()`                                       | 获取所有周期任务    |
| `wait_for_result(task_id, timeout)`                          | 等待任务完成        |
| `wait_all(task_ids, timeout)` / `wait_any(task_ids, timeout)` | 转发 TaskPool 的多任务等待（v1.12） |
| `iter_results_async(task_ids, timeout)` / `as_completed(task_ids, timeout)` | 转发 TaskPool 的流式等待（v1.13 C1） |
| `get_status(task_id)`                                        | 获取任务状态        |
| `get_result(task_id)`                                        | 获取任务结果        |
| `cancel(task_id)`                                            | 取消任务            |
| `signal(task_id, payload=None)`                              | 唤醒 waiting 任务   |
| `explain_task(task_id)` / `update_priority(task_id, priority)` | 委托 TaskPool 的任务解释与优先级调整（v1.11） |
| `list_tasks(status=None, limit=100, offset=0)`               | 按状态列出任务      |
| `get_stats()`                                                | 获取实时统计        |
| `get_metrics()`                                              | 获取轻量监控快照    |
| `get_metrics_async()`                                        | 异步获取监控快照    |
| `on_metrics(handler, interval=1.0)`                          | 周期性推送监控快照  |
| `shutdown(graceful=True)`                                    | 关闭调度器          |

### TaskStatus 状态枚举

`TaskStatus` 是标准 `str, Enum`（成员名大写、值小写，`str(status)` 输出小写值），
`TaskStatus.from_value()` 可将存储/接口中的字符串还原为枚举。

| 状态      | 值          | 说明                       |
| :-------- | :---------- | :------------------------- |
| PENDING   | "pending"   | 等待执行                   |
| RUNNING   | "running"   | 执行中                     |
| WAITING   | "waiting"   | 等待外部信号（非终态，v1.3） |
| SUCCESS   | "success"   | 执行成功                   |
| FAILED    | "failed"    | 执行失败                   |
| CANCELLED | "cancelled" | 已取消                     |
| SCHEDULED | "scheduled" | 已调度（定时任务）         |

### TaskPriority 优先级

| 优先级   | 值   | 说明               |
| :------- | :--- | :----------------- |
| CRITICAL | 0    | 最高优先级         |
| HIGH     | 1    | 高优先级           |
| NORMAL   | 2    | 普通优先级（默认） |
| LOW      | 3    | 低优先级           |

### 配置选项

#### TaskPoolConfig

```python
from neotask import TaskPoolConfig

config = TaskPoolConfig(
    # 存储配置
    storage_type="memory",      # memory / sqlite / redis
    sqlite_path="neotask.db",   # SQLite 数据库路径
    redis_url=None,             # Redis 连接 URL
    node_id="",                 # 节点标识（默认 hostname-pid，多进程唯一）

    # 执行器配置（也接受 "async"/"thread"/"process"/"class"/"auto" 字符串）
    executor_type="async",      # ExecutorType.ASYNC（默认）
    max_workers=10,             # 最大工作线程数

    # Worker 配置
    worker_concurrency=10,      # 并发 Worker 数
    prefetch_size=20,           # 预取任务数量

    # 多进程角色（v1.9）：worker 进程关闭维护/事件消费/启动恢复
    maintenance_enabled=True,
    event_dispatcher_enabled=True,
    startup_recovery_enabled=True,
    shutdown_drain_scope="shared",  # shared（单进程）/ local（多进程）
    enable_prefetch=True,       # 是否启用预取
    task_timeout=None,          # 任务超时时间（秒），None 表示不超时

    # 人工介入（v1.3）
    waiting_timeout=None,       # 等待信号默认超时（秒），None/0 表示不超时
    waiting_scan_interval=30.0, # 等待超时扫描间隔（秒），<=0 关闭后台扫描

    # 队列配置
    queue_max_size=10000,       # 队列最大长度
    priority_levels=4,          # 优先级级别数

    # 事件总线背压（默认无界，保持向后兼容）
    event_queue_max_size=None,  # 待处理事件队列上限；None 不设硬上限
    event_overflow_policy="drop",  # 队列满时策略，目前仅支持 drop（丢弃并计数告警）
    event_slow_handler_threshold=1.0,  # 单回调耗时告警阈值（秒）

    # 锁配置
    lock_type="memory",         # memory / redis
    lock_timeout=30,            # 锁超时时间

    # 重试配置
    max_retries=3,              # 最大重试次数
    retry_delay=1.0,            # 重试延迟（秒）

    # 高可用配置
    enable_reclaimer=True,      # 任务回收器
    reclaimer_interval=30.0,    # 回收扫描间隔（秒）
    enable_heartbeat=True,      # 节点心跳
    heartbeat_interval=5,       # 心跳间隔（秒）
    heartbeat_timeout=20,       # 心跳超时（秒）
    enable_dead_letter=True,    # 死信队列
    dead_letter_max_size=10000,
    dead_letter_ttl=604800,     # 死信保留时间（秒，默认 7 天）

    # 监控配置
    enable_metrics=True,        # 启用指标收集
    enable_health_check=True,   # 启用健康检查
    enable_reporter=False,      # 启用上报器
)
```

#### SchedulerConfig

```python
from neotask import SchedulerConfig

config = SchedulerConfig(
    storage_type="memory",      # memory / sqlite / redis
    sqlite_path="neotask.db",   # SQLite 数据库路径
    redis_url=None,             # Redis 连接 URL
    worker_concurrency=10,      # 并发 Worker 数
    max_retries=3,              # 最大重试次数
    retry_delay=1.0,            # 重试延迟（秒）
    enable_persistence=True,    # 启用周期任务持久化（默认开启；memory 存储会告警）
    scan_interval=1.0,          # 调度循环扫描间隔（秒）
    enable_time_wheel=False,    # 启用时间轮（高精度延时）
    time_wheel_slots=60,        # 时间轮槽位数
    time_wheel_tick=1.0,        # 时间轮滴答间隔（秒）
    default_max_runs=None,      # 周期任务默认最大执行次数
    default_missed_policy="skip",  # ignore / run_once / catch_up / skip
    event_queue_max_size=None,  # 事件队列上限（透传至内部 TaskPool，None 无界）
    event_overflow_policy="drop",  # 事件队列满时策略
    event_slow_handler_threshold=1.0,  # 事件慢回调告警阈值（秒）
)
```


#### 停机与恢复语义

`shutdown(graceful=True)` 先禁用队列、等待已入队任务排空，再停止 Worker；`graceful=False`
直接停止调度与 Worker，不主动改写任务状态。两种模式的恢复边界：

| 任务状态 | 优雅停机（默认） | 非优雅停机 / 进程崩溃 | 重启后行为 |
| :--- | :--- | :--- | :--- |
| `pending`（已入队） | 等待执行完成 | 保留在持久队列 | 持久队列恢复后继续执行（memory 后端随进程丢失） |
| `running` | 等待当前执行完成 | 执行被中断，存储可能保持 `running` | 不保证自动重跑；由回收器按节点视图回收或手动 `retry` |
| `waiting` | 不执行、不取消 | 保持 `waiting` | 保持 `waiting`，不自动执行；`signal` 后重新入队 |
| 未到期延时任务 | 默认保留；`drain_delayed_on_shutdown=True` 时立即执行 | 保留在延时队列 / 时间轮 | 按原到期时间继续等待 |
| 周期任务 / Cron | 只停止调度，不补跑 | 定义保留在存储 | 重启后恢复定义并按 `next_run` 继续 |
| `create_pending_task()` 显式任务 | 不执行 | 不执行 | 不自动执行；`get_metrics()["unenqueued_pending"]` 计数可见 |

> `waiting` 任务在停机时既不会被 drain 也不会被取消：它不属于“已入队待执行”，
> 恢复后仍需外部 `signal` 才能继续。以上矩阵由
> `tests/integration/test_shutdown_recovery_matrix.py` 回归覆盖。



## 版本与展望


### 当前能力（截至 v1.11.0）

- ✅ 即时任务队列（优先级、并发控制、批量提交）
- ✅ 内存/SQLite/Redis 存储；周期任务持久化与跨重启恢复
- ✅ 延时 / 固定间隔 / Cron 调度，可选时间轮加速
- ✅ 同步/异步双 API，跨节点结果等待
- ✅ 事件总线、指标收集、健康检查、进度上报
- ✅ 分布式锁、节点心跳、故障任务回收、死信队列
- ✅ 断点续跑、成本上报、父子任务关联、本地上下文存储、自定义失败原因（v1.1）
- ✅ 轻量监控快照 `get_metrics()` 与周期推送 `on_metrics()`（v1.2）
- ✅ 人工介入：`WAITING` 状态、`wait_for_signal()` / `pool.signal()`、等待超时（v1.3）
- ✅ 三后端稳定的 `created_at DESC, task_id ASC` 列表分页与 `list_recent()`（v1.4）
- ✅ 嵌入式单节点操作台：任务详情 + signal / cancel / retry，JSON + 同源校验 + 可选 token + 审计日志（v1.4）
- ✅ Prometheus 导出器 `MetricsExporter` 与 `neotask[metrics]` extra（v1.4）
- ✅ 停机 / 崩溃恢复行为矩阵与“未入队 pending”指标（v1.4）
- ✅ 可选 Web UI（`pip install neotask[ui]`）
- ✅ 单父任务依赖与链式提交、重试策略、任务解释与 PENDING 优先级调整（v1.11）

### 发展路线图

```mermaid
timeline
    title NeoTask 发展路线图

    section v0.1 基础
        即时任务 : TaskPool入口
                 : 优先级队列
                 : 内存/SQLite存储

    section v0.2 可观测性
        监控能力 : EventBus事件总线
                 : MetricsCollector
                 : 健康检查

    section v0.3 定时调度
        调度能力 : TaskScheduler入口
                 : 延时执行/时间轮
                 : 周期任务与Cron表达式

    section v0.4 分布式
        分布式基础 : Redis共享队列
                   : 分布式锁
                   : 节点管理与分片

    section v0.5 性能优化
        吞吐提升 : 预取机制
                 : 批量操作
                 : 连接池复用

    section v1.0 高可用
        可靠性 : 看门狗续期
               : 超时检测
               : 故障任务回收/死信队列

    section v1.1 本地能力
        执行增强 : 断点续跑
               : 成本上报
               : 父子关联/本地上下文存储
               : 自定义失败原因

    section v1.2 性能与监控
        性能优化 : 批量写优化
               : 查询索引
               : 进度节流
               : get_metrics 快照与周期推送

    section v1.3 人工介入
        已交付 : WAITING 等待状态
               : task.waiting / task.signal_received
               : 信号唤醒与 checkpoint 续跑

    section v1.4 导出与可靠性
        已交付 : 任务列表稳定分页
               : 单节点操作台（signal/cancel/retry）
               : Prometheus 导出器（可选）
               : 停机与崩溃恢复矩阵

    section v2.0 NeoFlow 执行面
        已交付 : 任务入站（TaskSource / TaskConsumer）
               : 事件与状态上报（EventSink / EventReporter）
               : 实例注册与能力/资源上报（InstanceRegistry）
               : 控制消息处理（取消 / 任务级暂停恢复）
               : 执行协调主动端口（Lease / Checkpoint / Inventory）
               : HTTPS Webhook 出站/注册与多目标隔离
               : 指标/Prometheus 与结构化日志
```

### 能力矩阵

| 能力 | 状态 | 所在模块 |
| :--- | :--- | :--- |
| TaskPool 即时任务 / 优先级 / 批量提交 | ✅ 已交付 | `api/task_pool.py` |
| TaskScheduler 延时 / 周期 / Cron | ✅ 已交付 | `api/task_scheduler.py`、`scheduler/` |
| 内存 / SQLite / Redis 存储 | ✅ 已交付 | `storage/` |
| 周期任务持久化与跨重启恢复 | ✅ 已交付 | `scheduler/periodic.py`、`storage/periodic.py` |
| 事件总线 / 指标 / 健康检查 / 进度上报 | ✅ 已交付 | `event/`、`monitor/` |
| 预取、批量操作、连接池复用 | ✅ 已交付 | `worker/prefetcher.py`、`utils/redis_compat.py` |
| 分布式锁 / 看门狗续期 | ✅ 已交付 | `lock/` |
| 节点心跳 / 任务回收 / 死信队列 | ✅ 已交付 | `core/heartbeat.py`、`worker/reclaimer.py`、`queue/dead_letter.py` |
| 分片路由（一致性哈希 / 取模 / 范围） | ✅ 已交付 | `distributed/sharding.py` |
| 断点续跑 / 成本上报 / 本地上下文 | ✅ 已交付（v1.1） | `core/checkpoint.py`、`core/cost.py`、`storage/` |
| 监控快照 `get_metrics` / 周期推送 `on_metrics` | ✅ 已交付（v1.2） | `api/task_pool.py`、`monitor/` |
| Web UI 监控面板（可选 extra） | ✅ 已交付 | `web/` |
| 人工介入（WAITING 状态 / 信号唤醒） | ✅ 已交付（v1.3） | `core/signal.py`、`core/lifecycle.py` |
| 稳定列表分页 / Prometheus 导出 / 单节点操作台 | ✅ 已交付（v1.4） | `storage/`、`contrib/prometheus.py`、`web/server.py` |
| 流式结果回收 `iter_results_async` / `as_completed` | ✅ 已交付（v1.13 C1） | `core/wait.py`、`api/task_pool.py`、`api/task_scheduler.py`、`core/engine.py` |
| 预算护栏 `max_cost` / `max_tokens` / `BUDGET_EXCEEDED` / `remaining_budget()` | ✅ 已交付（v1.13 C2）；✅ 链级 / Session 预算作用域（v1.14 P2，待发版） | `models/task.py`、`models/task_fields.py`、`core/budget.py`、`core/lifecycle.py`、`core/dispatcher.py`、`worker/pool.py`、`core/explain.py`、`storage/` |
| 重试分类 `NonRetryableError` / `report_failure(..., retryable=True)` | ✅ 已交付（v1.13 C3） | `common/exceptions.py`、`core/failure.py`、`worker/pool.py`、`core/explain.py`、`contracts/helpenx.py` |
| 智能体实践文档 / 示例 37–39 | ✅ 已交付（v1.13 C4，不改核心） | `docs/agent-embedding.md`、`examples/37_streaming_results.py`、`38_budget_guard.py`、`39_retry_classification.py` |
| NeoFlow 执行面接入（Redis Streams + HTTPS Webhook + 执行协调主动端口 + 多目标 + 指标） | 🚧 待发布（v2.0，C1–C6 已实现；真实 NeoFlow 0.3 联调 5 例通过） | `flow/integration.py`、`flow/inbound/consumer.py`、`flow/outbound/reporter.py`、`flow/registry.py`、`flow/execution.py`、`flow/adapters/redis_stream.py`、`flow/adapters/webhook.py`、`flow/metrics.py`、`flow/storage/` |

------

## 典型应用场景

| 场景                   | 说明                         | 推荐配置                | 使用入口      |
| :--------------------- | :--------------------------- | :---------------------- | :------------ |
| **AI 文生图/视频生成** | 耗时任务排队，避免阻塞主流程 | `worker_concurrency=3`  | TaskPool      |
| **批量文件处理**       | 转码、压缩、上传等批量操作   | `worker_concurrency=10` | TaskPool      |
| **网页爬虫调度**       | 分布式爬取，防止被封         | `storage_type="redis"`  | TaskPool      |
| **定时报表发送**       | 每天9点发送日报              | `cron="0 9 * * *"`      | TaskScheduler |
| **延迟通知**           | 用户操作后5分钟发送提醒      | `delay_seconds=300`     | TaskScheduler |
| **心跳检测**           | 每30秒检测服务健康状态       | `interval_seconds=30`   | TaskScheduler |
| **后台数据分析**       | 夜间执行数据聚合任务         | `cron="0 2 * * *"`      | TaskScheduler |

------

## 性能参考

| 配置                       | 吞吐量       | 平均延迟 | 说明       |
| :------------------------- | :----------- | :------- | :--------- |
| 单 Worker，任务耗时 100ms  | ~10 tasks/s  | ~100ms   | 基础配置   |
| 10 Workers，任务耗时 100ms | ~100 tasks/s | ~110ms   | 推荐配置   |
| 50 Workers，任务耗时 100ms | ~500 tasks/s | ~120ms   | 高性能配置 |

*注：实际性能受 CPU 核心数、任务复杂度、存储 I/O 影响；内存后端的空操作吞吐实测参见 [性能基准测试](性能基准测试.md)*

------

## 贡献指南

### 开发环境设置

```python
# 克隆仓库
git clone https://github.com/neopen/neotask.git
cd neotask

# 创建虚拟环境
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 安装开发依赖
pip install -e ".[dev]"

# 运行测试
pytest tests/

# 查看测试覆盖率
pytest --cov=src/neotask tests/

# 运行特定模块测试
pytest tests/test_task_pool.py -v
pytest tests/test_task_scheduler.py -v
```

### 项目结构

```
neotask/
├── __init__.py            # 包入口，导出公共 API
├── api/                   # TaskPool / TaskScheduler
├── benchmark.py           # 轻量性能自测入口（python -m neotask.benchmark）
├── cli/                   # 命令行入口
├── common/                # 日志、异常、常量
├── config/                # 配置加载
├── contrib/               # 第三方集成
├── core/                  # 生命周期、分发器、Future、心跳
├── distributed/           # 节点管理、协调器、分片
├── event/                 # 事件总线与内置处理器
├── executor/              # 异步/线程/进程/类执行器与工厂
├── lock/                  # 内存/Redis 锁、看门狗
├── models/                # 任务、配置、周期任务模型
├── monitor/               # 指标收集、健康检查、上报
├── queue/                 # 优先级/延迟队列、队列调度器、死信队列
├── scheduler/             # Cron 解析、周期任务管理器、时间轮
├── storage/               # 内存/SQLite/Redis 仓储、周期任务存储
├── utils/                 # 专用事件循环、Redis/SQLite 代理、日志工具
├── web/                   # 可选 Web UI（neotask[ui]）
└── worker/                # Worker 池、监督者、预取、任务回收
```



### 贡献流程

1. Fork 项目仓库
2. 创建特性分支：`git checkout -b feature/amazing_feature`
3. 提交更改：`git commit -m 'Add amazing feature'`
4. 推送分支：`git push origin feature/amazing_feature`
5. 提交 Pull Request

### 代码规范

- 遵循 [PEP 8](https://peps.python.org/pep-0008/) 代码风格
- 添加适当的 [类型注解](https://peps.python.org/pep-0484/)
- 编写单元测试覆盖新功能（覆盖率 ≥ 80%）
- 更新相关文档和示例代码
- 提交信息遵循 [Conventional Commits](https://www.conventionalcommits.org/)

### 测试要求

```sh
# 运行所有测试
pytest tests/

# 运行特定模块测试
pytest tests/unit/test_task.py

# 运行手动测试
python examples/01_simple.py
python examples/05_cron_tasks.py
```

## 问题反馈

- **提交 Issue**：https://github.com/neopen/neotask/issues
- **功能建议**：使用 Enhancement 标签
- **Bug 报告**：使用 Bug 标签并提供复现步骤
- **安全漏洞**：请直接发送邮件至作者邮箱

------

## 许可证

Apache License 2.0 - 详见 [LICENSE](../LICENSE) 与 [NOTICE](../NOTICE) 文件

Copyright (c) 2025-2026 neopen

------

## 致谢

感谢所有贡献者和开源社区的支持。

------

## 联系方式

- 项目主页：https://github.com/neopen/neotask
- 作者：NeoPen
- 邮箱：neopen.dev@gmail.com
- 文档：https://pengline.cn/2026/03/0ec8d887591a40c98be76645d33a2f23