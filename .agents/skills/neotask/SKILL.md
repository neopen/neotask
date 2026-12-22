---
name: neotask
description: 轻量级 Python 异步任务队列管理器 — 帮助用户编写使用 neotask 库的代码，支持即时/延时/周期/Cron 任务调度
---

# NeoTask 技能

## 概述

NeoTask 是一个纯 Python 实现的轻量级异步任务队列调度系统。无需部署 Redis/PostgreSQL 等外部服务（基础依赖仅 aiosqlite、croniter），最低支持 Python 3.10。适用于 AI 生成任务、文件处理、定时报表、延迟通知等场景。

**版本**: 1.13.0 | **作者**: neopen | **许可证**: Apache-2.0

## 核心入口

两个主要 API 类：

| 类 | 用途 | 何时使用 |
|---|---|---|
| `TaskPool` | 即时任务池，提交后立即执行 | 后台数据处理、AI 任务异步执行 |
| `TaskScheduler` | 定时任务调度器，延时/周期/Cron | 定时报表、延迟通知、心跳检测 |

### 安装

```bash
pip install neotask           # 基础安装：内存/SQLite 存储、定时调度、事件总线
pip install neotask[redis]    # Redis 分布式支持（redis）
pip install neotask[monitor]  # 系统指标采集（psutil）
pip install neotask[ui]       # Web UI 监控面板
pip install neotask[full]     # 完整功能
```

## TaskPool — 即时任务

### 基本用法

```python
from neotask import TaskPool

async def process(data):
    return {"result": "done", "data": data}

pool = TaskPool(executor=process)
task_id = pool.submit({"id": 123})
result = pool.wait_for_result(task_id)
pool.shutdown()
```

### 上下文管理器

```python
with TaskPool(executor=process) as pool:
    task_id = pool.submit({"data": "value"})
    result = pool.wait_for_result(task_id)
```

### 带配置

```python
from neotask import TaskPool, TaskPoolConfig

config = TaskPoolConfig(
    storage_type="sqlite",
    worker_concurrency=10,
    max_retries=3,
    retry_delay=5,
    task_timeout=300,
    queue_max_size=10000,
)

pool = TaskPool(executor=process, config=config)
```

### TaskPoolConfig 参数

| 参数 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `storage_type` | str | `"memory"` | 存储后端：`memory` / `sqlite` / `redis` |
| `sqlite_path` | str | `"/data/neotask.db"` | SQLite 数据库路径 |
| `redis_url` | str | `None` | Redis 连接 URL |
| `worker_concurrency` | int | `10` | 并发 Worker 数量 |
| `max_retries` | int | `3` | 失败重试次数 |
| `retry_delay` | float | `1.0` | 重试延迟（秒） |
| `task_timeout` | float | `None` | 任务超时（秒），`None` 表示不超时 |
| `prefetch_size` | int | `20` | 预取任务数 |
| `queue_max_size` | int | `10000` | 队列最大容量 |
| `executor_type` | str | `"async"` | 执行器类型：`async` / `thread` / `process` / `class` / `auto` |
| `lock_type` | str | `"memory"` | 锁类型 |
| `enable_metrics` | bool | `True` | 启用指标收集 |
| `enable_health_check` | bool | `True` | 启用健康检查 |
| `enable_reporter` | bool | `False` | 启用指标报告 |

### 提交任务

```python
# 提交任务
task_id = pool.submit(data, priority=2, delay=0, ttl=3600)

# 批量提交
task_ids = pool.submit_batch([{"id": 1}, {"id": 2}, {"id": 3}])

# 异步提交
task_id = await pool.submit_async(data, priority=2)

# 优先级：0 (CRITICAL，最高) → 3 (LOW，最低)，默认 2 (NORMAL)
```

### 获取结果

```python
# 阻塞等待（跨节点任务同样适用）
result = pool.wait_for_result(task_id, timeout=300)

# 查询状态
status = pool.get_status(task_id)  # 'pending' / 'running' / 'success' / 'failed' / 'cancelled'

# 查询结果
info = pool.get_result(task_id)    # {task_id, status, result, error, ...}
```

### 事件回调

```python
async def on_created(event):
    print(f"Task created: {event.task_id}")

async def on_completed(event):
    print(f"Task completed: {event.task_id}")

pool.on_created(on_created)
pool.on_completed(on_completed)
```

支持的回调：`on_created`, `on_started`, `on_completed`, `on_failed`, `on_cancelled`, `on_progress`

### 进度上报

```python
from neotask import report_progress

async def transcode(data):
    await report_progress(0.2, "探测中")
    await report_progress(0.8, "转码中")
    return {"ok": True}

async def on_progress(event):
    print(f"{event.task_id}: {event.data['progress']:.0%} {event.data['message']}")

pool.on_progress(on_progress)
```

线程执行器中用 `report_progress_sync()`；任务上下文之外调用是安全空操作（返回 `False`）。
进度同时写回任务记录（`get_task(task_id)["progress"]`），任务成功时收敛为 `1.0`。

### 任务管理

```python
pool.cancel(task_id)   # 取消任务
pool.retry(task_id)    # 重试失败的任务
pool.delete(task_id)   # 删除任务
pool.pause()           # 暂停处理新任务
pool.resume()          # 恢复处理
pool.clear_queue()     # 清空队列
```

### 任务依赖与执行策略（v1.11）

```python
from neotask import RetryPolicy, TaskPool, TaskPoolConfig

async def stage(data):
    previous = data.get("__parent_result__")
    return {"stage": data["stage"], "previous": previous}

with TaskPool(stage, TaskPoolConfig.memory()) as pool:
    # 单父依赖：父成功后才释放子任务；阻塞期间子任务为 PENDING 且未入队
    parent_id = pool.submit({"stage": "fetch"})
    child_id = pool.submit({"stage": "transform"}, depends_on=parent_id)

    # 链式提交 + 父结果注入 + 每段独立重试策略
    task_ids = pool.submit_chain(
        [
            {"data": {"stage": "draft"}},
            {
                "data": {"stage": "review"},
                "retry_policy": RetryPolicy(
                    max_retries=3, delay=1.0, backoff="exponential", max_delay=10.0
                ),
            },
            {"data": {"stage": "publish"}},
        ],
        inject_parent_result=True,
        idempotency_key="agent-run-42",
    )

    # 解释任务：稳定 schema v1（不含 data/result）
    info = pool.explain_task(task_ids[1])
    # {schema_version, task_id, status, priority, node_id, queue, dependency,
    #  retry, last_error, suggestions}

    # 仅 PENDING、用户优先级 0–3；best-effort 重排队列，不抢占 RUNNING
    pool.update_priority(task_ids[0], 1)
```

- `depends_on=parent_id` 等价于 `parent_task_id=parent_id, parent_trigger="success"`；父失败/取消/缺失以 `PARENT_FAILED / PARENT_CANCELLED / PARENT_MISSING` 传播，父结果通过保留键 `data["__parent_result__"]` 注入（业务不要占用 `__inject_parent_result__` / `__parent_result__`）。
- `RetryPolicy(max_retries, delay, backoff, max_delay)`：`fixed` = delay，`linear` = delay * attempt（默认，兼容旧行为），`exponential` = delay * 2^(attempt-1)，全部受 `max_delay` 封顶；无 jitter；与显式 `max_retries`/`retry_delay` 冲突抛 `InvalidTaskFieldError`。
- 单父、线性、同存储：单机多进程 Redis 可用，不保证跨主机；Memory 仅进程内，SQLite 单写入者；不是 DAG。延迟/周期入口不接受依赖与 `retry_policy`，周期任务实例不可作为依赖父。
- 阻塞子任务仍计入 `PENDING`，用 `explain_task(task_id)["dependency"]["blocked"]` 判断。

### 生产预设与等待（v1.12）

```python
from neotask import TaskPool, TaskPoolConfig, SchedulerConfig

config = TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db")
# Redis 预设自动 lock_type="redis"；持久化事件需显式 durable_events=True
# redis_cfg = TaskPoolConfig.production("redis", redis_url="redis://127.0.0.1:6379/0")
# scheduler_config = SchedulerConfig.production("sqlite", sqlite_path="data/tasks.db")

with TaskPool(handler, config) as pool:
    ids = [pool.submit({"job": i}) for i in range(3)]
    first = pool.wait_any(ids, timeout=30)   # 首个终态任务的结果视图，空/全缺失为 None
    views = pool.wait_all(ids, timeout=30)   # 与 v1.7 契约一致
```

- `production` 仅接受 `sqlite` / `redis`（拒绝 memory）；`durable_events=True` 开启持久化事件并固定 `running_persist_delay=0`；其余字段保持默认，用 `dataclasses.replace` 定制。
- `wait_all` 本地由完成通知唤醒（memory/sqlite 不再整批轮询，Redis 保留 0.05s 跨进程回查），返回结构与超时语义不变。
- `wait_any[_async]`：返回首个终态任务的结果视图（失败/取消同样正常返回视图）；缺失忽略、空/全缺失返回 `None`；超时抛 `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`）且不取消任务；`TaskScheduler` 转发 `wait_all` / `wait_any`。
- 流式回收（v1.13 C1）：`iter_results_async(task_ids, timeout=None)`（异步生成器，`TaskPool` / `TaskScheduler` / `TaskEngine`）与 `as_completed(task_ids, timeout=None)`（同步迭代，`TaskPool` / `TaskScheduler`；pool 事件循环线程内调用抛 `RuntimeError`）按完成顺序逐条产出结果视图；去重保序、缺失忽略、失败/取消同样产出视图；共享截止超时抛 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`）且不取消任务；提前退出请关闭流释放监听器。`wait_all` / `wait_any` 契约不变。
- 预算护栏（v1.13 C2）：任务级 `max_cost` / `max_tokens`（非负有限数 / 非负整数，bool、负数、NaN/Inf 抛 `InvalidTaskFieldError`），可在 `submit[_async]` / `submit_many` / `submit_batch` 条目 / `submit_chain` / `create_pending_task` 及 `TaskScheduler` 对应入口设置；在 `apply_cost`（成本上报/任务收尾）单点按**严格大于**判定，越界以 `FAILED` + `BUDGET_EXCEEDED`（`retryable=false`、`failure_reason="budget_exceeded"`）终结，保留已累计成本、不自动重试、不进死信；终态任务追加成本不改写状态/错误。协作式，不强制中断在途调用；执行体内用 `neotask.remaining_budget()` 查询只读快照（async / thread；process 改用 `pool.report_cost` 上报）；`explain_task` 仅在配置预算时附加可选 `budget` 段（`schema_version` 保持 1）。

```python
from neotask import remaining_budget, report_cost

async def call_model(data):
    await report_cost(tokens_in=800, tokens_out=200, estimated_cost=0.18)
    snap = remaining_budget()  # 只读快照；无预算或上下文外为 None
    return {"ok": True, "exceeded": bool(snap and snap["exceeded"])}

pool.submit({"prompt": "..."}, max_cost=0.5, max_tokens=10_000)
```
- 重试分类（v1.13 C3）：异常分三档——普通异常按 `HANDLER_ERROR`（`retryable=true`）走自动重试直到耗尽进死信；执行体抛 `NonRetryableError` 直接 `FAILED`（`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=false`、`failure_reason=None`，不重试、不进死信、`retry_count` 不变）；`neotask.report_failure(reason, detail="", *, retryable=False)` 默认行为不变（`BUSINESS_FAILURE`、`retryable=false`、零重试零死信），`retryable=True` 时进入既有自动重试/退避与死信链路并保留 `failure_reason`（重试成功清除）。`pool.report_failure[_async]` / `TaskScheduler.report_failure[_async]` 不提供 `retryable` 参数（仅直接终态）；`explain_task` 对 `NON_RETRYABLE_ERROR` 给出确定性建议，HelpenX 契约映射为 `PERMANENT / retryable=false`。

```python
from neotask import NonRetryableError, report_failure

async def call_model(data):
    if not data.get("prompt"):
        raise NonRetryableError("invalid prompt")
    if data.get("upstream_busy"):
        report_failure("upstream_busy", "429", retryable=True)
        return {"retried": True}
    return {"ok": True}
```
- 执行器路由与进程内 fan-in 是示例配方（`examples/35_executor_routing.py`、`36_local_fan_in.py`），核心不新增执行器选择字段或核心多父依赖；SQLite 写批处理仅完成剖析，v1.12 未实现。
- NeoFlow 执行面接入（v2.0，可选 `neotask[flow]`）：`FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))` 在 `start()` 前装配入站 `TaskSource/TaskConsumer`（SQLite/Redis，先持久化再 ACK、查重、控制与任务级 `PAUSED` 暂停/恢复）、出站 `EventSink/EventReporter`（需 `EventStoreConfig(enabled=True)`；按 `(target_id, event_id)` Delivery State 至少一次、退避/死信/重放；`FlowConfig.extra_outbounds` 多目标隔离）、`RegistryReporter` 与 `ExecutionReporter`（Lease 续期/Checkpoint/Inventory）。传输适配器：`flow/adapters/redis_stream.py`（NeoFlowAdapter）、`flow/adapters/webhook.py`（标准库 HTTPS Webhook：TLS 证书/主机名校验、防 SSRF/DNS rebinding、不跟随重定向、凭证仅请求头）。观测：`await integration.collect_metrics()` / `render_metrics()`；示例 `examples/40_flow_mixed_transport.py`、`41_flow_port_resilience.py`；未 attach 时 1.x 零额外开销。升级见 `docs/neotask-v2.0-upgrade-guide.md`。

### 智能体实践（v1.13 C4 已实现）

流式回收（C1）、预算护栏（C2）、重试分类（C3）与智能体实践文档/示例（C4）均已可用：

- 实践文档：`docs/agent-embedding.md` 第 15 节（流式消费、预算护栏、重试分类、产物引用、取消边界、追踪透传，含选型与边界建议）。
- 可运行示例：`examples/37_streaming_results.py`（`as_completed` / `iter_results_async`）、`38_budget_guard.py`（SQLite 预算护栏与 `remaining_budget()`）、`39_retry_classification.py`（普通异常 / `NonRetryableError` / `report_failure(..., retryable=True)`），均内置断言并打印 `断言通过`。

新增示例请参考 `example-creator` skill；37–41 编号已占用。

### 统计与监控

```python
stats = pool.get_stats()
# {queue_size, total, pending, running, completed, failed, cancelled, success_rate}

pool.get_queue_size()
pool.get_worker_stats()
pool.get_health_status()
```

## TaskScheduler — 定时任务

### 基本用法

```python
from neotask import TaskScheduler

scheduler = TaskScheduler(executor=process)

# 延时任务
scheduler.submit_delayed(data, delay_seconds=60)

# 周期任务
scheduler.submit_interval(data, interval_seconds=300)

# Cron 任务
scheduler.submit_cron(data, "0 9 * * *")  # 每天 9 点

scheduler.shutdown()
```

### SchedulerConfig 参数

```python
from neotask import SchedulerConfig

config = SchedulerConfig(
    storage_type="sqlite",
    worker_concurrency=5,
    max_retries=3,
    scan_interval=1.0,            # 调度扫描间隔
    enable_periodic_manager=True, # 周期任务管理器
    enable_time_wheel=True,       # 时间轮
    time_wheel_slots=60,          # 时间轮槽位数
    time_wheel_tick=1.0,          # 时间轮滴答间隔
)

scheduler = TaskScheduler(executor=process, config=config)
```

### 延时任务

```python
# 60 秒后执行
task_id = scheduler.submit_delayed(data, delay_seconds=60)

# 指定时间点执行
from datetime import datetime, timedelta
execute_at = datetime.now() + timedelta(hours=2)
task_id = scheduler.submit_at(data, execute_at)
```

### 周期任务

```python
# 每 5 分钟执行
task_id = scheduler.submit_interval(data, interval_seconds=300)

# 参数选项
task_id = scheduler.submit_interval(
    data,
    interval_seconds=300,
    run_immediately=True,   # 是否立即执行第一次
    max_runs=100,           # 最大执行次数
    name="daily_report"     # 任务名称
)
```

### Cron 任务

```python
# 标准 5 字段 Cron 表达式（分 时 日 月 周）
scheduler.submit_cron(data, "0 9 * * *")     # 每天 9:00
scheduler.submit_cron(data, "*/5 * * * *")   # 每 5 分钟
scheduler.submit_cron(data, "0 2 * * 1")     # 每周一凌晨 2:00
scheduler.submit_cron(data, "0 0 1 * *")     # 每月 1 号

# 预定义表达式也支持
scheduler.submit_cron(data, "@hourly")
scheduler.submit_cron(data, "@daily")
scheduler.submit_cron(data, "@weekly")
```

### 周期任务管理

```python
scheduler.pause_periodic(task_id)       # 暂停
scheduler.resume_periodic(task_id)      # 恢复
scheduler.cancel_periodic(task_id)      # 取消
tasks = scheduler.get_periodic_tasks()  # 查询所有
task = scheduler.get_periodic_task(id)  # 查询单个
```

### 委托方法（与 TaskPool 相同）

```python
scheduler.submit(data, priority=2)
scheduler.wait_for_result(task_id, timeout=300)
scheduler.get_status(task_id)
scheduler.cancel(task_id)
scheduler.retry(task_id)
scheduler.get_stats()
```

## 存储后端选择

| 后端 | 适用场景 | 持久化 | 分布式 |
|---|---|---|---|
| `memory` | 开发、测试 | ❌ | ❌ |
| `sqlite` | 单机部署 | ✅ | ❌ |
| `redis` | 生产、高可用 | ✅ | ✅ |

## 常见模式

### 模式 1：后台任务处理

```python
async def handle_request(image_data):
    pool = TaskPool(executor=generate_image)
    task_id = pool.submit({"prompt": "a sunset"})
    return {"task_id": task_id, "status_url": f"/status/{task_id}"}
```

### 模式 2：定时报表

```python
scheduler = TaskScheduler(executor=send_report)
scheduler.submit_cron(
    {"report_type": "daily"},
    "0 9 * * *",
    name="morning_report"
)
```

### 模式 3：重试与容错

```python
config = TaskPoolConfig(
    max_retries=3,
    retry_delay=10,
    task_timeout=60,
)
pool = TaskPool(executor=unreliable_api, config=config)
```

### 模式 4：事件驱动

```python
async def on_failed(event):
    await send_alert(f"Task {event.task_id} failed: {event.data}")

pool.on_failed(on_failed)
```

### 模式 5：分布式锁保护临界区

```python
task_id = pool.submit({"resource": "shared_file"})
if pool.acquire_lock(task_id, ttl=60):
    try:
        result = pool.wait_for_result(task_id)
    finally:
        pool.release_lock(task_id)
```

### 模式 6：FastAPI 集成（使用 TaskEngine）

```python
from fastapi import FastAPI
from neotask import TaskEngine

app = FastAPI()
engine = TaskEngine()

@app.on_event("startup")
async def startup():
    await engine.initialize()
    await engine.start()

@app.post("/tasks")
async def create_task(data: dict):
    task_id = await engine.submit(data)
    return {"task_id": task_id}

@app.get("/tasks/{task_id}")
async def get_task(task_id: str):
    return await engine.get_result(task_id)
```

### 模式 7：自定义执行器类

```python
class ImageProcessor:
    def __init__(self, model_path):
        self.model = load_model(model_path)

    def execute(self, data):
        return self.model.process(data["image"])

from neotask import ExecutorType
config = TaskPoolConfig(executor_type="class")
pool = TaskPool(executor=ImageProcessor("model.onnx"), config=config)
```

## TaskEngine — 纯异步入口

`TaskEngine` 是 `TaskPool` 的低级替代品，适合已在 async 上下文中的场景。不创建隐式事件循环线程，所有 API 均为 async。

```python
from neotask import TaskEngine, EngineConfig

config = EngineConfig(
    storage_type="sqlite",
    worker_concurrency=10,
    max_retries=3,
)

engine = TaskEngine(config=config)
await engine.initialize()
await engine.start()

task_id = await engine.submit({"data": "value"})
result = await engine.wait(task_id, timeout=300)

await engine.stop()
```

**TaskEngine vs TaskPool 选择：**
| 场景 | 推荐 |
|---|---|
| 同步代码调用、简单脚本 | `TaskPool` |
| 已有 async 运行时（FastAPI、asyncio 应用） | `TaskEngine` |
| 需要细粒度控制启停顺序 | `TaskEngine` |
| 需要同步+异步双 API | `TaskPool` |

## 执行器类型

```python
from neotask import ExecutorFactory, ExecutorType

# 自动检测（根据函数签名选择）
executor = ExecutorFactory.create(func=my_func, executor_type=ExecutorType.AUTO)

# 显式指定
ExecutorFactory.create(func=my_func, executor_type=ExecutorType.ASYNC)    # 纯 async
ExecutorFactory.create(func=my_func, executor_type=ExecutorType.THREAD)   # 阻塞 I/O
ExecutorFactory.create(func=my_func, executor_type=ExecutorType.PROCESS)  # CPU 密集
ExecutorFactory.create(func=my_obj, executor_type=ExecutorType.CLASS)     # 有 execute() 方法的对象
```

| 类型 | 适用场景 | 说明 |
|---|---|---|
| `AUTO` | 默认推荐 | 根据函数签名自动选择 |
| `ASYNC` | 异步 I/O | 零线程开销，直接 await |
| `THREAD` | 同步阻塞 I/O | ThreadPoolExecutor |
| `PROCESS` | CPU 密集计算 | 绕过 GIL，需 cloudpickle |
| `CLASS` | 有状态 worker | 对象需有 `execute()` 方法 |

**TaskPool 中指定执行器类型：**
```python
config = TaskPoolConfig(executor_type="thread", max_workers=10)
pool = TaskPool(executor=my_sync_func, config=config)
```
`executor_type` 同时接受 `ExecutorType` 枚举与字符串（`"async"` / `"thread"` / `"process"` / `"class"` / `"auto"`），内部统一转换为枚举；未知值抛 `ValueError`。

## 分布式锁管理

```python
# 获取锁
if pool.acquire_lock(task_id, ttl=30):
    # 执行需要互斥的操作
    ...
    pool.release_lock(task_id)

# 异步版本
locked = await pool.acquire_lock_async(task_id, ttl=30)
```

**锁后端选择：**
```python
from neotask import LockConfig

# 内存锁（单进程）
config = TaskPoolConfig(lock_type="memory")

# Redis 分布式锁（多节点）
config = TaskPoolConfig(
    lock_type="redis",
    redis_url="redis://localhost:6379",
    lock_timeout=30,
)
```

**独立使用 LockManager：**
```python
from neotask import LockManager, LockFactory

lock = LockFactory.create_redis("redis://localhost:6379")
manager = LockManager(lock)

# 上下文管理器（自动续期）
async with manager.lock("resource_key", ttl=30, auto_extend=True):
    await do_critical_work()
```

## EventBus 直接使用

当需要超出 `pool.on_*()` 便利方法之外的灵活事件处理时：

```python
from neotask import EventBus, TaskEvent

bus = EventBus()

@bus.subscribe("task.completed")
async def on_complete(event: TaskEvent):
    print(f"Completed: {event.task_id}")

@bus.subscribe_global
async def log_all(event: TaskEvent):
    print(f"[{event.event_type}] {event.task_id}")

# 生命周期
await bus.start()
await bus.emit(TaskEvent(event_type="task.created", task_id="123", data={}))
await bus.stop()

# 或使用上下文管理器
async with bus:
    await bus.emit(...)
```

**内置处理器：**
```python
from neotask.event.handlers import setup_default_handlers

# 一键注册日志、指标、持久化、通知处理器
setup_default_handlers(event_bus, metrics_collector=metrics)
```

## 分布式组件

> 需要 Redis：`pip install "neotask[redis]"`。采用去中心化对等架构，无 Leader 选举——`Elector` 已于 0.4.1 移除，当前版本不存在。

```python
from neotask import NodeManager, Coordinator, CoordinatorConfig

# 节点管理（自动心跳）
node = NodeManager(redis_url="redis://localhost:6379")
await node.register(metadata={"role": "worker"})
active_nodes = await node.get_active_nodes()

# 负载均衡：需注入 node_manager 与 queue_scheduler
coordinator = Coordinator(
    node_manager=node,
    queue_scheduler=pool.queue_scheduler,
    config=CoordinatorConfig(
        load_balance_strategy="round_robin"  # round_robin | random | least_loaded
    ),
)
target_node = await coordinator.distribute_task(task_id="TSK...", priority=2)
```

**分片策略：**
```python
from neotask import ConsistentHashSharder

sharder = ConsistentHashSharder(nodes=["node-1", "node-2", "node-3"])
shard = sharder.get_shard("task_key_123")  # 一致性哈希路由，返回节点名

# 另有 ModuloSharder / RangeSharder，需从子模块导入
from neotask.distributed.sharding import ModuloSharder, RangeSharder
```

- `ConsistentHashSharder`：`hash_fn` 支持 `md5` / `sha1` / `sha256`（默认）/ `sha3_256`。
- `ModuloSharder`：稳定 md5 取模，同一 key 跨进程/节点结果一致。
- `RangeSharder`：命中闭区间返回索引；高于末尾上界按“尾部溢出”归入最后一个分片；低于首区间或落在空洞返回 `-1`。

## Web UI 监控面板

```python
from neotask.web.server import WebUIServer

server = WebUIServer(scheduler, host="127.0.0.1", port=8080)
server.start()   # 在后台守护线程中启动 uvicorn
# 访问 http://127.0.0.1:8080
server.stop()
```

安装依赖：`pip install neotask[ui]`

## 限制与约束

- 单任务最大数据量：10MB
- 内存模式最大并发：1000
- 超时范围：1-3600 秒
- 优先级范围：0-3（0 最高，3 最低；v1.9 系统保留带不对用户开放）
- 任务依赖：单父、线性、同存储；不提供多父扇入 / 条件边 / 跨节点 DAG
- 多任务等待：`wait_all` / `wait_any` 仅等待终态；`wait_any` 超时抛 `WaitAnyTimeoutError` 且不取消任务；不做通用事件聚合引擎
- 最大延迟：30 天

## 向用户询问

当用户请求不明确时，依次澄清：

1. **任务类型**：即时 / 延时 / 周期 / Cron？
2. **执行内容**：同步函数还是异步函数？CPU 密集还是 IO 密集？
3. **部署规模**：单机 (memory/sqlite) 还是分布式 (redis)？
4. **持久化需求**：需要任务持久化吗？
5. **重试策略**：失败后需要重试吗？几次？间隔多久？

## 代码生成规范

- 始终先 `from neotask import TaskPool, TaskScheduler` 导入
- executor 可以是同步函数（自动包装为异步）或异步函数
- 推荐使用上下文管理器 `with TaskPool(...) as pool:` 模式
- 按时调用 `shutdown()` 或使用 `with` 语句自动清理
- 使用异步 executor 以获得最佳性能
- 生产环境推荐 `storage_type="sqlite"` 持久化

## v1.9 运维与多进程

- 运维 CLI：`neotask deadletters list|count|status|replay|purge`、`neotask diagnose`、
  `neotask worker` / `neotask worker status --state-file FILE`。
- 多进程：`workers > 1` 仅支持 Redis；control 进程负责周期任务、维护扫描与事件消费者，
  worker 只执行任务。SQLite 仍单写入者。
- 逻辑备份/迁移：`neotask backup` / `restore` / `migrate`（仓库内 `scripts/storage_*.py` 为兼容入口）；
  事件存储与幂等记录不在归档范围。
- 详见 `docs/neotask-v1.9-plan.md` 与 `docs/neotask-multiprocess-deployment.md`。
