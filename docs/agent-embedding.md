# NeoTask 智能体嵌入指南（v1.12–v1.14 / v2.0）

NeoTask 是嵌入宿主进程的执行 SDK，不是独立服务。本文面向智能体/工作流宿主，说明
v1.10–v1.12 的等待（含 `wait_any`）、上下文、进度、快照、限流、生产预设与扩展配方，
以及 v1.13.0 已发布的流式结果回收（C1）、预算护栏（C2）、重试分类（C3）
与智能体实践章节及示例（C4，`examples/37`–`39`），并补充 v1.14 的验证 / 反思配方
（`@with_verifier`，`examples/42_verify_reflect_recipe.py`）；第 16 节说明 v2.0 可选的
NeoFlow 执行面接入（`neotask.flow`）。

> NeoTask 不发布官方 Docker 镜像、Compose 或 Helm Chart；容器化由宿主应用自行完成。
> 跨节点聚合 UI、分布式令牌桶与完整 DAG 仍归 2.0 或可选伴随包。

> 嵌入 HelpenX 智能体（PenShot、PenGen 等）时，请使用底座统一提供的
> `HelpenXContractAdapter`，见 [HelpenX 共享契约适配层](helpenx-contract-adapter.md)；
> 智能体不应自行实现状态、优先级、错误、人工介入与结果映射。

## 1. 安装

```bash
pip install neotask              # 核心 SDK
pip install "neotask[ui]"        # FastAPI / Web 操作台示例
pip install "neotask[redis]"     # Redis 队列/锁/多进程
pip install "neotask[flow]"      # v2.0 NeoFlow 执行面接入（可选）
pip install "neotask[mcp]"       # 可选：MCP 工具适配（contrib.mcp）
pip install "neotask[vector-pg]"  # 可选：向量记忆 Postgres/pgvector 后端
```

完整示例：

- [examples/30_fastapi_embed.py](../examples/30_fastapi_embed.py)
- [examples/31_agent_chain.py](../examples/31_agent_chain.py)
- [examples/32_progress_steps.py](../examples/32_progress_steps.py)
- [examples/33_dependency_chain.py](../examples/33_dependency_chain.py)（v1.11）
- [examples/34_retry_policy.py](../examples/34_retry_policy.py)（v1.11）
- [examples/35_executor_routing.py](../examples/35_executor_routing.py)（v1.12）
- [examples/36_local_fan_in.py](../examples/36_local_fan_in.py)（v1.12）
- [examples/40_flow_mixed_transport.py](../examples/40_flow_mixed_transport.py)（v2.0 混合传输）
- [examples/41_flow_port_resilience.py](../examples/41_flow_port_resilience.py)（v2.0 端口降级）

## 2. 同步与异步等待

同步 agent 线程直接使用同步 API：

```python
from neotask import TaskPool, TaskPoolConfig

with TaskPool(handler, TaskPoolConfig.memory()) as pool:
    task_id = pool.submit({"prompt": "hello"})
    result = pool.wait_for_result(task_id, timeout=30)
```

FastAPI 的 **async 端点**必须使用异步版本，避免阻塞事件循环：

```python
@app.get("/tasks/{task_id}/wait")
async def wait_async(task_id: str):
    return await app.state.pool.wait_for_result_async(task_id, timeout=30)
```

FastAPI 的 **同步端点**会在线程池中执行，可以直接使用同步版本：

```python
@app.post("/tasks/{task_id}/wait-sync")
def wait_sync(task_id: str):
    return app.state.pool.wait_for_result(task_id, timeout=30)
```

不要在 `TaskPool` 自己的事件循环线程中调用同步 API；NeoTask 会直接报错并提示使用
`*_async`，这是为了避免自锁。

### 多任务等待（v1.12）

- `wait_all(task_ids, timeout=None)`：返回输入顺序一致的结果视图列表；缺失为 `None`；超时抛 `WaitAllTimeoutError`（携带部分 `results` 与 `timed_out`）。
- `wait_any(task_ids, timeout=None)`：返回首个终态任务的结果视图；失败/取消同样视为终态并正常返回视图；缺失忽略、空或全缺失返回 `None`；超时抛 `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`），不取消任务。
- 异步端使用 `wait_all_async` / `wait_any_async`；`TaskScheduler` 同步转发同名方法。本地完成的唤醒走完成通知，memory/sqlite 不整批轮询，Redis 保留跨进程回查。

### 流式结果回收（v1.13 C1）

- `iter_results_async(task_ids, timeout=None)`：异步生成器，按完成顺序逐条产出结果视图；
  调用时已终态的任务先按输入顺序产出，之后每个任务完成即产出。`TaskPool`、`TaskScheduler`、
  `TaskEngine` 提供（`TaskEngine` 仅异步）。
- `as_completed(task_ids, timeout=None)`：同步迭代版本，`TaskPool` 与 `TaskScheduler` 提供；
  在 `TaskPool` 事件循环线程（任务执行体）内调用抛 `RuntimeError`，此时改用
  `iter_results_async`。
- 两个 API 均去重保序、忽略缺失 ID、空/全缺失直接结束；失败/取消同样产出视图；
  `timeout` 为共享截止时间，到期抛 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`，携带
  `completed` / `timed_out` / `timeout`），不取消任务。提前退出时请关闭流
  （异步 `await stream.aclose()`，同步 `stream.close()` 或 `with`），以释放完成监听器。
- 本地唤醒复用 v1.12 完成通知快路径；Redis 保留 0.05s 跨进程回查，内部使用仓储批量读取
  `get_many` 降低往返（非公开 API）。`wait_all` / `wait_any` 契约保持不变。

### 预算护栏（v1.13 C2）

```python
from neotask import report_cost, remaining_budget

async def call_model(data):
    await report_cost(tokens_in=800, tokens_out=200, estimated_cost=0.18, currency="USD")
    snapshot = remaining_budget()  # 只读快照；无预算或上下文外返回 None
    if snapshot and snapshot["exceeded"]:
        return {"stopped": True}
    return {"ok": True}

with TaskPool(call_model, TaskPoolConfig.memory()) as pool:
    task_id = pool.submit(
        {"prompt": "..."},
        max_cost=0.5,       # 非负有限成本上限（可选）
        max_tokens=10_000,  # tokens_in + tokens_out 上限（可选，非负整数）
    )
    info = pool.explain_task(task_id)  # 仅配置预算时含可选 budget 段
```

- 提交校验：`max_cost` / `max_tokens` 拒绝 bool、负数、NaN/Inf 与错误类型，抛
  `InvalidTaskFieldError` 且任务不入库；`submit[_async]`、`submit_many`、`submit_batch`
  条目、`submit_chain` 首步与步骤、`create_pending_task` 以及 `TaskScheduler` 的
  `submit[_async]` / `submit_delayed[_async]` / `submit_at[_async]` / `submit_many` /
  `submit_chain` 均接受，缺省 `null` 表示不限。`submit_batch` 的结构化条目仅在为映射、
  `data` 为映射且包含 `max_cost` 或 `max_tokens` 时解析，未给出的字段继承 batch 默认值。
- 判定与终态：在 `TaskLifecycleManager.apply_cost`（执行器内 `report_cost`、外部
  `pool.report_cost[_async]`、worker 收尾落库成本均经由）单点判定，**严格大于**上限才触发。
  越界任务以 `FAILED` 终结，`error_info.code = "BUDGET_EXCEEDED"`、`retryable = false`、
  `failure_reason = "budget_exceeded"`，保留已累计成本，不自动重试、不进死信（沿用
  `task.failed` 事件，`reason="budget_exceeded"`）；终态任务追加成本不改写状态 / 错误。
- 协作式边界：不强制中断进行中的模型调用或 handler；可在调用间主动 `report_cost` 以尽早止损。
  进程执行器不透传 ContextVar，改用 `pool.report_cost(task_id, ...)` 上报（同样生效）。
- `remaining_budget()` 返回只读副本，字段包含 `max_cost` / `max_tokens` / `estimated_cost` /
  `tokens_in` / `tokens_out` / `tokens_used` / `remaining_cost` / `remaining_tokens` /
  `cost_exceeded` / `tokens_exceeded` / `exceeded`；async / thread 执行器可见；任务无预算上限
  或不在执行上下文时返回 `None`。
- `explain_task` 仅在配置任一预算上限时附加可选 `budget` 段，`schema_version` 仍为 `1`；
  `BUDGET_EXCEEDED` 提供确定性建议；结果视图不新增预算字段。SQLite 老库自动补列，
  Memory / Redis 无需迁移。
- 预算作用域（v1.14 P2）：链级通过 `submit_chain(..., chain_max_cost=..., chain_max_tokens=...)`
  为全部步骤创建共享作用域；父任务带 `max_cost` / `max_tokens` 时，首次派生子任务起父任务成为
  预算锚点（`budget_scope_id=parent.task_id`），父任务与后代汇总受同一上限约束；配置
  `session_budgets`（`BudgetLimit` 或映射）后，匹配 `session_id` 的任务自动加入
  `session:<session_id>` 作用域。作用域内全部任务（含终态任务与锚点，及已清理终态任务归档
  在存储后端的用量）的累计成本 / Token 严格超过作用域上限时，金额按 4 位小数比较，上报该成本的任务以 `FAILED` + `BUDGET_EXCEEDED` /
  `failure_reason="budget_exceeded"` 失败（错误文本 `Budget scope <id> exceeded: ...`），
  仍保留成本、不重试、不进死信；任务级上限优先判定，`explain_task` 在配置作用域时附加
  可选 `budget_scope` 段，`remaining_budget()` 仍只反映任务级预算。

### 重试分类（v1.13 C3）

```python
from neotask import NonRetryableError, report_failure

async def call_model(data):
    if not data.get("prompt"):
        raise NonRetryableError("invalid prompt")          # 零重试、零死信
    if data.get("upstream_busy"):
        report_failure("upstream_busy", "429", retryable=True)  # 进入重试/死信链路
        return {"retried": True}
    return {"ok": True}
```

- 三档失败语义：
  - 普通异常：`HANDLER_ERROR`（`retryable=true`），按 `max_retries` / 退避重试，耗尽进死信；
  - `NonRetryableError`：直接 `FAILED`，`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=false`、
    `failure_reason=null`，不重试、不进死信、`retry_count` 不变；用于输入校验失败、内容策略拒绝等；
  - `neotask.report_failure(reason, detail="", retryable=True)`：保留
    `error_info.code="BUSINESS_FAILURE"`、`retryable=true` 与 `failure_reason=reason`，走既有重试/退避，
    重试耗尽进入现有死信，重试成功清除 `failure_reason`；用于上游 429/5xx 等临时性业务失败。
- 默认 `report_failure(reason, detail)` / `retryable=False` 行为与 v1.12 一致：直接 `FAILED`、
  `failure_reason=reason`、`BUSINESS_FAILURE`（`retryable=false`）、零重试、零死信。
- async / thread 执行器可在执行体内使用 `report_failure(retryable=True)` 与 `NonRetryableError`；
  进程执行器不透传失败登记 ContextVar，父进程仍用 `pool.report_failure(task_id, reason)` 直接终态。
- 按 D5，`TaskPool.report_failure[_async]` / `TaskScheduler.report_failure[_async]` 不开放
  `retryable` 参数：父进程无法保证执行器状态与锁语义，因此不提供从外部触发重试的入口。
- `explain_task` 对 `NON_RETRYABLE_ERROR` 输出检查输入/原因后重新提交的确定性建议；
  HelpenX 契约映射为 `PERMANENT / retryable=false`。

## 3. 任务上下文 `current_task()`

handler 内可直接读取当前任务，不需要把参数层层传递：

```python
from neotask import current_task

async def handler(data):
    task = current_task()
    print(task.task_id, task.parent_task_id, task.task_type)
    print(task.metadata, task.group, task.retry_count)
    return {"ok": True}
```

支持：

- async 执行器：直接可见；
- thread 执行器：NeoTask 使用 `copy_context()` 传递；
- process 执行器：ContextVar 不跨进程，`current_task()` 返回 `None`，请显式传参。

## 4. 进度子步骤

```python
from neotask import report_progress

async def handler(data):
    for step, label in enumerate(("load", "infer", "post"), start=1):
        await report_progress(
            step / 3,
            label,
            step=step,
            total_steps=3,
        )
    return {"ok": True}
```

- `progress` 仍是 0–1 的唯一权威值；
- `step/total_steps` 必须同时提供，且 `1 <= step <= total_steps`；
- 任务记录会保存阶段字段，操作台显示 `2/3 · inference`；
- `task.progress` 事件同时携带 `step` / `total_steps`（未上报为 `null`）。

## 5. 展示快照 `snapshot()`

```python
snapshot = pool.snapshot()
```

返回稳定的展示子集（`schema_version=1`）：节点、待执行/运行/等待/失败数、队列分布、
worker 占用率、重试队列、最老 pending 年龄与存储健康。它只读聚合计数，不加载任务实体；
详细监控仍用 `get_metrics()` / Prometheus。

## 6. 按用户/Key 限流

`rate_limit_key` 是 `group` 的别名：

```python
config = TaskPoolConfig.memory()
config.group_limits = {
    "user:42": GroupLimit(rate=10, per_seconds=60, burst=10),
}

with TaskPool(handler, config) as pool:
    pool.submit({"prompt": "..."}, rate_limit_key="user:42")
```

语义边界：

- 复用现有 `GroupLimit` 的并发/速率/令牌桶；
- **进程内**限流，不是 Redis 全局配额；
- 同时传不同的 `group` 与 `rate_limit_key` 会抛 `InvalidTaskFieldError`；
- 不新增任务字段，落库仍为 `group`。

## 7. 结果保留与清理

- `ttl` 表示结果保留期；终态任务按完成时间 + `ttl` 清理，默认 3600 秒；
- 周期性清理默认开启（60 秒扫描）；
- 手动清理：

```python
pool.purge_completed(before=datetime.now(timezone.utc), statuses=("success",))
```

- `before=None` 按保留期清理；提供时间时按完成时间（缺失用创建时间）清理；
- SQLite 空间整理：

```bash
neotask storage compact --sqlite-path data/tasks.db --vacuum
```

## 8. 本地运维入口

```bash
neotask cluster status --redis-url redis://127.0.0.1:6379/2
neotask cluster status --redis-url ... --full --json
```

操作台额外提供 `/deadletters`：

- 事件死信：筛选、批量重放、按消费者清理；
- 任务死信：只读（仅 Redis）；
- 写操作走现有 token 与审计日志。

## 9. FastAPI 嵌入骨架

把 `TaskPool` 生命周期提升到应用 lifespan，请求内只提交/查询，避免每次调用重复启停：

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from neotask import TaskPool, TaskPoolConfig


@asynccontextmanager
async def lifespan(app):
    async with TaskPool(handler, TaskPoolConfig.memory()) as pool:
        app.state.pool = pool
        yield


app = FastAPI(lifespan=lifespan)
```

纯异步宿主也可以直接使用 `TaskEngine` 的异步上下文管理（同样自动 start/stop）：

```python
from neotask import EngineConfig, TaskEngine

async with TaskEngine(EngineConfig(executor_func=handler)) as engine:
    task_id = await engine.submit({"prompt": "hello"})
    result = await engine.wait(task_id, timeout=30)
```

完整可运行版本见 `examples/30_fastapi_embed.py`。

## 10. LangGraph 适配提示

LangGraph 的节点函数通常本身就是 async；在节点内提交任务并等待即可：

```python
async def agent_node(state: dict) -> dict:
    task_id = pool.submit({"prompt": state["prompt"]})
    result = await pool.wait_for_result_async(task_id, timeout=60)
    return {**state, "draft": result}
```

LangGraph 不是 NeoTask 的依赖；这里只给适配 recipe，不新增安装要求。需要持久任务链时，
使用 1.11 的单父 `depends_on` / `submit_chain`（见下）；完整 DAG 请使用 NeoFlow 2.0
或伴随包。

### 持久任务链（v1.11）

```python
from neotask import RetryPolicy, TaskPool, TaskPoolConfig

async def stage(data):
    previous = data.get("__parent_result__")
    return {"stage": data["stage"], "previous": previous}

with TaskPool(stage, TaskPoolConfig.sqlite("agents.db")) as pool:
    task_ids = pool.submit_chain(
        [
            {"data": {"stage": "draft", "prompt": "..."}},
            {
                "data": {"stage": "review"},
                "retry_policy": RetryPolicy(max_retries=3, delay=1, backoff="exponential", max_delay=10),
            },
            {"data": {"stage": "publish"}},
        ],
        inject_parent_result=True,
        idempotency_key="agent-run-42",
    )
    result = await pool.wait_for_result_async(task_ids[-1], timeout=120)
    print(pool.explain_task(task_ids[-1]))
```

链式结果通过保留键 `data["__parent_result__"]` 传给下一段；子任务在父成功前保持 `PENDING`
且不入队（`explain_task()` 中 `dependency.blocked=true`）。这是单父、线性、同存储依赖：
单机多进程共享 Redis 可用，不保证跨主机；Memory 仅进程内，SQLite 单写入者；不是 DAG，
多父扇入与动态路由仍归 2.0 / 伴随包。

## 11. 宿主应用容器化配方

NeoTask 不提供官方镜像。宿主可在自己的镜像中安装 SDK，并运行 `neotask worker`：

```dockerfile
FROM python:3.13-slim
WORKDIR /app
COPY . .
RUN pip install --no-cache-dir ".[redis,monitor]"
USER 10001
ENTRYPOINT ["neotask"]
CMD ["worker", "--workers", "2", "--storage", "redis",
     "--redis-url", "redis://redis:6379/0", "--executor", "app.tasks:handle"]
```

executor 代码、Redis 连接与持久化策略由宿主负责；单机多进程仍只支持 Redis 共享队列，
SQLite 仍是单写入者。不要基于本配方宣称 HA 或跨节点部署。

## 12. 执行器路由（配方）

内置 `ExecutorType.AUTO` 只在构造期按处理器形态选择（协程→async、有 `execute` 方法→
class、其他→thread）。需要按任务选择执行方式时，用 v1.8 的执行扩展点写一个路由
`TaskExecutor`，而不是给核心加字段：

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.executor import TaskExecutor, get_registry

class RoutingExecutor(TaskExecutor):
    async def execute_with_progress(
        self, task_data, progress_callback=None, executor_options=None
    ):
        route = (executor_options or {}).get("route", "inline")
        ...

get_registry().register("host.routing", my_factory)
config = TaskPoolConfig.memory()
config.executor_type = "host.routing"
pool = TaskPool(handler, config=config)
pool.submit({"job": 1}, executor_options={"route": "thread"})
```

完整可运行版本见 `examples/35_executor_routing.py`（inline / thread 两条路由）。边界：

- 路由键与策略由宿主通过逐任务 `executor_options` 约定，核心不解释其含义；
  `WorkerPool` 仍是单 executor，逐路由并发由路由执行器内部控制；
- `thread` 路由应复用 `ThreadExecutor`，它会复制 contextvars，`current_task()` 与进度
  回调在处理器内可见；
- `process` 路由需自行承担序列化约束与 `current_task()` 返回 `None` 的差异；需要资源隔离
  或独立并发配比时，优先使用多个 `TaskPool` 或 `neotask worker` 多进程部署；
- 路由执行器应缓存内部执行器并在 `shutdown()` 统一关闭，不要把路由策略写进核心状态机。

## 13. 轻量 fan-in 配方（进程内）

1.x 核心依赖原语只有单父：`depends_on` / `parent_trigger="success"` / `submit_chain`。
需要多个前置任务全部成功后再触发下游时，宿主可以在进程内用 `wait_all`（或
`wait_any` 做快速失败）等待父任务，再以普通 `submit` 创建子任务：

```python
def submit_when_all(pool, parent_ids, child_data, timeout=10):
    views = pool.wait_all(parent_ids, timeout=timeout)
    failed = [
        pid for pid, view in zip(parent_ids, views)
        if view is None or view["status"] != "success"
    ]
    if failed:
        return {"child_id": None, "not_success": failed}
    return {"child_id": pool.submit(child_data), "not_success": []}
```

完整可运行版本见 `examples/36_local_fan_in.py`。边界：

- 仅在调用进程存活且事件循环运行期间有效；无重启恢复、无多进程/多实例一致性，
  父任务完成后、子任务提交前进程退出会丢失下游；
- 需要重启可恢复的单父串联继续用 `submit_chain`（v1.11）；真正的多父扇入、条件边、
  DAG 状态机归 2.0 / NeoFlow；
- 这是示例级配方，不新增核心 API、任务字段或状态。

## 14. 生产配置预设（v1.12）

```python
from neotask import TaskPool, TaskPoolConfig, SchedulerConfig

config = TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db")
redis_config = TaskPoolConfig.production(
    "redis", redis_url="redis://127.0.0.1:6379/0"
)  # 自动 lock_type="redis"
durable = TaskPoolConfig.production(
    "sqlite", sqlite_path="data/tasks.db", durable_events=True
)
scheduler_config = SchedulerConfig.production(
    "sqlite", sqlite_path="data/tasks.db"
)
```

- 仅接受 `sqlite` / `redis`，拒绝 memory；Redis 必须提供 `redis_url`，`TaskPoolConfig.production` 会同步写 `lock_type="redis"`（`TaskScheduler` 内部自动处理）。
- `durable_events=True` 开启 `EventStoreConfig(enabled=True)` 并固定 `running_persist_delay=0`；默认 `False` 保持持久化事件关闭（SQLite 下开启会明显增加写入成本）。
- `node_id` 仅 `TaskPoolConfig.production` 支持，未传沿用 `hostname-pid` 自动派生。
- 预设是显式起点：指标、健康检查、终态清理、死信、回收器、检查点、启动恢复等默认均保持开启；定制用 `dataclasses.replace(config, ...)` 或赋值。字段快照与校验见 `tests/unit/test_production_preset.py`。

## 15. 智能体实践（v1.13 C4）

本节把 v1.13 的流式回收、预算护栏、重试分类与既有等待、成本、取消、元数据能力
组合成面向智能体宿主的可落地实践，对应可运行示例：
`examples/37_streaming_results.py`、`examples/38_budget_guard.py`、
`examples/39_retry_classification.py`。

### 15.1 流式消费：流式迭代、`wait_any` 与 `wait_all` 选型

| 场景 | 推荐 API | 要点 |
| :--- | :--- | :--- |
| 同步宿主 / 外部线程，任务完成即处理，需流式消费整批 | `pool.as_completed(ids, timeout=...)` | 后台在 pool loop 消费异步流并经线程安全队列回传；不可在 pool 事件循环线程（handler 内）调用，否则抛 `RuntimeError`；用 `with` 或 `close()` 释放监听器 |
| async 宿主 / FastAPI 端点 / handler 内需要流式消费 | `pool.iter_results_async(ids, timeout=...)` | 异步生成器；`try/finally: await stream.aclose()`；`TaskEngine` 仅提供异步入口 |
| 只关心首个终态任务（成功、失败或取消） | `wait_any(ids, timeout=...)` | 返回首个终态结果视图；空/全缺失返回 `None`；超时抛 `WaitAnyTimeoutError` 且不取消任务 |
| 需要全量结果并与输入顺序对齐 | `wait_all(ids, timeout=...)` | 结果按输入顺序返回（缺失为 `None`），共享截止时间；超时抛 `WaitAllTimeoutError` |

- 流式 API 的输入去重保序、缺失 ID 忽略；调用时已终态任务先按输入顺序产出，其余按完成顺序产出；
  失败/取消同样产出结果视图而非抛异常；`timeout` 为整次迭代共享截止时间，超时抛
  `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`，携带 `completed` / `timed_out` / `timeout`）
  且不取消任务。
- 提前退出（达到业务目标、下游异常、取消批处理）时必须关闭流：同步用 `with` / `close()`，
  异步在 `finally` 中 `await stream.aclose()`，以释放 `FutureManager` 完成监听器。
- Redis 跨进程等待：本地完成仍走完成通知快路径；Redis 共享队列保留 0.05s 仓储回查兜底，
  其他实例完成任务后最迟约一个回查窗口产出。需要 20ms 级反馈的场景不要把等待跨进程任务作为
  主路径；回查内部使用 `get_many` 分块 `MGET`（每批 500，非公开 API），无需手动分页。
- 分组等待建议：按业务 run / batch / group 拆分等待集合，再用流式消费汇总；长批处理优先
  `iter_results_async` / `as_completed` 边完成边处理，避免单个超长 `wait_all` 阻塞事件循环，
  并按结果保留期（`ttl`）及时清理终态任务。

```python
with pool.as_completed(task_ids, timeout=60) as stream:
    for view in stream:
        if view["status"] != "success":
            handle_failure(view)
        else:
            handle_success(view)
        if should_stop(view):
            break  # with 退出自动 close，释放完成监听器
```

### 15.2 预算护栏：先设上限，再协作止损

- 配置：在 `submit[_async]` / `submit_many` / `submit_batch` 条目 / `submit_chain` /
  `create_pending_task` 与 `TaskScheduler` 对应入口传 `max_cost`（非负有限金额）与
  `max_tokens`（非负整数，累计 `tokens_in + tokens_out`）；缺省 `null` 表示不限，非法值
  抛 `InvalidTaskFieldError`。`submit_batch` 结构化条目需为映射且 `data` 为映射、含预算键。
- 判定：在 `apply_cost`（执行器内 `report_cost`、外部 `pool.report_cost[_async]`、worker
  收尾落库成本均经由）单点按**严格大于**判定（等于上限不触发）。越界以 `FAILED` +
  `error_info.code="BUDGET_EXCEEDED"`、`retryable=false`、`failure_reason="budget_exceeded"`
  终结，保留已累计成本，不自动重试、不进死信；终态任务追加成本不改写状态/错误。
- 协作式边界：预算**不会中断在途模型调用**。执行器内每次 `report_cost(...)` 后可用
  `remaining_budget()` 读取只读快照（`remaining_cost` / `remaining_tokens` / `exceeded` 等），
  在调用间主动止损并返回；每次调用的迟到用量仍可用 `pool.report_cost(task_id, ...)` 追加。
- 进程执行器不透传 ContextVar：`remaining_budget()` 返回 `None`、`report_cost` 无法登记；
  改用父进程 `pool.report_cost(task_id, ...)`，同样触发预算判定。
- 组合观测：`get_cost_summary(task_ids)` 聚合用量与费用，`explain_task(task_id)` 在配置预算时
  附带可选 `budget` 段与确定性越界建议。越界后 handler 若继续返回，完成写入会被终态守卫拒绝
  （日志中的 `Cannot complete task ... already in terminal state` 为预期竞态日志）。
- 链级 / Session / 父子预算（v1.14 P2）：`pool.submit_chain(steps, chain_max_cost=1.0,
  chain_max_tokens=50_000)` 为链上所有步骤共享汇总上限（步骤内 `max_cost` / `max_tokens`
  仍是单步上限）；带预算的父任务首次派生子任务时自动成为预算锚点，父子汇总受父上限约束；
  `TaskPoolConfig(session_budgets={"chat-7": {"max_cost": 1.0}})` 让同会话任务自动共享
  `session:chat-7` 作用域。作用域汇总超限时仅当前上报成本的任务以 `BUDGET_EXCEEDED` 失败，
  其他成员不会自动回滚；预算是协作式且汇总判定基于已持久化成本，高并发下为尽力约束。
- 示例见 `examples/38_budget_guard.py`（SQLite 持久化、成本/Token 越界与预算内成功对比）。

### 15.3 重试分类：429/5xx、策略拒绝与校验失败分开

| 失败类别 | 触发方式 | `error_info` | 重试 / 死信 | 典型 LLM 场景 |
| :--- | :--- | :--- | :--- | :--- |
| 普通异常 | handler 抛出 `Exception`（非 `NonRetryableError`） | `HANDLER_ERROR`，`retryable=true` | 按 `max_retries` / 退避重试；耗尽后 `FAILED` 并进死信 | 网络抖动、临时依赖不可用、执行器/代码异常 |
| 不可重试异常 | `raise NonRetryableError(...)` | `NON_RETRYABLE_ERROR`，`retryable=false` | 零重试、零死信、`retry_count` 不变；`failure_reason=null` | 输入/提示词校验失败、内容策略拒绝、无权限资源 |
| 可重试业务失败 | `report_failure(reason, detail, retryable=True)` | `BUSINESS_FAILURE`，`retryable=true`，保留 `failure_reason` | 走既有重试/退避；耗尽后进死信；重试成功清除 `failure_reason` | 上游限流 429、5xx 等业务层可重试响应 |
| 默认业务拒绝 | `report_failure(reason, detail)`（默认 `retryable=False`） | `BUSINESS_FAILURE`，`retryable=false`，`failure_reason=reason` | 直接 `FAILED`，零重试、零死信 | 审核不通过、风控拒绝、业务规则不允许 |

- 选择原则：重试只对“同一输入再执行一次可能成功”的失败有意义；输入校验失败、内容策略拒绝
  用 `NonRetryableError`，避免浪费 `max_retries` 与成本；上游临时性业务拒绝用
  `report_failure(..., retryable=True)`，便于按 `failure_reason` 统计限流/依赖故障。
- `NonRetryableError` 与 `report_failure(retryable=True)` 依赖执行上下文：async / thread 执行器
  可在 handler 内使用；process 执行器不透传 ContextVar，父进程只能用
  `pool.report_failure(task_id, reason)` 直接终态（按 D5，`pool.report_failure[_async]` /
  `TaskScheduler.report_failure[_async]` 不提供 `retryable` 参数）。
- `max_retries=0` 会关闭普通异常与可重试业务失败的自动重试，但不影响 `NonRetryableError`
  的零重试语义；`explain_task` 对 `NON_RETRYABLE_ERROR` 给出修复输入后重新提交的建议，
  对重试耗尽给出检查错误后手动重试的建议。
- 示例见 `examples/39_retry_classification.py`（三类失败的重试次数、终态与错误码对比）。

### 15.4 产物引用：大结果外置，任务只放引用

- 不要把大段文本、base64、二进制或整份生成产物放进 `data` / `result` / `metadata`：
  `data` 会随任务 JSON、checkpoint 与重试注入反复序列化；`result` 会进入结果视图、缓存、
  事件与 Redis 值；`submit_chain(inject_parent_result=True)` 还会把父结果注入子任务 `data`。
  体积膨胀会放大存储写入、等待回查与客户端解析成本。
- 宿主负责把产物写入对象存储 / 本地持久盘 / 数据库，任务只返回小型引用，建议包含
  `uri`、`sha256`、`bytes`、`mime` 与简短 `summary`，必要时在 `metadata` 放可用于检索的引用键：

```python
artifact = {
    "uri": "s3://bucket/runs/run-1/out.mp4",
    "sha256": "9f86d08...",
    "bytes": 12345678,
    "mime": "video/mp4",
    "summary": "final render 1080p",
}
return {"artifact": artifact, "status": "done"}

pool.submit(
    {"prompt": "..."},
    metadata={
        "trace_id": "trace-123",
        "artifact_uri": artifact["uri"],
        "artifact_sha256": artifact["sha256"],
    },
)
```

- 校验与安全：下游按 `sha256` / `bytes` 校验完整性；`uri` 不放长期凭据，使用带有效期的
  签名 URL 或密钥引用； `metadata` 限制在 16 KiB 内，仅白名单键登记 `metadata_index_keys`
  后支持等值查询。
- 生命周期分离：任务 `ttl` / `purge` 只清理 NeoTask 记录，不会删除外部产物；产物保留与清理
  由宿主策略管理。链路传递（`submit_chain`、依赖子任务）只传引用，不传大对象。
- 核心不提供产物存储、上传、引用解析或自动清理；如需产物服务由伴随组件或宿主实现。

### 15.5 取消边界：协作终止与不退款

- `pending` / 排队中的任务取消后直接从队列移除，不会执行；`waiting` 任务同样可取消。
- `running` 的 async 任务：`pool.cancel(task_id)` 先落库 `CANCELLED`，再取消 worker 协程并向
  执行中的 handler 注入 `asyncio.CancelledError`；handler 应在 `finally` 中清理资源并让异常
  继续传播。若 handler 捕获后继续返回，完成写入会因任务已终态而被拒绝，不会改回 `success`。
- thread 执行器：线程无法被强制中断；取消后线程仍可能运行到自然返回，结果被终态守卫丢弃。
  长循环任务请按分块执行并检查宿主提供的停止标志，或把不可中断的同步阻塞逻辑移出 worker。
- process 执行器：运行在独立子进程，不透传 ContextVar（`current_task()` 返回 `None`、失败
  登记与成本上下文不可见）；取消无法终止已经开始的子进程计算，结果同样被终态守卫丢弃。
  需要进程级隔离/终止时由宿主管理独立进程，或使用 `neotask worker` 多进程部署与停机流程。
- 取消不退款：已上报成本在取消路径仍落库并保留，不会回滚或退还；预算护栏与取消叠加时
  终态以先落库的终态为准，累计成本保留供账单与聚合查询。

### 15.6 追踪透传：用 metadata 与 parent_task_id 串联

- 核心不内置 OpenTelemetry 或外部追踪 SDK，也不自动创建跨服务 trace；推荐在提交时把
  宿主追踪标识放入 `metadata`（如 `trace_id`、`run_id`、`tenant_id`），并用任务字段
  `parent_task_id` / `submit_chain` 表达任务血缘。
- `metadata` 会进入 `task.created` 时落库的任务记录、`get_task()`、结果视图与
  `query_tasks`（白名单键）；handler 内可用 `current_task().metadata` 读取。
  注意 `current_task().trace_id` 是每次执行的随机上下文标识，不等同于宿主外部 trace 标识。
- 事件消费方按 `event.task_id` 回查任务记录/结果视图中的 `metadata` 与 `parent_task_id`，
  即可把生命周期事件、失败错误码、成本与外部 trace 关联；子任务提交时显式传递
  `trace_id` / `run_id` 到 `metadata`（`submit_chain` 的步骤条目同样支持 `metadata`）。
- 仅把低基数、小体积标识写入 `metadata`；大段 span/日志留在宿主追踪系统，按 `trace_id` 关联。

## 16. NeoFlow 执行面接入（v2.0，可选）

当智能体宿主由 NeoFlow 等控制面编排时，可通过可选子包 `neotask.flow` 让 NeoTask 作为执行面接入；
不需要控制面的嵌入场景继续停留在 1.x 用法即可，未 attach 时零额外开销。

### 16.1 装配与端口

```python
from neotask.flow import FlowConfig, FlowIntegration, InboundConfig, OutboundConfig

FlowIntegration.attach(
    pool,
    FlowConfig(
        inbound=InboundConfig(source=my_task_source),       # TaskSource：MQ / Redis Streams
        outbound=OutboundConfig(sink=my_event_sink),        # EventSink：HTTPS Webhook / MQ
    ),
)
pool.start()
```

- 四个运行组件：`TaskConsumer`（入站任务与控制）、`EventReporter`（EventStore→Delivery State 至少一次出站）、
  `RegistryReporter`（实例注册/心跳/能力资源）、`ExecutionReporter`（Lease 续期/Checkpoint/Inventory）。
- 端口传输互不强绑，可混用 `NeoFlowAdapter`（Redis Streams）、`WebhookEventSink` /
  `WebhookInstanceRegistry`（标准库 HTTPS）或自定义实现；`FlowConfig.extra_outbounds` 可按唯一
  `target_id` 配置多目标并隔离投递/重试/死信。
- 仅 `TaskPool` / `TaskScheduler` 支持 attach；入站需 SQLite/Redis 存储，出站需启用
  `EventStoreConfig(enabled=True)`。

### 16.2 安全与控制语义

- Webhook 默认仅 HTTPS，强制校验证书链与主机名；DNS 解析后校验全部地址并固定连接，默认阻断私网/
  回环/链路本地/保留/组播地址，不自动跟随 3xx；凭证仅通过请求头传递，不进入事件负载与日志。
  `allow_insecure_http` / `allow_private_networks` 只用于本地演示/测试。
- 控制消息携带 `assignment_id + fencing_token` 校验本地代次；`execution.pause` / `resume` 或通用
  `control.pause` / `resume` 带 `task_id` 时执行任务级暂停（持久化 `PAUSED`、保存/复用检查点、中断
  当前执行）与恢复（注入最近检查点并以内部高优先级重新入队）；省略 `task_id` 时仅暂停本地实例拉取/准入。

### 16.3 观测与验证

- `await integration.collect_metrics()` 返回四端口指标快照；`await integration.render_metrics()` 输出
  Prometheus 文本。结构化日志携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id`
  等上下文，不记录凭证与宿主路径。
- 单端口故障不影响本地执行与其他端口；混沌恢复与降级矩阵见 `tests/integration/test_flow_resilience.py`，
  未启用零导入与积压排空见 `tests/integration/test_flow_performance.py`。
- 可运行示例：`examples/40_flow_mixed_transport.py`、`examples/41_flow_port_resilience.py`。
- 完整升级步骤、回退与已知边界见 [v2.0 升级指南](./neotask-v2.0-upgrade-guide.md) 与
  [NeoFlow 联调说明](./neotask-v2.0-neoflow-integration.md)。
## 17. 验证 / 反思配方（v1.14，文档 + 示例，不新增核心 API）

本节给出宿主层的 `@with_verifier` 配方：用 `submit_chain` 串起“生产者 → 验证者”，生产者以
checkpoint 保存每轮草稿与反馈，验证者按失败性质区分临时故障与质量拒绝，宿主在质量拒绝后
用 v1.14 的 `rollback_checkpoint(reason=...)` 回退生产者进入下一轮反思。完整可运行示例见
`examples/42_verify_reflect_recipe.py`（断言由 `tests/unit/test_agent_practice_examples.py` 实跑）。

### 17.1 组合方式

| 角色 | 使用能力 | 要点 |
| :--- | :--- | :--- |
| 生产者 | `save_checkpoint` / `load_checkpoint` + `CHECKPOINT_ROLLBACK_KEY` | 每轮先读 `__checkpoint__` 与 `__checkpoint_rollback__`，把轮次、草稿、反馈写入新 checkpoint 后返回候选结果 |
| 验证者 | `submit_chain(..., inject_parent_result=True)` 子任务 | 从 `data["__parent_result__"]` 读取候选；步骤 `max_retries` 只覆盖验证调用本身，不消耗生产者重试 |
| 验证临时故障 | `report_failure("verifier_unavailable", "429", retryable=True)` | 走既有 `max_retries` / 退避链路，保留 `BUSINESS_FAILURE` 与 `failure_reason`；429/5xx 不触发反思回退 |
| 验证质量拒绝 | `raise NonRetryableError("rubric rejected: ...")` | 零重试、零死信，`error_info.code="NON_RETRYABLE_ERROR"`；宿主据此进入反思分支 |
| 反思回退 | `pool.rollback_checkpoint(producer_id, reason=feedback)` | 终态生产者回到最新 checkpoint 并重跑；原因写入 `data["__checkpoint_rollback__"]` 与 `task.retry`，下一次保存版本为回退头 +1 |
| 宿主循环 | `pool.pause()` → 回退 + 追加验证子任务 → `pool.resume()` | 暂停出队可避免生产者跑完后再挂子任务的竞态；追加子任务用 `submit_chain(..., parent_task_id=producer_id, inject_parent_result=True)` 等待父成功释放 |

### 17.2 装饰器骨架

```python
def with_verifier(pool, *, verifier_role="verify", max_rounds=3, timeout=10.0):
    def decorator(producer):
        @functools.wraps(producer)
        async def handler(data):
            return await producer(data)  # worker 仍按原 handler 执行

        def run_job(data):
            producer_id, verifier_id = pool.submit_chain(
                [
                    {"data": {"role": "produce", **data}, "max_retries": 0},
                    {"data": {"role": verifier_role}, "max_retries": 1, "retry_delay": 0.01},
                ],
                inject_parent_result=True,
            )
            for _ in range(max_rounds):
                try:
                    verdict = pool.wait_for_result(verifier_id, timeout=timeout)
                    return {"accepted": True, "verdict": verdict, "producer_id": producer_id}
                except Exception:
                    view = pool.get_result(verifier_id)
                    if view["error_info"]["code"] != "NON_RETRYABLE_ERROR":
                        raise
                    feedback = view["error"]
                    pool.pause()
                    try:
                        pool.rollback_checkpoint(producer_id, reason=feedback)
                        verifier_id = pool.submit_chain(
                            [{"data": {"role": verifier_role}, "max_retries": 1, "retry_delay": 0.01}],
                            parent_task_id=producer_id,
                            inject_parent_result=True,
                        )[0]
                    finally:
                        pool.resume()
            return {"accepted": False, "producer_id": producer_id}

        handler.run_job = run_job
        return handler
    return decorator
```

### 17.3 运行与验收要点

```bash
python examples/42_verify_reflect_recipe.py
```

- 示例输出验证：首轮验证先触发一次可重试 429（`retry_count=1`）再以 `NON_RETRYABLE_ERROR`
  拒绝；两轮质量拒绝各触发一次 `rollback_checkpoint`（`task.retry` 携带
  `checkpoint_version` / `rollback_reason`）；第三轮通过，生产者 checkpoint 历史保留
  `[1, 2, 3]` 且 `v2` / `v3` 分别带上一轮反馈。
- 预算与上限：验证子任务步骤可传 `max_cost` / `max_tokens`，链级汇总上限可用
  `submit_chain(..., chain_max_cost=..., chain_max_tokens=...)`（v1.14 P2）；`max_rounds`
  由宿主控制，耗尽返回 `accepted=False`，不无限循环；生产任务成本不因回退清零。
- 边界：`@with_verifier` 只是宿主侧组合示例，不进入核心 API；verify 提示词、rubric 与反思
  策略属于智能体/宿主；跨任务并发编排与多父 fan-in 仍归 2.0 / NeoFlow。
- 注意：测试中验证者作为 `submit_chain` 子任务并注入 `__parent_result__`；若用独立新任务而非
  链，需要自行把候选结果放入子任务 `data`，不要依赖自动注入。

> 对齐 v1.13 C4：示例同样只使用公开 API、在 `main()` 内自断言，并由
> `tests/unit/test_agent_practice_examples.py` 自动实跑；不新增核心字段、事件或错误码。

## 18. MCP 工具适配（v1.14 P2，可选 contrib，不新增核心 API）

`neotask.contrib.mcp` 把 MCP tool 调用包装为可调度、可重试、带进度上报的 NeoTask 任务。
适配层不内置 tool schema、不发现工具、不托管 MCP Server；`session` 只需实现异步
`call_tool(name, arguments=None, ...)`（官方 `mcp.ClientSession` 可直接使用）。

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.contrib.mcp import McpToolExecutor, submit_mcp_tool

executor = McpToolExecutor(session)  # session: mcp.ClientSession 或兼容对象
pool = TaskPool(executor=executor, config=TaskPoolConfig.memory())
pool.start()
task_id = submit_mcp_tool(
    pool, "search", {"q": "helpenx"},
    session_id="s1", agent_id="writer", agent_version="1.0.0",
)
result = pool.wait_for_result(task_id)
# result == {"is_error": False, "content": [...], "structured_content": ...}
```

- 调度与重试：`submit_mcp_tool[_async]` 默认 `task_type="mcp.tool"`，其余参数透传
  `pool.submit[_async]`；调用异常按 `max_retries` / 退避策略重试。`CallToolResult.isError=true`
  记为业务失败 `mcp_tool_error`，默认不重试；`McpToolExecutor(session, tool_error_retryable=True)`
  可让它进入自动重试链路。畸形 `__mcp__` data 抛不可重试的 `McpToolPayloadError`。
- 进度：MCP `progress_callback(progress, total, message)` 转为 `task.progress`（有 `total` 时
  归一化到 0..1）；旧客户端不接受 `progress_callback` 参数时自动跳过，不报错。
- 结果：统一返回 `{is_error, content, structured_content}`，SDK 对象（如 `TextContent`）
  转为可 JSON 序列化结构，便于任务结果视图与 Web 操作台查看。
- 边界：仅用于异步执行器（`McpToolExecutor` 是 `TaskExecutor`，不要配 thread/process）；
  `__mcp__` 是适配层任务数据保留键；认证、重连、工具目录与审批属于宿主 / NeoFlow。

## 19. 向量记忆（v1.14 P2，可选 contrib，不新增核心 API）

`neotask.contrib.vector_memory` 提供 `VectorMemoryStore` 端口、无额外依赖的
`InMemoryVectorStore` 与 Postgres/pgvector 后端 `PgVectorMemoryStore`；调用方自行
生成 embedding，存储层不做模型调用，也不进入核心任务线协议。

```python
from neotask.contrib.vector_memory import InMemoryVectorStore

store = InMemoryVectorStore()
await store.upsert("note-1", [0.1, 0.9], "会议纪要", {"owner": "writer"}, scope="session:s1", ttl=3600)
matches = await store.search([0.1, 0.9], top_k=3, scope="session:s1", min_score=0.5)
# matches == [{"id": "note-1", "score": 1.0, "text": "会议纪要", "metadata": {...}}]
```

- Postgres：`PgVectorMemoryStore(dsn, dimension=1536, table="neotask_vector_memory")`，
  需要 `pip install "neotask[vector-pg]"` 与目标库 pgvector 扩展；首次 `ensure_ready()` 或
  首个读写操作惰性建扩展/表（连接关闭后再次操作会重新初始化），vector 列维度固定，
  `metadata` 为 JSONB，`scope=None` 对应 `""`。
- 隔离与过期：不同 `scope` 完全隔离（`None` 不跨 scope）；TTL 到期记录在搜索/计数/删除时
  惰性忽略；同一 store 维度固定；空/非有限/全零向量与不可 JSON 序列化 metadata 抛 `ValueError`。
- 边界：`InMemoryVectorStore` 仅进程内有效；跨进程共享与重启持久化使用 PG 后端或注入自定义
  `VectorMemoryStore`；embedding 模型、切块策略、记忆摘要与召回后 prompt 组装属于宿主 / 智能体。
