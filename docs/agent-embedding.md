# NeoTask 智能体嵌入指南（v1.10）

NeoTask 是嵌入宿主进程的执行 SDK，不是独立服务。本文面向智能体/工作流宿主，说明
v1.10 新增的等待、上下文、进度、快照与限流用法。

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
```

完整示例：

- [examples/30_fastapi_embed.py](../examples/30_fastapi_embed.py)
- [examples/31_agent_chain.py](../examples/31_agent_chain.py)
- [examples/32_progress_steps.py](../examples/32_progress_steps.py)
- [examples/33_dependency_chain.py](../examples/33_dependency_chain.py)（v1.11）
- [examples/34_retry_policy.py](../examples/34_retry_policy.py)（v1.11）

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

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from neotask import TaskPool, TaskPoolConfig


@asynccontextmanager
async def lifespan(app):
    pool = TaskPool(handler, TaskPoolConfig.memory())
    pool.start()
    app.state.pool = pool
    try:
        yield
    finally:
        pool.shutdown()


app = FastAPI(lifespan=lifespan)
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