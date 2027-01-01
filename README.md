<p align="center">
  <h1 align="center">⚡ NeoTask</h1>
  <p align="center">
    <strong>Distributed Task Scheduling System / 轻量级 Python 异步分布式任务队列管理器</strong>
  </p>
  <p align="center">
    <a href="https://www.python.org/" target="_blank"><img src="https://img.shields.io/badge/python-3.10+-3776AB.svg?style=flat-square&logo=python&logoColor=white" alt="Python"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg?style=flat-square" alt="License"></a>
  </p>
  <p align="center">
    <a href="https://pypi.org/project/neotask/" target="_blank"><img src="https://img.shields.io/pypi/v/neotask.svg?style=flat-square&logo=pypi&logoColor=white" alt="PyPI"></a>
    <a href="https://pepy.tech/project/neotask" target="_blank"><img src="https://img.shields.io/pepy/dt/neotask?style=flat-square&color=blue" alt="Downloads"></a>
    <a href="https://github.com/neopen/neotask" target="_blank"><img src="https://img.shields.io/github/stars/neopen/neotask?style=flat-square&logo=github" alt="GitHub Stars"></a>
  </p>
  <p align="center">
    <a href="https://github.com/neopen/neotask/blob/main/README_zh.md" target="_blank">中文文档</a> •
    <a href="https://task.helpenx.com" target="_blank">Website</a> •
<a href="https://task.helpenx.com/en/docs/v2.0/" target="_blank">Documentation</a> •
    <a href="https://github.com/neopen/neotask/discussions" target="_blank">Community</a> •
    <a href="https://github.com/neopen/neotask/issues/" target="_blank">Issues</a>
  </p>
</p>



> - 🚀 **Lightweight & Async**: Pure Python task queue manager designed for time-consuming jobs (AI generation, video processing, data scraping, etc.)
> - 📦 **No External Services**: No extra deployment required (no Redis/PostgreSQL needed). and distributed multi-node environment requires Redis support
> - ⏰ **Flexible Scheduling**: Native support for scheduled, periodic (cron-like), and delayed tasks
> - ⚡ **Quick Integration**: `pip install neotask` + few lines of configuration



## Why NeoTask?

**NeoTask** is designed to solve async queueing, priority management, and reliable task execution for modern distributed systems and AI pipelines.

| Pain Point | NeoTask Solution |
| :--- | :--- |
| **Task blockage under heavy concurrency** | Priority queueing & task worker pool isolation |
| **Unreliable long-running tasks** | Automatic state persistence, health check & retry mechanism |
| **Complex SDK setup** | Lightweight Pythonic interface with zero friction |



---

## Features

- **No External Services** - Pure Python implementation, no Redis/PostgreSQL required
- **Immediate Tasks** - Supports priority scheduling, high-priority tasks execute first
- **Scheduled Tasks** - Supports delayed execution, fixed intervals, and Cron expressions
- **Asynchronous Concurrency** - Based on asyncio, multi-worker concurrent processing
- **Automatic Retry** - Failed tasks automatically retry with configurable attempts
- **Persistence** - Multiple storage backends: Memory/SQLite/Redis
- **Distributed Support** - Redis shared queue, distributed lock, node heartbeat, and failed-task reclaim
- **Event Callbacks** - Supports task lifecycle event listeners
- **Progress Reporting** - Executors can publish progress updates; subscribers receive `task.progress` events
- **Custom Failure Reason** *(v1.1)* - Business-level failure reasons, distinct from system exceptions
- **Cost Tracking** *(v1.1)* - Aggregate tokens, calls, and estimated cost per task or batch
- **Parent-Child Association** *(v1.1)* - Link tasks to a parent and query the relationship
- **Checkpoint & Resume** *(v1.1)* - Save intermediate state and resume from the latest checkpoint
- **Checkpoint History & Rollback** *(v1.14)* - Read/list historical checkpoint versions (`load_checkpoint(version=...)` / `list_checkpoints`) and roll a terminal task back to an earlier version with a reason (`rollback_checkpoint`), truncating newer versions so retries resume from the restored head
- **Shared Blackboard** *(v1.1; Memory / SQLite / Redis since v1.14)* - Key-value shared context with scoped namespaces (task / group / session), optional TTL, and `max_entries` LRU eviction
- **Session Dimension** *(v1.14)* - Optional `session_id` (up to 128 chars) on tasks, indexed per-session queries (`TaskQuery` / `list_tasks(session_id=...)`), and per-session cost aggregation (`get_cost_summary(session_id=...)`); pairs with Blackboard `scope="session:<id>"`
- **Agent Identity Metadata** *(v1.14 P2)* - Optional `agent_id` (up to 256 chars) / `agent_version` (up to 128 chars) on tasks with identity queries (`TaskQuery` / `list_tasks(agent_id=..., agent_version=...)`), aligned with Shared Contracts `agent` fields; no capability matching
- **MCP Tool Adapter** *(v1.14 P2, optional `neotask[mcp]`)* - `neotask.contrib.mcp.McpToolExecutor` wraps MCP tool calls as schedulable, retryable tasks with progress reporting; `isError` becomes business failure `mcp_tool_error` (optionally retryable); no tool schema in core
- **Vector Memory** *(v1.14 P2, optional `neotask[vector-pg]`)* - `neotask.contrib.vector_memory` provides the `VectorMemoryStore` port, an in-process `InMemoryVectorStore`, and a Postgres/pgvector `PgVectorMemoryStore`; cosine search, scope isolation, TTL and dimension checks without an embedding-model dependency
- **Budget Scope Inheritance** *(v1.14 P2)* - chain-level `chain_max_cost` / `chain_max_tokens` on `submit_chain`, parent budget anchoring for parent-child tasks, and session budgets via `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig.session_budgets`; aggregate usage above a scope cap fails the reporting task with `BUDGET_EXCEEDED`
- **Evals Write/Read Path** *(v1.14)* - `report_evaluation` stores a latest-wins `{score, labels, evaluator}` object on a task (terminal tasks allowed), emits `task.evaluation_reported`, exposes it in task JSON / result views / `explain_task`, and aggregates with `get_evaluation_summary`; scores are not interpreted and never affect scheduling
- **Read-only Analytics** *(v1.14)* - `neotask analytics` (and `neotask.contrib.analytics.build_quality_report`) consumes durable events read-only and aggregates success rate, retry rate and token cost by `task_type` / `session` / `group` with a `--min-samples` cold-start threshold; `task.cost_reported` is now persisted with durable events for accurate retry/late cost totals
- **SQLite Group Commit** *(v1.14, opt-in)* - Batches concurrent SQLite transactions into fewer `BEGIN/COMMIT` cycles (`sqlite_group_commit`, default off); failures roll back the batch and replay item-by-item in order
- **Human-in-the-loop** *(v1.3)* - Tasks wait for an external signal and release the worker slot
- **Group Limits** *(v1.5)* - Process-local per-group concurrency caps and start-rate limits
- **Periodic Slot Dedupe** *(v1.5)* - Multi-instance periodic runs are deduplicated by deterministic slot IDs
- **Reliable Durable Events** *(v1.6, opt-in)* - Lifecycle events are written in the same transaction as state changes (Memory/SQLite/Redis); at-least-once consumers, per-consumer offsets, backoff retry, dead letters, capacity guards and backpressure
- **Durable Progress Events** *(v1.6, opt-in)* - Persist throttled `task.progress` events with an independent retention window
- **Event Inspection** *(v1.6)* - Read-only event APIs (`/api/events`, SSE stream), a `neotask events` CLI, and an `event_store` section in `get_metrics()`
- **Agent Embedding** *(v1.10)* - `current_task()` execution context, display-oriented `snapshot()`, progress substeps, `rate_limit_key` alias, dead-letter UI, and read-only `cluster status`
- **Task Dependency & Execution Policies** *(v1.11)* - single-parent `depends_on` / `submit_chain`, deterministic release and failure propagation, `RetryPolicy` backoff, `explain_task()`, and PENDING `update_priority()`
- **NeoFlow Execution Plane Integration** *(v2.0, optional `neotask[flow]`)* - task inbound, EventStore-driven outbound, instance registry, active execution coordination (lease renewal / checkpoint / inventory), task-level pause/resume, HTTPS webhook (certificate/hostname verification and SSRF protection), per-target isolation, Prometheus metrics and structured logs; zero extra overhead for 1.x when not attached



------

## Use Cases

| Scenario | Description | Recommended Configuration | Entry Point |
| :--------------------- | :--------------------------- | :---------------------- | :------------ |
| **AI Text-to-Image/Video Generation** | Queue time-consuming tasks to avoid blocking main flow | `worker_concurrency=3` | TaskPool |
| **Batch File Processing** | Batch operations like transcoding, compression, uploading | `worker_concurrency=10` | TaskPool |
| **Web Scraping Scheduling** | Distributed scraping to prevent being blocked | `storage_type="redis"` | TaskPool |
| **Scheduled Report Sending** | Send daily reports at 9 AM | `cron="0 9 * * *"` | TaskScheduler |
| **Delayed Notifications** | Send reminders 5 minutes after user action | `delay_seconds=300` | TaskScheduler |
| **Heartbeat Detection** | Check service health status every 30 seconds | `interval_seconds=30` | TaskScheduler |
| **Background Data Analysis** | Execute data aggregation tasks at night | `cron="0 2 * * *"` | TaskScheduler |



---

## Architecture & Evolution

```mermaid
flowchart TB
    subgraph ACCESS["Access & Public API"]
        direction LR
        APP(["Agent / Business App<br/>sync / async calls"])
        API["HTTP / CLI / Web console<br/>submit · query · operate"]
        POOL[["TaskPool<br/>immediate · batch · wait"]]
        TS[["TaskScheduler<br/>delay · interval · cron"]]
        ENGINE[["TaskEngine<br/>async-only entry"]]
    end

    subgraph CORE["Execution Core"]
        direction LR
        DISPATCH["TaskDispatcher<br/>normalize · idempotent · enqueue"]
        LIFE["LifecycleManager<br/>state machine · cache · result view · TTL"]
        QUEUE["QueueScheduler<br/>priority queue + delayed queue"]
        WORKER["WorkerPool<br/>concurrency · group gate · retry"]
        PREFETCH["TaskPrefetcher<br/>batch prefetch · backpressure"]
        EXEC["Executors<br/>async / thread / process / custom"]
    end

    subgraph CTX["Execution Context"]
        direction LR
        TASKCTX["TaskContext<br/>current_task · metadata · trace"]
        PROGRESS["ProgressReporter<br/>progress · message · step/total_steps"]
        STATE["Checkpoint · Cost · Signal<br/>checkpoint · cost · human-in-the-loop"]
    end

    subgraph REL["Reliability & Events"]
        direction LR
        BUS["EventBus<br/>lifecycle + progress events"]
        DURABLE["DurableDispatcher<br/>sequence · offsets · at-least-once"]
        DLQ["Retry & Dead Letters<br/>retry · dead letters · replay"]
        LOCK["LockManager<br/>Memory/Redis · fencing · WatchDog"]
        HEART["Heartbeat & Reclaimer<br/>node heartbeat · orphan reclaim"]
    end

    subgraph OPS["Observability & Ops"]
        direction LR
        METRICS["metrics<br/>counters · queue depth · health"]
        SNAPSHOT["snapshot<br/>display contract · worker utilization"]
        CONSOLE["Web console<br/>tasks · /deadletters"]
        CLI["CLI<br/>cluster status · diagnose · compact"]
    end

    subgraph DATA["Storage"]
        direction LR
        MEM[("Memory<br/>in-process")]
        SQL[("SQLite<br/>single-node persistence")]
        REDIS[("Redis<br/>shared queue / locks / heartbeat")]
    end

    NEOFLOW["NeoFlow 2.0<br/>DAG decomposition · dispatch · state progression"]:::external

    APP --> POOL
    API --> POOL
    TS --> POOL
    ENGINE --> DISPATCH
    POOL --> DISPATCH
    DISPATCH --> LIFE
    DISPATCH --> QUEUE
    QUEUE --> WORKER
    PREFETCH --> WORKER
    WORKER --> EXEC
    EXEC --> TASKCTX
    TASKCTX --> PROGRESS
    TASKCTX --> STATE
    LIFE --> BUS
    LIFE --> DURABLE
    DURABLE --> DLQ
    WORKER --> LOCK
    WORKER --> HEART
    LIFE --> DATA
    QUEUE --> DATA
    DURABLE --> DATA
    POOL --> METRICS
    POOL --> SNAPSHOT
    POOL --> CONSOLE
    POOL --> CLI
    POOL -. "execution-plane integration" .-> NEOFLOW

    classDef entry fill:#EEF2FF,stroke:#6366F1,color:#1E1B4B,stroke-width:1.4px
    classDef api fill:#E0F2FE,stroke:#0284C7,color:#0C4A6E,stroke-width:1.4px
    classDef core fill:#ECFDF5,stroke:#059669,color:#064E3B,stroke-width:1.4px
    classDef context fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px
    classDef reliability fill:#FEF2F2,stroke:#DC2626,color:#7F1D1D,stroke-width:1.4px
    classDef ops fill:#F5F3FF,stroke:#7C3AED,color:#4C1D95,stroke-width:1.4px
    classDef storage fill:#F8FAFC,stroke:#475569,color:#0F172A,stroke-width:1.4px
    classDef external fill:#FFFFFF,stroke:#94A3B8,color:#475569,stroke-dasharray:5 3

    class APP,API entry
    class POOL,TS,ENGINE api
    class DISPATCH,LIFE,QUEUE,WORKER,PREFETCH,EXEC core
    class TASKCTX,PROGRESS,STATE context
    class BUS,DURABLE,DLQ,LOCK,HEART reliability
    class METRICS,SNAPSHOT,CONSOLE,CLI ops
    class MEM,SQL,REDIS storage

    style ACCESS fill:#F8FAFF,stroke:#C7D2FE,stroke-width:1px
    style CORE fill:#F0FDF4,stroke:#A7F3D0,stroke-width:1px
    style CTX fill:#FFFBF5,stroke:#FED7AA,stroke-width:1px
    style REL fill:#FFF7F7,stroke:#FECACA,stroke-width:1px
    style OPS fill:#FAF8FF,stroke:#DDD6FE,stroke-width:1px
    style DATA fill:#F8FAFC,stroke:#CBD5E1,stroke-width:1px
```

> Solid arrows are in-process/required paths; dashed arrows are optional, delegated or external boundaries.
> The storage layer persists tasks, queues, durable events and checkpoints; `snapshot()` and the local operations
> surfaces are read-only views over the same runtime state.

**Development Roadmap**

**Note**: NeoTask is a self-sufficient local execution SDK — DAG decomposition, task dispatch and state progression belong to an upper-layer **control plane** (NeoFlow), which NeoTask only integrates with as an **execution plane** (pull task → run handler → report event). v2.0 (NeoFlow execution-plane integration) : built-in DAG, dynamic routing and a plugin system remain out of scope.

> The only UI is an optional single-node **operations panel** (`neotask[ui]`) for the current node — task details plus signal / cancel / retry and read-only durable-event views, with audit logging and optional token protection. It has no cross-node view and no delete operation. Launch it with `neotask webui --executor module:func`, or embed `WebUIServer` into an existing process. The task/event wire contract is frozen across 1.x — see [API reference](https://task.helpenx.com/en/docs/v2.0/api-reference/).

```mermaid
timeline
    title NeoTask Architecture Evolution Roadmap

    section v0.1
        Basic Task Pool : Local Memory Queue
                        : Async Execution Engine
                        : Memory/SQLite Storage

    section v0.2
        Observability : Event Bus
                      : Metrics Collection
                      : Health Check

    section v0.3
        Scheduled Tasks : Delayed Queue/Time Wheel
                        : Periodic Tasks
                        : Cron Expression

    section v0.4
        Distributed Base : Redis Shared Queue
                         : Distributed Lock

    section v0.5
        Performance Optimization : Prefetch Mechanism
                                : Batch Operations
                                : Connection Pool

    section v1.0
        High Availability : Watchdog Renewal
                          : Timeout Detection
                          : Automatic Fault Recovery

    section v1.1
        Local Capability : Checkpoint & Resume
                                     : Cost Tracking
                                     : Parent-Child Association
                                     : Local Context Store
                                     : Custom Failure Reason

    section v1.2
        Performance & Monitoring : Batch Write Optimization
                                : Query Indexing
                                : Progress Throttling
                                : Event Dispatch Batching
                                : get_metrics Snapshot
                                : Benchmark Suite

    section v1.3
        Human-in-the-Loop : Waiting Status (durable)
                          : task.waiting / task.signal_received
                          : Suspend & Resume via Checkpoint

    section v1.4
        Single-Node Console : Task List Ordering & Pagination
                           : Signal / Cancel / Retry Console
                           : Prometheus Exporter
                           : Crash Recovery & Shutdown Matrix

    section v1.5
        Single-Node Dedupe & Group Limits : Slot-Scoped Periodic Task ID
                              : Restart / Replay Dedupe
                              : Group Concurrency Cap
                              : Token-Bucket Rate Limit

    section v1.6
        Reliable Local Events : Durable Event Outbox
                              : Atomic Event Persistence
                              : Terminal Event Replay
                              : Local Retry & Dead Letter

    section v1.7
        Idempotent & Structured Tasks : Business Idempotency Key
                                       : Metadata Queries & Batch IDs
                                       : Per-Task Retry & Timeout
                                       : Structured Errors & Parallel Wait

    section v1.8
        Execution Extensibility & Throughput : Stable Executor Protocol & Entry Points
                                              : Completion-Path Profiling & Fixes
                                              : Reproducible Baselines & Variance Bounds

    section v1.9
        Production Operations & Scheduling : Reserved System-Internal Priority, No User Opt-In
                                           : Observability, Diagnostics & Dead-Letter Ops
                                           : Single-Host Multi-Process Deployment

    section v1.10
        Agent Embedding & Local Ops : current_task(), snapshot(), progress substeps
                                    : Dead-letter UI & read-only cluster status
                                    : Purge, TTL semantics & SQLite compact

    section v1.11
        Task Dependencies & Policies : Single-parent depends_on / submit_chain
                                     : RetryPolicy & explain_task()
                                     : PENDING-only update_priority()

    section v1.12
        Production Presets & Waits : Production presets (sqlite / redis)
                                   : wait_any & completion-notification fast path
                                   : Executor routing & fan-in recipes

    section v1.13
        Streaming, Budget & Retry : iter_results_async / as_completed
                                  : max_cost / max_tokens budget guard
                                  : NonRetryableError & retryable failures
                                  : Agent embedding practices

    section v1.14 (Released)
        Local Digital-Employee Base : Blackboard port & Redis / SQLite backends
                                    : Session dimension & aggregation
                                    : Evaluation report & summary
                                    : Read-only analytics, checkpoint history & rollback
                                    : SQLite write batching (C4b)

    section v2.0
        NeoFlow Execution Plane: Task Source / Consumer (pull)
                                          : Event Reporting (EventSink / EventReporter + Delivery State)
                                          : HTTPS Webhook Outbound / Registry & Multi-Target Isolation
                                          : Instance Registry: Capability & Resource
                                          : Execution Coordination (Lease / Checkpoint / Inventory)
                                          : Task-level Pause/Resume & Control Messages
                                          : Prometheus Metrics & Structured Logs


    section sandbox 1.0
        Optional Companion : Sandbox / Execution / Workspace / Lease
                           : Process & OCI Adapters
                           : Attestation & Capability

    section sandbox 1.1
        Pool & Reuse : Prewarm & Shared Lease
                     : Workspace Snapshots
                     : Public Execution API
```

> The optional companion `neotask-sandbox` has an independent version line, starts on demand, and does not consume a core minor.
>
> The 1.x / 2.x capability split and current release status are detailed in the [Roadmap](https://task.helpenx.com/en/docs/v2.0/roadmap/); the v1.14 additions are documented in [Shared context (Blackboard)](https://task.helpenx.com/en/docs/v2.0/blackboard/), [Session dimension](https://task.helpenx.com/en/docs/v2.0/session/), [Evaluation reporting (Evals)](https://task.helpenx.com/en/docs/v2.0/evaluations/), [Read-only quality report](https://task.helpenx.com/en/docs/v2.0/analytics/), [Checkpoint history and rollback](https://task.helpenx.com/en/docs/v2.0/checkpoint/#checkpoint-history-rollback) and [SQLite group commit](https://task.helpenx.com/en/docs/v2.0/sqlite-group-commit/).
>

------

## Quick Start

### Installation

**Requirements**: Python ≥ 3.10. The base package depends on `aiosqlite` (SQLite storage) and `croniter` (Cron expressions); Redis (`neotask[redis]`), psutil (`neotask[monitor]`), the single-node operations panel (`neotask[ui]`), the Prometheus exporter (`neotask[metrics]`), and the optional NeoFlow execution-plane integration (`neotask[flow]`; declares the Redis adapter dependency, webhook uses stdlib only) are optional extras.

```sh
# Basic installation
pip install neotask

# With Redis distributed support
pip install neotask[redis]

# NeoFlow execution-plane integration (v2.0 optional subpackage)
pip install "neotask[flow]"

# Full installation
pip install neotask[full]
```

PyPI distributions bundle the pinned HelpenX Shared Contracts `v0.4.0` package (fetched and verified from `https://contracts.helpenx.com` during release builds), so `load_contract_bundle()` works offline after installation. Source checkouts without a generated bundle fetch the pinned version into the local cache on first use; set `NEOTASK_CONTRACTS_DIR` to override with an external directory. See [HelpenX contract adapter](https://task.helpenx.com/en/docs/v2.0/helpenx-contract-adapter/#contract-bundle).

Version lines: pin the maintained 1.x line with `pip install "neotask>=1.14,<2"`; the 2.x line uses `pip install "neotask>=2,<3"` (currently 2.0.0, which is also what plain `pip install neotask` resolves to). Both lines share the same pinned Shared Contracts baseline (`0.4.0`); the 2.0 core inherits the full 1.x (1.15.1) baseline, while `PAUSED` and `neotask.flow` are 2.x-only capabilities; see [1.x / 2.x compatibility](https://task.helpenx.com/en/docs/v2.0/helpenx-contract-adapter/#version-compatibility).



### Immediate Tasks (TaskPool)

```python
from neotask import TaskPool

async def process(data):
    return {"result": "done", "data": data}

# Create task pool
pool = TaskPool(executor=process)

# Submit task
task_id = pool.submit({"id": 123})

# Wait for result
result = pool.wait_for_result(task_id)

pool.shutdown()
```

### Scheduled Tasks (TaskScheduler)

```python
from neotask import TaskScheduler

scheduler = TaskScheduler(executor=process)

# Execute after 60 seconds delay
scheduler.submit_delayed({"id": 123}, delay_seconds=60)

# Execute every 5 minutes
scheduler.submit_interval({"id": 123}, interval_seconds=300)

# Execute daily at 9 AM
scheduler.submit_cron({"id": 123}, "0 9 * * *")

scheduler.shutdown()
```

### Using Context Manager

```python
with TaskPool(executor=process) as pool:
    task_id = pool.submit({"id": 123})
    result = pool.wait_for_result(task_id)
```

Async hosts can hoist the lifecycle to the application lifespan with `async with TaskPool(...) as pool`; the pure-async entry also supports `async with TaskEngine(...) as engine`, avoiding creating and destroying a pool per request.

### Using Event Callbacks

```python
from neotask import TaskPool

async def on_task_created(event):
    print(f"Task created: {event.task_id}")

async def on_task_completed(event):
    print(f"Task completed: {event.task_id}, Result: {event.data}")

async def on_task_failed(event):
    print(f"Task failed: {event.task_id}, Error: {event.data}")

pool = TaskPool(executor=my_executor)
pool.start()

# Register event callbacks
pool.on_created(on_task_created)
pool.on_completed(on_task_completed)
pool.on_failed(on_task_failed)

task_id = pool.submit({"test": "event"})
result = pool.wait_for_result(task_id)
```

### Reporting Task Progress

Call `report_progress()` inside an async executor (or `report_progress_sync()` in athread executor) to publish progress updates; subscribe with `pool.on_progress()`:

```python
from neotask import TaskPool, report_progress

async def transcode(data):
    await report_progress(0.2, "probing")
    # ... do the work ...
    await report_progress(0.8, "encoding")
    return {"ok": True}

async def on_progress(event):
    print(f"{event.task_id}: {event.data['progress']:.0%} {event.data['message']}")

pool = TaskPool(executor=transcode)
pool.on_progress(on_progress)
pool.start()
task_id = pool.submit({})
pool.wait_for_result(task_id)
```

Progress is also persisted on the task record (`get_task(task_id)["progress"]`) and set to `1.0` when the task succeeds. Reporting outside a task execution context is a safe no-op (returns `False`).

### Agent Embedding (v1.10)

Handlers can read the current task context and publish staged progress; hosts can use `snapshot()` for stable display data:

```python
from neotask import TaskPool, TaskPoolConfig, current_task, report_progress

async def handler(data):
    task = current_task()
    await report_progress(0.5, "inference", step=2, total_steps=3)
    return {"task_id": task.task_id, "text": data["prompt"]}

async def main():
    with TaskPool(handler, TaskPoolConfig.memory()) as pool:
        task_id = pool.submit({"prompt": "hello"}, rate_limit_key="user:42")
        result = await pool.wait_for_result_async(task_id, timeout=30)
        print(result, pool.snapshot())
```

- `rate_limit_key` is an alias for `group` and remains **process-local**, not a Redis global quota;
- use `*_async` in async endpoints and the sync `wait_for_result` in ordinary threads; do not call sync APIs from the pool loop;
- `ProcessExecutor` does not propagate ContextVar across processes, so `current_task()` returns `None` there.

See [Agent embedding guide](https://task.helpenx.com/en/docs/v2.0/agent-embedding/) for FastAPI/LangGraph recipes, sync/async boundaries, TTL/purge, dead-letter UI and user-owned containerization.
Runnable examples: `examples/30_fastapi_embed.py`, `31_agent_chain.py`, `32_progress_steps.py`.

Operations:

```bash
neotask cluster status --redis-url redis://127.0.0.1:6379/2
neotask storage compact --sqlite-path data/tasks.db --vacuum
```

See [operations and diagnostics](https://task.helpenx.com/en/docs/v2.0/operations/) for cluster status fields, dead-letter views, compact, worker status and diagnostics bundles.

### Task Dependency & Execution Policies (v1.11)

A lightweight single-parent, same-store dependency primitive: `depends_on=parent_id` keeps the child unqueued until the parent succeeds; parent failure, cancellation, or a missing parent propagates deterministic error codes, and startup reconciliation covers crash windows:

```python
from neotask import RetryPolicy, TaskPool, TaskPoolConfig

async def step(data):
    return {"step": data["step"], "parent": data.get("__parent_result__")}

with TaskPool(step, TaskPoolConfig.memory()) as pool:
    task_ids = pool.submit_chain(
        [
            {"data": {"step": "fetch"}},
            {
                "data": {"step": "transform"},
                "retry_policy": RetryPolicy(
                    max_retries=3, delay=0.5, backoff="exponential", max_delay=5.0
                ),
            },
        ],
        inject_parent_result=True,
    )
    print(pool.explain_task(task_ids[1]))
```

- `explain_task(task_id)` returns a stable schema v1 (read-only, no `data`/`result`): queue position, dependency blocking, effective retry settings and `next_delay`, last error code, and deterministic suggestions; the Web detail view shows the same block.
- `update_priority(task_id, priority)` only applies to `PENDING` tasks (user priorities `0–3`): it CAS-updates the field and then best-effort reprioritizes the queue; it never preempts `RUNNING`.
- **Boundaries**: single parent, linear, same store; works with single-host multiprocess Redis, not guaranteed across hosts; Memory is in-process only and SQLite is single-writer. Not a DAG — multi-parent fan-in and dynamic routing belong to 2.0 / NeoFlow. Blocked children remain `PENDING` (check `blocked` from `explain_task()`); delayed/periodic entry points reject dependencies and `retry_policy`; `RetryPolicy` has no jitter; periodic task instances are not dependency parents.

Runnable examples: `examples/33_dependency_chain.py`, `34_retry_policy.py`. See the [v1.11 plan](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.11-plan.md) and [execution contract](https://github.com/neopen/neotask/blob/main/docs/neotask-execution-contract.md).

### Production Presets, Event-Driven Waits & Recipes (v1.12)

`TaskPoolConfig.production` / `SchedulerConfig.production` return an opinionated, persistent-storage starting point:

```python
from neotask import TaskPool, TaskPoolConfig

config = TaskPoolConfig.production("sqlite", sqlite_path="tasks.db")
# Redis shared queue: lock_type="redis" is set automatically
# redis_config = TaskPoolConfig.production("redis", redis_url="redis://127.0.0.1:6379/0")
# Durable events stay opt-in: durable_events=True

with TaskPool(handler, config) as pool:
    ids = [pool.submit({"job": i}) for i in range(3)]
    first = pool.wait_any(ids, timeout=30)   # first terminal result view
    views = pool.wait_all(ids, timeout=30)   # same contract as v1.7
```

- Presets accept `sqlite` / `redis` only (memory is rejected); `durable_events=True` enables `EventStoreConfig(enabled=True)` and pins `running_persist_delay=0`; other fields keep current defaults (`worker_concurrency=10`, `max_retries=3`, `idempotency_ttl=86400`, default `sqlite_path`, etc.) and can be customized with `dataclasses.replace` — this is a starting point, not full production tuning, and it does not lower concurrency. Durable events add measurable write overhead (SQLite throughput roughly halves in the profile), so enable only when needed.
- `wait_all` now wakes from local completion notifications (memory / sqlite no longer poll storage per tick; Redis keeps a 0.05s cross-process fallback); result order, missing-ID and timeout semantics are unchanged. It is the batch aggregation API (ordered list of result views); for per-task streaming use `iter_results_async` / `as_completed` below. On Redis the 0.05s fallback re-checks all unfinished tasks, so for thousands of tasks prefer grouped waits or event subscription.
- `wait_any[_async]` returns the first terminal task's result view (failed / cancelled count as terminal), ignores missing IDs, returns `None` for empty / all-missing input, and raises `WaitAnyTimeoutError` (`WAIT_ANY_TIMEOUT`) on timeout without cancelling tasks; `TaskScheduler` forwards `wait_all` / `wait_any`.
- **Recipes, not core**: executor routing via `neotask.executors` + per-task `executor_options` (`examples/35_executor_routing.py`) — core never interprets `executor_options`, and routing keys/stability depend on the host-registered factory; CPU-bound work can set `executor_type="process"` directly to use the built-in `ProcessExecutor` (no ContextVar propagation; handler and data must be serializable) without any routing recipe. Process-local fan-in uses `wait_all` + a normal submit (`examples/36_local_fan_in.py`). Core dependencies remain single-parent: no general event-aggregation engine and no multi-parent fan-in in 1.x.
- SQLite write-path profiling ([v1.12 profile](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.12-sqlite-write-profile.md)): write-path share is ~50% of wall time and modeled batch-16 group-commit gain is 39–41%; group commit is **not** implemented in v1.12 and is left to a separate C4b plan. The production preset does not reduce concurrency — lower `worker_concurrency` yourself or switch to Redis for write-heavy workloads; `submit_many` cuts transactions (900→601) but p95 latency rises from 49ms to 2570ms in the profile, so use it with care for latency-sensitive work.

Runnable examples: `examples/35_executor_routing.py`, `36_local_fan_in.py`. See the [v1.12 plan](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.12-plan.md).

### Streaming Results, Budget Guard, Retry Classification & Agent Practices (v1.13.0)

> Streaming results (`iter_results_async` / `as_completed`), the budget guard (`max_cost` / `max_tokens`), retry classification (`NonRetryableError` / `report_failure(..., retryable=True)`) and agent practices ([Agent embedding guide](https://task.helpenx.com/en/docs/v2.0/agent-embedding/) + examples 37–39) are released in v1.13.0 (2026-12-20, C1–C4); see the [v1.13 plan](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.13-plan.md) and [test report](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.13-test-report-2026-12-20.md).

```python
for view in pool.as_completed(ids, timeout=30):        # sync iterator (external threads)
    handle(view)                                       # yields in completion order
async for view in pool.iter_results_async(ids, timeout=30):  # async generator
    handle(view)
```

- **Streaming results**: `iter_results_async(task_ids, timeout=None)` (async generator; `TaskPool`, `TaskScheduler`, `TaskEngine`) and `as_completed(task_ids, timeout=None)` (sync iterator; `TaskPool`, `TaskScheduler`; raises `RuntimeError` inside the pool event-loop thread). Dedupe preserving input order, ignore missing IDs, end immediately on empty/all-missing input; already-terminal tasks yield first in input order, then the rest in completion order; failed/cancelled also yield views. Shared deadline timeout raises `WaitStreamTimeoutError` (`WAIT_STREAM_TIMEOUT`, fields `completed` / `timed_out` / `timeout`) without cancelling tasks; closing an early-exited stream releases all completion listeners. Shares the v1.12 completion-notification fast path; Redis keeps the 0.05s cross-process fallback backed by an internal `get_many` repository batch read (memory direct, SQLite chunked `IN`, Redis chunked `MGET`, batch size 500; not public API). `wait_all` / `wait_any` contracts stay unchanged.
- **Budget guard (opt-in, C2 implemented)**: per-task `max_cost` / `max_tokens`, validated on submit and persisted (rejects bool, negative values, NaN/Inf and wrong types with `InvalidTaskFieldError`; old SQLite databases add the columns automatically). Evaluated at the single `TaskLifecycleManager.apply_cost` point with a strict `>` comparison (equal to the cap does not trigger); exceeding it fails the task with `FAILED` + `BUDGET_EXCEEDED` (`retryable=false`, `failure_reason="budget_exceeded"`), keeps accumulated cost, and skips auto-retries and dead letters. Cost reports to terminal tasks append cost without changing state/errors. Enforcement is cooperative on cost reports / task completion and does not interrupt in-flight model calls.
- **Budget helpers (C2 implemented)**: inside a handler, `neotask.remaining_budget()` returns a read-only snapshot (async / thread; `None` without a budget or outside execution context; process executors report via `pool.report_cost`, which triggers the same check). `explain_task` adds an optional `budget` section only when a budget cap is configured, keeping `schema_version: 1`; result views add no budget fields.
- **Retry classification (C3 implemented)**: raising `NonRetryableError` from a handler finalizes the task as `FAILED` (`error_info.code="NON_RETRYABLE_ERROR"`, `retryable=false`, `failure_reason=null`) with no retry, no dead letter and unchanged `retry_count`. `neotask.report_failure(reason, detail="", *, retryable=False)` keeps its default behavior; `retryable=True` enters the existing auto-retry/backoff chain with `error_info.code="BUSINESS_FAILURE"` / `retryable=true` and preserved `failure_reason`, moves to the existing dead letter on exhaustion, and clears `failure_reason` on a successful retry. `pool.report_failure[_async]` remains direct-failure only (no `retryable` parameter, since the parent process cannot guarantee executor state or lock semantics). `explain_task` adds a deterministic `NON_RETRYABLE_ERROR` suggestion and the HelpenX contract maps it to `PERMANENT / retryable=false`.
- **Agent practices (C4 implemented)**: the [Agent embedding guide](https://task.helpenx.com/en/docs/v2.0/agent-embedding/) covers streaming consumption, budgets, retry classification, artifact references, cancellation boundaries and trace propagation. Runnable examples: `examples/37_streaming_results.py`, `38_budget_guard.py`, `39_retry_classification.py` (assertions also run in unit tests); no core API or contract fields added. The v1.14 evaluation, Session, Blackboard, checkpoint rollback and quality report pages are [Evals](https://task.helpenx.com/en/docs/v2.0/evaluations/), [Session](https://task.helpenx.com/en/docs/v2.0/session/), [Blackboard](https://task.helpenx.com/en/docs/v2.0/blackboard/), [Checkpoints](https://task.helpenx.com/en/docs/v2.0/checkpoint/#checkpoint-history-rollback) and [Analytics](https://task.helpenx.com/en/docs/v2.0/analytics/).
- **Verification / reflection recipe (v1.14, docs + example)**: the [Verification / reflection recipe](https://task.helpenx.com/en/docs/v2.0/verify-reflect-recipe/) shows a host-side `@with_verifier` decorator composing `submit_chain`, checkpoints and `rollback_checkpoint(reason=...)` with `NonRetryableError` (quality rejection) and `report_failure(..., retryable=True)` (transient verifier failure); runnable in `examples/42_verify_reflect_recipe.py`, still with no new core API.
- Out of scope: cross-process shared rate limits, SQLite C4b write batching, multi-parent fan-in / DAG, forced interruption, artifact storage or an LLM gateway.

### NeoFlow Execution Plane Integration (v2.0, optional)

v2.0 exposes the optional `neotask.flow` subpackage for NeoFlow control-plane integration: inbound `TaskSource/TaskConsumer`, outbound `EventSink/EventReporter` (EventStore + Delivery State), `InstanceRegistry`, active execution coordination `ExecutionChannel/ExecutionReporter` (lease renewal, checkpoint/inventory reporting) and task-level `PAUSED` pause/resume. Ports can use different transports: Redis Streams (`NeoFlowAdapter`), stdlib HTTPS webhooks (`WebhookEventSink` / `WebhookInstanceRegistry` with certificate/hostname verification, SSRF protection, and credentials kept out of payloads), or custom implementations. Outbound supports multiple isolated targets through `FlowConfig.extra_outbounds`.

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.flow import FlowConfig, FlowIntegration, OutboundConfig, InboundConfig
from neotask.flow.adapters import WebhookEventSink

pool = TaskPool(
    executor=handler,
    config=TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db", durable_events=True),
)
FlowIntegration.attach(
    pool,
    FlowConfig(
        inbound=InboundConfig(source=my_task_source),
        outbound=OutboundConfig(
            sink=WebhookEventSink(url="https://events.example.com/neotask"),
            target_id="webhook-primary",
        ),
    ),
)
pool.start()
```

- Inspect per-port metrics with `await integration.collect_metrics()` and Prometheus text with `await integration.render_metrics()`; structured logs carry `task_id` / `message_id` / `event_id` / `target_id` / `instance_id`.
- A single failing port does not block local execution or other ports; see `examples/40_flow_mixed_transport.py` and `examples/41_flow_port_resilience.py`.
- 1.x users need no upgrade: when `FlowIntegration` is not attached, `neotask.flow` is not imported and no extra components, loops, or connections are created. See the [v2.0 upgrade guide](https://task.helpenx.com/en/docs/v2.0/flow-upgrade-guide), [NeoFlow integration notes](https://task.helpenx.com/en/docs/v2.0/neoflow-integration), and [ports and error codes](https://task.helpenx.com/en/docs/v2.0/flow-ports-and-errors).

### Reliable Durable Events (v1.6, opt-in)

Enable the event store to persist lifecycle events in the same transaction as state changes. Consumers resume from persisted offsets; failed deliveries are retried with backoff and finally parked in per-consumer dead letters instead of being dropped:

```python
from neotask import EventStoreConfig, TaskPool, TaskPoolConfig

config = TaskPoolConfig.sqlite("tasks.db")
config.event_store = EventStoreConfig(
    enabled=True,
    persist_progress=False,   # True also persists throttled task.progress events
    delivery_max_attempts=5,
)

async def audit(record):      # at-least-once: dedupe by record.event_id
    print(record.sequence, record.event_type, record.task_id)

with TaskPool(executor=my_executor, config=config) as pool:
    pool.register_event_consumer("audit", audit, start_from="earliest")
    task_id = pool.submit({"job": 1})
    pool.wait_for_result(task_id)

    records = pool.list_task_events(task_id)   # created -> started -> completed
    pool.get_metrics()["event_store"]          # sequences, lag, delivery counters
```

Inspect events without starting the pool, or read them through the operations panel
(`/api/events`, `/api/tasks/{id}/events`, SSE `/api/events/stream`):

```bash
neotask events --storage sqlite --sqlite-path tasks.db --task-id TSK... --json
```

Build a read-only local quality report from the same durable events (success rate,
retry rate and token cost grouped by `task_type` / `session` / `group`; groups with
fewer than `--min-samples` terminal tasks are marked `cold_start` and hide rates):

```bash
neotask analytics --storage sqlite --sqlite-path tasks.db --min-samples 20
neotask analytics --storage sqlite --sqlite-path tasks.db --json
```

Events outlive task rows and are pruned by their own retention policy; capacity rejections raise `EventStoreFullError` instead of silently dropping events, and dead letters can be replayed with `pool.replay_dead_letter(event_id, consumer)`. See
[Reliable durable events](https://task.helpenx.com/en/docs/v2.0/event-store/).

v1.9 adds reserved system-internal priority, event/lock/dead-letter operations surfaces, diagnostics, logical backup/migration (`neotask backup|restore|migrate`), and single-host multi-process deployment.
See [Roadmap](https://task.helpenx.com/en/docs/v2.0/roadmap/) and [Single-host multiprocess deployment](https://task.helpenx.com/en/docs/v2.0/deployment/).

### Quick Performance Check

Official benchmarks only describe one machine with one set of parameters. The fastest way to answer "will this perform well for my workload?" is to run your own executor locally:

```bash
# Sanity check with the built-in 5ms demo executor
python -m neotask.benchmark --tasks 200 --concurrency 8 --warmup 10

# Use a real executor: module:func or path.py:func (Windows absolute paths supported)
python -m neotask.benchmark --executor my_tasks:handle --tasks 500 --concurrency 16

# Machine-readable output for scripts / CI comparisons
python -m neotask.benchmark --executor my_tasks:handle --json
```

You can also use the unified entry point `neotask --benchmark` (available after installation, same parameters) or `python -m neotask --benchmark`. The report lists the task count, concurrency, warmup, timeout, prefetch, storage, executor mode, and
task data template used for this run.

You can also call it from code (`run_benchmark_async` in async code, `run_benchmark` in plain scripts):

```python
from neotask.benchmark import run_benchmark_async

result = await run_benchmark_async(my_executor, tasks=300, concurrency=8)
print(result.format())        # result.to_dict() is JSON-serializable
```

How the numbers are measured:

- Latency is end-to-end `created_at -> completed_at` (including queueing), computed
  over successful tasks only; p50/p95/p99 show the tail.
- Throughput = (succeeded + failed) / total duration; failures are counted
  separately and `max_retries=0` avoids retry amplification.
- The run always uses memory storage and disables health checks / metrics / reporter,
  so only the task execution path is measured.
- Synchronous executors are automatically run in a thread pool (reported as
  `thread`), so they do not block the worker event loop.
- Results reflect the current machine and parameters only. When comparing, keep
  `--tasks` / `--concurrency` / `--payload` identical and add `--warmup` to skip the
  initial idle backoff.



## API Reference

| Method                                                       | Description                                                  |
| :----------------------------------------------------------- | :----------------------------------------------------------- |
| `pool.submit(data, priority=2, delay=0)`                     | Submit task                                                  |
| `pool.submit_batch(tasks, priority=2, partial_on_error=False)` | Submit a batch of tasks (all-or-nothing by default; pass `partial_on_error=True` to tolerate partial failures — see [Batch submission semantics](#batch-submission-semantics)) |
| `pool.wait_for_result(task_id, timeout=300)`                 | Wait for result                                              |
| `pool.get_status(task_id)`                                   | Get status                                                   |
| `pool.cancel(task_id)`                                       | Cancel task                                                  |
| `pool.task_exists(task_id)`                                  | Check whether a task id is taken (idempotent resubmit)       |
| `pool.report_failure(task_id, reason, detail="")`            | Fail a running task with a business reason (skips auto-retry; no `retryable` parameter) |
| `neotask.report_failure(reason, detail="", *, retryable=False)` / `neotask.NonRetryableError` | v1.13 C3 handler-side failure classification: default direct failure; `retryable=True` uses the retry/dead-letter chain; raising `NonRetryableError` skips retries and dead letters (`NON_RETRYABLE_ERROR`) |
| `pool.submit(data, parent_task_id=parent_id)`                | Submit a child task associated with a parent                 |
| `pool.get_children(task_id)` / `pool.get_parent(task_id)`    | Query the parent-child relation                              |
| `pool.report_cost(task_id, tokens_in=0, tokens_out=0, api_calls=0, estimated_cost=None, currency=None)` | Add cost usage to a task and emit `task.cost_reported` |
| `pool.get_cost_summary(task_ids=None, *, session_id=None)`   | Aggregate cost across selected tasks or all tasks; `session_id` narrows to that session (intersection with `task_ids`, v1.14) |
| `pool.report_evaluation(task_id, score, labels=None, evaluator="")` | v1.14 write the latest evaluation `{score, labels, evaluator}` (finite score; labels ≤16 / ≤64 chars; evaluator ≤128 chars; terminal tasks accepted) and emit `task.evaluation_reported`; `_async` variant available |
| `pool.get_evaluation_summary(task_ids=None, *, session_id=None)` | v1.14 aggregate evaluation results: `{task_count, evaluated_count, average_score, min_score, max_score, label_counts, evaluator_counts}`; no scores -> `null`; supports `session_id` / `task_ids` intersection |
| `pool.save_checkpoint(task_id, state) / pool.load_checkpoint(task_id, version=None)` / `pool.list_checkpoints(task_id)` | Explicit checkpoint write / read latest or a specific version / list `{version, created_at}` history ascending (v1.14 adds version & list; `_async` variants available) |
| `pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` | v1.14 roll a terminal task back to a checkpoint version (default latest), truncate newer versions, inject state, record `{version, reason}` in `data["__checkpoint_rollback__"]`, and re-enqueue; `_async` variant available |
| `pool.submit(..., task_id=..., resume_from_checkpoint=True)` | Resubmit with an external id and inject its latest checkpoint |
| `pool.context_set(key, value, ttl=None, *, scope=None) / context_get(key, *, scope=None) / context_delete(key, *, scope=None)` | Shared blackboard (Memory / SQLite / Redis; `_async` variants available; `blackboard_max_entries` caps global size with LRU eviction) |
| `await neotask.wait_for_signal(signal, timeout=None, *, waiting_reason=None, prompt=None)` | Suspend the handler in `waiting` until a signal arrives; optional waiting reason and prompt (≤128 / ≤1024 chars) are stored in `__signal__` and emitted in `task.waiting` |
| `pool.signal(task_id, payload=None)`                         | Wake a `waiting` task and re-enqueue it (first come, first served) |
| `pool.list_tasks(status=None, limit=100, offset=0, *, session_id=None, agent_id=None, agent_version=None)` | List tasks, optionally filtered by status (e.g. `"waiting"`) and/or `session_id` / agent identity (v1.14 adds session filter, v1.14 P2 adds `agent_id` / `agent_version`); unknown status names raise `ValueError` |
| `pool.submit(..., task_type="etl", batch_id="b1", session_id="chat-7", agent_id="penshot", agent_version="1.2.0", tags=["a"], metadata={"region": "cn"}, idempotency_key="order-42")` | v1.7 structured fields and idempotent submit; `session_id` added in v1.14 (≤ 128 chars), `agent_id` (≤ 256) / `agent_version` (≤ 128) added in v1.14 P2; the same key + params returns the original task id, different params raise `IdempotencyConflictError` |
| `neotask.contrib.mcp.McpToolExecutor(session)` / `submit_mcp_tool(pool, "tool", {"q": "..."})` | v1.14 P2 optional MCP adapter: run MCP tool calls as tasks (`submit_mcp_tool_async` available; progress callbacks become `task.progress`; `isError` records `mcp_tool_error`, non-retryable by default, `tool_error_retryable=True` uses the retry chain) |
| `neotask.contrib.vector_memory.InMemoryVectorStore()` / `PgVectorMemoryStore(dsn, dimension=1536)` | v1.14 P2 optional vector memory: `upsert` / `search` (cosine similarity returning `{id, score, text, metadata}`) / `delete` / `count` / `clear`; scope isolation, TTL, fixed dimension per store; PG backend connects lazily and requires the pgvector extension |
| `pool.submit(..., max_retries=1, retry_delay=0)`             | Per-task retry overrides (fall back to global config when omitted) |
| `pool.submit(..., retry_policy=RetryPolicy(max_retries=3, delay=1, backoff="exponential", max_delay=30))` | v1.11 retry policy (conflicts with explicit `max_retries`/`retry_delay` raise) |
| `pool.submit(..., depends_on=parent_id)` / `pool.submit_chain(steps, inject_parent_result=False)` | v1.11 single-parent dependency and ordered chain; releases the child after parent success and can inject `data["__parent_result__"]` |
| `pool.submit(..., max_cost=0.25, max_tokens=10_000)`         | Per-task cost / token budget caps (v1.13 C2; also accepted by `submit_many`, `submit_batch` entries, `submit_chain` and `create_pending_task`; exceeding fails with `BUDGET_EXCEEDED` without retries) |
| `pool.submit_chain(steps, chain_max_cost=1.0, chain_max_tokens=50_000)` | v1.14 P2 chain-level aggregate budget caps shared by every step (`submit_chain_async` / scheduler supported); per-step `max_cost` / `max_tokens` remain independent |
| `TaskPoolConfig(session_budgets={"chat-7": {"max_cost": 1.0, "max_tokens": 50_000}})` | v1.14 P2 session budget: tasks submitted with matching `session_id` automatically join scope `session:<session_id>` and share the aggregate cap; also on `SchedulerConfig` / `EngineConfig` (`BudgetLimit` accepted) |
| `neotask.remaining_budget()`                                 | Read-only budget snapshot inside a handler (v1.13 C2; async / thread; returns `None` without a budget cap or outside execution context) |
| `pool.explain_task(task_id)`                                 | v1.11 task explanation (schema v1: queue / dependency blocking / retry / error / suggestions; no `data` or `result`; optional `budget` when a cap is configured, optional `budget_scope` when a budget scope is attached (v1.14 P2), optional `evaluation` when evaluated (v1.14), and optional `agent` when identity metadata is set (v1.14 P2)) |
| `pool.update_priority(task_id, priority)`                    | v1.11 change a `PENDING` task's user priority (0–3; best-effort queue reorder) |
| `pool.query_tasks(TaskQuery(...), limit=100, offset=0)` / `pool.count_tasks(TaskQuery(...))` | Structured AND queries over type / batch / session (v1.14) / agent identity (v1.14 P2) / tags / status / group / whitelisted metadata, stable `created_at DESC, task_id ASC` order |
| `pool.purge_tasks(TaskQuery(...), max_tasks=1000)`           | Delete terminal matches only; returns `{matched, deleted, skipped_non_terminal}` |
| `pool.wait_all(task_ids, timeout=None)`                      | Await many tasks with one shared deadline; results follow input order (`None` for missing), timeout raises `WaitAllTimeoutError` |
| `pool.iter_results_async(task_ids, timeout=None)`            | Async generator yielding result views in completion order; timeout raises `WaitStreamTimeoutError` (`WAIT_STREAM_TIMEOUT`) without cancelling tasks (v1.13) |
| `pool.as_completed(task_ids, timeout=None)`                  | Sync iterator yielding result views in completion order (external threads; raises `RuntimeError` on the pool event-loop thread); close the stream when breaking early (v1.13) |
| `pool.get_idempotency_record(key)` / `pool.purge_idempotency_records(before=None)` | Inspect or clean idempotency records |
| `pool.on_progress(handler)`                                  | Subscribe to progress events                                 |
| `scheduler.submit_delayed(data, delay_seconds)`              | Delayed task                                                 |
| `scheduler.submit_interval(data, interval_seconds)`          | Periodic task                                                |
| `scheduler.submit_cron(data, cron_expr)`                     | Cron task                                                    |

Detailed API documentation can be found [here](https://task.helpenx.com/en/docs/v2.0/api-reference/)

### Batch submission semantics

`submit_batch` is **all-or-nothing** by default: if any task fails to serialize, persist, or enqueue, the whole batch is rolled back and `BatchSubmitError` is raised with the failing index and root cause.

Pass `partial_on_error=True` to tolerate partial failures:

```python
result = pool.submit_batch(tasks, partial_on_error=True)
print(result.succeeded)  # task_ids that were actually submitted
print(result.failed)     # [{"index": 3, "data": {...}, "error": "queue is full"}]
```

`BatchSubmitResult` is iterable and sized like `succeeded` for backward compatibility.



## Usage Notes

A few behaviors are easy to trip over, so they are documented explicitly:

- **`get_result` vs `wait_for_result`**: `wait_for_result(task_id)` returns the
  executor's raw value, while `get_result(task_id)` returns a metadata wrapper
  dict `{task_id, status, result, error, error_info, failure_reason, task_type,
  batch_id, session_id, agent_id, agent_version, evaluation, tags, metadata, parent_task_id, estimated_cost, cost_tracking,
  queue_wait_ms, duration_ms, created_at, completed_at}` — the real payload is
  under `result`. `error_info` carries the v1.7 structured error
  (`{code, exception_type, retryable, traceback}`) for failed tasks.
- **`wait_for_result` exceptions**: waiting on a `failed` task raises
  `TaskFailedError` (message = `task.error or "Task failed"`, attributes
  `task_id`, `error_info`, `failure_reason`); a `cancelled` task raises
  `TaskCancelledError` (message `"Task was cancelled"`, attribute `task_id`);
  an unknown ID raises `TaskNotFoundError`; timeout raises
  `neotask.TimeoutError`. All inherit from `TaskSchedulerError`.
- **`wait_all` return type (v1.7)**: returns a list of result views in input
  order (`None` for missing ids, duplicates repeat), replacing the old
  `task_id → result` dict. A shared-deadline timeout raises
  `WaitAllTimeoutError` carrying partial `results` and `timed_out`.
- **Evaluation reporting (v1.14)**: call `pool.report_evaluation(task_id, score,
  labels=["pass"], evaluator="rubric")` (or `_async` inside handlers) to store the
  latest evaluation on a task; reports overwrite previous values and are accepted on
  terminal tasks. `score` must be a finite number (not interpreted or range-clamped),
  `labels` are trimmed/deduped (≤16, ≤64 chars each), and `evaluator` is trimmed
  (≤128 chars, may be `""`). Invalid input raises `InvalidTaskFieldError` and writes
  nothing. Each successful report emits `task.evaluation_reported` and updates task
  JSON / result views / `explain_task`; `get_evaluation_summary` aggregates
  `evaluated_count`, average/min/max score, label counts and non-empty evaluator
  counts without touching scheduling, retries or budgets.
- **Cost reporting**: call `neotask.report_cost(tokens_in=..., tokens_out=...,
  api_calls=..., estimated_cost=..., currency="USD")` inside the executor; use
  `pool.report_cost(task_id, ...)` for process executors or usage that arrives
  after the task finished. Repeated reports accumulate. When a task reports a
  cost, the `task.completed` event `data` becomes `{"result": ..., "cost": {...}}`;
  without a cost it stays the raw result. With durable events enabled,
  `task.cost_reported` is persisted in the same transaction as cost writes since
  v1.14 so the read-only quality report can accumulate cost accurately.
- **Budget guard (v1.13 C2)**: with `max_cost` / `max_tokens` set on a task,
  cost or tokens strictly above the cap finalize the task as `FAILED` with
  `error_info.code="BUDGET_EXCEEDED"` / `failure_reason="budget_exceeded"`,
  keeping accumulated cost and skipping retries and dead letters; cost reports
  to terminal tasks never change their terminal state. Costs are normalized to
  4 decimals and must be non-negative finite numbers; token / API counts must be
  non-negative integers (invalid values raise `InvalidTaskFieldError` without
  persisting). Enforcement is
  cooperative and does not interrupt in-flight calls; use
  `neotask.remaining_budget()` inside async / thread handlers (process
  executors report through `pool.report_cost`).
- **Budget scope inheritance (v1.14 P2)**: `submit_chain(..., chain_max_cost=...,
  chain_max_tokens=...)` creates one random `chain:<uuid>` scope shared by all
  steps; the auto-generated scope ID is excluded from the idempotency digest
  (chain cap fields remain included), so concurrent same-key submissions create
  a single chain (same-key idempotent retries reuse the existing chain and
  scope; after the idempotency record expires or is purged, re-submitting the
  key creates an independent scope); a parent with `max_cost` / `max_tokens`
  becomes a budget anchor on first child submission so parent and descendants
  are summed against the same cap; matching `session_id` tasks join the
  configured `session_budgets` scope (`BudgetLimit` or mapping; overlong IDs use
  deterministic `session:<sha256>` to stay within 128 chars). When the aggregate
  of all tasks in the scope (including terminal ones, the anchor, and costs
  archived by the backend after terminal cleanup) strictly exceeds the scope
  cap, the reporting task fails with `FAILED` + `BUDGET_EXCEEDED` /
  `failure_reason="budget_exceeded"` and error text `Budget scope <id> exceeded:
  ...`; costs are normalized to 4 decimal places, reserved `session:` / `chain:`
  prefixes ignore `task_id` anchor fallback, and task-level caps still apply
  first. The retired ledger is included in
  `neotask storage backup/restore/migrate`. For a given scope, persisting a
  cost report and aggregating the scope are serialized (memory lock / SQLite
  write transaction / Redis scope mutex), so concurrent reports do not all see
  each other's persisted cost and falsely exceed the cap. `explain_task` adds
  an optional `budget_scope` section when scoped; `remaining_budget()` remains
  the task-level snapshot.
- **Business failure vs exception**: a task that fails because the *business*
  said so (review rejected, risk score too low) should report a reason instead
  of raising, so it doesn't burn the retry budget. Call
  `neotask.report_failure("qa_failed", "score=10")` inside the executor and
  return normally — NeoTask finalizes the task as `FAILED` with
  `failure_reason="qa_failed"`, keeps `retry_count` at 0, and puts `reason` on
  the `task.failed` event. From outside the executor use
  `pool.report_failure(task_id, reason)`, which only accepts a running task.
  Raising an exception keeps the existing retry + dead-letter behaviour.
- **Retry classification (v1.13 C3)**: three failure modes — ordinary
  exceptions retry until exhaustion and then move to the dead letter;
  `raise NonRetryableError("...")` finalizes the task as `FAILED`
  (`error_info.code="NON_RETRYABLE_ERROR"`, `retryable=false`, no retry, no dead
  letter, unchanged `retry_count`), suitable for validation or content-policy
  rejections; `neotask.report_failure(reason, detail="", retryable=True)` enters
  the existing retry/dead-letter chain (`error_info.code="BUSINESS_FAILURE"`,
  `retryable=true`, `failure_reason` preserved), suitable for transient
  upstream business failures such as 429/5xx. A successful retry clears
  `failure_reason`; `pool.report_failure[_async]` does not accept `retryable`.
- **Event keys**: lifecycle event types are namespaced as `task.created` /
  `task.started` / `task.completed` / `task.failed` / `task.cancelled` / `task.retry`
  (not bare `created`). Prefer the `pool.on_completed(...)` helpers, or subscribe
  with the `EventType` constants (`from neotask import EventType`).
- **Checkpoint & resume**: inside async executors call
  `await neotask.save_checkpoint(state)` / `await neotask.load_checkpoint()`;
  thread executors use the `_sync` variants; process executors must use
  `pool.save_checkpoint(task_id, state)` / `pool.load_checkpoint(task_id)`.
  Automatic and manual retries inject the latest checkpoint into
  `task.data["__checkpoint__"]`; pass `resume_from_checkpoint=True` to
  `submit` / `create_pending_task` (requires an explicit `task_id`). Versions are
  pruned to `checkpoint_keep_versions` (default 5), reflected in
  `get_task()["checkpoint_version"]`, and every write emits `task.checkpointed`.
  v1.14 adds historical reads (`pool.load_checkpoint(task_id, version=...)`,
  `neotask.load_checkpoint(version=...)`, `load_checkpoint_sync(version=...)`)
  and `pool.list_checkpoints(task_id)` (ascending `{version, created_at}`).
  `pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` rolls a
  terminal task (`failed` / `cancelled` / `success`) back to the chosen version:
  it truncates versions newer than the target, injects the target state, writes
  `{version, reason}` to the reserved `task.data["__checkpoint_rollback__"]`,
  resets and re-enqueues like a manual retry, and adds `checkpoint_version` /
  `rollback_reason` to the `task.retry` event. Missing/invalid targets,
  non-terminal tasks and disabled checkpoints return `False`; `reason` is limited
  to 1024 characters.
- **Human-in-the-loop**: inside a handler call
  `await neotask.wait_for_signal("approval")` (thread executors use
  `wait_for_signal_sync`; process executors are not supported). The task is
  persisted as `waiting`, releases its worker slot and does not consume `ttl` or
  auto-retry. Wake it from outside with `pool.signal(task_id, payload)`; only the
  first signal wins and the handler replays from the latest checkpoint with the
  payload already arrived. Waiting tasks survive restarts on Memory / SQLite /
  Redis; set `waiting_timeout` (or pass `timeout=`) to fail expired waits with
  `failure_reason="waiting_timeout"`. Optional `waiting_reason` (≤128 chars) /
  `prompt` (≤1024 chars) are stored in `task.data["__signal__"]` and emitted in
  `task.waiting` for console display; blank values are omitted and invalid
  values raise `ValueError`. `task.data["__signal__"]` is reserved.
- **Shared blackboard**: `context_set` / `context_get` / `context_delete` (and
  `_async` variants) work on Memory / SQLite / Redis and are isolated by `scope`
  (e.g. `task:<id>` / `group:<g>` / `session:<s>`; `None` is the global namespace).
  TTL and a global `blackboard_max_entries` cap (LRU eviction) are supported.
  Memory keeps arbitrary deep-copyable values and sync calls inside handlers;
  SQLite / Redis require JSON-serializable values; sync calls on external
  backends start the pool automatically, but async variants should be used inside
  pool handlers. Concurrent writes to the same key resolve to last-write-wins.
  SQLite ships with the base
  package; Redis needs `neotask[memory-redis]` (`neotask[memory-sqlite]` alias is
  also provided), or inject a custom `BlackboardStore` via
  `TaskPool(..., blackboard_store=...)` / `TaskScheduler(..., blackboard_store=...)`.
  Capacity guidance: start with `blackboard_max_entries=1000~10000` (size by average
  value and memory budget; keep individual values under ~10KB), prefer `ttl` for
  short-lived data, and note the Redis cap is shared across processes. See
  [Shared context (Blackboard)](https://task.helpenx.com/en/docs/v1.0/blackboard/).
- **Session dimension (v1.14)**: pass optional `session_id` (≤ 128 chars) to
  `submit[_async]`, `submit_many`, `submit_batch`, `submit_chain` and the scheduler
  entry points; tasks keep `session_id` in task JSON and result views, with `""`
  for legacy/unset tasks. `list_tasks(session_id=...)` and
  `TaskQuery(session_id=...)` filter by session (stable order and pagination
  unchanged), and `get_cost_summary(session_id=...)` aggregates only that session
  (intersect with `task_ids` when both are given). Old SQLite databases add the
  column automatically; omitting `session_id` keeps v1.13 digest and API behavior.
  Align Blackboard scopes with `scope=f"session:{session_id}"` when tasks in one
  session share context.
- **Agent identity metadata (v1.14 P2)**: pass optional `agent_id` (≤ 256 chars) /
  `agent_version` (≤ 128 chars) to `submit[_async]`, `submit_many`, `submit_batch`,
  `submit_chain`, `create_pending_task` and scheduler entry points; either field may be
  provided independently, defaulting to `""` for legacy/unset tasks. Invalid types or
  overlong values raise `InvalidTaskFieldError` and persist nothing. Both fields appear in
  task JSON and result views; `list_tasks(agent_id=..., agent_version=...)` and
  `TaskQuery(agent_id=..., agent_version=...)` filter by exact equality (`""` matches
  unset tasks), and `explain_task` includes an optional `agent` section when set. Old
  SQLite databases add columns/indexes automatically; Redis indexes `agent` /
  `agent_version` dimensions. Omitting both keeps the existing idempotency digest.
  Shared Contracts `agent` objects map into these fields; core performs no semver
  enforcement, capability matching or scheduling routing.
- **MCP tool adapter (v1.14 P2, optional)**: `pip install "neotask[mcp]"` installs the
  official SDK, while `McpToolExecutor(session)` only requires an async
  `call_tool(name, arguments=None, ...)` method (no SDK version or tool schema coupling).
  Use it as the TaskPool executor and submit via `submit_mcp_tool[_async](pool, tool_name,
  arguments)`; tasks default to `task_type="mcp.tool"` and forward all other submit
  options (`session_id`, `agent_id`, `max_retries`, `max_cost`, `idempotency_key`, ...).
  MCP progress callbacks become `task.progress` (normalized to 0..1 when `total` is
  present); `CallToolResult.isError=true` records business failure `mcp_tool_error`
  (non-retryable by default, `tool_error_retryable=True` uses the retry chain), caller
  exceptions follow `max_retries` / backoff, and malformed `__mcp__` payloads fail with
  `NON_RETRYABLE_ERROR`. The adapter never discovers tools or hosts an MCP server;
  `__mcp__` is an adapter-level task-data key.
- **Vector memory (v1.14 P2, optional)**: `neotask.contrib.vector_memory` stays out
  of the core task protocol and expects caller-provided embeddings.
  `InMemoryVectorStore()` needs no extra dependency (single-process/test use) while
  `PgVectorMemoryStore(dsn, dimension=N)` requires `pip install "neotask[vector-pg]"`
  and the pgvector extension on the target database (extension/table creation is lazy).
  `upsert(record_id, vector, text="", metadata=None, *, scope=None, ttl=None)`
  overwrites the same key; `search(vector, top_k=5, *, scope=None, min_score=None)`
  returns `{id, score, text, metadata}` ordered by cosine similarity descending (ties
  by id ascending); `delete` / `count` / `clear` / `close` are also available.
  `scope=None` is the default namespace `""` and different scopes are fully isolated;
  dimension is fixed per store, invalid/empty/zero-norm vectors and non-JSON metadata
  raise `ValueError`, and expired TTL entries are filtered lazily on read/count.
  PG table names are allow-list validated, metadata is stored as JSONB, and the
  default table is `neotask_vector_memory`.
- **SQLite group commit (v1.14, opt-in, default off)**: set
  `sqlite_group_commit=True` on `StorageConfig.sqlite(...)`, `TaskPoolConfig`,
  `SchedulerConfig`, or `EngineConfig` to merge concurrent `run_transaction` calls on the same SQLite
  database into one commit. `sqlite_group_commit_max_batch` (default 16) and
  `sqlite_group_commit_window_ms` (default 1.0) bound each batch. If any transaction
  in a batch fails, the whole batch rolls back and replays each member in original
  order in its own transaction, preserving per-transaction commit and failure
  isolation; transaction bodies must therefore be replayable database operations.
  Best for concurrent producers or high worker concurrency. A single sequential
  submitter with a non-zero window can lose throughput because every batch waits
  for the window. In the interleaved A/B benchmark (300 tasks, 16 workers, 8
  concurrent submitters, 1ms window): 215.7 -> 304.2 tasks/s (+41.0%), p95
  completion latency 232.5 -> 151.7 ms, average 13.4 transactions per commit
  (`scripts/benchmark_sqlite_group_commit.py`, `benchmarks/sqlite_group_commit_ab.json`).
  See [SQLite group commit](https://task.helpenx.com/en/docs/v1.0/sqlite-group-commit/).
- **Graceful shutdown scope**: `shutdown(graceful=True)` drains tasks that are
  already enqueued (pending + running) before returning. Unexpired delayed
  tasks and periodic/cron schedules are **not** fired during shutdown — cancel
  periodic schedules first (`cancel_periodic`) or use `graceful=False` for an
  immediate return.
- **Crash / restart recovery**: auto-recovery re-runs tasks that were successfully
  **enqueued**, including `PENDING` records already popped by a prefetcher when the
  process crashed. A record created only via `create_pending_task()` and never
  pushed through `enqueue_task()` will **not** auto-run after a restart — enqueue it
  explicitly. Historical `PENDING` rows in older SQLite databases default to
  recoverable; before upgrading, use the migration script to add the column and
  set `restore_pending=0` on records that must remain unqueued.
- **Upgrading a 1.0.x SQLite database**: new columns and the
  `task_checkpoints` table are created during `start()` (concurrent-start safe);
  startup failures are raised immediately instead of surfacing on the first task.
  To backfill `queue_wait_ms` / `duration_ms` for historical rows and
  build the parent index, stop the pool and run
  `python scripts/migrate_task_metadata.py --db <path> --apply` (preview without
  `--apply`).
- **Periodic task persistence**: `enable_persistence` is **on by default**. With
  `storage_type="sqlite"` or `"redis"`, interval / cron periodic tasks are persisted
  and auto-restored after a restart; slots missed while down are handled by each
  task's `missed_policy`. With `storage_type="memory"` or
  `enable_persistence=False` the schedule cannot survive a restart — NeoTask emits
  a one-time warning when a periodic task is registered in such a configuration
  instead of losing it silently.
- **Minimum interval granularity**: periodic tasks are driven by a scan loop with
  `SchedulerConfig.scan_interval` (default `1.0s`). `submit_interval` with an
  interval smaller than `scan_interval` may skip fires; lower `scan_interval` or
  enable the time wheel (`enable_time_wheel=True`) for finer granularity.
- **Operations panel & metrics**: `neotask webui --executor module:func` serves the
  single-node panel — status filter, search, pagination and page size stay in the URL,
  rows can be cancelled or retried in batches, and the detail drawer shows the event
  timeline, checkpoint preview and parent/child links. Durable events are also exposed
  read-only at `/api/events`, `/api/tasks/{id}/events` and the SSE stream
  `/api/events/stream`; `neotask events` reads them straight from the store. Add
  `--metrics` to expose Prometheus text at `/metrics` (`--metrics-path` to relocate
  it); embedding users pass `WebUIServer(..., enable_metrics=True)` or attach a
  `MetricsExporter` to their own FastAPI app.
- **Cross-node waiting**: `wait_for_result` / `wait_for_result_async` work for
  tasks executed on another node — the wait uses future notification plus a
  low-frequency repository check, so a result persisted by a remote worker is
  picked up without waiting for the full timeout.


## Configuration Example

```python
from neotask import TaskPool, TaskPoolConfig

config = TaskPoolConfig(
    worker_concurrency=10,      # Number of concurrent workers
    max_retries=3,              # Number of retries
    storage_type="sqlite",      # Storage type
    idempotency_ttl=86400,      # Idempotency record retention (v1.7)
    metadata_index_keys=["region"],  # Whitelisted metadata keys for queries (v1.7)
    error_traceback_max_bytes=4096,  # Failed-task traceback cap (v1.7)
)

pool = TaskPool(executor=process, config=config)
```

Detailed usage examples can be found [here](https://task.helpenx.com/en/docs/v2.0/configuration/)



## Contribution Guide

### Setting Up Development Environment

```sh
# Clone repository
git clone https://github.com/neopen/neotask.git
cd neotask

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install development dependencies
pip install -e ".[dev]"

# Run tests
pytest tests/

# View test coverage
pytest --cov=src/neotask tests/

# Run specific module tests
pytest tests/test_task_pool.py -v
pytest tests/test_task_scheduler.py -v
```



### Contribution Workflow

Welcome to submit Issues and Pull Requests

1. Fork the project
2. Create a feature branch (`git checkout -b feature/amazing`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push branch (`git push origin feature/amazing`)
5. Submit Pull Request

### Code Style

- Follow [PEP 8](https://peps.python.org/pep-0008/) code style
- Add appropriate [type annotations](https://peps.python.org/pep-0484/)
- Write unit tests for new features (coverage ≥ 80%)
- Update relevant documentation and example code
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/)


## Issue Reporting

- **Submit Issue**: https://github.com/neopen/neotask/issues
- **Feature Suggestions**: Use Enhancement label
- **Bug Reports**: Use Bug label and provide reproduction steps
- **Security Vulnerabilities**: Please send email directly to the author's email

------

## License

Apache License 2.0 © 2026 neopen（余一叶知秋尽）

------

## Acknowledgments

Thanks to all contributors and the open source community for their support.

------

## Contact

- GitHub：https://github.com/neopen/neotask
- Website：https://task.helpenx.com/en/
- Docs：https://task.helpenx.com/en/docs/v2.0/
- Email：neopen.dev@gmail.com
- Blog: https://pengline.cn/
- HelpenX: https://helpenx.com/