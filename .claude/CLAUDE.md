# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

NeoTask is a pure-Python async task queue (v1.12.0 released; v1.13 C1 streaming results implemented, C2–C4 awaiting review; requires Python >= 3.10). Two mandatory dependencies: `aiosqlite` and `croniter`; `redis`, `psutil`, `colorama` (Windows console colors), and the FastAPI Web UI are optional extras (`neotask[redis]`, `neotask[monitor]`, `neotask[color]`, `neotask[ui]`). Storage backends: memory, SQLite, Redis.

**Package layout**: `src/neotask/` (install with `pip install -e .`).

## Commands

```bash
# Install dev dependencies
pip install -e ".[dev]"

# Run all tests
pytest tests/

# Run a single test file/module
pytest tests/unit/test_task.py -v
pytest tests/unit/test_cron_parser.py -v

# Run only unit tests
pytest tests/unit/ -v

# Run only integration tests
pytest tests/integration/ -v

# Run with coverage
pytest --cov=src/neotask tests/

# Lint & format
ruff check src/ tests/
ruff format src/ tests/

# Type check
mypy src/neotask/

# Run an example
python examples/01_simple.py

# Operations CLI (v1.9)
neotask deadletters list --storage sqlite --sqlite-path data/tasks.db
neotask diagnose --storage sqlite --sqlite-path data/tasks.db --output bundle.json
neotask backup --from sqlite --sqlite-path data/tasks.db --output archive.json
neotask migrate --from sqlite --from-sqlite-path data/tasks.db --to redis --to-redis-url redis://127.0.0.1:6379/2 --apply
neotask storage compact --sqlite-path data/tasks.db --vacuum
neotask worker --workers 3 --storage redis --redis-url redis://127.0.0.1:6379/2 --executor app.tasks:handle
neotask cluster status --redis-url redis://127.0.0.1:6379/2
```

Ops CLI implementation lives in `src/neotask/cli/commands/`; `scripts/storage_*.py` are repository compatibility wrappers; `scripts/profile_sqlite_writes.py` is the SQLite write-path profiler (report: `docs/neotask-v1.12-sqlite-write-profile.md`). `examples/` only contains numbered examples.

Pre-commit hooks: `ruff`, `ruff-format`, `mypy`, `mdformat`, `trailing-whitespace`, `end-of-file-fixer`.

## Architecture

The internal pipeline flows through these layers:

```
User code → TaskPool / TaskScheduler  (public API, Facade over internals)
          → TaskDispatcher            (creates task via LifecycleManager, pushes to queue)
          → QueueScheduler            (PriorityQueue + DelayedQueue, wraps both in one interface)
          → WorkerPool                (N asyncio worker coroutines, optional TaskPrefetcher)
          → TaskExecutor              (async / thread / process execution)
          → EventBus                  (pub-sub lifecycle events: created→started→completed/failed)
          → TaskRepository            (abstracts memory / sqlite / redis persistence)
```

- **`TaskPool`** — immediate tasks. Submit → queue → workers → result. Sync+async API. Runs its own event loop in a daemon thread; sync methods use `run_coroutine_threadsafe`.
- **`TaskScheduler`** — wraps `TaskPool` and adds `submit_delayed`, `submit_interval`, `submit_cron`. Has its own scheduler loop thread that scans periodic tasks.
- **`TaskEngine`** — alternate async-only entry point (no implicit event loop thread, no sync API). Lower-level, more explicit control.
- **`QueueScheduler`** — facade over `PriorityQueue` (heap-based, priority 0=highest→3=lowest) and `DelayedQueue` (time-heap, auto-promotes to priority queue on expiry).
- **`WorkerPool`** — two modes: prefetch (TaskPrefetcher batches from shared queue into local queue, HYBRID strategy) or direct pop. Exponential backoff on empty queues.
- **`TaskLifecycleManager`** — CRUD + state machine. Validates transitions (PENDING→RUNNING→SUCCESS/FAILED/CANCELLED). In-memory cache + `FutureManager` for result awaiting.
- **`EventBus`** — async pub-sub. `subscribe(event_type, handler)` or `subscribe_global`. Events: `task.created`, `task.started`, `task.completed`, `task.failed`, `task.cancelled`, `task.retry`.
- **Storage** — Repository pattern: `TaskRepository` (task CRUD) + `QueueRepository` (queue push/pop). Three impls: `Memory*`, `SQLite*`, `Redis*`. `StorageFactory.create(config)` returns both.
- **Retry** — `RetryPolicy(max_retries, delay, backoff, max_delay)` (v1.11) maps to task fields `max_retries / retry_delay / retry_backoff / retry_max_delay`; empty `retry_backoff` means linear. `WorkerPool._handle_task_failure` and `TaskReclaimer` compute retry delay via `models/retry.py:compute_retry_delay` (`fixed` = delay, `linear` = delay * attempt, `exponential` = delay * 2^(attempt-1), all capped by `max_delay`; no jitter). After `max_retries` exceeded, marks task FAILED.
- **Task Dependency (v1.11)** — `parent_trigger: none | success` on the existing `parent_task_id` (`depends_on` is sugar). Blocked children are created as `PENDING` with `restore_pending=False` and are **not enqueued** (no new TaskStatus). `core/dependency.py:DependencyManager` releases children after parent SUCCESS (atomic CAS `prepare_dependency_release` marking restorable + optional `data["__parent_result__"]` injection, then enqueue) and propagates `PARENT_FAILED / PARENT_CANCELLED / PARENT_MISSING`; startup `reconcile()` covers crash windows, and terminal cleanup skips parents with unresolved blocked children. `submit_chain` chains via the same mechanism (first-step idempotency, optional result injection). Boundaries: single parent, linear, same store (single-host multiprocess Redis works); not a DAG; delayed/periodic/batch entries reject dependencies.
- **Explain / priority (v1.11)** — `explain_task[_async]` returns stable schema v1 (`core/explain.py`, no `data/result`); `update_priority[_async]` only touches `PENDING` user priorities 0–3 (CAS field update then `QueueRepository.reprioritize`, best-effort, no preemption of `RUNNING`). Queue state distinguishes immediate/delayed via `QueueRepository.is_delayed`.
- **Multi-task wait (v1.12)** — `core/wait.py` provides shared `wait_all_tasks` / `wait_any_task` / `build_result_view`. `TaskFuture.add_done_listener` plus `TaskLifecycleManager.completion_future` provide local completion wake-ups, coalesced through `core.wait._ReadyNotifier` so per-task notifications do not trigger O(N²) scans or per-task event-loop wakeups; memory/sqlite no longer poll storage per tick, while Redis keeps a 0.05s cross-process storage fallback (only fired-but-non-terminal tasks fall back to polling on local backends). `wait_all` contract semantics are unchanged. `wait_any[_async]` returns the first terminal task's result view (failed/cancelled count as terminal), ignores missing IDs, returns `None` for empty/all-missing input, and raises `WaitAnyTimeoutError` (`WAIT_ANY_TIMEOUT`) on timeout without cancelling tasks. `TaskScheduler` forwards `wait_all` / `wait_any`.
- **Streaming result collection (v1.13 C1)** — `core/wait.py:iter_results_async` shares `_ReadyNotifier` / `FutureManager` completion notifications with `wait_all_tasks` / `wait_any_task` and uses `_fetch_tasks` (repository batch read fallback). `TaskPool` / `TaskScheduler` expose `iter_results_async(task_ids, timeout=None)` (async generator) and `as_completed(task_ids, timeout=None)` (sync iterator over a background producer task on the pool loop + thread-safe queue; raises `RuntimeError` on the pool event-loop thread); `TaskEngine` exposes `iter_results_async` only (async-only entry). Dedupe preserves input order, missing IDs are ignored, already-terminal tasks yield first in input order then the rest in completion order, failed/cancelled yield views, shared deadline timeout raises `WaitStreamTimeoutError` (`WAIT_STREAM_TIMEOUT`, fields `completed` / `timed_out` / `timeout`) without cancelling tasks, and closing the stream removes all done listeners. `TaskRepository.get_many(ids)` internal batch read defaults to `gather(get)`, memory direct lookup, SQLite chunked `IN` and Redis chunked `MGET` (`get_many_chunk_size=500`); `TaskLifecycleManager.get_many` feeds wait refresh so `wait_all` / `wait_any` semantics stay unchanged.
- **Production presets & recipes (v1.12)** — `TaskPoolConfig.production` / `SchedulerConfig.production` accept only sqlite/redis; Redis presets set `lock_type="redis"` (TaskPoolConfig); `durable_events` stays opt-in and pins `running_persist_delay=0`; other fields keep defaults. Executor routing (via `neotask.executors` + per-task `executor_options`) and process-local fan-in (`wait_all` + normal submit) are examples/docs recipes only (`examples/35_executor_routing.py`, `36_local_fan_in.py`) — no core task field, no multi-parent dependency. SQLite write batching is profile-gated: v1.12 passed the gate and left implementation to a separate C4b plan.
- **v1.13 remaining planning (C2–C4 draft, not implemented)** — `docs/neotask-v1.13-plan.md` still proposes opt-in per-task budget guard (`max_cost` / `max_tokens`, `BUDGET_EXCEEDED`), retry classification (`NonRetryableError`, `report_failure(retryable=...)`), agent practice docs and examples 37–39. No API/contract is frozen for these; do not treat them as available.
- **Internal priority (v1.9)** — `SystemPriority` (-8..-1) is used only for signal wake-up (`-3`), timeout re-dispatch (`-2`) and recovery (`-1`). It changes queue order only; `Task.priority` always stays 0..3. Public entries reject other values via `InvalidPriorityError`.
- **Single-host multiprocess (v1.9)** — `neotask worker` / `ProcessSupervisor` runs one control `TaskScheduler` plus N `TaskPool` workers over shared Redis queue/locks/heartbeat. `WorkerSupervisor` in `worker/supervisor.py` is the in-process pool health checker and is unrelated.

## Key patterns

- **Event loop ownership**: `TaskPool.start()` spawns a daemon `threading.Thread` running `asyncio.new_event_loop()`. All internal components share this loop. `TaskScheduler` borrows the pool's loop.
- **Sync/async dual API**: Every public method has `method()` (sync, calls `_run_coroutine`) and `method_async()` (async). Sync calls use `asyncio.run_coroutine_threadsafe` targeting the pool's loop.
- **Context manager**: `with TaskPool(...) as pool:` auto-calls `start()` and `shutdown()`.
- **Execution context**: `WorkerPool` binds `TaskContext` around each handler; `neotask.current_task()` works in async and thread executors. `ProcessExecutor` does not propagate ContextVar, so it returns `None` there.
- **Task ID format**: `TSK{YYMMDDHHmmssffff}{random6}` for TaskPool, `PRD_{periodic_task_id}_{slot}` for periodic executions (deterministic slot, do not parse).
- **Config factories**: Config classes use `@classmethod` factories — e.g. `StorageConfig.sqlite(path)`, `SchedulerConfig.high_performance()`, `TaskPoolConfig.production("sqlite", sqlite_path=...)` / `SchedulerConfig.production(...)`.
- **Loop-bound storage clients**: Redis and SQLite access goes through `utils/redis_compat.py` / `utils/sqlite_compat.py`, which run every command on the process-wide dedicated loop (`utils/dedicated_loop.py`). Connection pools are reused, not recreated per command; on dedicated-loop rebuild the cached client is discarded and rebuilt.
