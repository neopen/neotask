# AGENTS.md

This file provides guidance to Codex (Codex.ai/code) when working with code in this repository.

## Project overview

NeoTask is a pure-Python async task queue (1.x line, latest release 1.15.1 on 2026-12-31, including Blackboard backends, session dimension, evals, checkpoint history/rollback, read-only analytics, SQLite group commit, budget scopes, HITL metadata, agent identity, MCP/vector-memory extras and agent practices/examples; requires Python >= 3.10). Two mandatory dependencies: `aiosqlite` and `croniter`; `redis`, `psutil`, `colorama` (Windows console colors), and the FastAPI Web UI are optional extras (`neotask[redis]`, `neotask[monitor]`, `neotask[color]`, `neotask[ui]`, `neotask[memory-redis]`, `neotask[memory-sqlite]`, `neotask[mcp]`, `neotask[vector-pg]`). Storage backends: memory, SQLite, Redis.

**Package layout**: `src/neotask/` (install with `pip install -e .`).

## Release flow

- `main` is the 1.x development trunk and does **not** auto-release: the former `release-please.yml`, `.github/release-please-config.json` and `.github/.release-please-manifest.json` were removed from `main` so 1.x patches are not released twice.
- 1.x releases (patch line) are produced only from `releases/release_1.x` via `release-please-1x.yml` (target branch `releases/release_1.x`, `versioning: always-bump-patch`, config and manifest live on that branch). Keep maintenance commits to `fix:` / `docs:` / `chore:` / `ci:` and avoid `feat:`.
- 2.x releases are prepared manually on `releases/release_2.x` (version bump in `pyproject.toml` / `src/neotask/__init__.py` / `.github/.release-please-manifest.json`, `CHANGELOG.md`, release notes, `vX.Y.Z` tag and GitHub Release). Publishing a Release triggers `publish-pypi.yml`, which checks out the tag ref and embeds the pinned Shared Contracts bundle.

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
- **Budget guard (v1.13 C2)** — `Task.max_cost: Optional[float]` (non-negative finite) and `Task.max_tokens: Optional[int]` (non-negative, cumulative `tokens_in + tokens_out`) are validated by `models/task_fields.py:normalize_budget_fields` (rejects bool, negatives, NaN/Inf, wrong types with `InvalidTaskFieldError`) and accepted by `submit[_async]` / `submit_many` / `submit_batch` entries / `submit_chain` / `create_pending_task` / `TaskScheduler.submit*`; structured batch entries are parsed only when the entry and its `data` are mappings and a budget key is present, other entries stay raw with batch defaults. Memory/SQLite/Redis persist the fields directly; older SQLite databases add the columns on startup. `TaskLifecycleManager.apply_cost` is the single enforcement point: after merging and persisting cost it evaluates non-terminal tasks with strict `>` (`estimated_cost > max_cost` or `tokens_in + tokens_out > max_tokens`) and finalizes over-budget tasks via the existing `fail_task` CAS as `FAILED` with `error_info.code="BUDGET_EXCEEDED"`, `retryable=False`, `failure_reason="budget_exceeded"` and an error containing current value and cap; accumulated cost is kept, no auto-retry, no dead letter, no new event type (existing `task.failed` with `reason="budget_exceeded"`). Terminal tasks only accept appended cost and keep state/error unchanged. Worker success/failure/retry/cancel paths persist recorded cost through `_persist_cost` → `apply_cost` (`cost_applied=True` prevents double counting in `complete_task` / `fail_task`); process executors go through `pool.report_cost`. `core/budget.py` builds snapshots and exposes `remaining_budget()` via a ContextVar provider bound per execution (read-only dict copy, async/thread only, `None` without a budget cap or outside a handler). `explain_task` adds an optional `budget` section only when a cap is configured (`schema_version` stays 1); result views add no budget keys. Contract §7.7; tests in `tests/unit/test_budget_guard.py`.
- **Retry classification (v1.13 C3)** — `NonRetryableError` (subclass of `Exception`, `code="NON_RETRYABLE_ERROR"`, exported from `neotask`) is caught by `WorkerPool` before generic `Exception` via `_fail_non_retryable`: it persists recorded cost, then directly calls `fail_task` with `error_info.code="NON_RETRYABLE_ERROR"`, `retryable=False`, `failure_reason=None` — no retry, no dead letter, `retry_count` unchanged. `core/failure.py:BusinessFailure` records a `retryable` flag; `neotask.report_failure(reason, detail="", *, retryable=False)` keeps default direct finalization (`BUSINESS_FAILURE`, `retryable=False`, no retry/dead letter) and with `retryable=True` calls `_handle_task_failure` using `BUSINESS_FAILURE` with `retryable=True` and preserved `failure_reason` (existing retry/backoff and dead letter on exhaustion; a successful retry clears `failure_reason`). Per D5, `TaskPool.report_failure[_async]` / `TaskScheduler.report_failure[_async]` do not accept `retryable` (direct failure only). `explain_task` gives a deterministic `NON_RETRYABLE_ERROR` suggestion; HelpenX maps it to `PERMANENT / retryable=False`. Tests in `tests/unit/test_retry_classification.py`.
- **Production presets & recipes (v1.12)** — `TaskPoolConfig.production` / `SchedulerConfig.production` accept only sqlite/redis; Redis presets set `lock_type="redis"` (TaskPoolConfig); `durable_events` stays opt-in and pins `running_persist_delay=0`; other fields keep defaults. Executor routing (via `neotask.executors` + per-task `executor_options`) and process-local fan-in (`wait_all` + normal submit) are examples/docs recipes only (`examples/35_executor_routing.py`, `36_local_fan_in.py`) — no core task field, no multi-parent dependency. SQLite write batching is profile-gated: v1.12 passed the gate and left implementation to a separate C4b plan.
- **Evals write/read path (v1.14)** — `models/evaluation.py:normalize_evaluation` validates `{score, labels, evaluator}` (finite numeric score not range-clamped; labels ≤16 unique trimmed ≤64 chars; evaluator ≤128 chars trimmed). `Task.evaluation: Optional[dict]` is persisted (SQLite `evaluation TEXT` JSON + auto column; Memory clone/mutable; Redis task JSON), copied into `build_result_view` and optional `explain_task` key, and written by `TaskLifecycleManager.apply_evaluation` (latest-wins, terminal tasks accepted, emits `task.evaluation_reported` via EventBus only, no scheduling/budget effect). `TaskPool` / `TaskScheduler` expose `report_evaluation[_async](task_id, score, labels=None, evaluator="")` and `get_evaluation_summary[_async](task_ids=None, *, session_id=None)`; `TaskRepository.evaluation_summary` returns `{task_count, evaluated_count, average_score, min_score, max_score, label_counts, evaluator_counts}` with null scores when none, SQLite reads only the `evaluation` column, Memory direct, Redis base. Contract §11.1; tests `tests/unit/test_evaluation.py`.
- **SQLite group commit (v1.14 C4b, opt-in)** — `StorageConfig.sqlite(..., group_commit=...)` / `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` expose `sqlite_group_commit` (default off), `sqlite_group_commit_max_batch` (default 16), `sqlite_group_commit_window_ms` (default 1.0). `utils/sqlite_compat.py:LoopBoundSQLiteConnection.run_transaction` queues concurrent calls on the dedicated loop, flusher commits a batch in one `BEGIN IMMEDIATE / COMMIT`; if any factory raises, the outer transaction rolls back and all members are replayed individually in original order (so transaction bodies must be replayable DB operations). Shared write lock covers the whole batch; direct writes/other transaction primitives cannot interleave. Benchmark: `scripts/benchmark_sqlite_group_commit.py`; report: `docs/neotask-v1.14-sqlite-group-commit.md`.
- **Checkpoint history & rollback (v1.14)** — `CheckpointRepository` adds `list_records(task_id)` (ascending records) and `truncate(task_id, version)` (delete versions `> version`), implemented in Memory / SQLite / Redis. `TaskLifecycleManager.load_checkpoint(task_id, version=None)` and `list_checkpoints(task_id)` back `TaskPool` / `TaskScheduler` `load_checkpoint(task_id, version=None)` / `list_checkpoints(task_id)` (`_async` variants); executor context `neotask.load_checkpoint(version=None)` / `load_checkpoint_sync(timeout=..., version=...)` reads a specific version while no-arg calls remain latest. `pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` (`_async` available) reuses `TaskDispatcher.redispatch` → `TaskLifecycleManager.reset_for_retry(..., checkpoint_version=..., rollback_reason=...)`: terminal tasks only, target defaults latest, invalid/missing target or disabled checkpoint returns `False`, state injected into `data["__checkpoint__"]`, newer versions truncated, `checkpoint_version` set to target, `data["__checkpoint_rollback__"] = {version, reason}` (reserved key, reason string ≤1024 via `task_fields.normalize_checkpoint_rollback_reason`), task reset/re-enqueued like manual retry, and `task.retry` carries optional `checkpoint_version` / `rollback_reason`. Contract §10; tests `tests/unit/test_checkpoint.py`.
- **Read-only analytics (v1.14)** — `contrib/analytics.py:build_quality_report(repository, *, min_samples=20, after_sequence=None, batch_size=500)` reads durable events only (never writes events, commits offsets, or starts pools): `task.created` supplies `task_type` / `session_id` / `task_group` dimensions, latest terminal event (`completed` / `failed` / `cancelled`) decides task outcome, `task.retry` counts retries, and cost prefers `task.cost_reported` deltas (v1.14 makes `apply_cost` persist `cost_reported` atomically with cost fields via `save_fields(..., events=...)`) falling back to terminal event cost. Output schema v1: `{schema_version, min_samples, window{after_sequence, oldest_sequence, latest_sequence, events_scanned, partial}, overall, by_task_type, by_session, by_group}` with `{task_count, completed_count, failed_count, cancelled_count, terminal_count, sample_size, tasks_with_retry, retry_count, success_rate, retry_rate, cold_start, tokens_in, tokens_out, total_tokens, api_calls, estimated_cost, currency}` per bucket; `sample_size=terminal_count`, `success_rate=completed/(completed+failed)`, `retry_rate=tasks_with_retry/terminal_count`, buckets below `min_samples` set `cold_start=True` and rate fields `None`. `after_sequence=None` auto-starts before `oldest_sequence` so pruned history yields `partial=True` instead of expiry; explicit expired cursor still raises `EventCursorExpiredError`. CLI `neotask analytics --storage sqlite|redis ... [--min-samples N] [--after N] [--json]`; contract §11.2; tests `tests/unit/test_analytics.py`, `tests/unit/test_cli_analytics.py`.
- **Agent practices (v1.13 C4, docs + examples only)** — `docs/agent-embedding.md` §15 documents streaming consumption, budget guard, retry classification, artifact references, cancellation boundaries and trace propagation; runnable examples are `examples/37_streaming_results.py`, `38_budget_guard.py`, `39_retry_classification.py` (assertions run via `tests/unit/test_agent_practice_examples.py`). No core API, task field or error code was added in C4.
- **Verification / reflection recipe (v1.14, docs + examples only)** — `docs/agent-embedding.md` §16 documents the host-side `@with_verifier` decorator combining `submit_chain(..., inject_parent_result=True)`, producer checkpoints, `rollback_checkpoint(reason=...)` reflection, `NonRetryableError` for quality rejection and `report_failure(..., retryable=True)` for transient verifier failures; runnable example `examples/40_verify_reflect_recipe.py` asserts the full loop and is exercised by `tests/unit/test_agent_practice_examples.py`. No core API change.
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
