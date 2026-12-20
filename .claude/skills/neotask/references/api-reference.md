# NeoTask API Reference

## TaskPool API

### Constructor

```python
TaskPool(executor=None, config=None)
```

| Param | Type | Default | Description |
|---|---|---|---|
| `executor` | `Callable \| TaskExecutor` | `None` | Async or sync callable; auto-wrapped if sync |
| `config` | `TaskPoolConfig` | `TaskPoolConfig()` | Pool configuration |

### Submission

| Method | Returns | Description |
|---|---|---|
| `submit(data, task_id=None, priority=NORMAL, delay=0, ttl=3600, max_cost=None, max_tokens=None)` | `str` | Submit task, returns task_id; optional v1.13 cost / token budget caps |
| `submit_async(data, ...)` | `str` | Async submit (same budget params) |
| `submit_batch(tasks, priority=NORMAL, partial_on_error=False, max_cost=None, max_tokens=None)` | `List[str]` / `BatchSubmitResult` | Batch submit (all-or-nothing by default); structured entries may override `max_cost` / `max_tokens` |
| `submit_batch_async(tasks, priority=NORMAL, partial_on_error=False, max_cost=None, max_tokens=None)` | `List[str]` / `BatchSubmitResult` | Async batch submit (all-or-nothing by default) |

### Waiting & Results

| Method | Returns | Description |
|---|---|---|
| `wait_for_result(task_id, timeout=300)` | `Any` | Block until task completes |
| `wait_for_result_async(task_id, ...)` | `Any` | Async wait |
| `wait_all(task_ids, timeout=None)` | `List[Dict \| None]` | Wait for all tasks (input order, shared deadline) |
| `wait_all_async(task_ids, timeout=None)` | `List[Dict \| None]` | Async wait all |
| `wait_any(task_ids, timeout=None)` | `Dict \| None` | First terminal task result view; `None` if empty/all missing; timeout raises `WaitAnyTimeoutError` (v1.12) |
| `wait_any_async(task_ids, timeout=None)` | `Dict \| None` | Async wait any (v1.12) |
| `iter_results_async(task_ids, timeout=None)` | `AsyncIterator[Dict]` | Yield result views in completion order; shared-deadline timeout raises `WaitStreamTimeoutError` (`WAIT_STREAM_TIMEOUT`) without cancelling tasks (v1.13) |
| `as_completed(task_ids, timeout=None)` | `Iterator[Dict]` | Sync streaming iterator (external threads; raises `RuntimeError` on the pool event-loop thread); close when breaking early (v1.13) |

### Querying

| Method | Returns | Description |
|---|---|---|
| `get_status(task_id)` | `str \| None` | Status: pending/running/completed/failed/cancelled |
| `get_result(task_id)` | `Dict \| None` | Full result dict |
| `get_task(task_id)` | `Dict \| None` | Full task info |
| `task_exists(task_id)` | `bool` | Check existence |
| `explain_task(task_id)` | `Dict \| None` | Read-only explanation (schema v1; includes optional `budget` when a cap is configured, v1.13 C2; deterministic `NON_RETRYABLE_ERROR` suggestion, v1.13 C3) |

### Cost & Budget

| Method / function | Returns | Description |
|---|---|---|
| `report_cost(task_id, tokens_in=0, tokens_out=0, api_calls=0, estimated_cost=None, currency=None)` | `bool` | Add cost usage to a task and emit `task.cost_reported` |
| `report_cost_async(task_id, ...)` | `bool` | Async cost report |
| `get_cost_summary(task_ids=None)` | `Dict` | Aggregate cost across tasks |
| `neotask.report_cost(tokens_in=0, tokens_out=0, api_calls=0, estimated_cost=None, currency=None)` | `bool` | Report cost from inside an async / thread handler |
| `neotask.remaining_budget()` | `Dict \| None` | Read-only budget snapshot (`max_cost` / `max_tokens` / usage / `remaining_*` / `exceeded`); `None` without a cap or outside a handler (async / thread only) |

- `max_cost` (non-negative finite number) and `max_tokens` (non-negative int, cumulative `tokens_in + tokens_out`) are optional per-task caps; invalid values (bool, negative, NaN/Inf, wrong type) raise `InvalidTaskFieldError`.
- Exceeding a cap (strict `>`) finalizes over-budget non-terminal tasks as `FAILED` with `error_info.code="BUDGET_EXCEEDED"`, `retryable=False`, `failure_reason="budget_exceeded"`; accumulated cost is kept, with no auto-retry and no dead letter. Terminal tasks only append cost and keep state / errors unchanged.
- Enforcement is cooperative on cost reports / task completion and does not interrupt in-flight calls. Process executors report via `pool.report_cost`, which goes through the same check. `submit_many` / `submit_chain` / `create_pending_task` and `TaskScheduler` submit entries also accept the budget fields.

### Failures & Retries

| Method / exception | Returns | Description |
|---|---|---|
| `pool.report_failure(task_id, reason, detail="")` / `report_failure_async(...)` | `bool` | Finalize a `RUNNING` task with a business reason (direct failure, no auto-retry, no dead letter; no `retryable` parameter) |
| `neotask.report_failure(reason, detail="", *, retryable=False)` | `bool` | Handler-side failure registration: default direct failure (`error_info.code="BUSINESS_FAILURE"`, `retryable=False`, no retry/dead letter); `retryable=True` enters the existing retry/backoff chain and dead letter on exhaustion with `BUSINESS_FAILURE` / `retryable=True` and preserved `failure_reason` (v1.13 C3) |
| `neotask.NonRetryableError` | `Exception` subclass | Raise from a handler to finalize directly with `error_info.code="NON_RETRYABLE_ERROR"`, `retryable=False`, `failure_reason=None`, unchanged `retry_count`, no retry and no dead letter (v1.13 C3) |

- Retry classification: ordinary exceptions retry (`HANDLER_ERROR`, `retryable=True`); `NonRetryableError` skips retries and dead letters; `report_failure(..., retryable=True)` reuses the retry/dead-letter chain while keeping `BUSINESS_FAILURE`. A successful retry clears `failure_reason`. Process executors cannot see the failure ContextVar, so the parent process uses `pool.report_failure` (direct failure only).

### Management

| Method | Returns | Description |
|---|---|---|
| `cancel(task_id)` | `bool` | Cancel pending task |
| `delete(task_id)` | `bool` | Delete task record |
| `retry(task_id, delay=0)` | `bool` | Retry failed task |
| `pause()` | `None` | Pause queue processing |
| `resume()` | `None` | Resume queue processing |
| `clear_queue()` | `None` | Clear all pending tasks |

### Monitoring

| Method | Returns | Description |
|---|---|---|
| `get_stats()` | `Dict` | Queue + task stats |
| `get_queue_size()` | `int` | Current queue length |
| `get_worker_stats()` | `Dict[int, Any]` | Per-worker stats |
| `get_health_status()` | `Dict` | System health |

### Lock Management

| Method | Returns | Description |
|---|---|---|
| `acquire_lock(task_id, ttl=30)` | `bool` | Acquire distributed lock |
| `release_lock(task_id)` | `bool` | Release lock |

### Lifecycle

| Method | Description |
|---|---|
| `start()` | Start pool (auto-called on submit) |
| `shutdown(graceful=True, timeout=30)` | Graceful shutdown |

---

## TaskScheduler API

### Constructor

```python
TaskScheduler(executor=None, config=None)
```

### Delayed Tasks

| Method | Returns | Description |
|---|---|---|
| `submit_delayed(data, delay_seconds, ...)` | `str` | Execute after N seconds |
| `submit_at(data, execute_at, ...)` | `str` | Execute at specific datetime |

### Periodic Tasks

| Method | Returns | Description |
|---|---|---|
| `submit_interval(data, interval_seconds, ...)` | `str` | Repeat every N seconds |
| `submit_cron(data, cron_expr, ...)` | `str` | Cron-based scheduling |

### Periodic Management

| Method | Returns | Description |
|---|---|---|
| `cancel_periodic(task_id)` | `bool` | Stop periodic task |
| `pause_periodic(task_id)` | `bool` | Pause periodic task |
| `resume_periodic(task_id)` | `bool` | Resume periodic task |
| `get_periodic_tasks()` | `List[Dict]` | List all periodic tasks |
| `get_periodic_task(task_id)` | `Dict \| None` | Get single periodic task |

### Delegated Methods (to TaskPool)

`submit`, `wait_for_result`, `wait_all`, `wait_any`, `iter_results_async`, `as_completed`, `get_status`, `get_result`, `get_task`, `cancel`, `delete`, `retry`, `get_stats`, `pause`, `resume`, `clear_queue`, `on_created`, `on_started`, `on_completed`, `on_failed`, `on_cancelled`, `report_failure`, `report_cost`, `get_cost_summary`, `explain_task`

---

## Cron Expression Format

Standard 5-field format: `minute hour day month weekday`

| Field | Range | Special chars |
|---|---|---|
| minute | 0-59 | `* , - /` |
| hour | 0-23 | `* , - /` |
| day | 1-31 | `* , - /` |
| month | 1-12 | `* , - /` |
| weekday | 0-6 (Sun=0) | `* , - /` |

Predefined: `@yearly`, `@monthly`, `@weekly`, `@daily`, `@hourly`

Examples:
- `0 9 * * *` — 9:00 AM daily
- `*/5 * * * *` — Every 5 minutes
- `0 2 * * 1` — 2:00 AM every Monday
- `0 0 1 * *` — Midnight on 1st of month
