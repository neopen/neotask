# NeoTask Configuration Reference

## TaskPoolConfig

```python
from neotask import TaskPoolConfig

TaskPoolConfig(
    # Storage
    storage_type="memory",    # memory | sqlite | redis
    sqlite_path="neotask.db",
    redis_url=None,

    # Executor
    executor_type="async",    # async (default) | thread | process | class | auto
    max_workers=10,

    # Worker Pool
    worker_concurrency=10,
    prefetch_size=20,
    task_timeout=None,        # seconds; None means no timeout

    # Queue
    queue_max_size=10000,

    # Lock
    lock_type="memory",       # memory | redis
    lock_timeout=30,

    # Retry
    max_retries=3,
    retry_delay=1.0,

    # Monitoring
    enable_metrics=True,
    enable_health_check=True,
    enable_reporter=False,

    # Identity
    node_id="",               # defaults to the hostname
)
```

## SchedulerConfig

```python
from neotask import SchedulerConfig

SchedulerConfig(
    # Storage (standalone config class, not a TaskPoolConfig subclass)
    storage_type="memory",
    sqlite_path="neotask.db",
    redis_url=None,
    worker_concurrency=10,
    max_retries=3,
    retry_delay=1.0,

    # Scheduler-specific
    scan_interval=1.0,              # Seconds between schedule scans
    enable_persistence=True,        # Persist periodic tasks (sqlite/redis)
    enable_periodic_manager=True,   # Use PeriodicTaskManager
    enable_time_wheel=True,         # Use TimeWheel for delays
    time_wheel_slots=60,            # TimeWheel slot count
    time_wheel_tick=1.0,            # Tick interval in seconds
    default_max_runs=None,          # Default max runs for periodic tasks
    default_missed_policy="skip",   # ignore | run_once | catch_up | skip
)

# Presets
SchedulerConfig.high_performance()   # time_wheel enabled, higher throughput
SchedulerConfig.lightweight()        # no periodic manager, minimal overhead
```

## Production Presets (v1.12)

```python
from neotask import SchedulerConfig, TaskPoolConfig

TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db")
TaskPoolConfig.production("redis", redis_url="redis://127.0.0.1:6379/0")  # lock_type="redis"
TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db", durable_events=True)
SchedulerConfig.production("sqlite", sqlite_path="data/tasks.db")
```

- Only `sqlite` / `redis` are accepted (memory is rejected); Redis requires `redis_url`.
- `durable_events=True` enables `EventStoreConfig(enabled=True)` and pins `running_persist_delay=0`.
- Other fields keep current defaults; customize with `dataclasses.replace(config, ...)`.

## Storage Configs

```python
from neotask import StorageConfig

# Memory (zero config)
StorageConfig.memory()

# SQLite (single-machine persistence)
StorageConfig.sqlite(path="neotask.db")

# Redis (distributed)
StorageConfig.redis(url="redis://localhost:6379")
```

## Lock Configs

```python
from neotask import LockConfig

# Memory lock
LockConfig.memory()

# Redis distributed lock
LockConfig.redis(url="redis://localhost:6379", ttl=30)
```
