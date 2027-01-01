"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: __init__.py
@Description: NeoTask - 通用分布式任务池
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

__version__ = "2.0.0rc1"
__author__ = "neopen"

# API 入口
from neotask.api.task_pool import MetricsSubscription, TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler

# 公共常量与错误码
from neotask.common.constants import EventType
from neotask.common.error_codes import TaskErrorCode

# 异常
from neotask.common.exceptions import (
    BatchSubmitError,
    EventCursorExpiredError,
    EventStoreFullError,
    IdempotencyConflictError,
    InvalidPriorityError,
    InvalidTaskFieldError,
    NeoTaskError,
    NonRetryableError,
    QueueFullError,
    TaskAlreadyExistsError,
    TaskCancelledError,
    TaskError,
    TaskFailedError,
    TaskNotFoundError,
    TaskSchedulerError,
    TimeoutError,
    UnknownGroupError,
    UnsupportedFeatureError,
    UnsupportedQueryError,
    WaitAllTimeoutError,
    WaitAnyTimeoutError,
    WaitStreamTimeoutError,
)

# Checkpoint 断点续跑
from neotask.core.budget import remaining_budget
from neotask.core.checkpoint import (
    CHECKPOINT_DATA_KEY,
    CHECKPOINT_ROLLBACK_KEY,
    CheckpointContext,
    load_checkpoint,
    load_checkpoint_sync,
    save_checkpoint,
    save_checkpoint_sync,
)

# 执行上下文
from neotask.core.context import (
    TaskContext,
    current_task,
    get_current_context,
)

# 成本上报
from neotask.core.cost import (
    CostRecorder,
    get_cost_recorder,
    report_cost,
)
from neotask.core.dispatcher import TaskDispatcher
from neotask.core.engine import EngineConfig, TaskEngine

# 业务级失败登记
from neotask.core.failure import (
    BusinessFailure,
    get_failure_recorder,
    report_failure,
)
from neotask.core.future import FutureManager, TaskFuture

# 核心组件
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.core.progress import (
    ProgressReporter,
    get_progress_reporter,
    report_progress,
    report_progress_sync,
)

# 人工介入：等待外部信号
from neotask.core.signal import (
    SIGNAL_DATA_KEY,
    wait_for_signal,
    wait_for_signal_sync,
)

# 分布式组件
from neotask.distributed import (
    ConsistentHashSharder,
    Coordinator,
    CoordinatorConfig,
    NodeInfo,
    NodeManager,
    NodeStatus,
    Sharder,
)
from neotask.event.bus import EventBus, TaskEvent
from neotask.event.durable import DurableEventDispatcher
from neotask.executor.async_executor import AsyncExecutor

# 执行器
from neotask.executor.base import TaskExecutor
from neotask.executor.factory import ExecutorFactory
from neotask.executor.process_executor import ProcessExecutor
from neotask.executor.thread_executor import ThreadExecutor

# 锁
from neotask.lock.base import TaskLock
from neotask.lock.factory import LockFactory, LockManager
from neotask.lock.memory import MemoryLock
from neotask.lock.redis import RedisLock
from neotask.lock.watchdog import WatchDog
from neotask.models.config import (
    BudgetLimit,
    EventStoreConfig,
    ExecutorConfig,
    GroupLimit,
    LockConfig,
    QueueConfig,
    SchedulerConfig,
    StorageConfig,
    StorageType,
    WorkerConfig,
)
from neotask.models.event import (
    EventDeadLetter,
    EventDelivery,
    EventDraft,
    EventRecord,
)
from neotask.models.idempotency import (
    IDEMPOTENCY_KEY_MAX_LENGTH,
    IdempotencyRecord,
)
from neotask.models.query import TaskQuery
from neotask.models.retry import RetryPolicy

# 模型
from neotask.models.task import BatchSubmitResult, Task, TaskPriority, TaskStatus
from neotask.monitor.health import HealthChecker, HealthStatus, SystemHealthChecker

# 监控
from neotask.monitor.metrics import MetricsCollector, TaskMetrics
from neotask.monitor.reporter import (
    ConsoleReporter,
    FileReporter,
    MetricsReporter,
    PrometheusReporter,
    ReporterManager,
)

# 队列
from neotask.queue.base import BaseQueue, QueueItem
from neotask.queue.delayed_queue import DelayedQueue
from neotask.queue.priority_queue import PriorityQueue
from neotask.queue.queue_scheduler import QueueScheduler

# 存储
from neotask.storage.base import (
    BlackboardStore,
    CheckpointRepository,
    EventRepository,
    QueueRepository,
    TaskRepository,
)
from neotask.storage.factory import StorageFactory
from neotask.storage.memory import (
    MemoryBlackboardStore,
    MemoryCheckpointRepository,
    MemoryContextStore,
    MemoryEventRepository,
    MemoryQueueRepository,
    MemoryTaskRepository,
)
from neotask.storage.redis import (
    RedisBlackboardStore,
    RedisCheckpointRepository,
    RedisEventRepository,
    RedisQueueRepository,
    RedisTaskRepository,
)
from neotask.storage.sqlite import (
    SQLiteBlackboardStore,
    SQLiteCheckpointRepository,
    SQLiteEventRepository,
    SQLiteQueueRepository,
    SQLiteTaskRepository,
)

# Worker
from neotask.worker.pool import WorkerPool, WorkerStats
from neotask.worker.supervisor import SupervisorConfig, WorkerSupervisor

# HelpenX 共享契约适配层
from neotask.contracts import (
    CONTRACT_VERSION as HELPENX_CONTRACT_VERSION,
    ContractBundle,
    ContractBundleError,
    HelpenXContractAdapter,
    load_contract_bundle,
)

__all__ = [
    # 版本
    "__version__",
    "__author__",
    "HELPENX_CONTRACT_VERSION",
    "ContractBundle",
    "ContractBundleError",
    "HelpenXContractAdapter",
    "load_contract_bundle",

    # API
    "MetricsSubscription",
    "TaskPool",
    "TaskPoolConfig",
    "TaskScheduler",
    "SchedulerConfig",
    "TaskEngine",
    "EngineConfig",

    # 核心
    "TaskLifecycleManager",
    "TaskDispatcher",
    "TaskFuture",
    "FutureManager",
    "ProgressReporter",
    "report_progress",
    "report_progress_sync",
    "get_progress_reporter",
    "TaskContext",
    "current_task",
    "get_current_context",
    "BusinessFailure",
    "get_failure_recorder",
    "report_failure",
    "CostRecorder",
    "get_cost_recorder",
    "report_cost",
    "remaining_budget",
    "CHECKPOINT_DATA_KEY",
    "CHECKPOINT_ROLLBACK_KEY",
    "CheckpointContext",
    "save_checkpoint",
    "save_checkpoint_sync",
    "load_checkpoint",
    "load_checkpoint_sync",
    "SIGNAL_DATA_KEY",
    "wait_for_signal",
    "wait_for_signal_sync",

    # 事件
    "EventBus",
    "DurableEventDispatcher",
    "TaskEvent",
    "EventType",
    "EventDraft",
    "EventRecord",
    "EventDelivery",
    "EventDeadLetter",

    # 执行器
    "TaskExecutor",
    "AsyncExecutor",
    "ThreadExecutor",
    "ProcessExecutor",
    "ExecutorFactory",

    # 锁
    "TaskLock",
    "MemoryLock",
    "RedisLock",
    "WatchDog",
    "LockFactory",
    "LockManager",

    # 存储
    "BlackboardStore",
    "TaskRepository",
    "QueueRepository",
    "CheckpointRepository",
    "EventRepository",
    "MemoryBlackboardStore",
    "MemoryTaskRepository",
    "MemoryQueueRepository",
    "MemoryCheckpointRepository",
    "MemoryEventRepository",
    "MemoryContextStore",
    "SQLiteBlackboardStore",
    "SQLiteTaskRepository",
    "SQLiteQueueRepository",
    "SQLiteCheckpointRepository",
    "SQLiteEventRepository",
    "RedisBlackboardStore",
    "RedisTaskRepository",
    "RedisQueueRepository",
    "RedisCheckpointRepository",
    "RedisEventRepository",
    "StorageFactory",

    # 队列
    "BaseQueue",
    "QueueItem",
    "PriorityQueue",
    "DelayedQueue",
    "QueueScheduler",

    # Worker
    "WorkerPool",
    "WorkerStats",
    "WorkerSupervisor",
    "SupervisorConfig",

    # 监控
    "MetricsCollector",
    "TaskMetrics",
    "HealthChecker",
    "SystemHealthChecker",
    "HealthStatus",
    "MetricsReporter",
    "ConsoleReporter",
    "FileReporter",
    "PrometheusReporter",
    "ReporterManager",

    # 模型
    "Task",
    "TaskStatus",
    "TaskPriority",
    "BatchSubmitResult",
    "BatchSubmitError",
    "TaskQuery",
    "RetryPolicy",
    "TaskErrorCode",
    "IdempotencyRecord",
    "IDEMPOTENCY_KEY_MAX_LENGTH",
    "StorageConfig",
    "StorageType",
    "LockConfig",
    "WorkerConfig",
    "QueueConfig",
    "ExecutorConfig",
    "GroupLimit",
    "BudgetLimit",
    "EventStoreConfig",

    # 异常
    "TaskSchedulerError",
    "TaskNotFoundError",
    "TaskError",
    "TaskFailedError",
    "TaskCancelledError",
    "TaskAlreadyExistsError",
    "NonRetryableError",
    "QueueFullError",
    "TimeoutError",
    "NeoTaskError",
    "UnsupportedFeatureError",
    "UnknownGroupError",
    "EventStoreFullError",
    "EventCursorExpiredError",
    "InvalidTaskFieldError",
    "InvalidPriorityError",
    "IdempotencyConflictError",
    "UnsupportedQueryError",
    "WaitAllTimeoutError",
    "WaitAnyTimeoutError",
    "WaitStreamTimeoutError",
]