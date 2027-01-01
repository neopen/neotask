"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: task_pool.py
@Description: Function Call接口 - 即时任务入口，专注于立即执行的任务。
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import inspect
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from datetime import datetime, timezone
from typing import (
    Any,
    AsyncGenerator,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
    cast,
)

from neotask.common.constants import EventType, RequeueSource, SystemPriority
from neotask.common.exceptions import (
    InvalidTaskFieldError,
    ParentTaskNotFoundError,
    ParentTaskNotSuccessError,
    UnknownGroupError,
    UnsupportedFeatureError,
)
from neotask.common.logger import critical, debug, error, info, warning
from neotask.core.components import PoolComponent
from neotask.core.cost import normalize_cost_amount, normalize_usage_count
from neotask.core.dependency import (
    INJECT_PARENT_RESULT_KEY,
    DependencyManager,
)
from neotask.core.dispatcher import TaskDispatcher
from neotask.core.explain import build_task_explanation
from neotask.core.heartbeat import HeartbeatConfig, HeartbeatManager
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.core.wait import (
    WAIT_POLL_INTERVAL,
    build_result_view,
    wait_all_tasks,
    wait_any_task,
)
from neotask.core.wait import (
    iter_results_async as _iter_results_async,
)
from neotask.distributed.coordinator import Coordinator, CoordinatorConfig
from neotask.distributed.node import NodeManager
from neotask.event.bus import EventBus, TaskEvent
from neotask.event.durable import DurableEventDispatcher
from neotask.executor.base import TaskExecutor
from neotask.executor.factory import ExecutorFactory, ExecutorType
from neotask.lock.factory import LockFactory
from neotask.models.config import LockConfig, StorageConfig, StorageType, TaskPoolConfig
from neotask.models.evaluation import normalize_evaluation
from neotask.models.query import TaskQuery, normalize_limit, normalize_offset
from neotask.models.retry import RetryPolicy
from neotask.models.task import BatchSubmitResult, Task, TaskPriority, TaskStatus
from neotask.models.task_fields import (
    normalize_budget_fields,
    normalize_submission_fields,
    normalize_task_data,
    normalize_ttl,
    resolve_group_alias,
    resolve_parent_trigger,
)
from neotask.monitor.health import SystemHealthChecker
from neotask.monitor.metrics import MetricsCollector
from neotask.monitor.reporter import ConsoleReporter, ReporterManager
from neotask.queue.dead_letter import DeadLetterEntry, DeadLetterQueue, DeadLetterReason
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.base import BlackboardStore
from neotask.storage.factory import StorageFactory
from neotask.worker.pool import WorkerPool
from neotask.worker.reclaimer import ReclaimerConfig, TaskReclaimer
from neotask.worker.supervisor import WorkerSupervisor

# 健康检查结果的复用窗口（秒）。健康接口通常被探针高频轮询，每次调用都跑一遍
# 检查（storage ping + psutil 采样，后者还会同步阻塞事件循环约 0.1s）代价过高；
# 窗口内直接返回上次结果，过期才重新检查。
HEALTH_CHECK_TTL = 5.0

#: 启动等待上限；超时后必须停掉后台循环，否则调用方重试会并行跑两套 worker
STARTUP_TIMEOUT = 5.0
#: 启动失败后给取消中的协程一个短窗口，避免 loop.close() 留下 pending task
STARTUP_ABORT_JOIN_TIMEOUT = 1.0
#: graceful timeout 用尽后的组件清理宽限，保证 shutdown() 不会无限阻塞
SHUTDOWN_CLEANUP_GRACE = 10.0


class MetricsSubscription:
    """``TaskPool.on_metrics()`` 返回的订阅句柄

    推送循环运行在任务池的事件循环线程里，``cancel()`` 是线程安全的，可从
    任意线程调用；重复取消或无循环时静默返回。
    """

    def __init__(self, task: asyncio.Task, loop: asyncio.AbstractEventLoop):
        self._task = task
        self._loop = loop

    @property
    def active(self) -> bool:
        """订阅是否仍在推送"""
        return not self._task.done()

    def cancel(self) -> None:
        """停止推送（幂等、线程安全）"""
        if self._task.done():
            return
        try:
            self._loop.call_soon_threadsafe(self._task.cancel)
        except RuntimeError:
            # 事件循环已关闭，任务随循环一起结束
            pass


async def _stream_anext(agen: AsyncGenerator[Dict[str, Any], None]) -> Dict[str, Any]:
    return await agen.__anext__()


async def _stream_aclose(agen: AsyncGenerator[Dict[str, Any], None]) -> None:
    await agen.aclose()


class _SyncResultStream:
    """同步迭代桥接：在 TaskPool 事件循环逐项拉取异步生成器结果。

    每次 ``__next__`` 通过 ``run_coroutine_threadsafe`` 驱动一次 ``__anext__``，
    ``close()`` 在事件循环上直接 ``aclose()`` 生成器并等待清理完成，避免取消
    后台任务时在部分 Python 版本上遗留完成监听器或后台协程。
    """

    def __init__(
            self,
            async_iter_factory: Callable[..., AsyncGenerator[Dict[str, Any], None]],
            task_ids: Sequence[str],
            timeout: Optional[float],
            *,
            loop: asyncio.AbstractEventLoop,
            loop_thread: Optional[threading.Thread],
    ):
        self._async_iter_factory = async_iter_factory
        self._task_ids = list(task_ids)
        self._timeout = timeout
        self._loop = loop
        self._loop_thread = loop_thread
        self._lock = threading.Lock()
        self._agen: Optional[AsyncGenerator[Dict[str, Any], None]] = None
        self._closed = False

    def __iter__(self) -> "_SyncResultStream":
        return self

    def __enter__(self) -> "_SyncResultStream":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close(wait=False)
        except BaseException:
            pass

    def _ensure_agen(self) -> AsyncGenerator[Dict[str, Any], None]:
        if self._agen is None:
            self._agen = self._async_iter_factory(self._task_ids, self._timeout)
        return self._agen

    def __next__(self) -> Dict[str, Any]:
        with self._lock:
            if self._closed:
                raise StopIteration
            agen = self._ensure_agen()
        loop = self._loop
        if loop is None or loop.is_closed():
            self._closed = True
            raise RuntimeError("TaskPool stopped while consuming result stream")
        try:
            future = asyncio.run_coroutine_threadsafe(_stream_anext(agen), loop)
        except RuntimeError as exc:
            self._closed = True
            raise RuntimeError(
                "TaskPool stopped while consuming result stream"
            ) from exc
        try:
            return cast(Dict[str, Any], future.result())
        except StopAsyncIteration:
            self._closed = True
            raise StopIteration from None
        except BaseException:
            self._closed = True
            raise

    def close(self, wait: bool = True) -> None:
        with self._lock:
            self._closed = True
            agen = self._agen
        if agen is None:
            return
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        if (
            self._loop_thread is not None
            and threading.current_thread() is self._loop_thread
        ):
            return
        try:
            future = asyncio.run_coroutine_threadsafe(_stream_aclose(agen), loop)
        except RuntimeError:
            return
        if wait:
            try:
                future.result(timeout=1.0)
            except Exception:
                pass


class TaskPool:
    """即时任务池

    专注于立即执行的任务，提供简洁的同步/异步API。

    设计模式：Facade Pattern - 封装底层复杂组件

    去中心化架构特性：
    - 所有节点对等，无主节点
    - 抢占式任务消费
    - 自动故障检测与恢复
    - 水平扩展能力
    """

    def __init__(
            self,
            executor: Union[TaskExecutor, Callable, None] = None,
            config: Optional[TaskPoolConfig] = None,
            checkpoint_repo=None,
            *,
            blackboard_store: Optional[BlackboardStore] = None,
    ):
        """初始化任务池

        Args:
            executor: 任务执行函数或执行器
            config: 任务池配置
            checkpoint_repo: 可选的 checkpoint 仓储；未传且
                ``config.enable_checkpoint`` 为 True 时按存储类型自动创建
            blackboard_store: 可选的 Blackboard 存储；未传时按存储类型自动创建
                （Memory / SQLite / Redis 三后端统一）
        """
        self._config = config or TaskPoolConfig()

        # 初始化执行器
        self._executor = self._init_executor(executor)

        # 初始化存储
        self._task_repo, self._queue_repo = self._init_storage()

        # checkpoint 仓储：独立工厂，默认与任务仓储共用同一 SQLite 连接
        self._checkpoint_repo = checkpoint_repo
        if self._checkpoint_repo is None and self._config.enable_checkpoint:
            self._checkpoint_repo = StorageFactory.create_checkpoint_repo(self._storage_config)

        # v1.6 持久化事件仓储：默认关闭；三后端均在同一事务/脚本内原子写入
        self._event_repo = None
        if self._config.event_store.enabled:
            self._event_repo = StorageFactory.create_event_repository(
                self._storage_config,
                self._config.event_store,
                task_repo=self._task_repo,
            )
            self._task_repo.attach_event_repository(self._event_repo)

        self._event_dispatcher = (
            DurableEventDispatcher(self._event_repo, self._config.event_store)
            if self._event_repo is not None
            else None
        )
        # 周期清理累计删除的事件数（监控快照用）
        self._event_pruned_total = 0

        # Blackboard：三后端统一端口，支持外部注入（v1.14）
        self._context_store: Optional[BlackboardStore] = blackboard_store
        if self._context_store is None:
            self._context_store = StorageFactory.create_blackboard_store(
                self._storage_config,
                max_entries=self._config.blackboard_max_entries,
            )

        # 初始化锁管理器
        self._lock_manager = self._init_lock()

        # 初始化事件总线
        self._event_bus = EventBus(
            max_queue_size=self._config.event_queue_max_size,
            overflow_policy=self._config.event_overflow_policy,
            slow_handler_threshold=self._config.event_slow_handler_threshold,
            node_id=self._config.node_id,
        )

        # 初始化队列调度器
        self._queue_scheduler = QueueScheduler(
            queue_repo=self._queue_repo,
            max_size=self._config.queue_max_size
        )

        # 初始化生命周期管理器
        self._lifecycle = TaskLifecycleManager(
            task_repo=self._task_repo,
            event_bus=self._event_bus,
            progress_flush_interval=self._config.progress_flush_interval,
            progress_flush_delta=self._config.progress_flush_delta,
            progress_flush_batch_interval=self._config.progress_flush_batch_interval,
            cache_max_size=self._config.cache_max_size,
            running_persist_delay=self._config.running_persist_delay,
            checkpoint_repo=self._checkpoint_repo,
            checkpoint_keep_versions=self._config.checkpoint_keep_versions,
            durable_events=self._config.event_store.enabled,
            node_id=self._config.node_id,
            persist_progress=self._config.event_store.persist_progress,
        )

        # 初始化分发器
        self._dispatcher = TaskDispatcher(
            lifecycle_manager=self._lifecycle,
            queue_scheduler=self._queue_scheduler,
            node_id=self._config.node_id,
            session_budgets=self._config.session_budgets,
        )
        self._dependency_manager = DependencyManager(
            lifecycle_manager=self._lifecycle,
            queue_scheduler=self._queue_scheduler,
        )
        self._lifecycle.set_dependency_manager(self._dependency_manager)

        # 初始化Worker池
        self._worker_pool = WorkerPool(
            executor=self._executor,
            task_repo=self._task_repo,
            queue_scheduler=self._queue_scheduler,
            event_bus=self._event_bus,
            lock_manager=self._lock_manager,
            lifecycle_manager=self._lifecycle,
            concurrency=self._config.worker_concurrency,
            prefetch_size=self._config.prefetch_size,
            task_timeout=self._config.task_timeout,
            enable_prefetch=self._config.enable_prefetch,
            node_id=self._config.node_id,
            waiting_timeout=self._config.waiting_timeout,
            group_limits=self._config.group_limits,
            group_limit_default=self._config.group_limit_default,
            rate_limit_defer_interval=self._config.rate_limit_defer_interval,
            error_traceback_max_bytes=self._config.error_traceback_max_bytes,
        )

        # 设置重试配置
        self._worker_pool.set_retry_config(
            max_retries=self._config.max_retries,
            retry_delay=self._config.retry_delay
        )

        # 初始化监督者
        self._supervisor = WorkerSupervisor(self._worker_pool)

        # ========== 分布式组件（去中心化）==========
        self._node_manager: Optional[NodeManager] = None
        self._heartbeat_manager: Optional[HeartbeatManager] = None
        self._reclaimer: Optional[TaskReclaimer] = None
        self._coordinator: Optional[Coordinator] = None
        self._dead_letter = None

        # 仅在 Redis 模式下启用分布式组件
        if self._config.storage_type == StorageType.REDIS and self._config.redis_url:
            self._init_distributed_components()

        # 非 Redis 部署没有节点视图，不能仅按 TTL 回收 RUNNING 任务：那会抢回
        # 其它存活节点仍在执行的长任务。保留回收器实例供存储锁清理使用。
        if self._reclaimer is None and self._config.enable_reclaimer:
            self._reclaimer = TaskReclaimer(
                task_repo=self._task_repo,
                queue_scheduler=self._queue_scheduler,
                lock=self._lock_manager,
                event_bus=self._event_bus,
                config=ReclaimerConfig(
                    interval=self._config.reclaimer_interval,
                    task_timeout=int(self._config.task_timeout or 300),
                    max_retries=self._config.max_retries,
                    enable_timeout_reclaim=False,
                    enable_orphan_reclaim=False,
                    enable_stale_lock_reclaim=True,
                ),
                node_manager=None,
                dead_letter=None,
                durable_events=self._config.event_store.enabled,
                node_id=self._config.node_id,
            )

        # 初始化监控
        self._metrics = MetricsCollector() if self._config.enable_metrics else None
        self._health_checker = SystemHealthChecker(
            task_repo=self._task_repo,
            queue=self._queue_scheduler
        ) if self._config.enable_health_check else None
        self._reporter_manager = None
        self._cleanup_task: Optional[asyncio.Task] = None
        self._waiting_scan_task: Optional[asyncio.Task] = None
        self._event_prune_task: Optional[asyncio.Task] = None

        # 内部计数器（事件驱动维护，供 get_stats / 监控使用）
        self._counter_lock = threading.Lock()
        self._pending_count = 0
        self._running_count = 0
        self._waiting_count = 0
        self._paused_count = 0
        self._completed_count = 0
        self._failed_count = 0
        self._cancelled_count = 0

        # 未登记的分组只告警一次（strict_groups=False 时继续不限流执行）
        self._group_warned: set = set()
        self._group_warn_lock = threading.Lock()

        # on_metrics 订阅句柄（推送任务可能运行在调用方循环）
        self._metrics_subscriptions: set = set()

        # 已创建但尚未入队的 PENDING 任务，停机时用于提示“重启后不会自动执行”
        self._unenqueued_pending: set = set()

        # 可选后台组件（v2.0 扩展点）：仅在 start() 前注册；未注册时零开销
        self._components: List[PoolComponent] = []

        # 设置事件处理器
        self._setup_event_handlers()

        # 运行状态
        self._running = False
        self._started = False
        self._shutting_down = False
        self._lifecycle_lock = threading.RLock()
        # start() 等到组件就绪再返回；启动失败时把异常带回调用方
        self._ready_event = threading.Event()
        self._startup_error: Optional[BaseException] = None
        self._startup_failed = False
        self._loop_ready = threading.Event()
        self._startup_abort = threading.Event()

        # 线程安全的执行器
        self._executor_service = ThreadPoolExecutor(max_workers=1, thread_name_prefix="TaskPool")
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop_thread: Optional[threading.Thread] = None

    def _init_distributed_components(self) -> None:
        """初始化分布式组件（去中心化架构）"""
        try:
            # 1. 节点管理器：仅心跳/回收需要分布式节点视图时才创建
            if self._config.enable_heartbeat or self._config.enable_reclaimer:
                self._node_manager = NodeManager(
                    redis_url=self._config.redis_url,
                    node_id=self._config.node_id
                )

            # 2. 心跳管理器
            if self._config.enable_heartbeat:
                heartbeat_config = HeartbeatConfig(
                    interval=self._config.heartbeat_interval,
                    timeout=self._config.heartbeat_timeout,
                    cleanup_interval=self._config.reclaimer_interval
                )
                self._heartbeat_manager = HeartbeatManager(
                    node_id=self._config.node_id,
                    redis_url=self._config.redis_url,  # 直接传 URL
                    task_repo=self._task_repo,
                    config=heartbeat_config,
                    queue_scheduler=self._queue_scheduler,
                    summary_provider=self._heartbeat_summary_async,
                )

            # 3. 死信队列，供回收器和 Worker 池投递最终失败的任务
            if self._config.enable_dead_letter:
                self._dead_letter = DeadLetterQueue(
                    redis_url=self._config.redis_url,
                    max_size=self._config.dead_letter_max_size,
                    ttl=self._config.dead_letter_ttl
                )
                self._worker_pool.set_dead_letter_queue(self._dead_letter)

            # 4. 任务回收器
            if self._config.enable_reclaimer:
                reclaimer_config = ReclaimerConfig(
                    interval=self._config.reclaimer_interval,
                    task_timeout=int(self._config.task_timeout or 300),
                    max_retries=self._config.max_retries,
                    enable_timeout_reclaim=True,
                    enable_orphan_reclaim=True,
                    enable_stale_lock_reclaim=True
                )
                self._reclaimer = TaskReclaimer(
                    task_repo=self._task_repo,
                    queue_scheduler=self._queue_scheduler,
                    lock=self._lock_manager,
                    event_bus=self._event_bus,
                    config=reclaimer_config,
                    node_manager=self._node_manager,
                    dead_letter=self._dead_letter,
                    durable_events=self._config.event_store.enabled,
                    node_id=self._config.node_id,
                )

            # 5. 协调器
            if self._node_manager:
                coordinator_config = CoordinatorConfig(
                    load_balance_strategy="round_robin",
                    distribution_mode="shared"
                )
                self._coordinator = Coordinator(
                    node_manager=self._node_manager,
                    queue_scheduler=self._queue_scheduler,
                    config=coordinator_config
                )

            info(f"Distributed components initialized for node: {self._config.node_id}")

        except Exception as e:
            error(f"Failed to initialize distributed components: {e}")

    def _init_executor(self, executor: Union[TaskExecutor, Callable, None]) -> TaskExecutor:
        """初始化执行器"""
        executor_type = self._config.executor_type
        executor_options = self._config.executor_options
        if executor is None:
            async def default_executor(data):
                return {"result": "executed", "data": data}
            return ExecutorFactory.create(
                default_executor,
                executor_type=executor_type,
                executor_options=executor_options,
            )

        if isinstance(executor, TaskExecutor):
            return executor

        # 自定义注册执行器：不包装，把原始处理器交给注册工厂，由工厂决定执行模型。
        if isinstance(executor_type, str):
            return ExecutorFactory.create(
                executor,
                executor_type=executor_type,
                max_workers=self._config.max_workers,
                executor_options=executor_options,
            )

        # 显式要求 thread / process / class 时，必须把原始同步函数交给工厂，
        # 否则会被包装成协程并在事件循环线程里直接调用，配置形同虚设。
        # ASYNC / AUTO 保持原有包装行为（同步函数在事件循环内执行）。
        if (not inspect.iscoroutinefunction(executor)
                and executor_type
                not in (ExecutorType.THREAD, ExecutorType.PROCESS, ExecutorType.CLASS)):
            async def wrapped_executor(data):
                return executor(data)
            return ExecutorFactory.create(wrapped_executor)

        return ExecutorFactory.create(
            executor,
            executor_type=executor_type,
            max_workers=self._config.max_workers,
            executor_options=executor_options,
        )

    def _init_storage(self):
        """初始化存储"""
        if self._config.storage_type == StorageType.MEMORY:
            storage_config = StorageConfig.memory()
        elif self._config.storage_type == StorageType.SQLITE:
            storage_config = StorageConfig.sqlite(
                self._config.sqlite_path,
                persist_queue=self._config.persist_queue,
                group_commit=self._config.sqlite_group_commit,
                group_commit_max_batch=self._config.sqlite_group_commit_max_batch,
                group_commit_window_ms=self._config.sqlite_group_commit_window_ms,
            )
        elif self._config.storage_type == StorageType.REDIS:
            storage_config = StorageConfig.redis(
                self._config.redis_url,
                self._config.redis_max_connections,
            )
        else:
            raise ValueError(f"Unknown storage type: {self._config.storage_type}")

        self._storage_config = storage_config
        return StorageFactory.create(storage_config)

    def _init_lock(self):
        """初始化锁管理器"""
        if self._config.lock_type == "memory":
            lock_config = LockConfig.memory()
        elif self._config.lock_type == "redis":
            lock_config = LockConfig.redis(
                self._config.redis_url,
                self._config.lock_timeout,
                max_connections=self._config.redis_max_connections,
            )
        else:
            raise ValueError(f"Unknown lock type: {self._config.lock_type}")

        return LockFactory.create(lock_config)

    def _setup_event_handlers(self):
        """设置事件处理器"""
        # 只订阅生命周期事件：内部计数器与指标不需要 progress / status_changed
        # 等高频事件；按类型订阅后，无人订阅的事件会被 EventBus 直接丢弃
        lifecycle_events = (
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
            EventType.FAILED,
            EventType.CANCELLED,
            EventType.RETRY,
            EventType.WAITING,
            EventType.SIGNAL_RECEIVED,
            EventType.SIGNAL_REVERTED,
            EventType.PAUSED,
            EventType.RESUMED,
        )

        # 内部计数器同步执行（emit 调用线程内），避免等待器被唤醒时终态事件
        # 仍在异步队列中导致 get_stats / get_metrics 计数滞后；指标收集仍是
        # 异步订阅方，未启用指标时不再为生命周期事件创建协程。
        for event_type in lifecycle_events:
            self._event_bus.subscribe_immediate(event_type, self._apply_counter)

        if self._metrics:
            async def metrics_handler(event: TaskEvent):
                await self._record_metrics(event)

            for event_type in lifecycle_events:
                self._event_bus.subscribe(event_type, metrics_handler)

        # 任务回收事件（用于监控）
        @self._event_bus.subscribe(EventType.RECLAIMED)
        async def reclaim_handler(event: TaskEvent):
            debug(f"Task reclaimed: {event.task_id}, reason: {event.data}")

    def _apply_counter(self, event: TaskEvent) -> None:
        """按生命周期事件维护 pending / running / completed / failed 计数器"""
        data = event.data if isinstance(event.data, dict) else {}
        old_status = str(data.get("old_status", "")).lower()

        with self._counter_lock:
            if event.event_type != EventType.CREATED:
                self._unenqueued_pending.discard(event.task_id)
            if event.event_type == EventType.CREATED:
                self._pending_count += 1
            elif event.event_type == EventType.STARTED:
                self._pending_count = max(0, self._pending_count - 1)
                self._running_count += 1
            elif event.event_type == EventType.COMPLETED:
                self._running_count = max(0, self._running_count - 1)
                self._completed_count += 1
            elif event.event_type == EventType.FAILED:
                self._decrement_counter_locked(old_status or "running")
                self._failed_count += 1
            elif event.event_type == EventType.CANCELLED:
                self._decrement_counter_locked(old_status or "pending")
                self._cancelled_count += 1
            elif event.event_type == EventType.RETRY:
                self._decrement_counter_locked(old_status or "running")
                self._pending_count += 1
            elif event.event_type == EventType.WAITING:
                self._running_count = max(0, self._running_count - 1)
                self._waiting_count += 1
            elif event.event_type == EventType.SIGNAL_RECEIVED:
                self._waiting_count = max(0, self._waiting_count - 1)
                self._pending_count += 1
            elif event.event_type == EventType.SIGNAL_REVERTED:
                # signal 已发布但入队失败：计数回到 waiting 一侧
                self._pending_count = max(0, self._pending_count - 1)
                self._waiting_count += 1
            elif event.event_type == EventType.PAUSED:
                self._decrement_counter_locked(old_status or "running")
                self._paused_count += 1
            elif event.event_type == EventType.RESUMED:
                self._paused_count = max(0, self._paused_count - 1)
                self._pending_count += 1

    async def _record_metrics(self, event: TaskEvent) -> None:
        """按生命周期事件更新指标收集器"""
        metrics = self._metrics
        if metrics is None:
            return
        data = event.data if isinstance(event.data, dict) else {}

        if event.event_type == EventType.CREATED:
            # task.created 的 payload 是 Task.to_dict()，带 priority
            await metrics.record_task_submit(
                event.task_id, data.get("priority", TaskPriority.NORMAL.value)
            )
        elif event.event_type == EventType.STARTED:
            await metrics.record_task_start(event.task_id)
        elif event.event_type == EventType.COMPLETED:
            await metrics.record_task_complete(event.task_id)
        elif event.event_type == EventType.FAILED:
            await metrics.record_task_failed(
                event.task_id, data.get("old_status")
            )
        elif event.event_type == EventType.CANCELLED:
            await metrics.record_task_cancelled(
                event.task_id, data.get("old_status")
            )
        elif event.event_type == EventType.RETRY:
            await metrics.record_task_retry(
                event.task_id, data.get("retry_count", 1)
            )
        elif event.event_type == EventType.WAITING:
            await metrics.record_task_waiting(event.task_id)
        elif event.event_type == EventType.SIGNAL_RECEIVED:
            await metrics.record_task_signal_received(event.task_id)
        elif event.event_type == EventType.SIGNAL_REVERTED:
            await metrics.record_task_signal_reverted(event.task_id)

    def _decrement_counter_locked(self, status: str) -> None:
        """按任务原状态递减计数器（调用方需持有 ``_counter_lock``）"""
        if status == TaskStatus.PENDING.value:
            self._pending_count = max(0, self._pending_count - 1)
        elif status == TaskStatus.RUNNING.value:
            self._running_count = max(0, self._running_count - 1)
        elif status == TaskStatus.WAITING.value:
            self._waiting_count = max(0, self._waiting_count - 1)
        elif status == TaskStatus.PAUSED.value:
            self._paused_count = max(0, self._paused_count - 1)
        elif status == TaskStatus.FAILED.value:
            self._failed_count = max(0, self._failed_count - 1)
        elif status == TaskStatus.CANCELLED.value:
            self._cancelled_count = max(0, self._cancelled_count - 1)
        elif status == TaskStatus.SUCCESS.value:
            self._completed_count = max(0, self._completed_count - 1)

    async def _sync_counters_from_storage(self) -> None:
        """以存储口径校正启动时的任务计数器。

        事件驱动的计数器在进程重启后从 0 开始，持久化后端里已有的
        completed/failed/pending 等任务不会重新产生生命周期事件，导致
        get_stats/get_metrics 的 ``*_count`` 与权威统计不一致。启动恢复
        完成后（含依赖 reconcile）调用一次，把基线对齐到存储现状。
        """
        try:
            stats = await self._lifecycle.get_task_stats()
        except Exception as exc:
            debug(f"Counter sync from storage failed: {exc}")
            return
        with self._counter_lock:
            self._pending_count = stats.pending
            self._running_count = stats.running
            self._waiting_count = stats.waiting
            self._paused_count = stats.paused
            self._completed_count = stats.completed
            self._failed_count = stats.failed
            self._cancelled_count = stats.cancelled

    def _remember_unenqueued(self, task_id: str) -> None:
        with self._counter_lock:
            self._unenqueued_pending.add(task_id)

    def _forget_unenqueued(self, task_id: str) -> None:
        with self._counter_lock:
            self._unenqueued_pending.discard(task_id)

    def _unenqueued_count(self) -> int:
        with self._counter_lock:
            return len(self._unenqueued_pending)

    async def _restore_unenqueued_pending(self) -> None:
        offset = 0
        batch_size = 1000
        task_ids: List[str] = []
        while True:
            tasks = await self._task_repo.list_by_status(
                TaskStatus.PENDING, limit=batch_size, offset=offset
            )
            task_ids.extend(
                task.task_id
                for task in tasks
                if not task.restore_pending and task.parent_trigger != "success"
            )
            if len(tasks) < batch_size:
                break
            offset += len(tasks)
        with self._counter_lock:
            self._unenqueued_pending.update(task_ids)

    def _ensure_running(self):
        """确保服务正在运行"""
        if not self._running:
            if self._shutting_down:
                raise RuntimeError("TaskPool is shutting down")
            self.start()

    def _run_coroutine(self, coro):
        """运行协程 - 线程安全版本"""
        loop = self._loop
        loop_thread = self._loop_thread
        if loop is None or loop.is_closed():
            coro.close()
            raise RuntimeError("TaskPool not started. Call start() first.")

        # 同步 API 依赖「调用线程阻塞等待事件循环执行」，在任务内部（事件循环
        # 线程）调用会自己等自己，永久死锁。检测到后立即报错并提示异步版本。
        if threading.current_thread() is loop_thread:
            coro.close()
            raise RuntimeError(
                "TaskPool sync API cannot be called from inside a task running "
                "on the pool's event loop; use the *_async method instead."
            )

        try:
            future = asyncio.run_coroutine_threadsafe(coro, loop)
        except RuntimeError as exc:
            # is_closed() 与提交之间仍可能被 shutdown 关循环；未提交的协程不会
            # 被事件循环回收，必须在这里关闭，避免 "coroutine was never awaited"
            coro.close()
            raise RuntimeError("TaskPool stopped while submitting coroutine") from exc
        return future.result()

    async def _await_on_pool_loop(self, coro):
        """把协程投递到任务池事件循环执行，供需要固定循环的异步 API 使用"""
        loop = self._loop
        if loop is None or loop.is_closed() or not loop.is_running():
            return await coro
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            return await coro
        try:
            future = asyncio.run_coroutine_threadsafe(coro, loop)
        except RuntimeError:
            coro.close()
            raise
        return await asyncio.wrap_future(future)

    # ========== 生命周期管理 ==========

    def add_pool_component(self, component: PoolComponent) -> None:
        """注册可选后台组件；仅允许在 ``start()`` 之前调用。

        组件需实现 ``on_start`` / ``on_shutdown_begin`` / ``on_stop``；
        未注册任何组件时核心启动与停机路径不变。
        """
        with self._lifecycle_lock:
            if self._running or self._started or self._loop_thread is not None:
                raise RuntimeError(
                    "Pool components must be registered before TaskPool.start()"
                )
            if not isinstance(component, PoolComponent):
                raise TypeError(
                    "component must implement on_start/on_shutdown_begin/on_stop"
                )
            self._components.append(component)

    async def _run_component_hook(
            self, component: PoolComponent, hook: str
    ) -> None:
        callback = getattr(component, hook)
        try:
            await asyncio.wait_for(callback(), timeout=SHUTDOWN_CLEANUP_GRACE)
        except Exception as exc:
            error(
                f"Pool component {type(component).__name__}.{hook} failed: {exc}"
            )

    def start(self) -> None:
        """启动任务池"""
        with self._lifecycle_lock:
            self._start()

    def _start(self) -> None:
        if self._running:
            return
        if self._startup_failed:
            raise RuntimeError(
                "TaskPool startup previously failed; create a new TaskPool instance"
            )
        if self._loop_thread is not None and self._loop_thread.is_alive():
            raise RuntimeError("TaskPool startup is still in progress")

        # 创建独立的事件循环线程
        def run_loop():
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            self._loop_ready.set()
            if self._startup_abort.is_set():
                loop.close()
                return

            async def start_components():
                # 启动期完成存储初始化/升级：升级失败在 start() 暴露，
                # 首个任务也无需承担建表/补列开销
                if hasattr(self._task_repo, "ensure_ready"):
                    await self._task_repo.ensure_ready()
                if self._checkpoint_repo is not None and hasattr(
                    self._checkpoint_repo, "ensure_ready"
                ):
                    await self._checkpoint_repo.ensure_ready()
                if self._context_store is not None and hasattr(
                    self._context_store, "ensure_ready"
                ):
                    await self._context_store.ensure_ready()
                if self._event_repo is not None and hasattr(
                    self._event_repo, "ensure_ready"
                ):
                    await self._event_repo.ensure_ready()
                if (
                    self._event_dispatcher is not None
                    and self._config.event_dispatcher_enabled
                ):
                    await self._event_dispatcher.start()
                # 启动核心组件
                self._lifecycle.start_progress_flusher()
                await self._event_bus.start()
                await self._queue_scheduler.start()
                if (
                        self._config.startup_recovery_enabled
                        and self._config.storage_type == StorageType.SQLITE
                ):
                    await self._lifecycle.restore_abandoned_running_tasks(
                        self._queue_scheduler.restore_recovery,
                        contains=self._queue_scheduler.contains,
                    )
                # 进程崩溃时预取器已从队列弹出、但尚未执行的任务会从队列中
                # 消失而只留在任务表里；只恢复曾成功入队的记录，显式创建但
                # 从未入队的任务不会被自动执行。重复 push 按 task_id 幂等。
                if self._config.startup_recovery_enabled:
                    await self._lifecycle.restore_pending_tasks(
                        self._queue_scheduler.restore_recovery,
                        contains=self._queue_scheduler.contains,
                    )
                    await self._restore_unenqueued_pending()
                    await self._dependency_manager.reconcile()
                await self._sync_counters_from_storage()
                await self._worker_pool.start()
                await self._supervisor.start()

                # 启动分布式组件（去中心化）
                if self._node_manager:
                    await self._node_manager.start()
                    info(f"Node manager started for {self._config.node_id}")

                if self._heartbeat_manager:
                    await self._heartbeat_manager.start()
                    debug("Heartbeat manager started")

                if self._reclaimer:
                    await self._reclaimer.start()
                    info("Task reclaimer started")

                # 启动指标收集（系统指标采样循环依赖 start()）
                if self._metrics:
                    await self._metrics.start()

                # 启动监控上报
                if self._config.enable_reporter:
                    self._reporter_manager = ReporterManager(interval=60)
                    self._reporter_manager.add_reporter(ConsoleReporter())
                    self._reporter_manager.set_metrics_callback(self.get_stats)
                    await self._reporter_manager.start()

                # 周期清理终态任务，避免内存与存储随任务量无限增长
                if self._config.maintenance_enabled and self._config.enable_terminal_cleanup:
                    self._cleanup_task = asyncio.create_task(
                        self._terminal_cleanup_loop()
                    )

                # 周期处理等待超时（单次 wait_for_signal(timeout) 依赖该扫描）
                if (
                    self._config.maintenance_enabled
                    and self._config.waiting_scan_interval > 0
                ):
                    self._waiting_scan_task = asyncio.create_task(
                        self._waiting_timeout_loop()
                    )

                if (
                    self._config.maintenance_enabled
                    and self._event_repo is not None
                    and self._config.event_store.prune_interval > 0
                ):
                    self._event_prune_task = asyncio.create_task(
                        self._event_prune_loop()
                    )

                # 可选后台组件在核心组件就绪后启动；失败时让 start() 抛出
                for component in self._components:
                    await asyncio.wait_for(
                        component.on_start(), timeout=STARTUP_TIMEOUT
                    )

                info(f"TaskPool started with node_id: {self._config.node_id}")

            try:
                loop.run_until_complete(start_components())
                self._ready_event.set()
                loop.run_forever()
            except BaseException as exc:
                # 记录启动失败并静默退出线程，由 start() 在调用方线程重抛
                self._startup_error = exc
                self._ready_event.set()
            finally:
                if self._started:
                    # 启动完成后事件循环意外退出（未捕获的 BaseException）：
                    # 必须标记未运行，否则后续同步 API 会因 loop 已关闭而
                    # 永久阻塞在 run_coroutine_threadsafe().result()。
                    critical(
                        f"TaskPool event loop exited unexpectedly: "
                        f"{type(self._startup_error).__name__}: {self._startup_error}"
                    )
                    self._running = False
                # 关闭循环，避免每次 start/shutdown 残留一个常驻循环线程
                try:
                    pending = asyncio.all_tasks(loop)
                    for task in pending:
                        task.cancel()
                    if pending:
                        loop.run_until_complete(
                            asyncio.wait(pending, timeout=STARTUP_ABORT_JOIN_TIMEOUT)
                        )
                    loop.close()
                except Exception:
                    pass

        self._startup_error = None
        self._ready_event.clear()
        self._loop_ready.clear()
        self._startup_abort.clear()
        self._loop_thread = threading.Thread(target=run_loop, daemon=True)
        self._loop_thread.start()

        # 等待组件启动完成（含存储建表/补列），失败时把原始异常抛给调用方
        if not self._ready_event.wait(timeout=STARTUP_TIMEOUT):
            self._startup_failed = True
            self._startup_abort.set()
            # 线程可能还没执行到 self._loop = loop；等它发布循环引用后再停，
            # 否则超时返回时后台线程仍会继续启动一整套组件
            self._loop_ready.wait(timeout=STARTUP_ABORT_JOIN_TIMEOUT)
            loop = self._loop
            if loop is not None and not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(loop.stop)
                except RuntimeError:
                    pass
            self._loop_thread.join(timeout=STARTUP_ABORT_JOIN_TIMEOUT)
            raise RuntimeError("Failed to start TaskPool: startup timed out")
        if self._startup_error is not None:
            self._startup_failed = True
            raise self._startup_error

        self._running = True
        self._started = True

    def shutdown(self, graceful: bool = True, timeout: float = 30) -> None:
        """关闭任务池"""
        with self._lifecycle_lock:
            if not self._running:
                return
            self._shutting_down = True
            try:
                self._shutdown(graceful, timeout)
            finally:
                self._shutting_down = False

    def _shutdown(self, graceful: bool, timeout: float) -> None:
        self._started = False
        self._running = False
        info("Shutting down TaskPool...")

        async def shutdown_components():
            # 可选后台组件先停止接收新工作（入站停拉取、注册标记 draining）
            for component in self._components:
                await self._run_component_hook(component, "on_shutdown_begin")

            # 停止接收新任务
            await self._queue_scheduler.disable()

            # 停止终态清理与等待超时扫描循环
            for task_attr in (
                "_cleanup_task", "_waiting_scan_task", "_event_prune_task",
            ):
                scan_task = getattr(self, task_attr)
                if scan_task:
                    scan_task.cancel()
                    try:
                        await scan_task
                    except asyncio.CancelledError:
                        pass
                    setattr(self, task_attr, None)

            # 可选：把未到期的延迟任务立即转入优先队列，避免停机后它们永远停在
            # PENDING（内存模式尤其明显）。默认关闭以保持兼容。
            if self._config.drain_delayed_on_shutdown:
                drained = await self._queue_scheduler.drain_delayed()
                if drained:
                    info(f"Drained {drained} delayed task(s) for immediate execution")

            delayed_pending = await self._queue_scheduler.delayed_size()

            # 等待队列清空：仅单进程语义；多进程 local 模式只排空本进程在途任务
            if graceful and self._config.shutdown_drain_scope == "shared":
                await self._queue_scheduler.wait_until_empty(timeout)

            # 先标记 draining，再停 worker：避免同伴把排空中的在途任务判为孤儿
            for manager in (self._heartbeat_manager, self._node_manager):
                if manager is not None:
                    try:
                        await manager.mark_draining()
                    except Exception as exc:
                        warning(f"Failed to mark node draining: {exc}")

            # 停止核心执行组件（先排空/回灌，再注销节点）
            await self._supervisor.stop()
            await self._worker_pool.stop(graceful, timeout)

            # 停止分布式组件
            if self._reclaimer:
                await self._reclaimer.stop()
            if self._heartbeat_manager:
                await self._heartbeat_manager.stop()
            if self._node_manager:
                await self._node_manager.stop()
            # 关闭死信队列
            if self._dead_letter:
                await self._dead_letter.close()

            await self._executor.shutdown()
            await self._queue_scheduler.stop()

            # 可选后台组件逆序收尾（出站冲刷、注册 stopped、释放连接）
            for component in reversed(self._components):
                await self._run_component_hook(component, "on_stop")

            if self._reporter_manager:
                await self._reporter_manager.stop()

            if self._metrics:
                await self._metrics.stop()

            await self._stop_metrics_subscriptions()

            await self._event_bus.stop()

            # 停止持久化事件拉取；未处理事件保留在存储中，下次启动续读
            if self._event_dispatcher is not None:
                await self._event_dispatcher.stop()

            # 停止写回任务并落库剩余进度（必须在关闭存储连接之前）
            try:
                await self._lifecycle.stop_progress_flusher()
            except Exception as e:
                error(f"Error flushing pending progress: {e}")

            # 关闭存储连接 - 捕获异常避免循环冲突
            repos = [self._task_repo, self._queue_repo]
            if self._checkpoint_repo is not None:
                repos.append(self._checkpoint_repo)
            if self._event_repo is not None:
                repos.append(self._event_repo)
            if self._context_store is not None:
                repos.append(self._context_store)
            for repo in repos:
                try:
                    await repo.close()
                except RuntimeError as e:
                    if "different loop" in str(e):
                        # 忽略循环冲突错误
                        debug(f"Ignored loop conflict when closing {repo}")
                    else:
                        error(f"Error closing repo: {e}")
                except Exception as e:
                    error(f"Error closing repo: {e}")

            with self._counter_lock:
                unenqueued_ids = sorted(self._unenqueued_pending)
            unenqueued_pending = len(unenqueued_ids)

            # 停机摘要：明确告知哪些任务不会被本次停机执行/自动恢复
            if unenqueued_pending:
                sample = ", ".join(unenqueued_ids[:5])
                more = " ..." if unenqueued_pending > 5 else ""
                warning(
                    f"Shutdown summary: {unenqueued_pending} pending task(s) were created "
                    "but never enqueued; restart recovery will not execute them. "
                    f"Call enqueue_task() or delete() before shutdown: {sample}{more}"
                )
            if delayed_pending:
                warning(
                    f"Shutdown summary: {delayed_pending} delayed task(s) were not triggered"
                    + ("; enable drain_delayed_on_shutdown to run them immediately"
                       if not self._config.drain_delayed_on_shutdown else "")
                )

            info("TaskPool shutdown complete")

        # 执行关闭
        loop = self._loop
        try:
            if loop is not None and loop.is_running():
                # 尝试在当前循环中执行
                future = asyncio.run_coroutine_threadsafe(shutdown_components(), loop)
                try:
                    future.result(timeout=timeout + SHUTDOWN_CLEANUP_GRACE)
                except FutureTimeoutError:
                    future.cancel()
                    error(
                        "TaskPool shutdown timed out after "
                        f"{timeout + SHUTDOWN_CLEANUP_GRACE}s; forcing loop stop"
                    )
                except Exception as e:
                    error(f"Failed to stop components: {e}")
            else:
                # 创建临时循环
                asyncio.run(shutdown_components())
        except RuntimeError as e:
            if "different loop" in str(e):
                # 忽略循环冲突，尝试直接执行
                pass
            else:
                error(f"Shutdown error: {e}")

        # 停止并回收事件循环线程，避免线程泄漏以及重启时残留旧循环
        thread = self._loop_thread
        self._loop = None
        self._loop_thread = None
        if loop is not None and loop.is_running():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass
        if (
            thread is not None
            and thread is not threading.current_thread()
            and thread.is_alive()
        ):
            thread.join(timeout=5)

    def __enter__(self):
        """同步上下文管理器入口"""
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """同步上下文管理器出口"""
        self.shutdown()

    # ========== 异步上下文管理器 ==========
    async def __aenter__(self):
        """异步上下文管理器入口"""
        self.start()
        # 等待事件循环启动
        import time
        timeout = 5
        start_time = time.time()
        while self._loop is None and time.time() - start_time < timeout:
            await asyncio.sleep(0.01)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """异步上下文管理器出口"""
        self.shutdown()
        # 等待清理完成
        await asyncio.sleep(0.2)

    # ========== 任务提交 API ==========

    def _check_group(self, group: Optional[str]) -> None:
        """校验分组登记状态：strict 模式报错，否则每个未知分组只告警一次"""
        if not group:
            return
        if group in self._config.group_limits:
            return
        if self._config.group_limit_default is not None:
            return
        if self._config.strict_groups:
            raise UnknownGroupError(group)

        with self._group_warn_lock:
            if group in self._group_warned:
                return
            self._group_warned.add(group)
        warning(
            f"Task group '{group}' has no group_limits entry; "
            "tasks in this group are not rate-limited"
        )

    def submit(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            delay: float = 0,
            ttl: int = 3600,
            parent_task_id: Optional[str] = None,
            resume_from_checkpoint: bool = False,
            group: Optional[str] = None,
            task_type: Optional[str] = None,
            batch_id: Optional[str] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
            tags: Optional[Iterable[str]] = None,
            metadata: Optional[Mapping[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            idempotency_key: Optional[str] = None,
            idempotency_ttl: Optional[int] = None,
            executor_options: Optional[Mapping[str, Any]] = None,
            rate_limit_key: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """提交任务（同步）

        ``resume_from_checkpoint=True`` 时（需显式 ``task_id``），会把该 ID
        遗留的最近 checkpoint 注入 ``data["__checkpoint__"]`` 后入队。

        v1.7 新增 ``task_type`` / ``batch_id`` / ``tags`` / ``metadata``
        （结构化字段）、``max_retries`` / ``retry_delay``（单任务重试覆盖）
        与 ``idempotency_key`` / ``idempotency_ttl``（幂等提交）；v1.14 新增
        ``session_id``（按会话查询与成本聚合）与 ``agent_id`` /
        ``agent_version``（智能体身份元数据，可按字段查询）。
        v1.8 新增 ``executor_options``（执行器透传选项，不透明 JSON）。
        v1.11 新增 ``parent_trigger`` / ``depends_on``：``depends_on=parent_id``
        等价于 ``parent_task_id=parent_id, parent_trigger="success"``，
        父任务成功后子任务才入队执行。
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        result = self._run_coroutine(
            self._dispatcher.dispatch(
                data,
                task_id=task_id,
                priority=priority,
                delay=delay,
                ttl=ttl,
                parent_task_id=parent_task_id,
                resume_from_checkpoint=resume_from_checkpoint,
                group=group,
                task_type=task_type,
                batch_id=batch_id,
                session_id=session_id,
                agent_id=agent_id,
                agent_version=agent_version,
                tags=tags,
                metadata=metadata,
                max_retries=max_retries,
                retry_delay=retry_delay,
                idempotency_key=idempotency_key,
                idempotency_ttl=(
                    self._config.idempotency_ttl
                    if idempotency_ttl is None
                    else idempotency_ttl
                ),
                executor_options=executor_options,
                parent_trigger=parent_trigger,
                depends_on=depends_on,
                retry_policy=retry_policy,
                max_cost=max_cost,
                max_tokens=max_tokens,
            )
        )
        return result.task_id if hasattr(result, 'task_id') else result

    async def submit_async(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            delay: float = 0,
            ttl: int = 3600,
            parent_task_id: Optional[str] = None,
            resume_from_checkpoint: bool = False,
            group: Optional[str] = None,
            task_type: Optional[str] = None,
            batch_id: Optional[str] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
            tags: Optional[Iterable[str]] = None,
            metadata: Optional[Mapping[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            idempotency_key: Optional[str] = None,
            idempotency_ttl: Optional[int] = None,
            executor_options: Optional[Mapping[str, Any]] = None,
            rate_limit_key: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """提交任务（异步）；参数语义同 :meth:`submit`。"""
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        result = await self._dispatcher.dispatch(
            data,
            task_id=task_id,
            priority=priority,
            delay=delay,
            ttl=ttl,
            parent_task_id=parent_task_id,
            resume_from_checkpoint=resume_from_checkpoint,
            group=group,
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id,
            agent_version=agent_version,
            tags=tags,
            metadata=metadata,
            max_retries=max_retries,
            retry_delay=retry_delay,
            idempotency_key=idempotency_key,
            idempotency_ttl=(
                self._config.idempotency_ttl
                if idempotency_ttl is None
                else idempotency_ttl
            ),
            executor_options=executor_options,
            parent_trigger=parent_trigger,
            depends_on=depends_on,
            retry_policy=retry_policy,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )
        return result.task_id if hasattr(result, 'task_id') else result

    def submit_many(
            self,
            tasks: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[str]:
        """批量提交即时任务（同步）

        任务创建与入队各只做一次批量写入（SQLite 单事务 / Redis pipeline），
        避免逐条提交时每条任务 3 次跨事件循环往返。

        Args:
            tasks: 任务数据列表
            priority: 优先级
            ttl: 结果保留期（秒，终态后按完成时间计算）

        Returns:
            实际提交成功的 task_id 列表
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        return self._run_coroutine(
            self._dispatcher.dispatch_many(
                tasks, priority, ttl, group,
                max_cost=max_cost, max_tokens=max_tokens,
                session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
            )
        )

    async def submit_many_async(
            self,
            tasks: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[str]:
        """批量提交即时任务（异步）"""
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        return await self._dispatcher.dispatch_many(
            tasks, priority, ttl, group,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

    _CHAIN_STEP_FIELDS = (
        "data", "priority", "ttl", "max_retries", "retry_delay",
        "retry_policy", "tags", "metadata", "executor_options",
        "max_cost", "max_tokens", "session_id",
        "agent_id", "agent_version",
    )

    def submit_chain(
            self,
            steps: Iterable[Mapping[str, Any]],
            *,
            parent_task_id: Optional[str] = None,
            inject_parent_result: bool = False,
            idempotency_key: Optional[str] = None,
            idempotency_ttl: Optional[int] = None,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            chain_max_cost: Optional[float] = None,
            chain_max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[str]:
        """按顺序提交依赖链（同步）

        首段可选依赖 ``parent_task_id``，后续段依赖前一段；每段独立重试。
        ``inject_parent_result=True`` 时，父结果写入子任务
        ``data["__parent_result__"]``。幂等键只作用于首段；命中时沿已有
        父子链返回 task_id 列表。``chain_max_cost`` / ``chain_max_tokens``
        为整条链创建共享预算作用域的汇总上限，与步骤级 ``max_cost`` /
        ``max_tokens`` 独立生效。
        """
        resolved_group = resolve_group_alias(group, rate_limit_key)
        self._check_group(resolved_group)
        self._ensure_running()
        return self._run_coroutine(
            self.submit_chain_async(
                steps,
                parent_task_id=parent_task_id,
                inject_parent_result=inject_parent_result,
                idempotency_key=idempotency_key,
                idempotency_ttl=idempotency_ttl,
                group=resolved_group,
                max_cost=max_cost,
                max_tokens=max_tokens,
                chain_max_cost=chain_max_cost,
                chain_max_tokens=chain_max_tokens,
                session_id=session_id,
                agent_id=agent_id,
                agent_version=agent_version,
            )
        )

    async def submit_chain_async(
            self,
            steps: Iterable[Mapping[str, Any]],
            *,
            parent_task_id: Optional[str] = None,
            inject_parent_result: bool = False,
            idempotency_key: Optional[str] = None,
            idempotency_ttl: Optional[int] = None,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            chain_max_cost: Optional[float] = None,
            chain_max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[str]:
        """按顺序提交依赖链（异步）；参数语义同 :meth:`submit_chain`。"""
        resolved_group = resolve_group_alias(group, rate_limit_key)
        self._check_group(resolved_group)
        self._ensure_running()
        step_list = list(steps)
        if not step_list:
            return []
        ttl_default = 3600
        normalized: List[Dict[str, Any]] = []
        for index, step in enumerate(step_list):
            if not isinstance(step, Mapping):
                raise InvalidTaskFieldError(
                    f"steps[{index}]", "must be a mapping"
                )
            unknown = [
                key for key in step if key not in self._CHAIN_STEP_FIELDS
            ]
            if unknown:
                raise InvalidTaskFieldError(
                    f"steps[{index}]",
                    f"unsupported keys: {sorted(unknown)}",
                )
            data = step.get("data")
            if not isinstance(data, Mapping):
                raise InvalidTaskFieldError(
                    f"steps[{index}].data", "must be a JSON object"
                )
            # 创建任何任务前统一校验所有步骤字段，避免后续步骤非法导致部分链已落库
            normalize_task_data(data)
            normalize_ttl(step.get("ttl", ttl_default))
            TaskPriority.coerce(step.get("priority", TaskPriority.NORMAL))
            normalize_submission_fields(
                max_retries=step.get("max_retries"),
                retry_delay=step.get("retry_delay"),
                retry_policy=step.get("retry_policy"),
                tags=step.get("tags"),
                metadata=step.get("metadata"),
                executor_options=step.get("executor_options"),
                max_cost=step.get("max_cost", max_cost),
                max_tokens=step.get("max_tokens", max_tokens),
                session_id=step.get("session_id", session_id),
                agent_id=step.get("agent_id", agent_id),
                agent_version=step.get("agent_version", agent_version),
            )
            normalized.append(dict(step))

        idempotency_ttl = (
            self._config.idempotency_ttl
            if idempotency_ttl is None else idempotency_ttl
        )
        chain_scope_id = ""
        chain_scope_cost: Optional[float] = None
        chain_scope_tokens: Optional[int] = None
        if chain_max_cost is not None or chain_max_tokens is not None:
            limits = normalize_budget_fields(
                chain_max_cost,
                chain_max_tokens,
                cost_field="chain_max_cost",
                tokens_field="chain_max_tokens",
            )
            chain_scope_cost = limits["max_cost"]
            chain_scope_tokens = limits["max_tokens"]
            # 幂等命中时 dispatch 返回既有任务，不会持久化新作用域；
            # 幂等记录过期/清理后重新提交必须拥有独立作用域，避免继承旧链用量。
            # 自动作用域 ID 不进入幂等摘要（链级上限仍参与摘要），否则并发
            # 同键提交会因各自生成的作用域 ID 不同而误报幂等冲突。
            chain_scope_id = f"chain:{uuid.uuid4().hex}"

        task_ids: List[str] = []
        previous = parent_task_id
        for index, step in enumerate(normalized):
            data = dict(step["data"])
            if previous is not None and inject_parent_result:
                data[INJECT_PARENT_RESULT_KEY] = True
            kwargs: Dict[str, Any] = {
                "priority": step.get("priority", TaskPriority.NORMAL),
                "ttl": step.get("ttl", ttl_default),
                "max_retries": step.get("max_retries"),
                "retry_delay": step.get("retry_delay"),
                "retry_policy": step.get("retry_policy"),
                "tags": step.get("tags"),
                "metadata": step.get("metadata"),
                "executor_options": step.get("executor_options"),
                "max_cost": step.get("max_cost", max_cost),
                "max_tokens": step.get("max_tokens", max_tokens),
                "budget_scope_id": chain_scope_id or None,
                "budget_scope_max_cost": chain_scope_cost,
                "budget_scope_max_tokens": chain_scope_tokens,
                "session_id": step.get("session_id", session_id),
                "agent_id": step.get("agent_id", agent_id),
                "agent_version": step.get("agent_version", agent_version),
                "group": resolved_group,
            }
            if previous is not None:
                kwargs["depends_on"] = previous
            idempotency_outcome: Optional[Dict[str, bool]] = None
            if index == 0 and idempotency_key is not None:
                kwargs["idempotency_key"] = idempotency_key
                kwargs["idempotency_ttl"] = idempotency_ttl
                idempotency_outcome = {}
                kwargs["idempotency_outcome"] = idempotency_outcome
                if chain_scope_id:
                    kwargs["idempotency_ignore_budget_scope_id"] = True
            task_id = await self._dispatcher.dispatch(data=data, **kwargs)
            task_ids.append(task_id)
            if (
                    index == 0
                    and idempotency_outcome is not None
                    and idempotency_outcome.get("duplicate")
            ):
                return await self._collect_chain(
                    task_id, expected_count=len(normalized)
                )
            previous = task_id
        return task_ids

    async def _collect_chain(
            self,
            first_task_id: str,
            *,
            expected_count: int = 0,
            wait_timeout: float = 2.0,
    ) -> List[str]:
        """沿父索引恢复已创建的链；每个父只跟随最早的依赖子任务。

        并发同键提交时，首段返回时原调用方可能仍在创建后续步骤，命中幂等
        副本的调用方会短暂等待链补齐到请求的步骤数再返回。
        """
        deadline = (
            time.monotonic() + wait_timeout
            if expected_count > 1 else None
        )
        while True:
            task_ids = [first_task_id]
            current = first_task_id
            for _ in range(1000):
                children = await self._task_repo.list_by_parent(
                    current, limit=100
                )
                chain = [
                    child for child in children
                    if child.parent_trigger == "success"
                ]
                if not chain:
                    break
                chain.sort(key=lambda task: task.created_at)
                current = chain[0].task_id
                task_ids.append(current)
            if (
                    deadline is None
                    or len(task_ids) >= expected_count
                    or time.monotonic() >= deadline
            ):
                return task_ids
            await asyncio.sleep(0.01)

    def create_pending_task(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            resume_from_checkpoint: bool = False,
            group: Optional[str] = None,
            task_type: Optional[str] = None,
            batch_id: Optional[str] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
            tags: Optional[Iterable[str]] = None,
            metadata: Optional[Mapping[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            rate_limit_key: Optional[str] = None,
            parent_task_id: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """创建任务记录但**不入队**（同步）

        供外部调度组件（如时间轮）自行决定入队时机：任务先落库为 PENDING，
        到期后再调用 :meth:`enqueue_task` 推进队列。
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        return self._run_coroutine(
            self.create_pending_task_async(
                data, task_id, priority, ttl, resume_from_checkpoint, group,
                task_type=task_type, batch_id=batch_id, session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
                tags=tags,
                metadata=metadata, max_retries=max_retries,
                retry_delay=retry_delay,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger,
                depends_on=depends_on,
                retry_policy=retry_policy,
                max_cost=max_cost,
                max_tokens=max_tokens,
            )
        )

    async def create_pending_task_async(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            resume_from_checkpoint: bool = False,
            group: Optional[str] = None,
            task_type: Optional[str] = None,
            batch_id: Optional[str] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
            tags: Optional[Iterable[str]] = None,
            metadata: Optional[Mapping[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            rate_limit_key: Optional[str] = None,
            parent_task_id: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """创建任务记录但**不入队**（异步）"""
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        data = normalize_task_data(data)
        ttl = normalize_ttl(ttl)
        parent_task_id, parent_trigger = resolve_parent_trigger(
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            depends_on=depends_on,
        )
        await self._dispatcher.resolve_dependency_block(
            parent_task_id, parent_trigger
        )
        fields = normalize_submission_fields(
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id,
            agent_version=agent_version,
            tags=tags,
            metadata=metadata,
            max_retries=max_retries,
            retry_delay=retry_delay,
            retry_policy=retry_policy,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )
        fields = await self._dispatcher.resolve_budget_scope(
            fields, parent_task_id
        )
        task = await self._lifecycle.create_task(
            data=data,
            task_id=task_id,
            priority=priority,
            node_id=self._config.node_id,
            ttl=ttl,
            restore_pending=False,
            group=group,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            **fields,
        )
        if resume_from_checkpoint:
            await self._lifecycle.apply_checkpoint_resume(task)
        self._remember_unenqueued(task.task_id)
        return task.task_id

    def enqueue_task(self, task_id: str) -> bool:
        """将已创建的任务放入队列（同步）

        仅接受 PENDING 任务：等待期间被取消/删除/已完成的任务会被拒绝，
        避免定时组件补入一个不应再执行的任务。
        """
        return self._run_coroutine(self.enqueue_task_async(task_id))

    async def enqueue_task_async(self, task_id: str) -> bool:
        """将已创建的任务放入队列（异步）"""
        task = await self._lifecycle.get_task(task_id)
        if not task or task.status != TaskStatus.PENDING:
            self._forget_unenqueued(task_id)
            return False
        if task.parent_trigger == "success" and not task.restore_pending:
            # 依赖未释放时由父任务终态推进；父已成功则允许手动入队
            try:
                blocked = await self._dispatcher.resolve_dependency_block(
                    task.parent_task_id, task.parent_trigger
                )
            except (ParentTaskNotFoundError, ParentTaskNotSuccessError):
                blocked = True
            if blocked:
                return False
        if self._queue_scheduler.is_disabled:
            return False
        queued = await self._lifecycle.enqueue_pending_task(
            task_id,
            task.priority.value,
            0,
            self._queue_scheduler.max_size,
            self._queue_scheduler.push,
        )
        if queued:
            self._queue_scheduler.notify_tasks_available()
            self._forget_unenqueued(task_id)
        return queued

    def update_priority(
            self, task_id: str, priority: Union[int, TaskPriority]
    ) -> bool:
        """修改 PENDING 任务优先级（同步）

        仅接受用户优先级 ``0–3``（非法值抛 ``InvalidPriorityError``），
        不抢占 ``RUNNING`` 任务，不设置系统保留优先级。先以 CAS 更新任务
        字段，再尝试重排队列（即时/延迟）；队列重排失败不回滚任务字段
        （best-effort）。延后释放的阻塞子任务也只更新字段，释放时按新值入队。
        """
        self._ensure_running()
        return self._run_coroutine(self.update_priority_async(task_id, priority))

    async def update_priority_async(
            self, task_id: str, priority: Union[int, TaskPriority]
    ) -> bool:
        """修改 PENDING 任务优先级（异步）；语义同 :meth:`update_priority`。"""
        priority_enum = TaskPriority.coerce(priority)
        updated = await self._lifecycle.update_task_priority(
            task_id, priority_enum
        )
        if not updated:
            return False
        await self._queue_scheduler.reprioritize(
            task_id, priority_enum.value
        )
        return True

    def submit_batch(
            self,
            tasks: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            partial_on_error: bool = False,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> Union[List[str], BatchSubmitResult]:
        """批量提交任务（同步）

        默认「全有或全无」：任一条任务写入或入队失败都会回滚整批并抛出
        :class:`BatchSubmitError`。传入 ``partial_on_error=True`` 时允许部分
        成功，返回包含 ``succeeded`` / ``failed`` 的
        :class:`BatchSubmitResult`。
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        return self._run_coroutine(
            self.submit_batch_async(
                tasks, priority=priority, ttl=ttl,
                partial_on_error=partial_on_error, group=group,
                max_cost=max_cost, max_tokens=max_tokens,
                session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
            )
        )

    async def submit_batch_async(
            self,
            tasks: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            ttl: int = 3600,
            partial_on_error: bool = False,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> Union[List[str], BatchSubmitResult]:
        """批量提交任务（异步，默认全有或全无）"""
        group = resolve_group_alias(group, rate_limit_key)
        self._check_group(group)
        self._ensure_running()
        return await self._dispatcher.dispatch_batch_atomic(
            tasks, priority=priority, ttl=ttl,
            partial_on_error=partial_on_error, group=group,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

    # ========== 任务等待 API ==========

    def wait_for_result(self, task_id: str, timeout: float = 300) -> Any:
        """等待任务完成并返回结果（同步）"""
        return self._run_coroutine(self._lifecycle.wait_for_task(task_id, timeout))

    async def wait_for_result_async(self, task_id: str, timeout: float = 300) -> Any:
        """等待任务完成并返回结果（异步）"""
        return await self._lifecycle.wait_for_task(task_id, timeout)

    def wait_all(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> List[Optional[Dict[str, Any]]]:
        """等待全部任务结束（同步），返回与输入顺序一致的结果视图列表。

        - 不存在的任务对应位置为 ``None``；重复 ID 在各自位置重复输出
        - 失败/取消的任务不抛异常，按结果视图返回
        - 超过共享截止 ``timeout`` 时抛 :class:`WaitAllTimeoutError`
          （``results`` 为部分结果，未结束位置为 ``None``）
        """
        return self._run_coroutine(self.wait_all_async(task_ids, timeout))

    async def wait_all_async(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> List[Optional[Dict[str, Any]]]:
        """等待全部任务结束（异步）；语义同 :meth:`wait_all`。"""
        return await wait_all_tasks(
            self._lifecycle,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )

    def wait_any(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """等待任一任务结束（同步），返回第一个终态任务的结果视图。

        - 调用时已有多个终态任务：按输入顺序取第一个；并发完成先观察到者返回
        - 不存在的任务忽略；空输入或全部不存在时立即返回 ``None``
        - 超过共享截止 ``timeout`` 仍无终态任务时抛 :class:`WaitAnyTimeoutError`
          （不取消任何任务）
        """
        return self._run_coroutine(self.wait_any_async(task_ids, timeout))

    async def wait_any_async(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """等待任一任务结束（异步）；语义同 :meth:`wait_any`。"""
        return await wait_any_task(
            self._lifecycle,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )

    async def iter_results_async(
            self,
            task_ids: Sequence[str],
            timeout: Optional[float] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """流式等待任务结束，按完成顺序逐条产出结果视图（异步）。

        - 输入去重保序；缺失 ID 忽略；空输入或全部缺失直接结束
        - 调用时已终态的任务按输入顺序先产出，其余按完成顺序产出
        - 失败/取消同样产出结果视图，不抛异常
        - ``timeout`` 为整次迭代共享截止时间，超时抛
          :class:`WaitStreamTimeoutError`（不取消任务）
        - 提前退出 / 关闭生成器时清理全部完成监听器
        """
        stream = _iter_results_async(
            self._lifecycle,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )
        try:
            async for view in stream:
                yield view
        finally:
            await stream.aclose()

    def as_completed(
            self,
            task_ids: Sequence[str],
            timeout: Optional[float] = None,
    ) -> Iterator[Dict[str, Any]]:
        """流式等待任务结束（同步迭代）；语义同 :meth:`iter_results_async`。

        不允许在 TaskPool 事件循环线程（任务执行体）内调用，否则抛
        ``RuntimeError``；任务内请使用 ``iter_results_async``。
        """
        loop = self._loop
        loop_thread = self._loop_thread
        if loop is None or loop.is_closed():
            raise RuntimeError("TaskPool not started. Call start() first.")
        if threading.current_thread() is loop_thread:
            raise RuntimeError(
                "TaskPool sync API cannot be called from inside a task running "
                "on the pool's event loop; use iter_results_async instead."
            )
        return _SyncResultStream(
            self.iter_results_async,
            task_ids,
            timeout,
            loop=loop,
            loop_thread=loop_thread,
        )

    def _wait_cross_process_interval(self) -> Optional[float]:
        """Redis 共享队列可能由其它进程完成任务，等待需保留仓储轮询兜底。"""
        if self._config.storage_type == StorageType.REDIS:
            return WAIT_POLL_INTERVAL
        return None

    # ========== 任务查询 API ==========

    @staticmethod
    def _result_view(task: Task) -> Dict[str, Any]:
        """契约第 7 节结果视图（不含 data / priority / 重试策略等内部字段）"""
        return build_result_view(task)

    def get_status(self, task_id: str) -> Optional[str]:
        """获取任务状态（同步）"""
        task = self._run_coroutine(self._lifecycle.get_task(task_id))
        return task.status.value if task else None

    async def get_status_async(self, task_id: str) -> Optional[str]:
        """获取任务状态（异步）"""
        task = await self._lifecycle.get_task(task_id)
        return task.status.value if task else None

    def get_result(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取任务结果视图（同步），结构见契约第 7 节。"""
        task = self._run_coroutine(self._lifecycle.get_task(task_id))
        if not task:
            return None
        return self._result_view(task)

    async def get_result_async(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取任务结果视图（异步）"""
        task = await self._lifecycle.get_task(task_id)
        if not task:
            return None
        return self._result_view(task)

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取完整任务信息（同步）"""
        task = self._run_coroutine(self._lifecycle.get_task(task_id))
        return task.to_dict() if task else None

    async def get_task_async(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取完整任务信息（异步）"""
        task = await self._lifecycle.get_task(task_id)
        return task.to_dict() if task else None

    def explain_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """解释任务当前状态（同步）

        稳定 schema（``schema_version: 1``）：状态、队列位置、依赖阻塞、
        重试配置与下次延迟、最后错误码与确定性建议；不包含 ``data`` / ``result``。
        任务不存在返回 ``None``。
        """
        return self._run_coroutine(self.explain_task_async(task_id))

    async def explain_task_async(
            self, task_id: str
    ) -> Optional[Dict[str, Any]]:
        """解释任务当前状态（异步）；参数语义同 :meth:`explain_task`。"""
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if task is None:
            return None
        queue_state = await self._queue_scheduler.queue_state(task_id)
        parent_status = None
        if task.parent_task_id:
            parent = await self._lifecycle.get_task(
                task.parent_task_id, refresh=True
            )
            parent_status = parent.status.value if parent is not None else None
        return build_task_explanation(
            task,
            queue_state=queue_state,
            parent_status=parent_status,
            default_max_retries=self._config.max_retries,
            default_retry_delay=self._config.retry_delay,
        )

    def task_exists(self, task_id: str) -> bool:
        """检查任务是否存在（同步）"""
        return self._run_coroutine(self._task_repo.exists(task_id))

    async def task_exists_async(self, task_id: str) -> bool:
        """检查任务是否存在（异步）"""
        return await self._task_repo.exists(task_id)

    def _require_event_repo(self):
        if self._event_repo is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        return self._event_repo

    def list_task_events(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """按任务查询持久化事件（同步）。

        游标语义：``after_sequence`` 只返回序号更大的事件；早于该任务清理
        水位时抛 ``EventCursorExpiredError``，不会静默跳过。
        """
        return self._run_coroutine(self.list_task_events_async(
            task_id, after_sequence, limit, event_types
        ))

    async def list_task_events_async(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        repository = self._require_event_repo()
        return await repository.list_by_task(
            task_id, after_sequence, limit, event_types
        )

    def list_events(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """跨任务查询持久化事件（同步）"""
        return self._run_coroutine(self.list_events_async(
            after_sequence, limit, event_types
        ))

    async def list_events_async(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        repository = self._require_event_repo()
        return await repository.list_after(
            after_sequence, limit, event_types
        )

    def get_event(self, event_id: str):
        """按事件 ID 读取持久化事件（同步）；不存在返回 None"""
        return self._run_coroutine(self.get_event_async(event_id))

    async def get_event_async(self, event_id: str):
        repository = self._require_event_repo()
        return await repository.get(event_id)

    def latest_event_sequence(self) -> int:
        """已分配的最大事件序号（同步）"""
        return self._run_coroutine(self.latest_event_sequence_async())

    async def latest_event_sequence_async(self) -> int:
        repository = self._require_event_repo()
        return await repository.latest_sequence()

    def purge_task_events(self, task_id: str) -> int:
        """删除某任务的全部持久化事件（同步），返回删除条数"""
        return self._run_coroutine(self.purge_task_events_async(task_id))

    async def purge_task_events_async(self, task_id: str) -> int:
        repository = self._require_event_repo()
        return await repository.purge_task(task_id)

    def register_event_consumer(
            self,
            name: str,
            handler,
            start_from: str = "latest",
    ) -> None:
        """注册持久化事件消费者（同步）。

        ``start_from="latest"`` 从注册时刻最新位点开始；``"earliest"`` 从当前
        可见最早事件开始；已存在持久位点时以位点为准。
        """
        self._ensure_running()
        self._run_coroutine(
            self.register_event_consumer_async(name, handler, start_from)
        )

    async def register_event_consumer_async(
            self,
            name: str,
            handler,
            start_from: str = "latest",
    ) -> None:
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._await_on_pool_loop(
            self._event_dispatcher.register(name, handler, start_from)
        )

    def unregister_event_consumer(self, name: str) -> None:
        """注销消费者（同步）；保留持久位点"""
        self._ensure_running()
        self._run_coroutine(self.unregister_event_consumer_async(name))

    async def unregister_event_consumer_async(self, name: str) -> None:
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._await_on_pool_loop(
            self._event_dispatcher.unregister(name)
        )

    def reset_event_consumer(self, name: str, sequence: int) -> None:
        """显式回退/前跳消费者位点（同步）"""
        self._ensure_running()
        self._run_coroutine(self.reset_event_consumer_async(name, sequence))

    async def reset_event_consumer_async(
            self, name: str, sequence: int
    ) -> None:
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._await_on_pool_loop(
            self._event_dispatcher.reset(name, sequence)
        )

    def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ):
        """查询事件死信（同步），按创建时间升序"""
        return self._run_coroutine(self.list_dead_letters_async(
            consumer, limit, offset
        ))

    async def list_dead_letters_async(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ):
        repository = self._require_event_repo()
        return await repository.list_dead_letters(consumer, limit, offset)

    def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回投递队列（同步）；找到并重放返回 True"""
        return bool(self._run_coroutine(
            self.replay_dead_letter_async(event_id, consumer)
        ))

    async def replay_dead_letter_async(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        repository = self._require_event_repo()
        return bool(await repository.replay_dead_letter(event_id, consumer))

    def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除事件死信（同步），返回删除数量"""
        return int(self._run_coroutine(self.purge_dead_letters_async(consumer)))

    async def purge_dead_letters_async(
            self, consumer: Optional[str] = None
    ) -> int:
        repository = self._require_event_repo()
        return int(await repository.purge_dead_letters(consumer))

    async def count_dead_letters_async(
            self, consumer: Optional[str] = None
    ) -> int:
        """统计事件死信数量（异步）。"""
        repository = self._require_event_repo()
        return int(await repository.count_dead_letters(consumer))

    def _require_task_dead_letter(self) -> DeadLetterQueue:
        if self._config.storage_type != StorageType.REDIS:
            raise UnsupportedFeatureError(
                "task dead letters", "requires redis storage"
            )
        if self._dead_letter is None:
            raise UnsupportedFeatureError(
                "task dead letters", "disabled in configuration"
            )
        return self._dead_letter

    @staticmethod
    def _task_dead_letter_view(entry: DeadLetterEntry) -> Dict[str, Any]:
        original = entry.original_task or {}
        return {
            "task_id": entry.task_id,
            "reason": entry.reason.value,
            "failure_count": entry.failure_count,
            "last_error": entry.last_error,
            "created_at": entry.created_at,
            "status": original.get("status"),
            "priority": original.get("priority"),
            "task_type": original.get("task_type") or "",
        }

    @staticmethod
    def _parse_task_dead_letter_reason(
            reason: Optional[str]
    ) -> Optional[DeadLetterReason]:
        if not reason:
            return None
        try:
            return DeadLetterReason(reason)
        except ValueError as exc:
            raise ValueError(f"unknown dead letter reason: {reason}") from exc

    async def list_task_dead_letters_async(
            self,
            limit: int = 100,
            offset: int = 0,
            reason: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """列出任务死信（异步，只读；仅 Redis）。"""
        dead_letter = self._require_task_dead_letter()
        entries = await dead_letter.list(
            limit=limit,
            offset=offset,
            reason=self._parse_task_dead_letter_reason(reason),
        )
        return [self._task_dead_letter_view(entry) for entry in entries]

    async def count_task_dead_letters_async(
            self, reason: Optional[str] = None
    ) -> int:
        """统计任务死信数量（异步，只读；仅 Redis）。"""
        dead_letter = self._require_task_dead_letter()
        if not reason:
            return int(await dead_letter.count())
        entries = await dead_letter.list(
            limit=1000,
            reason=self._parse_task_dead_letter_reason(reason),
        )
        return len(entries)

    async def task_dead_letter_stats_async(self) -> Dict[str, Any]:
        """任务死信原因分布（异步，最多扫描最新 1000 条）。"""
        dead_letter = self._require_task_dead_letter()
        total = int(await dead_letter.count())
        entries = await dead_letter.list(limit=1000)
        counts: Dict[str, int] = {}
        for entry in entries:
            reason = entry.reason.value
            counts[reason] = counts.get(reason, 0) + 1
        return {
            "total": total,
            "by_reason": counts,
            "scanned": len(entries),
            "truncated": total > len(entries),
        }

    def list_tasks(
            self,
            status: Optional[Union[TaskStatus, str]] = None,
            limit: int = 100,
            offset: int = 0,
            *,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """按状态列出任务（同步）

        ``status`` 可传 ``TaskStatus`` 或小写状态名；不传时按状态轮询取样。
        ``session_id``（v1.14）非空时仅返回该会话任务；``agent_id`` /
        ``agent_version`` 非空时按智能体身份过滤。
        ``waiting`` 任务可借此查询（例如 Web UI 展示等待中的任务）。

        Raises:
            ValueError: ``status`` 不是合法状态名
        """
        return self._run_coroutine(
            self.list_tasks_async(
                status, limit, offset, session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
            )
        )

    async def list_tasks_async(
            self,
            status: Optional[Union[TaskStatus, str]] = None,
            limit: int = 100,
            offset: int = 0,
            *,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """按状态列出任务（异步）

        Raises:
            ValueError: ``status`` 不是合法状态名
        """
        if isinstance(status, str):
            status = TaskStatus(status)
        if limit <= 0:
            return []
        if session_id is None and agent_id is None and agent_version is None:
            tasks = await self._lifecycle.list_tasks(status, limit, offset)
        else:
            query = TaskQuery(
                session_id=session_id,
                agent_id=agent_id,
                agent_version=agent_version,
                status=[status] if status is not None else None,
            )
            tasks = await self._lifecycle.query_tasks(
                query, normalize_limit(limit), normalize_offset(offset)
            )
        return [task.to_dict() for task in tasks]

    # ========== 结构化查询 / 清理（v1.7） ==========

    def _validate_query(self, query: TaskQuery) -> TaskQuery:
        query.validate_metadata_keys(self._config.metadata_index_keys)
        return query

    def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """按结构化条件查询任务（同步），结构见契约第 7.2 节。"""
        return self._run_coroutine(self.query_tasks_async(query, limit, offset))

    async def query_tasks_async(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """按结构化条件查询任务（异步）。

        Raises:
            UnsupportedQueryError: ``metadata`` 使用了未登记索引的键
        """
        query = self._validate_query(query)
        tasks = await self._lifecycle.query_tasks(
            query, normalize_limit(limit), normalize_offset(offset)
        )
        return [task.to_dict() for task in tasks]

    def count_tasks(self, query: TaskQuery) -> int:
        """统计匹配任务总数（同步，忽略分页）。"""
        return self._run_coroutine(self.count_tasks_async(query))

    async def count_tasks_async(self, query: TaskQuery) -> int:
        """统计匹配任务总数（异步，忽略分页）。"""
        query = self._validate_query(query)
        return await self._lifecycle.count_tasks(query)

    def purge_tasks(
            self,
            query: TaskQuery,
            max_tasks: int = 1000,
    ) -> Dict[str, int]:
        """按查询删除终态任务（同步），返回统计字典。"""
        return self._run_coroutine(self.purge_tasks_async(query, max_tasks))

    async def purge_tasks_async(
            self,
            query: TaskQuery,
            max_tasks: int = 1000,
    ) -> Dict[str, int]:
        """按查询删除终态任务（异步）。

        只删除 ``success`` / ``failed`` / ``cancelled``；``pending`` /
        ``running`` / ``waiting`` 只计入 ``skipped_non_terminal``。

        Returns:
            ``{matched, deleted, skipped_non_terminal}``
        """
        query = self._validate_query(query)
        return await self._lifecycle.purge_tasks(query, max_tasks)

    # ========== 幂等记录（v1.7） ==========

    def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[Dict[str, Any]]:
        """读取幂等记录（同步）；不存在返回 None。"""
        return self._run_coroutine(
            self.get_idempotency_record_async(idempotency_key)
        )

    async def get_idempotency_record_async(
            self, idempotency_key: str
    ) -> Optional[Dict[str, Any]]:
        record = await self._lifecycle.get_idempotency_record(idempotency_key)
        return record.to_dict() if record else None

    def purge_idempotency_records(self, before: Optional[float] = None) -> int:
        """清理幂等记录（同步）。

        ``before=None`` 时清理已过期记录；否则清理 ``created_at`` 早于
        ``before``（epoch 秒）的记录。
        """
        return self._run_coroutine(self.purge_idempotency_records_async(before))

    async def purge_idempotency_records_async(
            self, before: Optional[float] = None
    ) -> int:
        return await self._lifecycle.purge_idempotency_records(before)

    # ========== 父子任务查询 API ==========

    def get_children(self, task_id: str) -> List[str]:
        """列出指定任务的子任务 ID（同步）

        只按 ``parent_task_id`` 关联查询，顺序为创建时间升序；不做任何
        完成状态汇总（由调用方或编排层决定父任务何时算完成）。
        """
        return list(self._run_coroutine(self.get_children_async(task_id)))

    async def get_children_async(self, task_id: str) -> List[str]:
        """列出指定任务的子任务 ID（异步）"""
        children: List[str] = []
        offset = 0
        while True:
            batch = await self._task_repo.list_by_parent(
                task_id, limit=1000, offset=offset
            )
            children.extend(task.task_id for task in batch)
            if len(batch) < 1000:
                return children
            offset += len(batch)

    def get_parent(self, task_id: str) -> Optional[str]:
        """获取指定任务的父任务 ID（同步）；无父任务或任务不存在返回 None"""
        parent: Optional[str] = self._run_coroutine(
            self.get_parent_async(task_id)
        )
        return parent

    async def get_parent_async(self, task_id: str) -> Optional[str]:
        """获取指定任务的父任务 ID（异步）"""
        task = await self._lifecycle.get_task(task_id)
        return task.parent_task_id if task else None

    # ========== 任务管理 API ==========

    def cancel(self, task_id: str) -> bool:
        """取消任务（同步）"""
        self._ensure_running()
        # 其它节点可能已推进状态：先刷新本实例缓存，避免用陈旧状态做 CAS
        self._run_coroutine(self._lifecycle.get_task(task_id, refresh=True))
        self._forget_unenqueued(task_id)
        self._worker_pool.forget_pending_retry(task_id)
        if self._run_coroutine(self._queue_scheduler.remove(task_id)):
            return self._run_coroutine(self._lifecycle.cancel_task(task_id))
        # 队列中不存在说明任务可能已在执行：先真正中断执行，再标记状态
        if self._run_coroutine(self._worker_pool.cancel_task(task_id)):
            return True
        return self._run_coroutine(self._lifecycle.cancel_task(task_id))

    async def cancel_async(self, task_id: str) -> bool:
        """取消任务（异步）"""
        # 其它节点可能已推进状态：先刷新本实例缓存，避免用陈旧状态做 CAS
        await self._lifecycle.get_task(task_id, refresh=True)
        self._forget_unenqueued(task_id)
        self._worker_pool.forget_pending_retry(task_id)
        if await self._queue_scheduler.remove(task_id):
            return await self._lifecycle.cancel_task(task_id)
        # 队列中不存在说明任务可能已在执行：先真正中断执行，再标记状态
        if await self._worker_pool.cancel_task(task_id):
            return True
        return await self._lifecycle.cancel_task(task_id)

    def pause_task(self, task_id: str) -> bool:
        """暂停单个任务并保留检查点（同步）"""
        self._ensure_running()
        return bool(self._run_coroutine(self.pause_task_async(task_id)))

    async def pause_task_async(self, task_id: str) -> bool:
        """暂停单个任务并保留检查点（异步）"""
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if not task or task.status not in (
            TaskStatus.PENDING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING,
        ):
            return False
        self._forget_unenqueued(task_id)
        self._worker_pool.forget_pending_retry(task_id)
        if await self._queue_scheduler.remove(task_id):
            return await self._lifecycle.pause_task(task_id)
        if await self._worker_pool.pause_task(task_id):
            return True
        return await self._lifecycle.pause_task(task_id)

    def resume_task(self, task_id: str) -> bool:
        """恢复已暂停的任务（同步）"""
        self._ensure_running()
        return bool(self._run_coroutine(self.resume_task_async(task_id)))

    async def resume_task_async(self, task_id: str) -> bool:
        """恢复已暂停的任务并从最近检查点重新执行（异步）"""
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if not task or task.status != TaskStatus.PAUSED:
            return False
        if not await self._lifecycle.resume_paused_task(task_id):
            return False
        queued = await self._queue_scheduler.push_internal(
            task_id,
            SystemPriority.RESUME,
            source=RequeueSource.RESUME,
        )
        if not queued:
            await self._lifecycle.pause_task(task_id)
            return False
        return True

    def delete(self, task_id: str) -> bool:
        """删除任务（同步）"""
        return bool(self._run_coroutine(self.delete_async(task_id)))

    async def delete_async(self, task_id: str) -> bool:
        """删除任务（异步）"""
        self._forget_unenqueued(task_id)
        self._worker_pool.forget_pending_retry(task_id)
        # 失败重试可能仍在延迟队列中；只删任务行会留下幽灵副本，继续占用
        # 容量并在到期后弹出已经不存在的任务。
        await self._queue_scheduler.remove(task_id)
        # 刷新后再修正计数，避免按陈旧状态减错计数器
        task = await self._lifecycle.get_task(task_id, refresh=True)
        deleted = await self._lifecycle.delete_task(task_id)
        if deleted and task is not None:
            # deleted 事件负载保持 null（契约稳定），计数在删除入口本地修正
            with self._counter_lock:
                self._decrement_counter_locked(task.status.value)
        return deleted

    def retry(self, task_id: str, delay: float = 0) -> bool:
        """重试失败的任务（同步）"""
        self._ensure_running()
        return self._run_coroutine(self._dispatcher.redispatch(task_id, delay))

    async def retry_async(self, task_id: str, delay: float = 0) -> bool:
        """重试失败的任务（异步）"""
        return await self._dispatcher.redispatch(task_id, delay)

    # ========== 人工介入 API ==========

    def signal(self, task_id: str, payload: Any = None) -> bool:
        """向等待中的任务发送信号（同步）

        只接受 ``waiting`` 状态，先到先得：成功写入 payload、转 ``pending``、
        重新入队并发布 ``task.signal_received``；重复 signal 或任务已结束
        返回 ``False``，不产生二次副作用。

        Args:
            task_id: 任务ID
            payload: 任意可 JSON 序列化的唤醒数据，原样返回给
                ``wait_for_signal``

        Returns:
            是否成功唤醒并重新入队
        """
        self._ensure_running()
        return bool(self._run_coroutine(self.signal_async(task_id, payload)))

    async def signal_async(self, task_id: str, payload: Any = None) -> bool:
        """向等待中的任务发送信号（异步）"""
        # signal 可能由非执行节点发起：本实例缓存往往仍是任务创建时的
        # PENDING 副本，必须先回查存储，否则会把真实的 waiting 任务误判为
        # 不可唤醒。
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if not task or task.status != TaskStatus.WAITING:
            return False

        if not await self._lifecycle.signal_task(task_id, payload):
            return False

        try:
            queued = await self._queue_scheduler.push_internal(
                task_id,
                SystemPriority.SIGNAL,
                source=RequeueSource.SIGNAL,
            )
        except Exception as exc:
            error(f"Signal for task {task_id} could not be enqueued: {exc}")
            queued = False

        if not queued:
            # 入队失败：回滚到 waiting，调用方可稍后再次 signal
            await self._lifecycle.revert_signal(task_id)
            warning(
                f"Signal for task {task_id} rejected by queue; task stays waiting"
            )
            return False
        return True

    def cleanup_expired_waiting(self) -> int:
        """立即处理已超时的等待任务（同步），返回转为 failed 的数量"""
        self._ensure_running()
        return int(self._run_coroutine(self.cleanup_expired_waiting_async()))

    async def cleanup_expired_waiting_async(self) -> int:
        """立即处理已超时的等待任务（异步）"""
        return await self._lifecycle.fail_expired_waiting()

    # ========== 业务失败 API ==========

    def report_failure(self, task_id: str, reason: str, detail: str = "") -> bool:
        """按业务原因终结任务（同步）

        与执行体内 ``neotask.report_failure()`` 的区别只在于调用位置：本方法从
        外部（编排层、进程执行器的父进程）立即把任务定为 ``FAILED`` 并记录
        ``failure_reason``，**不进入自动重试**。

        仅对 RUNNING 状态生效；仍在排队的 PENDING 任务请先用 ``cancel()``。

        Args:
            task_id: 任务ID
            reason: 业务失败原因标识，如 ``qa_failed``
            detail: 可选补充说明，会拼进任务的 ``error`` 字段

        Returns:
            是否成功终结任务
        """
        self._ensure_running()
        # _run_coroutine 返回 Any，此处按声明收窄，避免公开 API 泄漏 Any
        return bool(self._run_coroutine(
            self._lifecycle.fail_task(
                task_id,
                f"{reason}: {detail}" if detail else reason,
                failure_reason=reason,
            )
        ))

    async def report_failure_async(
            self,
            task_id: str,
            reason: str,
            detail: str = ""
    ) -> bool:
        """按业务原因终结任务（异步）"""
        return await self._lifecycle.fail_task(
            task_id,
            f"{reason}: {detail}" if detail else reason,
            failure_reason=reason,
        )

    # ========== 成本上报与聚合 API ==========

    def report_cost(
            self,
            task_id: str,
            tokens_in: int = 0,
            tokens_out: int = 0,
            api_calls: int = 0,
            estimated_cost: Optional[float] = None,
            currency: Optional[str] = None,
    ) -> bool:
        """累加任务成本并发布 ``task.cost_reported``（同步）

        与执行器内的 ``neotask.report_cost(...)`` 等价，区别只在于调用位置：
        本方法适用于进程执行器的父进程等拿不到 contextvar 的场景。终态任务
        同样接受追加成本（用量数据通常在子任务结束后才汇总）。

        Args:
            task_id: 任务ID
            tokens_in: 输入 token 数
            tokens_out: 输出 token 数
            api_calls: 外部 API 调用次数
            estimated_cost: 本次费用金额
            currency: 币种；同一任务内出现不同币种会标记为 ``MIXED``

        Returns:
            任务存在且写入成功返回 True
        """
        self._ensure_running()
        return bool(self._run_coroutine(
            self.report_cost_async(
                task_id,
                tokens_in=tokens_in,
                tokens_out=tokens_out,
                api_calls=api_calls,
                estimated_cost=estimated_cost,
                currency=currency,
            )
        ))

    async def report_cost_async(
            self,
            task_id: str,
            tokens_in: int = 0,
            tokens_out: int = 0,
            api_calls: int = 0,
            estimated_cost: Optional[float] = None,
            currency: Optional[str] = None,
    ) -> bool:
        """累加任务成本并发布 ``task.cost_reported``（异步）"""
        cost: Dict[str, Any] = {
            "tokens_in": normalize_usage_count(tokens_in, field="tokens_in"),
            "tokens_out": normalize_usage_count(tokens_out, field="tokens_out"),
            "api_calls": normalize_usage_count(api_calls, field="api_calls"),
            "estimated_cost": normalize_cost_amount(estimated_cost) or 0.0,
        }
        if currency:
            cost["currency"] = currency
        return await self._lifecycle.apply_cost(task_id, cost)

    def get_cost_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务成本（同步）

        Args:
            task_ids: 需要聚合的任务列表；为 None 时聚合全部任务
            session_id: v1.14 可选会话过滤；与 ``task_ids`` 同时给出取交集

        Returns:
            ``{task_count, tasks_with_cost, tokens_in, tokens_out, api_calls,
            estimated_cost, currency}``；币种混用时 ``currency`` 为 ``MIXED``。
        """
        summary: Dict[str, Any] = self._run_coroutine(
            self.get_cost_summary_async(task_ids, session_id=session_id)
        )
        return dict(summary)

    async def get_cost_summary_async(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务成本（异步）"""
        summary: Dict[str, Any] = await self._task_repo.cost_summary(
            task_ids, session_id=session_id
        )
        return summary

    # ========== 评估上报与聚合 API（v1.14 Evals） ==========

    def report_evaluation(
            self,
            task_id: str,
            score: float,
            labels: Optional[Iterable[str]] = None,
            evaluator: Optional[str] = "",
    ) -> bool:
        """写入任务评估结果并发布 ``task.evaluation_reported``（同步）

        与 :meth:`report_cost` 对称：适用于进程执行器父进程或外部评估器，
        执行体内可直接 ``await pool.report_evaluation_async(...)``。多次上报
        以最新一次覆盖；终态任务同样接受上报；不参与调度/重试/预算判定。

        Args:
            task_id: 任务ID
            score: 有限数字分数（不解释范围）
            labels: 标签序列（≤16 个、单个 ≤64 字符，去重保留首次顺序）
            evaluator: 评估器标识（≤128 字符，可为空串）

        Returns:
            任务存在且写入成功返回 True
        """
        self._ensure_running()
        return bool(self._run_coroutine(
            self.report_evaluation_async(
                task_id, score, labels=labels, evaluator=evaluator
            )
        ))

    async def report_evaluation_async(
            self,
            task_id: str,
            score: float,
            labels: Optional[Iterable[str]] = None,
            evaluator: Optional[str] = "",
    ) -> bool:
        """写入任务评估结果并发布 ``task.evaluation_reported``（异步）"""
        evaluation = normalize_evaluation(
            score, labels=labels, evaluator=evaluator
        )
        return await self._lifecycle.apply_evaluation(task_id, evaluation)

    def get_evaluation_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务评估结果（同步）

        Args:
            task_ids: 需要聚合的任务列表；为 None 时聚合全部任务
            session_id: v1.14 可选会话过滤；与 ``task_ids`` 同时给出取交集

        Returns:
            ``{task_count, evaluated_count, average_score, min_score, max_score,
            label_counts, evaluator_counts}``；无评估任务时分数为 None。
        """
        summary = self._run_coroutine(
            self.get_evaluation_summary_async(task_ids, session_id=session_id)
        )
        return dict(summary)

    async def get_evaluation_summary_async(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务评估结果（异步）"""
        summary: Dict[str, Any] = await self._task_repo.evaluation_summary(
            task_ids, session_id=session_id
        )
        return summary

    # ========== Checkpoint API ==========

    def save_checkpoint(self, task_id: str, state: Dict[str, Any]) -> int:
        """显式保存任务的中间状态（同步）

        适用于进程执行器的父进程等拿不到 contextvar 的场景；执行器内部请使用
        ``neotask.save_checkpoint(state)``。返回新版本号，任务不存在或
        checkpoint 未启用时返回 0。
        """
        self._ensure_running()
        version: int = self._run_coroutine(
            self.save_checkpoint_async(task_id, state)
        )
        return version

    async def save_checkpoint_async(
            self, task_id: str, state: Dict[str, Any]
    ) -> int:
        """显式保存任务的中间状态（异步）"""
        return await self._lifecycle.save_checkpoint(task_id, state)

    def load_checkpoint(
            self,
            task_id: str,
            version: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取任务 checkpoint（同步）；``version`` 为 None 时读取最新版"""
        self._ensure_running()
        checkpoint: Optional[Dict[str, Any]] = self._run_coroutine(
            self.load_checkpoint_async(task_id, version)
        )
        return checkpoint

    async def load_checkpoint_async(
            self,
            task_id: str,
            version: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取任务 checkpoint（异步）；``version`` 为 None 时读取最新版"""
        return await self._lifecycle.load_checkpoint(task_id, version)

    def list_checkpoints(self, task_id: str) -> List[Dict[str, Any]]:
        """列出任务 checkpoint 历史摘要（同步，按版本号升序）"""
        self._ensure_running()
        checkpoints: List[Dict[str, Any]] = self._run_coroutine(
            self.list_checkpoints_async(task_id)
        )
        return checkpoints

    async def list_checkpoints_async(
            self, task_id: str
    ) -> List[Dict[str, Any]]:
        """列出任务 checkpoint 历史摘要（异步，按版本号升序）"""
        return await self._lifecycle.list_checkpoints(task_id)

    def rollback_checkpoint(
            self,
            task_id: str,
            version: Optional[int] = None,
            reason: Optional[str] = None,
            delay: float = 0,
    ) -> bool:
        """回退终态任务到指定 checkpoint 版本并重新入队（同步）

        目标版本（None 为最新）成为新的最新 checkpoint；高版本被截断，
        状态注入 ``task.data["__checkpoint__"]``，回退原因记录在
        ``task.data["__checkpoint_rollback__"]``。
        """
        self._ensure_running()
        return bool(
            self._run_coroutine(
                self.rollback_checkpoint_async(task_id, version, reason, delay)
            )
        )

    async def rollback_checkpoint_async(
            self,
            task_id: str,
            version: Optional[int] = None,
            reason: Optional[str] = None,
            delay: float = 0,
    ) -> bool:
        """回退终态任务到指定 checkpoint 版本并重新入队（异步）"""
        return await self._dispatcher.redispatch(
            task_id,
            delay,
            checkpoint_version=version,
            rollback_reason="" if reason is None else reason,
        )

    # ========== Blackboard（本地上下文）API ==========

    def _require_context_store(self) -> BlackboardStore:
        if self._context_store is None:
            raise UnsupportedFeatureError(
                "blackboard", str(self._config.storage_type)
            )
        return self._context_store

    def context_set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> None:
        """写入共享上下文（同步）

        Args:
            key: 上下文键
            value: 值（Memory 支持任意可深拷贝值，SQLite/Redis 要求 JSON 可序列化）
            ttl: 过期时间（秒）；None 表示不过期
            scope: 命名空间（如 ``task:123`` / ``group:g1`` / ``session:s1``）；
                None 表示默认全局命名空间

        Raises:
            RuntimeError: 在任务池事件循环线程内调用非 Memory 后端的同步 API，
                或任务池正在关闭 / 启动失败
        """
        store = self._require_context_store()
        if store.supports_sync:
            cast(Any, store).set_sync(key, value, ttl, scope=scope)
            return
        self._ensure_running()
        self._run_coroutine(store.set(key, value, ttl, scope=scope))

    async def context_set_async(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> None:
        """写入共享上下文（异步）"""
        await self._require_context_store().set(key, value, ttl, scope=scope)

    def context_get(
            self, key: str, *, scope: Optional[str] = None
    ) -> Optional[Any]:
        """读取共享上下文（同步）"""
        store = self._require_context_store()
        if store.supports_sync:
            return cast(Any, store).get_sync(key, scope=scope)
        self._ensure_running()
        return self._run_coroutine(store.get(key, scope=scope))

    async def context_get_async(
            self, key: str, *, scope: Optional[str] = None
    ) -> Optional[Any]:
        """读取共享上下文（异步）"""
        return await self._require_context_store().get(key, scope=scope)

    def context_delete(
            self, key: str, *, scope: Optional[str] = None
    ) -> bool:
        """删除共享上下文（同步）"""
        store = self._require_context_store()
        if store.supports_sync:
            return cast(bool, cast(Any, store).delete_sync(key, scope=scope))
        self._ensure_running()
        return cast(bool, self._run_coroutine(store.delete(key, scope=scope)))

    async def context_delete_async(
            self, key: str, *, scope: Optional[str] = None
    ) -> bool:
        """删除共享上下文（异步）"""
        return await self._require_context_store().delete(key, scope=scope)

    # ========== 终态清理 API ==========

    @staticmethod
    def _coerce_before(before: Union[datetime, float, str, None]) -> Optional[float]:
        if before is None:
            return None
        if isinstance(before, datetime):
            value = before
        elif isinstance(before, (int, float)) and not isinstance(before, bool):
            return float(before)
        elif isinstance(before, str):
            text = before.strip()
            try:
                value = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError(
                    "before must be a datetime, epoch seconds, or ISO 8601 string"
                ) from exc
        else:
            raise ValueError(
                "before must be a datetime, epoch seconds, or ISO 8601 string"
            )
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()

    @staticmethod
    def _normalize_terminal_statuses(
            statuses: Optional[Iterable[Union[TaskStatus, str]]],
    ) -> Optional[tuple]:
        if statuses is None:
            return None
        selected = []
        for raw in statuses:
            status = TaskStatus.from_value(raw)
            if not status.is_terminal():
                raise ValueError(f"status must be terminal, got: {raw!r}")
            if status not in selected:
                selected.append(status)
        if not selected:
            raise ValueError("statuses cannot be empty")
        return tuple(selected)

    def purge_completed(
            self,
            before: Union[datetime, float, str, None] = None,
            statuses: Optional[Iterable[Union[TaskStatus, str]]] = None,
    ) -> int:
        """立即清理终态任务（同步）

        ``before=None`` 时按任务 ttl / 全局限流清理；提供 ``before`` 时删除
        完成时间（或创建时间）早于该时刻的终态任务。``statuses`` 可限定
        ``success/failed/cancelled`` 子集。
        """
        self._ensure_running()
        return self._run_coroutine(
            self.purge_completed_async(before, statuses)
        )

    async def purge_completed_async(
            self,
            before: Union[datetime, float, str, None] = None,
            statuses: Optional[Iterable[Union[TaskStatus, str]]] = None,
    ) -> int:
        """立即清理终态任务（异步）。语义同 :meth:`purge_completed`。"""
        self._ensure_running()
        before_timestamp = self._coerce_before(before)
        selected = self._normalize_terminal_statuses(statuses)
        if before_timestamp is None:
            retention = self._config.terminal_retention_seconds or None
            return await self._lifecycle.cleanup_terminal(retention, selected)
        return await self._lifecycle.purge_terminal_before(
            before_timestamp, selected
        )

    def cleanup_terminal_tasks(self) -> int:
        """立即清理已过保留期的终态任务（同步）

        返回清理数量。保留时长取 ``terminal_retention_seconds``，为 0 时
        按任务自身 ttl。
        """
        self._ensure_running()
        return self._run_coroutine(self.cleanup_terminal_tasks_async())

    async def cleanup_terminal_tasks_async(self) -> int:
        """立即清理已过保留期的终态任务（异步）"""
        self._ensure_running()
        retention = self._config.terminal_retention_seconds or None
        return await self._lifecycle.cleanup_terminal(retention)

    async def _terminal_cleanup_loop(self) -> None:
        """周期清理终态任务"""
        interval = self._config.terminal_cleanup_interval
        if interval <= 0:
            return
        while True:
            try:
                await asyncio.sleep(interval)
                await self._lifecycle.cleanup_terminal(
                    self._config.terminal_retention_seconds or None
                )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Terminal task cleanup failed: {e}")

    async def _event_prune_loop(self) -> None:
        """按保留策略周期清理持久化事件与过期死信"""
        interval = self._config.event_store.prune_interval
        if self._event_repo is None or interval <= 0:
            return
        while True:
            try:
                await asyncio.sleep(interval)
                self._event_pruned_total += await self._event_repo.prune()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Durable event prune failed: {e}")

    async def _waiting_timeout_loop(self) -> None:
        """周期把等待超时的任务转为 failed"""
        interval = self._config.waiting_scan_interval
        while True:
            try:
                await asyncio.sleep(interval)
                failed = await self._lifecycle.fail_expired_waiting()
                if failed:
                    info(f"{failed} waiting task(s) timed out")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Waiting timeout scan failed: {e}")

    # ========== 统计信息 API ==========

    def _counter_snapshot(self) -> Dict[str, int]:
        with self._counter_lock:
            return {
                "pending_count": self._pending_count,
                "running_count": self._running_count,
                "waiting_count": self._waiting_count,
                "paused_count": self._paused_count,
                "completed_count": self._completed_count,
                "failed_count": self._failed_count,
            }

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息（同步）"""
        stats = self._run_coroutine(self._lifecycle.get_task_stats())
        queue_size = self._run_coroutine(self._queue_scheduler.size())

        result = {
            "queue_size": queue_size,
            "total": stats.total,
            "pending": stats.pending,
            "running": stats.running,
            "waiting": stats.waiting,
            "paused": stats.paused,
            "completed": stats.completed,
            "failed": stats.failed,
            "cancelled": stats.cancelled,
            "success_rate": stats.success_rate if stats.total > 0 else 1.0,
            "node_id": self._config.node_id,
            "group_running": self._worker_pool.get_group_running(),
            **self._counter_snapshot(),
        }

        if self._metrics:
            result["metrics"] = self._metrics.get_full_summary()

        # 添加回收器统计
        if self._reclaimer:
            result["reclaimer"] = self._reclaimer.get_stats()

        # 添加预取器统计
        if self._worker_pool.is_prefetch_enabled():
            result["prefetcher"] = self._run_coroutine(
                self._worker_pool.get_prefetcher_stats()
            )

        return result

    async def get_stats_async(self) -> Dict[str, Any]:
        """获取统计信息（异步）"""
        stats = await self._lifecycle.get_task_stats()
        queue_size = await self._queue_scheduler.size()

        result = {
            "queue_size": queue_size,
            "total": stats.total,
            "pending": stats.pending,
            "running": stats.running,
            "waiting": stats.waiting,
            "paused": stats.paused,
            "completed": stats.completed,
            "failed": stats.failed,
            "cancelled": stats.cancelled,
            "success_rate": stats.success_rate if stats.total > 0 else 1.0,
            "node_id": self._config.node_id,
            "group_running": self._worker_pool.get_group_running(),
            **self._counter_snapshot(),
        }

        if self._metrics:
            result["metrics"] = await self._metrics.get_full_summary_async()

        if self._reclaimer:
            result["reclaimer"] = self._reclaimer.get_stats()

        if self._worker_pool.is_prefetch_enabled():
            result["prefetcher"] = await self._worker_pool.get_prefetcher_stats()

        return result

    # ========== 轻量监控 API ==========

    def get_metrics(self) -> Dict[str, Any]:
        """获取轻量监控快照（同步）

        与 ``get_stats`` 的区别：只读取计数与聚合查询，不加载任务实体，适合
        探针/上报循环高频调用。任何一项底层查询失败都退化为 ``None``/空值，
        不会让监控拖垮任务执行。
        """
        result: Dict[str, Any] = self._run_coroutine(self.get_metrics_async())
        return result

    async def _event_metrics_snapshot(self) -> Dict[str, Any]:
        """持久化事件监控快照：序号水位、消费者位点与 lag、清理/投递计数。

        单个字段读取失败时保留 None 或已有计数，不影响整体监控快照。
        """
        repository = self._event_repo
        if repository is None:
            return {"enabled": False}

        snapshot: Dict[str, Any] = {
            "enabled": True,
            "latest_sequence": None,
            "oldest_sequence": None,
            "pruned_total": self._event_pruned_total,
            "dead_letter_count": None,
            "consumers": {},
            "consumer_lag": {},
            "delivery": {"delivered": 0, "retried": 0, "dead_lettered": 0},
        }
        latest: Optional[int] = None
        try:
            latest = await repository.latest_sequence()
            snapshot["latest_sequence"] = latest
            snapshot["oldest_sequence"] = await repository.oldest_sequence()
        except Exception as e:
            debug(f"Metrics: event sequences unavailable: {e}")
        try:
            snapshot["dead_letter_count"] = await repository.count_dead_letters()
        except Exception as e:
            debug(f"Metrics: event dead letter count unavailable: {e}")
        dispatcher = self._event_dispatcher
        if dispatcher is not None:
            consumers = dispatcher.consumers
            snapshot["consumers"] = dict(consumers)
            snapshot["delivery"] = dispatcher.stats
            if latest is not None:
                snapshot["consumer_lag"] = {
                    name: max(0, latest - offset)
                    for name, offset in consumers.items()
                }
        return snapshot

    async def get_metrics_async(self) -> Dict[str, Any]:
        """获取轻量监控快照（异步）"""
        counters = self._counter_snapshot()
        with self._counter_lock:
            cancelled_count = self._cancelled_count

        queue_depth: Dict[Any, int] = {}
        try:
            queue_depth = await self._queue_scheduler.count_by_priority()
        except Exception as e:
            debug(f"Metrics: queue depth unavailable: {e}")

        oldest_age: Optional[float] = None
        try:
            oldest = await self._task_repo.oldest_pending_created_at()
            if oldest is not None:
                oldest_age = round(max(0.0, time.time() - oldest.timestamp()), 3)
        except Exception as e:
            debug(f"Metrics: oldest pending task unavailable: {e}")

        checkpoint_count: Optional[int] = 0
        if self._checkpoint_repo is not None:
            try:
                checkpoint_count = await self._checkpoint_repo.count()
            except Exception as e:
                checkpoint_count = None
                debug(f"Metrics: checkpoint count unavailable: {e}")

        storage_healthy: Optional[bool] = None
        if self._health_checker is not None:
            checks = self._health_checker.get_summary().get("checks", {})
            storage_check = checks.get("storage")
            if storage_check is not None:
                storage_healthy = storage_check.get("status") == "healthy"

        storage_type = self._config.storage_type
        context_key_count: Optional[int] = None
        if self._context_store is not None:
            try:
                context_key_count = await self._context_store.count()
            except Exception as e:
                debug(f"Metrics: context store count unavailable: {e}")

        return {
            "timestamp": datetime.now().isoformat(),
            "node_id": self._config.node_id,
            "pending": counters["pending_count"],
            "running": counters["running_count"],
            "waiting": counters["waiting_count"],
            "paused": counters["paused_count"],
            "completed": counters["completed_count"],
            "failed": counters["failed_count"],
            "cancelled": cancelled_count,
            "unenqueued_pending": self._unenqueued_count(),
            "worker_concurrency": self._config.worker_concurrency,
            "active_workers": self._worker_pool.active_count(),
            "queue_depth_by_priority": queue_depth,
            "retry_queue_size": self._worker_pool.pending_retry_count(),
            "oldest_pending_age_seconds": oldest_age,
            "storage_backend": (
                storage_type.value
                if hasattr(storage_type, "value") else str(storage_type)
            ),
            "storage_healthy": storage_healthy,
            "checkpoint_count": checkpoint_count,
            "context_key_count": context_key_count,
            "group_running": self._worker_pool.get_group_running(),
            "group_deferrals": self._worker_pool.get_group_deferrals(),
            "group_deferrals_total": self._worker_pool.group_deferrals_total(),
            "lock_metrics": self._lock_metrics_snapshot(),
            "internal_requeues": self._queue_scheduler.internal_requeues_snapshot(),
            "event_store": await self._event_metrics_snapshot(),
        }

    def snapshot(self) -> Dict[str, Any]:
        """面向展示的稳定运行时快照（同步）。

        只返回聚合计数，不加载任务实体；底层复用 ``get_metrics``。
        """
        self._ensure_running()
        return self._run_coroutine(self.snapshot_async())

    async def snapshot_async(self) -> Dict[str, Any]:
        """面向展示的稳定运行时快照（异步）。"""
        self._ensure_running()
        metrics = await self.get_metrics_async()
        total_workers = int(metrics.get("worker_concurrency") or 0)
        active_workers = int(metrics.get("active_workers") or 0)
        utilization = (
            active_workers / total_workers if total_workers > 0 else 0.0
        )
        return {
            "schema_version": 1,
            "node_id": metrics.get("node_id"),
            "generated_at": metrics.get("timestamp"),
            "storage": metrics.get("storage_backend"),
            "pending": int(metrics.get("pending") or 0),
            "running": int(metrics.get("running") or 0),
            "waiting": int(metrics.get("waiting") or 0),
            "failed": int(metrics.get("failed") or 0),
            "queue_by_priority": dict(
                metrics.get("queue_depth_by_priority") or {}
            ),
            "workers": {
                "active": active_workers,
                "total": total_workers,
                "utilization": round(utilization, 4),
            },
            "retry_queue": int(metrics.get("retry_queue_size") or 0),
            "oldest_pending_age_seconds": metrics.get(
                "oldest_pending_age_seconds"
            ),
            "health": {
                "storage": metrics.get("storage_healthy"),
            },
        }

    async def _heartbeat_summary_async(self) -> Dict[str, Any]:
        """心跳摘要：只取本地轻量计数，避免拖慢心跳。"""
        counters = self._counter_snapshot()
        prefetched = 0
        if self._worker_pool.is_prefetch_enabled():
            try:
                stats = await self._worker_pool.get_prefetcher_stats()
                if stats:
                    prefetched = int(stats.get("local_queue_size", 0) or 0)
            except Exception as exc:
                debug(f"Heartbeat summary prefetch stats unavailable: {exc}")

        storage_type = self._config.storage_type
        from neotask import __version__ as version

        return {
            "workers": self._worker_pool.active_count(),
            "worker_concurrency": self._config.worker_concurrency,
            "running": counters["running_count"],
            "waiting": counters["waiting_count"],
            "failed": counters["failed_count"],
            "retry_queue": self._worker_pool.pending_retry_count(),
            "prefetched": prefetched,
            "storage": (
                storage_type.value
                if hasattr(storage_type, "value") else str(storage_type)
            ),
            "version": version,
        }

    def _lock_metrics_snapshot(self) -> Dict[str, Any]:
        """锁可靠性计数快照（续期失败、重取、丢失、过期 fence 丢弃）。"""
        metrics = getattr(self._lock_manager, "metrics", None)
        if metrics is None:
            return {}
        return metrics.snapshot()

    def on_metrics(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float = 1.0,
    ) -> MetricsSubscription:
        """订阅周期监控快照（同步）

        Args:
            handler: 接收快照字典的回调，支持普通函数或协程函数
            interval: 推送间隔（秒），必须大于 0

        Returns:
            ``MetricsSubscription``，调用 ``cancel()`` 停止推送

        推送循环运行在任务池的循环线程：首次推送立即执行，之后按 ``interval``
        周期执行。handler 抛出的异常只记录告警，不会中断订阅或影响任务执行。
        """
        self._ensure_running()
        subscription: MetricsSubscription = self._run_coroutine(
            self._start_metrics_subscription(handler, interval)
        )
        return subscription

    async def on_metrics_async(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float = 1.0,
    ) -> MetricsSubscription:
        """订阅周期监控快照（异步；需在任务池运行时调用）"""
        if not self._running:
            raise RuntimeError("TaskPool not started. Call start() first.")
        return await self._start_metrics_subscription(handler, interval)

    async def _start_metrics_subscription(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float,
    ) -> MetricsSubscription:
        if not callable(handler):
            raise TypeError("handler must be callable")
        if interval <= 0:
            raise ValueError("interval must be greater than 0")

        loop = asyncio.get_running_loop()
        task = asyncio.create_task(self._metrics_push_loop(handler, interval))
        subscription = MetricsSubscription(task, loop)
        self._metrics_subscriptions.add(subscription)
        task.add_done_callback(
            lambda _task: self._metrics_subscriptions.discard(subscription)
        )
        return subscription

    async def _metrics_push_loop(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float,
    ) -> None:
        while True:
            try:
                snapshot = await self.get_metrics_async()
                result = handler(snapshot)
                if inspect.isawaitable(result):
                    await result
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Metrics handler failed: {e}")
            await asyncio.sleep(interval)

    async def _stop_metrics_subscriptions(self) -> None:
        """取消全部监控订阅（停机时调用，运行在循环线程）

        订阅可能绑定在其他线程的循环上（``on_metrics_async`` 在外部循环创建），
        对它们只能通过线程安全的 ``MetricsSubscription.cancel()``；绑定在当前
        循环上的任务则直接取消并等待结束，避免停机后残留 pending 任务告警。
        """
        current_loop = asyncio.get_running_loop()
        local_tasks: List[asyncio.Task] = []
        for subscription in list(self._metrics_subscriptions):
            if subscription._loop is current_loop:
                local_tasks.append(subscription._task)
            else:
                subscription.cancel()

        for task in local_tasks:
            if not task.done():
                task.cancel()
        for task in local_tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                debug(f"Metrics subscription ended with error: {e}")
        self._metrics_subscriptions.clear()

    def get_worker_stats(self) -> Dict[int, Any]:
        """获取Worker统计信息"""
        return self._worker_pool.get_stats()

    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态（同步）

        结果超过 ``HEALTH_CHECK_TTL`` 未刷新时先执行一次检查，否则直接复用缓存。
        """
        if self._health_checker and self._loop is not None and self._loop.is_running():
            try:
                self._run_coroutine(self._refresh_health_if_stale())
            except Exception as e:
                error(f"Health check failed: {e}")

        return self._collect_health()

    async def get_health_status_async(self) -> Dict[str, Any]:
        """获取健康状态（异步）"""
        if self._health_checker:
            try:
                await self._refresh_health_if_stale()
            except Exception as e:
                error(f"Health check failed: {e}")

        return self._collect_health()

    def get_diagnostics(self, recent_error_limit: int = 10) -> Dict[str, Any]:
        """获取诊断信息包（同步）"""
        return self._run_coroutine(
            self.get_diagnostics_async(recent_error_limit)
        )

    async def get_diagnostics_async(
            self, recent_error_limit: int = 10
    ) -> Dict[str, Any]:
        """获取诊断信息包：版本、配置白名单、指标、健康与近期错误。"""
        from neotask.monitor.diagnostics import (
            build_diagnostics,
            redact_url,
            summarize_task_error,
        )

        limit = max(0, int(recent_error_limit))
        metrics = await self.get_metrics_async()
        health = await self.get_health_status_async()
        recent = await self._recent_failed_tasks(limit)
        return build_diagnostics(
            node_id=self._config.node_id,
            config=self._diagnostic_config(redact_url),
            metrics=metrics,
            health=health,
            recent_errors=[summarize_task_error(task) for task in recent],
        )

    def _diagnostic_config(self, redact_url) -> Dict[str, Any]:
        """只导出运维相关的配置白名单，不导出任意 metadata/secret。"""
        storage_type = self._config.storage_type
        return {
            "storage_backend": (
                storage_type.value
                if hasattr(storage_type, "value") else str(storage_type)
            ),
            "sqlite_path": self._config.sqlite_path,
            "redis_url": redact_url(self._config.redis_url),
            "worker_concurrency": self._config.worker_concurrency,
            "max_retries": self._config.max_retries,
            "retry_delay": self._config.retry_delay,
            "task_timeout": self._config.task_timeout,
            "enable_prefetch": self._config.enable_prefetch,
            "enable_checkpoint": self._config.enable_checkpoint,
            "enable_heartbeat": self._config.enable_heartbeat,
            "heartbeat_interval": self._config.heartbeat_interval,
            "heartbeat_timeout": self._config.heartbeat_timeout,
            "enable_reclaimer": self._config.enable_reclaimer,
            "reclaimer_interval": self._config.reclaimer_interval,
            "lock_type": self._config.lock_type,
            "lock_timeout": self._config.lock_timeout,
            "event_store_enabled": self._config.event_store.enabled,
        }

    async def _recent_failed_tasks(self, limit: int) -> list:
        if limit <= 0:
            return []
        try:
            tasks = await self._task_repo.list_by_status(
                TaskStatus.FAILED, limit=max(limit * 4, limit)
            )
        except Exception as exc:
            debug(f"Diagnostics: recent errors unavailable: {exc}")
            return []
        tasks.sort(
            key=lambda task: task.completed_at or task.created_at,
            reverse=True,
        )
        return tasks[:limit]

    async def _refresh_health_if_stale(self) -> None:
        """检查结果过期（或从未执行）时重新执行一次检查"""
        last = self._health_checker.last_check
        if last is not None and (datetime.now() - last).total_seconds() < HEALTH_CHECK_TTL:
            return
        await self._health_checker.check()

    def _collect_health(self) -> Dict[str, Any]:
        """汇总健康状态（不触发检查）"""
        health = {"status": "healthy", "node_id": self._config.node_id}

        if self._health_checker:
            health.update(self._health_checker.get_summary())

        if self._node_manager:
            try:
                active_nodes = self._run_coroutine(self._node_manager.get_active_nodes())
                health["active_nodes"] = len(active_nodes)
            except Exception:
                health["active_nodes"] = 0

        if self._heartbeat_manager:
            health["heartbeat"] = self._heartbeat_manager.get_stats()

        if self._reclaimer:
            health["reclaimer"] = self._reclaimer.get_stats()

        return health

    # ========== 队列管理 API ==========

    def get_queue_size(self) -> int:
        """获取队列大小（同步）"""
        return self._run_coroutine(self._queue_scheduler.size())

    async def get_queue_size_async(self) -> int:
        """获取队列大小（异步）"""
        return await self._queue_scheduler.size()

    def pause(self) -> None:
        """暂停处理新任务（同步）"""
        self._run_coroutine(self._queue_scheduler.pause())

    async def pause_async(self) -> None:
        """暂停处理新任务（异步）"""
        await self._queue_scheduler.pause()

    def resume(self) -> None:
        """恢复处理新任务（同步）"""
        self._run_coroutine(self._queue_scheduler.resume())

    async def resume_async(self) -> None:
        """恢复处理新任务（异步）"""
        await self._queue_scheduler.resume()

    def clear_queue(self) -> None:
        """清空队列（同步）"""
        self._run_coroutine(self._queue_scheduler.clear())

    async def clear_queue_async(self) -> None:
        """清空队列（异步）"""
        await self._queue_scheduler.clear()

    # ========== 锁管理 API ==========

    def acquire_lock(self, task_id: str, ttl: int = 30) -> bool:
        """获取任务锁（同步）"""
        lock_key = f"task:{task_id}"
        return self._run_coroutine(self._lock_manager.acquire(lock_key, ttl))

    async def acquire_lock_async(self, task_id: str, ttl: int = 30) -> bool:
        """获取任务锁（异步）"""
        lock_key = f"task:{task_id}"
        return await self._lock_manager.acquire(lock_key, ttl)

    def release_lock(self, task_id: str) -> bool:
        """释放任务锁（同步）"""
        lock_key = f"task:{task_id}"
        return self._run_coroutine(self._lock_manager.release(lock_key))

    async def release_lock_async(self, task_id: str) -> bool:
        """释放任务锁（异步）"""
        lock_key = f"task:{task_id}"
        return await self._lock_manager.release(lock_key)

    # ========== 节点管理 API（去中心化）==========

    def get_active_nodes(self) -> List[Dict[str, Any]]:
        """获取活跃节点列表"""
        if self._node_manager:
            nodes = self._run_coroutine(self._node_manager.get_active_nodes())
            return [{"node_id": n.node_id, "hostname": n.hostname, "pid": n.pid} for n in nodes]
        return []

    async def get_active_nodes_async(self) -> List[Dict[str, Any]]:
        """获取活跃节点列表（异步）"""
        if self._node_manager:
            nodes = await self._node_manager.get_active_nodes()
            return [{"node_id": n.node_id, "hostname": n.hostname, "pid": n.pid} for n in nodes]
        return []

    def is_leader(self) -> bool:
        """检查当前节点是否为领导者（去中心化架构中始终返回 False）"""
        # 去中心化架构无主节点
        return False

    # ========== 事件回调 API ==========

    @property
    def event_bus(self) -> EventBus:
        """事件总线（只读），可订阅自定义事件或通过 get_stats() 读取背压统计"""
        return self._event_bus

    def on_created(self, handler: Callable) -> None:
        """注册任务创建回调"""
        self._event_bus.subscribe(EventType.CREATED, handler)

    def on_started(self, handler: Callable) -> None:
        """注册任务开始回调"""
        self._event_bus.subscribe(EventType.STARTED, handler)

    def on_completed(self, handler: Callable) -> None:
        """注册任务完成回调"""
        self._event_bus.subscribe(EventType.COMPLETED, handler)

    def on_failed(self, handler: Callable) -> None:
        """注册任务失败回调"""
        self._event_bus.subscribe(EventType.FAILED, handler)

    def on_cancelled(self, handler: Callable) -> None:
        """注册任务取消回调"""
        self._event_bus.subscribe(EventType.CANCELLED, handler)

    def on_progress(self, handler: Callable) -> None:
        """注册任务进度回调"""
        self._event_bus.subscribe(EventType.PROGRESS, handler)

    def on_reclaimed(self, handler: Callable) -> None:
        """注册任务回收回调"""
        self._event_bus.subscribe(EventType.RECLAIMED, handler)
