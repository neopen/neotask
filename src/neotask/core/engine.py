"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: engine.py
@Description: 任务引擎 - 统一入口，协调各模块
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
from dataclasses import dataclass, field
from typing import (
    Any,
    AsyncGenerator,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Union,
)

from neotask.common.constants import (
    DEFAULT_LIFECYCLE_CACHE_MAX_SIZE,
    DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL,
    DEFAULT_PROGRESS_FLUSH_DELTA,
    DEFAULT_PROGRESS_FLUSH_INTERVAL,
    DEFAULT_RUNNING_PERSIST_DELAY,
    RequeueSource,
    SystemPriority,
)
from neotask.common.exceptions import (
    UnknownGroupError,
    UnsupportedFeatureError,
)
from neotask.common.logger import info, warning
from neotask.core.dependency import DependencyManager
from neotask.core.dispatcher import TaskDispatcher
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
from neotask.event.bus import EventBus
from neotask.event.durable import DurableEventDispatcher
from neotask.executor.base import TaskExecutor
from neotask.executor.factory import ExecutorFactory, ExecutorType
from neotask.models.config import (
    BudgetLimit,
    EventStoreConfig,
    GroupLimit,
    StorageType,
    _validate_group_commit,
    coerce_event_store,
    coerce_group_limit,
    coerce_group_limits,
    coerce_session_budgets,
)
from neotask.models.query import TaskQuery, normalize_limit, normalize_offset
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.models.task_fields import (
    normalize_submission_fields,
    normalize_task_data,
    normalize_ttl,
    split_batch_entry,
)
from neotask.monitor.metrics import MetricsCollector
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.base import QueueRepository, TaskRepository
from neotask.storage.factory import StorageFactory
from neotask.utils.async_utils import run_uninterruptibly
from neotask.worker.pool import WorkerPool
from neotask.worker.supervisor import WorkerSupervisor


@dataclass
class EngineConfig:
    """引擎配置"""
    # 存储配置
    storage_type: StorageType = StorageType.MEMORY
    sqlite_path: str = "neotask.db"
    redis_url: Optional[str] = None
    redis_max_connections: int = 50
    persist_queue: bool = True
    # SQLite 组提交（v1.14 C4b）：默认关闭；开启后并发事务合并提交
    sqlite_group_commit: bool = False
    sqlite_group_commit_max_batch: int = 16
    sqlite_group_commit_window_ms: float = 1.0

    # 进度落库节流（时间间隔 或 增量阈值任一满足即写入）
    progress_flush_interval: float = DEFAULT_PROGRESS_FLUSH_INTERVAL
    progress_flush_delta: float = DEFAULT_PROGRESS_FLUSH_DELTA
    # 写回缓存：后台批量落库间隔（<=0 关闭写回）
    progress_flush_batch_interval: float = DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL
    # RUNNING 延迟落库窗口（秒）：0 立即落库；持久后端保持立即 CAS
    running_persist_delay: float = DEFAULT_RUNNING_PERSIST_DELAY
    # 生命周期缓存上限
    cache_max_size: int = DEFAULT_LIFECYCLE_CACHE_MAX_SIZE

    # 断点续跑：任务内保存的状态快照，恢复时注入 task.data["__checkpoint__"]
    enable_checkpoint: bool = True
    checkpoint_keep_versions: int = 5  # 单个任务保留的历史版本数

    # 人工介入：等待外部信号的默认超时（秒）；None/0 表示不超时
    waiting_timeout: Optional[float] = None
    # 等待超时扫描间隔（秒）；<=0 关闭后台扫描，仅保留手动清理
    waiting_scan_interval: float = 30.0

    # 执行器配置
    executor_func: Optional[Any] = None
    executor_type: Union[str, ExecutorType] = ExecutorType.AUTO
    max_workers: int = 10
    #: 执行器构造期不透明参数（交给自定义工厂）；内置执行器忽略
    executor_options: Dict[str, Any] = field(default_factory=dict)

    # Worker配置
    worker_concurrency: int = 10
    prefetch_size: int = 20
    task_timeout: int = 300

    # 分组限流（进程内）：与 TaskPoolConfig 同名字段语义一致
    group_limits: Dict[str, GroupLimit] = field(default_factory=dict)
    group_limit_default: Optional[GroupLimit] = None
    strict_groups: bool = False
    rate_limit_defer_interval: float = 0.05

    # 队列配置
    queue_max_size: int = 10000

    # v1.7 幂等提交：记录保留期（秒），独立于任务 ttl；0 表示不保留记录
    idempotency_ttl: int = 86400
    # v1.7 可索引的 metadata 键白名单；只有登记的键承诺索引查询
    metadata_index_keys: List[str] = field(default_factory=list)
    # v1.7 失败任务保存的堆栈上限（字节）；0 关闭
    error_traceback_max_bytes: int = 4096

    # 事件总线背压：默认无界队列保持向后兼容；有界队列满时丢弃新事件并计数告警
    event_queue_max_size: Optional[int] = None  # 待处理事件队列上限；None 不设硬上限
    event_overflow_policy: str = "drop"  # 队列满时策略，目前仅支持 drop
    event_slow_handler_threshold: float = 1.0  # 单回调耗时告警阈值（秒）

    # 持久化事件（v1.6）：默认关闭；启用后与状态写入同事务
    event_store: EventStoreConfig = field(default_factory=EventStoreConfig)

    # 锁配置
    lock_type: str = "memory"

    #: v1.14 P2 Session 级预算：session_id -> BudgetLimit/字典
    session_budgets: Dict[str, BudgetLimit] = field(default_factory=dict)

    # 监控配置
    enable_metrics: bool = True
    metrics_interval: int = 60

    # 节点标识（写入事件信封；留空时按 hostname-pid 自动派生）
    node_id: str = ""

    def __setattr__(self, name: str, value) -> None:
        # 与 TaskPoolConfig 同口径：内置名归一化为枚举，其余字符串作为注册名保留。
        if name == "executor_type" and isinstance(value, str):
            try:
                value = ExecutorType(value.lower())
            except ValueError:
                pass
        super().__setattr__(name, value)

    def __post_init__(self) -> None:
        self.storage_type = StorageType.coerce(self.storage_type)
        self.group_limits = coerce_group_limits(self.group_limits)
        self.event_store = coerce_event_store(self.event_store)
        self.session_budgets = coerce_session_budgets(self.session_budgets)
        if self.group_limit_default is not None:
            self.group_limit_default = coerce_group_limit(self.group_limit_default)
        if self.rate_limit_defer_interval <= 0:
            raise ValueError("rate_limit_defer_interval must be > 0")
        if self.idempotency_ttl < 0:
            raise ValueError("idempotency_ttl must be >= 0")
        if self.error_traceback_max_bytes < 0:
            raise ValueError("error_traceback_max_bytes must be >= 0")
        _validate_group_commit(
            self.sqlite_group_commit_max_batch,
            self.sqlite_group_commit_window_ms,
        )
        self.metadata_index_keys = [
            str(key) for key in self.metadata_index_keys if str(key).strip()
        ]
        if self.event_store.enabled and self.running_persist_delay > 0:
            raise ValueError(
                "running_persist_delay must be 0 when event_store is enabled"
            )
        if not self.node_id:
            import os
            import socket
            # 与 TaskPoolConfig 同口径：同机多进程时 hostname 相同，追加 pid 区分实例
            self.node_id = f"{socket.gethostname()}-{os.getpid()}"


class TaskEngine:
    """任务引擎 - 统一入口

    设计模式：Facade Pattern - 提供统一的接口
    设计模式：Builder Pattern - 支持链式配置

    使用示例：
        >>> engine = TaskEngine(
        ...     EngineConfig(storage_type=StorageType.REDIS, redis_url="redis://...")
        ... )
        >>> async with engine:
        ...     task_id = await engine.submit({"data": "value"})
        ...     result = await engine.wait(task_id)
    """

    def __init__(
            self,
            config: Optional[EngineConfig] = None,
            checkpoint_repo=None,
    ):
        """初始化引擎

        Args:
            config: 引擎配置
            checkpoint_repo: 可选 checkpoint 仓储；未传且
                ``config.enable_checkpoint`` 为 True 时自动创建
        """
        self.config = config or EngineConfig()
        self._initialized = False
        self._running = False

        # 核心组件
        self._lifecycle_manager: Optional[TaskLifecycleManager] = None
        self._dispatcher: Optional[TaskDispatcher] = None
        self._queue_scheduler: Optional[QueueScheduler] = None
        self._worker_pool: Optional[WorkerPool] = None
        self._worker_supervisor: Optional[WorkerSupervisor] = None

        # 基础设施
        self._task_repo: Optional[TaskRepository] = None
        self._queue_repo: Optional[QueueRepository] = None
        self._event_repo = None
        self._event_dispatcher = None
        self._checkpoint_repo = checkpoint_repo
        self._owns_checkpoint_repo = False
        self._executor: Optional[TaskExecutor] = None
        self._event_bus: Optional[EventBus] = None
        self._metrics: Optional[MetricsCollector] = None

        self._background_tasks: List[asyncio.Task] = []
        self._waiting_scan_task: Optional[asyncio.Task] = None
        self._event_prune_task: Optional[asyncio.Task] = None
        self._stop_task: Optional[asyncio.Task] = None
        self._lifecycle_lock: Optional[asyncio.Lock] = None
        self._group_warned: set = set()

    def _get_lifecycle_lock(self) -> asyncio.Lock:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        return self._lifecycle_lock

    def configure(self, config: EngineConfig) -> "TaskEngine":
        """配置引擎（支持链式调用）"""
        self.config = config
        self._initialized = False
        return self

    async def initialize(self) -> None:
        """初始化引擎组件"""
        async with self._get_lifecycle_lock():
            await self._initialize()

    async def _initialize(self) -> None:
        if self._initialized:
            return

        # 1. 初始化存储
        await self._init_storage()
        # 启动期完成建表/补列：升级失败在 start() 暴露，首个任务不承担 DDL 开销
        if self._task_repo is not None:
            await self._task_repo.ensure_ready()
        if self._checkpoint_repo is not None and hasattr(
            self._checkpoint_repo, "ensure_ready"
        ):
            await self._checkpoint_repo.ensure_ready()
        if self._event_repo is not None and hasattr(
            self._event_repo, "ensure_ready"
        ):
            await self._event_repo.ensure_ready()

        # 2. 初始化事件总线
        self._event_bus = EventBus(
            max_queue_size=self.config.event_queue_max_size,
            overflow_policy=self.config.event_overflow_policy,
            slow_handler_threshold=self.config.event_slow_handler_threshold,
            node_id=self.config.node_id,
        )

        # 3. 初始化执行器
        await self._init_executor()

        # 4. 初始化队列调度器
        self._queue_scheduler = QueueScheduler(
            queue_repo=self._queue_repo,
            max_size=self.config.queue_max_size
        )

        # 5. 初始化生命周期管理器
        self._lifecycle_manager = TaskLifecycleManager(
            task_repo=self._task_repo,
            event_bus=self._event_bus,
            progress_flush_interval=self.config.progress_flush_interval,
            progress_flush_delta=self.config.progress_flush_delta,
            progress_flush_batch_interval=self.config.progress_flush_batch_interval,
            cache_max_size=self.config.cache_max_size,
            running_persist_delay=self.config.running_persist_delay,
            checkpoint_repo=self._checkpoint_repo,
            checkpoint_keep_versions=self.config.checkpoint_keep_versions,
            durable_events=self.config.event_store.enabled,
            node_id=self.config.node_id,
            persist_progress=self.config.event_store.persist_progress,
        )

        # 6. 初始化分发器
        self._dispatcher = TaskDispatcher(
            lifecycle_manager=self._lifecycle_manager,
            queue_scheduler=self._queue_scheduler,
            session_budgets=self.config.session_budgets,
        )
        self._dependency_manager = DependencyManager(
            lifecycle_manager=self._lifecycle_manager,
            queue_scheduler=self._queue_scheduler,
        )
        self._lifecycle_manager.set_dependency_manager(
            self._dependency_manager
        )

        # 7. 初始化Worker池
        self._worker_pool = WorkerPool(
            executor=self._executor,
            task_repo=self._task_repo,
            queue_scheduler=self._queue_scheduler,
            event_bus=self._event_bus,
            lifecycle_manager=self._lifecycle_manager,
            concurrency=self.config.worker_concurrency,
            prefetch_size=self.config.prefetch_size,
            task_timeout=self.config.task_timeout,
            waiting_timeout=self.config.waiting_timeout,
            group_limits=self.config.group_limits,
            group_limit_default=self.config.group_limit_default,
            rate_limit_defer_interval=self.config.rate_limit_defer_interval,
            error_traceback_max_bytes=self.config.error_traceback_max_bytes,
        )

        # 8. 初始化Worker监督者（修复：WorkerSupervisor 只需要 worker_pool）
        self._worker_supervisor = WorkerSupervisor(
            worker_pool=self._worker_pool
        )

        # 9. 初始化监控（修复：MetricsCollector 构造函数签名不同）
        if self.config.enable_metrics:
            # MetricsCollector 参数: window_size, enable_system_metrics, system_metrics_interval
            self._metrics = MetricsCollector(
                window_size=self.config.metrics_interval * 10,
                enable_system_metrics=True,
                system_metrics_interval=self.config.metrics_interval
            )

        self._initialized = True
        info("TaskEngine initialized successfully")

    async def _init_storage(self) -> None:
        """初始化存储"""
        from neotask.models.config import StorageConfig

        if self.config.storage_type == StorageType.MEMORY:
            storage_config = StorageConfig.memory()
        elif self.config.storage_type == StorageType.SQLITE:
            storage_config = StorageConfig.sqlite(
                self.config.sqlite_path,
                persist_queue=self.config.persist_queue,
                group_commit=self.config.sqlite_group_commit,
                group_commit_max_batch=self.config.sqlite_group_commit_max_batch,
                group_commit_window_ms=self.config.sqlite_group_commit_window_ms,
            )
        elif self.config.storage_type == StorageType.REDIS:
            storage_config = StorageConfig.redis(
                self.config.redis_url,
                self.config.redis_max_connections,
            )
        else:
            raise ValueError(f"Unknown storage type: {self.config.storage_type}")

        self._task_repo, self._queue_repo = StorageFactory.create(storage_config)
        if self._checkpoint_repo is None and self.config.enable_checkpoint:
            self._checkpoint_repo = StorageFactory.create_checkpoint_repo(storage_config)
            self._owns_checkpoint_repo = True

        if self.config.event_store.enabled:
            self._event_repo = StorageFactory.create_event_repository(
                storage_config,
                self.config.event_store,
                task_repo=self._task_repo,
            )
            self._task_repo.attach_event_repository(self._event_repo)
            self._event_dispatcher = DurableEventDispatcher(
                self._event_repo, self.config.event_store
            )

    async def _init_executor(self) -> None:
        """初始化执行器"""
        if self.config.executor_func is None:
            # 默认执行器
            async def default_executor(data):
                return {"result": "executed", "data": data}

            self.config.executor_func = default_executor

        self._executor = ExecutorFactory.create(
            self.config.executor_func,
            executor_type=self.config.executor_type,
            max_workers=self.config.max_workers,
            executor_options=self.config.executor_options,
        )

    async def start(self) -> None:
        """启动引擎"""
        async with self._get_lifecycle_lock():
            if self._stop_task is not None:
                await run_uninterruptibly(self._stop_task)
                self._stop_task = None

            if not self._initialized:
                await self._initialize()

            if self._running:
                return

            self._lifecycle_manager.start_progress_flusher()

            await self._event_bus.start()
            await self._queue_scheduler.start()

            if self._event_dispatcher is not None:
                await self._event_dispatcher.start()

            if self.config.storage_type == StorageType.SQLITE:
                assert self._lifecycle_manager is not None
                assert self._queue_scheduler is not None
                await self._lifecycle_manager.restore_abandoned_running_tasks(
                    self._queue_scheduler.restore_recovery,
                    contains=self._queue_scheduler.contains,
                )

            assert self._lifecycle_manager is not None
            assert self._queue_scheduler is not None
            await self._lifecycle_manager.restore_pending_tasks(
                self._queue_scheduler.restore_recovery,
                contains=self._queue_scheduler.contains,
            )
            await self._dependency_manager.reconcile()

            await self._worker_pool.start()
            await self._worker_supervisor.start()

            if self._metrics:
                await self._metrics.start()

            if self.config.waiting_scan_interval > 0:
                self._waiting_scan_task = asyncio.create_task(
                    self._waiting_timeout_loop()
                )

            if (
                self._event_repo is not None
                and self.config.event_store.prune_interval > 0
            ):
                self._event_prune_task = asyncio.create_task(
                    self._event_prune_loop()
                )

            self._running = True
            info("TaskEngine started successfully")

    async def stop(self, graceful: bool = True, timeout: float = 30) -> None:
        """停止引擎

        Args:
            graceful: 是否优雅停止（等待当前任务完成）
            timeout: 优雅停止超时时间
        """
        async with self._get_lifecycle_lock():
            if self._stop_task is None:
                if not self._running:
                    return
                self._stop_task = asyncio.create_task(
                    self._stop(graceful=graceful, timeout=timeout)
                )
            await run_uninterruptibly(self._stop_task)

    async def __aenter__(self) -> "TaskEngine":
        """异步上下文管理器入口：启动引擎并返回自身。"""
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """异步上下文管理器出口：停止引擎并等待清理完成。"""
        await self.stop()

    async def _stop(self, graceful: bool, timeout: float) -> None:
        self._running = False
        info("Stopping TaskEngine...")

        # 停止接收新任务
        await self._queue_scheduler.disable()

        if graceful:
            # 等待队列清空
            await self._queue_scheduler.wait_until_empty(timeout=timeout)

        # 停止Worker池
        await self._worker_pool.stop(graceful=graceful, timeout=timeout)
        assert self._executor is not None
        assert self._queue_scheduler is not None
        await self._executor.shutdown()
        await self._queue_scheduler.stop()

        # 停止监督者
        await self._worker_supervisor.stop()

        # 停止监控
        if self._metrics:
            await self._metrics.stop()

        # 停止事件总线
        await self._event_bus.stop()

        # 停止持久化事件拉取；未处理事件保留在存储中
        if self._event_dispatcher is not None:
            await self._event_dispatcher.stop()

        # 停止写回任务并落库剩余进度（必须在关闭存储连接之前）
        await self._lifecycle_manager.stop_progress_flusher()

        # 停止等待超时扫描（必须在关闭存储连接之前）
        if self._waiting_scan_task:
            self._waiting_scan_task.cancel()
            try:
                await self._waiting_scan_task
            except asyncio.CancelledError:
                pass
            self._waiting_scan_task = None

        if self._event_prune_task:
            self._event_prune_task.cancel()
            try:
                await self._event_prune_task
            except asyncio.CancelledError:
                pass
            self._event_prune_task = None

        # 关闭存储连接
        if hasattr(self._task_repo, 'close'):
            await self._task_repo.close()
        if hasattr(self._queue_repo, 'close'):
            await self._queue_repo.close()
        if self._checkpoint_repo is not None and hasattr(self._checkpoint_repo, 'close'):
            await self._checkpoint_repo.close()
        if self._event_repo is not None and hasattr(self._event_repo, 'close'):
            await self._event_repo.close()
        if self._owns_checkpoint_repo:
            self._checkpoint_repo = None
            self._owns_checkpoint_repo = False

        # 取消后台任务
        for task in self._background_tasks:
            if not task.done():
                task.cancel()
        self._background_tasks.clear()
        self._initialized = False

        info("TaskEngine stopped successfully")

    # ========== 任务操作 API ==========

    async def submit(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            delay: float = 0,
            ttl: int = 3600,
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
            parent_task_id: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Any] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """提交任务

        Args:
            data: 任务数据
            task_id: 任务ID（可选）
            priority: 优先级（0-3，数字越小优先级越高，默认 NORMAL=2）
            delay: 延迟执行时间（秒）
            ttl: 结果保留期（秒，终态后按完成时间计算）
            group: 业务分组（可选），用于进程内分组并发/速率限制
            task_type: 业务类型（v1.7）
            batch_id: 业务批次 ID（v1.7）
            tags: 业务标签（v1.7）
            metadata: 业务元数据（v1.7）
            max_retries: 单任务重试次数覆盖（v1.7）
            retry_delay: 单任务重试间隔覆盖（v1.7）
            idempotency_key: 幂等键（v1.7）
            idempotency_ttl: 幂等记录存活时间（秒）
            executor_options: 执行器透传选项（v1.8，不透明 JSON）
            parent_task_id: 父任务 ID；``parent_trigger="success"`` 时作为依赖父
            parent_trigger: 父触发方式（``none`` / ``success``，v1.11）
            depends_on: ``parent_task_id`` + ``parent_trigger="success"`` 的语法糖
            retry_policy: 单任务重试策略（v1.11，``RetryPolicy`` 或映射）

        Returns:
            task_id
        """
        self._check_group(group)
        return await self._dispatcher.dispatch(
            data=data,
            task_id=task_id,
            priority=priority,
            delay=delay,
            ttl=ttl,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            depends_on=depends_on,
            retry_policy=retry_policy,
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
                self.config.idempotency_ttl
                if idempotency_ttl is None
                else idempotency_ttl
            ),
            executor_options=executor_options,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )

    def _check_group(self, group: Optional[str]) -> None:
        """校验分组登记状态（与 TaskPool 同口径）"""
        if not group:
            return
        if group in self.config.group_limits:
            return
        if self.config.group_limit_default is not None:
            return
        if self.config.strict_groups:
            raise UnknownGroupError(group)
        if group not in self._group_warned:
            self._group_warned.add(group)
            warning(
                f"Task group '{group}' has no group_limits entry; "
                "tasks in this group are not rate-limited"
            )

    async def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取任务信息"""
        task = await self._lifecycle_manager.get_task(task_id)
        if task:
            return task.to_dict()
        return None

    async def get_status(self, task_id: str) -> Optional[str]:
        """获取任务状态"""
        task = await self._lifecycle_manager.get_task(task_id)
        return task.status.value if task else None

    async def get_result(self, task_id: str) -> Optional[Any]:
        """获取任务结果"""
        task = await self._lifecycle_manager.get_task(task_id)
        return task.result if task else None

    def _require_event_repo(self):
        if self._event_repo is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        return self._event_repo

    async def list_task_events(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """按任务查询持久化事件"""
        repository = self._require_event_repo()
        return await repository.list_by_task(
            task_id, after_sequence, limit, event_types
        )

    async def list_events(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """跨任务查询持久化事件"""
        repository = self._require_event_repo()
        return await repository.list_after(
            after_sequence, limit, event_types
        )

    async def get_event(self, event_id: str):
        """按事件 ID 读取持久化事件"""
        repository = self._require_event_repo()
        return await repository.get(event_id)

    async def latest_event_sequence(self) -> int:
        """已分配的最大事件序号"""
        repository = self._require_event_repo()
        return await repository.latest_sequence()

    async def purge_task_events(self, task_id: str) -> int:
        """删除某任务的全部持久化事件"""
        repository = self._require_event_repo()
        return await repository.purge_task(task_id)

    async def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ):
        """查询事件死信，按创建时间升序"""
        repository = self._require_event_repo()
        return await repository.list_dead_letters(consumer, limit, offset)

    async def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回投递队列；找到并重放返回 True"""
        repository = self._require_event_repo()
        return bool(await repository.replay_dead_letter(event_id, consumer))

    async def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除事件死信，返回删除数量"""
        repository = self._require_event_repo()
        return int(await repository.purge_dead_letters(consumer))

    async def register_event_consumer(
            self,
            name: str,
            handler,
            start_from: str = "latest",
    ) -> None:
        """注册持久化事件消费者"""
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._event_dispatcher.register(name, handler, start_from)

    async def unregister_event_consumer(self, name: str) -> None:
        """注销消费者；保留持久位点"""
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._event_dispatcher.unregister(name)

    async def reset_event_consumer(self, name: str, sequence: int) -> None:
        """显式回退/前跳消费者位点"""
        if self._event_dispatcher is None:
            raise UnsupportedFeatureError(
                "durable events", "disabled in configuration"
            )
        await self._event_dispatcher.reset(name, sequence)

    async def cancel(self, task_id: str) -> bool:
        """取消任务"""
        # 状态可能已被其它节点推动：刷新缓存，确保后续 CAS 基于最新状态
        await self._lifecycle_manager.get_task(task_id, refresh=True)

        # 尝试从队列移除；未在队列中则尝试取消正在执行的任务
        removed = await self._queue_scheduler.remove(task_id)
        if not removed and await self._worker_pool.cancel_task(task_id):
            return True

        # 等待中/已出队但未执行的任务：直接按生命周期状态取消
        return await self._lifecycle_manager.cancel_task(task_id)

    async def signal(self, task_id: str, payload: Any = None) -> bool:
        """向等待中的任务发送信号

        仅对 ``waiting`` 状态生效，先到先得；重复 signal 或任务已结束
        返回 ``False``。

        Args:
            task_id: 任务ID
            payload: 任意可 JSON 序列化的唤醒数据

        Returns:
            是否成功唤醒并重新入队
        """
        task = await self._lifecycle_manager.get_task(task_id, refresh=True)
        if not task or task.status != TaskStatus.WAITING:
            return False

        if not await self._lifecycle_manager.signal_task(task_id, payload):
            return False

        try:
            queued = await self._queue_scheduler.push_internal(
                task_id,
                SystemPriority.SIGNAL,
                source=RequeueSource.SIGNAL,
            )
        except Exception as exc:
            warning(f"Signal for task {task_id} could not be enqueued: {exc}")
            queued = False

        if not queued:
            await self._lifecycle_manager.revert_signal(task_id)
            warning(
                f"Signal for task {task_id} rolled back to waiting: queue rejected"
            )
            return False

        return True

    async def cleanup_expired_waiting(self) -> int:
        """立即处理已超时的等待任务，返回转为 failed 的数量"""
        return await self._lifecycle_manager.fail_expired_waiting()

    async def wait(self, task_id: str, timeout: float = 300) -> Any:
        """等待任务完成并返回结果

        使用 lifecycle_manager 的 wait_for_task 方法
        """
        return await self._lifecycle_manager.wait_for_task(task_id, timeout)

    # ========== 批量操作 API ==========

    async def submit_batch(
            self,
            tasks: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            group: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[str]:
        """批量提交任务（条目可带 max_cost / max_tokens 结构化字段）"""
        self._check_group(group)
        normalize_submission_fields(
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            max_cost=max_cost, max_tokens=max_tokens
        )
        # 先整体校验所有条目，再逐一提交：避免后续条目非法导致前面条目已执行
        prepared: List[tuple] = []
        for task_data in tasks:
            structured, data, spec = split_batch_entry(task_data)
            if structured and spec is not None:
                normalize_task_data(data)
                if "ttl" in spec and spec["ttl"] is not None:
                    normalize_ttl(spec["ttl"])
                TaskPriority.coerce(
                    spec["priority"]
                    if spec.get("priority") is not None else priority
                )
                normalize_submission_fields(
                    task_type=spec.get("task_type"),
                    batch_id=spec.get("batch_id"),
                    session_id=spec.get("session_id"),
                    agent_id=spec.get("agent_id"),
                    agent_version=spec.get("agent_version"),
                    tags=spec.get("tags"),
                    metadata=spec.get("metadata"),
                    max_retries=spec.get("max_retries"),
                    retry_delay=spec.get("retry_delay"),
                    retry_policy=spec.get("retry_policy"),
                    executor_options=spec.get("executor_options"),
                    max_cost=spec.get("max_cost", max_cost),
                    max_tokens=spec.get("max_tokens", max_tokens),
                )
            else:
                normalize_task_data(data)
            prepared.append((structured, data, spec))

        task_ids = []
        for structured, data, spec in prepared:
            if structured and spec is not None:
                kwargs: Dict[str, Any] = {
                    key: value for key, value in spec.items()
                    if key != "data" and value is not None
                }
                if "priority" not in kwargs:
                    kwargs["priority"] = priority
                if "max_cost" not in kwargs:
                    kwargs["max_cost"] = max_cost
                if "max_tokens" not in kwargs:
                    kwargs["max_tokens"] = max_tokens
                if "session_id" not in kwargs:
                    kwargs["session_id"] = session_id
                if "agent_id" not in kwargs:
                    kwargs["agent_id"] = agent_id
                if "agent_version" not in kwargs:
                    kwargs["agent_version"] = agent_version
                task_id = await self.submit(data, group=group, **kwargs)
            else:
                task_id = await self.submit(
                    data, priority=priority, group=group,
                    max_cost=max_cost, max_tokens=max_tokens,
                    session_id=session_id,
                    agent_id=agent_id, agent_version=agent_version,
                )
            task_ids.append(task_id)
        return task_ids

    async def wait_all(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> List[Optional[Dict[str, Any]]]:
        """等待全部任务结束，返回与输入顺序一致的结果视图列表。

        不存在的任务位置为 ``None``；失败/取消按结果视图返回；超时抛
        :class:`WaitAllTimeoutError`。
        """
        return await wait_all_tasks(
            self._lifecycle_manager,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )

    async def wait_any(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """等待任一任务结束，返回第一个终态任务的结果视图。

        已终态任务按输入顺序取首个；缺失任务忽略；空输入或全部缺失返回 ``None``；
        超时抛 :class:`WaitAnyTimeoutError`（不取消任务）。
        """
        return await wait_any_task(
            self._lifecycle_manager,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )

    async def iter_results_async(
            self,
            task_ids: Sequence[str],
            timeout: Optional[float] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """流式等待任务结束，按完成顺序逐条产出结果视图（异步）。"""
        assert self._lifecycle_manager is not None
        stream = _iter_results_async(
            self._lifecycle_manager,
            task_ids,
            timeout,
            cross_process_poll_interval=self._wait_cross_process_interval(),
        )
        try:
            async for view in stream:
                yield view
        finally:
            await stream.aclose()

    def _wait_cross_process_interval(self) -> Optional[float]:
        """Redis 共享队列可能由其它进程完成任务，等待需保留仓储轮询兜底。"""
        if self.config.storage_type == StorageType.REDIS:
            return WAIT_POLL_INTERVAL
        return None

    @staticmethod
    def _result_view(task: Task) -> Dict[str, Any]:
        """契约第 7 节结果视图"""
        return build_result_view(task)

    # ========== 结构化查询 / 清理（v1.7） ==========

    def _validate_query(self, query: TaskQuery) -> TaskQuery:
        query.validate_metadata_keys(self.config.metadata_index_keys)
        return query

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """按结构化条件查询任务"""
        query = self._validate_query(query)
        tasks = await self._lifecycle_manager.query_tasks(
            query, normalize_limit(limit), normalize_offset(offset)
        )
        return [task.to_dict() for task in tasks]

    async def count_tasks(self, query: TaskQuery) -> int:
        """统计匹配任务总数（忽略分页）"""
        return await self._lifecycle_manager.count_tasks(
            self._validate_query(query)
        )

    async def purge_tasks(
            self,
            query: TaskQuery,
            max_tasks: int = 1000,
    ) -> Dict[str, int]:
        """按查询删除终态任务，返回 ``{matched, deleted, skipped_non_terminal}``"""
        return await self._lifecycle_manager.purge_tasks(
            self._validate_query(query), max_tasks
        )

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[Dict[str, Any]]:
        """读取幂等记录；不存在返回 None"""
        record = await self._lifecycle_manager.get_idempotency_record(
            idempotency_key
        )
        return record.to_dict() if record else None

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        """清理幂等记录（``before=None`` 时清理已过期记录）"""
        return await self._lifecycle_manager.purge_idempotency_records(before)

    # ========== 管理 API ==========

    async def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        task_stats = await self._lifecycle_manager.get_task_stats()
        stats = {
            "queue_size": await self._queue_scheduler.size(),
            "active_workers": self._worker_pool.active_count(),
            "running": task_stats.running,
            "is_running": self._running,
            "total": task_stats.total,
            "pending": task_stats.pending,
            "waiting": task_stats.waiting,
            "completed": task_stats.completed,
            "failed": task_stats.failed,
            "cancelled": task_stats.cancelled,
            "group_running": self._worker_pool.get_group_running(),
            "group_deferrals": self._worker_pool.get_group_deferrals(),
            "group_deferrals_total": self._worker_pool.group_deferrals_total(),
        }

        if self._metrics:
            stats["metrics"] = await self._metrics.get_summary_async()

        return stats

    async def pause(self) -> None:
        """暂停处理新任务"""
        await self._queue_scheduler.pause()

    async def resume(self) -> None:
        """恢复处理新任务"""
        await self._queue_scheduler.resume()

    async def _waiting_timeout_loop(self) -> None:
        """周期把等待超时的任务转为 failed"""
        interval = self.config.waiting_scan_interval
        while True:
            try:
                await asyncio.sleep(interval)
                failed = await self._lifecycle_manager.fail_expired_waiting()
                if failed:
                    info(f"{failed} waiting task(s) timed out")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Waiting timeout scan failed: {e}")

    async def _event_prune_loop(self) -> None:
        """按保留策略周期清理持久化事件与过期死信"""
        interval = self.config.event_store.prune_interval
        if self._event_repo is None or interval <= 0:
            return
        while True:
            try:
                await asyncio.sleep(interval)
                await self._event_repo.prune()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                warning(f"Durable event prune failed: {e}")

    @property
    def event_bus(self) -> Optional[EventBus]:
        """事件总线（只读），initialize() 之前为 None；可读 get_stats() 背压统计"""
        return self._event_bus

    @property
    def is_running(self) -> bool:
        return self._running
