"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: task_scheduler.py
@Description: TaskScheduler - 定时任务入口，专注于延时/周期任务。
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import random
import threading
import time
import uuid
from datetime import datetime, timedelta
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
)

from neotask.api.task_pool import MetricsSubscription, TaskPool, TaskPoolConfig
from neotask.common.exceptions import InvalidTaskFieldError, UnknownGroupError
from neotask.common.logger import debug, info, warning
from neotask.event.bus import EventBus
from neotask.models.config import SchedulerConfig, StorageType
from neotask.models.retry import RetryPolicy
from neotask.models.schedule import PeriodicTask
from neotask.models.task import TaskPriority, TaskStatus
from neotask.models.task_fields import resolve_group_alias
from neotask.scheduler.cron_parser import CronParser
from neotask.scheduler.periodic import PeriodicTaskManager
from neotask.scheduler.time_wheel import TimeWheel
from neotask.storage.base import BlackboardStore
from neotask.storage.periodic import create_periodic_store

# 重启前回收上一轮调度线程的等待上限（秒）
SCHEDULER_JOIN_TIMEOUT = 5.0
# 启动时等待 TaskPool 事件循环就绪的上限（秒）
POOL_LOOP_WAIT_TIMEOUT = 5.0


class TaskScheduler:
    """定时任务调度器

    负责延时任务和周期任务的调度管理。
    设计模式: Facade Pattern - 封装底层调度组件，提供统一接口。

    职责:
        - 管理TaskPool实例用于任务执行
        - 管理PeriodicTaskManager用于周期任务调度
        - 管理TimeWheel用于高性能延时任务
        - 提供延时任务、周期任务、Cron任务的统一API

    使用示例:
        >>> scheduler = TaskScheduler(executor=my_task)
        >>> scheduler.start()
        >>>
        >>> # 延时任务
        >>> task_id = scheduler.submit_delayed({"data": "value"}, delay_seconds=60)
        >>>
        >>> # 周期任务
        >>> task_id = scheduler.submit_interval({"data": "value"}, interval_seconds=300)
        >>>
        >>> # Cron任务
        >>> task_id = scheduler.submit_cron({"data": "value"}, "0 9 * * *")
        >>>
        >>> # 等待结果
        >>> result = scheduler.wait_for_result(task_id)
        >>>
        >>> scheduler.shutdown()
    """

    def __init__(
            self,
            executor: Optional[Union[Callable]] = None,
            config: Optional[SchedulerConfig] = None,
            checkpoint_repo=None,
            *,
            blackboard_store: Optional[BlackboardStore] = None,
    ):
        """初始化定时任务调度器

        Args:
            executor: 任务执行函数，可以是同步或异步函数
            config: 调度器配置，包含存储、Worker、重试等配置
            checkpoint_repo: 可选 checkpoint 仓储，透传给内部 TaskPool
            blackboard_store: 可选 Blackboard 存储，透传给内部 TaskPool
        """
        self._config = config or SchedulerConfig()

        pool_config = TaskPoolConfig(
            storage_type=self._config.storage_type,
            sqlite_path=self._config.sqlite_path,
            redis_url=self._config.redis_url,
            redis_max_connections=self._config.redis_max_connections,
            lock_type="redis" if self._config.storage_type == StorageType.REDIS else "memory",
            persist_queue=self._config.persist_queue,
            sqlite_group_commit=self._config.sqlite_group_commit,
            sqlite_group_commit_max_batch=self._config.sqlite_group_commit_max_batch,
            sqlite_group_commit_window_ms=self._config.sqlite_group_commit_window_ms,
            worker_concurrency=self._config.worker_concurrency,
            max_retries=self._config.max_retries,
            retry_delay=self._config.retry_delay,
            group_limits=self._config.group_limits,
            group_limit_default=self._config.group_limit_default,
            strict_groups=self._config.strict_groups,
            rate_limit_defer_interval=self._config.rate_limit_defer_interval,
            progress_flush_interval=self._config.progress_flush_interval,
            progress_flush_delta=self._config.progress_flush_delta,
            progress_flush_batch_interval=self._config.progress_flush_batch_interval,
            cache_max_size=self._config.cache_max_size,
            running_persist_delay=self._config.running_persist_delay,
            drain_delayed_on_shutdown=self._config.drain_delayed_on_shutdown,
            event_queue_max_size=self._config.event_queue_max_size,
            event_overflow_policy=self._config.event_overflow_policy,
            event_slow_handler_threshold=self._config.event_slow_handler_threshold,
            enable_checkpoint=self._config.enable_checkpoint,
            checkpoint_keep_versions=self._config.checkpoint_keep_versions,
            blackboard_max_entries=self._config.blackboard_max_entries,
            session_budgets=dict(self._config.session_budgets),
            waiting_timeout=self._config.waiting_timeout,
            waiting_scan_interval=self._config.waiting_scan_interval,
            event_store=self._config.event_store,
            idempotency_ttl=self._config.idempotency_ttl,
            metadata_index_keys=list(self._config.metadata_index_keys),
            error_traceback_max_bytes=self._config.error_traceback_max_bytes,
            maintenance_enabled=self._config.maintenance_enabled,
            event_dispatcher_enabled=self._config.event_dispatcher_enabled,
            startup_recovery_enabled=self._config.startup_recovery_enabled,
            shutdown_drain_scope=self._config.shutdown_drain_scope,
        )

        self._pool = TaskPool(
            executor,
            pool_config,
            checkpoint_repo,
            blackboard_store=blackboard_store,
        )

        self._periodic_manager: Optional[PeriodicTaskManager] = None
        self._time_wheel: Optional[TimeWheel] = None

        # 周期任务存储（当不使用PeriodicTaskManager时的后备存储）
        self._periodic_tasks: Dict[str, PeriodicTask] = {}

        # 降级警告只输出一次，避免每个周期任务都刷屏
        self._persistence_warning_emitted = False

        self._group_warned: set = set()
        self._group_warn_lock = threading.Lock()

        self._running = False
        self._shutting_down = False
        self._lifecycle_lock = threading.RLock()
        self._stop_event = threading.Event()
        self._scheduler_thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    # ========== 生命周期管理 ==========

    def start(self) -> None:
        """启动调度器

        启动顺序:
            1. 启动底层TaskPool
            2. 启动PeriodicTaskManager（如果启用）
            3. 启动TimeWheel（如果启用）
            4. 启动调度线程

        ``start``/``shutdown`` 由 ``_lifecycle_lock`` 串行化：两个线程同时首次
        提交时若都能通过 ``_running`` 判定，就会各建一套 PeriodicTaskManager 并
        各起一条扫描线程，同一到期任务被提交两次；停机过程中并发重启则会用
        ``_stop_event.clear()`` 唤醒尚未退出的旧线程，得到同样的双份调度。

        设计模式: Template Method Pattern - 定义启动流程
        """
        with self._lifecycle_lock:
            if self._shutting_down:
                raise RuntimeError("TaskScheduler is shutting down")
            if self._running:
                return

            # 先回收上一轮可能仍存活的调度线程，再放行新的 stop_event
            self._reap_scheduler_thread()

            # 启动 TaskPool（它会在独立线程中启动事件循环）
            self._pool.start()

            # 等待 TaskPool 的事件循环就绪
            timeout = POOL_LOOP_WAIT_TIMEOUT
            start_time = time.time()
            while (not hasattr(self._pool, '_loop') or
                   self._pool._loop is None or
                   not isinstance(self._pool._loop, asyncio.AbstractEventLoop)) and \
                    time.time() - start_time < timeout:
                time.sleep(0.01)

            if not hasattr(self._pool, '_loop') or self._pool._loop is None:
                raise RuntimeError("TaskPool event loop not available")

            self._running = True
            self._stop_event.clear()

            # 获取 TaskPool 的事件循环
            self._loop = self._pool._loop

            try:
                # 异步初始化组件（使用 TaskPool 的事件循环）
                if self._config.enable_periodic_manager:
                    # enable_persistence=True 时按存储类型创建周期任务专属存储，
                    # 使 interval/cron/at 周期任务可跨重启恢复（见 FINDINGS 3.4）。
                    periodic_store = None
                    if self._config.enable_persistence:
                        periodic_store = create_periodic_store(
                            storage_type=self._config.storage_type,
                            sqlite_path=self._config.sqlite_path,
                            redis_url=self._config.redis_url,
                        )
                    self._periodic_manager = PeriodicTaskManager(
                        task_pool=self._pool,
                        storage=periodic_store
                    )
                    # 使用 call_soon_threadsafe + Future 的方式
                    future = asyncio.run_coroutine_threadsafe(
                        self._periodic_manager.start(),
                        self._loop
                    )
                    try:
                        future.result(timeout=5)
                    except Exception as e:
                        warning(f"Failed to start periodic manager: {e}")

                if self._config.enable_time_wheel:
                    self._time_wheel = TimeWheel(
                        slot_count=self._config.time_wheel_slots,
                        tick_interval=self._config.time_wheel_tick
                    )
                    future = asyncio.run_coroutine_threadsafe(
                        self._time_wheel.start(self._on_delayed_task_ready),
                        self._loop
                    )
                    try:
                        future.result(timeout=5)
                    except Exception as e:
                        warning(f"Failed to start time wheel: {e}")

                # 启动调度线程
                self._start_scheduler_thread()
            except BaseException:
                # 半途失败必须整体回滚，否则 ``_running=True`` 而线程不存在，
                # 周期任务永远不会被触发且后续 start() 会直接短路返回
                self._running = False
                self._stop_event.set()
                self._reap_scheduler_thread()
                raise

    def _reap_scheduler_thread(self) -> None:
        """等待上一轮调度线程真正退出

        ``shutdown`` 的 join 有超时上限，卡在网络提交上的线程可能仍然存活。此时
        直接重启会让两条循环同时扫描同一份周期任务表，每次触发都重复提交。
        """
        thread = self._scheduler_thread
        if thread is None:
            return
        if not thread.is_alive():
            self._scheduler_thread = None
            return

        self._stop_event.set()
        thread.join(timeout=SCHEDULER_JOIN_TIMEOUT)
        if thread.is_alive():
            raise RuntimeError(
                "Previous TaskScheduler thread is still running after "
                f"{SCHEDULER_JOIN_TIMEOUT}s; refuse to start a second scheduler "
                "because it would double-fire every periodic task"
            )
        self._scheduler_thread = None
        self._stop_event.clear()

    def _get_or_create_event_loop(self) -> asyncio.AbstractEventLoop:
        """获取或创建事件循环

        Returns:
            事件循环实例

        Design Pattern: Singleton Pattern - 确保事件循环唯一
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
        return loop

    def _run_async(self, coro) -> Any:
        """运行异步协程

        根据当前是否在事件循环中，选择合适的执行方式

        由于 TaskPool 已经在独立线程中运行事件循环，
        这里直接使用 TaskPool 的事件循环执行协程。

        Args:
            coro: 协程对象

        Returns:
            协程执行结果
        """
        # 获取 TaskPool 的事件循环
        if hasattr(self._pool, '_loop') and self._pool._loop is not None:
            # 确保是真正的事件循环对象
            loop = self._pool._loop
            if isinstance(loop, asyncio.AbstractEventLoop):
                # 任务内部调用同步 API 会等自己所属的循环，永久死锁
                if threading.current_thread() is getattr(self._pool, '_loop_thread', None):
                    coro.close()
                    raise RuntimeError(
                        "TaskScheduler sync API cannot be called from inside a "
                        "task running on the pool's event loop; use the *_async "
                        "method instead."
                    )
                future = asyncio.run_coroutine_threadsafe(coro, loop)
                return future.result()

        # 降级方案：创建临时事件循环
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            return loop.run_until_complete(coro)
        finally:
            loop.close()

    def _start_scheduler_thread(self) -> None:
        """启动调度器线程

        设计模式: Thread Pattern - 独立线程处理周期任务扫描
        """

        def run_scheduler():
            # 创建新的事件循环用于调度线程
            thread_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(thread_loop)
            try:
                thread_loop.run_until_complete(self._scheduler_loop())
            finally:
                try:
                    thread_loop.close()
                except Exception:
                    pass

        self._scheduler_thread = threading.Thread(
            target=run_scheduler,
            daemon=True,
            name="TaskScheduler"
        )
        self._scheduler_thread.start()

    async def _scheduler_loop(self) -> None:
        """调度循环（仅用于未启用 PeriodicTaskManager 的降级路径）

        启用 PeriodicTaskManager 时，周期任务由管理器自己的 ``_scheduler_loop``
        驱动，本循环不做任何调度，避免同一任务被两条循环重复提交。

        设计模式: Scheduler Pattern - 定期扫描调度
        """
        while self._running and not self._stop_event.is_set():
            try:
                now = datetime.now()

                if not self._periodic_manager:
                    # 使用本地存储的周期任务
                    for task_id, periodic_task in list(self._periodic_tasks.items()):
                        if periodic_task.is_paused:
                            continue

                        if periodic_task.next_run and periodic_task.next_run <= now:
                            # 更新执行信息
                            periodic_task.run_count += 1
                            periodic_task.last_run = now

                            # 计算下次执行时间
                            if periodic_task.cron_expr and periodic_task.cron_obj:
                                periodic_task.next_run = periodic_task.cron_obj.next(after=now)
                            else:
                                periodic_task.next_run = now + timedelta(seconds=periodic_task.interval_seconds)

                            # 执行任务（max_runs=1 时也必须先提交首次执行）
                            exec_task_id = f"EXEC_{task_id}_{periodic_task.run_count}_{uuid.uuid4().hex[:4]}"
                            self._pool.submit(
                                periodic_task.data,
                                exec_task_id,
                                periodic_task.priority,
                                group=periodic_task.group,
                            )

                            # 检查是否达到最大执行次数
                            if periodic_task.max_runs and periodic_task.run_count >= periodic_task.max_runs:
                                del self._periodic_tasks[task_id]

                await asyncio.sleep(self._config.scan_interval)

            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(self._config.scan_interval)

    def shutdown(self, graceful: bool = True, timeout: float = 30) -> None:
        """关闭调度器

        ``_lifecycle_lock`` 与 ``_shutting_down`` 让停机期间的并发提交要么排队
        等停机结束，要么拿到明确异常，而不是在 ``start()`` 里把 ``_stop_event``
        重新清空、复活一条仍在扫描的旧调度线程。

        Args:
            graceful: 是否优雅关闭，等待当前任务完成
            timeout: 优雅关闭超时时间（秒）

        设计模式: Template Method Pattern - 定义关闭流程
        """
        with self._lifecycle_lock:
            if self._shutting_down:
                return
            self._shutting_down = True
            try:
                self._shutdown(graceful, timeout)
            finally:
                self._shutting_down = False

    def _shutdown(self, graceful: bool, timeout: float) -> None:
        self._running = False
        self._stop_event.set()

        if self._scheduler_thread and self._scheduler_thread.is_alive():
            self._scheduler_thread.join(timeout=SCHEDULER_JOIN_TIMEOUT)
        if self._scheduler_thread is not None and not self._scheduler_thread.is_alive():
            self._scheduler_thread = None

        # 停机摘要所需数据必须在停止组件前采集；延迟队列由 TaskPool 在停机
        # 尾部统一汇总，这里只报告仍在运行的周期调度，避免重复告警
        periodic_pending = 0
        if self._periodic_manager:
            try:
                stats = self._run_async(self._periodic_manager.get_stats())
                periodic_pending = stats.get("active_tasks", 0)
            except Exception:
                pass
            self._run_async(self._periodic_manager.stop())

        if periodic_pending:
            periodic_durable = (
                self._config.enable_periodic_manager
                and self._config.enable_persistence
                and self._config.storage_type != StorageType.MEMORY
            )
            if periodic_durable:
                info(
                    f"Shutdown summary: {periodic_pending} periodic schedule(s) "
                    "remain persisted and will continue after restart"
                )
            else:
                warning(
                    f"Shutdown summary: {periodic_pending} periodic schedule(s) "
                    "are memory-only and will not continue after process exit"
                )

        if self._time_wheel:
            # 未到期的任务交还延时队列：时间轮是纯内存结构，直接 stop 会把它们
            # 静默丢弃（存储里只剩 PENDING 记录，内存模式下再无人推进）
            remaining = self._run_async(self._time_wheel.drain())
            for wheel_task in remaining:
                # 轮内任务应仍为 PENDING；取消/删除竞态下可能已终态，
                # 此时 retry 会把终态任务重置回 PENDING，等于复活已取消任务。
                status = self._run_async(
                    self._pool.get_status_async(wheel_task.task_id)
                )
                if status != TaskStatus.PENDING.value:
                    continue
                delay = max(0.0, wheel_task.execute_at - time.time())
                self._run_async(self._pool.retry_async(wheel_task.task_id, delay))
            if remaining:
                debug(f"Drained {len(remaining)} time wheel task(s) back to delayed queue")

            self._run_async(self._time_wheel.stop())

        self._pool.shutdown(graceful, timeout)

    def __enter__(self):
        """上下文管理器入口

        设计模式: Context Manager Pattern - 支持with语句
        """
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.shutdown()

    def _ensure_running(self) -> None:
        """确保调度器正在运行

        停机过程中不允许惰性重启：``start()`` 会重建管理器并清空 ``_stop_event``，
        那会把尚未退出的旧调度线程重新唤醒，同一周期任务被双份提交。

        设计模式: Lazy Initialization Pattern - 按需启动
        """
        if not self._running:
            if self._shutting_down:
                raise RuntimeError("TaskScheduler is shutting down")
            self.start()

    def _warn_if_periodic_not_durable(self) -> None:
        """注册周期任务时提示「重启后会丢失」的降级配置

        静默丢失周期调度是基础设施库最不应该出现的行为，因此这里在首次注册
        周期任务时输出一次明确的告警，而不是让用户重启后才发现任务消失。
        """
        if self._persistence_warning_emitted:
            return

        if not self._config.enable_periodic_manager:
            message = (
                "Periodic task registered in fallback mode "
                "(enable_periodic_manager=False); it is stored in memory only "
                "and will be LOST after restart."
            )
        elif not self._config.enable_persistence:
            message = (
                "Periodic task registered with enable_persistence=False; it will be "
                "LOST after restart. Set SchedulerConfig(enable_persistence=True) and "
                "storage_type='sqlite' or 'redis' to persist it."
            )

        elif self._config.storage_type == StorageType.MEMORY:
            message = (
                "Periodic task registered with storage_type='memory'; it will be "
                "LOST after restart (in-memory store cannot be recovered). Use "
                "storage_type='sqlite' or 'redis' for periodic task persistence."
            )
        else:
            return

        warning(message)
        self._persistence_warning_emitted = True

    # ========== 延时任务 API ==========

    def _reject_dependency_args(
            self,
            depends_on: Optional[str],
            parent_trigger: Optional[str],
            parent_task_id: Optional[str] = None,
    ) -> None:
        """延迟/周期入口不建立依赖：提升时不检查父状态，语义会静默失效。"""
        if (
                depends_on is not None
                or parent_trigger is not None
                or parent_task_id is not None
        ):
            raise InvalidTaskFieldError(
                "depends_on",
                "is not supported by delayed or periodic submissions",
            )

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

    def submit_delayed(
            self,
            data: Dict[str, Any],
            delay_seconds: float,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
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
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """提交延时任务

        Args:
            data: 任务数据
            delay_seconds: 延迟秒数
            task_id: 任务ID（可选，自动生成）
            priority: 优先级
            ttl: 结果保留期（秒，终态后按完成时间计算）
            group: 业务分组
            task_type: 业务类型（v1.7）
            batch_id: 业务批次 ID（v1.7）
            session_id: 会话 ID（v1.14）
            agent_id: 智能体 ID（v1.14 P2）
            agent_version: 智能体版本（v1.14 P2）
            tags: 业务标签（v1.7）
            metadata: 业务元数据（v1.7）
            max_retries: 单任务重试次数覆盖（v1.7）
            retry_delay: 单任务重试间隔覆盖（v1.7）
            idempotency_key: 幂等键（v1.7）；启用时跳过时间轮，
                直接走存储层原子幂等提交
            idempotency_ttl: 幂等记录存活时间（秒），缺省取 SchedulerConfig.idempotency_ttl

        Returns:
            任务ID

        设计模式: Delegation Pattern - 委托给TaskPool
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._reject_dependency_args(depends_on, parent_trigger)
        self._ensure_running()
        if self._time_wheel and delay_seconds > 0 and idempotency_key is None:
            return self._run_async(self._submit_delayed_via_time_wheel(
                data, delay_seconds, task_id, priority, ttl, group,
                task_type=task_type, batch_id=batch_id, session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
                tags=tags,
                metadata=metadata, max_retries=max_retries,
                retry_delay=retry_delay,
                max_cost=max_cost, max_tokens=max_tokens,
            ))
        return self._pool.submit(
            data,
            task_id=task_id,
            priority=priority,
            delay=delay_seconds,
            ttl=ttl,
            group=group,
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            tags=tags,
            metadata=metadata,
            max_retries=max_retries,
            retry_delay=retry_delay,
            idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )

    async def submit_delayed_async(
            self,
            data: Dict[str, Any],
            delay_seconds: float,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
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
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """提交延时任务（异步版本）；参数语义同 :meth:`submit_delayed`。

        设计模式: Delegation Pattern - 委托给TaskPool
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._reject_dependency_args(depends_on, parent_trigger)
        self._ensure_running()
        if self._time_wheel and delay_seconds > 0 and idempotency_key is None:
            return await self._submit_delayed_via_time_wheel(
                data, delay_seconds, task_id, priority, ttl, group,
                task_type=task_type, batch_id=batch_id, session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
                tags=tags,
                metadata=metadata, max_retries=max_retries,
                retry_delay=retry_delay,
                max_cost=max_cost, max_tokens=max_tokens,
            )
        return await self._pool.submit_async(
            data,
            task_id=task_id,
            priority=priority,
            delay=delay_seconds,
            ttl=ttl,
            group=group,
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            tags=tags,
            metadata=metadata,
            max_retries=max_retries,
            retry_delay=retry_delay,
            idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )

    def submit_at(
            self,
            data: Dict[str, Any],
            execute_at: datetime,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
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
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """在指定时间点执行任务

        Args:
            data: 任务数据
            execute_at: 执行时间点
            task_id: 任务ID（可选，自动生成）
            priority: 优先级
            ttl: 结果保留期（秒，终态后按完成时间计算）

        Returns:
            任务ID

        设计模式: Adapter Pattern - 将时间点转换为延迟秒数
        """
        delay_seconds = max(0.0, (execute_at - datetime.now()).total_seconds())
        return self.submit_delayed(
            data, delay_seconds, task_id, priority, ttl, group,
            rate_limit_key=rate_limit_key,
            task_type=task_type, batch_id=batch_id, session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            tags=tags,
            metadata=metadata, max_retries=max_retries,
            retry_delay=retry_delay, idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            depends_on=depends_on, parent_trigger=parent_trigger,
            max_cost=max_cost, max_tokens=max_tokens,
        )

    async def submit_at_async(
            self,
            data: Dict[str, Any],
            execute_at: datetime,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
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
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """在指定时间点执行任务（异步版本）"""
        delay_seconds = max(0.0, (execute_at - datetime.now()).total_seconds())
        return await self.submit_delayed_async(
            data, delay_seconds, task_id, priority, ttl, group,
            rate_limit_key=rate_limit_key,
            task_type=task_type, batch_id=batch_id, session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            tags=tags,
            metadata=metadata, max_retries=max_retries,
            retry_delay=retry_delay, idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            depends_on=depends_on, parent_trigger=parent_trigger,
            max_cost=max_cost, max_tokens=max_tokens,
        )

    async def _submit_delayed_via_time_wheel(
            self,
            data: Dict[str, Any],
            delay_seconds: float,
            task_id: Optional[str],
            priority: Union[int, TaskPriority],
            ttl: int,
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
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
    ) -> str:
        """通过时间轮提交延时任务

        任务先落库（PENDING）再进轮，到期时由 :meth:`_on_delayed_task_ready`
        入队——这样延时期间任务在存储里可见、可用 task_id 查询/取消。
        超过时间轮量程（槽位数 × tick × max_rounds）时退回 TaskPool 的延时队列。
        """
        created_id = await self._pool.create_pending_task_async(
            data, task_id, priority, ttl, group=group,
            task_type=task_type, batch_id=batch_id, session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
            tags=tags,
            metadata=metadata, max_retries=max_retries,
            retry_delay=retry_delay,
            max_cost=max_cost, max_tokens=max_tokens,
        )

        priority_value = priority.value if isinstance(priority, TaskPriority) else int(priority)
        slot = await self._time_wheel.add_task(
            created_id, priority_value, delay_seconds, data
        )

        if slot < 0:
            # 超出量程：退回延时队列，避免任务卡在已落库却永不入队的中间态
            await self._pool.retry_async(created_id, delay_seconds)

        return created_id

    async def _on_delayed_task_ready(
            self,
            task_id: str,
            priority: int,
            data: Optional[Dict] = None
    ) -> None:
        """时间轮任务到期回调：把已存在的任务入队

        任务在提交时已落库，这里只推进队列；等待期间被取消/删除的任务
        （状态不再是 PENDING）会被拒绝，不会补跑。

        Args:
            task_id: 任务ID
            priority: 优先级
            data: 任务数据

        设计模式: Callback Pattern - 时间轮回调通知
        """
        enqueued = await self._pool.enqueue_task_async(task_id)
        if not enqueued:
            debug(f"Delayed task {task_id} not enqueued (missing or not PENDING)")

    # ========== 周期任务 API ==========

    def submit_interval(
            self,
            data: Dict[str, Any],
            interval_seconds: float,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            run_immediately: bool = True,
            max_runs: Optional[int] = None,
            name: str = "",
            missed_policy: Optional[str] = None,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
    ) -> str:
        """按固定间隔周期执行任务

        Args:
            data: 任务数据
            interval_seconds: 执行间隔（秒）
            task_id: 任务ID（可选，自动生成）
            priority: 优先级
            run_immediately: 是否立即执行第一次
            max_runs: 最大执行次数（默认取 SchedulerConfig.default_max_runs）
            name: 任务名称
            missed_policy: 错过执行策略，默认取 SchedulerConfig.default_missed_policy
            group: 业务分组（可选），每次执行重新准入

        Returns:
            周期任务ID

        设计模式: Factory Pattern - 创建周期任务
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._reject_dependency_args(depends_on, parent_trigger)
        self._ensure_running()
        self._warn_if_periodic_not_durable()
        self._check_group(group)

        task_id = task_id or self._generate_task_id()
        priority_value = priority.value if isinstance(priority, TaskPriority) else priority
        max_runs = max_runs if max_runs is not None else self._config.default_max_runs
        missed_policy = missed_policy or self._config.default_missed_policy

        if self._periodic_manager:
            return self._run_async(
                self._periodic_manager.create_interval(
                    interval_seconds=interval_seconds,
                    task_data=data,
                    name=name or task_id,
                    priority=priority_value,
                    max_runs=max_runs,
                    missed_policy=missed_policy,
                    run_immediately=run_immediately,
                    task_id=task_id,
                    group=group,
                )
            )

        now = datetime.now()
        next_run = now if run_immediately else now + timedelta(seconds=interval_seconds)

        periodic_task = PeriodicTask(
            task_id=task_id,
            data=data,
            interval_seconds=interval_seconds,
            priority=priority_value,
            next_run=next_run,
            max_runs=max_runs,
            group=group,
        )

        self._periodic_tasks[task_id] = periodic_task

        if run_immediately:
            exec_task_id = f"EXEC_{task_id}_0_{uuid.uuid4().hex[:4]}"
            self._pool.submit(data, exec_task_id, priority, group=group)

        return task_id

    def submit_cron(
            self,
            data: Dict[str, Any],
            cron_expr: str,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            max_runs: Optional[int] = None,
            name: str = "",
            missed_policy: Optional[str] = None,
            group: Optional[str] = None,
            rate_limit_key: Optional[str] = None,
            depends_on: Optional[str] = None,
            parent_trigger: Optional[str] = None,
    ) -> str:
        """
        按Cron表达式周期执行任务

        Args:
            data: 任务数据
            cron_expr: Cron表达式，如 "0 9 * * *" 表示每天9点
            task_id: 任务ID（可选，自动生成）
            priority: 优先级
            max_runs: 最大执行次数（默认取 SchedulerConfig.default_max_runs）
            name: 任务名称
            missed_policy: 错过执行策略，默认取 SchedulerConfig.default_missed_policy
            group: 业务分组（可选），每次执行重新准入

        Returns:
            周期任务ID

        设计模式: Factory Pattern - 创建Cron任务
        """
        group = resolve_group_alias(group, rate_limit_key)
        self._reject_dependency_args(depends_on, parent_trigger)
        self._ensure_running()
        self._warn_if_periodic_not_durable()
        self._check_group(group)

        if not CronParser.is_valid(cron_expr):
            raise ValueError(f"Invalid cron expression: {cron_expr}")

        task_id = task_id or self._generate_task_id()
        priority_value = priority.value if isinstance(priority, TaskPriority) else priority
        max_runs = max_runs if max_runs is not None else self._config.default_max_runs
        missed_policy = missed_policy or self._config.default_missed_policy

        if self._periodic_manager:
            return self._run_async(
                self._periodic_manager.create_cron(
                    cron_expr=cron_expr,
                    task_data=data,
                    name=name or task_id,
                    priority=priority_value,
                    max_runs=max_runs,
                    missed_policy=missed_policy,
                    task_id=task_id,
                    group=group,
                )
            )

        cron_obj = CronParser.parse(cron_expr)
        next_run = cron_obj.next()

        periodic_task = PeriodicTask(
            task_id=task_id,
            data=data,
            interval_seconds=0,
            priority=priority_value,
            cron_expr=cron_expr,
            cron_obj=cron_obj,
            next_run=next_run,
            max_runs=max_runs,
            group=group,
        )

        self._periodic_tasks[task_id] = periodic_task

        return task_id

    def cancel_periodic(self, task_id: str) -> bool:
        """取消周期任务

        Args:
            task_id: 周期任务ID

        Returns:
            是否成功取消

        设计模式: Command Pattern - 取消任务命令
        """
        if self._periodic_manager:
            return self._run_async(self._periodic_manager.delete_task(task_id))

        if task_id in self._periodic_tasks:
            del self._periodic_tasks[task_id]
            return True

        return False

    def pause_periodic(self, task_id: str) -> bool:
        """暂停周期任务

        Args:
            task_id: 周期任务ID

        Returns:
            是否成功暂停
        """
        if self._periodic_manager:
            return self._run_async(self._periodic_manager.pause(task_id))

        if task_id in self._periodic_tasks:
            self._periodic_tasks[task_id].is_paused = True
            return True

        return False

    def resume_periodic(self, task_id: str) -> bool:
        """恢复周期任务

        Args:
            task_id: 周期任务ID

        Returns:
            是否成功恢复
        """
        if self._periodic_manager:
            return self._run_async(self._periodic_manager.resume(task_id))

        if task_id in self._periodic_tasks:
            task = self._periodic_tasks[task_id]
            task.is_paused = False
            task.next_run = datetime.now()
            return True

        return False

    def get_periodic_tasks(self) -> List[Dict[str, Any]]:
        """获取所有周期任务

        Returns:
            周期任务信息列表

        设计模式: Iterator Pattern - 遍历周期任务
        """
        if self._periodic_manager:
            return self._run_async(self._periodic_manager.list_tasks())

        return [
            {
                "task_id": task.task_id,
                "name": getattr(task, 'name', task.task_id),  # 添加 name 字段
                "interval_seconds": task.interval_seconds,
                "cron_expr": task.cron_expr,
                "priority": task.priority,
                "next_run": task.next_run.isoformat() if task.next_run else None,
                "last_run": task.last_run.isoformat() if task.last_run else None,
                "run_count": task.run_count,
                "is_paused": task.is_paused,
                "max_runs": task.max_runs,
                "created_at": task.created_at.isoformat()
            }
            for task in self._periodic_tasks.values()
        ]

    def get_periodic_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取单个周期任务详情

        Args:
            task_id: 周期任务ID

        Returns:
            周期任务信息，不存在则返回None
        """
        if self._periodic_manager:
            return self._run_async(self._periodic_manager.get_task(task_id))

        task = self._periodic_tasks.get(task_id)
        if not task:
            return None

        return {
            "task_id": task.task_id,
            "name": getattr(task, 'name', task.task_id),  # 添加 name 字段
            "interval_seconds": task.interval_seconds,
            "cron_expr": task.cron_expr,
            "priority": task.priority,
            "next_run": task.next_run.isoformat() if task.next_run else None,
            "last_run": task.last_run.isoformat() if task.last_run else None,
            "run_count": task.run_count,
            "is_paused": task.is_paused,
            "max_runs": task.max_runs,
            "created_at": task.created_at.isoformat()
        }

    # ========== 辅助方法 ==========

    def _generate_task_id(self) -> str:
        """生成周期任务ID

        Returns:
            唯一任务ID

        设计模式: Factory Pattern - 生成唯一标识
        """
        timestamp = datetime.now().strftime('%Y%m%d%H%M%S')
        random_suffix = random.randint(100000, 999999)
        return f"PRD_{timestamp}_{random_suffix}"

    # ========== 委托给 TaskPool 的方法 ==========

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
            rate_limit_key: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> str:
        """提交即时任务

        Args:
            data: 任务数据
            task_id: 任务ID（可选）
            priority: 优先级
            delay: 延迟执行时间（秒）
            ttl: 结果保留期（秒，终态后按完成时间计算）
            parent_task_id: 父任务ID（可选）；``parent_trigger="success"`` 时作为依赖父
            parent_trigger: 父触发方式，``none``（默认）或 ``success``
            depends_on: ``parent_task_id`` + ``parent_trigger="success"`` 的语法糖
            resume_from_checkpoint: 是否从该 task_id 遗留的 checkpoint 续跑
            group: 业务分组（可选）
            rate_limit_key: ``group`` 的别名（可选）
            max_cost: 成本上限（可选）
            max_tokens: token 总量上限（可选）

        Returns:
            任务ID

        设计模式: Delegation Pattern - 委托给TaskPool
        """
        return self._pool.submit(
            data, task_id=task_id, priority=priority, delay=delay, ttl=ttl,
            parent_task_id=parent_task_id,
            resume_from_checkpoint=resume_from_checkpoint,
            group=group, rate_limit_key=rate_limit_key,
            parent_trigger=parent_trigger, depends_on=depends_on,
            retry_policy=retry_policy,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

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
            rate_limit_key: Optional[str] = None,
            parent_trigger: Optional[str] = None,
            depends_on: Optional[str] = None,
            retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> str:
        """提交即时任务（异步版本）"""
        return await self._pool.submit_async(
            data, task_id=task_id, priority=priority, delay=delay, ttl=ttl,
            parent_task_id=parent_task_id,
            resume_from_checkpoint=resume_from_checkpoint,
            group=group, rate_limit_key=rate_limit_key,
            parent_trigger=parent_trigger, depends_on=depends_on,
            retry_policy=retry_policy,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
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
        """按顺序提交依赖链（同步）；语义见 :meth:`TaskPool.submit_chain`。"""
        return self._pool.submit_chain(
            steps,
            parent_task_id=parent_task_id,
            inject_parent_result=inject_parent_result,
            idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            group=group,
            rate_limit_key=rate_limit_key,
            max_cost=max_cost,
            max_tokens=max_tokens,
            chain_max_cost=chain_max_cost,
            chain_max_tokens=chain_max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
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
        """按顺序提交依赖链（异步）；语义见 :meth:`TaskPool.submit_chain`。"""
        return await self._pool.submit_chain_async(
            steps,
            parent_task_id=parent_task_id,
            inject_parent_result=inject_parent_result,
            idempotency_key=idempotency_key,
            idempotency_ttl=idempotency_ttl,
            group=group,
            rate_limit_key=rate_limit_key,
            max_cost=max_cost,
            max_tokens=max_tokens,
            chain_max_cost=chain_max_cost,
            chain_max_tokens=chain_max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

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

        任务创建与入队各只做一次批量写入，适合一次性投递大量任务的场景。

        Returns:
            实际提交成功的 task_id 列表
        """
        return self._pool.submit_many(
            tasks, priority, ttl, group, rate_limit_key,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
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
        """批量提交即时任务（异步版本）"""
        return await self._pool.submit_many_async(
            tasks, priority, ttl, group, rate_limit_key,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

    def wait_for_result(self, task_id: str, timeout: float = 300) -> Any:
        """等待任务完成并返回结果

        Args:
            task_id: 任务ID
            timeout: 超时时间（秒）

        Returns:
            任务执行结果

        Raises:
            TaskNotFoundError: 任务不存在
            TimeoutError: 等待超时
            Exception: 任务执行失败
        """
        return self._pool.wait_for_result(task_id, timeout)

    async def wait_for_result_async(self, task_id: str, timeout: float = 300) -> Any:
        """等待任务完成并返回结果（异步版本）"""
        return await self._pool.wait_for_result_async(task_id, timeout)

    def wait_all(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> List[Optional[Dict[str, Any]]]:
        """等待全部任务结束（同步），语义同 :meth:`TaskPool.wait_all`。"""
        return self._pool.wait_all(task_ids, timeout)

    async def wait_all_async(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> List[Optional[Dict[str, Any]]]:
        """等待全部任务结束（异步）；语义同 :meth:`TaskPool.wait_all_async`。"""
        return await self._pool.wait_all_async(task_ids, timeout)

    def wait_any(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """等待任一任务结束（同步），语义同 :meth:`TaskPool.wait_any`。"""
        return self._pool.wait_any(task_ids, timeout)

    async def wait_any_async(
            self,
            task_ids: List[str],
            timeout: Optional[float] = None,
    ) -> Optional[Dict[str, Any]]:
        """等待任一任务结束（异步）；语义同 :meth:`TaskPool.wait_any_async`。"""
        return await self._pool.wait_any_async(task_ids, timeout)

    async def iter_results_async(
            self,
            task_ids: Sequence[str],
            timeout: Optional[float] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        """流式等待任务结束（异步）；语义同 :meth:`TaskPool.iter_results_async`。"""
        stream = self._pool.iter_results_async(task_ids, timeout)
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
        """流式等待任务结束（同步迭代）；语义同 :meth:`TaskPool.as_completed`。"""
        return self._pool.as_completed(task_ids, timeout)

    def get_status(self, task_id: str) -> Optional[str]:
        """获取任务状态

        Args:
            task_id: 任务ID

        Returns:
            任务状态字符串，不存在返回None
        """
        return self._pool.get_status(task_id)

    async def get_status_async(self, task_id: str) -> Optional[str]:
        """获取任务状态（异步版本）"""
        return await self._pool.get_status_async(task_id)

    def get_result(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取任务结果

        Args:
            task_id: 任务ID

        Returns:
            任务结果字典，不存在返回None
        """
        return self._pool.get_result(task_id)

    async def get_result_async(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取任务结果（异步版本）"""
        return await self._pool.get_result_async(task_id)

    def get_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """获取完整任务信息

        Args:
            task_id: 任务ID

        Returns:
            任务信息字典，不存在返回None
        """
        return self._pool.get_task(task_id)

    def explain_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """解释任务当前状态（同步）；语义见 :meth:`TaskPool.explain_task`。"""
        return self._pool.explain_task(task_id)

    async def explain_task_async(
            self, task_id: str
    ) -> Optional[Dict[str, Any]]:
        """解释任务当前状态（异步）；语义见 :meth:`TaskPool.explain_task`。"""
        return await self._pool.explain_task_async(task_id)

    def task_exists(self, task_id: str) -> bool:
        """检查任务是否存在

        Args:
            task_id: 任务ID

        Returns:
            是否存在
        """
        return self._pool.task_exists(task_id)

    async def task_exists_async(self, task_id: str) -> bool:
        """检查任务是否存在（异步）

        Args:
            task_id: 任务ID

        Returns:
            是否存在
        """
        return await self._pool.task_exists_async(task_id)

    def list_task_events(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """按任务查询持久化事件（同步）"""
        return self._pool.list_task_events(
            task_id, after_sequence, limit, event_types
        )

    async def list_task_events_async(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """按任务查询持久化事件（异步）"""
        return await self._pool.list_task_events_async(
            task_id, after_sequence, limit, event_types
        )

    def list_events(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """跨任务查询持久化事件（同步）"""
        return self._pool.list_events(
            after_sequence, limit, event_types
        )

    async def list_events_async(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types=None,
    ):
        """跨任务查询持久化事件（异步）"""
        return await self._pool.list_events_async(
            after_sequence, limit, event_types
        )

    def get_event(self, event_id: str):
        """按事件 ID 读取持久化事件（同步）"""
        return self._pool.get_event(event_id)

    async def get_event_async(self, event_id: str):
        """按事件 ID 读取持久化事件（异步）"""
        return await self._pool.get_event_async(event_id)

    def latest_event_sequence(self) -> int:
        """已分配的最大事件序号（同步）"""
        return self._pool.latest_event_sequence()

    async def latest_event_sequence_async(self) -> int:
        """已分配的最大事件序号（异步）"""
        return await self._pool.latest_event_sequence_async()

    def purge_task_events(self, task_id: str) -> int:
        """删除某任务的全部持久化事件（同步）"""
        return self._pool.purge_task_events(task_id)

    async def purge_task_events_async(self, task_id: str) -> int:
        """删除某任务的全部持久化事件（异步）"""
        return await self._pool.purge_task_events_async(task_id)

    def register_event_consumer(
            self,
            name: str,
            handler,
            start_from: str = "latest",
    ) -> None:
        """注册持久化事件消费者（同步）"""
        self._pool.register_event_consumer(name, handler, start_from)

    async def register_event_consumer_async(
            self,
            name: str,
            handler,
            start_from: str = "latest",
    ) -> None:
        """注册持久化事件消费者（异步）"""
        await self._pool.register_event_consumer_async(
            name, handler, start_from
        )

    def unregister_event_consumer(self, name: str) -> None:
        """注销消费者（同步）；保留持久位点"""
        self._pool.unregister_event_consumer(name)

    async def unregister_event_consumer_async(self, name: str) -> None:
        """注销消费者（异步）；保留持久位点"""
        await self._pool.unregister_event_consumer_async(name)

    def reset_event_consumer(self, name: str, sequence: int) -> None:
        """显式回退/前跳消费者位点（同步）"""
        self._pool.reset_event_consumer(name, sequence)

    async def reset_event_consumer_async(
            self, name: str, sequence: int
    ) -> None:
        """显式回退/前跳消费者位点（异步）"""
        await self._pool.reset_event_consumer_async(name, sequence)

    def get_children(self, task_id: str) -> List[str]:
        """列出指定任务的子任务 ID（同步）"""
        return self._pool.get_children(task_id)

    async def get_children_async(self, task_id: str) -> List[str]:
        """列出指定任务的子任务 ID（异步）"""
        return await self._pool.get_children_async(task_id)

    def get_parent(self, task_id: str) -> Optional[str]:
        """获取指定任务的父任务 ID（同步）"""
        return self._pool.get_parent(task_id)

    async def get_parent_async(self, task_id: str) -> Optional[str]:
        """获取指定任务的父任务 ID（异步）"""
        return await self._pool.get_parent_async(task_id)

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

        Raises:
            ValueError: ``status`` 不是合法状态名
        """
        return self._pool.list_tasks(
            status, limit, offset, session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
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
        return await self._pool.list_tasks_async(
            status, limit, offset, session_id=session_id,
            agent_id=agent_id, agent_version=agent_version,
        )

    def cancel(self, task_id: str) -> bool:
        """取消任务

        先尝试取消周期任务，否则取消普通任务

        Args:
            task_id: 任务ID

        Returns:
            是否成功取消
        """
        if self._periodic_manager:
            task = self._run_async(self._periodic_manager.get_task(task_id))
            if task:
                return self.cancel_periodic(task_id)

        if task_id in self._periodic_tasks:
            return self.cancel_periodic(task_id)

        result = self._pool.cancel(task_id)
        if self._time_wheel:
            # 时间轮任务不在队列中，pool.cancel 只会标记状态；必须同时移出
            # 轮盘，否则会占住槽位直到原定到期时间，且停机 drain 时可能被
            # retry 重置回 PENDING（见 shutdown 中的状态检查）。
            self._run_async(self._time_wheel.cancel_task(task_id))
        return result

    def delete(self, task_id: str) -> bool:
        """删除任务

        Args:
            task_id: 任务ID

        Returns:
            是否成功删除
        """
        result = self._pool.delete(task_id)
        if self._time_wheel:
            self._run_async(self._time_wheel.cancel_task(task_id))
        return result

    def retry(self, task_id: str, delay: float = 0) -> bool:
        """重试失败的任务

        Args:
            task_id: 任务ID
            delay: 重试延迟（秒）

        Returns:
            是否成功重试
        """
        return self._pool.retry(task_id, delay)

    def update_priority(
            self, task_id: str, priority: Union[int, TaskPriority]
    ) -> bool:
        """修改 PENDING 任务优先级（同步）；语义见 :meth:`TaskPool.update_priority`。"""
        return self._pool.update_priority(task_id, priority)

    async def update_priority_async(
            self, task_id: str, priority: Union[int, TaskPriority]
    ) -> bool:
        """修改 PENDING 任务优先级（异步）；语义见 :meth:`TaskPool.update_priority`。"""
        return await self._pool.update_priority_async(task_id, priority)

    def signal(self, task_id: str, payload: Any = None) -> bool:
        """向等待中的任务发送信号（同步）

        仅对 ``waiting`` 状态生效，先到先得；重复 signal 或任务已结束
        返回 ``False``。

        Args:
            task_id: 任务ID
            payload: 任意可 JSON 序列化的唤醒数据

        Returns:
            是否成功唤醒并重新入队
        """
        return self._pool.signal(task_id, payload)

    async def signal_async(self, task_id: str, payload: Any = None) -> bool:
        """向等待中的任务发送信号（异步）"""
        return await self._pool.signal_async(task_id, payload)

    def cleanup_expired_waiting(self) -> int:
        """立即处理已超时的等待任务（同步），返回转为 failed 的数量"""
        return self._pool.cleanup_expired_waiting()

    async def cleanup_expired_waiting_async(self) -> int:
        """立即处理已超时的等待任务（异步）"""
        return await self._pool.cleanup_expired_waiting_async()

    def purge_completed(
            self,
            before: Union[datetime, float, str, None] = None,
            statuses: Optional[Iterable[Union[TaskStatus, str]]] = None,
    ) -> int:
        """立即清理终态任务（同步），语义同 ``TaskPool.purge_completed``。"""
        return self._pool.purge_completed(before, statuses)

    async def purge_completed_async(
            self,
            before: Union[datetime, float, str, None] = None,
            statuses: Optional[Iterable[Union[TaskStatus, str]]] = None,
    ) -> int:
        """立即清理终态任务（异步）。"""
        return await self._pool.purge_completed_async(before, statuses)

    def report_failure(self, task_id: str, reason: str, detail: str = "") -> bool:
        """按业务原因终结任务

        状态定为 ``FAILED`` 并记录 ``failure_reason``，不进入自动重试；
        仅对 RUNNING 状态生效。

        Args:
            task_id: 任务ID
            reason: 业务失败原因标识，如 ``qa_failed``
            detail: 可选补充说明

        Returns:
            是否成功终结任务
        """
        return self._pool.report_failure(task_id, reason, detail)

    async def report_failure_async(
            self, task_id: str, reason: str, detail: str = ""
    ) -> bool:
        """按业务原因终结任务（异步）"""
        return await self._pool.report_failure_async(task_id, reason, detail)

    def report_cost(
            self,
            task_id: str,
            tokens_in: int = 0,
            tokens_out: int = 0,
            api_calls: int = 0,
            estimated_cost: Optional[float] = None,
            currency: Optional[str] = None,
    ) -> bool:
        """累加任务成本并发布 ``task.cost_reported``（同步）"""
        return self._pool.report_cost(
            task_id,
            tokens_in=tokens_in,
            tokens_out=tokens_out,
            api_calls=api_calls,
            estimated_cost=estimated_cost,
            currency=currency,
        )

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
        return await self._pool.report_cost_async(
            task_id,
            tokens_in=tokens_in,
            tokens_out=tokens_out,
            api_calls=api_calls,
            estimated_cost=estimated_cost,
            currency=currency,
        )

    def get_cost_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务成本（同步）"""
        return self._pool.get_cost_summary(task_ids, session_id=session_id)

    async def get_cost_summary_async(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务成本（异步）"""
        return await self._pool.get_cost_summary_async(
            task_ids, session_id=session_id
        )

    def report_evaluation(
            self,
            task_id: str,
            score: float,
            labels: Optional[Iterable[str]] = None,
            evaluator: Optional[str] = "",
    ) -> bool:
        """写入任务评估结果并发布 ``task.evaluation_reported``（同步，v1.14）"""
        return self._pool.report_evaluation(
            task_id, score, labels=labels, evaluator=evaluator
        )

    async def report_evaluation_async(
            self,
            task_id: str,
            score: float,
            labels: Optional[Iterable[str]] = None,
            evaluator: Optional[str] = "",
    ) -> bool:
        """写入任务评估结果并发布 ``task.evaluation_reported``（异步，v1.14）"""
        return await self._pool.report_evaluation_async(
            task_id, score, labels=labels, evaluator=evaluator
        )

    def get_evaluation_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务评估结果（同步，v1.14）"""
        return self._pool.get_evaluation_summary(
            task_ids, session_id=session_id
        )

    async def get_evaluation_summary_async(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务评估结果（异步，v1.14）"""
        return await self._pool.get_evaluation_summary_async(
            task_ids, session_id=session_id
        )

    # ========== Checkpoint API ==========

    def save_checkpoint(self, task_id: str, state: Dict[str, Any]) -> int:
        """显式保存任务中间状态（同步）"""
        return self._pool.save_checkpoint(task_id, state)

    async def save_checkpoint_async(
            self, task_id: str, state: Dict[str, Any]
    ) -> int:
        """显式保存任务中间状态（异步）"""
        return await self._pool.save_checkpoint_async(task_id, state)

    def load_checkpoint(
            self,
            task_id: str,
            version: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取任务 checkpoint（同步）；``version`` 为 None 时读取最新版"""
        return self._pool.load_checkpoint(task_id, version)

    async def load_checkpoint_async(
            self,
            task_id: str,
            version: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取任务 checkpoint（异步）；``version`` 为 None 时读取最新版"""
        return await self._pool.load_checkpoint_async(task_id, version)

    def list_checkpoints(self, task_id: str) -> List[Dict[str, Any]]:
        """列出任务 checkpoint 历史摘要（同步，按版本号升序）"""
        return self._pool.list_checkpoints(task_id)

    async def list_checkpoints_async(
            self, task_id: str
    ) -> List[Dict[str, Any]]:
        """列出任务 checkpoint 历史摘要（异步，按版本号升序）"""
        return await self._pool.list_checkpoints_async(task_id)

    def rollback_checkpoint(
            self,
            task_id: str,
            version: Optional[int] = None,
            reason: Optional[str] = None,
            delay: float = 0,
    ) -> bool:
        """回退终态任务到指定 checkpoint 版本并重新入队（同步）"""
        return self._pool.rollback_checkpoint(
            task_id, version, reason, delay
        )

    async def rollback_checkpoint_async(
            self,
            task_id: str,
            version: Optional[int] = None,
            reason: Optional[str] = None,
            delay: float = 0,
    ) -> bool:
        """回退终态任务到指定 checkpoint 版本并重新入队（异步）"""
        return await self._pool.rollback_checkpoint_async(
            task_id, version, reason, delay
        )

    # ========== Blackboard（本地上下文）API ==========

    def context_set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> None:
        """写入共享上下文（同步）"""
        self._pool.context_set(key, value, ttl, scope=scope)

    async def context_set_async(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> None:
        """写入共享上下文（异步）"""
        await self._pool.context_set_async(key, value, ttl, scope=scope)

    def context_get(
            self, key: str, *, scope: Optional[str] = None
    ) -> Optional[Any]:
        """读取共享上下文（同步）"""
        return self._pool.context_get(key, scope=scope)

    async def context_get_async(
            self, key: str, *, scope: Optional[str] = None
    ) -> Optional[Any]:
        """读取共享上下文（异步）"""
        return await self._pool.context_get_async(key, scope=scope)

    def context_delete(
            self, key: str, *, scope: Optional[str] = None
    ) -> bool:
        """删除共享上下文（同步）"""
        return self._pool.context_delete(key, scope=scope)

    async def context_delete_async(
            self, key: str, *, scope: Optional[str] = None
    ) -> bool:
        """删除共享上下文（异步）"""
        return await self._pool.context_delete_async(key, scope=scope)

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息

        Returns:
            统计信息字典，包含队列大小、任务计数、周期任务数量等
        """
        stats = self._pool.get_stats()

        if self._periodic_manager:
            periodic_stats = self._run_async(self._periodic_manager.get_stats())
            stats["periodic"] = periodic_stats
        else:
            stats["periodic_tasks_count"] = len(self._periodic_tasks)

        if self._time_wheel:
            stats["time_wheel"] = self._time_wheel.get_stats()

        return stats

    def get_metrics(self) -> Dict[str, Any]:
        """获取轻量监控快照（同步）

        透传任务池快照；周期任务/时间轮计数仍通过 ``get_stats()`` 获取。
        """
        return self._pool.get_metrics()

    async def get_metrics_async(self) -> Dict[str, Any]:
        """获取轻量监控快照（异步）"""
        return await self._pool.get_metrics_async()

    def snapshot(self) -> Dict[str, Any]:
        """面向展示的稳定运行时快照（同步）。"""
        return self._pool.snapshot()

    async def snapshot_async(self) -> Dict[str, Any]:
        """面向展示的稳定运行时快照（异步）。"""
        return await self._pool.snapshot_async()

    def on_metrics(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float = 1.0,
    ) -> MetricsSubscription:
        """订阅周期监控快照（同步）"""
        return self._pool.on_metrics(handler, interval)

    async def on_metrics_async(
            self,
            handler: Callable[[Dict[str, Any]], Any],
            interval: float = 1.0,
    ) -> MetricsSubscription:
        """订阅周期监控快照（异步）"""
        return await self._pool.on_metrics_async(handler, interval)

    def get_queue_size(self) -> int:
        """获取队列大小

        Returns:
            队列中的任务数量
        """
        return self._pool.get_queue_size()

    def get_health_status(self) -> Dict[str, Any]:
        """获取健康状态

        Returns:
            健康状态信息，包含存储、队列、系统状态
        """
        return self._pool.get_health_status()

    def pause(self) -> None:
        """暂停处理新任务"""
        self._pool.pause()

    def resume(self) -> None:
        """恢复处理新任务"""
        self._pool.resume()

    def clear_queue(self) -> None:
        """清空队列"""
        self._pool.clear_queue()

    @property
    def event_bus(self) -> EventBus:
        """事件总线（只读），可订阅自定义事件或通过 get_stats() 读取背压统计"""
        return self._pool.event_bus

    def on_created(self, handler: Callable) -> None:
        """注册任务创建回调

        Args:
            handler: 回调函数，签名为 async def handler(event: TaskEvent)
        """
        self._pool.on_created(handler)

    def on_started(self, handler: Callable) -> None:
        """注册任务开始回调"""
        self._pool.on_started(handler)

    def on_completed(self, handler: Callable) -> None:
        """注册任务完成回调"""
        self._pool.on_completed(handler)

    def on_failed(self, handler: Callable) -> None:
        """注册任务失败回调"""
        self._pool.on_failed(handler)

    def on_cancelled(self, handler: Callable) -> None:
        """注册任务取消回调"""
        self._pool.on_cancelled(handler)

    def on_progress(self, handler: Callable) -> None:
        """注册任务进度回调

        业务代码在 executor 中调用 ``report_progress()`` /
        ``report_progress_sync()`` 后，这里注册的处理器会收到 ``task.progress`` 事件。
        """
        self._pool.on_progress(handler)
