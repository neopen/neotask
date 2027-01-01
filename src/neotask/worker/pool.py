"""
Copyright (c) 2025 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: pool.py
@Description: Worker池 - 管理任务执行器，支持预取器
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Optional, cast

from neotask.common.constants import FailureReason, RequeueSource, SystemPriority
from neotask.common.error_codes import (
    DEFAULT_TRACEBACK_MAX_BYTES,
    TaskErrorCode,
    build_error_info,
)
from neotask.common.exceptions import NonRetryableError
from neotask.common.logger import debug, error, is_debug_enabled, warning
from neotask.core.budget import (
    build_budget_snapshot,
    build_task_budget_snapshot,
    reset_budget_provider,
    set_budget_provider,
)
from neotask.core.checkpoint import (
    CheckpointContext,
    reset_checkpoint_context,
    set_checkpoint_context,
)
from neotask.core.context import (
    TaskContext,
    reset_current_context,
    set_current_context,
)
from neotask.core.cost import (
    CostRecorder,
    reset_cost_recorder,
    set_cost_recorder,
)
from neotask.core.failure import (
    BusinessFailure,
    reset_failure_recorder,
    set_failure_recorder,
)
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.core.progress import (
    ProgressReporter,
    reset_progress_reporter,
    set_progress_reporter,
)
from neotask.core.signal import (
    SignalWaiter,
    TaskSuspended,
    reset_signal_waiter,
    set_signal_waiter,
)
from neotask.event.bus import EventBus
from neotask.executor.base import TaskExecutor
from neotask.lock.watchdog import LeaseState, LockLease, LockLostError
from neotask.models.config import GroupLimit
from neotask.models.retry import compute_retry_delay
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.queue.dead_letter import DeadLetterQueue, DeadLetterReason
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.base import TaskRepository
from neotask.utils.async_utils import run_uninterruptibly
from neotask.worker.group_gate import GroupGate
from neotask.worker.prefetcher import PrefetchConfig, PrefetchStrategy, TaskPrefetcher

# 任务失败重试会立即重新入队，而上一轮执行者此时可能仍在收尾、尚未释放任务
# 锁。取到重试副本的 worker 必须先短暂等待锁释放，不能直接把副本丢弃。
LOCK_CONTENTION_RETRIES = 5
LOCK_CONTENTION_RETRY_INTERVAL = 0.02
LOCK_CONTENTION_REQUEUE_DELAY = 0.5


@dataclass
class WorkerStats:
    """Worker统计信息"""
    worker_id: int
    active_tasks: int
    completed_tasks: int = 0
    failed_tasks: int = 0
    last_active: Optional[datetime] = None
    is_busy: bool = False


class WorkerPool:
    """Worker池

    管理多个worker协程，控制并发执行。

    支持两种模式：
    - 预取模式：使用 TaskPrefetcher 批量预取任务到本地队列
    - 直接模式：直接从共享队列获取任务
    """

    def __init__(
            self,
            executor: TaskExecutor,
            task_repo: TaskRepository,
            queue_scheduler: QueueScheduler,
            event_bus: EventBus,
            lifecycle_manager: TaskLifecycleManager,
            concurrency: int = 10,
            prefetch_size: int = 20,
            task_timeout: Optional[float] = None,
            lock_manager = None,
            enable_prefetch: bool = True,  # 新增：是否启用预取器
            node_id: str = "default",
            waiting_timeout: Optional[float] = None,
            group_limits: Optional[Dict[str, GroupLimit]] = None,
            group_limit_default: Optional[GroupLimit] = None,
            rate_limit_defer_interval: float = 0.05,
            error_traceback_max_bytes: int = DEFAULT_TRACEBACK_MAX_BYTES,
    ):
        self._executor = executor
        self._task_repo = task_repo
        self._queue = queue_scheduler
        self._event_bus = event_bus
        self._lifecycle = lifecycle_manager
        self._lock_manager = lock_manager
        self._concurrency = concurrency
        self._prefetch_size = prefetch_size
        self._task_timeout = task_timeout
        self._enable_prefetch = enable_prefetch
        self._node_id = node_id
        self._waiting_timeout = waiting_timeout
        # 分组准入在进程内生效；空配置时每次执行只多一次字典查找
        self._group_gate = GroupGate(group_limits, group_limit_default)
        self._group_defer_interval = rate_limit_defer_interval

        # 死信队列（由 TaskPool 注入，仅 Redis 模式下存在）
        self._dead_letter: Optional[DeadLetterQueue] = None

        self._workers: Dict[int, asyncio.Task] = {}
        self._running_tasks: Dict[str, asyncio.Task] = {}
        self._paused_execs: Dict[str, asyncio.Task] = {}
        self._worker_stats: Dict[int, WorkerStats] = {}
        # 信号量延迟到 start() 中创建：Python 3.8 的 asyncio.Semaphore 在构造时
        # 就会绑定当前线程的事件循环，在无循环的调用方线程里构造会抛 RuntimeError。
        self._semaphore: asyncio.Semaphore = cast(asyncio.Semaphore, None)
        self._running = False
        self._stop_task: Optional[asyncio.Task] = None
        # Worker 统计可能被调用方循环读取，使用线程锁
        self._lock = threading.Lock()

        # 重试配置
        self._max_retries = 3
        self._retry_delay = 1.0
        # v1.7 失败任务结构化错误中保存的堆栈上限（字节）；0 关闭
        self._error_traceback_max_bytes = max(0, int(error_traceback_max_bytes))
        # 已重新入队、仍在延迟窗口内等待执行的重试任务（监控用）
        self._pending_retries: set = set()

        # 预取器（仅在启用时创建）
        self._prefetcher: Optional[TaskPrefetcher] = None
        if enable_prefetch:
            prefetch_config = PrefetchConfig(
                prefetch_size=prefetch_size,
                local_queue_size=prefetch_size * 5,
                min_threshold=max(1, prefetch_size // 4),
                max_threshold=prefetch_size * 3,
                enable_batch_pop=True,
                strategy=PrefetchStrategy.HYBRID
            )
            self._prefetcher = TaskPrefetcher(
                queue_scheduler,
                prefetch_config,
                priority_resolver=self._resolve_task_priority,
            )

    async def start(self) -> None:
        """启动worker池"""
        if self._stop_task is not None:
            await run_uninterruptibly(self._stop_task)
            self._stop_task = None

        if self._running:
            return

        self._running = True

        # 信号量必须按当前事件循环重建（Python 3.8 构造时即绑定循环）
        self._semaphore = asyncio.Semaphore(self._concurrency)

        # 启动预取器
        if self._prefetcher:
            await self._prefetcher.start()
            debug(f"Prefetcher started with size={self._prefetcher._config.prefetch_size}")

        # 启动所有worker
        for i in range(self._concurrency):
            worker_task = asyncio.create_task(self._worker_loop(i))
            self._workers[i] = worker_task
            self._worker_stats[i] = WorkerStats(worker_id=i, active_tasks=0)

        debug(f"Started {self._concurrency} workers (prefetch={self._enable_prefetch})")

    async def stop(self, graceful: bool = True, timeout: float = 30) -> None:
        """停止worker池

        ``graceful=False``，以及优雅停机在 ``timeout`` 内没等完而转为强制取消时，
        在途任务会被判为 CANCELLED（终态），不消耗重试预算也不会被 reclaim 重排：
        已有副作用的任务需要调用方自行补偿。

        Args:
            graceful: 是否优雅停止（等待当前任务完成）
            timeout: 优雅停止超时时间
        """
        if self._stop_task is None:
            self._stop_task = asyncio.create_task(
                self._stop(graceful=graceful, timeout=timeout)
            )
        await run_uninterruptibly(self._stop_task)

    async def _stop(self, graceful: bool, timeout: float) -> None:
        # 1. 先停预取循环（不再把共享队列里的任务搬进本地队列），但保持 worker
        #    运行，让它们把本地队列里已预取的任务消费掉。
        #    如果先置 _running=False，worker 会立刻退出，本地残留任务只能等
        #    超时后回灌，优雅停机就会白等一个 timeout（默认 30s）。
        if self._prefetcher:
            await self._prefetcher.stop(graceful=False)
            if graceful and not await self._prefetcher.is_empty():
                await self._prefetcher.wait_until_empty(timeout)

        self._running = False

        # 2. 停机超时后本地队列可能仍有残留：放回共享队列，避免变成孤儿
        if self._prefetcher:
            drained = await self._prefetcher.drain_back(self._resolve_task_priority)
            if drained:
                debug(f"Drained {drained} prefetched task(s) back to shared queue")

        if graceful and self._running_tasks:
            # 等待当前任务完成
            try:
                await asyncio.wait_for(
                    asyncio.gather(*self._running_tasks.values(), return_exceptions=True),
                    timeout=timeout
                )
            except asyncio.TimeoutError:
                # 超时后强制取消
                for task in self._running_tasks.values():
                    if not task.done():
                        task.cancel()

        elif self._running_tasks:
            # 强制关闭：取消在途执行任务并回收其异常。否则这些 task 会在
            # stop() 返回后继续运行，与随后的存储连接关闭竞争写库，抛出
            # sqlite3.ProgrammingError 且因无人 await 而出现
            # "Task exception was never retrieved"（见 FINDINGS 2.1）。
            for task in self._running_tasks.values():
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self._running_tasks.values(), return_exceptions=True)

        # 取消所有worker
        for worker_id, worker_task in self._workers.items():
            if not worker_task.done():
                worker_task.cancel()

        # 等待worker完成
        if self._workers:
            await asyncio.gather(*self._workers.values(), return_exceptions=True)

        self._workers.clear()
        self._running_tasks.clear()
        self._paused_execs.clear()
        debug("All workers stopped")

    async def cancel_task(self, task_id: str) -> bool:
        """取消运行中的任务"""
        with self._lock:
            exec_task = self._running_tasks.get(task_id)
        if exec_task is not None:
            if exec_task.done():
                # 协程已结束（完成/失败/挂起）但 done 回调尚未清理运行表：
                # 交给调用方按生命周期状态处理，避免把 waiting 任务误报为已取消
                self._on_exec_task_done(task_id, exec_task)
                return False
            # 挂起中的任务可能尚未离开运行表：以存储状态为准，交给调用方
            # 通过生命周期取消，不能把 cancel 当成已生效
            task = await self._lifecycle.get_task(task_id, refresh=True)
            if task is None or task.status not in (
                TaskStatus.PENDING,
                TaskStatus.RUNNING,
            ):
                return False
            # 先落库取消终态，再中断执行。执行器若捕获/吞掉 CancelledError
            # 并继续返回，完成路径也会因终态检查而失败，不会把已取消任务改成成功。
            if not await self._lifecycle.cancel_task(task_id):
                return False
            # 兜底挂接回调：运行表也可能由外部直接登记（如测试/自定义调度），
            # 不能只依赖 worker 轮询清理（空队列退避最长 0.5s 才清理一次）
            exec_task.add_done_callback(
                lambda done_task: self._on_exec_task_done(task_id, done_task)
            )
            exec_task.cancel()
            return True
        return False

    async def pause_task(self, task_id: str) -> bool:
        """暂停正在执行的任务，保留检查点并中断当前执行。"""
        with self._lock:
            exec_task = self._running_tasks.get(task_id)
        if exec_task is None:
            return False
        if exec_task.done():
            self._on_exec_task_done(task_id, exec_task)
            return False
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if task is None or task.status not in (
            TaskStatus.PENDING,
            TaskStatus.RUNNING,
        ):
            return False
        if not await self._lifecycle.pause_task(task_id):
            return False
        with self._lock:
            self._paused_execs[task_id] = exec_task
        exec_task.add_done_callback(
            lambda done_task: self._on_exec_task_done(task_id, done_task)
        )
        exec_task.cancel()
        return True

    def _on_exec_task_done(self, task_id: str, exec_task: asyncio.Task) -> None:
        """任务协程结束后立即从运行表移除

        仅依赖 worker 轮询清理会受空队列指数退避影响（最长 0.5s），导致取消后
        ``active_count()`` 与 ``_running_tasks`` 长时间不一致。这里用 done 回调
        保证任务真正结束后登记立即可见地消失。
        """
        with self._lock:
            if self._running_tasks.get(task_id) is exec_task:
                self._running_tasks.pop(task_id, None)
            if self._paused_execs.get(task_id) is exec_task:
                self._paused_execs.pop(task_id, None)

    def active_count(self) -> int:
        """获取活跃worker数量"""
        return len(self._running_tasks)

    def pending_retry_count(self) -> int:
        """获取等待延迟重试的任务数量"""
        with self._lock:
            return len(self._pending_retries)

    def forget_pending_retry(self, task_id: str) -> None:
        """把任务从等待重试集合移除（取消/删除/开始执行时调用）"""
        with self._lock:
            self._pending_retries.discard(task_id)

    def _mark_pending_retry(self, task_id: str) -> None:
        with self._lock:
            self._pending_retries.add(task_id)

    def get_stats(self) -> Dict[int, WorkerStats]:
        """获取worker统计信息"""
        stats = self._worker_stats.copy()

        return stats

    def get_group_running(self) -> Dict[str, int]:
        """当前各分组执行中数量"""
        return self._group_gate.group_running()

    def get_group_deferrals(self) -> Dict[str, int]:
        """各分组累计因限流重新入队次数"""
        return self._group_gate.group_deferrals()

    def group_deferrals_total(self) -> int:
        """累计因限流重新入队次数（全分组合计）"""
        return self._group_gate.total_deferrals()

    def get_group_snapshot(self) -> Dict[str, Dict[str, Any]]:
        """分组门控调试快照"""
        return self._group_gate.snapshot()

    async def _resolve_task_priority(self, task_id: str) -> int:
        """还原任务的入队优先级；优先保留进程内的系统档提示"""
        override = self._queue.resolve_priority(task_id)
        if override is not None:
            return override
        task = await self._lifecycle.get_task(task_id)
        if task is None:
            return TaskPriority.NORMAL.value
        return task.priority.value

    async def _requeue_unstarted_task(
            self, task_id: str, attempts: int = 5, delay: float = 0
    ) -> bool:
        """把已出队但未能开始执行的任务放回队列。

        多进程共享 SQLite 时写锁竞争可能让 ``start_task`` 抛错；此时任务已经从
        队列移除却仍是 PENDING，若不重新入队就会永久滞留（无人执行也无法等待）。
        ``delay`` 用于锁后端故障这类需要退避的场景，避免立即重试形成忙循环。
        """
        try:
            priority = await self._resolve_task_priority(task_id)
        except Exception:  # noqa: BLE001 - 读失败时退回普通优先级
            priority = TaskPriority.NORMAL.value

        for attempt in range(1, attempts + 1):
            try:
                if await self._queue.push(task_id, priority, delay=delay):
                    warning(f"Re-queued unstarted task {task_id} (attempt {attempt})")
                    return True
                error(f"Re-queue task {task_id} rejected by queue (attempt {attempt}/{attempts})")
            except Exception as exc:  # noqa: BLE001
                error(f"Re-queue task {task_id} failed (attempt {attempt}/{attempts}): {exc}")
            await asyncio.sleep(0.1 * attempt)
        error(f"Gave up re-queueing task {task_id}; it stays PENDING and requires recovery")
        return False

    def set_retry_config(self, max_retries: int, retry_delay: float) -> None:
        """设置重试配置"""
        self._max_retries = max_retries
        self._retry_delay = retry_delay

    def set_dead_letter_queue(self, dead_letter: DeadLetterQueue) -> None:
        """注入死信队列（仅 Redis 模式下可用）"""
        self._dead_letter = dead_letter

    async def _send_to_dead_letter(
            self,
            task,
            reason: DeadLetterReason,
            error_msg: str,
            metadata: Optional[Dict] = None
    ) -> None:
        """投递任务到死信队列（未配置死信队列时静默跳过）"""
        if self._dead_letter is None:
            return
        try:
            await self._dead_letter.send(task, reason, error_msg, metadata)
        except Exception as e:
            warning(f"Failed to send task {task.task_id} to dead letter queue: {e}")

    async def _wait_for_queue(self, timeout: float) -> None:
        """空队列时等待新任务通知（超时兜底）"""
        waiter = getattr(self._queue, "wait_for_task", None)
        if waiter is None:
            await asyncio.sleep(timeout)
            return
        await waiter(timeout)

    async def _worker_loop(self, worker_id: int) -> None:
        """Worker主循环（支持预取器）"""
        debug(f"Worker {worker_id} started (prefetch={self._enable_prefetch})")
        consecutive_empty = 0

        while self._running:
            try:
                if self._prefetcher:
                    # ========== 预取模式 ==========
                    # 从预取器获取任务（非阻塞）
                    task_id = await self._prefetcher.get(timeout=0.1)

                    if task_id:
                        consecutive_empty = 0
                        # 执行任务
                        exec_task = asyncio.create_task(
                            self._execute_task(worker_id, task_id)
                        )
                        with self._lock:
                            self._running_tasks[task_id] = exec_task
                            self._worker_stats[worker_id].active_tasks += 1
                            self._worker_stats[worker_id].is_busy = True
                        exec_task.add_done_callback(
                            lambda task, tid=task_id: self._on_exec_task_done(tid, task)
                        )
                        # 保持每个 worker 只有一个在途执行任务：并发度由 worker
                        # 数量决定，运行表不会被整批调度撑大。
                        try:
                            await exec_task
                        except asyncio.CancelledError:
                            if not self._running:
                                raise
                    else:
                        # 本地队列为空：直接回到 get() 继续等待。get() 内部已
                        # 用 wait_for 阻塞到 timeout（默认 0.1s），空队列不会
                        # 忙旋；旧实现的额外指数退避（最长 0.5s）会让新任务在
                        # 预取器放入本地队列后仍要睡满退避才被取走，稀疏负载
                        # 延迟被放大数十倍（实测短任务关闭预取快 13 倍的主因之一）。
                        consecutive_empty = 0
                        continue

                else:
                    # ========== 直接模式（原有逻辑）==========
                    # 每次只取一个：任务均摊到各 worker，并发度由 worker 数量
                    # 决定；取整批会让单个 worker 独占队列、任务只能串行执行。
                    task_ids = await self._queue.pop(1)

                    if task_ids:
                        consecutive_empty = 0
                        for task_id in task_ids:
                            exec_task = asyncio.create_task(
                                self._execute_task(worker_id, task_id)
                            )
                            with self._lock:
                                self._running_tasks[task_id] = exec_task
                                self._worker_stats[worker_id].active_tasks += 1
                                self._worker_stats[worker_id].is_busy = True
                            exec_task.add_done_callback(
                                lambda task, tid=task_id: self._on_exec_task_done(tid, task)
                            )
                            # 逐个等待：批内任务执行完再取下一个，避免把整批
                            # 协程一次性压进运行表。
                            try:
                                await exec_task
                            except asyncio.CancelledError:
                                if not self._running:
                                    raise
                    else:
                        consecutive_empty += 1
                        sleep_time = min(0.01 * (1 << min(consecutive_empty, 6)), 0.5)
                        # 等待入队通知而不是纯睡眠：否则延时任务到期入队后，
                        # 最坏要等退避上限（0.5s）才会被取走。
                        await self._wait_for_queue(sleep_time)
                        continue

            except asyncio.CancelledError:
                break
            except BaseException as e:
                # 任务层已把执行器异常折算为失败；此处兜底任何漏网的
                # BaseException，避免单个 worker 任务杀死整个事件循环线程。
                error(f"Worker {worker_id} error: {type(e).__name__}: {e}")
                await asyncio.sleep(0.1)

        debug(f"Worker {worker_id} stopped")

    async def _execute_task(self, worker_id: int, task_id: str) -> None:
        """执行单个任务（支持看门狗和分布式锁）

        v1.0 增强：
        - 执行前获取分布式锁
        - 启动看门狗自动续期
        - 执行完成后释放锁

        ``_worker_stats.active_tasks`` 由调度循环自增，因此这里的锁与统计回收
        统一放在最外层 ``finally``：任务不存在、状态非 PENDING、锁被他人持有、
        ``start_task`` 失败等任一提前返回，以及任一 await 点被取消，都必须走
        同一份收尾。否则 ``active_tasks`` 只增不减、``is_busy`` 永久为真，
        supervisor 会把空闲 worker 判成挂起并反复重启，分布式锁与看门狗协程
        也会持续续期到远超 TTL 的时间，让该任务在其它节点永久无法认领。
        """
        async with self._semaphore:
            lock_key = f"task:{task_id}"
            lock_acquired = False
            lock_lost = False
            lock_fence: Optional[int] = None
            watchdog = None
            lease: Optional[LockLease] = None
            group: Optional[str] = None
            permit = False
            try:
                if is_debug_enabled():
                    debug(f"Worker {worker_id} executing task {task_id}")
                # 任务已开始执行，不再属于「等待重试」
                self.forget_pending_retry(task_id)

                # 获取任务
                task = await self._lifecycle.get_task(task_id)
                if not task:
                    warning(f"Task {task_id} not found")
                    return

                # 检查任务状态 - 只有 PENDING 的任务才能执行
                if task.status != TaskStatus.PENDING:
                    # 队列跨实例共享：本实例缓存可能是上次挂起时的 WAITING 副本，
                    # 而其它实例已 signal 成 PENDING，回查存储后再判定是否执行
                    fresh = await self._lifecycle.get_task(task_id, refresh=True)
                    if fresh is not None:
                        task = fresh
                    if task.status != TaskStatus.PENDING:
                        warning(f"Task {task_id} status is {task.status}, not PENDING, skipping")
                        return

                # ========== 分组的非阻塞准入 ==========
                # 饱和时带短延迟重新入队，保持 PENDING 且不占用 worker；
                # 重试/等待/超时口径均不受影响（执行阶段之外）。
                group = task.group
                if group and self._group_gate.has_limit(group):
                    if self._group_gate.try_acquire(group):
                        permit = True
                    else:
                        requeued = await self._queue.push(
                            task_id, task.priority.value,
                            delay=self._group_defer_interval,
                        )
                        if requeued:
                            self._group_gate.record_deferral(group)
                            return
                        # 队列已满/禁用：不能让任务滞留在队列外，退化为阻塞等待
                        await self._group_gate.acquire(group)
                        permit = True

                # ========== 获取分布式锁（防止重复执行）==========

                # 检查是否有锁管理器（Redis 模式下存在）
                if self._lock_manager:
                    # 不可续期的锁（内存锁）按「持有至 release」获取，
                    # 避免长任务在固定 TTL 到期后失去进程内互斥。
                    renewable = self._lock_renewable()
                    lock_ttl = 30 if renewable else None
                    try:
                        lock_acquired = await self._lock_manager.acquire(
                            lock_key, ttl=lock_ttl
                        )
                        if not lock_acquired:
                            # 失败重试副本可能被上一轮执行者持锁期间抢先出队：
                            # 短暂等待其释放锁，避免直接丢弃这份重试副本。
                            for _ in range(LOCK_CONTENTION_RETRIES):
                                await asyncio.sleep(LOCK_CONTENTION_RETRY_INTERVAL)
                                lock_acquired = await self._lock_manager.acquire(
                                    lock_key, ttl=lock_ttl
                                )
                                if lock_acquired:
                                    break
                        if not lock_acquired:
                            # 仍被其它执行者持有：任务已出队但未开始，必须放回
                            # 队列，否则它会永远停留在 PENDING 且无人执行。
                            warning(
                                f"Task {task_id} lock held by another executor; "
                                "re-queueing with delay"
                            )
                            await self._requeue_unstarted_task(
                                task_id, delay=LOCK_CONTENTION_REQUEUE_DELAY
                            )
                            return

                        if renewable:
                            from neotask.lock.watchdog import WatchDog
                            watchdog = WatchDog(
                                self._lock_manager, interval_ratio=0.3
                            )
                            lease = await watchdog.start(
                                lock_key, ttl=30, task_id=task_id
                            )
                        if self._lock_fencing():
                            lock_fence = self._lock_manager.get_fence(lock_key)
                    except Exception as e:
                        error(
                            f"Failed to acquire lock for task {task_id}: {e}; re-queueing"
                        )
                        # 锁后端暂时不可用时任务已出队，必须放回队列，否则它会一直
                        # 停在 PENDING 且无人执行。先尽力释放，避免半成功获取的锁
                        # 残留到 TTL 结束、让重新入队的副本再次拿不到锁。
                        try:
                            await self._lock_manager.release(lock_key)
                            # 已就地释放：清掉标记，避免外层 finally 二次释放，
                            # 那会误删其它节点刚拿到的同名锁
                            lock_acquired = False
                            watchdog = None
                        except Exception as release_err:
                            debug(
                                f"Failed to release lock {lock_key} after acquire error: "
                                f"{release_err}"
                            )
                        await self._requeue_unstarted_task(task_id, delay=0.5)
                        return
                else:
                    # 无锁管理器（内存模式），不需要锁
                    lock_acquired = True
                # ========== 锁获取完成 ==========

                # 开始执行 - 更新状态为 RUNNING。只有获取锁成功后，才调用 start_task
                if not lock_acquired:
                    return

                try:
                    success = await self._lifecycle.start_task(
                        task_id, self._node_id, lock_fence=lock_fence
                    )
                except Exception as exc:
                    # 存储暂时不可写（如 SQLite 跨进程写锁竞争）：任务已出队但尚未开始，
                    # 必须放回队列，否则该任务会永久停留在 PENDING 状态而无人执行。
                    error(f"Failed to start task {task_id}: {exc}; re-queueing")
                    await self._requeue_unstarted_task(task_id)
                    return
                if not success:
                    error(f"Failed to start task {task_id}")
                    return

                # 获取当前重试次数
                current_retry = task.retry_count

                recorder = BusinessFailure()
                cost_recorder = CostRecorder()
                try:
                    result = await self._execute_with_lease(
                        task, recorder, cost_recorder, lease
                    )

                    if recorder.triggered:
                        if recorder.retryable:
                            # 可重试业务失败：复用系统自动重试与死信链路
                            await self._handle_task_failure(
                                task_id,
                                recorder.message,
                                current_retry,
                                worker_id,
                                cost_recorder.payload() or None,
                                error_info=build_error_info(
                                    TaskErrorCode.BUSINESS_FAILURE,
                                    retryable=True,
                                ),
                                failure_reason=recorder.reason,
                                lock_fence=lock_fence,
                            )
                        else:
                            # 业务级失败：按登记原因收尾，不进入自动重试链路
                            await self._fail_business(
                                task_id, recorder, worker_id,
                                cost_recorder.payload() or None,
                                lock_fence=lock_fence,
                            )
                        return

                    cost = cost_recorder.payload() or None
                    cost_applied = await self._persist_cost(
                        task_id, cost, lock_fence=lock_fence
                    )
                    # 标记完成（强制关闭时存储连接可能已断开，降级为告警而非未捕获异常）
                    try:
                        completed = await self._lifecycle.complete_task(
                            task_id, result, cost=cost,
                            lock_fence=lock_fence,
                            cost_applied=cost_applied,
                        )
                    except Exception as save_err:
                        warning(
                            f"Failed to persist completion for task {task_id} "
                            f"(storage closing?): {save_err}"
                        )
                        # 单条结果无法落库（如结果不可 JSON 序列化）时不能让任务
                        # 永远停在 RUNNING：尽力改为 FAILED 并带上原因，唤醒等待方。
                        try:
                            await self._lifecycle.fail_task(
                                task_id,
                                f"Failed to persist task result: {save_err}",
                                lock_fence=lock_fence,
                            )
                        except Exception as fail_err:
                            debug(
                                f"Failed to mark task {task_id} as FAILED after "
                                f"completion persistence error: {fail_err}"
                            )
                        completed = False

                    if completed:
                        # 更新统计
                        self._worker_stats[worker_id].completed_tasks += 1
                        if is_debug_enabled():
                            debug(f"Worker {worker_id} completed task {task_id}")
                    else:
                        # 写入被拒：任务已由更新的执行者接管，本执行者的结果丢弃
                        await self._note_rejected_write(task_id, lock_fence)

                except LockLostError as lock_exc:
                    # 锁已丢失：执行结果不可信，不写终态/不投递 completed 事件，
                    # 也不释放可能已被他人持有的锁；按现有重试策略处理。
                    lock_lost = True
                    warning(f"Task {task_id} aborted: {lock_exc}")
                    await self._handle_task_failure(
                        task_id, str(lock_exc), current_retry, worker_id,
                        cost_recorder.payload() or None,
                        failure_reason=lock_exc.reason,
                        lock_fence=lock_fence,
                    )

                except asyncio.CancelledError:
                    if is_debug_enabled():
                        debug(f"Task {task_id} was cancelled")
                    if cost_recorder.reported:
                        try:
                            await self._lifecycle.apply_cost(
                                task_id, cost_recorder.payload(),
                                lock_fence=lock_fence,
                            )
                        except Exception as cost_err:
                            debug(f"Failed to persist cost for cancelled task {task_id}: {cost_err}")
                    with self._lock:
                        paused_cancel = (
                            self._paused_execs.get(task_id) is asyncio.current_task()
                        )
                        if paused_cancel:
                            self._paused_execs.pop(task_id, None)
                    if paused_cancel:
                        return
                    # 停机宽限期后可能对同一任务二次 cancel，收尾必须跑完，
                    # 否则任务停留在 RUNNING，只能等 ttl 兜底
                    await run_uninterruptibly(self._lifecycle.cancel_task(task_id))
                    return

                except TaskSuspended as suspended:
                    # 任务已持久化为 WAITING：不完成 future、不走重试，释放槽位后
                    # 由 signal 唤醒重新入队；finally 负责释放锁与 worker 统计。
                    if is_debug_enabled():
                        debug(
                            f"Task {task_id} suspended waiting for signal "
                            f"'{suspended.signal}'"
                        )
                    return

                except asyncio.TimeoutError:
                    err = f"Task execution timeout after {self._task_timeout}s"
                    error(f"Task {task_id} timeout: {err}")
                    await self._handle_task_failure(
                        task_id, err, current_retry, worker_id,
                        cost_recorder.payload() or None,
                        error_info=build_error_info(
                            TaskErrorCode.TASK_TIMEOUT,
                            retryable=False,
                            max_traceback_bytes=self._error_traceback_max_bytes,
                        ),
                        lock_fence=lock_fence,
                        requeue_priority=SystemPriority.TIMEOUT,
                        requeue_source=RequeueSource.TIMEOUT,
                    )

                except NonRetryableError as e:
                    await self._fail_non_retryable(
                        task_id,
                        e,
                        worker_id,
                        cost_recorder.payload() or None,
                        lock_fence=lock_fence,
                    )

                except Exception as e:
                    err = str(e)
                    error(f"Task {task_id} failed: {err}")
                    await self._handle_task_failure(
                        task_id, err, current_retry, worker_id,
                        cost_recorder.payload() or None,
                        error_info=build_error_info(
                            TaskErrorCode.HANDLER_ERROR,
                            exception=e,
                            retryable=True,
                            max_traceback_bytes=self._error_traceback_max_bytes,
                        ),
                        lock_fence=lock_fence,
                    )

                except BaseException as e:
                    # 执行器抛出 SystemExit/KeyboardInterrupt 等 BaseException 时，
                    # 若继续向上抛会经 worker 任务进入事件循环，直接杀死整个
                    # TaskPool 的事件循环线程，导致所有同步 API 永久阻塞。
                    # 这里统一折算为任务失败，让线程池保持可用。
                    err = f"{type(e).__name__}: {e}"
                    error(f"Task {task_id} aborted by {err}")
                    await self._handle_task_failure(
                        task_id, err, current_retry, worker_id,
                        cost_recorder.payload() or None,
                        error_info=build_error_info(
                            TaskErrorCode.EXECUTOR_ERROR,
                            exception=e,
                            retryable=True,
                            max_traceback_bytes=self._error_traceback_max_bytes,
                        ),
                        lock_fence=lock_fence,
                    )

            finally:
                # 分组名额必须在任何执行分支（成功/失败/取消/挂起/超时）释放
                if permit and group:
                    self._group_gate.release(group)

                # 统计回收是同步的，先做，保证不会被后续 await 期间的取消打断
                with self._lock:
                    stats = self._worker_stats[worker_id]
                    stats.active_tasks = max(0, stats.active_tasks - 1)
                    stats.is_busy = stats.active_tasks > 0
                    stats.last_active = datetime.now()

                # 看门狗与分布式锁必须成对回收：收尾期间被取消也不能半途放弃，
                # 否则锁会一直续期到 TTL 之后，任务被其它节点永久判为「执行中」
                cancelled = False
                if self._lock_manager:
                    if watchdog is not None:
                        try:
                            await run_uninterruptibly(watchdog.stop(lock_key))
                        except asyncio.CancelledError:
                            cancelled = True
                    if lock_acquired and not lock_lost:
                        try:
                            await run_uninterruptibly(
                                self._lock_manager.release(lock_key)
                            )
                        except asyncio.CancelledError:
                            cancelled = True
                if cancelled:
                    raise asyncio.CancelledError()

    async def _fail_business(
            self,
            task_id: str,
            recorder: BusinessFailure,
            worker_id: int,
            cost: Optional[Dict[str, Any]] = None,
            lock_fence: Optional[int] = None,
    ) -> None:
        """按业务登记的原因终结任务：状态为 FAILED，不消耗重试预算

        业务判定失败（如 ``qa_failed``）重试通常只是重复同样的输入与成本，
        因此直接定稿。也不投递死信：任务已可按 ``failure_reason`` 查询，
        与系统异常导致的重试耗尽区分开。

        Args:
            task_id: 任务ID
            recorder: 本次执行的失败登记器
            worker_id: 处理该任务的 worker 编号
            cost: 本次执行已上报的成本明细
            lock_fence: 本执行者持有的 fencing token
        """
        error_msg = recorder.message
        warning(f"Task {task_id} reported business failure: {error_msg}")
        cost_applied = await self._persist_cost(
            task_id, cost, lock_fence=lock_fence
        )
        failed = False
        try:
            error_code = (
                TaskErrorCode.BUDGET_EXCEEDED
                if str(recorder.reason or "").strip().lower()
                in {"budget_exceeded", "llm_budget_exceeded"}
                else TaskErrorCode.BUSINESS_FAILURE
            )
            failed = await self._lifecycle.fail_task(
                task_id,
                error_msg,
                failure_reason=recorder.reason,
                cost=cost,
                cost_applied=cost_applied,
                error_info=build_error_info(
                    error_code,
                    retryable=False,
                ),
                lock_fence=lock_fence,
            )
        except Exception as save_err:
            warning(
                f"Failed to persist business failure for task {task_id} "
                f"(storage closing?): {save_err}"
            )
        if failed:
            self._worker_stats[worker_id].failed_tasks += 1

    async def _fail_non_retryable(
            self,
            task_id: str,
            exc: NonRetryableError,
            worker_id: int,
            cost: Optional[Dict[str, Any]] = None,
            lock_fence: Optional[int] = None,
    ) -> None:
        """``NonRetryableError`` 直接终结：不重试、不进死信、不消耗重试计数。"""
        error_msg = str(exc)
        error(f"Task {task_id} failed with non-retryable error: {error_msg}")
        cost_applied = await self._persist_cost(
            task_id, cost, lock_fence=lock_fence
        )
        failed = False
        try:
            failed = await self._lifecycle.fail_task(
                task_id,
                error_msg,
                cost=cost,
                cost_applied=cost_applied,
                error_info=build_error_info(
                    TaskErrorCode.NON_RETRYABLE_ERROR,
                    exception=exc,
                    retryable=False,
                    max_traceback_bytes=self._error_traceback_max_bytes,
                ),
                lock_fence=lock_fence,
            )
        except Exception as save_err:
            warning(
                f"Failed to persist non-retryable failure for task {task_id} "
                f"(storage closing?): {save_err}"
            )
        if failed:
            self._worker_stats[worker_id].failed_tasks += 1

    async def _persist_cost(
            self,
            task_id: str,
            cost: Optional[Dict[str, Any]],
            *,
            lock_fence: Optional[int] = None,
    ) -> bool:
        """收尾前落库成本；预算越界由 lifecycle 单点终结任务。"""
        if not cost:
            return False
        try:
            applied = await self._lifecycle.apply_cost(
                task_id, cost, lock_fence=lock_fence
            )
        except Exception as cost_err:
            warning(
                f"Failed to persist cost for task {task_id}: {cost_err}"
            )
            return False
        return bool(applied)

    def _lock_renewable(self) -> bool:
        """锁是否支持续期；无法识别能力的自定义锁按可续期处理。"""
        lock = self._lock_manager
        if lock is None:
            return False
        capabilities = getattr(lock, "capabilities", None)
        return bool(getattr(capabilities, "renewable", False))

    async def _note_rejected_write(
            self, task_id: str, lock_fence: Optional[int]
    ) -> None:
        """终态写入被拒时记录原因，并统计过期 fence 丢弃次数。"""
        reason = self._lifecycle.pop_conflict_reason(task_id)
        if reason == FailureReason.STALE_FENCE:
            metrics = getattr(self._lock_manager, "metrics", None)
            if metrics is not None:
                metrics.record_stale_fence()
            warning(
                f"Task {task_id} result discarded: stale_fence "
                f"(fence={lock_fence})"
            )

    def _lock_fencing(self) -> bool:
        """锁是否提供 fencing token；不支持时终态写入不带 fence 校验。"""
        lock = self._lock_manager
        if lock is None:
            return False
        capabilities = getattr(lock, "capabilities", None)
        return bool(getattr(capabilities, "fencing", False))

    async def _execute_with_lease(
            self,
            task,
            recorder: BusinessFailure,
            cost_recorder: CostRecorder,
            lease: Optional[LockLease],
    ) -> Any:
        """执行任务；持有可续期锁时与租约丢失事件竞速。

        租约丢失后执行结果不可信：取消执行任务并抛出 ``LockLostError``，
        由调用方按 ``lock_lost`` 失败原因处理，避免旧结果覆盖新执行者。
        """
        if lease is None:
            return await self._execute_with_progress(
                task, recorder, cost_recorder
            )

        execution = asyncio.ensure_future(
            self._execute_with_progress(task, recorder, cost_recorder)
        )
        lost = asyncio.ensure_future(lease.lost_event.wait())
        try:
            await asyncio.wait(
                {execution, lost}, return_when=asyncio.FIRST_COMPLETED
            )
            if execution.done():
                result = execution.result()
                if lease.state in (
                        LeaseState.LOST, LeaseState.LOST_UNCERTAIN):
                    raise LockLostError(lease.key, lease.state)
                return result
            raise LockLostError(lease.key, lease.state)
        finally:
            lost.cancel()
            if not execution.done():
                execution.cancel()
            await asyncio.gather(execution, lost, return_exceptions=True)

    async def _execute_with_progress(
            self,
            task,
            recorder: BusinessFailure,
            cost_recorder: CostRecorder,
    ) -> Any:
        """执行任务，并向业务代码暴露进度/失败/成本上报钩子

        通过 ContextVar 绑定 :class:`ProgressReporter`、:class:`BusinessFailure`
        与 :class:`CostRecorder`，业务代码可在 executor 中调用
        ``report_progress()`` / ``report_progress_sync()``、``report_failure()``
        与 ``report_cost()``；同时把回调传给 ``execute_with_progress()``，
        自定义 executor 也可以直接使用该回调。

        Args:
            task: 待执行任务
            recorder: 本次执行的失败登记器，调用方在执行结束后读取登记结果
            cost_recorder: 本次执行的成本累加器，调用方在执行结束后读取成本
        """
        task_id = task.task_id

        async def progress_callback(
                progress: float,
                message: str = "",
                step: Optional[int] = None,
                total_steps: Optional[int] = None,
        ) -> None:
            await self._update_task_progress(
                task_id, progress, message, step, total_steps
            )

        async def executor_progress_callback(
                progress: float, message: str = ""
        ) -> None:
            """保持自定义 executor 的两参数回调契约。"""
            await progress_callback(progress, message)

        async def checkpoint_save(state: Dict[str, Any]) -> bool:
            return await self._lifecycle.save_checkpoint(task_id, state) > 0

        async def checkpoint_load(
                version: Optional[int] = None,
        ) -> Optional[Dict[str, Any]]:
            return await self._lifecycle.load_checkpoint(task_id, version)

        async def signal_suspend(
                signal: str,
                timeout: Optional[float],
                waiting_reason: Optional[str] = None,
                prompt: Optional[str] = None,
        ) -> bool:
            return await self._lifecycle.suspend_for_signal(
                task_id,
                signal,
                timeout,
                waiting_reason=waiting_reason,
                prompt=prompt,
            )

        async def signal_consume(signal: str) -> bool:
            return await self._lifecycle.consume_signal(task_id, signal)

        async def signal_reload() -> Optional[Task]:
            return await self._lifecycle.get_task(task_id, refresh=True)

        budget_baseline = build_task_budget_snapshot(task)
        budget_token = None
        if (
                budget_baseline["max_cost"] is not None
                or budget_baseline["max_tokens"] is not None
        ):
            def budget_snapshot() -> Dict[str, Any]:
                payload = cost_recorder.payload()
                return build_budget_snapshot(
                    estimated_cost=(
                        budget_baseline["estimated_cost"]
                        + float(payload.get("estimated_cost") or 0.0)
                    ),
                    tokens_in=(
                        budget_baseline["tokens_in"]
                        + int(payload.get("tokens_in") or 0)
                    ),
                    tokens_out=(
                        budget_baseline["tokens_out"]
                        + int(payload.get("tokens_out") or 0)
                    ),
                    max_cost=budget_baseline["max_cost"],
                    max_tokens=budget_baseline["max_tokens"],
                )

            budget_token = set_budget_provider(budget_snapshot)

        task_context_token = set_current_context(TaskContext.from_task(task))
        loop = asyncio.get_running_loop()
        reporter = ProgressReporter(progress_callback)
        token = set_progress_reporter(reporter)
        failure_token = set_failure_recorder(recorder)
        cost_token = set_cost_recorder(cost_recorder)
        signal_token = set_signal_waiter(
            SignalWaiter(
                task,
                signal_suspend,
                signal_consume,
                default_timeout=self._waiting_timeout,
                loop=loop,
                reload=signal_reload,
            )
        )
        checkpoint_token = None
        if self._lifecycle.checkpoint_enabled:
            checkpoint_token = set_checkpoint_context(
                CheckpointContext(
                    checkpoint_save,
                    checkpoint_load,
                    loop=loop,
                )
            )
        try:
            execution = self._executor.execute_with_progress(
                task.data,
                executor_progress_callback,
                executor_options=task.executor_options,
            )
            if self._task_timeout:
                return await asyncio.wait_for(execution, timeout=self._task_timeout)
            return await execution
        finally:
            if checkpoint_token is not None:
                reset_checkpoint_context(checkpoint_token)
            if budget_token is not None:
                reset_budget_provider(budget_token)
            reset_signal_waiter(signal_token)
            reset_cost_recorder(cost_token)
            reset_failure_recorder(failure_token)
            reset_progress_reporter(token)
            reset_current_context(task_context_token)

    async def _update_task_progress(
            self,
            task_id: str,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> None:
        """更新任务进度并发布 ``task.progress`` 事件

        进度更新是尽力而为的：任务不存在、已结束或存储暂时不可写时只记录 debug，
        不影响任务本身的执行结果。

        Args:
            task_id: 任务ID
            progress: 进度 (0.0 - 1.0)
            message: 进度消息
            step: 可选阶段序号（从 1 开始）
            total_steps: 可选阶段总数
        """
        try:
            updated = await self._lifecycle.update_progress(
                task_id, progress, message, step, total_steps
            )
            if updated and is_debug_enabled():
                stage = (
                    f" [{step}/{total_steps}]"
                    if step is not None and total_steps is not None else ""
                )
                debug(
                    f"Task {task_id} progress: "
                    f"{progress * 100:.1f}%{stage} - {message}"
                )
        except Exception as e:
            if is_debug_enabled():
                debug(f"Failed to update progress for task {task_id}: {e}")

    async def _stop_if_budget_terminated(self, task_id: str) -> bool:
        """成本落库已因预算越界终结任务时返回 True，避免继续重试/误报终态冲突。"""
        current = await self._lifecycle.get_task(task_id, refresh=True)
        if (
                current is not None
                and current.status == TaskStatus.FAILED
                and current.failure_reason == "budget_exceeded"
        ):
            debug(
                f"Task {task_id} already terminated by budget enforcement; "
                "skipping retry/failure handling"
            )
            return True
        return False

    async def _handle_task_failure(
            self,
            task_id: str,
            error_msg: str,
            retry_count: int,
            worker_id: int,
            cost: Optional[Dict[str, Any]] = None,
            error_info: Optional[Dict[str, Any]] = None,
            failure_reason: Optional[str] = None,
            lock_fence: Optional[int] = None,
            requeue_priority: Optional[int] = None,
            requeue_source: Optional[str] = None,
    ) -> None:
        """处理任务失败和重试（重试策略优先采用任务级覆盖）

        ``lock_fence`` 为本执行者持有的 fencing token：锁已被新执行者接管时，
        重试重置与终态写入都会被 CAS 拒绝，旧执行者不会复活或覆盖任务。
        """
        # 重新获取最新任务状态
        task = await self._lifecycle.get_task(task_id)
        if not task:
            return

        max_retries = (
            task.max_retries
            if task.max_retries is not None
            else self._max_retries
        )
        retry_delay = (
            task.retry_delay
            if task.retry_delay is not None
            else self._retry_delay
        )

        debug(f"Handling failure for task {task_id}, retry_count={retry_count}, max_retries={max_retries}")

        if retry_count < max_retries:
            # 需要重试
            new_retry_count = retry_count + 1

            debug(f"Retrying task {task_id} (attempt {new_retry_count}/{max_retries})")

            # 成本属于已经发生的消耗，重试前先落库，避免被下一轮覆盖；
            # 若成本触发预算越界，下面的 prepare_retry CAS 会失败并停止重试
            retry_cost_applied = await self._persist_cost(
                task_id, cost, lock_fence=lock_fence
            )
            if await self._stop_if_budget_terminated(task_id):
                return

            # 更新重试计数，重置状态为 PENDING（CAS：任务已被取消/完成时不再重试）
            if not await self._lifecycle.prepare_retry(
                    task_id, new_retry_count, error_msg,
                    max_retries=max_retries,
                    lock_fence=lock_fence,
                    failure_reason=failure_reason,
            ):
                await self._note_rejected_write(task_id, lock_fence)
                warning(
                    f"Task {task_id} cannot be retried: "
                    "status changed by another executor"
                )
                return

            # 重新入队（带延迟）；系统动作可指定保留档位，其余沿用用户优先级
            delay = compute_retry_delay(
                retry_delay,
                task.retry_backoff,
                new_retry_count,
                task.retry_max_delay,
            )
            if requeue_priority is None:
                requeued = await self._queue.push(
                    task_id, task.priority.value, delay=delay
                )
            else:
                requeued = await self._queue.push_internal(
                    task_id,
                    requeue_priority,
                    source=requeue_source or RequeueSource.RECOVERY,
                    delay=delay,
                )

            if not requeued:
                # 队列已满/禁用，无法重试，直接失败并投递死信
                err = f"{error_msg} (retry requeue failed: queue rejected task)"
                error(f"Task {task_id} cannot be requeued: {err}")
                failed = await self._lifecycle.fail_task(
                    task_id, err, allow_pending=True, cost=cost,
                    cost_applied=retry_cost_applied,
                    error_info=error_info, failure_reason=failure_reason,
                    lock_fence=lock_fence,
                )
                if not failed:
                    # CAS 失败说明任务已被其它执行者终结（成功或已投递死信），
                    # 这里再计数并投递会产生重复死信与统计漂移
                    await self._note_rejected_write(task_id, lock_fence)
                    warning(
                        f"Task {task_id} already finalized by another executor, "
                        "skip dead letter"
                    )
                    return
                self._worker_stats[worker_id].failed_tasks += 1
                # 死信保存的是落库后的快照（状态转换已改为影子对象写入）
                failed_task = await self._lifecycle.get_task(task_id) or task
                await self._send_to_dead_letter(
                    failed_task,
                    DeadLetterReason.MAX_RETRIES,
                    err,
                    metadata={
                        "node_id": self._node_id,
                        "worker_id": worker_id,
                        "failure_reason": failure_reason,
                    }
                )
                return

            if delay > 0:
                self._mark_pending_retry(task_id)
        else:
            # 超过最大重试次数，标记为失败
            debug(f"Task {task_id} exceeded max retries ({max_retries}), marking as FAILED")
            cost_applied = await self._persist_cost(
                task_id, cost, lock_fence=lock_fence
            )
            if await self._stop_if_budget_terminated(task_id):
                return
            failed = await self._lifecycle.fail_task(
                task_id, error_msg, cost=cost, cost_applied=cost_applied,
                error_info=error_info,
                failure_reason=failure_reason, lock_fence=lock_fence,
            )
            if not failed:
                await self._note_rejected_write(task_id, lock_fence)
                warning(
                    f"Task {task_id} already finalized by another executor, "
                    "skip dead letter"
                )
                return
            self._worker_stats[worker_id].failed_tasks += 1
            failed_task = await self._lifecycle.get_task(task_id) or task
            await self._send_to_dead_letter(
                failed_task,
                DeadLetterReason.MAX_RETRIES,
                error_msg,
                metadata={
                    "node_id": self._node_id,
                    "worker_id": worker_id,
                    "failure_reason": failure_reason,
                }
            )

    # ========== 预取器管理方法 ==========

    async def get_prefetcher_stats(self) -> Optional[Dict]:
        """获取预取器统计信息"""
        if self._prefetcher:
            return self._prefetcher.get_stats()
        return None

    async def reset_prefetcher_stats(self) -> None:
        """重置预取器统计"""
        if self._prefetcher:
            self._prefetcher.reset_stats()

    def is_prefetch_enabled(self) -> bool:
        """检查预取器是否启用"""
        return self._enable_prefetch and self._prefetcher is not None
