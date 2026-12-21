"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: reclaimer.py
@Description: 任务回收器 - 回收超时、孤儿、僵尸任务和锁
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple

from neotask.common.constants import EventType, RequeueSource, SystemPriority
from neotask.common.logger import warning
from neotask.event.bus import EventBus, TaskEvent
from neotask.lock.base import TaskLock
from neotask.lock.scanner import LockScanner, LockScannerConfig
from neotask.models.event import EventDraft
from neotask.models.retry import compute_retry_delay
from neotask.models.task import Task, TaskStatus
from neotask.queue.dead_letter import DeadLetterQueue, DeadLetterReason
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.base import TaskRepository
from neotask.utils.async_utils import run_uninterruptibly


class ReclaimReason(Enum):
    """回收原因"""
    TIMEOUT = "timeout"              # 执行超时
    ORPHAN = "orphan"                # 孤儿任务（节点宕机）
    STALE_LOCK = "stale_lock"        # 僵尸锁
    MAX_RETRIES = "max_retries"      # 超过重试次数
    CANCELLED = "cancelled"          # 已取消


@dataclass
class ReclaimResult:
    """回收结果"""
    task_id: str
    reason: ReclaimReason
    success: bool
    message: str = ""
    timestamp: float = field(default_factory=time.time)


@dataclass
class ReclaimerConfig:
    """回收器配置"""
    # 调度配置
    interval: float = 30.0               # 回收检查间隔（秒）
    max_reclaim_per_cycle: int = 100     # 每周期最大回收数量

    # 超时配置
    task_timeout: int = 300              # 任务超时时间（秒）
    lock_timeout: int = 30               # 锁超时时间（秒）
    node_heartbeat_timeout: int = 60     # 节点心跳超时（秒）

    # 回收策略
    enable_timeout_reclaim: bool = True      # 启用超时回收
    enable_orphan_reclaim: bool = True       # 启用孤儿回收
    enable_stale_lock_reclaim: bool = True   # 启用僵尸锁回收
    enable_auto_requeue: bool = True         # 启用自动重新入队

    # 锁扫描配置
    lock_scan_interval: float = 60.0         # 锁扫描间隔（秒）
    stale_lock_ttl_threshold: int = 300      # 僵尸锁TTL阈值（秒）

    # 重试配置
    max_retries: int = 3                     # 最大重试次数
    retry_delay: float = 1.0                 # 重试延迟（秒）


class TaskReclaimer:
    """任务回收器

    负责回收：
    - 超时未完成的任务
    - 孤儿任务（节点宕机）
    - 僵尸锁（通过内部 LockScanner）

    设计模式：Composite Pattern - 组合 LockScanner 实现锁清理

    使用示例：
        >>> reclaimer = TaskReclaimer(task_repo, queue, lock, event_bus)
        >>> await reclaimer.start()
        >>>
        >>> # 手动触发回收
        >>> results = await reclaimer.reclaim_now()
        >>>
        >>> # 获取统计
        >>> stats = reclaimer.get_stats()
    """

    def __init__(
        self,
        task_repo: TaskRepository,
        queue_scheduler: QueueScheduler,
        lock: Optional[TaskLock] = None,
        event_bus: Optional[EventBus] = None,
        config: Optional[ReclaimerConfig] = None,
        node_manager: Optional[Any] = None,
        dead_letter: Optional[DeadLetterQueue] = None,
        durable_events: bool = False,
        node_id: str = "",
    ):
        self._task_repo = task_repo
        self._queue = queue_scheduler
        self._lock = lock
        self._event_bus = event_bus
        self._config = config or ReclaimerConfig()
        self._node_manager = node_manager
        self._dead_letter = dead_letter
        self._durable_events = bool(durable_events)
        self._node_id = node_id
        self._orphan_reclaim_warned = False
        self._timeout_reclaim_warned = False

        self._running = False
        self._reclaim_loop_task: Optional[asyncio.Task] = None

        # 初始化锁扫描器（组合模式）
        self._lock_scanner: Optional[LockScanner] = None
        if lock is not None and self._config.enable_stale_lock_reclaim:
            lock_scanner_config = LockScannerConfig(
                scan_interval=self._config.lock_scan_interval,
                stale_ttl_threshold=self._config.stale_lock_ttl_threshold,
                max_scan_per_cycle=self._config.max_reclaim_per_cycle
            )
            self._lock_scanner = LockScanner(lock, lock_scanner_config)

        # 统计信息
        self._stats: Dict[ReclaimReason, int] = {reason: 0 for reason in ReclaimReason}
        self._total_reclaimed = 0
        self._last_reclaim_time: Optional[float] = None
        self._reclaim_history: List[ReclaimResult] = []
        self._max_history = 1000

        self._stats_lock = threading.Lock()

    async def start(self) -> None:
        """启动回收器"""
        if self._running:
            return

        self._running = True

        # 启动锁扫描器
        if self._lock_scanner:
            await self._lock_scanner.start()

        # 启动回收循环
        self._reclaim_loop_task = asyncio.create_task(self._reclaim_loop())

    async def stop(self, graceful: bool = True) -> None:
        """停止回收器

        Args:
            graceful: 是否优雅停止
        """
        self._running = False

        # 停止锁扫描器
        if self._lock_scanner:
            await self._lock_scanner.stop()

        # 停止回收循环
        if self._reclaim_loop_task:
            self._reclaim_loop_task.cancel()
            try:
                await self._reclaim_loop_task
            except asyncio.CancelledError:
                pass

    async def reclaim_now(self) -> List[ReclaimResult]:
        """立即执行一次回收

        Returns:
            回收结果列表
        """
        return await self._execute_reclaim()

    async def cleanup_stale_locks_now(self) -> int:
        """立即执行一次僵尸锁清理

        Returns:
            清理的锁数量
        """
        if self._lock_scanner:
            return await self._lock_scanner.scan_now()
        return 0

    async def _reclaim_loop(self) -> None:
        """回收循环"""
        while self._running:
            try:
                await self._execute_reclaim()
                await asyncio.sleep(self._config.interval)
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5)

    async def _execute_reclaim(self) -> List[ReclaimResult]:
        """执行回收"""
        self._last_reclaim_time = time.time()
        results = []

        # 1. 回收超时任务
        if self._config.enable_timeout_reclaim:
            timeout_results = await self._reclaim_timeout_tasks()
            results.extend(timeout_results)

        # 2. 回收孤儿任务
        if self._config.enable_orphan_reclaim:
            orphan_results = await self._reclaim_orphan_tasks()
            results.extend(orphan_results)

        # 3. 回收僵尸锁（通过锁扫描器）
        # 注意：锁扫描器有自己的调度循环，这里不再重复执行
        # 如果需要同步执行，可以取消注释
        # if self._config.enable_stale_lock_reclaim and self._lock_scanner:
        #     stale_results = await self._reclaim_stale_locks()
        #     results.extend(stale_results)

        # 更新统计
        await self._update_stats(results)

        return results

    async def _reclaim_timeout_tasks(self) -> List[ReclaimResult]:
        """回收超时任务"""
        results: List[ReclaimResult] = []

        # 没有节点视图时无法区分“长任务”与“死亡节点遗留任务”，按 TTL
        # 强制抢回会把其它存活节点的任务重复执行；实际执行超时由 Worker 负责。
        active_nodes = await self._get_active_nodes()
        if active_nodes is None:
            if not self._timeout_reclaim_warned:
                warning(
                    "Timeout reclaim skipped: no node manager configured, "
                    "cannot determine whether the executor is still alive"
                )
                self._timeout_reclaim_warned = True
            return results

        # 获取所有 RUNNING 状态的任务
        running_tasks = await self._task_repo.list_by_status(
            TaskStatus.RUNNING,
            limit=self._config.max_reclaim_per_cycle
        )

        now = time.time()
        for task in running_tasks:
            if not task.node_id or task.node_id in active_nodes:
                continue
            # 检查是否超时
            if task.started_at:
                elapsed = now - task.started_at.timestamp()
                timeout = getattr(task, 'ttl', self._config.task_timeout)

                if elapsed > timeout:
                    result = await self._reclaim_single_task(task, ReclaimReason.TIMEOUT)
                    results.append(result)

        return results

    async def _reclaim_orphan_tasks(self) -> List[ReclaimResult]:
        """回收孤儿任务（节点宕机）"""
        results = []

        # 无法确定活跃节点时不做孤儿回收，否则会把所有节点的运行中任务误判为孤儿
        active_nodes = await self._get_active_nodes()
        if active_nodes is None:
            if not self._orphan_reclaim_warned:
                warning(
                    "Orphan reclaim skipped: no node manager configured, "
                    "cannot determine active nodes"
                )
                self._orphan_reclaim_warned = True
            return results

        # 获取所有 RUNNING 状态的任务
        running_tasks = await self._task_repo.list_by_status(
            TaskStatus.RUNNING,
            limit=self._config.max_reclaim_per_cycle
        )

        local_node_id = self._get_local_node_id()

        for task in running_tasks:
            # 本节点正在执行的任务不参与孤儿回收
            if local_node_id and task.node_id == local_node_id:
                continue
            # 检查节点是否存活
            if task.node_id and task.node_id not in active_nodes:
                result = await self._reclaim_single_task(task, ReclaimReason.ORPHAN)
                results.append(result)

        return results

    async def _reclaim_stale_locks(self) -> List[ReclaimResult]:
        """回收僵尸锁（与任务关联的锁）

        注意：独立的僵尸锁（无任务关联）由 LockScanner 自动处理
        此方法只处理与现有任务相关的僵尸锁
        """
        results = []

        if not self._lock:
            return results

        try:
            # 1. 获取所有锁键
            lock_keys = await self._lock.scan_locks(pattern="task:*", count=self._config.max_reclaim_per_cycle)

            for lock_key in lock_keys:
                # 从锁键中提取任务ID
                task_id = self._extract_task_id_from_lock_key(lock_key)

                if not task_id:
                    continue

                # 检查任务是否存在
                task = await self._task_repo.get(task_id)

                # 如果任务不存在，或者任务状态不是 RUNNING，则清理锁
                if task is None:
                    # 任务不存在，清理僵尸锁（锁键统一为相对前缀的 task:<id>）
                    await self._lock.release(f"task:{task_id}")
                    results.append(ReclaimResult(
                        task_id=task_id,
                        reason=ReclaimReason.STALE_LOCK,
                        success=True,
                        message=f"Cleaned stale lock (task not found)"
                    ))
                elif task.status != TaskStatus.RUNNING:
                    # 任务状态不是 RUNNING，清理锁
                    await self._lock.release(f"task:{task_id}")
                    results.append(ReclaimResult(
                        task_id=task_id,
                        reason=ReclaimReason.STALE_LOCK,
                        success=True,
                        message=f"Cleaned stale lock (task status: {task.status.value})"
                    ))

        except Exception as e:
            # 记录错误但不中断回收流程
            pass

        return results

    def _reclaimed_event_drafts(
            self, task_id: str, data: Dict[str, Any]
    ) -> Tuple[EventDraft, ...]:
        """构造与回收状态写入同事务提交的持久化事件（EventStore 启用时）。"""
        if not self._durable_events:
            return ()
        return (
            EventDraft(
                EventType.RECLAIMED,
                task_id,
                data,
                node_id=self._node_id,
            ),
        )

    async def _reclaim_single_task(self, task: Task, reason: ReclaimReason) -> ReclaimResult:
        """回收单个任务

        Args:
            task: 任务对象
            reason: 回收原因

        Returns:
            回收结果
        """
        try:
            # 检查重试次数（任务级覆盖优先于回收器全局配置）
            retry_count = getattr(task, 'retry_count', 0)
            max_retries = (
                task.max_retries
                if task.max_retries is not None
                else self._config.max_retries
            )
            retry_delay = (
                task.retry_delay
                if task.retry_delay is not None
                else self._config.retry_delay
            )
            original_node_id = task.node_id
            original_error = task.error

            if self._config.enable_auto_requeue and retry_count < max_retries:
                # 重试：更新重试计数，重新入队
                new_retry_count = retry_count + 1

                # 更新任务；读取快照后任务可能已被其它执行者完成，必须 CAS，
                # 否则会把 SUCCESS 静默覆盖回 PENDING。
                async def _transition_and_requeue() -> Optional[bool]:
                    task.status = TaskStatus.PENDING
                    task.retry_count = new_retry_count
                    task.error = f"Reclaimed due to {reason.value}"
                    task.error_info = None
                    task.node_id = ""
                    if not await self._task_repo.save_fields_if_status(
                            task,
                            ("status", "retry_count", "error", "error_info", "node_id"),
                            TaskStatus.RUNNING,
                            events=self._reclaimed_event_drafts(
                                task.task_id,
                                {
                                    "reason": reason.value,
                                    "retry_count": new_retry_count,
                                    "action": "requeued",
                                },
                            ),
                    ):
                        return None

                    delay = compute_retry_delay(
                        retry_delay,
                        task.retry_backoff,
                        new_retry_count,
                        task.retry_max_delay,
                    )
                    if reason == ReclaimReason.TIMEOUT:
                        requeue_priority = SystemPriority.TIMEOUT
                        requeue_source = RequeueSource.TIMEOUT
                    else:
                        requeue_priority = SystemPriority.RECOVERY
                        requeue_source = RequeueSource.RECOVERY
                    try:
                        requeued = await self._queue.push_internal(
                            task.task_id,
                            requeue_priority,
                            source=requeue_source,
                            delay=delay,
                        )
                    except BaseException:
                        task.status = TaskStatus.RUNNING
                        task.retry_count = retry_count
                        task.node_id = original_node_id
                        task.error = original_error
                        try:
                            await self._task_repo.save_fields_if_status(
                                task,
                                ("status", "retry_count", "node_id", "error"),
                                TaskStatus.PENDING,
                            )
                        except Exception as rollback_error:
                            warning(
                                f"Failed to restore task {task.task_id} after requeue "
                                f"error: {rollback_error}"
                            )
                        raise

                    if not requeued:
                        task.status = TaskStatus.FAILED
                        task.error = f"Reclaim requeue failed (queue full/disabled) after {reason.value}"
                        task.completed_at = datetime.now()
                        if not await self._task_repo.save_fields_if_status(
                                task,
                                ("status", "error", "completed_at"),
                                TaskStatus.PENDING,
                                events=self._reclaimed_event_drafts(
                                    task.task_id,
                                    {"reason": reason.value, "action": "failed"},
                                ),
                        ):
                            return None
                    return requeued

                requeued = await run_uninterruptibly(_transition_and_requeue())
                if requeued is None:
                    return ReclaimResult(
                        task_id=task.task_id,
                        reason=reason,
                        success=False,
                        message="Task status changed before reclaim",
                    )
                if not requeued:
                    await self._send_to_dead_letter(task, reason)

                    if self._lock:
                        await self._lock.release(f"task:{task.task_id}")

                    if self._event_bus:
                        await self._event_bus.emit(TaskEvent(
                            EventType.RECLAIMED,
                            task.task_id,
                            {"reason": reason.value, "action": "failed"}
                        ))

                    return ReclaimResult(
                        task_id=task.task_id,
                        reason=reason,
                        success=False,
                        message="Requeue failed: queue full/disabled, marked as failed"
                    )

                # 释放锁
                if self._lock:
                    lock_key = f"task:{task.task_id}"
                    await self._lock.release(lock_key)

                # 发送事件
                if self._event_bus:
                    await self._event_bus.emit(TaskEvent(
                        EventType.RECLAIMED,
                        task.task_id,
                        {
                            "reason": reason.value,
                            "retry_count": new_retry_count,
                            "action": "requeued"
                        }
                    ))

                return ReclaimResult(
                    task_id=task.task_id,
                    reason=reason,
                    success=True,
                    message=f"Requeued (retry {new_retry_count}/{max_retries})"
                )
            else:
                # 超过重试次数，标记为失败
                task.status = TaskStatus.FAILED
                task.error = f"Task failed after {retry_count} retries: reclaimed due to {reason.value}"
                task.completed_at = datetime.now()
                if not await self._task_repo.save_fields_if_status(
                        task,
                        ("status", "error", "completed_at"),
                        TaskStatus.RUNNING,
                        events=self._reclaimed_event_drafts(
                            task.task_id,
                            {"reason": reason.value, "action": "failed"},
                        ),
                ):
                    return ReclaimResult(
                        task_id=task.task_id,
                        reason=reason,
                        success=False,
                        message="Task status changed before reclaim failure was recorded",
                    )

                # 投递死信队列
                await self._send_to_dead_letter(task, reason)

                # 释放锁
                if self._lock:
                    lock_key = f"task:{task.task_id}"
                    await self._lock.release(lock_key)

                # 发送事件
                if self._event_bus:
                    await self._event_bus.emit(TaskEvent(
                        EventType.RECLAIMED,
                        task.task_id,
                        {
                            "reason": reason.value,
                            "action": "failed"
                        }
                    ))

                return ReclaimResult(
                    task_id=task.task_id,
                    reason=reason,
                    success=True,
                    message=f"Marked as failed (max retries exceeded)"
                )

        except Exception as e:
            return ReclaimResult(
                task_id=task.task_id,
                reason=reason,
                success=False,
                message=str(e)
            )

    async def _send_to_dead_letter(self, task: Task, reason: ReclaimReason) -> None:
        """投递最终失败的任务到死信队列（未配置时静默跳过）"""
        if self._dead_letter is None:
            return

        mapping = {
            ReclaimReason.TIMEOUT: DeadLetterReason.TIMEOUT,
            ReclaimReason.ORPHAN: DeadLetterReason.ORPHANED,
            ReclaimReason.MAX_RETRIES: DeadLetterReason.MAX_RETRIES,
            ReclaimReason.CANCELLED: DeadLetterReason.CANCELLED,
        }
        dlq_reason = mapping.get(reason, DeadLetterReason.BUSINESS_ERROR)

        try:
            await self._dead_letter.send(
                task,
                dlq_reason,
                task.error or f"Reclaimed due to {reason.value}",
                metadata={"reclaim_reason": reason.value, "node_id": task.node_id}
            )
        except Exception as e:
            warning(f"Failed to send task {task.task_id} to dead letter queue: {e}")

    def _extract_task_id_from_lock_key(self, lock_key: str) -> Optional[str]:
        """从锁键中提取任务ID

        Args:
            lock_key: 锁键名，如 "neotask:lock:task:abc123"、"lock:task:abc123" 或 "task:abc123"

        Returns:
            任务ID
        """
        # 移除前缀
        prefixes = [
            "neotask:lock:task:",
            "neotask:lock:",
            "neotask:task:"
        ]
        for prefix in prefixes:
            if lock_key.startswith(prefix):
                return lock_key[len(prefix):]

        # 如果没有匹配的前缀，返回原键（可能本身就是任务ID）
        return lock_key

    def _get_local_node_id(self) -> str:
        """获取本节点ID"""
        if self._node_manager is not None:
            return getattr(self._node_manager, "node_id", "") or ""
        return ""

    async def _get_active_nodes(self) -> Optional[Set[str]]:
        """获取活跃节点列表

        Returns:
            活跃节点ID集合；未配置节点管理器时返回 None（表示无法判定）
        """
        if self._node_manager is None:
            return None

        try:
            nodes = await self._node_manager.get_active_nodes()
        except Exception as e:
            warning(f"Failed to get active nodes: {e}")
            return None

        return {n.node_id for n in nodes}

    async def _update_stats(self, results: List[ReclaimResult]) -> None:
        """更新统计信息"""
        with self._stats_lock:
            for result in results:
                if result.success:
                    self._stats[result.reason] = self._stats.get(result.reason, 0) + 1
                    self._total_reclaimed += 1

                    # 记录历史
                    self._reclaim_history.append(result)
                    if len(self._reclaim_history) > self._max_history:
                        self._reclaim_history = self._reclaim_history[-self._max_history:]

    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        stats = {
            "total_reclaimed": self._total_reclaimed,
            "last_reclaim_time": self._last_reclaim_time,
            "by_reason": {k.value: v for k, v in self._stats.items()},
            "recent_reclaims": [
                {
                    "task_id": r.task_id,
                    "reason": r.reason.value,
                    "success": r.success,
                    "timestamp": r.timestamp
                }
                for r in self._reclaim_history[-10:]
            ],
            "is_running": self._running,
            "config": {
                "interval": self._config.interval,
                "task_timeout": self._config.task_timeout,
                "max_retries": self._config.max_retries,
                "enable_timeout_reclaim": self._config.enable_timeout_reclaim,
                "enable_orphan_reclaim": self._config.enable_orphan_reclaim,
                "enable_stale_lock_reclaim": self._config.enable_stale_lock_reclaim
            }
        }

        # 添加锁扫描器统计
        if self._lock_scanner:
            stats["lock_scanner"] = self._lock_scanner.get_stats()

        return stats

    def reset_stats(self) -> None:
        """重置统计信息"""
        self._stats = {reason: 0 for reason in ReclaimReason}
        self._total_reclaimed = 0
        self._reclaim_history.clear()
        if self._lock_scanner:
            self._lock_scanner.reset_stats()

    @property
    def lock_scanner(self) -> Optional[LockScanner]:
        """获取锁扫描器实例"""
        return self._lock_scanner
