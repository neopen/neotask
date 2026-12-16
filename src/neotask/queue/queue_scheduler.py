"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: queue_scheduler.py
@Description: 队列调度器 - 整合优先级队列和延迟队列
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, Union

from neotask.common.constants import RequeueSource, SystemPriority
from neotask.common.exceptions import InvalidPriorityError
from neotask.common.logger import debug, error, is_debug_enabled
from neotask.models.task import TaskPriority
from neotask.queue.delayed_queue import DelayedQueue
from neotask.queue.priority_queue import PriorityQueue
from neotask.storage.base import QueueRepository


@dataclass
class QueueSchedulerStats:
    """队列调度器统计信息"""
    priority_queue_size: int = 0
    delayed_queue_size: int = 0
    total_size: int = 0
    is_paused: bool = False
    is_disabled: bool = False
    max_size: int = 10000
    usage_ratio: float = 0.0


class QueueScheduler:
    """队列调度器

    整合优先级队列和延迟队列，提供统一的调度接口。

    设计模式：Facade Pattern - 封装优先级队列和延迟队列
    """

    def __init__(
            self,
            queue_repo: Optional[QueueRepository] = None,
            max_size: int = 10000
    ):
        self._priority_queue = PriorityQueue(queue_repo, max_size)
        self._delayed_queue = DelayedQueue()
        self._max_size = max_size
        self._paused = False
        self._disabled = False
        self._started = False
        # 入队唤醒信号：worker/预取器空转退避时据此立即恢复，而不是等
        # 退避超时（最长 0.5s）。None 表示尚无消费者等待，首次 wait 时创建，
        # 避免在消费循环之外构造 asyncio.Event（3.8 会在构造时绑定循环）。
        self._task_event: Optional[asyncio.Event] = None
        self._enqueue_lock: Optional[asyncio.Lock] = None
        # 出队串行锁：pause() 必须等已进入 pop 的消费者完成，否则暂停后提交的
        # 任务仍可能被「检查时未暂停」的在途 pop 取走执行（见 pause 注释）。
        self._pop_lock: Optional[asyncio.Lock] = None
        # 系统内部入队后的“有效优先级提示”：供预取回灌/未开始重排在同一
        # 进程内保留系统档；跨进程不共享，恢复路径会重新提升。
        self._system_overrides: Dict[str, Tuple[int, float]] = {}
        self._internal_requeues: Dict[str, int] = {
            RequeueSource.SIGNAL: 0,
            RequeueSource.TIMEOUT: 0,
            RequeueSource.RECOVERY: 0,
        }

    def _get_enqueue_lock(self) -> asyncio.Lock:
        if self._enqueue_lock is None:
            self._enqueue_lock = asyncio.Lock()
        return self._enqueue_lock

    def _get_pop_lock(self) -> asyncio.Lock:
        if self._pop_lock is None:
            self._pop_lock = asyncio.Lock()
        return self._pop_lock

    async def start(self) -> None:
        """启动调度器"""
        if self._started:
            return
        self._started = True
        # 上一次 shutdown 会 disable 队列，重启时需要恢复接收新任务
        self._disabled = False
        # 事件可能绑定在旧事件循环上，重启时丢弃，等待侧会重新创建
        self._task_event = None
        self._enqueue_lock = None
        self._pop_lock = None

        # 包装回调以匹配 delayed_queue 期望的签名 (task_id, priority, data)
        async def wrapped_callback(task_id: str, priority: int, data: Dict = None):
            await self._on_delayed_task_ready(task_id, priority, data)

        await self._delayed_queue.start(wrapped_callback)

    async def _on_delayed_task_ready(self, task_id: str, priority: int, data: Dict = None) -> None:
        """延迟任务到期回调"""
        debug(f"[QUEUE_SCHEDULER] Delayed task ready: {task_id}, priority={priority}")
        if self._disabled:
            return
        if not await self._priority_queue.push(task_id, priority):
            error(f"Delayed task {task_id} could not be promoted: priority queue is full")
        else:
            self._notify_tasks_available()

    async def stop(self) -> None:
        """停止调度器"""
        self._started = False
        await self._delayed_queue.stop()

    async def _push_fallback_locked(
            self,
            task_id: str,
            priority: int,
            delay: float,
            current_size: int,
    ) -> Tuple[bool, int]:
        """在入队锁内处理非原子后端的容量检查与跨队列替换"""
        present = await self.contains(task_id)
        if current_size >= self._max_size and not present:
            return False, 0

        if delay > 0:
            if self._priority_queue.supports_persistent_delayed:
                await self._priority_queue.push_delayed(task_id, priority, delay)
                self._notify_tasks_available()
                return True, 0 if present else 1

            moved_from_priority = False
            if present:
                moved_from_priority = await self._priority_queue.remove(task_id)
            scheduled = await self._delayed_queue.schedule(task_id, priority, delay)
            if not scheduled and moved_from_priority:
                await self._priority_queue.push(
                    task_id, priority, check_capacity=False
                )
                self._notify_tasks_available()
                return False, 0
            return scheduled, 0 if present or not scheduled else 1

        if present:
            await self._delayed_queue.cancel(task_id)
        pushed = await self._priority_queue.push(
            task_id, priority, check_capacity=False
        )
        if pushed:
            self._notify_tasks_available()
        return pushed, 0 if present or not pushed else 1

    async def push(self, task_id: str, priority: int, delay: float = 0) -> bool:
        """推送任务到队列

        Args:
            task_id: 任务ID
            priority: 优先级（数字越小优先级越高）
            delay: 延迟执行时间（秒）

        Returns:
            是否成功入队
        """
        if is_debug_enabled():
            debug(
                f"[QUEUE_SCHEDULER] push: task_id={task_id}, "
                f"priority={priority}, delay={delay}"
            )
        if self._disabled:
            return False

        atomic = await self._priority_queue.push_with_capacity(
            task_id, priority, delay, self._max_size
        )
        if atomic is not None:
            if atomic:
                self._notify_tasks_available()
            return atomic

        async with self._get_enqueue_lock():
            current_size = await self.size()
            pushed, _ = await self._push_fallback_locked(
                task_id, priority, delay, current_size
            )
            return pushed

    async def restore(self, task_id: str, priority: int) -> bool:
        """恢复已接受的任务，不受新提交容量上限限制。"""
        if self._disabled:
            return False
        pushed = await self._priority_queue.push(
            task_id, priority, check_capacity=False
        )
        if pushed:
            self._notify_tasks_available()
        return pushed

    @staticmethod
    def _validate_system_priority(priority: int) -> None:
        if priority not in SystemPriority.ALL:
            raise InvalidPriorityError(priority)

    def _record_internal_requeue(
            self,
            task_id: str,
            priority: int,
            delay: float,
            source: str,
    ) -> None:
        self._internal_requeues[source] = (
            self._internal_requeues.get(source, 0) + 1
        )
        expires_at = time.time() + max(600.0, float(delay) + 600.0)
        self._system_overrides[task_id] = (priority, expires_at)
        if is_debug_enabled():
            debug(
                f"[QUEUE_SCHEDULER] system requeue: task_id={task_id}, "
                f"priority={priority}, source={source}, delay={delay}"
            )
        if len(self._system_overrides) > 1024:
            now = time.time()
            for key, (_, expires) in list(self._system_overrides.items()):
                if expires <= now:
                    self._system_overrides.pop(key, None)

    async def push_internal(
            self,
            task_id: str,
            priority: int,
            *,
            source: str,
            delay: float = 0.0,
    ) -> bool:
        """系统内部入队（不属于公开 API，用户入口不得调用）。"""
        self._validate_system_priority(priority)
        pushed = await self.push(task_id, priority, delay=delay)
        if pushed:
            self._record_internal_requeue(task_id, priority, delay, source)
        return pushed

    async def restore_internal(
            self,
            task_id: str,
            priority: int = SystemPriority.RECOVERY,
            *,
            source: str = RequeueSource.RECOVERY,
    ) -> bool:
        """按系统档恢复任务；用于启动恢复，绕过新提交容量上限。"""
        self._validate_system_priority(priority)
        pushed = await self.restore(task_id, priority)
        if pushed:
            self._record_internal_requeue(task_id, priority, 0.0, source)
        return pushed

    async def restore_recovery(self, task_id: str, _priority: int = 0) -> bool:
        """兼容生命周期恢复回调签名，统一按 ``RECOVERY`` 档恢复。"""
        return await self.restore_internal(task_id)

    def resolve_priority(self, task_id: str) -> Optional[int]:
        """返回系统内部入队提示；过期或不存在时返回 None。"""
        entry = self._system_overrides.get(task_id)
        if entry is None:
            return None
        priority, expires_at = entry
        if expires_at <= time.time():
            self._system_overrides.pop(task_id, None)
            return None
        return priority

    def internal_requeues_snapshot(self) -> Dict[str, int]:
        """系统内部重排队计数快照（按来源）。"""
        return dict(self._internal_requeues)

    async def re_enqueue(self, task_id: str, priority: int) -> bool:
        """把已出队但尚未执行的任务放回优先队列（停机回滚用）

        与 ``push`` 的区别：停机时队列已 ``disable()``（不再接收新任务），但
        预取器本地队列里的任务是**已经出队**的，放回属于撤销出队而不是新任务，
        必须放行；否则这些任务会变成孤儿，只能等 ttl 兜底重排。

        Args:
            task_id: 任务ID
            priority: 任务原始优先级

        Returns:
            是否成功放回
        """
        if await self.size() >= self._max_size:
            return False
        pushed = await self._priority_queue.push(task_id, priority)
        if pushed:
            self._notify_tasks_available()
        return pushed

    async def push_batch(
            self,
            tasks: List[tuple],  # (task_id, priority, delay)
    ) -> List[bool]:
        """批量推送任务

        与逐条 ``push`` 的区别：容量只检查一次、即时任务一次批量写入仓储，
        避免每条任务都做一次 ``size()`` 查询和一次跨事件循环往返。延迟任务
        仍逐条调度（每个任务有独立的到期时间）。

        Args:
            tasks: 任务列表，每个元素为 (task_id, priority, delay)

        Returns:
            成功标志列表（与输入顺序一致）
        """
        results = [False] * len(tasks)
        if self._disabled or not tasks:
            return results

        atomic = await self._priority_queue.push_batch_with_capacity(
            [(task_id, priority, delay) for task_id, priority, delay in tasks],
            self._max_size,
        )
        if atomic is not None:
            if any(atomic):
                self._notify_tasks_available()
            return atomic

        async with self._get_enqueue_lock():
            task_ids = [task_id for task_id, _, _ in tasks]
            mixed_or_duplicate = (
                any(delay > 0 for _, _, delay in tasks)
                or len(set(task_ids)) != len(task_ids)
            )
            current_size = await self.size()

            if mixed_or_duplicate:
                for index, (task_id, priority, delay) in enumerate(tasks):
                    accepted, size_delta = await self._push_fallback_locked(
                        task_id, priority, delay, current_size
                    )
                    results[index] = accepted
                    current_size += size_delta
                return results

            immediate: List[tuple] = []
            for index, (task_id, priority, _delay) in enumerate(tasks):
                present = await self.contains(task_id)
                if present:
                    await self._delayed_queue.cancel(task_id)
                elif current_size >= self._max_size:
                    continue
                immediate.append((index, task_id, priority))
                current_size += 0 if present else 1

            if immediate:
                pushed = await self._priority_queue.push_batch(
                    [(task_id, priority) for _, task_id, priority in immediate]
                )
                for index, _, _ in immediate[:pushed]:
                    results[index] = True
                if pushed:
                    self._notify_tasks_available()

            return results

    async def push_batch_all_or_nothing(
            self,
            tasks: List[tuple],
    ) -> bool:
        """批量入队；容量不足时整批拒绝，不留下可执行副作用。"""
        if self._disabled or not tasks:
            return False

        atomic = await self._priority_queue.push_batch_all_or_nothing(
            tasks, self._max_size
        )
        if atomic is not None:
            if atomic:
                self._notify_tasks_available()
            return atomic

        async with self._get_enqueue_lock():
            current_size = await self.size()
            unique_ids = {task_id for task_id, _, _ in tasks}
            additions = 0
            for task_id in unique_ids:
                if not await self.contains(task_id):
                    additions += 1
            if current_size + additions > self._max_size:
                return False

            accepted: List[str] = []
            for task_id, priority, delay in tasks:
                pushed, _ = await self._push_fallback_locked(
                    task_id, priority, delay, current_size
                )
                if not pushed:
                    for accepted_id in accepted:
                        await self.remove(accepted_id)
                    return False
                accepted.append(task_id)
            self._notify_tasks_available()
            return True

    def notify_tasks_available(self) -> None:
        """唤醒等待队列任务的消费者。"""
        self._notify_tasks_available()

    def _notify_tasks_available(self) -> None:
        """有新任务进入优先队列时唤醒等待中的消费者

        仅在已有消费者创建了事件时置位；事件保持置位直到某个等待者开始下一轮
        等待，避免唤醒丢失。
        """
        if self._task_event is not None:
            self._task_event.set()

    async def wait_for_task(self, timeout: float) -> bool:
        """等待新任务出现（替代空队列时的固定退避睡眠）

        调用方必须在消费事件循环中等待。返回 True 表示有新任务或等待被唤醒，
        返回 False 表示超时。等待前先检查队列，避免通知与等待之间的竞态。
        """
        if self._task_event is None:
            self._task_event = asyncio.Event()
        event = self._task_event
        event.clear()
        # 暂停时 pop() 恒返回空，不能以 size>0 判定「有任务」并立即返回，
        # 否则消费者陷入 pop→空→wait→True 的忙等，独占事件循环饿死其它协程。
        if not self._paused and await self.priority_size() > 0:
            return True
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def pop(self, count: int = 1) -> List[str]:
        """弹出任务

        注意：``disable()`` 只表示停止接收新任务（禁止入队），优雅关闭时仍需
        把已排队的 pending 任务出队执行完，因此出队只受 ``pause`` 约束，不受
        ``disable`` 约束。
        """
        if is_debug_enabled():
            debug(
                f"[QUEUE_SCHEDULER] pop called, paused={self._paused}, "
                f"disabled={self._disabled}"
            )
        if self._paused:
            return []

        # 与 pause() 互斥：持锁后二次检查暂停标志，保证 pause() 返回后不再有
        # 在途 pop 把暂停期间提交的任务取走。
        async with self._get_pop_lock():
            if self._paused:
                return []
            return await self._priority_queue.pop(count)

    async def pop_with_priority(self, count: int = 1) -> List[tuple]:
        """弹出任务并返回优先级（同 pop，不受 disable 约束）"""
        if self._paused:
            return []

        async with self._get_pop_lock():
            if self._paused:
                return []
            return await self._priority_queue.pop_with_priority(count)

    async def remove(self, task_id: str) -> bool:
        """从队列移除任务"""
        # 先从优先级队列移除
        removed = await self._priority_queue.remove(task_id)
        if not removed:
            # 再从延迟队列移除
            removed = await self._delayed_queue.cancel(task_id)
        return removed

    async def size(self) -> int:
        """获取队列总大小（包括正在处理的任务？）"""
        if self._priority_queue.supports_persistent_delayed:
            return await self._priority_queue.size()
        priority_size = await self._priority_queue.size()
        delayed_size = await self._delayed_queue.size()
        return priority_size + delayed_size

    async def priority_size(self) -> int:
        """获取优先级队列大小"""
        if self._priority_queue.supports_persistent_delayed:
            return await self._priority_queue.size() - await self._priority_queue.delayed_size()
        return await self._priority_queue.size()

    async def count_by_priority(self) -> Dict[Union[int, str], int]:
        """按优先级统计排队任务数（缺失的用户档补 0，系统档聚合为 ``system``）

        任务池的监控快照需要稳定的结构：即使某个优先级当前没有任务，也返回
        0 而不是缺少键，调用方不必自己判断键是否存在。
        """
        counts = await self._priority_queue.count_by_priority()
        result: Dict[Union[int, str], int] = {
            level.value: int(counts.get(level.value, 0))
            for level in TaskPriority
        }
        system = int(counts.get("system", 0))
        system += sum(
            int(count)
            for priority, count in counts.items()
            if isinstance(priority, int) and priority < 0
        )
        if system:
            result["system"] = system
        return result

    async def delayed_size(self) -> int:
        """获取延迟队列大小"""
        if self._priority_queue.supports_persistent_delayed:
            return await self._priority_queue.delayed_size()
        return await self._delayed_queue.size()

    async def drain_delayed(self) -> int:
        """把全部未触发的延迟任务立即转入优先队列（停机补偿）

        队列在停机时已 ``disable()``，但这里属于“撤销延迟、立即执行”而不是
        接收新任务，因此直接写入优先队列并跳过容量检查。

        Returns:
            被转移的任务数量
        """
        if self._priority_queue.supports_persistent_delayed:
            persistent_drained = await self._priority_queue.promote_delayed()
            if persistent_drained:
                self._notify_tasks_available()
            return persistent_drained
        drained = await self._delayed_queue.drain()
        for task_id, priority in drained:
            await self._priority_queue.push(task_id, priority, check_capacity=False)
        if drained:
            self._notify_tasks_available()
        return len(drained)

    async def schedule_delayed(self, task_id: str, priority: int, delay: float) -> bool:
        """调度延迟任务（别名方法）"""
        return await self.push(task_id, priority, delay)

    async def is_empty(self) -> bool:
        """检查队列是否为空"""
        return await self.size() == 0

    async def clear(self) -> None:
        """清空队列"""
        await self._priority_queue.clear()
        await self._delayed_queue.clear()

    async def contains(self, task_id: str) -> bool:
        """检查任务是否在队列中"""
        if await self._priority_queue.contains(task_id):
            return True
        return await self._delayed_queue.contains(task_id)

    async def queue_state(self, task_id: str) -> Dict[str, bool]:
        """区分任务位于即时队列、延迟队列或均不在队列中"""
        if self._priority_queue.supports_persistent_delayed:
            delayed = await self._priority_queue.is_delayed(task_id)
            present = await self._priority_queue.contains(task_id)
            return {"queued": bool(present and not delayed), "delayed": delayed}
        return {
            "queued": await self._priority_queue.contains(task_id),
            "delayed": await self._delayed_queue.contains(task_id),
        }

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        """修改队列中任务优先级（即时或延迟）；任务不在队列返回 False"""
        if self._priority_queue.supports_persistent_delayed:
            return await self._priority_queue.reprioritize(task_id, priority)
        if await self._priority_queue.reprioritize(task_id, priority):
            return True
        return await self._delayed_queue.reprioritize(task_id, priority)

    async def pause(self) -> None:
        """暂停出队（但可以继续入队）

        等待已进入 pop 的消费者完成后再返回：`_paused` 是普通标志，若仅置位，
        某个在设置前通过检查的 pop 仍会在稍后真正查询存储，把暂停期间提交的
        任务取走。pop 持串行锁并二次检查标志，pause 获取同一把锁即形成屏障。
        """
        self._paused = True
        async with self._get_pop_lock():
            pass

    async def resume(self) -> None:
        """恢复出队"""
        self._paused = False
        # 唤醒暂停期间等待的消费者，避免恢复后仍要等退避超时才取走任务
        self._notify_tasks_available()

    async def disable(self) -> None:
        """禁用入队"""
        self._disabled = True

    async def enable(self) -> None:
        """启用入队"""
        self._disabled = False

    async def wait_until_empty(self, timeout: float = 300) -> bool:
        """等待队列清空

        Args:
            timeout: 超时时间（秒）

        Returns:
            是否在超时前清空
        """
        start = time.time()
        while time.time() - start < timeout:
            if await self.is_empty():
                return True
            await asyncio.sleep(0.5)
        return False

    async def get_stats(self) -> QueueSchedulerStats:
        """获取统计信息"""
        priority_size = await self.priority_size()
        delayed_size = await self.delayed_size()
        total_size = priority_size + delayed_size

        return QueueSchedulerStats(
            priority_queue_size=priority_size,
            delayed_queue_size=delayed_size,
            total_size=total_size,
            is_paused=self._paused,
            is_disabled=self._disabled,
            max_size=self._max_size,
            usage_ratio=total_size / self._max_size if self._max_size > 0 else 0
        )

    async def get_detailed_stats(self) -> Dict[str, Any]:
        """获取详细统计信息"""
        priority_stats = await self._priority_queue.get_stats()
        delayed_stats = await self._delayed_queue.get_stats()
        priority_size = await self.priority_size()
        delayed_size = await self.delayed_size()
        priority_stats["size"] = priority_size
        priority_stats["usage_ratio"] = (
            priority_size / self._max_size if self._max_size > 0 else 0
        )
        delayed_stats["size"] = delayed_size

        return {
            "priority_queue": priority_stats,
            "delayed_queue": delayed_stats,
            "paused": self._paused,
            "disabled": self._disabled,
            "max_size": self._max_size,
            "started": self._started
        }


    @property
    def max_size(self) -> int:
        """队列容量上限"""
        return self._max_size

    @property
    def is_paused(self) -> bool:
        """检查是否暂停"""
        return self._paused

    @property
    def is_disabled(self) -> bool:
        """检查是否禁用"""
        return self._disabled

    @property
    def is_started(self) -> bool:
        """检查是否已启动"""
        return self._started
