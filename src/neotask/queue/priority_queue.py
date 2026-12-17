"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: priority_queue.py
@Description: 优先级队列实现
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import heapq
import threading
from typing import List, Tuple, Optional, Dict, Any

from neotask.common.logger import debug, is_debug_enabled
from neotask.queue.base import BaseQueue
from neotask.storage.base import QueueRepository


class PriorityQueue(BaseQueue):
    """优先级队列

    使用堆实现的优先级队列，支持内存和持久化两种模式。

    设计模式：Strategy Pattern - 支持内存/持久化两种存储策略
    """

    def __init__(self, repository: Optional[QueueRepository] = None, max_size: int = 10000):
        self._repository = repository
        self._heap: List[Tuple[int, float, str]] = []  # (priority, sequence, task_id)
        # 队列可能被任务池内部循环与调用方循环同时访问，使用线程锁
        self._lock = threading.Lock()
        self._use_repository = repository is not None
        self._max_size = max_size
        self._sequence = 0  # 用于稳定排序（相同优先级时FIFO）
        self._task_index: Dict[str, Tuple[int, float, str]] = {}  # task_id -> item 快速查找

    def _enqueue_locked(self, task_id: str, priority: int) -> None:
        if task_id in self._task_index:
            self._heap = [item for item in self._heap if item[2] != task_id]
            heapq.heapify(self._heap)
        self._sequence += 1
        item = (priority, self._sequence, task_id)
        heapq.heappush(self._heap, item)
        self._task_index[task_id] = item

    async def push(
            self,
            task_id: str,
            priority: int,
            delay: float = 0,
            check_capacity: bool = True,
    ) -> bool:
        """入队

        Args:
            check_capacity: 是否在此处校验容量。调用方（``QueueScheduler.push``）
                已查过一次时可传 False，避免重复的 ``size()`` 往返。
        """
        if is_debug_enabled():
            debug(
                f"[PRIORITY_QUEUE] push: task_id={task_id}, priority={priority}, "
                f"use_repo={self._use_repository}"
            )
        if delay > 0:
            # 延迟任务不应直接入优先级队列
            return False

        if check_capacity and await self.size() >= self._max_size:
            return False

        if self._use_repository:
            await self._repository.push(task_id, priority)
        else:
            with self._lock:
                self._enqueue_locked(task_id, priority)
        return True

    @property
    def supports_persistent_delayed(self) -> bool:
        return bool(
            self._repository
            and getattr(self._repository, "supports_persistent_delayed", False)
        )

    async def push_delayed(self, task_id: str, priority: int, delay: float) -> None:
        assert self._repository is not None
        await self._repository.push(task_id, priority, delay=delay)

    async def push_with_capacity(
            self, task_id: str, priority: int, delay: float, max_size: int
    ) -> Optional[bool]:
        if self._repository is None:
            return None
        return await self._repository.push_with_capacity(
            task_id, priority, delay, max_size
        )

    async def push_batch_with_capacity(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> Optional[List[bool]]:
        if self._repository is None:
            return None
        return await self._repository.push_batch_with_capacity(items, max_size)

    async def push_batch_all_or_nothing(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> Optional[bool]:
        if self._repository is None:
            return None
        return await self._repository.push_batch_all_or_nothing(items, max_size)

    async def delayed_size(self) -> int:
        assert self._repository is not None
        return await self._repository.delayed_size()

    async def promote_delayed(self) -> int:
        assert self._repository is not None
        return await self._repository.promote_delayed()

    async def push_batch(self, items: List[Tuple[str, int]]) -> int:
        """批量入队。

        调用方（QueueScheduler）已统一校验容量，这里不再逐条查询队列大小；
        持久化后端一次批量写入，内存模式一次加锁批量入堆。
        """
        if not items:
            return 0

        if self._use_repository:
            return await self._repository.push_batch(items)

        with self._lock:
            for task_id, priority in items:
                self._enqueue_locked(task_id, priority)
        return len(items)

    async def pop(self, count: int = 1) -> List[str]:
        """出队，返回任务ID列表"""
        if count <= 0:
            return []
        if is_debug_enabled():
            debug(f"[PRIORITY_QUEUE] pop: use_repo={self._use_repository}")
        if self._use_repository:
            return await self._repository.pop(count)

        with self._lock:
            result = []
            for _ in range(min(count, len(self._heap))):
                priority, seq, task_id = heapq.heappop(self._heap)
                result.append(task_id)
                self._task_index.pop(task_id, None)
            return result

    async def pop_with_priority(self, count: int = 1) -> List[Tuple[str, int]]:
        """出队并返回优先级"""
        if count <= 0:
            return []
        if self._use_repository:
            task_ids = await self._repository.pop(count)
            # 从存储获取优先级（简化处理）
            return [(tid, 5) for tid in task_ids]

        with self._lock:
            result = []
            for _ in range(min(count, len(self._heap))):
                priority, seq, task_id = heapq.heappop(self._heap)
                result.append((task_id, priority))
                self._task_index.pop(task_id, None)
            return result

    async def remove(self, task_id: str) -> bool:
        """移除任务"""
        if self._use_repository:
            return await self._repository.remove(task_id)

        with self._lock:
            if task_id not in self._task_index:
                return False

            # 重建堆（延迟删除策略）
            self._heap = [item for item in self._heap if item[2] != task_id]
            heapq.heapify(self._heap)
            del self._task_index[task_id]
            return True

    async def size(self) -> int:
        """获取队列大小"""
        if self._use_repository:
            return await self._repository.size()

        with self._lock:
            return len(self._heap)

    async def count_by_priority(self) -> Dict[Any, int]:
        """统计各优先级的排队任务数（持久化模式委托给队列仓储）"""
        if self._use_repository:
            repository = self._repository
            assert repository is not None
            return await repository.count_by_priority()

        with self._lock:
            counts: Dict[Any, int] = {}
            system = 0
            for priority, _, _ in self._heap:
                if priority < 0:
                    system += 1
                else:
                    counts[priority] = counts.get(priority, 0) + 1
            if system:
                counts["system"] = system
            return counts

    async def peek(self, count: int = 1) -> List[str]:
        """查看队首任务"""
        if count <= 0:
            return []
        if self._use_repository:
            return await self._repository.peek(count)

        with self._lock:
            # 只需前 count 个最小项，nsmallest 为 O(n log count)，避免整堆排序
            return [item[2] for item in heapq.nsmallest(count, self._heap)]

    async def peek_with_priority(self, count: int = 1) -> List[Tuple[str, int]]:
        """查看队首任务及优先级"""
        if count <= 0:
            return []
        if self._use_repository:
            task_ids = await self._repository.peek(count)
            return [(tid, 5) for tid in task_ids]

        with self._lock:
            return [
                (item[2], item[0])
                for item in heapq.nsmallest(count, self._heap)
            ]

    async def clear(self) -> None:
        """清空队列"""
        if self._use_repository:
            await self._repository.clear()

        with self._lock:
            self._heap.clear()
            self._task_index.clear()
            self._sequence = 0

    async def contains(self, task_id: str) -> bool:
        """检查任务是否在队列中"""
        if self._use_repository:
            assert self._repository is not None
            return await self._repository.contains(task_id)

        with self._lock:
            return task_id in self._task_index

    async def is_delayed(self, task_id: str) -> bool:
        """检查任务是否在持久化延迟队列中"""
        if self._repository is None:
            return False
        return await self._repository.is_delayed(task_id)

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        """修改队列中任务优先级；任务不在队列中返回 False"""
        if self._use_repository:
            assert self._repository is not None
            return await self._repository.reprioritize(task_id, priority)
        with self._lock:
            if task_id not in self._task_index:
                return False
            self._enqueue_locked(task_id, priority)
            return True

    async def get_stats(self) -> Dict[str, Any]:
        """获取队列统计信息"""
        size = await self.size()
        return {
            "type": "priority_queue",
            "size": size,
            "max_size": self._max_size,
            "usage_ratio": size / self._max_size if self._max_size > 0 else 0,
            "use_repository": self._use_repository
        }
