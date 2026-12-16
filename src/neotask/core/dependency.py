"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: dependency.py
@Description: v1.11 单父任务依赖 - 父终态后的子任务释放与启动补偿
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

from typing import Optional

from neotask.common.logger import debug, warning
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.task import Task, TaskStatus
from neotask.queue.queue_scheduler import QueueScheduler


class DependencyManager:
    """父成功后的依赖释放。

    释放顺序固定为「存储层先标记 restore_pending=True，再入队」：
    进程在两步之间崩溃时，启动恢复会按 restore_pending 把任务补入队列；
    反向顺序会丢任务。重复释放由入队原语按 task_id 幂等。
    """

    def __init__(
        self,
        lifecycle_manager: TaskLifecycleManager,
        queue_scheduler: QueueScheduler,
    ):
        self._lifecycle = lifecycle_manager
        self._queue = queue_scheduler

    async def release_children(
        self, parent_task_id: str, limit: Optional[int] = None
    ) -> int:
        """释放父任务的阻塞子任务；返回成功入队数量。"""
        released = 0
        async for child in self._lifecycle.iter_pending_dependency_children(
            parent_task_id
        ):
            if limit is not None and released >= limit:
                break
            if await self._release_child(child):
                released += 1
        return released

    async def _release_child(self, child: Task) -> bool:
        # 父索引快照可能落后于取消/其它实例的释放，入队前重新读一次
        task = await self._lifecycle.get_task(child.task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        if task.parent_trigger != "success" or task.restore_pending:
            return False

        queued = await self._lifecycle.enqueue_pending_task(
            task.task_id,
            task.priority.value,
            0,
            self._queue.max_size,
            self._queue.push,
        )
        if not queued:
            warning(
                f"Failed to release dependent task {task.task_id}; "
                "it stays pending and will be retried on next startup"
            )
            return False
        self._queue.notify_tasks_available()
        debug(
            f"Released dependent task {task.task_id} after parent "
            f"{task.parent_task_id} succeeded"
        )
        return True

    async def reconcile(self, limit: Optional[int] = None) -> int:
        """启动补偿：释放父已成功但子仍阻塞的残留。

        只处理父 `SUCCESS`；父失败/取消/缺失的传播由后续版本收口。
        """
        released = 0
        async for child in self._lifecycle.iter_pending_dependency_children():
            if limit is not None and released >= limit:
                break
            if not child.parent_task_id:
                continue
            parent = await self._lifecycle.get_task(
                child.parent_task_id, refresh=True
            )
            if parent is None or parent.status != TaskStatus.SUCCESS:
                continue
            if await self._release_child(child):
                released += 1
        if released:
            debug(f"Dependency reconcile released {released} task(s)")
        return released
