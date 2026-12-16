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

import json
from typing import Any, Optional

from neotask.common.error_codes import TaskErrorCode, build_error_info
from neotask.common.logger import debug, warning
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.task import Task, TaskStatus
from neotask.queue.queue_scheduler import QueueScheduler

#: 链式依赖的保留键：子任务 data 中的注入开关与父结果
INJECT_PARENT_RESULT_KEY = "__inject_parent_result__"
PARENT_RESULT_KEY = "__parent_result__"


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

    async def on_parent_terminal(
        self,
        parent_task_id: str,
        status: TaskStatus,
        limit: Optional[int] = None,
        parent_result: Any = None,
    ) -> int:
        """父终态处理入口：成功释放，失败/取消传播。"""
        if status == TaskStatus.SUCCESS:
            return await self.release_children(
                parent_task_id, limit, parent_result
            )
        if status == TaskStatus.FAILED:
            return await self.propagate_children(
                parent_task_id, TaskStatus.FAILED, limit
            )
        if status == TaskStatus.CANCELLED:
            return await self.propagate_children(
                parent_task_id, TaskStatus.CANCELLED, limit
            )
        return 0

    async def release_children(
        self,
        parent_task_id: str,
        limit: Optional[int] = None,
        parent_result: Any = None,
    ) -> int:
        """释放父任务的阻塞子任务；返回成功入队数量。"""
        released = 0
        async for child in self._lifecycle.iter_pending_dependency_children(
            parent_task_id
        ):
            if limit is not None and released >= limit:
                break
            if await self._release_child(child, parent_result):
                released += 1
        return released

    async def _release_child(
        self, child: Task, parent_result: Any = None
    ) -> bool:
        # 父索引快照可能落后于取消/其它实例的释放，入队前重新读一次
        task = await self._lifecycle.get_task(child.task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        if task.parent_trigger != "success" or task.restore_pending:
            return False

        if (task.data or {}).get(INJECT_PARENT_RESULT_KEY):
            injected = dict(task.data)
            injected.pop(INJECT_PARENT_RESULT_KEY, None)
            injected[PARENT_RESULT_KEY] = parent_result
            try:
                json.dumps(injected)
            except (TypeError, ValueError):
                await self._lifecycle.fail_task(
                    task.task_id,
                    "Parent result is not JSON serializable",
                    allow_pending=True,
                    error_info=build_error_info(
                        TaskErrorCode.PARENT_RESULT_INVALID,
                        retryable=False,
                    ),
                )
                return False
            if not await self._lifecycle.prepare_dependency_release(
                    task.task_id, data=injected
            ):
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

    async def propagate_children(
        self,
        parent_task_id: str,
        parent_status: TaskStatus,
        limit: Optional[int] = None,
    ) -> int:
        """把父失败/取消传播给阻塞子任务；返回处理数量。"""
        handled = 0
        async for child in self._lifecycle.iter_pending_dependency_children(
            parent_task_id
        ):
            if limit is not None and handled >= limit:
                break
            if await self._propagate_child(child, parent_status):
                handled += 1
        return handled

    async def _propagate_child(
        self, child: Task, parent_status: TaskStatus
    ) -> bool:
        task = await self._lifecycle.get_task(child.task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        if task.parent_trigger != "success" or task.restore_pending:
            return False

        if parent_status == TaskStatus.FAILED:
            return await self._lifecycle.fail_task(
                task.task_id,
                f"Parent task {task.parent_task_id} failed",
                allow_pending=True,
                error_info=build_error_info(
                    TaskErrorCode.PARENT_FAILED, retryable=False
                ),
            )
        return await self._lifecycle.cancel_task(
            task.task_id,
            error_info=build_error_info(
                TaskErrorCode.PARENT_CANCELLED, retryable=False
            ),
        )

    async def reconcile(self, limit: Optional[int] = None) -> int:
        """启动/清理前补偿：处理父已终态或缺失但子仍阻塞的残留。"""
        handled = 0
        async for child in self._lifecycle.iter_pending_dependency_children():
            if limit is not None and handled >= limit:
                break
            if not child.parent_task_id:
                continue
            parent = await self._lifecycle.get_task(
                child.parent_task_id, refresh=True
            )
            if parent is None:
                if await self._fail_missing_parent(child):
                    handled += 1
                continue
            if parent.status == TaskStatus.SUCCESS:
                if await self._release_child(child, parent.result):
                    handled += 1
            elif parent.status in (TaskStatus.FAILED, TaskStatus.CANCELLED):
                if await self._propagate_child(child, parent.status):
                    handled += 1
        if handled:
            debug(f"Dependency reconcile handled {handled} task(s)")
        return handled

    async def _fail_missing_parent(self, child: Task) -> bool:
        return await self._lifecycle.fail_task(
            child.task_id,
            f"Parent task {child.parent_task_id} is missing",
            allow_pending=True,
            error_info=build_error_info(
                TaskErrorCode.PARENT_MISSING, retryable=False
            ),
        )

    async def has_unresolved_blocked_children(self) -> bool:
        """是否存在父已终态或缺失、但子任务仍阻塞的残留。"""
        async for child in self._lifecycle.iter_pending_dependency_children():
            if not child.parent_task_id:
                return True
            parent = await self._lifecycle.get_task(
                child.parent_task_id, refresh=True
            )
            if parent is None or parent.status.is_terminal():
                return True
        return False
