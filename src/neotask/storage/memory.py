"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: memory.py
@Description: 内存存储实现
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/3/27 23:54
"""

import copy
import heapq
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import (
    Any,
    Awaitable,
    Callable,
    Deque,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
    TaskAlreadyExistsError,
)
from neotask.common.logger import debug, is_debug_enabled, warning
from neotask.models.config import EventStoreConfig
from neotask.models.event import (
    EVENT_CLASS_LIFECYCLE,
    EVENT_CLASS_PROGRESS,
    EventDeadLetter,
    EventDelivery,
    EventDraft,
    EventRecord,
)
from neotask.models.idempotency import (
    IdempotencyRecord,
    IdempotencySubmitResult,
    IdempotencySubmitStatus,
)
from neotask.models.query import TaskQuery, normalize_limit, normalize_offset
from neotask.models.task import Task, TaskStatus
from neotask.storage.base import (
    BlackboardStore,
    CheckpointRecord,
    CheckpointRepository,
    EventRepository,
    QueueRepository,
    TaskRepository,
    finalize_evaluation_summary,
    merge_cost_summary,
    new_cost_summary,
    new_evaluation_summary,
    normalize_blackboard_scope,
    recent_task_sort_key,
    record_task_cost,
    record_task_evaluation,
    task_budget_scope_keys,
    task_matches_budget_scope,
    validate_blackboard_key,
    validate_blackboard_max_entries,
    waiting_timeout_at,
)

#: 写回存储时需从调用方对象隔离的可变容器字段。其余字段（状态枚举、时间戳、
#: 字符串、标量）不可变或按不可变对待，直接共享引用即可。整对象 ``clone()`` 会
#: 对每个容器走一遍 ``copy.deepcopy``，而无缓存持有旧容器引用时属于纯浪费；
#: 只在写入字段命中这些容器时才做一次深拷贝。
_MUTABLE_CONTAINER_FIELDS = frozenset({
    "data", "result", "cost_tracking", "evaluation", "metadata", "tags",
    "error_info", "executor_options",
})


@dataclass
class _TaskEventMeta:
    """单任务事件水位与计数。"""

    last_pruned_sequence: int = 0
    event_count: int = 0


@dataclass
class _DeliveryRetry:
    """进程内重投状态；保留事件快照以跨事件本体清理继续投递。"""

    record: EventRecord
    attempts: int
    next_attempt_at: float
    last_error: str = ""


class MemoryTaskRepository(TaskRepository):
    """内存任务存储

    使用字典存储任务，保存与读取都返回独立副本，避免外部修改。
    设计模式：Repository Pattern - 任务数据访问
    """

    def __init__(self):
        self._tasks: Dict[str, Task] = {}
        self._start_claims: Dict[str, Task] = {}
        # 父索引：parent_task_id -> 子任务 ID；完成路径按父查询依赖子任务
        self._children: Dict[str, List[str]] = {}
        # v1.7 幂等记录：与任务同锁区间读写，作用域为本仓储
        self._idempotency: Dict[str, IdempotencyRecord] = {}
        # 已清理终态任务的预算作用域用量归档，避免清理后作用域预算被绕过
        self._budget_scope_retired: Dict[str, Dict[str, Any]] = {}
        # 仓储可能被 TaskPool 内部循环与调用方循环同时访问，使用线程锁；
        # RLock 允许在同一锁区间内追加共享锁的事件仓储（v1.6 原子写入）
        self._lock = threading.RLock()

    @property
    def event_lock(self) -> Any:
        """与内存事件仓储共享的写锁，用于同锁区间完成状态与事件写入。"""
        return self._lock

    def _add_child_locked(self, task: Task) -> None:
        parent = task.parent_task_id
        if not parent:
            return
        ids = self._children.setdefault(parent, [])
        if task.task_id not in ids:
            ids.append(task.task_id)

    def _retire_scope_costs_locked(self, task: Task) -> None:
        for scope_id in task_budget_scope_keys(task):
            summary = self._budget_scope_retired.setdefault(
                scope_id, new_cost_summary()
            )
            record_task_cost(summary, task)

    def _remove_child_locked(
            self, task_id: str, parent: Optional[str]
    ) -> None:
        if not parent:
            return
        ids = self._children.get(parent)
        if not ids:
            return
        try:
            ids.remove(task_id)
        except ValueError:
            return
        if not ids:
            self._children.pop(parent, None)

    async def _append_events_locked(
            self,
            events: Sequence[EventDraft],
    ) -> None:
        """在已持锁状态下追加事件；容量不足时在任务写入前失败。"""
        if not events:
            return
        repository = self.event_repository
        if repository is None:
            raise RuntimeError(
                "durable events requested but no event repository is attached"
            )
        await repository.append(events)

    async def save(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        """保存任务（保存独立副本，避免外部修改）

        Args:
            task: 要保存的任务对象
            events: 与本次写入同锁区间提交的事件草稿
        """
        snapshot = task.clone()
        with self._lock:
            previous = self._tasks.get(task.task_id)
            if (
                    previous is not None
                    and previous.parent_task_id != snapshot.parent_task_id
            ):
                self._remove_child_locked(
                    task.task_id, previous.parent_task_id
                )
            await self._append_events_locked(events)
            self._tasks[task.task_id] = snapshot
            self._add_child_locked(snapshot)
            if task.status != TaskStatus.PENDING:
                self._start_claims.pop(task.task_id, None)
            debug(f"Task {task.task_id} saved to memory repository")

    async def save_batch(
            self,
            tasks: List[Task],
            *,
            events: Sequence[EventDraft] = (),
    ) -> List[str]:
        """批量保存任务（跳过已存在的 task_id）

        先完成整批拷贝，再一次性写入字典；任一任务拷贝失败都不会留下
        半批数据。``events`` 只为实际新增的任务追加。
        """
        if not tasks:
            return []

        # 拷贝可能因不可拷贝字段失败，放在加锁与写入之前完成
        snapshots = [(task.task_id, task.clone()) for task in tasks]

        saved: List[str] = []
        with self._lock:
            added = [
                (task_id, snapshot)
                for task_id, snapshot in snapshots
                if task_id not in self._tasks
            ]
            saved_ids = {task_id for task_id, _ in added}
            await self._append_events_locked([
                draft for draft in events if draft.task_id in saved_ids
            ])
            for task_id, snapshot in added:
                self._tasks[task_id] = snapshot
                self._add_child_locked(snapshot)
                saved.append(task_id)
        return saved

    async def save_if_absent(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """保存新任务（已存在则跳过），一次加锁完成查重、事件与写入"""
        with self._lock:
            if task.task_id in self._tasks:
                return False
            snapshot = task.clone()
            await self._append_events_locked(events)
            self._tasks[task.task_id] = snapshot
            self._add_child_locked(snapshot)
        return True

    async def claim_start(self, task_id: str, node_id: str) -> bool:
        """在共享仓储锁内认领任务，供延迟落库模式排除重复执行者。"""
        with self._lock:
            stored = self._tasks.get(task_id)
            if stored is None or stored.status != TaskStatus.PENDING:
                return False
            if task_id in self._start_claims:
                return False
            claim = stored.clone()
            claim.node_id = node_id
            self._start_claims[task_id] = claim
            return True

    async def persist_claimed_start(self, task: Task) -> bool:
        """认领与写入共用仓储锁，并校验任务代际和执行者。"""
        with self._lock:
            stored = self._tasks.get(task.task_id)
            claim = self._start_claims.get(task.task_id)
            if (
                stored is None
                or stored.status != TaskStatus.PENDING
                or claim is None
                or claim.created_at != stored.created_at
                or claim.node_id != task.node_id
            ):
                return False
            stored.status = TaskStatus.RUNNING
            stored.node_id = task.node_id
            stored.started_at = task.started_at
            stored.queue_wait_ms = task.queue_wait_ms
            stored.lock_fence = task.lock_fence
            self._start_claims.pop(task.task_id, None)
            self._tasks[task.task_id] = stored.clone()
            return True

    async def save_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """只合并指定字段，避免字段更新顺带写入本地执行状态"""
        field_names = tuple(fields)
        with self._lock:
            stored = self._tasks.get(task.task_id)
            if stored is None:
                return False
            previous_parent = stored.parent_task_id
            await self._append_events_locked(events)
            for field in field_names:
                value = getattr(task, field)
                if field in _MUTABLE_CONTAINER_FIELDS and value is not None:
                    value = copy.deepcopy(value)
                setattr(stored, field, value)
            if (
                    "parent_task_id" in field_names
                    and stored.parent_task_id != previous_parent
            ):
                self._remove_child_locked(
                    task.task_id, previous_parent
                )
                self._add_child_locked(stored)
            if "status" in field_names or stored.status != TaskStatus.PENDING:
                self._start_claims.pop(task.task_id, None)
        return True

    async def save_fields_if_status(
            self,
            task: Task,
            fields: Iterable[str],
            expected,
            *,
            events: Sequence[EventDraft] = (),
            expected_fence: Optional[int] = None,
    ) -> bool:
        """状态 CAS：在锁内比较当前状态，只合并请求字段

        ``expected_fence`` 给出时同时比较存储中的 fence，拒绝过期执行者的
        终态写入；存储为 None（旧数据或尚未落库 fence）时不做比较。
        """
        expected_value = self._status_value(expected)
        field_names = tuple(fields)
        with self._lock:
            stored = self._tasks.get(task.task_id)
            if stored is None or stored.status.value != expected_value:
                return False
            if (
                    expected_fence is not None
                    and stored.lock_fence is not None
                    and stored.lock_fence != expected_fence
            ):
                return False
            previous_parent = stored.parent_task_id
            await self._append_events_locked(events)
            for field in field_names:
                value = getattr(task, field)
                if field in _MUTABLE_CONTAINER_FIELDS and value is not None:
                    value = copy.deepcopy(value)
                setattr(stored, field, value)
            if (
                    "parent_task_id" in field_names
                    and stored.parent_task_id != previous_parent
            ):
                self._remove_child_locked(
                    task.task_id, previous_parent
                )
                self._add_child_locked(stored)
            if "status" in field_names or stored.status != TaskStatus.PENDING:
                self._start_claims.pop(task.task_id, None)
            return True

    async def get(self, task_id: str) -> Optional[Task]:
        """获取任务（返回独立副本）

        Args:
            task_id: 任务ID

        Returns:
            任务对象的独立副本，不存在则返回 None
        """
        with self._lock:
            task = self._tasks.get(task_id)
            if task:
                if is_debug_enabled():
                    debug(f"Task {task_id} retrieved from memory repository")
                return task.clone()
            if is_debug_enabled():
                debug(f"Task {task_id} not found in memory repository")
            return None

    async def get_many(self, task_ids: Sequence[str]) -> List[Optional[Task]]:
        """批量获取任务（返回独立副本，重复 ID 按位置重复）"""
        if not task_ids:
            return []
        with self._lock:
            return [
                task.clone() if task is not None else None
                for task in (self._tasks.get(task_id) for task_id in task_ids)
            ]

    async def delete(
            self,
            task_id: str,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """删除任务

        Args:
            task_id: 任务ID
            events: 仅在实际删除成功时追加的事件草稿

        Returns:
            是否成功删除
        """
        with self._lock:
            if task_id in self._tasks:
                task = self._tasks[task_id]
                await self._append_events_locked(events)
                self._retire_scope_costs_locked(task)
                self._remove_child_locked(task_id, task.parent_task_id)
                del self._tasks[task_id]
                self._start_claims.pop(task_id, None)
                debug(f"Task {task_id} deleted from memory repository")
                return True
            warning(f"Task {task_id} not found for deletion")
            return False

    async def exists(self, task_id: str) -> bool:
        """检查任务是否存在

        Args:
            task_id: 任务ID

        Returns:
            是否存在
        """
        with self._lock:
            return task_id in self._tasks

    async def list_by_status(
            self,
            status: TaskStatus,
            limit: int = 100,
            offset: int = 0
    ) -> List[Task]:
        """按状态列出任务

        Args:
            status: 任务状态
            limit: 返回数量限制
            offset: 偏移量

        Returns:
            任务列表
        """
        if limit <= 0:
            return []
        with self._lock:
            matched = sorted(
                (task for task in self._tasks.values() if task.status == status),
                key=recent_task_sort_key,
            )
            result = [task.clone() for task in matched[offset:offset + limit]]
        if is_debug_enabled():
            debug(f"Listed {len(result)} tasks with status {status.value}")
        return result

    async def list_recent(self, limit: int = 100, offset: int = 0) -> List[Task]:
        if limit <= 0:
            return []
        with self._lock:
            matched = sorted(self._tasks.values(), key=recent_task_sort_key)
            return [task.clone() for task in matched[offset:offset + limit]]

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Task]:
        """锁内过滤 + 稳定排序，只为命中页克隆副本"""
        limit = normalize_limit(limit)
        offset = normalize_offset(offset)
        with self._lock:
            matched = [
                task for task in self._tasks.values() if query.matches(task)
            ]
            matched.sort(key=recent_task_sort_key)
            return [
                task.clone() for task in matched[offset:offset + limit]
            ]

    async def count_tasks(self, query: TaskQuery) -> int:
        with self._lock:
            return sum(1 for task in self._tasks.values() if query.matches(task))

    async def count_by_status(self, status: TaskStatus) -> int:
        """统计指定状态的任务数量（不拷贝任务对象）"""
        with self._lock:
            return sum(1 for task in self._tasks.values() if task.status == status)

    async def list_expired_waiting(
            self,
            now: Optional[float] = None,
            limit: int = 1000,
            offset: int = 0,
    ) -> List[Task]:
        """等待超时任务：锁内过滤，只为到期任务克隆副本"""
        current = time.time() if now is None else now
        with self._lock:
            expired = []
            for task in self._tasks.values():
                timeout_at = waiting_timeout_at(task)
                if timeout_at is not None and timeout_at <= current:
                    expired.append((timeout_at, task.task_id, task))
            expired.sort(key=lambda item: (item[0], item[1]))
            return [
                task.clone()
                for _, _, task in expired[offset:offset + limit]
            ]

    async def oldest_pending_created_at(self) -> Optional[datetime]:
        """最早 PENDING 任务的创建时间（直接遍历字典取最小值）"""
        with self._lock:
            created_at = (
                task.created_at for task in self._tasks.values()
                if task.status == TaskStatus.PENDING and task.created_at is not None
            )
            return min(created_at, default=None)

    async def list_by_parent(
            self, parent_task_id: str, limit: int = 100, offset: int = 0
    ) -> List[Task]:
        """按父任务 ID 列出子任务（独立副本，按创建时间升序）"""
        with self._lock:
            ids = self._children.get(parent_task_id, ())
            children = sorted(
                (
                    self._tasks[task_id].clone()
                    for task_id in ids
                    if task_id in self._tasks
                ),
                key=lambda task: task.created_at,
            )
        return children[offset:offset + limit]

    async def _budget_scope_retired_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        summary = new_cost_summary()
        with self._lock:
            retired = self._budget_scope_retired.get(scope_id)
            if retired:
                merge_cost_summary(summary, retired)
        return summary

    async def export_budget_scope_retired(
            self,
    ) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            result: Dict[str, Dict[str, Any]] = {}
            for scope_id, retired in self._budget_scope_retired.items():
                summary = new_cost_summary()
                merge_cost_summary(summary, retired)
                result[scope_id] = summary
            return result

    async def import_budget_scope_retired(
            self,
            entries: Mapping[str, Mapping[str, Any]],
    ) -> int:
        with self._lock:
            for scope_id, payload in entries.items():
                summary = new_cost_summary()
                merge_cost_summary(summary, payload)
                self._budget_scope_retired[str(scope_id)] = summary
            return len(entries)

    def _budget_scope_cost_summary_locked(self, scope_id: str) -> Dict[str, Any]:
        """在已持锁状态下聚合预算作用域，并合并已清理任务的归档用量。"""
        summary = new_cost_summary()
        if not scope_id:
            return summary
        retired = self._budget_scope_retired.get(scope_id)
        if retired:
            merge_cost_summary(summary, retired)
        for task in self._tasks.values():
            if task_matches_budget_scope(task, scope_id):
                record_task_cost(summary, task)
        return summary

    async def save_cost_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            scope_id: str = "",
            events: Sequence[EventDraft] = (),
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """在同一锁区间内写入成本字段并返回作用域聚合，避免并发看到半成品。"""
        with self._lock:
            saved = await self.save_fields(task, fields, events=events)
            summary = (
                self._budget_scope_cost_summary_locked(scope_id)
                if scope_id else None
            )
            return saved, summary

    async def budget_scope_cost_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        """内存后端直接遍历字典聚合，并合并已清理任务的归档用量。"""
        with self._lock:
            return self._budget_scope_cost_summary_locked(scope_id)

    async def cost_summary(
            self, task_ids=None, *, session_id: Optional[str] = None
    ) -> Dict:
        """内存后端直接遍历字典聚合，无需反序列化"""
        summary = new_cost_summary()
        with self._lock:
            if task_ids is None:
                tasks = list(self._tasks.values())
            else:
                tasks = [
                    self._tasks[task_id] for task_id in task_ids
                    if task_id in self._tasks
                ]
            for task in tasks:
                if session_id is not None and task.session_id != session_id:
                    continue
                record_task_cost(summary, task)
        return summary

    async def evaluation_summary(
            self, task_ids=None, *, session_id: Optional[str] = None
    ) -> Dict:
        """内存后端直接遍历字典聚合评估结果"""
        summary = new_evaluation_summary()
        with self._lock:
            if task_ids is None:
                tasks = list(self._tasks.values())
            else:
                tasks = [
                    self._tasks[task_id] for task_id in task_ids
                    if task_id in self._tasks
                ]
            for task in tasks:
                if session_id is not None and task.session_id != session_id:
                    continue
                record_task_evaluation(summary, task)
        return finalize_evaluation_summary(summary)

    async def update_status(
            self,
            task_id: str,
            status: TaskStatus,
            **kwargs
    ) -> bool:
        """更新任务状态

        Args:
            task_id: 任务ID
            status: 新状态
            **kwargs: 其他要更新的字段

        Returns:
            是否成功更新
        """
        with self._lock:
            task = self._tasks.get(task_id)
            if not task:
                warning(f"Task {task_id} not found for status update")
                return False
            task.status = status
            self._start_claims.pop(task_id, None)
            for key, value in kwargs.items():
                if hasattr(task, key):
                    setattr(task, key, value)
            debug(f"Task {task_id} status updated to {status.value}")
            return True

    async def update_status_batch(
            self,
            updates: List[tuple]
    ) -> int:
        """批量更新任务状态"""
        with self._lock:
            success_count = 0
            for update in updates:
                task_id = update[0]
                status = update[1]
                kwargs = update[2] if len(update) > 2 else {}

                task = self._tasks.get(task_id)
                if task:
                    task.status = status
                    self._start_claims.pop(task_id, None)
                    for key, value in kwargs.items():
                        if hasattr(task, key):
                            setattr(task, key, value)
                    success_count += 1
            return success_count

    async def delete_batch(self, task_ids: List[str]) -> int:
        """批量删除任务"""
        with self._lock:
            deleted = 0
            for task_id in task_ids:
                task = self._tasks.get(task_id)
                if task is not None:
                    self._retire_scope_costs_locked(task)
                    self._remove_child_locked(
                        task_id, task.parent_task_id
                    )
                    del self._tasks[task_id]
                    self._start_claims.pop(task_id, None)
                    deleted += 1
            return deleted

    async def submit_with_idempotency(
            self,
            task: Task,
            max_size: int,
            *,
            idempotency_key: str,
            request_digest: str,
            expires_at: float,
            delay: float = 0.0,
            events: Sequence[EventDraft] = (),
            push: Optional[Callable[[str, int, float], Awaitable[bool]]] = None,
            remove: Optional[Callable[[str], Awaitable[bool]]] = None,
            enqueue: bool = True,
    ) -> Optional[IdempotencySubmitResult]:
        """单锁区间完成「记录判定 → 入队 → 写任务 → 写记录」。

        入队回调由调用方传入（内存任务与队列分属两个仓储）；队列满时在
        任何写入前返回 ``full``，不留下任务、记录或事件。
        """
        with self._lock:
            now = time.time()
            existing = self._idempotency.get(idempotency_key)
            if existing is not None and existing.expires_at > now:
                if existing.request_digest == request_digest:
                    return IdempotencySubmitResult(
                        IdempotencySubmitStatus.DUPLICATE, existing.task_id
                    )
                return IdempotencySubmitResult(
                    IdempotencySubmitStatus.CONFLICT
                )

            if task.task_id in self._tasks:
                raise TaskAlreadyExistsError(task.task_id)

            snapshot = task.clone()
            if enqueue:
                if push is None:
                    return IdempotencySubmitResult(
                        IdempotencySubmitStatus.FULL
                    )
                queued = await push(task.task_id, task.priority.value, delay)
                if not queued:
                    return IdempotencySubmitResult(
                        IdempotencySubmitStatus.FULL
                    )

            self._tasks[task.task_id] = snapshot
            self._add_child_locked(snapshot)
            self._start_claims.pop(task.task_id, None)
            try:
                await self._append_events_locked(events)
            except Exception:
                self._tasks.pop(task.task_id, None)
                self._remove_child_locked(
                    task.task_id, snapshot.parent_task_id
                )
                if remove is not None:
                    await remove(task.task_id)
                raise

            self._idempotency[idempotency_key] = IdempotencyRecord(
                idempotency_key=idempotency_key,
                task_id=task.task_id,
                request_digest=request_digest,
                created_at=now,
                expires_at=expires_at,
            )
            return IdempotencySubmitResult(
                IdempotencySubmitStatus.CREATED, task.task_id
            )

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[IdempotencyRecord]:
        with self._lock:
            return self._idempotency.get(idempotency_key)

    async def put_idempotency_record(self, record: IdempotencyRecord) -> None:
        with self._lock:
            self._idempotency[record.idempotency_key] = record

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        cutoff = float(before) if before is not None else None
        now = time.time()
        with self._lock:
            stale = [
                key for key, record in self._idempotency.items()
                if (
                    record.created_at < cutoff
                    if cutoff is not None
                    else record.expires_at <= now
                )
            ]
            for key in stale:
                self._idempotency.pop(key, None)
            return len(stale)


class MemoryCheckpointRepository(CheckpointRepository):
    """内存 checkpoint 存储

    每个任务维护按版本升序的列表。单 loop 顺序执行下「写 checkpoint + 补写
    任务标记」两次赋值之间没有可失败点，因此无需额外事务机制。
    """

    def __init__(self):
        self._records: Dict[str, List[CheckpointRecord]] = {}
        self._lock = threading.Lock()

    async def save(self, task_id: str, version: int, state: Dict) -> None:
        record = CheckpointRecord(
            task_id=task_id,
            version=int(version),
            state=copy.deepcopy(state),
            created_at=datetime.now(timezone.utc),
        )
        with self._lock:
            records = self._records.setdefault(task_id, [])
            for index, existing in enumerate(records):
                if existing.version == record.version:
                    records[index] = record
                    break
            else:
                records.append(record)
                records.sort(key=lambda item: item.version)
        debug(f"Checkpoint v{version} saved for task {task_id}")

    async def load_latest(self, task_id: str) -> Optional[CheckpointRecord]:
        with self._lock:
            records = self._records.get(task_id)
            if not records:
                return None
            return copy.deepcopy(records[-1])

    async def load(self, task_id: str, version: int) -> Optional[CheckpointRecord]:
        with self._lock:
            for record in self._records.get(task_id, []):
                if record.version == version:
                    return copy.deepcopy(record)
        return None

    async def list_records(self, task_id: str) -> List[CheckpointRecord]:
        with self._lock:
            records = self._records.get(task_id) or []
            return copy.deepcopy(records)

    async def truncate(self, task_id: str, version: int) -> int:
        version = int(version)
        with self._lock:
            records = self._records.get(task_id)
            if not records:
                return 0
            kept = [record for record in records if record.version <= version]
            removed = len(records) - len(kept)
            if not removed:
                return 0
            if kept:
                self._records[task_id] = kept
            else:
                self._records.pop(task_id, None)
            return removed

    async def prune(self, task_id: str, keep: int) -> int:
        keep = max(0, int(keep))
        with self._lock:
            records = self._records.get(task_id)
            if not records or len(records) <= keep:
                return 0
            removed = len(records) - keep
            if keep == 0:
                self._records.pop(task_id, None)
            else:
                self._records[task_id] = records[removed:]
            return removed

    async def delete(self, task_id: str) -> None:
        with self._lock:
            self._records.pop(task_id, None)

    async def count(self) -> Optional[int]:
        """统计全部任务保留的 checkpoint 版本数"""
        with self._lock:
            return sum(len(records) for records in self._records.values())


class MemoryEventRepository(EventRepository):
    """进程内持久化事件存储（v1.6）。

    数据结构：``OrderedDict`` 保存全局事件顺序，按任务维护事件 ID 队列，
    另存消费者位点、重试状态与死信快照。所有操作共用一把锁；启用原子事件
    写入时由工厂注入任务仓储的锁，使「任务状态 + 事件」在同一个线程锁区间
    内完成。

    与 SQLite / Redis 不同，进程重启后事件、位点、重试与死信全部丢失；
    这里只承诺进程内重放与补偿。
    """

    def __init__(
            self,
            config: Optional[EventStoreConfig] = None,
            *,
            lock: Optional[Any] = None,
    ):
        self.config = config or EventStoreConfig(enabled=True)
        self._lock = lock if lock is not None else threading.Lock()
        self._events: Dict[str, EventRecord] = OrderedDict()
        self._task_events: Dict[str, Deque[str]] = {}
        self._task_meta: Dict[str, _TaskEventMeta] = {}
        self._offsets: Dict[str, int] = {}
        self._retries: Dict[str, Dict[str, _DeliveryRetry]] = {}
        self._dead_letters: Dict[str, Dict[str, EventDeadLetter]] = {}
        self._latest_sequence = 0
        self._last_pruned_sequence = 0
        self._count = 0

    async def append(self, drafts: Sequence[EventDraft]) -> List[EventRecord]:
        """原子追加事件；容量不足时不产生任何部分写入。"""
        items = list(drafts)
        if not items:
            return []
        for draft in items:
            if not isinstance(draft, EventDraft):
                raise TypeError("drafts must contain EventDraft instances")

        with self._lock:
            per_task: Dict[str, int] = {}
            for draft in items:
                per_task[draft.task_id] = per_task.get(draft.task_id, 0) + 1
            for task_id, added in per_task.items():
                meta = self._task_meta.get(task_id)
                current = meta.event_count if meta is not None else 0
                if current + added > self.config.max_events_per_task:
                    raise EventStoreFullError(
                        "task",
                        self.config.max_events_per_task,
                        task_id=task_id,
                    )

            if self._count + len(items) > self.config.max_total_events:
                if self.config.overflow_policy != "prune_terminal":
                    raise EventStoreFullError(
                        "total", self.config.max_total_events
                    )
                # 只有能腾出足够空间时才删除，避免“拒绝入队但仍清掉旧事件”
                if not self._make_room_locked(len(items)):
                    raise EventStoreFullError(
                        "total", self.config.max_total_events
                    )

            prepared: List[EventRecord] = []
            next_sequence = self._latest_sequence
            for draft in items:
                next_sequence += 1
                # 深拷贝在写入任何内部结构之前完成，拷贝失败不会留下半批事件
                prepared.append(draft.to_record(next_sequence).clone())

            self._latest_sequence = next_sequence
            for record in prepared:
                self._events[record.event_id] = record
                self._task_events.setdefault(record.task_id, deque()).append(
                    record.event_id
                )
                meta = self._task_meta.setdefault(record.task_id, _TaskEventMeta())
                meta.event_count += 1
                self._count += 1
            return [record.clone() for record in prepared]

    async def list_by_task(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """按任务查询事件；游标早于该任务清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None

        with self._lock:
            meta = self._task_meta.get(task_id)
            if meta is not None and after_sequence < meta.last_pruned_sequence:
                raise EventCursorExpiredError(
                    after_sequence,
                    self._oldest_task_sequence_locked(task_id, meta),
                    last_pruned_sequence=meta.last_pruned_sequence,
                    task_id=task_id,
                )

            results: List[EventRecord] = []
            for event_id in self._task_events.get(task_id, ()):
                record = self._events.get(event_id)
                if record is None or record.sequence <= after_sequence:
                    continue
                if wanted is not None and record.event_type not in wanted:
                    continue
                results.append(record.clone())
                if len(results) >= limit:
                    break
            return results

    async def list_after(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """跨任务查询事件；游标早于全局清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None

        with self._lock:
            if after_sequence < self._last_pruned_sequence:
                raise EventCursorExpiredError(
                    after_sequence,
                    self._oldest_global_sequence_locked(),
                    last_pruned_sequence=self._last_pruned_sequence,
                )

            results: List[EventRecord] = []
            for record in self._events.values():
                if record.sequence <= after_sequence:
                    continue
                if wanted is not None and record.event_type not in wanted:
                    continue
                results.append(record.clone())
                if len(results) >= limit:
                    break
            return results

    async def get(self, event_id: str) -> Optional[EventRecord]:
        """按事件 ID 读取；返回数据深拷贝。"""
        with self._lock:
            record = self._events.get(event_id)
            return record.clone() if record is not None else None

    async def latest_sequence(self) -> int:
        """已分配的最大序号；清理不改变该值。"""
        with self._lock:
            return self._latest_sequence

    async def oldest_sequence(self) -> int:
        """当前仍保留的最小序号；空存储返回 0。"""
        with self._lock:
            for record in self._events.values():
                return record.sequence
            return 0

    async def prune(self) -> int:
        """按保留策略清理单批事件，并清理过期死信。"""
        now = time.time()
        lifecycle_retention = self.config.terminal_retention_seconds
        progress_retention = self.config.progress_retention_seconds
        with self._lock:
            expired: List[str] = []
            for event_id, record in self._events.items():
                if record.event_class == EVENT_CLASS_PROGRESS:
                    if (
                        progress_retention > 0
                        and record.timestamp < now - progress_retention
                    ):
                        expired.append(event_id)
                elif (
                    lifecycle_retention > 0
                    and record.timestamp < now - lifecycle_retention
                ):
                    expired.append(event_id)
            expired = expired[:max(1, int(self.config.prune_batch_size))]
            for event_id in expired:
                self._remove_event_locked(event_id)
            self._prune_dead_letters_locked(now)
            return len(expired)
    async def purge_task(self, task_id: str) -> int:
        """删除某任务的全部事件并推进该任务清理水位。"""
        with self._lock:
            event_ids = list(self._task_events.get(task_id, ()))
            removed = 0
            for event_id in event_ids:
                if self._remove_event_locked(event_id):
                    removed += 1
            return removed

    async def get_offset(self, consumer: str) -> int:
        """读取消费者位点；未提交返回 0。"""
        self._require_consumer(consumer)
        with self._lock:
            return self._offsets.get(consumer, 0)

    async def commit_offset(self, consumer: str, sequence: int) -> None:
        """提交消费者位点；允许回退，但不得越过已分配的最大序号。"""
        self._require_consumer(consumer)
        if sequence < 0:
            raise ValueError("sequence must be >= 0")
        with self._lock:
            if sequence > self._latest_sequence:
                raise ValueError(
                    "cannot commit offset beyond latest event sequence"
                )
            self._offsets[consumer] = int(sequence)

    async def record_delivery_failure(
            self,
            consumer: str,
            record: EventRecord,
            error: str,
            next_attempt_at: float,
    ) -> int:
        """记录一次失败并返回累计失败次数。"""
        self._require_consumer(consumer)
        next_at = float(next_attempt_at)
        if next_at < 0:
            raise ValueError("next_attempt_at must be >= 0")
        with self._lock:
            entries = self._retries.setdefault(consumer, {})
            state = entries.get(record.event_id)
            attempts = (state.attempts if state is not None else 0) + 1
            entries[record.event_id] = _DeliveryRetry(
                record=record.clone(),
                attempts=attempts,
                next_attempt_at=next_at,
                last_error=str(error),
            )
            return attempts

    async def due_deliveries(
            self,
            consumer: str,
            now: float,
            limit: int,
    ) -> List[EventDelivery]:
        """返回已到期的重投快照，按到期时间与序号升序。"""
        self._require_consumer(consumer)
        limit = int(limit)
        if limit <= 0:
            return []
        with self._lock:
            entries = self._retries.get(consumer, {})
            due = [
                state for state in entries.values()
                if state.next_attempt_at <= now
            ]
            due.sort(
                key=lambda state: (
                    state.next_attempt_at,
                    state.record.sequence,
                )
            )
            return [
                EventDelivery(
                    record=state.record.clone(),
                    attempts=state.attempts,
                    last_error=state.last_error,
                    next_attempt_at=state.next_attempt_at,
                )
                for state in due[:limit]
            ]

    async def clear_delivery_failure(self, consumer: str, event_id: str) -> None:
        """清除指定事件的重试记录。"""
        self._require_consumer(consumer)
        with self._lock:
            entries = self._retries.get(consumer)
            if entries is None:
                return
            entries.pop(event_id, None)
            if not entries:
                self._retries.pop(consumer, None)

    async def move_to_dead_letter(
            self,
            consumer: str,
            record: EventRecord,
            reason: str,
    ) -> None:
        """移入死信；死信总量达到配置上限时抛容量错误。"""
        self._require_consumer(consumer)
        with self._lock:
            entries = self._dead_letters.get(consumer)
            already_exists = (
                entries is not None and record.event_id in entries
            )
            total = sum(len(items) for items in self._dead_letters.values())
            if not already_exists and total >= self.config.max_dead_letters:
                raise EventStoreFullError(
                    "dead_letter",
                    self.config.max_dead_letters,
                    consumer=consumer,
                )

            snapshot = record.clone()
            retry = self._retries.get(consumer, {}).pop(record.event_id, None)
            if consumer in self._retries and not self._retries[consumer]:
                self._retries.pop(consumer, None)
            if entries is None:
                entries = OrderedDict()
                self._dead_letters[consumer] = entries
            entries[record.event_id] = EventDeadLetter(
                consumer=consumer,
                event_id=record.event_id,
                sequence=record.sequence,
                attempts=retry.attempts if retry is not None else 1,
                reason=str(reason),
                created_at=time.time(),
                record=snapshot,
            )

    async def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ) -> List[EventDeadLetter]:
        """分页查询死信；指定消费者时只返回该消费者的死信。"""
        if consumer is not None:
            self._require_consumer(consumer)
        if offset < 0:
            raise ValueError("offset must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        with self._lock:
            consumers = [consumer] if consumer is not None else list(
                self._dead_letters
            )
            items: List[EventDeadLetter] = []
            for name in consumers:
                items.extend(self._dead_letters.get(name, {}).values())
            items.sort(
                key=lambda item: (
                    item.created_at,
                    item.sequence,
                    item.consumer,
                )
            )
            return [item.clone() for item in items[offset:offset + limit]]

    async def count_dead_letters(self, consumer: Optional[str] = None) -> int:
        """统计当前死信总量；指定消费者时只统计该消费者的死信。"""
        if consumer is not None:
            self._require_consumer(consumer)
        with self._lock:
            if consumer is not None:
                entries = self._dead_letters.get(consumer)
                return len(entries) if entries is not None else 0
            return sum(len(items) for items in self._dead_letters.values())

    async def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回重试队列，等待下一次投递。"""
        if consumer is not None:
            self._require_consumer(consumer)
        with self._lock:
            consumers = [consumer] if consumer is not None else list(
                self._dead_letters
            )
            for name in consumers:
                entries = self._dead_letters.get(name)
                if not entries:
                    continue
                letter = entries.get(event_id)
                if letter is None:
                    continue
                snapshot = letter.record.clone()
                entries.pop(event_id, None)
                if not entries:
                    self._dead_letters.pop(name, None)
                self._retries.setdefault(name, {})[event_id] = _DeliveryRetry(
                    record=snapshot,
                    attempts=0,
                    next_attempt_at=time.time(),
                )
                return True
            return False

    async def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除死信；``consumer`` 为空时删除全部消费者的死信。"""
        if consumer is not None:
            self._require_consumer(consumer)
        with self._lock:
            if consumer is not None:
                entries = self._dead_letters.pop(consumer, None)
                return len(entries) if entries is not None else 0
            total = sum(len(items) for items in self._dead_letters.values())
            self._dead_letters.clear()
            return total

    def _oldest_task_sequence_locked(
            self,
            task_id: str,
            meta: _TaskEventMeta,
    ) -> int:
        """任务当前最早可见序号；无剩余事件时取水位下一条。"""
        for event_id in self._task_events.get(task_id, ()):
            record = self._events.get(event_id)
            if record is not None:
                return record.sequence
        return meta.last_pruned_sequence + 1

    def _oldest_global_sequence_locked(self) -> int:
        """全局当前最早可见序号；空存储时取水位下一条。"""
        for record in self._events.values():
            return record.sequence
        return self._last_pruned_sequence + 1

    def _make_room_locked(self, incoming: int) -> bool:
        """为 incoming 条新事件腾出空间；生命周期事件不足时返回 False。"""
        need = self._count + incoming - self.config.max_total_events
        if need <= 0:
            return True
        candidates = [
            event_id for event_id, record in self._events.items()
            if record.event_class == EVENT_CLASS_LIFECYCLE
        ][:need]
        if len(candidates) < need:
            return False
        for event_id in candidates:
            self._remove_event_locked(event_id)
        return True

    def _remove_event_locked(self, event_id: str) -> bool:
        """删除单个事件并回写计数与任务/全局水位。"""
        record = self._events.pop(event_id, None)
        if record is None:
            return False

        task_events = self._task_events.get(record.task_id)
        if task_events is not None:
            try:
                task_events.remove(event_id)
            except ValueError:
                pass
            if not task_events:
                self._task_events.pop(record.task_id, None)

        meta = self._task_meta.get(record.task_id)
        if meta is None:
            meta = _TaskEventMeta()
            self._task_meta[record.task_id] = meta
        meta.event_count = max(0, meta.event_count - 1)
        meta.last_pruned_sequence = max(
            meta.last_pruned_sequence, record.sequence
        )
        self._last_pruned_sequence = max(
            self._last_pruned_sequence, record.sequence
        )
        self._count = max(0, self._count - 1)
        return True

    def _prune_dead_letters_locked(self, now: float) -> None:
        retention = self.config.dead_letter_retention_seconds
        if retention <= 0:
            return
        cutoff = now - retention
        for name in list(self._dead_letters):
            entries = self._dead_letters[name]
            expired = [
                event_id for event_id, letter in entries.items()
                if letter.created_at < cutoff
            ]
            for event_id in expired:
                entries.pop(event_id, None)
            if not entries:
                self._dead_letters.pop(name, None)

    @staticmethod
    def _require_consumer(consumer: str) -> None:
        if not isinstance(consumer, str) or not consumer:
            raise ValueError("consumer must be a non-empty string")


class MemoryQueueRepository(QueueRepository):
    """内存队列存储

    使用堆实现的优先级队列，支持按优先级排序。
    设计模式：Repository Pattern - 队列数据访问
    """

    #: 队列只存在内存中，进程重启后未执行的任务需要由任务表重建
    is_persistent = False

    def __init__(self):
        self._heap: List[Tuple[int, int, str]] = []  # (priority, sequence, task_id)
        # 队列可能被任务池内部循环与调用方循环同时访问，使用线程锁
        self._lock = threading.Lock()
        self._sequence = 0
        self._paused = False
        self._disabled = False
        # 逻辑在场集合：删除采用惰性删除（堆里留墓碑），size/pop/peek 都以此
        # 为准。避免每次 remove 都重建整个堆（O(n)），批量取消时不再退化为 O(n²)。
        self._present: set = set()
        self._removed: set = set()
        self._tombstones = 0

    def _enqueue_locked(self, task_id: str, priority: int) -> None:
        """在已持锁状态下入队一个任务（内部辅助）"""
        if task_id in self._present:
            self._present.discard(task_id)
            self._removed.add(task_id)
            self._tombstones += 1
        # 重新入队一个曾被移除的 id：先压缩掉旧墓碑，避免「墓碑 + 新条目」
        # 同时命中，导致同一个任务被弹出两次。
        if task_id in self._removed:
            self._compact_locked()
        self._sequence += 1
        heapq.heappush(self._heap, (priority, self._sequence, task_id))
        self._present.add(task_id)

    def _compact_locked(self) -> None:
        """在已持锁状态下重建堆，丢弃所有墓碑（O(n)，仅在必要时调用）"""
        if not self._removed:
            return
        removed = self._removed
        self._heap = [item for item in self._heap if item[2] not in removed]
        heapq.heapify(self._heap)
        removed.clear()
        self._tombstones = 0

    async def push(self, task_id: str, priority: int, delay: float = 0) -> None:
        """入队

        使用优先级作为第一排序键，序列号作为第二排序键确保 FIFO。

        Args:
            task_id: 任务ID
            priority: 优先级（数字越小优先级越高）
            delay: 内存队列不支持延迟，传入正数时拒绝
        """
        if delay > 0:
            raise ValueError("MemoryQueueRepository does not support delayed tasks")
        with self._lock:
            self._enqueue_locked(task_id, priority)
            if is_debug_enabled():
                debug(f"Queue push: task_id={task_id}, priority={priority}, seq={self._sequence}")

    async def push_batch(self, items: List[Tuple[str, int]]) -> int:
        """批量入队

        直接在同一把锁内逐条入堆：消费者同样持锁取任务，不会观察到半批
        入队的中间状态。旧实现为“整堆复制 + heapify”，单次写入成本与当前
        队列总量成正比，批量提交到大队列时会明显放大。
        """
        if not items:
            return 0

        with self._lock:
            for task_id, priority in items:
                self._enqueue_locked(task_id, priority)
        return len(items)

    async def pop(self, count: int = 1) -> List[str]:
        """出队

        弹出优先级最高的任务（priority 最小的）。

        Args:
            count: 弹出数量

        Returns:
            任务ID列表
        """
        with self._lock:
            if self._paused:
                if is_debug_enabled():
                    debug("Queue pop skipped: queue is paused")
                return []

            if not self._heap:
                return []

            result = []
            while self._heap and len(result) < count:
                priority, seq, task_id = heapq.heappop(self._heap)
                if task_id in self._removed:
                    # 墓碑：清掉记账后继续取下一个
                    self._removed.discard(task_id)
                    self._tombstones -= 1
                    continue
                if task_id not in self._present:
                    # 同一 id 的重复条目（重复入队）：只认第一次
                    continue
                self._present.discard(task_id)
                result.append(task_id)
                if is_debug_enabled():
                    debug(f"Queue pop: task_id={task_id}, priority={priority}, seq={seq}")

            return result

    async def remove(self, task_id: str) -> bool:
        """移除任务（惰性删除：仅打墓碑，不重建堆）

        Args:
            task_id: 任务ID

        Returns:
            是否成功移除
        """
        with self._lock:
            if task_id not in self._present:
                # QueueScheduler.remove 会先试优先级队列、再试延迟队列，
                # 因此这里“未命中”属于正常流程，不应作为告警输出。
                if is_debug_enabled():
                    debug(f"Queue remove: task_id={task_id} not found")
                return False

            self._present.discard(task_id)
            self._removed.add(task_id)
            self._tombstones += 1
            # 墓碑过多时压缩一次，避免堆无限膨胀
            if self._tombstones > 1024 and self._tombstones * 2 > len(self._heap):
                self._compact_locked()
            if is_debug_enabled():
                debug(f"Queue remove: task_id={task_id} removed")
            return True

    async def size(self) -> int:
        """获取队列大小（逻辑在场数量，不含墓碑）

        Returns:
            队列中的任务数量
        """
        with self._lock:
            return len(self._present)

    async def peek(self, count: int = 1) -> List[str]:
        """查看队首任务

        Args:
            count: 查看数量

        Returns:
            任务ID列表
        """
        with self._lock:
            if not self._present:
                return []
            overscan = min(len(self._heap), count + self._tombstones)
            result: List[str] = []
            seen: set = set()
            for _, _, task_id in heapq.nsmallest(overscan, self._heap):
                if task_id in self._removed or task_id not in self._present:
                    continue
                if task_id in seen:
                    continue
                seen.add(task_id)
                result.append(task_id)
                if len(result) >= count:
                    break
            if is_debug_enabled():
                debug(f"Queue peek: {result}")
            return result

    async def snapshot(self) -> List[Tuple[str, int, float]]:
        """返回内存队列快照；内存后端不支持持久化延迟队列。"""
        with self._lock:
            return [
                (task_id, priority, 0.0)
                for priority, _, task_id in self._heap
                if task_id not in self._removed
            ]

    async def contains(self, task_id: str) -> bool:
        with self._lock:
            return task_id in self._present

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        with self._lock:
            if task_id not in self._present:
                return False
            self._enqueue_locked(task_id, priority)
            return True

    async def count_by_priority(self) -> Dict[Any, int]:
        """统计各优先级排队任务数（跳过墓碑；系统保留带聚合为 ``system``）"""
        with self._lock:
            counts: Dict[Any, int] = {}
            system = 0
            for priority, _, task_id in self._heap:
                if task_id in self._removed:
                    continue
                if priority < 0:
                    system += 1
                else:
                    counts[priority] = counts.get(priority, 0) + 1
            if system:
                counts["system"] = system
            return counts

    async def clear(self) -> None:
        """清空队列"""
        with self._lock:
            self._heap.clear()
            self._present.clear()
            self._removed.clear()
            self._tombstones = 0
            self._sequence = 0
            if is_debug_enabled():
                debug("Queue cleared")

    async def pause(self) -> None:
        """暂停队列（暂停出队）"""
        self._paused = True
        debug("Queue paused")

    async def resume(self) -> None:
        """恢复队列（恢复出队）"""
        self._paused = False
        debug("Queue resumed")

    async def is_paused(self) -> bool:
        """检查队列是否暂停

        Returns:
            是否暂停
        """
        return self._paused

    async def disable(self) -> None:
        """禁用队列（禁用入队）"""
        self._disabled = True
        debug("Queue disabled")

    async def enable(self) -> None:
        """启用队列（启用入队）"""
        self._disabled = False
        debug("Queue enabled")

    async def is_disabled(self) -> bool:
        """检查队列是否禁用

        Returns:
            是否禁用
        """
        return self._disabled


class MemoryContextStore:
    """进程内 Blackboard：``key -> (value, expires_at)``（v1.14 起属 BlackboardStore）

    TTL 采用惰性过期（读取时判定）+ 写入时顺带清扫，不启动后台线程。
    ``max_entries`` 达到上限时按 LRU 淘汰最久未使用的键（None 表示不限）。
    """

    def __init__(self, max_entries: Optional[int] = None):
        self._max_entries = validate_blackboard_max_entries(max_entries)
        self._data: OrderedDict[str, Tuple[Any, Optional[float]]] = OrderedDict()
        # 过期时间最小堆：(expires_at, key)。写入 TTL 键时入堆，惰性清理时
        # 只弹出已到期项，避免每次写入都全量扫描所有键（旧实现为 O(n)）。
        self._expiry: List[Tuple[float, str]] = []
        self._lock = threading.Lock()

    @staticmethod
    def _is_expired(expires_at: Optional[float]) -> bool:
        return expires_at is not None and expires_at <= time.time()

    def _purge_expired_locked(self) -> None:
        """在已持锁状态下弹出已到期的堆顶条目（惰性清理）"""
        now = time.time()
        expiry = self._expiry
        data = self._data
        while expiry and expiry[0][0] <= now:
            _, name = heapq.heappop(expiry)
            item = data.get(name)
            # 只删除仍处于该过期时刻的条目：键可能已被覆盖为更长 TTL 或无 TTL，
            # 此时旧堆条目属于陈旧记录，直接丢弃即可。
            if item is not None and item[1] is not None and item[1] <= now:
                data.pop(name, None)

    def set(self, key: str, value: Any, ttl: Optional[float] = None) -> bool:
        """写入或覆盖一个键；``ttl`` 为秒，None 表示不过期"""
        expires_at = time.time() + float(ttl) if ttl is not None else None
        with self._lock:
            data = self._data
            self._purge_expired_locked()
            if key in data:
                del data[key]
            if self._max_entries is not None:
                while len(data) >= self._max_entries:
                    data.popitem(last=False)
            data[key] = (copy.deepcopy(value), expires_at)
            if expires_at is not None:
                heapq.heappush(self._expiry, (expires_at, key))
        return True

    def get(self, key: str) -> Any:
        """读取一个键；不存在或已过期返回 None"""
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            value, expires_at = item
            if self._is_expired(expires_at):
                self._data.pop(key, None)
                return None
            self._data.move_to_end(key)
            return copy.deepcopy(value)

    def delete(self, key: str) -> bool:
        """删除一个键，返回是否命中"""
        with self._lock:
            return self._data.pop(key, None) is not None

    def count(self) -> int:
        """统计未过期键的数量（统计时顺带清理过期条目）"""
        with self._lock:
            self._purge_expired_locked()
            return len(self._data)


class MemoryBlackboardStore(BlackboardStore):
    """BlackboardStore 的进程内实现（包装 MemoryContextStore 并支持 scope）"""

    #: 进程内实现可安全提供同步 API（任务执行线程内也可调用）
    supports_sync = True

    def __init__(self, max_entries: Optional[int] = None):
        self._store = MemoryContextStore(max_entries=max_entries)

    @staticmethod
    def _composed(key: str, scope: Optional[str]) -> str:
        validate_blackboard_key(key)
        scope_text = normalize_blackboard_scope(scope)
        # 长度前缀保证任意 scope / key 组合都不会碰撞（scope 为空即全局命名空间）
        return f"{len(scope_text)}:{scope_text}{key}"

    def set_sync(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> bool:
        return self._store.set(self._composed(key, scope), value, ttl)

    def get_sync(self, key: str, *, scope: Optional[str] = None) -> Any:
        return self._store.get(self._composed(key, scope))

    def delete_sync(self, key: str, *, scope: Optional[str] = None) -> bool:
        return self._store.delete(self._composed(key, scope))

    def count_sync(self) -> int:
        return self._store.count()

    async def set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> bool:
        return self.set_sync(key, value, ttl, scope=scope)

    async def get(self, key: str, *, scope: Optional[str] = None) -> Any:
        return self.get_sync(key, scope=scope)

    async def delete(self, key: str, *, scope: Optional[str] = None) -> bool:
        return self.delete_sync(key, scope=scope)

    async def count(self) -> int:
        return self.count_sync()
