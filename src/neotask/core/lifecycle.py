"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: lifecycle.py
@Description: 任务生命周期管理 - 单一职责原则
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import copy
import os
import random
import socket
import threading
import time
from collections import deque
from datetime import datetime
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

from neotask.common.constants import (
    DEFAULT_LIFECYCLE_CACHE_MAX_SIZE,
    DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL,
    DEFAULT_PROGRESS_FLUSH_DELTA,
    DEFAULT_PROGRESS_FLUSH_INTERVAL,
    DEFAULT_RUNNING_PERSIST_DELAY,
    EventType,
    FailureReason,
)
from neotask.common.error_codes import TaskErrorCode, build_error_info
from neotask.common.exceptions import (
    TaskAlreadyExistsError,
    TaskCancelledError,
    TaskFailedError,
    TaskNotFoundError,
)
from neotask.common.logger import debug, info, is_debug_enabled, warning
from neotask.core.budget import (
    budget_exceeded_message,
    budget_scope_exceeded_message,
    build_budget_snapshot,
    build_task_budget_snapshot,
)
from neotask.core.checkpoint import CHECKPOINT_DATA_KEY, CHECKPOINT_ROLLBACK_KEY
from neotask.core.cost import (
    normalize_cost_amount,
    normalize_usage_count,
    round_cost,
)
from neotask.core.future import FutureManager, TaskFuture
from neotask.core.signal import SIGNAL_DATA_KEY, normalize_waiting_metadata
from neotask.event.bus import EventBus, TaskEvent
from neotask.models.event import EventDraft
from neotask.models.idempotency import IdempotencyRecord, IdempotencySubmitResult
from neotask.models.query import TaskQuery
from neotask.models.task import Task, TaskPriority, TaskStats, TaskStatus
from neotask.models.task_fields import normalize_checkpoint_rollback_reason
from neotask.storage.base import CheckpointRepository, TaskRepository
from neotask.utils.async_utils import run_uninterruptibly

#: 进度落库硬性最小间隔（秒）。同一任务两次进度写入间隔小于该值时跳过存储
#: 写入，但 ``task.progress`` 事件仍会正常推送，保证订阅方实时可见。
#: 该行为固定、不提供配置项，避免业务方高频上报把存储写放大。
PROGRESS_MIN_WRITE_INTERVAL = 0.5

#: 持久化进度事件的最小写入间隔（秒）。进度事件不参与状态事务，按间隔节流后
#: 独立追加；到达 100% 时强制写入，保证终态前最后一次进度可回放。
PROGRESS_EVENT_MIN_INTERVAL = 1.0

#: CAS 冲突原因记录上限；worker 读取后即清除，仅防御直接调用 lifecycle 的路径
_MAX_CONFLICT_REASONS = 256


class _DeferredRunningWrite:
    """一条延迟落库的 RUNNING 状态句柄

    - ``done``：任务在窗口内完成时置位，后台协程据此跳过这次 RUNNING 写入
    - ``force``：关闭时置位，即使 ``done`` 已置位也强制落库当前 RUNNING 状态
    - ``persisted``：这次延迟写入是否真的改写了存储（False = 存储仍是 PENDING）
    - ``flush_task``：后台协程，终态写入前会先等待它结束，保证写入顺序
    """

    __slots__ = (
        "active", "claimed", "done", "flush_task", "force", "persisted",
        "task_obj",
    )

    def __init__(self, task: Task, done: asyncio.Event):
        self.task_obj = task
        self.done = done
        self.force = False
        self.persisted = False
        self.flush_task: Optional[asyncio.Task] = None
        self.active = True
        self.claimed = False


class TaskLifecycleManager:
    """任务生命周期管理器

    职责：
    - 任务的CRUD操作
    - 状态转换
    - 结果存储
    - Future管理

    设计模式：Facade Pattern - 封装存储和事件
    """

    def __init__(
            self,
            task_repo: TaskRepository,
            event_bus: Optional[EventBus] = None,
            cache_enabled: bool = True,
            progress_flush_interval: float = DEFAULT_PROGRESS_FLUSH_INTERVAL,
            progress_flush_delta: float = DEFAULT_PROGRESS_FLUSH_DELTA,
            progress_flush_batch_interval: float = DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL,
            cache_max_size: int = DEFAULT_LIFECYCLE_CACHE_MAX_SIZE,
            running_persist_delay: float = DEFAULT_RUNNING_PERSIST_DELAY,
            checkpoint_repo: Optional[CheckpointRepository] = None,
            checkpoint_keep_versions: int = 5,
            durable_events: bool = False,
            node_id: str = "",
            persist_progress: bool = False,
    ):
        self._task_repo = task_repo
        self._event_bus = event_bus
        self._future_manager = FutureManager()
        self._cache: Dict[str, Task] = {}
        self._cache_enabled = cache_enabled
        self._cache_max_size = cache_max_size
        # 一旦发生过淘汰，缓存不再完整，统计需回退到存储层
        self._cache_evicted = False
        # 终态任务按进入缓存的时间排队，淘汰时直接取队首，避免全量扫描
        self._terminal_cache_ids: deque[str] = deque()
        self._terminal_cache_set: set = set()
        # 缓存可能被 TaskPool 内部循环与调用方循环同时访问，使用线程锁保护
        self._lock = threading.Lock()
        # 进度写入节流：task_id -> (最近落库时间, 最近落库进度)
        self._progress_flush_interval = progress_flush_interval
        self._progress_flush_delta = progress_flush_delta
        self._progress_flush_state: Dict[str, tuple] = {}
        # 写回缓存：待批量落库的进度，task_id -> (progress, message)
        self._progress_flush_batch_interval = progress_flush_batch_interval
        self._pending_progress: Dict[str, Tuple] = {}
        self._progress_dirty: set = set()
        self._flusher_task: Optional[asyncio.Task] = None
        self._write_behind_enabled = False
        # 执行侧写入优化：RUNNING 状态延迟落库窗口（0 = 立即落库）
        self._running_persist_delay = running_persist_delay
        self._deferred_running: Dict[str, _DeferredRunningWrite] = {}
        # checkpoint：None 表示功能未启用（save_checkpoint 返回 0，不抛异常）
        self._checkpoint_repo = checkpoint_repo
        self._checkpoint_keep_versions = max(0, int(checkpoint_keep_versions))
        self._enqueue_locks: Dict[int, asyncio.Lock] = {}
        self._enqueue_locks_guard = threading.Lock()
        # v1.6 持久化事件：与状态写入同事务提交事件草稿
        self._durable_events = durable_events
        self._event_node_id = node_id
        # v1.8 fencing：终态写入被拒时记录原因，供 worker 区分过期 fence 与状态竞争
        self._conflict_reasons: Dict[str, str] = {}
        # v1.11 依赖释放：由 TaskPool / TaskEngine 装配，缺省表示不处理依赖
        self._dependency_manager: Optional[Any] = None
        # P1 进度事件：不进状态事务，按最小间隔独立追加，仅在事件存储启用时生效
        self._persist_progress = bool(persist_progress) and durable_events
        self._progress_event_state: Dict[str, float] = {}
        if durable_events and running_persist_delay > 0:
            raise ValueError(
                "running_persist_delay must be 0 when durable events are enabled"
            )

    def _event_drafts(
            self,
            event_type: str,
            task_id: str,
            data: Any = None,
    ) -> Tuple[EventDraft, ...]:
        """构造随状态写入提交的事件草稿；未启用时返回空元组"""
        if not self._durable_events:
            return ()
        return (
            EventDraft(event_type, task_id, data, node_id=self._event_node_id),
        )


    async def create_task(
            self,
            data: Dict[str, Any],
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            node_id: str = "default",
            ttl: int = 3600,
            parent_task_id: Optional[str] = None,
            parent_trigger: str = "none",
            restore_pending: bool = True,
            group: Optional[str] = None,
            task_type: str = "",
            batch_id: str = "",
            session_id: str = "",
            agent_id: str = "",
            agent_version: str = "",
            tags: Optional[List[str]] = None,
            metadata: Optional[Dict[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            retry_backoff: str = "",
            retry_max_delay: Optional[float] = None,
            executor_options: Optional[Dict[str, Any]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            budget_scope_id: str = "",
            budget_scope_max_cost: Optional[float] = None,
            budget_scope_max_tokens: Optional[int] = None,
    ) -> Task:
        """创建任务"""
        task_id = task_id or self._generate_task_id()

        # 公开入口严格校验：系统保留带与非法值一律拒绝
        priority_enum = TaskPriority.coerce(priority)

        # 先创建任务，再由存储判定是否重复：Redis 用单条 Lua、SQLite 用
        # INSERT OR IGNORE 原子完成「查重 + 写入」，避免额外的查询往返
        task = Task(
            task_id=task_id,
            data=data,
            priority=priority_enum,
            node_id=node_id,
            ttl=ttl,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger or "none",
            restore_pending=restore_pending,
            group=group,
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id,
            agent_version=agent_version,
            tags=list(tags or []),
            metadata=dict(metadata or {}),
            max_retries=max_retries,
            retry_delay=retry_delay,
            retry_backoff=retry_backoff or "",
            retry_max_delay=retry_max_delay,
            executor_options=dict(executor_options) if executor_options else None,
            max_cost=max_cost,
            max_tokens=max_tokens,
            budget_scope_id=budget_scope_id,
            budget_scope_max_cost=budget_scope_max_cost,
            budget_scope_max_tokens=budget_scope_max_tokens,
        )

        if not await self._task_repo.save_if_absent(
                task,
                events=self._event_drafts(
                    EventType.CREATED, task_id, task.to_dict()
                ),
        ):
            raise TaskAlreadyExistsError(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, task)

        await self._emit_event(EventType.CREATED, task_id, task.to_dict())

        return task

    async def create_task_and_enqueue(
            self,
            data: Dict[str, Any],
            max_size: int,
            task_id: Optional[str] = None,
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            node_id: str = "default",
            ttl: int = 3600,
            parent_task_id: Optional[str] = None,
            parent_trigger: str = "none",
            push: Optional[Callable[[str, int, float], Awaitable[bool]]] = None,
            group: Optional[str] = None,
            task_type: str = "",
            batch_id: str = "",
            session_id: str = "",
            agent_id: str = "",
            agent_version: str = "",
            tags: Optional[List[str]] = None,
            metadata: Optional[Dict[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            retry_backoff: str = "",
            retry_max_delay: Optional[float] = None,
            executor_options: Optional[Dict[str, Any]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            budget_scope_id: str = "",
            budget_scope_max_cost: Optional[float] = None,
            budget_scope_max_tokens: Optional[int] = None,
    ) -> Tuple[Task, Optional[bool]]:
        """创建任务并尝试一次原子入队（提交快路径）

        Returns:
            ``(task, queued)``:
            - ``queued=True``：存储层已原子完成「创建 + 入队」
            - ``queued=False``：任务已创建，但队列已满
            - ``queued=None``：后端不支持合并，调用方需自行 ``push``
        """
        task_id = task_id or self._generate_task_id()

        priority_enum = TaskPriority.coerce(priority)

        task = Task(
            task_id=task_id,
            data=data,
            priority=priority_enum,
            node_id=node_id,
            ttl=ttl,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger or "none",
            restore_pending=False,
            group=group,
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id,
            agent_version=agent_version,
            tags=list(tags or []),
            metadata=dict(metadata or {}),
            max_retries=max_retries,
            retry_delay=retry_delay,
            retry_backoff=retry_backoff or "",
            retry_max_delay=retry_max_delay,
            executor_options=dict(executor_options) if executor_options else None,
            max_cost=max_cost,
            max_tokens=max_tokens,
            budget_scope_id=budget_scope_id,
            budget_scope_max_cost=budget_scope_max_cost,
            budget_scope_max_tokens=budget_scope_max_tokens,
        )

        created_data = task.to_dict()
        created_events = self._event_drafts(
            EventType.CREATED, task_id, created_data
        )
        queued = await self._task_repo.save_if_absent_and_enqueue(
            task, max_size, events=created_events
        )
        if queued is None:
            if not await self._task_repo.save_if_absent(
                    task, events=created_events
            ):
                raise TaskAlreadyExistsError(task_id)
            if push is None:
                return task, None
            queued = await push(task_id, priority_enum.value, 0)
            if queued:
                await self._enqueue_created_task(task_id, priority_enum.value)
        task.restore_pending = bool(queued)
        self._cache_discard(task_id)

        await self._emit_event(EventType.CREATED, task_id, created_data)

        return task, queued

    async def create_task_and_enqueue_idempotent(
            self,
            task: Task,
            max_size: int,
            *,
            idempotency_key: str,
            request_digest: str,
            expires_at: float,
            delay: float = 0.0,
            push: Optional[Callable[[str, int, float], Awaitable[bool]]] = None,
            remove: Optional[Callable[[str], Awaitable[bool]]] = None,
            enqueue: bool = True,
    ) -> Optional[IdempotencySubmitResult]:
        """原子幂等提交（创建 + 入队 + 记录）。

        Returns:
            None: 后端不支持原子实现，调用方需走非原子回退
            结果对象: created / duplicate / conflict / full
        """
        created_data = task.to_dict()
        created_events = self._event_drafts(
            EventType.CREATED, task.task_id, created_data
        )
        result = await self._task_repo.submit_with_idempotency(
            task,
            max_size,
            idempotency_key=idempotency_key,
            request_digest=request_digest,
            expires_at=expires_at,
            delay=delay,
            events=created_events,
            push=push,
            remove=remove,
            enqueue=enqueue,
        )
        if result is not None and result.created:
            self._cache_discard(task.task_id)
            await self._emit_event(EventType.CREATED, task.task_id, created_data)
        return result

    async def _enqueue_created_task(
            self, task_id: str, priority: int
    ) -> bool:
        """非原子后端创建快路径的入队与恢复标记。"""
        task = await self.get_task(task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        task.restore_pending = True
        if not await self._task_repo.save_fields_if_status(
            task, ("restore_pending",), TaskStatus.PENDING
        ):
            return False
        return True

    async def update_task_priority(
            self,
            task_id: str,
            priority: Union[int, TaskPriority],
    ) -> bool:
        """仅更新 PENDING 任务的用户优先级（CAS）；非 PENDING 或不存在返回 False。"""
        priority_enum = TaskPriority.coerce(priority)
        task = await self.get_task(task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        if task.priority == priority_enum:
            return True
        task.priority = priority_enum
        if not await self._task_repo.save_fields_if_status(
            task, ("priority",), TaskStatus.PENDING
        ):
            self._cache_discard(task_id)
            return False
        if self._cache_enabled:
            self._cache_put(task_id, task)
        return True

    async def create_tasks(
            self,
            data_list: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            node_id: str = "default",
            ttl: int = 3600,
            group: Optional[str] = None,
    ) -> List[str]:
        """批量创建任务，返回实际创建成功的 task_id 列表。

        与逐条 :meth:`create_task` 的区别：落库只做一次批量写入（SQLite 单事务
        / Redis pipeline），且不逐条查询是否存在；已存在的 task_id 会被跳过。
        """
        tasks = self.build_tasks(data_list, priority, node_id, ttl, group=group)
        return await self.persist_tasks(tasks)

    def build_tasks(
            self,
            data_list: List[Dict[str, Any]],
            priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
            node_id: str = "default",
            ttl: int = 3600,
            restore_pending: bool = True,
            group: Optional[str] = None,
            parent_task_id: Optional[str] = None,
            parent_trigger: str = "none",
            task_type: str = "",
            batch_id: str = "",
            session_id: str = "",
            agent_id: str = "",
            agent_version: str = "",
            tags: Optional[List[str]] = None,
            metadata: Optional[Dict[str, Any]] = None,
            max_retries: Optional[int] = None,
            retry_delay: Optional[float] = None,
            retry_backoff: str = "",
            retry_max_delay: Optional[float] = None,
            executor_options: Optional[Dict[str, Any]] = None,
            max_cost: Optional[float] = None,
            max_tokens: Optional[int] = None,
            budget_scope_id: str = "",
            budget_scope_max_cost: Optional[float] = None,
            budget_scope_max_tokens: Optional[int] = None,
    ) -> List[Task]:
        """构造一批任务对象（纯内存操作，不落库）

        供批量提交先完成全部序列化/校验，再一次性写入，避免中途失败留下
        半批数据。
        """
        if not data_list:
            return []

        priority_enum = TaskPriority.coerce(priority)

        # 批内去重：任务 ID 精度到微秒 + 随机后缀，批量生成时仍可能撞车
        tasks: List[Task] = []
        generated: set = set()
        for data in data_list:
            task_id = self._generate_task_id()
            while task_id in generated:
                task_id = self._generate_task_id()
            generated.add(task_id)
            tasks.append(Task(
                task_id=task_id,
                data=data,
                priority=priority_enum,
                node_id=node_id,
                ttl=ttl,
                restore_pending=restore_pending,
                group=group,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger or "none",
                task_type=task_type,
                batch_id=batch_id,
                session_id=session_id,
                agent_id=agent_id,
                agent_version=agent_version,
                tags=list(tags or []),
                metadata=dict(metadata or {}),
                max_retries=max_retries,
                retry_delay=retry_delay,
                retry_backoff=retry_backoff or "",
                retry_max_delay=retry_max_delay,
                executor_options=dict(executor_options) if executor_options else None,
                max_cost=max_cost,
                max_tokens=max_tokens,
                budget_scope_id=budget_scope_id,
                budget_scope_max_cost=budget_scope_max_cost,
                budget_scope_max_tokens=budget_scope_max_tokens,
            ))
        return tasks

    async def persist_tasks_and_enqueue(
            self,
            tasks: List[Task],
            max_size: int,
            all_or_nothing: bool = True,
    ) -> Optional[Tuple[List[str], List[bool]]]:
        """优先由存储原子完成批量创建与入队；不支持时返回 None。"""
        created_payloads = {
            task.task_id: task.to_dict() for task in tasks
        }
        created_events = tuple(
            draft
            for task in tasks
            for draft in self._event_drafts(
                EventType.CREATED,
                task.task_id,
                created_payloads[task.task_id],
            )
        )
        outcome = await self._task_repo.save_batch_if_absent_and_enqueue(
            tasks, max_size, all_or_nothing, events=created_events
        )
        if outcome is None:
            return None
        saved_ids, queue_results = outcome
        results = dict(zip(saved_ids, queue_results))
        for task in tasks:
            if task.task_id not in results:
                continue
            task.restore_pending = results[task.task_id]
            self._cache_discard(task.task_id)
            await self._emit_event(
                EventType.CREATED,
                task.task_id,
                created_payloads[task.task_id],
            )
        return saved_ids, queue_results

    async def mark_tasks_restorable(self, task_ids: List[str]) -> None:
        """非持久后端的批量入队成功后补齐恢复标记。"""
        for task_id in task_ids:
            task = await self.get_task(task_id, refresh=True)
            if task is None or task.status != TaskStatus.PENDING:
                continue
            task.restore_pending = True
            await self._task_repo.save_fields_if_status(
                task, ("restore_pending",), TaskStatus.PENDING
            )
            self._cache_discard(task_id)

    async def persist_tasks(self, tasks: List[Task]) -> List[str]:
        """把已构造的任务一次性写入存储，并发布创建事件

        批量写入失败时由存储层整体回滚（SQLite 单事务），调用方不会看到
        半批任务。返回实际新增的 task_id 列表。
        """
        if not tasks:
            return []

        created_payloads = {
            task.task_id: task.to_dict() for task in tasks
        }
        created_events = tuple(
            draft
            for task in tasks
            for draft in self._event_drafts(
                EventType.CREATED,
                task.task_id,
                created_payloads[task.task_id],
            )
        )
        saved_ids = await self._task_repo.save_batch(
            tasks, events=created_events
        )
        saved_set = set(saved_ids)

        created: List[str] = []
        for task in tasks:
            if task.task_id not in saved_set:
                continue
            if self._cache_enabled:
                self._cache_put(task.task_id, task)
            await self._emit_event(
                EventType.CREATED,
                task.task_id,
                created_payloads[task.task_id],
            )
            created.append(task.task_id)

        return created

    async def delete_tasks(self, task_ids: List[str]) -> int:
        """批量删除任务（批量提交失败时的回滚手段）"""
        if not task_ids:
            return 0

        for task_id in task_ids:
            await self._discard_deferred_running(task_id)
        deleted = await self._task_repo.delete_batch(task_ids)
        await self._delete_checkpoints(task_ids)
        if self._cache_enabled:
            with self._lock:
                for task_id in task_ids:
                    self._cache.pop(task_id, None)
                    self._terminal_cache_set.discard(task_id)
        for task_id in task_ids:
            self._clear_progress_flush(task_id)
            await self._future_manager.remove(task_id)
        return deleted

    def _merge_fetched_task(
            self,
            task_id: str,
            task: Optional[Task],
            cached_before: Optional[Task],
    ) -> Optional[Task]:
        if task and self._cache_enabled:
            with self._lock:
                cached = self._cache.get(task_id)
                if cached is not cached_before:
                    if cached is not None:
                        return cached
                    # 本地缓存已被丢弃：只返回本次快照，不再写回缓存
                    return task
                deferred = self._deferred_running.get(task_id)
                if (
                    cached is not None
                    and cached.status == TaskStatus.RUNNING
                    and deferred is not None
                    and not deferred.persisted
                    and task.status == TaskStatus.PENDING
                ):
                    merged = self._shadow_task(cached)
                    fields = (
                        "data", "progress", "progress_message",
                        "checkpoint_version", "estimated_cost", "cost_tracking",
                    )
                    if task_id in self._progress_dirty:
                        fields = tuple(
                            field for field in fields
                            if field not in ("progress", "progress_message")
                        )
                    for field in fields:
                        setattr(merged, field, getattr(task, field))
                    self._cache[task_id] = merged
                    return merged
                self._cache[task_id] = task
        return task

    async def get_task(self, task_id: str, refresh: bool = False) -> Optional[Task]:
        """获取任务

        同一实例内的所有状态写入（start/complete/fail/cancel/update_status）都会
        同步刷新缓存，故缓存对本实例始终权威。跨实例场景（多进程/多节点共享
        同一存储）下缓存可能落后于其它实例写入的状态与 ``__signal__`` 数据，
        执行与唤醒判定需要最新数据时应传 ``refresh=True`` 回查存储。

        Args:
            task_id: 任务 ID
            refresh: 为 True 时绕过缓存直接读存储，并用读到的对象刷新缓存

        Returns:
            任务对象；不存在时返回 None
        """
        if self._cache_enabled and not refresh:
            with self._lock:
                if task_id in self._cache:
                    return self._cache[task_id]

        # 读取期间本地可能完成状态转换（如 start_task 写入 RUNNING）。仓储快照
        # 早于这些写入，直接回填会把新状态覆盖回 PENDING，随后 complete_task
        # 会误判状态并拒绝收尾。读取前记录缓存对象身份，回填时若已被替换或
        # 丢弃，则以缓存中的本地状态为准（它一定比本次读取更新）。
        cached_before = None
        if self._cache_enabled:
            with self._lock:
                cached_before = self._cache.get(task_id)

        # 从存储获取
        task = await self._task_repo.get(task_id)
        return self._merge_fetched_task(task_id, task, cached_before)

    async def get_many(
            self,
            task_ids: Sequence[str],
            refresh: bool = False,
    ) -> List[Optional[Task]]:
        """批量获取任务；返回列表与输入等长，重复 ID 在各自位置重复。

        ``refresh=True`` 时绕过缓存批量回查仓储并刷新缓存，语义与逐条
        :meth:`get_task` 一致；等待类 API 用它把每轮回查合并为一次批量读取。
        """
        if not task_ids:
            return []
        unique_ids = list(dict.fromkeys(task_ids))
        results: Dict[str, Optional[Task]] = {}
        cached_before: Dict[str, Optional[Task]] = {}

        if self._cache_enabled:
            with self._lock:
                if not refresh:
                    for task_id in unique_ids:
                        if task_id in self._cache:
                            results[task_id] = self._cache[task_id]
                for task_id in unique_ids:
                    if task_id not in results:
                        cached_before[task_id] = self._cache.get(task_id)

        fetch_ids = [task_id for task_id in unique_ids if task_id not in results]
        if fetch_ids:
            fetched = await self._task_repo.get_many(fetch_ids)
            for task_id, task in zip(fetch_ids, fetched):
                results[task_id] = self._merge_fetched_task(
                    task_id,
                    task,
                    cached_before.get(task_id),
                )
        return [results.get(task_id) for task_id in task_ids]

    async def update_status(
            self,
            task_id: str,
            status: TaskStatus,
            **kwargs
    ) -> bool:
        """更新任务状态

        写入以读取到的旧状态为 CAS 条件：并发转换时只有一方生效，
        失败方不会覆盖对方的写入。
        """
        task = await self.get_task(task_id)
        if not task:
            return False

        old_status = task.status
        shadow = self._shadow_task(task)
        shadow.status = status

        # 更新额外字段
        fields = ["status"]
        for key, value in kwargs.items():
            if hasattr(shadow, key):
                setattr(shadow, key, value)
                fields.append(key)

        # 只落库发生变化的字段，避免重写整条任务记录
        event_data = {
            "old_status": old_status.value,
            "new_status": status.value,
        }
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                old_status,
                events=self._event_drafts(
                    EventType.STATUS_CHANGED, task_id, event_data
                ),
        ):
            self._cache_discard(task_id)
            warning(
                f"Cannot update task {task_id}: status changed from "
                f"{old_status.value} by another executor"
            )
            return False

        if self._cache_enabled:
            self._cache_put(task_id, shadow)

        await self._emit_event(
            EventType.STATUS_CHANGED, task_id, event_data
        )

        return True

    async def update_progress(
            self,
            task_id: str,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> bool:
        """更新任务进度并发布 ``task.progress`` 事件

        仅对未结束的任务生效；进度值会被收敛到 0.0 - 1.0。
        ``step/total_steps`` 是可选的展示元数据，不参与完成判定。

        内存中的任务对象每次都更新，但落库按「时间间隔 / 增量阈值」节流，
        避免业务代码高频上报把 SQLite 写入放大。终态由 ``complete_task`` 等
        方法强制写入，不会停留在旧进度。

        Returns:
            是否成功更新（任务不存在或已处于终态时返回 False）
        """
        task = await self.get_task(task_id)
        if not task or task.status.is_terminal():
            return False

        task.update_progress(progress, message, step, total_steps)

        if self._cache_enabled:
            self._cache_put(task_id, task)

        should_flush = self._should_flush_progress(task_id, task.progress)
        if self._write_behind_enabled:
            with self._lock:
                self._progress_dirty.add(task_id)
                self._pending_progress[task_id] = (
                    task.progress,
                    task.progress_message,
                    task.progress_step,
                    task.progress_total_steps,
                )
        elif should_flush:
            await self._task_repo.update_progress(
                task_id,
                task.progress,
                task.progress_message,
                step=task.progress_step,
                total_steps=task.progress_total_steps,
            )


        await self._emit_event(
            EventType.PROGRESS,
            task_id,
            {
                "progress": task.progress,
                "message": task.progress_message,
                "step": task.progress_step,
                "total_steps": task.progress_total_steps,
                "timestamp": time.time(),
            }
        )
        await self._persist_progress_event(
            task_id,
            task.progress,
            task.progress_message,
            task.progress_step,
            task.progress_total_steps,
        )
        return True

    async def _persist_progress_event(
            self,
            task_id: str,
            progress: float,
            message: str,
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> None:
        """按最小间隔独立追加持久化进度事件（P1）

        进度事件不参与状态事务：写入失败或事件容量已满只记告警，不影响本次
        进度上报，避免可选能力把业务侧进度调用变成失败来源。
        """
        if not self._persist_progress:
            return

        now = time.monotonic()
        last = self._progress_event_state.get(task_id)
        if last is not None and progress < 1.0 and \
                now - last < PROGRESS_EVENT_MIN_INTERVAL:
            return
        self._progress_event_state[task_id] = now

        repository = self._task_repo.event_repository
        if repository is None:
            return

        draft = EventDraft(
            EventType.PROGRESS,
            task_id,
            {
                "progress": progress,
                "message": message,
                "step": step,
                "total_steps": total_steps,
                "timestamp": time.time(),
            },
            node_id=self._event_node_id,
        )
        try:
            await repository.append((draft,))
        except Exception as exc:
            warning(f"Persist progress event for {task_id} failed: {exc}")


    def _should_flush_progress(self, task_id: str, progress: float) -> bool:
        """判断本次进度是否需要落库

        硬性节流：同一任务两次写入间隔小于 ``PROGRESS_MIN_WRITE_INTERVAL``
        时直接跳过存储写入（100% 除外），事件总线仍会收到每次上报。

        其余条件任一满足即写入：
        - 进度到达 100%（终态前的最后一次进度）
        - 距上次落库超过 ``progress_flush_interval``
        - 进度增量达到 ``progress_flush_delta``
        """
        last = self._progress_flush_state.get(task_id)
        if progress >= 1.0 or last is None:
            self._progress_flush_state[task_id] = (time.monotonic(), progress)
            return True

        last_time, last_progress = last
        now = time.monotonic()
        if now - last_time < PROGRESS_MIN_WRITE_INTERVAL:
            return False

        if now - last_time >= self._progress_flush_interval or \
                progress - last_progress >= self._progress_flush_delta:
            self._progress_flush_state[task_id] = (now, progress)
            return True

        return False

    def _clear_progress_flush(self, task_id: str) -> None:
        """任务结束时清理进度节流与待刷状态"""
        self._progress_flush_state.pop(task_id, None)
        self._progress_event_state.pop(task_id, None)
        with self._lock:
            self._pending_progress.pop(task_id, None)
            self._progress_dirty.discard(task_id)

    def _cache_put(self, task_id: str, task: Task) -> None:
        """写入缓存，并在超出上限时优先淘汰已结束任务

        终态任务按入缓存顺序维护在 ``_terminal_cache_ids`` 队列中，超限时
        直接从队首回收，单次写入的开销均摊为 O(1)。

        只淘汰终态任务：RUNNING/PENDING 可能仍被 Worker 使用；因此当活跃
        任务本身超过上限时，缓存会短暂超出上限，等待任务结束后再回收。
        """
        with self._lock:
            self._cache[task_id] = task
            if task.status.is_terminal() and task_id not in self._terminal_cache_set:
                self._terminal_cache_set.add(task_id)
                self._terminal_cache_ids.append(task_id)
            limit = max(1, self._cache_max_size)
            while self._terminal_cache_ids and len(self._cache) > limit:
                evict_id = self._terminal_cache_ids.popleft()
                self._terminal_cache_set.discard(evict_id)
                cached = self._cache.get(evict_id)
                if cached is not None and cached.status.is_terminal():
                    self._cache.pop(evict_id, None)
                    self._cache_evicted = True

    def _cache_discard(self, task_id: str) -> None:
        """丢弃本地缓存副本，强制下次读取回查存储

        状态转换的 CAS 失败说明存储已被其它实例改写，本地缓存不再权威；
        保留旧对象会让后续读写继续基于过期状态做判断。
        """
        if not self._cache_enabled:
            return
        with self._lock:
            self._cache.pop(task_id, None)
            self._terminal_cache_set.discard(task_id)

    @staticmethod
    def _shadow_task(task: Task, deepcopy_data: bool = True) -> Task:
        """复制一份任务用于状态转换

        直接修改从缓存取出的对象会在 CAS 失败时把本地缓存改脏；``data`` 可能
        含嵌套的信号条目，须深拷贝。调用方若只改状态/时间戳等、不触碰 ``data``
        （如 start/complete/fail/cancel），可传 ``deepcopy_data=False`` 省掉
        一次深拷贝；这些写入的字段里不含 ``data``，共享引用无副作用。
        """
        shadow = copy.copy(task)
        if deepcopy_data:
            shadow.data = copy.deepcopy(task.data) if task.data else {}
        return shadow

    def start_progress_flusher(self) -> None:
        """启动后台进度写回任务（需在事件循环内调用）

        启用后 ``update_progress`` 只更新内存并把进度放入待刷队列，由后台任务
        每隔 ``progress_flush_batch_interval`` 秒合并写入一次，显著减少提交次数。
        """
        if self._progress_flush_batch_interval <= 0:
            return
        self._write_behind_enabled = True
        if self._flusher_task is not None and not self._flusher_task.done():
            return
        self._flusher_task = asyncio.create_task(self._progress_flush_loop())

    async def _progress_flush_loop(self) -> None:
        """后台批量落库循环"""
        try:
            while True:
                await asyncio.sleep(self._progress_flush_batch_interval)
                try:
                    await self.flush_pending_progress()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    warning(f"Flush pending progress failed: {exc}")
        except asyncio.CancelledError:
            pass

    async def stop_progress_flusher(self) -> None:
        """停止后台任务并把剩余进度全部落库"""
        self._write_behind_enabled = False
        task = self._flusher_task
        self._flusher_task = None
        if task is not None and not task.done():
            try:
                task.cancel()
            except RuntimeError:
                pass
            try:
                await task
            except asyncio.CancelledError:
                pass
            except RuntimeError as exc:
                # 关闭路径可能跨事件循环，无法等待原 loop 上的任务
                warning(f"Cancel progress flusher failed: {exc}")
        await self.flush_pending_progress()
        await self.flush_deferred_running()

    async def flush_pending_progress(self) -> int:
        """把待刷进度合并写入存储

        失败时把这一批进度放回待刷队列，避免静默丢失。
        """
        with self._lock:
            if not self._pending_progress:
                return 0
            batch = self._pending_progress
            self._pending_progress = {}

        try:
            written = await self._task_repo.update_progress_batch(batch)
            with self._lock:
                for task_id in batch:
                    if task_id not in self._pending_progress:
                        self._progress_dirty.discard(task_id)
            return written
        except Exception:
            with self._lock:
                for task_id, value in batch.items():
                    self._pending_progress.setdefault(task_id, value)
            raise

    # ========== RUNNING 状态延迟落库（执行侧写入优化） ==========

    async def _discard_deferred_running(self, task_id: str) -> None:
        """作废旧延迟写并等待在途写入收尾，避免复用任务 ID 时串写"""
        with self._lock:
            handle = self._deferred_running.pop(task_id, None)
            if handle is not None:
                handle.active = False
                handle.done.set()
        if handle is not None and handle.flush_task is not None:
            if not handle.flush_task.done():
                try:
                    await run_uninterruptibly(handle.flush_task)
                except Exception as exc:
                    warning(
                        f"Wait deferred running write for {task_id} failed: {exc}"
                    )

    def _defer_running_persist(self, task: Task, claimed: bool = False) -> None:
        """把 RUNNING 状态放入延迟落库队列（需在事件循环内调用）"""
        handle = _DeferredRunningWrite(task, asyncio.Event())
        handle.claimed = claimed
        handle.flush_task = asyncio.ensure_future(self._persist_running_later(handle))
        with self._lock:
            self._deferred_running[task.task_id] = handle

    async def _persist_deferred_running(
            self, handle: _DeferredRunningWrite
    ) -> bool:
        """按认领代际或状态 CAS 落库一条延迟 RUNNING。"""
        task = handle.task_obj
        if not handle.active or task.status != TaskStatus.RUNNING:
            return False
        if handle.claimed:
            written = await self._task_repo.persist_claimed_start(task)
        else:
            fields = ["status", "node_id", "started_at", "queue_wait_ms"]
            if task.lock_fence is not None:
                fields.append("lock_fence")
            written = await self._task_repo.save_fields_if_status(
                task,
                tuple(fields),
                TaskStatus.PENDING,
            )
        handle.persisted = written
        if not written:
            self._cache_discard(task.task_id)
        return written

    async def _persist_running_later(self, handle: _DeferredRunningWrite) -> None:
        """等待窗口结束，把仍处于 RUNNING 的任务状态落库

        任务在窗口内结束（``done`` 被置位且未 ``force``）时跳过本次写入，
        由终态写入一次性补齐 ``started_at``。
        """
        task = handle.task_obj
        try:
            try:
                await asyncio.wait_for(handle.done.wait(), timeout=self._running_persist_delay)
                if not handle.force:
                    return
            except asyncio.TimeoutError:
                pass

            await self._persist_deferred_running(handle)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            warning(f"Persist running state for {task.task_id} failed: {exc}")
        finally:
            with self._lock:
                if self._deferred_running.get(task.task_id) is handle:
                    self._deferred_running.pop(task.task_id, None)

    async def _resolve_deferred_running(self, task_id: str) -> Optional[bool]:
        """终态写入前结束该任务的延迟 RUNNING 落库

        - 仍在窗口内：跳过写入（终态写入包含 ``started_at``）
        - 已开始落库：等待它结束，避免 RUNNING 写入晚于终态写入

        Returns:
            None: 没有延迟写入
            False: 延迟写入被跳过或失败，存储中仍是 PENDING
            True: 延迟写入已把状态改为 RUNNING
        """
        with self._lock:
            handle = self._deferred_running.get(task_id)
        if handle is None:
            return None

        handle.done.set()
        flush_task = handle.flush_task
        if flush_task is not None and not flush_task.done():
            try:
                await asyncio.shield(flush_task)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
        return handle.persisted

    async def _running_origin(
            self, task_id: str, observed: TaskStatus
    ) -> TaskStatus:
        """解析 RUNNING 状态转换的 CAS 期望值

        启用延迟 RUNNING 落库时，短任务在窗口内完成/挂起前存储里仍是 PENDING；
        此时 CAS 必须以 PENDING 为条件，否则永远匹配不到。其它来源的状态
        （超时的 WAITING、入队失败的 PENDING）不受影响。
        """
        persisted = await self._resolve_deferred_running(task_id)
        if observed == TaskStatus.RUNNING and persisted is False:
            return TaskStatus.PENDING
        return observed

    async def _warn_cas_conflict(
            self,
            task_id: str,
            expected_fence: Optional[int],
            action: str,
    ) -> None:
        """CAS 失败时区分原因是过期 fence 还是状态被改写"""
        reason = await self.classify_conflict(task_id, expected_fence)
        with self._lock:
            self._conflict_reasons[task_id] = reason
            # 直接调用 lifecycle 的路径不会 pop，容量到顶时按插入序淘汰
            while len(self._conflict_reasons) > _MAX_CONFLICT_REASONS:
                self._conflict_reasons.pop(
                    next(iter(self._conflict_reasons))
                )
        if reason == FailureReason.STALE_FENCE:
            warning(
                f"Cannot {action} task {task_id}: stale_fence "
                f"(expected={expected_fence})"
            )
            return
        warning(
            f"Cannot {action} task {task_id}: "
            "status changed by another executor"
        )

    async def classify_conflict(
            self,
            task_id: str,
            expected_fence: Optional[int],
    ) -> str:
        """判定终态写入被拒的原因。

        Returns:
            ``stale_fence`` 表示存储中的 fence 已被更新的执行者接管；
            ``status_changed`` 表示状态被其它执行者改写（含存储不可读）。
        """
        if expected_fence is not None:
            try:
                current = await self.get_task(task_id, refresh=True)
            except Exception:
                current = None
            stored = current.lock_fence if current is not None else None
            if stored is not None and stored != expected_fence:
                return FailureReason.STALE_FENCE
        return "status_changed"

    def pop_conflict_reason(self, task_id: str) -> Optional[str]:
        """取出并清除该任务最近一次 CAS 冲突的原因。"""
        with self._lock:
            return self._conflict_reasons.pop(task_id, None)

    async def flush_deferred_running(self) -> int:
        """把所有仍在等待窗口的 RUNNING 状态立即落库（关闭前调用）

        Returns:
            成功落库的任务数量
        """
        with self._lock:
            handles = list(self._deferred_running.values())

        flushed = 0
        for handle in handles:
            handle.force = True
            handle.done.set()
            flush_task = handle.flush_task
            if flush_task is not None and flush_task.done():
                continue
            if flush_task is not None:
                try:
                    await asyncio.shield(flush_task)
                    flushed += int(handle.persisted)
                    continue
                except asyncio.CancelledError:
                    raise
                except RuntimeError:
                    # 跨事件循环无法等待后台协程，退回直接写入
                    pass
                except Exception:
                    continue

            task = handle.task_obj
            if not handle.active or task.status != TaskStatus.RUNNING:
                continue
            try:
                if await self._persist_deferred_running(handle):
                    flushed += 1
            except Exception as exc:
                warning(f"Flush running state for {task.task_id} failed: {exc}")
            finally:
                with self._lock:
                    if self._deferred_running.get(task.task_id) is handle:
                        self._deferred_running.pop(task.task_id, None)

        return flushed

    async def enqueue_pending_task(
            self,
            task_id: str,
            priority: int,
            delay: float,
            max_size: Optional[int],
            push: Callable[[str, int, float], Awaitable[bool]],
    ) -> bool:
        """显式入队 PENDING 任务，并持久化其可恢复标记。"""
        with self._enqueue_locks_guard:
            stripe = hash(task_id) % 64
            enqueue_lock = self._enqueue_locks.setdefault(
                stripe, asyncio.Lock()
            )
        async with enqueue_lock:
            task = await self.get_task(task_id, refresh=True)
            if task is None or task.status != TaskStatus.PENDING:
                return False

            queued = await self._task_repo.mark_restorable_and_enqueue(
                task_id, priority, delay, max_size
            )
            if queued is None:
                task.restore_pending = True
                marked = await self._task_repo.save_fields_if_status(
                    task, ("restore_pending",), TaskStatus.PENDING
                )
                if not marked:
                    return False
                try:
                    queued = await push(task_id, priority, delay)
                except BaseException:
                    task.restore_pending = False
                    await self._task_repo.save_fields_if_status(
                        task, ("restore_pending",), TaskStatus.PENDING
                    )
                    raise
                if not queued:
                    task.restore_pending = False
                    await self._task_repo.save_fields_if_status(
                        task, ("restore_pending",), TaskStatus.PENDING
                    )
            self._cache_discard(task_id)
            return bool(queued)

    async def _iter_unseen_status_tasks(
            self, status: TaskStatus, batch_size: int
    ) -> AsyncIterator[Task]:
        """重复分页并去重，避免状态变化导致固定 offset 漏项"""
        seen: set = set()
        while True:
            found_new = False
            offset = 0
            while True:
                tasks = await self._task_repo.list_by_status(
                    status, limit=batch_size, offset=offset
                )
                if not tasks:
                    break
                for task in tasks:
                    if task.task_id in seen:
                        continue
                    seen.add(task.task_id)
                    found_new = True
                    yield task
                if len(tasks) < batch_size:
                    break
                offset += len(tasks)
            if not found_new:
                return

    def set_dependency_manager(self, manager: Optional[Any]) -> None:
        """装配依赖释放管理器；None 表示不处理依赖。"""
        self._dependency_manager = manager

    async def iter_pending_dependency_children(
            self,
            parent_task_id: Optional[str] = None,
            batch_size: int = 500,
    ) -> AsyncIterator[Task]:
        """遍历仍被父依赖阻塞的 PENDING 子任务。

        判定条件与释放路径一致：``parent_trigger="success"``、
        仍为 PENDING 且 ``restore_pending=False``（从未入队）。
        """
        if parent_task_id is not None:
            offset = 0
            while True:
                batch = await self._task_repo.list_by_parent(
                    parent_task_id, limit=batch_size, offset=offset
                )
                for task in batch:
                    if (
                            task.parent_trigger == "success"
                            and task.status == TaskStatus.PENDING
                            and not task.restore_pending
                    ):
                        yield task
                if len(batch) < batch_size:
                    break
                offset += len(batch)
            return

        async for task in self._iter_unseen_status_tasks(
                TaskStatus.PENDING, batch_size
        ):
            if (
                    task.parent_trigger == "success"
                    and not task.restore_pending
            ):
                yield task

    async def restore_pending_tasks(
            self,
            push: Callable[[str, int], Awaitable[bool]],
            limit: Optional[int] = None,
            contains: Optional[Callable[[str], Awaitable[bool]]] = None,
    ) -> int:
        """把曾成功入队、当前仍为 PENDING 的任务重新入队

        进程崩溃时预取器可能已弹出任务但尚未执行；这些任务必须从任务表恢复。
        显式创建但从未入队的任务带有 ``restore_pending=False``，不在恢复范围。

        Args:
            push: 入队函数，签名为 ``(task_id, priority) -> Awaitable[bool]``
            limit: 最多恢复的任务数量；None 表示扫描全部可恢复任务

        Returns:
            成功恢复的任务数量
        """
        if limit is not None and limit <= 0:
            return 0
        restored = 0
        batch_size = 1000 if limit is None else limit
        async for task in self._iter_unseen_status_tasks(
                TaskStatus.PENDING, batch_size
        ):
            if not task.restore_pending:
                continue
            if contains is not None and await contains(task.task_id):
                continue
            if await push(task.task_id, task.priority.value):
                restored += 1
                if limit is not None and restored >= limit:
                    break

        if restored:
            info(f"Restored {restored} pending task(s) into queue")
        return restored

    @staticmethod
    def _is_abandoned_local_node(node_id: str) -> bool:
        hostname, separator, pid_text = (node_id or "").rpartition("-")
        if not separator or hostname != socket.gethostname() or not pid_text.isdigit():
            return False
        pid = int(pid_text)
        if pid <= 0:
            return False

        if os.name == "nt":
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
            kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = kernel32.OpenProcess(0x1000, False, pid)
            if not handle:
                return ctypes.get_last_error() != 5
            try:
                exit_code = wintypes.DWORD()
                if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return False
                return exit_code.value != 259
            finally:
                kernel32.CloseHandle(handle)

        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        return False

    async def restore_abandoned_running_tasks(
            self,
            push: Callable[[str, int], Awaitable[bool]],
            contains: Optional[Callable[[str], Awaitable[bool]]] = None,
            limit: Optional[int] = None,
    ) -> int:
        """只恢复可确认已退出的本机节点任务，未知节点一律保持 RUNNING"""
        if limit is not None and limit <= 0:
            return 0
        restored = 0
        batch_size = 1000 if limit is None else limit
        async for task in self._iter_unseen_status_tasks(
                TaskStatus.RUNNING, batch_size
        ):
            if not self._is_abandoned_local_node(task.node_id):
                continue
            async def _restore_task(task: Task = task) -> bool:
                original_node_id = task.node_id
                original_started_at = task.started_at
                original_error = task.error
                task.status = TaskStatus.PENDING
                task.node_id = ""
                task.started_at = None
                task.error = "Recovered after executor process exited"
                if not await self._task_repo.save_fields_if_status(
                        task,
                        ("status", "node_id", "started_at", "error"),
                        TaskStatus.RUNNING,
                ):
                    return False
                try:
                    already_queued = (
                        contains is not None and await contains(task.task_id)
                    )
                    if already_queued or await push(task.task_id, task.priority.value):
                        return True
                    raise RuntimeError("queue full or disabled")
                except BaseException as exc:
                    if isinstance(exc, Exception):
                        warning(
                            f"Failed to requeue abandoned task {task.task_id}: {exc}"
                        )
                    task.status = TaskStatus.RUNNING
                    task.node_id = original_node_id
                    task.started_at = original_started_at
                    task.error = original_error
                    await self._task_repo.save_fields_if_status(
                        task,
                        ("status", "node_id", "started_at", "error"),
                        TaskStatus.PENDING,
                    )
                    raise

            try:
                recovered = await run_uninterruptibly(_restore_task())
            except Exception:
                continue
            if recovered:
                restored += 1
                if limit is not None and restored >= limit:
                    break

        if restored:
            info(f"Restored {restored} abandoned running task(s) into queue")
        return restored

    async def start_task(
            self,
            task_id: str,
            node_id: str,
            lock_fence: Optional[int] = None,
    ) -> bool:
        """开始执行任务

        状态检查与写入由仓储 CAS 合并：同一任务被多个 Worker 同时领取时，
        只有第一个 PENDING → RUNNING 生效，其余返回 False 且不改动存储。

        Args:
            task_id: 任务 ID
            node_id: 执行节点
            lock_fence: 本次执行持有的锁 fencing token；给出时随 RUNNING
                一起落库，供终态写入校验执行代际
        """
        task = await self.get_task(task_id)
        if not task or task.status != TaskStatus.PENDING:
            warning(f"Cannot start task {task_id}: status={task.status if task else 'not found'}")
            return False

        shadow = self._shadow_task(task, deepcopy_data=False)
        shadow.start(node_id)
        if lock_fence is not None:
            shadow.lock_fence = lock_fence
        claimed: Optional[bool] = None
        if self._running_persist_delay > 0:
            claimed = await self._task_repo.claim_start(task_id, node_id)
        if claimed is False:
            self._cache_discard(task_id)
            warning(
                f"Cannot start task {task_id}: "
                "already claimed by another executor"
            )
            return False
        if claimed:
            self._defer_running_persist(shadow, claimed=True)
        else:
            # 无独立认领能力的后端必须立即 CAS，不能只凭本地缓存放行。
            started_fields = ["status", "node_id", "started_at", "queue_wait_ms"]
            if lock_fence is not None:
                started_fields.append("lock_fence")
            try:
                started = await self._task_repo.save_fields_if_status(
                    shadow,
                    tuple(started_fields),
                    TaskStatus.PENDING,
                    events=self._event_drafts(
                        EventType.STARTED, task_id, {"node_id": node_id}
                    ),
                )
            except Exception:
                # 落库失败必须放弃本地 RUNNING：缓存里保持旧状态，任务被重新
                # 入队后再次启动会被状态机拒绝，最终永久卡死在 RUNNING。
                self._cache_discard(task_id)
                raise
            if not started:
                self._cache_discard(task_id)
                warning(
                    f"Cannot start task {task_id}: "
                    "status changed by another executor"
                )
                return False

        if self._cache_enabled:
            self._cache_put(task_id, shadow)


        await self._emit_event(EventType.STARTED, task_id, {"node_id": node_id})

        if is_debug_enabled():
            debug(f"Task {task_id} started on node {node_id}")
        return True

    @staticmethod
    def _merge_cost(task: Task, cost: Optional[Dict[str, Any]]) -> None:
        """把一次成本上报累加进任务（金额与明细均按字段求和）"""
        if not cost:
            return

        count_fields = ("tokens_in", "tokens_out", "api_calls")
        normalized_counts = {
            key: normalize_usage_count(cost.get(key), field=key)
            for key in count_fields
        }
        normalized_cost = normalize_cost_amount(cost.get("estimated_cost"))

        detail = dict(task.cost_tracking or {})
        for key in count_fields:
            detail[key] = int(detail.get(key) or 0) + normalized_counts[key]
        if normalized_cost is not None:
            task.estimated_cost = round_cost(
                float(task.estimated_cost or 0.0) + normalized_cost
            )

        currency = str(cost.get("currency") or "")
        current = str(detail.get("currency") or "")
        if currency:
            if not current:
                detail["currency"] = currency
            elif current != currency:
                detail["currency"] = "MIXED"
        task.cost_tracking = detail

    async def ensure_budget_scope_anchor(self, task: Task) -> bool:
        """把带任务级预算上限的父任务升级为预算作用域锚点。

        父任务首次派生子任务时调用：锚点自身仍保留原任务级上限，同时把
        作用域 ID 设为自身 task_id，并把原上限复制为域上限；子任务继承后，
        父任务与全部子任务（按 ``budget_scope_id == parent.task_id``）共享
        同一份汇总预算。已是作用域任务或无预算上限时不做任何写入。
        """
        if task.budget_scope_id or (
            task.max_cost is None and task.max_tokens is None
        ):
            return False
        task.budget_scope_id = task.task_id
        task.budget_scope_max_cost = task.max_cost
        task.budget_scope_max_tokens = task.max_tokens
        saved = await self._task_repo.save_fields(
            task,
            (
                "budget_scope_id",
                "budget_scope_max_cost",
                "budget_scope_max_tokens",
            ),
        )
        if saved and self._cache_enabled:
            self._cache_put(task.task_id, task)
        return bool(saved)

    async def apply_cost(
            self,
            task_id: str,
            cost: Dict[str, Any],
            *,
            lock_fence: Optional[int] = None,
    ) -> bool:
        """把成本明细累加到任务并发布 ``task.cost_reported`` 事件

        终态任务同样接受追加成本：进程执行器的父进程通常在子任务结束后
        才拿到用量数据，此处不做 RUNNING 限制。非终态任务在成本持久化后
        单点评估 ``max_cost`` / ``max_tokens``（严格大于触发），越界时以
        ``BUDGET_EXCEEDED`` 终结并保留已累加成本。
        """
        if not cost:
            return False

        task = await self.get_task(task_id)
        if not task:
            return False

        self._merge_cost(task, cost)
        terminal = task.status.is_terminal()
        snapshot = build_task_budget_snapshot(task)
        needs_scope_summary = (
            not terminal
            and not snapshot["exceeded"]
            and bool(task.budget_scope_id)
            and (
                task.budget_scope_max_cost is not None
                or task.budget_scope_max_tokens is not None
            )
        )
        scope_summary: Optional[Dict[str, Any]] = None
        if isinstance(self._task_repo, TaskRepository):
            _saved, scope_summary = await self._task_repo.save_cost_fields(
                task,
                ("estimated_cost", "cost_tracking"),
                scope_id=task.budget_scope_id if needs_scope_summary else "",
                events=self._event_drafts(
                    EventType.COST_REPORTED, task_id, dict(cost)
                ),
            )
        else:
            await self._task_repo.save_fields(
                task,
                ("estimated_cost", "cost_tracking"),
                events=self._event_drafts(
                    EventType.COST_REPORTED, task_id, dict(cost)
                ),
            )
        if self._cache_enabled:
            self._cache_put(task_id, task)

        await self._emit_event(EventType.COST_REPORTED, task_id, cost)

        if not terminal:
            if snapshot["exceeded"]:
                await self.fail_task(
                    task_id,
                    budget_exceeded_message(snapshot),
                    allow_pending=True,
                    allow_waiting=True,
                    failure_reason="budget_exceeded",
                    cost=cost,
                    cost_applied=True,
                    snapshot=task,
                    error_info=build_error_info(
                        TaskErrorCode.BUDGET_EXCEEDED,
                        retryable=False,
                    ),
                    lock_fence=lock_fence,
                )
            elif needs_scope_summary:
                if scope_summary is None:
                    scope_summary = (
                        await self._task_repo.budget_scope_cost_summary(
                            task.budget_scope_id
                        )
                    )
                scope_snapshot = build_budget_snapshot(
                    estimated_cost=float(
                        scope_summary.get("estimated_cost") or 0.0
                    ),
                    tokens_in=int(scope_summary.get("tokens_in") or 0),
                    tokens_out=int(scope_summary.get("tokens_out") or 0),
                    max_cost=task.budget_scope_max_cost,
                    max_tokens=task.budget_scope_max_tokens,
                )
                if scope_snapshot["exceeded"]:
                    await self.fail_task(
                        task_id,
                        budget_scope_exceeded_message(
                            task.budget_scope_id, scope_snapshot
                        ),
                        allow_pending=True,
                        allow_waiting=True,
                        failure_reason="budget_exceeded",
                        cost=cost,
                        cost_applied=True,
                        snapshot=task,
                        error_info=build_error_info(
                            TaskErrorCode.BUDGET_EXCEEDED,
                            retryable=False,
                        ),
                        lock_fence=lock_fence,
                    )
        return True

    async def apply_evaluation(
            self,
            task_id: str,
            evaluation: Dict[str, Any],
    ) -> bool:
        """写入任务评估结果（最新覆盖）并发布 ``task.evaluation_reported``。

        终态任务同样接受上报；评估不参与调度、重试、预算判定或失败分类。
        """
        if not evaluation:
            return False

        task = await self.get_task(task_id)
        if not task:
            return False

        payload = dict(evaluation)
        task.evaluation = payload
        await self._task_repo.save_fields(task, ("evaluation",))
        if self._cache_enabled:
            self._cache_put(task_id, task)

        await self._emit_event(
            EventType.EVALUATION_REPORTED, task_id, dict(payload)
        )
        return True

    # ========== checkpoint ==========

    @property
    def checkpoint_enabled(self) -> bool:
        """checkpoint 仓储是否已装配"""
        return self._checkpoint_repo is not None

    async def save_checkpoint(
            self, task_id: str, state: Dict[str, Any]
    ) -> int:
        """保存一个 checkpoint 版本并发布 ``task.checkpointed``

        Returns:
            新版本号；任务不存在或 checkpoint 未启用时返回 0
        """
        if self._checkpoint_repo is None:
            return 0

        task = await self.get_task(task_id)
        if not task:
            return 0

        version = int(task.checkpoint_version or 0) + 1
        await self._checkpoint_repo.save(task_id, version, state)

        task.checkpoint_version = version
        if not getattr(self._checkpoint_repo, "handles_task_marker", False):
            await self._task_repo.save_fields(task, ("checkpoint_version",))
        if self._cache_enabled:
            self._cache_put(task_id, task)

        # 只有累计版本数超过保留上限时才可能淘汰旧版本；窗口内跳过 prune，
        # 避免每次写入都多跑一次 DELETE 事务（SQLite 下约 0.65ms）
        keep = self._checkpoint_keep_versions
        if keep == 0 or version > keep:
            pruned = await self._checkpoint_repo.prune(task_id, keep)
            if pruned:
                debug(f"Pruned {pruned} old checkpoint(s) for task {task_id}")

        await self._emit_event(
            EventType.CHECKPOINTED,
            task_id,
            {"version": version},
        )
        return version

    async def load_checkpoint(
            self,
            task_id: str,
            version: Optional[int] = None,
    ) -> Optional[Dict[str, Any]]:
        """读取任务 checkpoint 状态；``version`` 为 None 时读取最新版"""
        if self._checkpoint_repo is None:
            return None
        if version is None:
            record = await self._checkpoint_repo.load_latest(task_id)
        else:
            if (
                isinstance(version, bool)
                or not isinstance(version, int)
                or version < 1
            ):
                return None
            record = await self._checkpoint_repo.load(task_id, version)
        return record.state if record else None

    async def list_checkpoints(self, task_id: str) -> List[Dict[str, Any]]:
        """按版本号升序列出 checkpoint 摘要 ``{version, created_at}``"""
        if self._checkpoint_repo is None:
            return []
        records = await self._checkpoint_repo.list_records(task_id)
        return [
            {
                "version": record.version,
                "created_at": record.created_at.isoformat(),
            }
            for record in records
        ]

    async def resume_from_checkpoint(self, task: Task) -> bool:
        """把最近一次 checkpoint 注入 ``task.data``（不落库）

        执行器通过 ``data[CHECKPOINT_DATA_KEY]`` 拿到恢复状态；调用方负责把
        ``data`` 与 ``checkpoint_version`` 一并写回存储。

        Returns:
            是否找到并注入了 checkpoint
        """
        if self._checkpoint_repo is None:
            return False
        record = await self._checkpoint_repo.load_latest(task.task_id)
        if record is None:
            return False
        task.data[CHECKPOINT_DATA_KEY] = record.state
        if record.version > task.checkpoint_version:
            task.checkpoint_version = record.version
        return True

    async def apply_checkpoint_resume(self, task: Task) -> bool:
        """恢复最近 checkpoint 并立即落库（供提交/恢复路径使用）

        Returns:
            是否找到并写入了 checkpoint
        """
        if not await self.resume_from_checkpoint(task):
            return False
        await self._task_repo.save_fields(
            task, ("data", "checkpoint_version")
        )
        if self._cache_enabled:
            self._cache_put(task.task_id, task)
        return True

    # ========== 人工介入（等待 / 信号） ==========

    @staticmethod
    def _signal_entry(task: Task) -> Optional[Dict[str, Any]]:
        entry = (task.data or {}).get(SIGNAL_DATA_KEY)
        return entry if isinstance(entry, dict) else None

    async def suspend_for_signal(
            self,
            task_id: str,
            signal: str,
            timeout: Optional[float] = None,
            *,
            waiting_reason: Optional[str] = None,
            prompt: Optional[str] = None,
    ) -> bool:
        """把运行中的任务持久化为 ``waiting``，等待外部信号

        进入等待前确保存在可恢复的 checkpoint（Handler 未保存时以空状态占位），
        并记录等待键、序号、超时时刻与可选等待元数据，供 signal 唤醒、
        超时扫描与操作台展示使用。

        Returns:
            任务存在且处于 RUNNING 时返回 True
        """
        metadata = normalize_waiting_metadata(waiting_reason, prompt)
        task = await self.get_task(task_id)
        if not task or task.status != TaskStatus.RUNNING:
            warning(
                f"Cannot suspend task {task_id}: "
                f"status={task.status.value if task else 'not found'}, expected RUNNING"
            )
            return False

        # 延迟落库的 RUNNING 写入必须在 WAITING 之前收尾，避免状态回退
        expected = await self._running_origin(task_id, TaskStatus.RUNNING)

        if self._checkpoint_repo is not None:
            if await self._checkpoint_repo.load_latest(task_id) is None:
                await self.save_checkpoint(task_id, {})

        previous = self._signal_entry(task)
        sequence = int(previous.get("sequence") or 0) + 1 if previous else 1
        timeout_at = time.time() + timeout if timeout and timeout > 0 else None

        shadow = self._shadow_task(task)
        entry: Dict[str, Any] = {
            "signal": signal,
            "sequence": sequence,
            "payload": None,
            "arrived": False,
            "consumed": False,
            "timeout_at": timeout_at,
        }
        previous_history = (
            previous.get("history") if isinstance(previous, dict) else None
        )
        if isinstance(previous_history, list) and previous_history:
            entry["history"] = copy.deepcopy(previous_history)
        for key, value in metadata.items():
            if value is not None:
                entry[key] = value
        shadow.data[SIGNAL_DATA_KEY] = entry
        shadow.status = TaskStatus.WAITING

        event_data: Dict[str, Any] = {
            "old_status": TaskStatus.RUNNING.value,
            "signal": signal,
            "timeout_at": timeout_at,
        }
        for key, value in metadata.items():
            if value is not None:
                event_data[key] = value
        if not await self._task_repo.save_fields_if_status(
                shadow,
                ("status", "data", "node_id", "started_at", "queue_wait_ms"),
                expected,
                events=self._event_drafts(
                    EventType.WAITING, task_id, event_data
                ),
        ):
            self._cache_discard(task_id)
            warning(
                f"Cannot suspend task {task_id}: "
                "status changed by another executor"
            )
            return False
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, shadow)

        await self._emit_event(
            EventType.WAITING,
            task_id,
            event_data,
        )
        return True

    async def consume_signal(self, task_id: str, signal: str) -> bool:
        """标记当前信号已被 Handler 消费并从 ``task.data`` 清除 payload

        清除后同一等待键再次挂起不会命中旧信号；payload 已通过本次调用的
        返回值交付给业务代码。
        """
        task = await self.get_task(task_id)
        if not task:
            return False

        entry = self._signal_entry(task)
        if not entry or entry.get("signal") != signal or not entry.get("arrived"):
            return False

        history = entry.get("history")
        if not isinstance(history, list):
            history = []
        history.append({"signal": signal, "payload": entry.get("payload")})
        entry["history"] = history
        entry["arrived"] = False
        entry["consumed"] = True
        entry["payload"] = None

        await self._task_repo.save_fields(task, ("data",))
        if self._cache_enabled:
            self._cache_put(task_id, task)
        return True

    async def signal_task(
            self,
            task_id: str,
            payload: Any = None,
    ) -> bool:
        """唤醒等待中的任务：写入 payload、转 ``pending`` 并发布事件

        只接受 ``waiting`` 状态；先到先得，重复 signal 或任务已结束返回 False。
        调用方负责把任务重新入队，入队失败时可调用 :meth:`revert_signal` 回滚。

        signal 可由任意节点发起：本实例缓存可能仍是任务创建/上次挂起前的
        副本（例如执行发生在其它节点），必须回查存储取得 WAITING 快照后再判定。
        """
        task = await self.get_task(task_id, refresh=True)
        if not task or task.status != TaskStatus.WAITING:
            return False

        shadow = self._shadow_task(task)
        entry = self._signal_entry(shadow)
        if not entry or entry.get("arrived"):
            return False

        signal = str(entry.get("signal") or "")
        entry["payload"] = payload
        entry["arrived"] = True

        shadow.status = TaskStatus.PENDING
        shadow.node_id = ""
        fields = ["status", "data", "node_id"]
        if await self.resume_from_checkpoint(shadow):
            fields.append("checkpoint_version")

        event_data = {"signal": signal, "payload": payload}
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                TaskStatus.WAITING,
                events=self._event_drafts(
                    EventType.SIGNAL_RECEIVED, task_id, event_data
                ),
        ):
            # 其它实例已先一步唤醒（或已超时终结）该任务：本次 signal 不生效
            self._cache_discard(task_id)
            return False
        if self._cache_enabled:
            self._cache_put(task_id, shadow)

        await self._emit_event(
            EventType.SIGNAL_RECEIVED,
            task_id,
            event_data,
        )
        return True

    async def revert_signal(self, task_id: str) -> bool:
        """signal 入队失败时回滚：撤销已到达标记并恢复 ``waiting``

        以 PENDING 为 CAS 条件：若任务已被 Worker 领取（RUNNING）或已被取消，
        说明 signal 实际生效，不能再回退成 WAITING。
        """
        task = await self.get_task(task_id)
        if not task or task.status != TaskStatus.PENDING:
            return False

        shadow = self._shadow_task(task)
        entry = self._signal_entry(shadow)
        if not entry or not entry.get("arrived"):
            return False

        entry["arrived"] = False
        entry["payload"] = None
        shadow.status = TaskStatus.WAITING

        if not await self._task_repo.save_fields_if_status(
                shadow,
                ("status", "data"),
                TaskStatus.PENDING,
                events=self._event_drafts(
                    EventType.SIGNAL_REVERTED,
                    task_id,
                    {"old_status": TaskStatus.PENDING.value},
                ),
        ):
            self._cache_discard(task_id)
            return False
        if self._cache_enabled:
            self._cache_put(task_id, shadow)

        # 通知订阅方把 pending 计数挪回 waiting；只有真正回滚成功才发布
        await self._emit_event(
            EventType.SIGNAL_REVERTED,
            task_id,
            {"old_status": TaskStatus.PENDING.value},
        )
        return True

    async def fail_expired_waiting(self, now: Optional[float] = None) -> int:
        """把等待超时的任务置为 FAILED（``failure_reason="waiting_timeout"``）

        只向仓储要到期任务（索引/过滤由后端负责），先完整取回再统一失败，
        避免边扫描边改状态导致分页偏移。扫描与 signal 并发时以先完成落库
        的一方为准。
        """
        current = time.time() if now is None else now
        waiting: List[Task] = []
        offset = 0
        batch = 1000
        while True:
            tasks = await self._task_repo.list_expired_waiting(
                current, limit=batch, offset=offset
            )
            waiting.extend(tasks)
            if len(tasks) < batch:
                break
            offset += len(tasks)

        failed = 0
        for task in waiting:
            entry = self._signal_entry(task)
            if not entry or entry.get("arrived"):
                continue
            timeout_at = entry.get("timeout_at")
            if timeout_at is None or float(timeout_at) > current:
                continue
            signal = str(entry.get("signal") or "")
            if await self.fail_task(
                task.task_id,
                f"Timed out waiting for signal '{signal}'",
                allow_waiting=True,
                failure_reason="waiting_timeout",
                error_info=build_error_info(
                    TaskErrorCode.WAITING_TIMEOUT,
                    retryable=False,
                ),
                # 扫描可能在非执行节点上运行：直接用在存储中读到的快照判定，
                # 不能回读本实例缓存（可能仍是任务创建时的 PENDING 副本）
                snapshot=task,
            ):
                failed += 1
        return failed

    async def _delete_checkpoints(self, task_ids: List[str]) -> None:
        """删除任务时清理其 checkpoint（尽力而为，失败不影响删除主流程）"""
        if self._checkpoint_repo is None:
            return
        for task_id in task_ids:
            try:
                await self._checkpoint_repo.delete(task_id)
            except Exception as exc:
                debug(f"Failed to delete checkpoint for task {task_id}: {exc}")

    async def complete_task(
            self,
            task_id: str,
            result: Any,
            cost: Optional[Dict[str, Any]] = None,
            lock_fence: Optional[int] = None,
            cost_applied: bool = False,
    ) -> bool:
        """完成任务

        Args:
            task_id: 任务ID
            result: 执行器返回值
            cost: 本次执行上报的成本明细；非空时随 ``task.completed`` 事件携带
            lock_fence: 本执行者的 fencing token；给出时终态 CAS 同时校验
                存储中的 ``lock_fence``，过期执行者的写入被拒绝
            cost_applied: 调用方已通过 :meth:`apply_cost` 落库本次成本，
                终态写入不再重复累加，但仍随事件携带成本明细
        """
        task = await self.get_task(task_id)

        # 检查任务是否存在
        if not task:
            return False

        # 检查是否已经是终态
        if task.status.is_terminal():
            if (
                    task.status == TaskStatus.FAILED
                    and task.failure_reason == "budget_exceeded"
            ):
                debug(
                    f"Task {task_id} already failed by budget enforcement; "
                    "skipping completion"
                )
            else:
                warning(f"Cannot complete task {task_id}: already in terminal state {task.status.value}")
            return False

        # 只有 RUNNING 状态的任务可以完成
        if task.status != TaskStatus.RUNNING:
            warning(f"Cannot complete task {task_id}: status={task.status.value}, expected RUNNING")
            return False

        # 先结束延迟的 RUNNING 落库，保证终态写入之后不会再出现 RUNNING 写入
        expected = await self._running_origin(task_id, TaskStatus.RUNNING)

        shadow = self._shadow_task(task, deepcopy_data=False)
        fields = [
            "status", "node_id", "started_at", "queue_wait_ms",
            "completed_at", "result", "progress", "duration_ms",
        ]
        if cost and not cost_applied:
            self._merge_cost(shadow, cost)
            fields.extend(("estimated_cost", "cost_tracking"))
        if task.failure_reason:
            # 重试成功：清掉上一轮的失败原因，避免成功任务残留旧原因
            shadow.failure_reason = None
            fields.append("failure_reason")

        shadow.complete(result)
        # 成功完成即视为 100%，避免 UI 停留在最后一次业务上报的进度上。
        shadow.progress = 1.0

        # 无成本时保持「data 直接是 result」的既有契约；有成本时包一层信封
        event_data: Any = result
        if cost:
            event_data = {"result": result, "cost": cost}

        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                expected,
                events=self._event_drafts(
                    EventType.COMPLETED, task_id, event_data
                ),
                expected_fence=lock_fence,
        ):
            # 状态已被其它实例改写（取消/超时）：不再覆盖终态，也不通知等待者
            self._cache_discard(task_id)
            await self._warn_cas_conflict(task_id, lock_fence, "complete")
            return False
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, shadow)


        # 通知等待者
        await self._future_manager.complete(task_id, result=result)

        await self._emit_event(EventType.COMPLETED, task_id, event_data)

        await self._notify_dependents(task_id, TaskStatus.SUCCESS, result)

        if is_debug_enabled():
            debug(f"Task {task_id} completed successfully")
        return True

    async def fail_task(
            self,
            task_id: str,
            error: str,
            allow_pending: bool = False,
            failure_reason: Optional[str] = None,
            cost: Optional[Dict[str, Any]] = None,
            allow_waiting: bool = False,
            snapshot: Optional[Task] = None,
            error_info: Optional[Dict[str, Any]] = None,
            lock_fence: Optional[int] = None,
            cost_applied: bool = False,
    ) -> bool:
        """任务失败

        正常情况下只有 RUNNING 状态的任务可以标记为失败。`allow_pending=True`
        用于入队失败的回滚：任务已落库为 PENDING 但从未进入队列，只能在这里终结。
        `allow_waiting=True` 用于等待超时扫描终结 WAITING 任务。

        Args:
            task_id: 任务ID
            error: 失败信息
            allow_pending: 是否允许终结尚未开始的任务
            failure_reason: 业务级失败原因（如 ``qa_failed``）。系统异常时留空，
                两者靠该字段区分，状态同为 ``FAILED``。
            cost: 本次执行上报的成本明细；非空时随 ``task.failed`` 事件携带
            allow_waiting: 是否允许终结等待中的任务（等待超时）
            snapshot: 调用方已从存储读到的最新任务快照（如超时扫描）。
                给出时直接用它判定，避免本实例缓存落后于其它节点的写入。
            error_info: 结构化错误（v1.7）；终态失败时随任务与
                ``task.failed`` 事件落库
            lock_fence: 本执行者的 fencing token；给出时终态 CAS 同时校验
                存储中的 ``lock_fence``，过期执行者的写入被拒绝
            cost_applied: 调用方已通过 :meth:`apply_cost` 落库本次成本，
                终态写入不再重复累加，但仍随事件携带成本明细
        """
        task = snapshot if snapshot is not None else await self.get_task(task_id)

        # 检查任务是否存在
        if not task:
            return False

        # 检查是否已经是终态
        if task.status.is_terminal():
            if (
                    task.status == TaskStatus.FAILED
                    and task.failure_reason == "budget_exceeded"
            ):
                debug(
                    f"Cannot fail task {task_id}: already failed by "
                    "budget enforcement"
                )
            else:
                warning(f"Cannot fail task {task_id}: already in terminal state {task.status.value}")
            return False

        allowed = [TaskStatus.RUNNING]
        if allow_pending:
            allowed.append(TaskStatus.PENDING)
        if allow_waiting:
            allowed.append(TaskStatus.WAITING)
        if task.status not in allowed:
            expected_text = " / ".join(status.value.upper() for status in allowed)
            warning(
                f"Cannot fail task {task_id}: status={task.status.value}, "
                f"expected {expected_text}"
            )
            return False

        if is_debug_enabled():
            debug(f"[DEBUG] Failing task {task_id}: {error}")

        old_status = task.status
        expected = await self._running_origin(task_id, old_status)
        shadow = self._shadow_task(task, deepcopy_data=False)
        fields = [
            "status", "node_id", "started_at", "queue_wait_ms", "error",
            "completed_at", "failure_reason", "duration_ms",
        ]
        if cost and not cost_applied:
            self._merge_cost(shadow, cost)
            fields.extend(("estimated_cost", "cost_tracking"))
        if error_info is not None:
            shadow.error_info = dict(error_info)
            fields.append("error_info")

        shadow.fail(error, failure_reason)
        event_data = {
            "error": error,
            "error_info": dict(error_info) if error_info is not None else None,
            "old_status": old_status.value,
            "reason": shadow.failure_reason,
            "cost": cost,
        }
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                expected,
                events=self._event_drafts(
                    EventType.FAILED, task_id, event_data
                ),
                expected_fence=lock_fence,
        ):
            # 超时扫描与 signal/完成并发时，先落库的一方生效，这里放弃终结
            self._cache_discard(task_id)
            await self._warn_cas_conflict(task_id, lock_fence, "fail")
            return False
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, shadow)


        # 通知等待者 - 确保错误被传递
        await self._future_manager.complete(task_id, error=error)

        await self._emit_event(
            EventType.FAILED,
            task_id,
            event_data,
        )

        await self._notify_dependents(task_id, TaskStatus.FAILED)
        return True

    async def _notify_dependents(
            self,
            task_id: str,
            status: TaskStatus,
            result: Any = None,
    ) -> None:
        """父终态后释放或传播依赖；失败不回滚父任务终态。"""
        if self._dependency_manager is None:
            return
        try:
            await self._dependency_manager.on_parent_terminal(
                task_id, status, parent_result=result
            )
        except Exception as exc:
            warning(
                f"Failed to handle dependent tasks for {task_id}: {exc}"
            )

    async def prepare_dependency_release(
            self, task_id: str, data: Optional[Dict[str, Any]] = None
    ) -> bool:
        """释放前原子标记可恢复（可选注入父结果），随后由调用方入队。"""
        task = await self.get_task(task_id, refresh=True)
        if task is None or task.status != TaskStatus.PENDING:
            return False
        if task.parent_trigger != "success" or task.restore_pending:
            return False
        fields = ["restore_pending"]
        task.restore_pending = True
        if data is not None:
            task.data = data
            fields.append("data")
        released = await self._task_repo.save_fields_if_status(
            task, tuple(fields), TaskStatus.PENDING
        )
        self._cache_discard(task_id)
        return released

    async def cancel_task(
            self,
            task_id: str,
            error_info: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """取消任务；``error_info`` 用于依赖传播等系统取消原因。"""
        task = await self.get_task(task_id)
        if not task:
            return False

        # 待处理、运行中、等待中与已暂停的任务都可以取消
        if task.status not in (
            TaskStatus.PENDING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING,
            TaskStatus.PAUSED,
        ):
            return False

        old_status = task.status
        expected = await self._running_origin(task_id, old_status)
        shadow = self._shadow_task(task, deepcopy_data=False)
        shadow.cancel()
        fields = [
            "status", "node_id", "started_at", "queue_wait_ms",
            "completed_at", "duration_ms",
        ]
        if error_info is not None:
            shadow.error_info = dict(error_info)
            fields.append("error_info")
        event_data: Dict[str, Any] = {"old_status": old_status.value}
        if error_info is not None:
            event_data["error_info"] = dict(error_info)
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                expected,
                events=self._event_drafts(
                    EventType.CANCELLED, task_id, event_data
                ),
        ):
            self._cache_discard(task_id)
            warning(
                f"Cannot cancel task {task_id}: "
                "status changed by another executor"
            )
            return False
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, shadow)


        # 通知等待者
        await self._future_manager.complete(task_id, error="Task cancelled")

        await self._emit_event(
            EventType.CANCELLED,
            task_id,
            event_data,
        )

        await self._notify_dependents(task_id, TaskStatus.CANCELLED)
        return True

    async def pause_task(self, task_id: str) -> bool:
        """把执行中的任务持久化为 ``PAUSED`` 并保留可恢复检查点。"""
        task = await self.get_task(task_id)
        if not task:
            return False
        if task.status not in (
            TaskStatus.PENDING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING,
        ):
            return False

        old_status = task.status
        expected = await self._running_origin(task_id, old_status)
        if self._checkpoint_repo is not None:
            if await self._checkpoint_repo.load_latest(task_id) is None:
                await self.save_checkpoint(task_id, {})
            refreshed = await self.get_task(task_id, refresh=True)
            if refreshed is not None:
                task = refreshed

        shadow = self._shadow_task(task, deepcopy_data=False)
        shadow.pause()
        event_data = {"old_status": old_status.value}
        if not await self._task_repo.save_fields_if_status(
                shadow,
                ("status", "node_id", "started_at", "queue_wait_ms"),
                expected,
                events=self._event_drafts(
                    EventType.PAUSED, task_id, event_data
                ),
        ):
            self._cache_discard(task_id)
            warning(
                f"Cannot pause task {task_id}: "
                "status changed by another executor"
            )
            return False
        self._clear_progress_flush(task_id)
        if self._cache_enabled:
            self._cache_put(task_id, shadow)
        await self._emit_event(EventType.PAUSED, task_id, event_data)
        return True

    async def resume_paused_task(self, task_id: str) -> bool:
        """把 ``PAUSED`` 任务恢复为 ``PENDING`` 并注入最近检查点。"""
        task = await self.get_task(task_id, refresh=True)
        if not task or task.status != TaskStatus.PAUSED:
            return False

        shadow = self._shadow_task(task)
        shadow.resume_from_pause()
        await self.resume_from_checkpoint(shadow)
        fields = [
            "status", "started_at", "completed_at", "node_id",
            "queue_wait_ms", "duration_ms", "error", "error_info",
            "failure_reason", "restore_pending", "data", "checkpoint_version",
        ]
        event_data = {"old_status": TaskStatus.PAUSED.value}
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                TaskStatus.PAUSED,
                events=self._event_drafts(
                    EventType.RESUMED, task_id, event_data
                ),
        ):
            self._cache_discard(task_id)
            warning(
                f"Cannot resume task {task_id}: "
                "status changed by another executor"
            )
            return False
        self._clear_progress_flush(task_id)
        if self._cache_enabled:
            self._cache_put(task_id, shadow)
        await self._emit_event(EventType.RESUMED, task_id, event_data)
        return True

    async def reset_for_retry(
            self,
            task_id: str,
            *,
            checkpoint_version: Optional[int] = None,
            rollback_reason: Optional[str] = None,
    ) -> bool:
        """把已结束的任务重置为 PENDING，供手动重试或 checkpoint 回退

        与 Worker 内部的自动重试不同，手动 ``retry()`` 面对的是已经进入终态的
        任务，必须先恢复成 PENDING 才能再次执行。旧的 future 一并丢弃，
        否则等待方会立刻拿到上一次的失败结果。

        ``checkpoint_version`` / ``rollback_reason`` 任一提供即进入回退模式：
        从指定版本（None 为最新）恢复，删除更新版本并把 ``{version, reason}``
        写入 ``task.data["__checkpoint_rollback__"]``。版本无效、不存在或
        checkpoint 未启用时返回 False 且不修改任务。

        Returns:
            是否重置成功（任务不存在、非终态或回退目标无效时返回 False）
        """
        task = await self.get_task(task_id)
        if not task or not task.status.is_terminal():
            return False

        rollback = checkpoint_version is not None or rollback_reason is not None
        checkpoint_repo = self._checkpoint_repo
        record = None
        reason = ""
        if rollback:
            if checkpoint_repo is None:
                return False
            if checkpoint_version is not None and (
                isinstance(checkpoint_version, bool)
                or not isinstance(checkpoint_version, int)
                or checkpoint_version < 1
            ):
                return False
            reason = normalize_checkpoint_rollback_reason(rollback_reason)
            if checkpoint_version is None:
                record = await checkpoint_repo.load_latest(task_id)
            else:
                record = await checkpoint_repo.load(
                    task_id, checkpoint_version
                )
            if record is None:
                return False

        old_status = task.status
        shadow = self._shadow_task(task)
        shadow.reset_for_retry()

        # 手动重试同样从最近一次 checkpoint 恢复（data 与标记一起写回）
        fields = [
            "status", "started_at", "completed_at", "result", "error",
            "error_info", "node_id", "progress", "progress_message",
            "queue_wait_ms", "duration_ms", "data", "checkpoint_version",
            "restore_pending",
        ]
        if rollback:
            assert record is not None
            shadow.checkpoint_version = record.version
            shadow.data[CHECKPOINT_DATA_KEY] = record.state
            shadow.data[CHECKPOINT_ROLLBACK_KEY] = {
                "version": record.version,
                "reason": reason,
            }
        else:
            await self.resume_from_checkpoint(shadow)

        event_data = {
            "retry_count": shadow.retry_count,
            "manual": True,
            "old_status": old_status.value,
        }
        if rollback:
            assert record is not None
            event_data["checkpoint_version"] = record.version
            event_data["rollback_reason"] = reason
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                old_status,
                events=self._event_drafts(
                    EventType.RETRY, task_id, event_data
                ),
        ):
            # 终态被别人先重置（或已删除）时不再重复重试
            self._cache_discard(task_id)
            return False
        if rollback:
            assert record is not None and checkpoint_repo is not None
            # 回退后高版本不再是当前分支：截断使目标版本成为最新版
            await checkpoint_repo.truncate(task_id, record.version)
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            self._cache_put(task_id, shadow)


        await self._future_manager.remove(task_id)

        await self._emit_event(
            EventType.RETRY,
            task_id,
            event_data,
        )

        debug(f"Task {task_id} reset to PENDING for manual retry")
        return True

    async def prepare_retry(
            self,
            task_id: str,
            retry_count: int,
            error: str,
            max_retries: int = 0,
            lock_fence: Optional[int] = None,
            failure_reason: Optional[str] = None,
    ) -> bool:
        """自动重试前把 RUNNING 任务重置为 PENDING

        与 :meth:`reset_for_retry` 的区别是这里面对的是仍在 RUNNING 的任务：
        只写重试计数、错误信息与状态，保留 started_at 等执行痕迹，由下一次
        执行覆盖。以 RUNNING 为 CAS 条件，任务已被取消/超时时不再复活。

        Args:
            failure_reason: 本轮失败原因（如 ``lock_lost``）；写入后由下一次
                成功完成清除，供重试期间的失败统计与死信快照使用。

        Returns:
            是否成功（状态已被其它执行者改写时返回 False）
        """
        task = await self.get_task(task_id)
        if not task or task.status != TaskStatus.RUNNING:
            return False

        # 延迟的 RUNNING 落库必须先收尾，否则它会在 PENDING 写入之后再次生效
        expected = await self._running_origin(task_id, TaskStatus.RUNNING)

        shadow = self._shadow_task(task)
        shadow.retry_count = retry_count
        shadow.error = error
        shadow.error_info = None
        shadow.status = TaskStatus.PENDING
        shadow.node_id = ""

        fields = ["retry_count", "error", "error_info", "status", "node_id"]
        if failure_reason is not None:
            shadow.failure_reason = failure_reason
            fields.append("failure_reason")
        # 自动重试同样续跑：把最近 checkpoint 注入 task.data 并落库
        if await self.resume_from_checkpoint(shadow):
            fields.extend(("data", "checkpoint_version"))

        event_data = {
            "error": error,
            "retry_count": retry_count,
            "max_retries": max_retries,
            "old_status": TaskStatus.RUNNING.value,
            "manual": False,
        }
        if not await self._task_repo.save_fields_if_status(
                shadow,
                tuple(fields),
                expected,
                events=self._event_drafts(
                    EventType.RETRY, task_id, event_data
                ),
                expected_fence=lock_fence,
        ):
            self._cache_discard(task_id)
            await self._warn_cas_conflict(task_id, lock_fence, "retry")
            return False
        if self._cache_enabled:
            self._cache_put(task_id, shadow)

        await self._emit_event(EventType.RETRY, task_id, event_data)
        return True

    async def delete_task(self, task_id: str) -> bool:
        """删除任务"""
        await self._discard_deferred_running(task_id)
        await self._task_repo.delete(
            task_id,
            events=self._event_drafts(EventType.DELETED, task_id),
        )
        await self._delete_checkpoints([task_id])
        self._clear_progress_flush(task_id)

        if self._cache_enabled:
            with self._lock:
                self._cache.pop(task_id, None)
                self._terminal_cache_set.discard(task_id)

        await self._future_manager.remove(task_id)

        await self._emit_event(EventType.DELETED, task_id)

        return True

    async def completion_future(self, task_id: str) -> TaskFuture:
        """返回（或创建）任务完成通知 future。

        仅用于把本实例的完成通知作为等待唤醒信号；等待方仍须以存储中的终态为准。
        """
        return await self._future_manager.get(task_id)

    async def wait_for_task(
            self,
            task_id: str,
            timeout: float = 300
    ) -> Any:
        """等待任务完成

        等待策略：优先依赖 ``FutureManager`` 的即时通知（同节点执行时毫秒级返回）；
        对于跨节点执行的任务，完成事件只发生在执行节点，本节点的 Future 不会被唤醒，
        因此额外按固定时间片直接回查仓储的终态，避免必须等满整个 ``timeout``。
        """
        # 先检查任务是否已完成
        task = await self.get_task(task_id)
        if not task:
            raise TaskNotFoundError(task_id)

        # 如果任务已经是最终状态，直接返回结果或抛出异常
        if task.status == TaskStatus.SUCCESS:
            return task.result
        elif task.status == TaskStatus.FAILED:
            raise TaskFailedError(
                task.task_id,
                task.error or "Task failed",
                error_info=task.error_info,
                failure_reason=task.failure_reason,
            )
        elif task.status == TaskStatus.CANCELLED:
            raise TaskCancelledError(task.task_id)

        # 获取或创建 future
        future = await self._future_manager.get(task_id)

        from neotask.common.exceptions import TimeoutError

        poll_interval = 0.2
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout

        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError(task_id, timeout)

            try:
                return await future.wait(min(poll_interval, remaining))
            except Exception:
                # future 的超时/失败/取消都交给下面的存储回查判定
                pass

            # 绕过生命周期缓存直接读取仓储：跨节点执行时本地缓存可能仍是 PENDING
            task = await self._task_repo.get(task_id)
            if task:
                if task.status == TaskStatus.SUCCESS:
                    self._refresh_cache(task)
                    return task.result
                elif task.status == TaskStatus.FAILED:
                    self._refresh_cache(task)
                    raise TaskFailedError(
                        task.task_id,
                        task.error or "Task failed",
                        error_info=task.error_info,
                        failure_reason=task.failure_reason,
                    )
                elif task.status == TaskStatus.CANCELLED:
                    self._refresh_cache(task)
                    raise TaskCancelledError(task.task_id)

    def _refresh_cache(self, task: Task) -> None:
        """用仓储中的终态刷新缓存（终态不会回退，覆盖是安全的）"""
        if not self._cache_enabled:
            return

        self._cache_put(task.task_id, task)


    async def get_task_stats(self) -> TaskStats:
        """获取任务统计

        从存储层聚合统计信息，支持内存、SQLite、Redis 后端。
        """
        stats = TaskStats()


        # 如果缓存启用且有数据，优先使用缓存；缓存发生过淘汰时已不完整，
        # 必须回退到存储层聚合，避免统计结果随着淘汰静默缩水。
        if self._cache_enabled and self._cache and not self._cache_evicted:
            with self._lock:
                for task in self._cache.values():
                    stats.total += 1
                    if task.status == TaskStatus.PENDING:
                        stats.pending += 1
                    elif task.status == TaskStatus.RUNNING:
                        stats.running += 1
                    elif task.status == TaskStatus.WAITING:
                        stats.waiting += 1
                    elif task.status == TaskStatus.PAUSED:
                        stats.paused += 1
                    elif task.status == TaskStatus.SUCCESS:
                        stats.completed += 1
                    elif task.status == TaskStatus.FAILED:
                        stats.failed += 1
                    elif task.status == TaskStatus.CANCELLED:
                        stats.cancelled += 1
        else:
            # 从存储聚合统计
            stats = await self._aggregate_stats_from_storage()

        return stats

    async def _aggregate_stats_from_storage(self) -> TaskStats:
        """从存储层聚合统计信息

        支持所有存储后端（内存、SQLite、Redis）。各后端按状态做计数查询，
        不加载任务实体，任务量增长不会放大单次统计的开销。
        """
        counts = {}
        for status in TaskStatus:
            counts[status] = await self._task_repo.count_by_status(status)

        stats = TaskStats()
        stats.total = sum(counts.values())
        stats.pending = counts.get(TaskStatus.PENDING, 0)
        stats.running = counts.get(TaskStatus.RUNNING, 0)
        stats.waiting = counts.get(TaskStatus.WAITING, 0)
        stats.paused = counts.get(TaskStatus.PAUSED, 0)
        stats.completed = counts.get(TaskStatus.SUCCESS, 0)
        stats.failed = counts.get(TaskStatus.FAILED, 0)
        stats.cancelled = counts.get(TaskStatus.CANCELLED, 0)
        return stats

    async def _finalize_terminal_delete(self, deleted_ids: List[str]) -> int:
        """删除任务后同步 checkpoint、缓存、进度状态与 Future。"""
        if not deleted_ids:
            return 0
        await self._delete_checkpoints(deleted_ids)
        for task_id in deleted_ids:
            if self._cache_enabled:
                with self._lock:
                    self._cache.pop(task_id, None)
                    self._terminal_cache_set.discard(task_id)
            self._clear_progress_flush(task_id)
            await self._future_manager.remove(task_id)
        info(f"Cleaned {len(deleted_ids)} terminal tasks")
        return len(deleted_ids)

    async def cleanup_terminal(
            self,
            max_age_seconds: Optional[int] = None,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> int:
        """删除已过保留期的终态任务并同步本地缓存与等待器

        Args:
            max_age_seconds: None/0 时按任务自身 ttl；大于 0 时使用统一保留时长
            statuses: 可选终态子集；缺省为 SUCCESS/FAILED/CANCELLED

        Returns:
            清理的任务数量
        """
        if not await self._dependency_cleanup_gate():
            return 0
        deleted_ids = await self._task_repo.delete_expired_terminal(
            max_age_seconds, statuses
        )
        return await self._finalize_terminal_delete(deleted_ids)

    async def purge_terminal_before(
            self,
            before_timestamp: float,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> int:
        """删除完成/创建时间早于指定时刻的终态任务。"""
        if not await self._dependency_cleanup_gate():
            return 0
        deleted_ids = await self._task_repo.delete_terminal_before(
            before_timestamp, statuses
        )
        return await self._finalize_terminal_delete(deleted_ids)

    async def _dependency_cleanup_gate(self) -> bool:
        """清理终态任务前处理依赖残留；无法收口时跳过本轮清理。"""
        if self._dependency_manager is None:
            return True
        try:
            await self._dependency_manager.reconcile()
            if await self._dependency_manager.has_unresolved_blocked_children():
                warning(
                    "Terminal cleanup skipped: unresolved dependent "
                    "children remain"
                )
                return False
        except Exception as exc:
            warning(
                f"Terminal cleanup skipped: dependency reconcile failed: {exc}"
            )
            return False
        return True

    async def cleanup_expired(self) -> int:
        """清理超过任务自身 ttl 的终态任务（兼容旧接口）"""
        return await self.cleanup_terminal(None)

    async def cleanup_expired_by_time(self, max_age_seconds: int = 86400) -> int:
        """按统一保留时长清理终态任务（兼容旧接口）

        Args:
            max_age_seconds: 最大存活时间（秒），默认 24 小时

        Returns:
            清理的任务数量
        """
        return await self.cleanup_terminal(max_age_seconds)

    async def list_tasks(
            self,
            status: Optional[TaskStatus] = None,
            limit: int = 100,
            offset: int = 0
    ) -> List[Task]:
        """按稳定的 ``created_at DESC, task_id ASC`` 顺序列出任务。"""
        if limit <= 0:
            return []
        if status:
            return await self._task_repo.list_by_status(status, limit, offset)
        return await self._task_repo.list_recent(limit, offset)

    # ========== v1.7 结构化查询 / 幂等记录 ==========

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Task]:
        """按结构化条件查询任务（稳定顺序见契约第 7.2 节）。"""
        return await self._task_repo.query_tasks(query, limit, offset)

    async def count_tasks(self, query: TaskQuery) -> int:
        """统计匹配任务总数（忽略分页）。"""
        return await self._task_repo.count_tasks(query)

    async def purge_tasks(
            self,
            query: TaskQuery,
            max_tasks: int = 1000,
    ) -> Dict[str, int]:
        """按查询删除终态任务，返回 ``{matched, deleted, skipped_non_terminal}``。

        ``max_tasks`` 为单次扫描上限（1..1000），非终态任务只计数不删除。
        """
        limit = max(1, min(int(max_tasks), 1000))
        tasks = await self._task_repo.query_tasks(query, limit, 0)
        deletable = [task.task_id for task in tasks if task.status.is_terminal()]
        deleted = await self.delete_tasks(deletable) if deletable else 0
        return {
            "matched": len(tasks),
            "deleted": deleted,
            "skipped_non_terminal": len(tasks) - len(deletable),
        }

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[IdempotencyRecord]:
        """读取幂等记录；不存在返回 None。"""
        return await self._task_repo.get_idempotency_record(idempotency_key)

    async def put_idempotency_record(self, record: IdempotencyRecord) -> None:
        """写入/覆盖幂等记录（非原子后端的回退路径使用）。"""
        await self._task_repo.put_idempotency_record(record)

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        """清理幂等记录。

        Args:
            before: epoch 秒；None 时清理已过期记录，否则清理 ``created_at``
                早于该时刻的记录

        Returns:
            删除的记录数
        """
        return await self._task_repo.purge_idempotency_records(before)

    async def _emit_event(self, event_type: str, task_id: str, data=None):
        """发送事件"""
        if self._event_bus:
            await self._event_bus.emit(TaskEvent(event_type, task_id, data))

    def _generate_task_id(self) -> str:
        """生成任务ID"""
        return f"TSK{datetime.now().strftime('%y%m%d%H%M%S%f')}{random.randint(100000, 999999)}"
        # return f"TSK{datetime.now().strftime('%y%m%d%H%M%S')}{uuid.uuid4().time}"

    def clear_cache(self):
        """清空缓存"""
        # 同步清空缓存，确保立即生效
        try:
            loop = asyncio.get_running_loop()
            # 如果有运行中的循环，创建任务清空
            loop.create_task(self._clear_cache_async())
        except RuntimeError:
            # 没有运行中的循环，同步清空
            asyncio.run(self._clear_cache_async())

    async def _clear_cache_async(self):
        """异步清空缓存"""
        with self._lock:
            self._cache.clear()
            self._cache_evicted = False
            self._terminal_cache_ids.clear()
            self._terminal_cache_set.clear()
        self._progress_flush_state.clear()
        self._progress_event_state.clear()
