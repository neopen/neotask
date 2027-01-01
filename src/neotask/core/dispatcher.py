"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: dispatcher.py
@Description: 任务分发器 - 负责将任务放入队列
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import hashlib
import time
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Union,
)

from neotask.common.exceptions import (
    BatchSubmitError,
    IdempotencyConflictError,
    InvalidTaskFieldError,
    ParentTaskNotFoundError,
    ParentTaskNotSuccessError,
    QueueFullError,
)
from neotask.common.logger import debug, is_debug_enabled, warning
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.config import BudgetLimit, coerce_session_budgets
from neotask.models.idempotency import (
    IdempotencyRecord,
    build_request_digest,
    build_submit_payload,
)
from neotask.models.retry import RetryPolicy
from neotask.models.task import BatchSubmitResult, Task, TaskPriority, TaskStatus
from neotask.models.task_fields import (
    BUDGET_SCOPE_ID_MAX_LENGTH,
    normalize_checkpoint_rollback_reason,
    normalize_submission_fields,
    normalize_task_data,
    normalize_ttl,
    resolve_parent_trigger,
    split_batch_entry,
    validate_idempotency_key,
)
from neotask.queue.queue_scheduler import QueueScheduler


class TaskDispatcher:
    """任务分发器

    职责：
    - 接收任务提交
    - 创建任务记录
    - 将任务放入队列
    - 处理延迟任务

    设计模式：Facade Pattern - 封装生命周期和队列
    """

    def __init__(
        self,
        lifecycle_manager: TaskLifecycleManager,
        queue_scheduler: QueueScheduler,
        node_id: str = "default",
        session_budgets: Optional[Mapping[str, Any]] = None,
    ):
        self._lifecycle = lifecycle_manager
        self._queue = queue_scheduler
        self._node_id = node_id
        self._session_budgets: Dict[str, BudgetLimit] = coerce_session_budgets(
            session_budgets
        )

    async def resolve_budget_scope(
        self,
        fields: Dict[str, Any],
        parent_task_id: Optional[str],
    ) -> Dict[str, Any]:
        """为任务解析预算作用域并原地补齐字段。

        优先级：显式作用域（链级预算）> 父任务作用域/父任务预算锚点 >
        会话预算配置。父任务带任务级预算上限而尚无作用域时，先把父任务
        升级为锚点，再让子任务继承同一作用域上限。
        """
        if fields.get("budget_scope_id"):
            return fields
        if parent_task_id:
            parent = await self._lifecycle.get_task(
                parent_task_id, refresh=True
            )
            if parent is not None:
                if parent.budget_scope_id:
                    fields["budget_scope_id"] = parent.budget_scope_id
                    fields["budget_scope_max_cost"] = (
                        parent.budget_scope_max_cost
                    )
                    fields["budget_scope_max_tokens"] = (
                        parent.budget_scope_max_tokens
                    )
                    return fields
                if (
                    parent.max_cost is not None
                    or parent.max_tokens is not None
                ):
                    anchored = await self._lifecycle.ensure_budget_scope_anchor(
                        parent
                    )
                    if anchored:
                        fields["budget_scope_id"] = parent.task_id
                        fields["budget_scope_max_cost"] = (
                            parent.budget_scope_max_cost
                        )
                        fields["budget_scope_max_tokens"] = (
                            parent.budget_scope_max_tokens
                        )
                        return fields
        return self.apply_session_budget_scope(fields)

    def apply_session_budget_scope(
        self,
        fields: Dict[str, Any],
    ) -> Dict[str, Any]:
        """按会话预算配置为未加入作用域的任务补充会话级作用域字段。"""
        if fields.get("budget_scope_id"):
            return fields
        session_id = fields.get("session_id") or ""
        if not session_id:
            return fields
        limit = self._session_budgets.get(session_id)
        if limit is None:
            return fields
        scope_id = f"session:{session_id}"
        if len(scope_id) > BUDGET_SCOPE_ID_MAX_LENGTH:
            digest = hashlib.sha256(session_id.encode("utf-8")).hexdigest()
            scope_id = f"session:{digest}"
        fields["budget_scope_id"] = scope_id
        fields["budget_scope_max_cost"] = limit.max_cost
        fields["budget_scope_max_tokens"] = limit.max_tokens
        return fields

    async def resolve_dependency_block(
        self,
        parent_task_id: Optional[str],
        parent_trigger: str,
    ) -> bool:
        """判断子任务是否需要阻塞创建。

        Returns:
            True: 父任务尚未终态，子任务只落库不入队
            False: 无依赖或父已成功，可正常入队

        Raises:
            ParentTaskNotFoundError: 父任务在存储中不存在
            ParentTaskNotSuccessError: 父任务已是失败/取消终态
        """
        if parent_trigger != "success":
            return False
        assert parent_task_id is not None
        parent = await self._lifecycle.get_task(parent_task_id, refresh=True)
        if parent is None:
            raise ParentTaskNotFoundError(parent_task_id)
        if parent.status == TaskStatus.SUCCESS:
            return False
        if parent.status.is_terminal():
            raise ParentTaskNotSuccessError(
                parent_task_id, parent.status.value
            )
        return True

    async def dispatch(
        self,
        data: Dict[str, Any],
        task_id: Optional[str] = None,
        priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
        delay: float = 0,
        ttl: int = 3600,
        parent_task_id: Optional[str] = None,
        parent_trigger: Optional[str] = None,
        depends_on: Optional[str] = None,
        resume_from_checkpoint: bool = False,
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
        idempotency_ttl: int = 86400,
        executor_options: Optional[Mapping[str, Any]] = None,
        retry_policy: Optional[Union[RetryPolicy, Mapping[str, Any]]] = None,
        max_cost: Optional[float] = None,
        max_tokens: Optional[int] = None,
        budget_scope_id: Optional[str] = None,
        budget_scope_max_cost: Optional[float] = None,
        budget_scope_max_tokens: Optional[int] = None,
        idempotency_ignore_budget_scope_id: bool = False,
        idempotency_outcome: Optional[Dict[str, bool]] = None,
    ) -> str:
        """分发任务

        Args:
            data: 任务数据
            task_id: 任务ID（可选）
            priority: 优先级
            delay: 延迟执行时间（秒）
            ttl: 结果保留期（秒，终态后按完成时间计算）
            parent_task_id: 父任务 ID；``parent_trigger="success"`` 时作为依赖父
            parent_trigger: 父触发方式，``none``（默认，仅关联）或 ``success``
                （父成功后释放子任务）
            depends_on: ``parent_task_id`` + ``parent_trigger="success"`` 的语法糖
            resume_from_checkpoint: 是否把该 task_id 遗留的 checkpoint 注入
                ``data["__checkpoint__"]`` 并落库（需显式 task_id）
            group: 业务分组（可选），用于进程内分组并发/速率限制
            task_type: 业务类型（v1.7，≤64 字符）
            batch_id: 业务批次 ID（v1.7，≤128 字符）
            session_id: 会话 ID（v1.14，≤128 字符）
            agent_id: 智能体 ID（v1.14 P2，≤256 字符）
            agent_version: 智能体版本（v1.14 P2，≤128 字符）
            tags: 业务标签（v1.7，≤16 个，每个 ≤64 字符，自动去重）
            metadata: 业务元数据（v1.7，JSON 对象，序列化 ≤16 KiB）
            max_retries: 单任务重试次数覆盖（v1.7）
            retry_delay: 单任务重试间隔覆盖（v1.7，秒）
            retry_policy: 单任务重试策略（v1.11，``RetryPolicy`` 或映射）
            idempotency_key: 幂等键（v1.7，1..255 字符）；命中同参数提交时
                直接返回原任务 ID，不重复创建
            idempotency_ttl: 幂等记录存活时间（秒，默认 86400）

        Returns:
            task_id
        """
        # 公开入口严格校验：系统保留带不对用户开放，越界值直接拒绝
        priority_enum = TaskPriority.coerce(priority)
        data = normalize_task_data(data)
        ttl = normalize_ttl(ttl)
        parent_task_id, parent_trigger = resolve_parent_trigger(
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            depends_on=depends_on,
        )
        fields = normalize_submission_fields(
            task_type=task_type,
            batch_id=batch_id,
            session_id=session_id,
            agent_id=agent_id,
            agent_version=agent_version,
            tags=tags,
            metadata=metadata,
            max_retries=max_retries,
            retry_delay=retry_delay,
            executor_options=executor_options,
            retry_policy=retry_policy,
            max_cost=max_cost,
            max_tokens=max_tokens,
            budget_scope_id=budget_scope_id,
            budget_scope_max_cost=budget_scope_max_cost,
            budget_scope_max_tokens=budget_scope_max_tokens,
        )
        idempotency_key = validate_idempotency_key(idempotency_key)

        blocked = await self.resolve_dependency_block(
            parent_task_id, parent_trigger
        )
        fields = await self.resolve_budget_scope(fields, parent_task_id)
        if blocked:
            # 延迟/断点续跑路径都会在父成功前直接入队，语义冲突
            if delay > 0:
                raise InvalidTaskFieldError(
                    "delay", "cannot combine with a blocked parent dependency"
                )
            if resume_from_checkpoint:
                raise InvalidTaskFieldError(
                    "resume_from_checkpoint",
                    "cannot combine with a blocked parent dependency",
                )

        if idempotency_key is not None:
            return await self._dispatch_idempotent(
                data=data,
                task_id=task_id,
                priority=priority_enum,
                delay=delay,
                ttl=ttl,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger,
                resume_from_checkpoint=resume_from_checkpoint,
                group=group,
                fields=fields,
                idempotency_key=idempotency_key,
                idempotency_ttl=idempotency_ttl,
                blocked=blocked,
                ignore_budget_scope_id=idempotency_ignore_budget_scope_id,
                outcome=idempotency_outcome,
            )

        # 父任务未终态：先落库为 PENDING 但不入队，等父成功后再释放。
        # restore_pending=False 确保启动恢复不会把它误入队。
        if blocked:
            task = await self._lifecycle.create_task(
                data=data,
                task_id=task_id,
                priority=priority_enum,
                node_id=self._node_id,
                ttl=ttl,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger,
                restore_pending=False,
                group=group,
                **fields,
            )
            return task.task_id

        if is_debug_enabled():
            debug(
                f"Dispatching task: task_id={task_id}, "
                f"priority={priority_enum.value}, delay={delay}"
            )

        # 断点续跑：先创建任务、注入 checkpoint 落库，再入队，避免 Worker
        # 在 data 写回前抢先执行。该路径牺牲「创建+入队」原子快路径。
        if resume_from_checkpoint and task_id:
            task = await self._lifecycle.create_task(
                data=data,
                task_id=task_id,
                priority=priority_enum,
                node_id=self._node_id,
                ttl=ttl,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger,
                restore_pending=False,
                group=group,
                **fields,
            )
            await self._lifecycle.apply_checkpoint_resume(task)
            queued: Optional[bool] = False
            if not self._queue.is_disabled:
                queued = await self._lifecycle.enqueue_pending_task(
                    task.task_id,
                    task.priority.value,
                    delay,
                    self._queue.max_size,
                    self._queue.push,
                )
                if queued:
                    self._queue.notify_tasks_available()

        # 创建任务并入队：即时任务优先走「存储层原子创建 + 入队」快路径
        # （Redis 用单条 Lua，提交只需 1 次跨 loop 往返）
        elif delay > 0:
            task = await self._lifecycle.create_task(
                data=data,
                task_id=task_id,
                priority=priority_enum,
                node_id=self._node_id,
                ttl=ttl,
                parent_task_id=parent_task_id,
                parent_trigger=parent_trigger,
                restore_pending=False,
                group=group,
                **fields,
            )
            queued = False
            if not self._queue.is_disabled:
                queued = await self._lifecycle.enqueue_pending_task(
                    task.task_id,
                    task.priority.value,
                    delay,
                    self._queue.max_size,
                    self._queue.push,
                )
                if queued:
                    self._queue.notify_tasks_available()
        else:
            if self._queue.is_disabled:
                # 队列已禁用：Redis 原子脚本无法感知该状态，走普通创建后统一失败处理
                task = await self._lifecycle.create_task(
                    data=data,
                    task_id=task_id,
                    priority=priority_enum,
                    node_id=self._node_id,
                    ttl=ttl,
                    parent_task_id=parent_task_id,
                    parent_trigger=parent_trigger,
                    restore_pending=False,
                    group=group,
                    **fields,
                )
                queued = False
            else:
                task, queued = await self._lifecycle.create_task_and_enqueue(
                    data=data,
                    max_size=self._queue.max_size,
                    task_id=task_id,
                    priority=priority_enum,
                    node_id=self._node_id,
                    ttl=ttl,
                    parent_task_id=parent_task_id,
                    parent_trigger=parent_trigger,
                    push=self._queue.push,
                    group=group,
                    **fields,
                )
        task.restore_pending = bool(queued)

        if not queued:
            reason = "queue is disabled" if self._queue.is_disabled else "queue is full"
            await self._lifecycle.fail_task(
                task.task_id,
                f"Failed to enqueue task: {reason}",
                allow_pending=True
            )
            raise QueueFullError(self._queue.max_size)

        if is_debug_enabled():
            debug(f"Task {task.task_id} dispatched successfully")
        self._queue.notify_tasks_available()
        return task.task_id

    async def _dispatch_idempotent(
        self,
        *,
        data: Dict[str, Any],
        task_id: Optional[str],
        priority: TaskPriority,
        delay: float,
        ttl: int,
        parent_task_id: Optional[str],
        parent_trigger: str,
        resume_from_checkpoint: bool,
        group: Optional[str],
        fields: Dict[str, Any],
        idempotency_key: str,
        idempotency_ttl: int,
        blocked: bool = False,
        ignore_budget_scope_id: bool = False,
        outcome: Optional[Dict[str, bool]] = None,
    ) -> str:
        """幂等提交：创建 + 入队 + 记录在同一存储操作内完成。"""
        if self._queue.is_disabled:
            raise QueueFullError(self._queue.max_size)

        digest = build_request_digest(build_submit_payload(
            data=data,
            priority=priority.value,
            delay=delay,
            ttl=ttl,
            task_group=group,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            task_type=fields["task_type"],
            batch_id=fields["batch_id"],
            session_id=fields["session_id"],
            agent_id=fields["agent_id"],
            agent_version=fields["agent_version"],
            tags=fields["tags"],
            metadata=fields["metadata"],
            max_retries=fields["max_retries"],
            retry_delay=fields["retry_delay"],
            resume_from_checkpoint=resume_from_checkpoint,
            task_id=task_id,
            executor_options=fields["executor_options"],
            retry_backoff=fields["retry_backoff"],
            retry_max_delay=fields["retry_max_delay"],
            max_cost=fields["max_cost"],
            max_tokens=fields["max_tokens"],
            budget_scope_id=(
                None if ignore_budget_scope_id else fields["budget_scope_id"]
            ),
            budget_scope_max_cost=fields["budget_scope_max_cost"],
            budget_scope_max_tokens=fields["budget_scope_max_tokens"],
        ))
        expires_at = time.time() + max(0, int(idempotency_ttl))

        task: Task = self._lifecycle.build_tasks(
            data_list=[data],
            priority=priority,
            node_id=self._node_id,
            ttl=ttl,
            restore_pending=False,
            group=group,
            parent_task_id=parent_task_id,
            parent_trigger=parent_trigger,
            **fields,
        )[0]
        if task_id:
            task.task_id = task_id
            if resume_from_checkpoint:
                # 仅注入内存数据；checkpoint 随任务记录一并原子写入
                await self._lifecycle.resume_from_checkpoint(task)

        result = await self._lifecycle.create_task_and_enqueue_idempotent(
            task,
            self._queue.max_size,
            idempotency_key=idempotency_key,
            request_digest=digest,
            expires_at=expires_at,
            delay=delay,
            push=self._queue.push,
            remove=self._queue.remove,
            enqueue=not blocked,
        )
        if result is None:
            return await self._dispatch_idempotent_fallback(
                task=task,
                parent_trigger=parent_trigger,
                blocked=blocked,
                idempotency_key=idempotency_key,
                request_digest=digest,
                expires_at=expires_at,
                outcome=outcome,
            )
        if result.duplicate:
            if outcome is not None:
                outcome["duplicate"] = True
            if is_debug_enabled():
                debug(
                    f"Idempotent submit hit duplicate key={idempotency_key}, "
                    f"reuse task {result.task_id}"
                )
            return result.task_id
        if result.conflict:
            record = await self._lifecycle.get_idempotency_record(
                idempotency_key
            )
            raise IdempotencyConflictError(
                idempotency_key,
                record.task_id if record else "",
                record.request_digest if record else "",
                digest,
            )
        if result.queue_full:
            raise QueueFullError(self._queue.max_size)

        self._queue.notify_tasks_available()
        if outcome is not None:
            outcome["duplicate"] = False
        return task.task_id

    async def _dispatch_idempotent_fallback(
        self,
        *,
        task: Task,
        parent_trigger: str,
        blocked: bool,
        idempotency_key: str,
        request_digest: str,
        expires_at: float,
        outcome: Optional[Dict[str, bool]] = None,
    ) -> str:
        """非原子后端的幂等回退：查记录 → 正常创建入队 → 补写记录。

        内置后端（Memory / SQLite / Redis）均实现原子路径；此分支仅服务
        自定义后端，并发同键提交不保证严格去重。
        """
        now = time.time()
        record = await self._lifecycle.get_idempotency_record(idempotency_key)
        if record is not None and not record.is_expired(now):
            if record.request_digest == request_digest:
                if outcome is not None:
                    outcome["duplicate"] = True
                return record.task_id
            raise IdempotencyConflictError(
                idempotency_key,
                record.task_id,
                record.request_digest,
                request_digest,
            )

        if blocked:
            created = await self._lifecycle.create_task(
                data=task.data,
                task_id=task.task_id,
                priority=task.priority,
                node_id=task.node_id,
                ttl=task.ttl,
                parent_task_id=task.parent_task_id,
                parent_trigger=parent_trigger,
                restore_pending=False,
                group=task.group,
                task_type=task.task_type,
                batch_id=task.batch_id,
                session_id=task.session_id,
                agent_id=task.agent_id,
                agent_version=task.agent_version,
                tags=list(task.tags or []),
                metadata=dict(task.metadata or {}),
                max_retries=task.max_retries,
                retry_delay=task.retry_delay,
                retry_backoff=task.retry_backoff,
                retry_max_delay=task.retry_max_delay,
                executor_options=(
                    dict(task.executor_options)
                    if task.executor_options else None
                ),
                max_cost=task.max_cost,
                max_tokens=task.max_tokens,
                budget_scope_id=task.budget_scope_id,
                budget_scope_max_cost=task.budget_scope_max_cost,
                budget_scope_max_tokens=task.budget_scope_max_tokens,
            )
        else:
            created, queued = await self._lifecycle.create_task_and_enqueue(
                data=task.data,
                max_size=self._queue.max_size,
                task_id=task.task_id,
                priority=task.priority,
                node_id=task.node_id,
                ttl=task.ttl,
                parent_task_id=task.parent_task_id,
                parent_trigger=parent_trigger,
                push=self._queue.push,
                group=task.group,
                task_type=task.task_type,
                batch_id=task.batch_id,
                session_id=task.session_id,
                agent_id=task.agent_id,
                agent_version=task.agent_version,
                tags=list(task.tags or []),
                metadata=dict(task.metadata or {}),
                max_retries=task.max_retries,
                retry_delay=task.retry_delay,
                retry_backoff=task.retry_backoff,
                retry_max_delay=task.retry_max_delay,
                executor_options=(
                    dict(task.executor_options)
                    if task.executor_options else None
                ),
                max_cost=task.max_cost,
                max_tokens=task.max_tokens,
                budget_scope_id=task.budget_scope_id,
                budget_scope_max_cost=task.budget_scope_max_cost,
                budget_scope_max_tokens=task.budget_scope_max_tokens,
            )
            if not queued:
                reason = (
                    "queue is disabled"
                    if self._queue.is_disabled else "queue is full"
                )
                await self._lifecycle.fail_task(
                    created.task_id,
                    f"Failed to enqueue task: {reason}",
                    allow_pending=True,
                )
                raise QueueFullError(self._queue.max_size)

        try:
            await self._lifecycle.put_idempotency_record(
                IdempotencyRecord(
                    idempotency_key=idempotency_key,
                    task_id=created.task_id,
                    request_digest=request_digest,
                    created_at=now,
                    expires_at=expires_at,
                )
            )
        except Exception as exc:  # 记录写失败不回收已入队任务
            warning(
                f"Failed to persist idempotency record for "
                f"task {created.task_id}: {exc}"
            )

        self._queue.notify_tasks_available()
        if outcome is not None:
            outcome["duplicate"] = False
        return created.task_id

    async def dispatch_batch(
        self,
        tasks: List[Dict[str, Any]],
        priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
        partial_on_error: bool = False,
        group: Optional[str] = None,
        max_cost: Optional[float] = None,
        max_tokens: Optional[int] = None,
        session_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        agent_version: Optional[str] = None,
    ) -> Union[List[str], BatchSubmitResult]:
        """批量分发任务（默认全有或全无）

        Args:
            tasks: 任务数据列表
            priority: 优先级
            partial_on_error: ``False``（默认）时任一任务创建或入队失败都会
                回滚整批并抛出 :class:`BatchSubmitError`；``True`` 时允许部分
                成功，返回 :class:`BatchSubmitResult`。

        Returns:
            ``partial_on_error=False`` 时返回全部成功的 task_id 列表；
            ``True`` 时返回包含成功/失败明细的 :class:`BatchSubmitResult`。
        """
        return await self.dispatch_batch_atomic(
            tasks, priority=priority, partial_on_error=partial_on_error,
            group=group, max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id, agent_id=agent_id,
            agent_version=agent_version,
        )

    def _normalize_batch_specs(
            self,
            items: List[Dict[str, Any]],
            *,
            priority: TaskPriority,
            ttl: int,
            max_cost: Optional[float],
            max_tokens: Optional[int],
            session_id: Optional[str] = None,
            agent_id: Optional[str] = None,
            agent_version: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """把批量条目归一化为构造参数；兼容原始 task.data 与结构化条目。"""
        ttl = normalize_ttl(ttl)
        batch_fields = self.apply_session_budget_scope(
            normalize_submission_fields(
                session_id=session_id,
                agent_id=agent_id, agent_version=agent_version,
                max_cost=max_cost, max_tokens=max_tokens,
            )
        )
        specs: List[Dict[str, Any]] = []
        for item in items:
            structured, data, entry = split_batch_entry(item)
            if not structured or entry is None:
                specs.append({
                    "data": normalize_task_data(data),
                    "priority": priority,
                    "ttl": ttl,
                    "fields": batch_fields,
                    "structured": False,
                    "raw": item,
                })
                continue
            fields = self.apply_session_budget_scope(
                normalize_submission_fields(
                    task_type=entry.get("task_type"),
                    batch_id=entry.get("batch_id"),
                    session_id=entry.get("session_id", session_id),
                    agent_id=entry.get("agent_id", agent_id),
                    agent_version=entry.get("agent_version", agent_version),
                    tags=entry.get("tags"),
                    metadata=entry.get("metadata"),
                    max_retries=entry.get("max_retries"),
                    retry_delay=entry.get("retry_delay"),
                    retry_policy=entry.get("retry_policy"),
                    executor_options=entry.get("executor_options"),
                    max_cost=entry.get("max_cost", max_cost),
                    max_tokens=entry.get("max_tokens", max_tokens),
                )
            )
            specs.append({
                "data": normalize_task_data(data),
                "priority": TaskPriority.coerce(entry.get("priority", priority)),
                "ttl": normalize_ttl(entry.get("ttl", ttl)),
                "fields": fields,
                "structured": True,
                "raw": item,
            })
        return specs

    async def dispatch_batch_atomic(
        self,
        items: List[Dict[str, Any]],
        priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
        ttl: int = 3600,
        partial_on_error: bool = False,
        group: Optional[str] = None,
        max_cost: Optional[float] = None,
        max_tokens: Optional[int] = None,
        session_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        agent_version: Optional[str] = None,
    ) -> Union[List[str], BatchSubmitResult]:
        """批量分发即时任务，默认整批原子提交。

        实现要点：
        1. 先按队列剩余容量预检（``partial_on_error=True`` 时只提交容量允许的部分）
        2. 任务记录一次性写入（SQLite 单事务 / Memory 全量构造后一次写入）
        3. 默认模式使用存储层全有或全无入队；部分模式按实际入队结果删除
           未入队记录，并返回成功/失败明细
        """
        if not items:
            return BatchSubmitResult() if partial_on_error else []

        priority_enum = TaskPriority.coerce(priority)
        specs = self._normalize_batch_specs(
            items, priority=priority_enum, ttl=ttl,
            max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id, agent_id=agent_id,
            agent_version=agent_version,
        )
        reason = "queue is disabled" if self._queue.is_disabled else "queue is full"

        result = BatchSubmitResult()
        if self._queue.is_disabled:
            if not partial_on_error:
                raise BatchSubmitError(
                    "Batch submit aborted: queue is disabled",
                    index=-1,
                    cause=QueueFullError(self._queue.max_size),
                )
            result.failed = [
                {"index": index, "data": data, "error": reason}
                for index, data in enumerate(items)
            ]
            return result
        remaining = self._queue.max_size - await self._queue.size()
        allowed_specs = specs
        if remaining < len(items):
            if not partial_on_error:
                raise BatchSubmitError(
                    f"Batch submit aborted: {len(items)} task(s) requested, "
                    f"only {max(remaining, 0)} slot(s) available ({reason})",
                    index=-1,
                    cause=QueueFullError(self._queue.max_size),
                )
            allowed_specs = specs[:max(remaining, 0)]
            result.failed.extend(
                {"index": index, "data": specs[index]["raw"], "error": reason}
                for index in range(len(allowed_specs), len(specs))
            )

        if not allowed_specs:
            return result

        task_ids: List[str] = []
        batch_fields = specs[0]["fields"]
        try:
            if all(not spec["structured"] for spec in allowed_specs):
                tasks = self._lifecycle.build_tasks(
                    data_list=[
                        spec["data"] for spec in allowed_specs
                    ],
                    priority=priority_enum,
                    node_id=self._node_id,
                    ttl=ttl,
                    restore_pending=False,
                    group=group,
                    **batch_fields,
                )
            else:
                tasks = []
                for spec in allowed_specs:
                    tasks.extend(self._lifecycle.build_tasks(
                        data_list=[spec["data"]],
                        priority=spec["priority"],
                        node_id=self._node_id,
                        ttl=spec["ttl"],
                        restore_pending=False,
                        group=group,
                        **spec["fields"],
                    ))
            outcome = await self._lifecycle.persist_tasks_and_enqueue(
                tasks, self._queue.max_size,
                all_or_nothing=not partial_on_error,
            )
            if outcome is None:
                task_ids = await self._lifecycle.persist_tasks(tasks)
                if not partial_on_error:
                    queued = await self._queue.push_batch_all_or_nothing(
                        [
                            (task.task_id, task.priority.value, 0)
                            for task in tasks
                        ]
                    )
                    queue_results = [bool(queued)] * len(task_ids)
                else:
                    queue_results = await self._queue.push_batch(
                        [
                            (task.task_id, task.priority.value, 0)
                            for task in tasks
                        ]
                    )
                await self._lifecycle.mark_tasks_restorable([
                    task_id for task_id, ok in zip(task_ids, queue_results) if ok
                ])
            else:
                task_ids, queue_results = outcome
        except Exception as exc:
            if task_ids:
                await self._lifecycle.delete_tasks(task_ids)
            if partial_on_error:
                result.failed = [
                    {
                        "index": index,
                        "data": spec["raw"],
                        "error": str(exc),
                    }
                    for index, spec in enumerate(allowed_specs)
                ] + result.failed
                return result
            raise BatchSubmitError(
                f"Batch submit aborted while persisting tasks: {exc}",
                index=-1,
                cause=exc,
            ) from exc

        if not partial_on_error and not all(queue_results):
            await self._lifecycle.delete_tasks(task_ids)
            raise BatchSubmitError(
                f"Batch submit aborted: {len(task_ids)} task(s) requested, "
                f"queue has insufficient capacity ({reason}); "
                "no tasks were enqueued",
                index=-1,
                cause=QueueFullError(self._queue.max_size),
            )

        accepted = [tid for tid, ok in zip(task_ids, queue_results) if ok]
        rejected = [tid for tid, ok in zip(task_ids, queue_results) if not ok]

        if rejected:
            rejected_set = set(rejected)
            await self._lifecycle.delete_tasks(rejected)
            for index, (task_id, spec) in enumerate(
                    zip(task_ids, allowed_specs)):
                if task_id in rejected_set:
                    result.failed.append(
                        {"index": index, "data": spec["raw"], "error": reason}
                    )

        result.succeeded = accepted
        if accepted:
            self._queue.notify_tasks_available()
        if partial_on_error:
            result.failed.sort(key=lambda item: item.get("index", 0))
            return result
        return accepted

    async def dispatch_many(
        self,
        items: List[Dict[str, Any]],
        priority: Union[int, TaskPriority] = TaskPriority.NORMAL,
        ttl: int = 3600,
        group: Optional[str] = None,
        max_cost: Optional[float] = None,
        max_tokens: Optional[int] = None,
        session_id: Optional[str] = None,
        agent_id: Optional[str] = None,
        agent_version: Optional[str] = None,
    ) -> List[str]:
        """批量分发即时任务。

        与逐条 :meth:`dispatch` 的关键区别：任务创建与入队各只做一次批量写入，
        避免每条任务 3 次跨事件循环往返（SELECT 查重 + 2 次写事务）。

        Args:
            items: 任务数据列表
            priority: 优先级
            ttl: 结果保留期（秒，终态后按完成时间计算）

        Returns:
            实际提交成功的 task_id 列表；若队列容量不足，未能入队的任务会被
            标记为 FAILED 并记录 warning（不抛异常，批量接口按可用容量尽力提交）。
        """
        if not items:
            return []

        # 先按容量预检，避免写完库才发现入不了队（队列在并发下仍可能被占满，
        # 故下面仍按 push_batch 的返回值做最终判定）
        remaining = self._queue.max_size - await self._queue.size()
        if remaining < len(items):
            raise QueueFullError(self._queue.max_size)

        result = await self.dispatch_batch_atomic(
            items, priority=priority, ttl=ttl, partial_on_error=True,
            group=group, max_cost=max_cost, max_tokens=max_tokens,
            session_id=session_id, agent_id=agent_id,
            agent_version=agent_version,
        )
        assert isinstance(result, BatchSubmitResult)
        return result.succeeded

    async def redispatch(
            self,
            task_id: str,
            delay: float = 0,
            *,
            checkpoint_version: Optional[int] = None,
            rollback_reason: Optional[str] = None,
    ) -> bool:
        """重新分发任务（用于手动重试或 checkpoint 回退）

        终态（failed / cancelled / success）任务需要先重置为 PENDING 才能再次
        入队，否则 Worker 出队时会因状态不是 PENDING 而直接跳过。已在队列中的
        PENDING 任务不会重复入队；回退模式只接受终态任务。
        """
        rollback = checkpoint_version is not None or rollback_reason is not None
        if rollback:
            rollback_reason = normalize_checkpoint_rollback_reason(rollback_reason)
        task = await self._lifecycle.get_task(task_id, refresh=True)
        if not task or self._queue.is_disabled:
            return False
        if rollback and not task.status.is_terminal():
            warning(
                f"Cannot rollback task {task_id}: status={task.status.value}, "
                f"expected terminal state"
            )
            return False
        if (
                not rollback
                and task.status == TaskStatus.PENDING
                and task.parent_trigger == "success"
                and not task.restore_pending
        ):
            try:
                blocked = await self.resolve_dependency_block(
                    task.parent_task_id, task.parent_trigger
                )
            except (ParentTaskNotFoundError, ParentTaskNotSuccessError) as exc:
                warning(f"Cannot retry task {task_id}: {exc}")
                return False
            if blocked:
                warning(
                    f"Cannot retry task {task_id}: still blocked by parent "
                    f"{task.parent_task_id}"
                )
                return False

        if task.status.is_terminal():
            if rollback:
                reset_ok = await self._lifecycle.reset_for_retry(
                    task_id,
                    checkpoint_version=checkpoint_version,
                    rollback_reason=rollback_reason,
                )
            else:
                reset_ok = await self._lifecycle.reset_for_retry(task_id)
            if not reset_ok:
                return False
        elif task.status != TaskStatus.PENDING:
            warning(
                f"Cannot retry task {task_id}: status={task.status.value}, "
                f"expected FAILED or CANCELLED"
            )
            return False
        elif await self._queue.contains(task_id):
            # 任务已在队列中排队，重复入队只会让它被执行多次
            debug(f"Task {task_id} already queued, skip duplicate redispatch")
            return True

        # 获取优先级整数值
        priority_value = task.priority.value

        queued = await self._lifecycle.enqueue_pending_task(
            task_id,
            priority_value,
            delay,
            self._queue.max_size,
            self._queue.push,
        )
        if queued:
            self._queue.notify_tasks_available()

        if not queued:
            # 任务已从终态重置为 PENDING，入队失败必须收尾；否则它会一直停在
            # PENDING 且不在任何队列中，既不会执行也无法再次被领取。
            warning(
                f"Retry for task {task_id} could not be enqueued; marking as FAILED"
            )
            await self._lifecycle.fail_task(
                task_id,
                "Failed to requeue task for retry: queue rejected task",
                allow_pending=True,
            )
        return queued
