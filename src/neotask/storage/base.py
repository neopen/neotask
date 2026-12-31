"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: base.py
@Description: 数据存储。Storage abstraction using Repository pattern.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/3/27 23:54
"""

import asyncio
import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

from neotask.core.cost import round_cost
from neotask.core.signal import SIGNAL_DATA_KEY
from neotask.models.event import (
    EventDeadLetter,
    EventDelivery,
    EventDraft,
    EventRecord,
)
from neotask.models.idempotency import (
    IdempotencyRecord,
    IdempotencySubmitResult,
)
from neotask.models.query import TaskQuery, normalize_limit, normalize_offset
from neotask.models.task import Task, TaskStatus


def recent_task_sort_key(task: Task) -> Tuple[float, str]:
    """稳定的新到旧排序键；同时间戳按 task_id 升序。"""
    timestamp = task.created_at.timestamp() if task.created_at else float("-inf")
    return -timestamp, task.task_id


def waiting_timeout_at(task: Task) -> Optional[float]:
    """等待到期时刻（epoch 秒）。

    只有 ``WAITING`` 状态且有 ``timeout_at`` 的任务参与超时扫描；其它状态
    或未设置超时返回 ``None``。索引型后端用它在写入时算出索引 score。
    """
    if task.status != TaskStatus.WAITING:
        return None
    data = task.data if isinstance(task.data, dict) else None
    entry = (data or {}).get(SIGNAL_DATA_KEY)
    if not isinstance(entry, dict):
        return None
    timeout_at = entry.get("timeout_at")
    if timeout_at is None:
        return None
    try:
        return float(timeout_at)
    except (TypeError, ValueError):
        return None


def new_cost_summary() -> Dict[str, Any]:
    """成本聚合结果的空模板（``task_count`` 等计数按任务累加）"""
    return {
        "task_count": 0,
        "tasks_with_cost": 0,
        "tokens_in": 0,
        "tokens_out": 0,
        "api_calls": 0,
        "estimated_cost": 0.0,
        "currency": "",
    }


def merge_cost_detail(
        summary: Dict[str, Any],
        cost_tracking: Optional[Dict[str, Any]],
) -> None:
    """只累加明细字段（tokens/api_calls/currency），不动金额与任务计数"""
    cost = cost_tracking or {}
    summary["tokens_in"] += int(cost.get("tokens_in") or 0)
    summary["tokens_out"] += int(cost.get("tokens_out") or 0)
    summary["api_calls"] += int(cost.get("api_calls") or 0)

    currency = str(cost.get("currency") or "")
    if currency:
        if not summary["currency"]:
            summary["currency"] = currency
        elif summary["currency"] != currency:
            summary["currency"] = "MIXED"


def record_cost_values(
        summary: Dict[str, Any],
        cost_tracking: Optional[Dict[str, Any]],
        estimated_cost: float = 0.0,
) -> None:
    """把一条任务的成本明细累加进聚合结果

    多个任务使用不同币种时把 ``currency`` 标记为 ``MIXED``，避免把不同
    币种的金额静默相加。
    """
    cost = cost_tracking or {}
    if not cost and not estimated_cost:
        return

    summary["tasks_with_cost"] += 1
    merge_cost_detail(summary, cost)
    summary["estimated_cost"] = round_cost(
        float(summary.get("estimated_cost") or 0.0)
        + float(estimated_cost or 0.0)
    )


def record_task_cost(summary: Dict[str, Any], task: Task) -> None:
    """累加单个任务的成本（``task_count`` 计入所有任务）"""
    summary["task_count"] += 1
    record_cost_values(summary, task.cost_tracking, task.estimated_cost)


def merge_cost_summary(
        summary: Dict[str, Any],
        other: Optional[Mapping[str, Any]],
) -> None:
    """把一份成本汇总并入 ``summary``（含任务计数与币种合并）。"""
    if not other:
        return
    for key in (
        "task_count",
        "tasks_with_cost",
        "tokens_in",
        "tokens_out",
        "api_calls",
    ):
        summary[key] = int(summary.get(key) or 0) + int(other.get(key) or 0)
    summary["estimated_cost"] = round_cost(
        float(summary.get("estimated_cost") or 0.0)
        + float(other.get("estimated_cost") or 0.0)
    )
    currency = str(other.get("currency") or "")
    if currency:
        current = str(summary.get("currency") or "")
        if not current:
            summary["currency"] = currency
        elif current != currency:
            summary["currency"] = "MIXED"


#: 系统生成的作用域前缀：这些命名空间不允许依赖 ``task_id == scope_id`` 的
#: 旧式锚点回退，避免用户自定义 task_id 与作用域 ID 碰撞时被计入汇总。
_RESERVED_BUDGET_SCOPE_PREFIXES = ("session:", "chain:")


def is_reserved_budget_scope_id(scope_id: str) -> bool:
    """作用域 ID 是否属于系统保留命名空间。"""
    return isinstance(scope_id, str) and scope_id.startswith(
        _RESERVED_BUDGET_SCOPE_PREFIXES
    )


def task_matches_budget_scope(task: Task, scope_id: str) -> bool:
    """任务是否属于预算作用域（显式成员或兼容旧父任务锚点）。"""
    if not scope_id:
        return False
    if task.budget_scope_id == scope_id:
        return True
    return (
        task.task_id == scope_id
        and not is_reserved_budget_scope_id(scope_id)
    )


def task_budget_scope_keys(task: Task) -> Tuple[str, ...]:
    """任务被清理时需要归档成本的作用域键。"""
    if task.budget_scope_id:
        return (task.budget_scope_id,)
    if (
        task.task_id
        and not is_reserved_budget_scope_id(task.task_id)
        and (task.max_cost is not None or task.max_tokens is not None)
    ):
        return (task.task_id,)
    return ()


def new_evaluation_summary() -> Dict[str, Any]:
    """评估汇总的空模板（``average_score`` / ``min_score`` / ``max_score`` 无评估时为 None）"""
    return {
        "task_count": 0,
        "evaluated_count": 0,
        "average_score": None,
        "min_score": None,
        "max_score": None,
        "label_counts": {},
        "evaluator_counts": {},
    }


def merge_evaluation_detail(
        summary: Dict[str, Any],
        evaluation: Optional[Dict[str, Any]],
) -> None:
    """把单个已评估任务的评估结果累加进汇总（不修改 ``task_count``）"""
    if not isinstance(evaluation, dict) or not evaluation:
        return
    raw_score = evaluation.get("score")
    if (
            isinstance(raw_score, bool)
            or not isinstance(raw_score, (int, float))
    ):
        return
    try:
        score = float(raw_score)
    except (OverflowError, ValueError):
        return
    if not math.isfinite(score):
        return

    evaluated = int(summary.get("evaluated_count") or 0) + 1
    previous_avg = summary.get("average_score")
    if previous_avg is None:
        summary["average_score"] = score
    else:
        summary["average_score"] = float(previous_avg) + (
            score - float(previous_avg)
        ) / evaluated
    summary["evaluated_count"] = evaluated
    min_score = summary.get("min_score")
    max_score = summary.get("max_score")
    summary["min_score"] = score if min_score is None else min(float(min_score), score)
    summary["max_score"] = score if max_score is None else max(float(max_score), score)

    labels = evaluation.get("labels")
    if isinstance(labels, (list, tuple)):
        label_counts = summary.setdefault("label_counts", {})
        seen_labels = set()
        for label in labels:
            if not isinstance(label, str) or not label or label in seen_labels:
                continue
            seen_labels.add(label)
            label_counts[label] = int(label_counts.get(label) or 0) + 1
    evaluator = evaluation.get("evaluator")
    if isinstance(evaluator, str) and evaluator:
        evaluator_counts = summary.setdefault("evaluator_counts", {})
        evaluator_counts[evaluator] = int(evaluator_counts.get(evaluator) or 0) + 1


def record_task_evaluation(summary: Dict[str, Any], task: Task) -> None:
    """累加单个任务的评估结果（``task_count`` 计入所有任务）"""
    summary["task_count"] += 1
    merge_evaluation_detail(summary, task.evaluation)


def finalize_evaluation_summary(summary: Dict[str, Any]) -> Dict[str, Any]:
    """稳定输出评估汇总：计数键排序，保证跨后端与重复查询结果一致"""
    summary["label_counts"] = dict(sorted((summary.get("label_counts") or {}).items()))
    summary["evaluator_counts"] = dict(
        sorted((summary.get("evaluator_counts") or {}).items())
    )
    return summary


_TERMINAL_STATUSES = (
    TaskStatus.SUCCESS,
    TaskStatus.FAILED,
    TaskStatus.CANCELLED,
)


def _is_terminal_expired(
        task: Task,
        max_age_seconds: Optional[int],
        now_timestamp: float,
) -> bool:
    """判断终态任务是否超过保留期。

    ``max_age_seconds`` 为 None/0 时按任务自身 ttl（完成时间 + ttl）；
    大于 0 时统一按该时长计算。
    """
    if not task.status.is_terminal():
        return False

    check_time = task.completed_at or task.created_at
    if check_time is None:
        return False

    if max_age_seconds and max_age_seconds > 0:
        return check_time.timestamp() < now_timestamp - max_age_seconds

    ttl = task.ttl if task.completed_at else task.ttl * 2
    return check_time.timestamp() + ttl < now_timestamp


class TaskRepository(ABC):
    """Repository interface for task storage."""

    async def ensure_ready(self) -> None:
        """确保存储结构就绪（建表、补列等）

        默认无操作。持久化后端可覆盖，把惰性初始化提前到引擎/任务池启动
        阶段：升级失败在 ``start()`` / ``initialize()`` 时暴露，首个任务也无需
        承担 DDL 开销。
        """
        return None

    def attach_event_repository(self, repository: Optional[Any]) -> None:
        """装配持久化事件仓储；写入方法据此原子追加 ``events``"""
        self._event_repository = repository

    @property
    def event_repository(self) -> Optional[Any]:
        """已装配的事件仓储；未启用持久化事件时为 None"""
        return getattr(self, "_event_repository", None)

    async def _append_events_fallback(
            self,
            events: Sequence[EventDraft],
    ) -> None:
        """默认后端的非原子回退：状态写入成功后再追加事件"""
        if not events:
            return
        repository = self.event_repository
        if repository is None:
            raise RuntimeError(
                "durable events requested but no event repository is attached"
            )
        await repository.append(events)

    @abstractmethod
    async def save(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        """Save task to storage.

        ``events`` 为与本次状态写入同事务提交的事件草稿（v1.6）；内置后端
        覆盖为原子写入，自定义后端使用默认回退（写入成功后再追加事件）。
        """
        pass

    async def save_batch(
            self,
            tasks: List[Task],
            *,
            events: Sequence[EventDraft] = (),
    ) -> List[str]:
        """批量保存任务，返回**实际新增**的 task_id 列表。

        默认实现退化为逐条 ``save``；支持事务/pipeline 的后端应覆盖为一次
        往返写入（SQLite 单事务 ``executemany``、Redis ``pipeline``），这是
        提交侧批量接口 ``submit_many`` 的性能基础。

        已存在的 task_id 会被跳过（不覆盖已有任务），因此返回值可能小于
        ``tasks`` 的长度。``events`` 按 ``task_id`` 归属，只为实际写入的
        任务追加。
        """
        grouped: Dict[str, List[EventDraft]] = {}
        for draft in events:
            grouped.setdefault(draft.task_id, []).append(draft)
        saved: List[str] = []
        for task in tasks:
            await self.save(task, events=tuple(grouped.get(task.task_id, ())))
            saved.append(task.task_id)
        return saved

    async def save_if_absent(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """保存新任务；若 ``task_id`` 已存在则跳过并返回 False。

        Returns:
            是否实际写入（True = 新建，False = 已存在）

        默认实现先查存在性再写入（两次往返）；支持原子写入的后端应覆盖：
        SQLite 用 ``INSERT OR IGNORE`` + ``rowcount``，Redis 用单条 Lua。
        默认路径在写入成功后才追加 ``events``，不承诺原子性。
        """
        if await self.exists(task.task_id):
            return False
        await self.save(task, events=events)
        return True

    async def save_if_absent_and_enqueue(
            self,
            task: Task,
            max_size: int,
            *,
            events: Sequence[EventDraft] = (),
    ) -> Optional[bool]:
        """（可选能力）原子创建任务并入队。

        Returns:
            None: 后端不支持合并，调用方应分两步（``save_if_absent`` + 队列 push）
            True/False: 已由后端完成入队 / 队列已满

        支持合并的后端（Redis）用单条 Lua 把「查重 → 容量校验 → 写任务 →
        状态索引 → 入队」压成 1 次往返；SQLite 用单个写事务完成同样步骤，
        提交路径不再有独立的容量查询往返。``events`` 随任务写入一起提交。
        """
        return None

    async def save_batch_if_absent_and_enqueue(
            self,
            tasks: List[Task],
            max_size: int,
            all_or_nothing: bool = True,
            *,
            events: Sequence[EventDraft] = (),
    ) -> Optional[Tuple[List[str], List[bool]]]:
        """原子批量创建并入队，返回新增 ID 与逐项入队结果。

        ``events`` 按 ``task_id`` 归属，只为实际写入成功的任务追加。
        """
        return None

    async def mark_restorable_and_enqueue(
            self,
            task_id: str,
            priority: int,
            delay: float = 0,
            max_size: Optional[int] = None,
    ) -> Optional[bool]:
        """原子更新恢复标记并入队；None 表示后端不支持合并。"""
        return None

    async def save_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """只持久化指定字段。

        默认实现退化为整条记录重写，保证所有后端行为一致；SQLite 等后端可以
        覆盖为单条 ``UPDATE``，避免高频状态变更时反复重写整行。

        Args:
            task: 已更新完字段的任务对象
            fields: 需要落库的字段名
            events: 与本次写入同事务提交的事件草稿

        Returns:
            是否成功写入
        """
        await self.save(task, events=events)
        return True

    @staticmethod
    def _status_value(status) -> str:
        """把状态统一成存储使用的小写值"""
        return status.value if isinstance(status, TaskStatus) else str(status)

    async def claim_start(
            self, task_id: str, node_id: str
    ) -> Optional[bool]:
        """原子认领 PENDING 任务；None 表示后端不支持独立认领。"""
        return None

    async def persist_claimed_start(self, task: Task) -> bool:
        """仅由当前认领者落库 RUNNING，防止任务删除后串写复用 ID。"""
        return await self.save_fields_if_status(
            task,
            ("status", "node_id", "started_at", "queue_wait_ms", "lock_fence"),
            TaskStatus.PENDING,
        )

    async def save_fields_if_status(
            self,
            task: Task,
            fields: Iterable[str],
            expected,
            *,
            events: Sequence[EventDraft] = (),
            expected_fence: Optional[int] = None,
    ) -> bool:
        """乐观锁写入：仅当存储中的状态仍是 ``expected`` 时更新指定字段。

        多个实例/协程可能同时对同一任务做状态转换（signal、超时、取消、完成），
        状态检查与写入必须是一个原子步骤，否则「先查后写」会让双方都通过检查，
        后写的一方静默覆盖先写的一方（丢更新）。

        Args:
            task: 已更新完字段的任务对象（``task.status`` 是转换后的新状态）
            fields: 需要落库的字段名
            expected: 转换前存储中的状态；不一致说明已被其他执行者抢先改写
            events: CAS 成功时与状态写入同事务提交的事件草稿
            expected_fence: 本执行者持有的 fencing token；给出时要求存储中的
                ``lock_fence`` 与之一致（存储为 NULL 视为尚无 fence 信息），
                用于拒绝过期执行者的终态写入

        Returns:
            是否实际写入（False = CAS 失败，调用方必须放弃本次转换）

        默认实现按「读取 → 比较 → 整条写入」执行，仅用于未覆盖该接口的自定义
        后端，本身不具备原子性；内置 memory / sqlite / redis 后端均提供原子实现。
        """
        current = await self.get(task.task_id)
        if current is None or current.status.value != self._status_value(expected):
            return False
        if (
                expected_fence is not None
                and current.lock_fence is not None
                and current.lock_fence != expected_fence
        ):
            return False
        return await self.save_fields(task, fields, events=events)

    @abstractmethod
    async def get(self, task_id: str) -> Optional[Task]:
        """Get task by ID."""
        pass

    async def get_many(self, task_ids: Sequence[str]) -> List[Optional[Task]]:
        """按输入顺序批量读取任务；重复 ID 在各自位置重复，缺失为 None。

        默认逐条回退，兼容未实现批量读取的自定义仓储；内置后端覆盖为
        memory 直接查找、SQLite 分块 ``IN``、Redis ``MGET``。
        """
        if not task_ids:
            return []
        return list(await asyncio.gather(*(self.get(task_id) for task_id in task_ids)))

    #: 批量读取单批上限（低于 SQLite 默认变量上限，控制 Redis MGET 峰值）
    get_many_chunk_size = 500

    @abstractmethod
    async def delete(
            self,
            task_id: str,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        """Delete task from storage.

        ``events`` 仅在任务实际存在并被删除时随删除操作原子提交。
        """
        pass

    @abstractmethod
    async def list_by_status(self, status: TaskStatus, limit: int = 100, offset: int = 0) -> List[Task]:
        """List tasks by status."""
        pass

    async def list_recent(self, limit: int = 100, offset: int = 0) -> List[Task]:
        """按 ``created_at DESC, task_id ASC`` 列出全部状态的任务。"""
        if limit <= 0:
            return []
        matched: List[Task] = []
        for status in TaskStatus:
            matched.extend(await self.list_by_status(status, offset + limit, 0))
        matched.sort(key=recent_task_sort_key)
        return matched[offset:offset + limit]

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Task]:
        """按 ``TaskQuery`` 查询任务（稳定排序，分页）。

        默认实现分页扫描各状态集合后过滤，任何后端都能工作；内置后端均
        覆盖为索引/下推查询。``metadata`` 白名单校验由调用方在入口完成。
        """
        limit = normalize_limit(limit)
        offset = normalize_offset(offset)
        matched = [
            task
            for task in await self._scan_all_tasks()
            if query.matches(task)
        ]
        matched.sort(key=recent_task_sort_key)
        return [task.clone() for task in matched[offset:offset + limit]]

    async def count_tasks(self, query: TaskQuery) -> int:
        """统计匹配 ``TaskQuery`` 的任务总数（忽略分页）。"""
        return sum(
            1 for task in await self._scan_all_tasks() if query.matches(task)
        )

    async def _scan_all_tasks(self) -> List[Task]:
        """默认后端的分页全量扫描；仅调用 ``list_by_status`` 的公开契约。"""
        tasks: List[Task] = []
        for status in TaskStatus:
            scan_offset = 0
            while True:
                batch = await self.list_by_status(
                    status, limit=1000, offset=scan_offset
                )
                tasks.extend(batch)
                if len(batch) < 1000:
                    break
                scan_offset += len(batch)
        return tasks

    async def count_by_status(self, status: TaskStatus) -> int:
        """统计指定状态的任务数量。

        默认实现分页拉取任务实体后计数，任何后端都能工作；内置后端均覆盖为
        计数查询，避免为一次统计把全部任务加载成对象。
        """
        total = 0
        offset = 0
        batch = 1000
        while True:
            tasks = await self.list_by_status(status, limit=batch, offset=offset)
            total += len(tasks)
            if len(tasks) < batch:
                return total
            offset += batch

    async def list_expired_waiting(
            self,
            now: Optional[float] = None,
            limit: int = 1000,
            offset: int = 0,
    ) -> List[Task]:
        """列出等待超时的 ``WAITING`` 任务，按到期时刻升序。

        默认实现按状态分页扫描后过滤，任何后端都能工作；内置后端均覆盖为
        索引查询，只加载到期任务，避免每次扫描解码全部等待任务。
        """
        current = time.time() if now is None else now
        expired: List[Task] = []
        scan_offset = 0
        batch = 1000
        while True:
            tasks = await self.list_by_status(
                TaskStatus.WAITING, limit=batch, offset=scan_offset
            )
            for task in tasks:
                timeout_at = waiting_timeout_at(task)
                if timeout_at is not None and timeout_at <= current:
                    expired.append(task)
            if len(tasks) < batch:
                break
            scan_offset += len(tasks)

        expired.sort(key=lambda task: (waiting_timeout_at(task) or 0.0, task.task_id))
        return expired[offset:offset + limit]

    async def oldest_pending_created_at(self) -> Optional[datetime]:
        """最早 PENDING 任务的创建时间；没有 PENDING 任务时返回 None。

        监控快照用这个值算出「最早任务等待时长」。默认实现分页扫描 PENDING
        任务，任何后端都能工作；内置后端覆盖为最小时间查询，避免为一次快照
        加载全部任务实体。
        """
        oldest: Optional[datetime] = None
        oldest_ts: Optional[float] = None
        offset = 0
        batch = 1000
        while True:
            tasks = await self.list_by_status(
                TaskStatus.PENDING, limit=batch, offset=offset
            )
            for task in tasks:
                if task.created_at is None:
                    continue
                ts = task.created_at.timestamp()
                if oldest_ts is None or ts < oldest_ts:
                    oldest, oldest_ts = task.created_at, ts
            if len(tasks) < batch:
                return oldest
            offset += batch

    @abstractmethod
    async def update_status(self, task_id: str, status: TaskStatus) -> None:
        """Update task status."""
        pass

    async def list_by_parent(
            self, parent_task_id: str, limit: int = 100, offset: int = 0
    ) -> List[Task]:
        """按父任务 ID 列出子任务（按创建时间升序）。

        默认实现分页扫描各状态集合；内置后端均覆盖为索引/字典查询，
        避免为一次父子查询读取全部任务。
        """
        matched: List[Task] = []
        for status in TaskStatus:
            status_offset = 0
            while True:
                tasks = await self.list_by_status(
                    status, limit=1000, offset=status_offset
                )
                matched.extend(
                    task for task in tasks
                    if task.parent_task_id == parent_task_id
                )
                if len(tasks) < 1000:
                    break
                status_offset += len(tasks)

        matched.sort(key=lambda task: task.created_at)
        return matched[offset:offset + limit]

    async def cost_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务成本。

        ``task_ids=None`` 时聚合全部任务；SQLite 后端下推为 SQL 聚合。
        传入 ``session_id`` 时仅统计该会话任务（与 ``task_ids`` 同时给出取交集）。
        币种混用时结果中的 ``currency`` 为 ``MIXED``。
        """
        summary = new_cost_summary()
        if task_ids is not None:
            for task_id in task_ids:
                task = await self.get(task_id)
                if task and (
                    session_id is None or task.session_id == session_id
                ):
                    record_task_cost(summary, task)
            return summary

        for status in TaskStatus:
            offset = 0
            while True:
                tasks = await self.list_by_status(status, limit=1000, offset=offset)
                for task in tasks:
                    if session_id is not None and task.session_id != session_id:
                        continue
                    record_task_cost(summary, task)
                if len(tasks) < 1000:
                    break
                offset += len(tasks)
        return summary

    async def _budget_scope_retired_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        """已清理终态任务归档的作用域用量（默认空；内置后端覆盖持久化）。"""
        return new_cost_summary()

    async def export_budget_scope_retired(
            self,
    ) -> Dict[str, Dict[str, Any]]:
        """导出已清理终态任务的预算作用域归档台账（默认空）。"""
        return {}

    async def import_budget_scope_retired(
            self,
            entries: Mapping[str, Mapping[str, Any]],
    ) -> int:
        """写入预算作用域归档台账；默认忽略，内置后端覆盖持久化。"""
        return 0

    async def save_cost_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            scope_id: str = "",
            events: Sequence[EventDraft] = (),
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """持久化成本字段，并返回同一原子视图内的预算作用域聚合。

        ``scope_id`` 非空时，内置后端保证「写入本次成本」与「按作用域汇总」
        之间不会被同一作用域内其它任务的成本写入穿插（memory 锁 / SQLite
        事务 / Redis 分布式互斥），供预算判定避免并发过度击杀。返回值
        ``(saved, scope_summary)``；``scope_id`` 为空时 summary 为 ``None``。
        默认实现退化为先写后查（非原子，仅供自定义后端兜底）。
        """
        saved = await self.save_fields(task, fields, events=events)
        summary = None
        if scope_id:
            summary = await self.budget_scope_cost_summary(scope_id)
        return saved, summary

    async def budget_scope_cost_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        """聚合预算作用域内的成本与 Token 用量。

        作用域成员为 ``budget_scope_id == scope_id`` 的任务；旧式父任务锚点
        （``task_id == scope_id``，非 ``session:`` / ``chain:`` 保留前缀）也计入。
        已被清理的终态成员成本从后端归档台账中并入，避免清理后预算被绕过。
        """
        summary = new_cost_summary()
        if not scope_id:
            return summary
        merge_cost_summary(
            summary, await self._budget_scope_retired_summary(scope_id)
        )
        for status in TaskStatus:
            offset = 0
            while True:
                tasks = await self.list_by_status(status, limit=1000, offset=offset)
                for task in tasks:
                    if task_matches_budget_scope(task, scope_id):
                        record_task_cost(summary, task)
                if len(tasks) < 1000:
                    break
                offset += len(tasks)
        return summary

    async def evaluation_summary(
            self,
            task_ids: Optional[List[str]] = None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """聚合任务评估结果。

        ``task_ids=None`` 时聚合全部任务；传入 ``session_id`` 时仅统计该会话任务
        （与 ``task_ids`` 同时给出取交集）。多个后端返回同一稳定结构。
        """
        summary = new_evaluation_summary()
        if task_ids is not None:
            for task_id in task_ids:
                task = await self.get(task_id)
                if task and (
                    session_id is None or task.session_id == session_id
                ):
                    record_task_evaluation(summary, task)
            return finalize_evaluation_summary(summary)

        for status in TaskStatus:
            offset = 0
            while True:
                tasks = await self.list_by_status(status, limit=1000, offset=offset)
                for task in tasks:
                    if session_id is not None and task.session_id != session_id:
                        continue
                    record_task_evaluation(summary, task)
                if len(tasks) < 1000:
                    break
                offset += len(tasks)
        return finalize_evaluation_summary(summary)

    async def update_progress(
            self,
            task_id: str,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> bool:
        """Update task progress.

        默认实现基于 get + save，适用于所有后端；需要高频更新的实现可以覆盖为
        单条 UPDATE/SET，避免每次重写整条任务记录。

        Returns:
            True if the task exists and was updated, False otherwise.
        """
        task = await self.get(task_id)
        if not task:
            return False
        task.update_progress(progress, message, step, total_steps)
        await self.save(task)
        return True


    async def update_progress_batch(
            self,
            updates: Dict[str, Tuple],
    ) -> int:
        """批量落库进度。

        默认逐条调用 :meth:`update_progress`；SQLite 可覆盖为单事务批量更新，
        把同一批任务的多次进度写入合并成一次提交。

        Args:
            updates: ``{task_id: (progress, message[, step, total_steps])}``

        Returns:
            成功更新的数量
        """
        updated = 0
        for task_id, values in updates.items():
            values = tuple(values)
            progress, message = values[0], values[1]
            step = values[2] if len(values) > 2 else None
            total_steps = values[3] if len(values) > 3 else None
            if await self.update_progress(
                task_id, progress, message, step, total_steps
            ):
                updated += 1
        return updated


    @abstractmethod
    async def update_status_batch(
            self,
            updates: List[tuple]  # [(task_id, status, **kwargs), ...]
    ) -> int:
        """批量更新任务状态

        Args:
            updates: 更新列表，每个元素为 (task_id, status, kwargs)

        Returns:
            成功更新的数量
        """
        pass

    @abstractmethod
    async def delete_batch(self, task_ids: List[str]) -> int:
        """批量删除任务

        Args:
            task_ids: 任务ID列表

        Returns:
            成功删除的数量
        """
        pass

    async def delete_expired_terminal(
            self,
            max_age_seconds: Optional[int] = None,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> List[str]:
        """删除已过保留期的终态任务，返回被删除的 task_id 列表。

        ``max_age_seconds`` 为 None/0 时按任务自身 ttl（完成时间 + ttl）；
        大于 0 时使用统一保留时长。``statuses`` 缺省为全部终态。
        默认实现按状态分页扫描，所有后端行为一致；支持过期索引的后端
        （Redis）应覆盖为一次范围查询，避免全量读取任务实体。
        """
        now = time.time()
        deleted: List[str] = []
        batch = 1000
        selected = tuple(statuses or _TERMINAL_STATUSES)

        for status in selected:
            offset = 0
            while True:
                tasks = await self.list_by_status(status, limit=batch, offset=offset)
                if not tasks:
                    break

                expired = [
                    task for task in tasks
                    if _is_terminal_expired(task, max_age_seconds, now)
                ]
                if expired:
                    expired_ids = [task.task_id for task in expired]
                    await self.delete_batch(expired_ids)
                    deleted.extend(expired_ids)
                    # 删除后同一偏移位置由后续任务填补，保持 offset 继续扫描
                    continue

                offset += len(tasks)
                if len(tasks) < batch:
                    break

        return deleted

    async def delete_terminal_before(
            self,
            before_timestamp: float,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> List[str]:
        """删除完成/创建时间早于 ``before_timestamp`` 的终态任务。

        默认实现按状态分页扫描；SQLite 可覆盖为范围查询。``statuses``
        缺省为全部终态。
        """
        deleted: List[str] = []
        batch = 1000
        selected = tuple(statuses or _TERMINAL_STATUSES)

        for status in selected:
            offset = 0
            while True:
                tasks = await self.list_by_status(status, limit=batch, offset=offset)
                if not tasks:
                    break
                expired = [
                    task for task in tasks
                    if task.status.is_terminal()
                    and (task.completed_at or task.created_at) is not None
                    and (task.completed_at or task.created_at).timestamp()
                    < before_timestamp
                ]
                if expired:
                    expired_ids = [task.task_id for task in expired]
                    await self.delete_batch(expired_ids)
                    deleted.extend(expired_ids)
                    continue

                offset += len(tasks)
                if len(tasks) < batch:
                    break

        return deleted

    @abstractmethod
    async def exists(self, task_id: str) -> bool:
        """Check if task exists."""
        pass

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
        """原子完成「幂等记录判定 → 建任务 → 入队 → 写记录」。

        ``enqueue=False`` 用于阻塞依赖子任务：只落库（restore_pending=false）
        与幂等记录，不参与队列容量校验、不写队列。

        Returns:
            None: 后端不支持原子幂等提交，调用方应走非原子回退
            :class:`IdempotencySubmitResult`: 结果码 created / duplicate /
                conflict / full。``full`` 表示队列已满且未留下任何记录或任务；
                ``duplicate`` 不重复入队、不重复发事件。

        内置三后端均提供原子实现（Memory 单锁区间 + 回调入队、SQLite 单事务、
        Redis 单条 Lua）。
        """
        return None

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[IdempotencyRecord]:
        """读取幂等记录；不存在或后端不支持时返回 None。"""
        return None

    async def put_idempotency_record(self, record: IdempotencyRecord) -> None:
        """写入/覆盖幂等记录；仅用于不支持原子提交后端的回退路径。"""
        return None

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        """删除已过期（或 ``created_at < before``）的幂等记录，返回删除数。

        默认无操作；内置后端覆盖。存储层不做后台清理，只在写入时惰性覆盖
        过期键，主动清理由调用方通过该接口触发。
        """
        return 0

    async def close(self) -> None:
        """Release underlying resources; no-op for memory implementations."""
        return None


@dataclass
class CheckpointRecord:
    """单个 checkpoint 版本的快照

    ``state`` 为执行器写入的任意可 JSON 序列化字典；``version`` 从 1 开始
    按任务递增，0 保留给「无 checkpoint」。
    """

    task_id: str
    version: int
    state: Dict[str, Any]
    created_at: datetime


class CheckpointRepository(ABC):
    """Repository interface for task checkpoints.

    中间状态独立存储（SQLite ``task_checkpoints`` 表 / Redis hash / Memory
    deque），``tasks.checkpoint_version`` 只作为存在性标记，避免每次 checkpoint
    写入重写整行任务数据。

    ``handles_task_marker`` 为 True 的后端在 :meth:`save` 内**原子**更新
    ``tasks.checkpoint_version``（SQLite 多语句事务 / Redis 脚本）；为 False 时
    由生命周期管理器在保存后单独补写标记（Memory 单 loop 顺序执行）。
    """

    #: save() 是否同时原子维护任务上的 checkpoint_version 标记
    handles_task_marker: bool = False

    async def ensure_ready(self) -> None:
        """确保 checkpoint 存储结构就绪（默认无操作，SQLite 建表）"""
        return None

    @abstractmethod
    async def save(self, task_id: str, version: int, state: Dict[str, Any]) -> None:
        """写入指定版本的 checkpoint（同版本覆盖）"""
        pass

    @abstractmethod
    async def load_latest(self, task_id: str) -> Optional[CheckpointRecord]:
        """读取版本号最大的 checkpoint；不存在返回 None"""
        pass

    @abstractmethod
    async def load(self, task_id: str, version: int) -> Optional[CheckpointRecord]:
        """读取指定版本的 checkpoint；不存在返回 None"""
        pass

    @abstractmethod
    async def list_records(self, task_id: str) -> List[CheckpointRecord]:
        """按版本号升序返回任务的全部 checkpoint 记录"""
        pass

    @abstractmethod
    async def truncate(self, task_id: str, version: int) -> int:
        """删除版本号大于 ``version`` 的 checkpoint，返回删除数量"""
        pass

    @abstractmethod
    async def prune(self, task_id: str, keep: int) -> int:
        """只保留版本号最大的 ``keep`` 个 checkpoint，返回淘汰数量"""
        pass

    @abstractmethod
    async def delete(self, task_id: str) -> None:
        """删除某任务的全部 checkpoint"""
        pass

    async def count(self) -> Optional[int]:
        """统计全部 checkpoint 版本数；后端不支持时返回 None。

        监控快照只把它当作可选的存储规模指标，第三方后端保持默认 None 即可，
        不会因为缺少该能力而报错。
        """
        return None

    async def close(self) -> None:
        """Release underlying resources; no-op by default."""
        return None


class EventRepository(ABC):
    """Repository interface for durable task events (v1.6).

    与 ``TaskRepository`` 分离：任务状态写入通过 ``events=`` 参数在同事务内
    追加事件；本接口负责事件查询、保留清理、消费者位点、重试与死信。

    游标语义：``after_sequence`` 只返回 ``sequence > after_sequence`` 的事件。
    已清理事件不会静默跳过；游标落在清理水位之前时抛
    :class:`~neotask.common.exceptions.EventCursorExpiredError`。
    """

    async def ensure_ready(self) -> None:
        """确保事件存储结构就绪（默认无操作，SQLite 建表）"""
        return None

    @abstractmethod
    async def append(self, drafts: Sequence[EventDraft]) -> List[EventRecord]:
        """原子追加一批事件并分配全局 ``sequence`` / ``event_id``。

        Raises:
            EventStoreFullError: 总量或单任务容量超限
        """
        pass

    @abstractmethod
    async def list_by_task(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """按任务查询事件，结果按 ``sequence`` 升序。"""
        pass

    @abstractmethod
    async def list_after(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """跨任务按全局序号查询事件，结果按 ``sequence`` 升序。"""
        pass

    @abstractmethod
    async def get(self, event_id: str) -> Optional[EventRecord]:
        """按 ``event_id`` 读取事件；不存在返回 None。"""
        pass

    @abstractmethod
    async def latest_sequence(self) -> int:
        """已分配的最大序号；清理不改变该值，空存储返回 0。"""
        pass

    @abstractmethod
    async def oldest_sequence(self) -> int:
        """当前仍保留的最小序号；空存储返回 0。"""
        pass

    @abstractmethod
    async def prune(self) -> int:
        """按保留策略清理事件与过期死信，返回删除的事件数。"""
        pass

    @abstractmethod
    async def purge_task(self, task_id: str) -> int:
        """删除某任务的全部事件，返回删除数量；保留任务本身。"""
        pass

    @abstractmethod
    async def get_offset(self, consumer: str) -> int:
        """读取消费者已提交位点；未提交返回 0。"""
        pass

    @abstractmethod
    async def commit_offset(self, consumer: str, sequence: int) -> None:
        """提交消费者位点（最后一条成功处理的事件序号）。"""
        pass

    @abstractmethod
    async def record_delivery_failure(
            self,
            consumer: str,
            record: EventRecord,
            error: str,
            next_attempt_at: float,
    ) -> int:
        """记录一次投递失败，返回累计失败次数。

        重试记录保留事件快照，事件本体被清理后仍可继续投递或转入死信。
        """
        pass

    @abstractmethod
    async def due_deliveries(
            self,
            consumer: str,
            now: float,
            limit: int,
    ) -> List[EventDelivery]:
        """返回 ``next_attempt_at <= now`` 的重投快照，按到期时间与序号排序。"""
        pass

    @abstractmethod
    async def clear_delivery_failure(self, consumer: str, event_id: str) -> None:
        """清除指定事件的重试记录（投递成功或转入死信后调用）。"""
        pass

    @abstractmethod
    async def move_to_dead_letter(
            self,
            consumer: str,
            record: EventRecord,
            reason: str,
    ) -> None:
        """把事件移入消费者死信；容量满时抛 ``EventStoreFullError``。"""
        pass

    @abstractmethod
    async def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ) -> List[EventDeadLetter]:
        """按创建时间分页查询死信；``consumer`` 为空时跨消费者查询。"""
        pass

    @abstractmethod
    async def count_dead_letters(self, consumer: Optional[str] = None) -> int:
        """统计当前死信总量；``consumer`` 为空时跨消费者统计。"""
        pass

    @abstractmethod
    async def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回重试队列；找到并重放返回 True。"""
        pass

    @abstractmethod
    async def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除死信（指定消费者或全部），返回删除数量。"""
        pass

    async def close(self) -> None:
        """Release underlying resources; no-op by default."""
        return None


class BlackboardStore(ABC):
    """Blackboard 共享上下文端口（v1.14）。

    所有实现均为异步；``scope`` 为可选命名空间（如 ``session:abc`` /
    ``group:g1`` / ``task:123``），``None`` 表示默认全局命名空间。
    外部后端只支持 JSON 可序列化的值。
    """

    #: 是否额外提供同步 set_sync/get_sync/delete_sync/count_sync（Memory 为 True）
    supports_sync = False

    async def ensure_ready(self) -> None:
        """确保存储结构就绪（默认无操作）"""
        return None

    @abstractmethod
    async def set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> bool:
        """写入或覆盖一个键；``ttl`` 为秒，None 表示不过期"""
        pass

    @abstractmethod
    async def get(self, key: str, *, scope: Optional[str] = None) -> Any:
        """读取一个键；不存在或已过期返回 None"""
        pass

    @abstractmethod
    async def delete(self, key: str, *, scope: Optional[str] = None) -> bool:
        """删除一个键，返回是否命中"""
        pass

    @abstractmethod
    async def count(self) -> int:
        """统计未过期键的数量（跨全部 scope）"""
        pass

    async def close(self) -> None:
        """释放连接等资源（默认无操作）"""
        return None


def validate_blackboard_key(key: str) -> str:
    """校验 Blackboard 键：非空字符串"""
    if not isinstance(key, str) or not key:
        raise ValueError("blackboard key must be a non-empty string")
    return key


def normalize_blackboard_scope(scope: Optional[str]) -> str:
    """把可选 scope 归一化为内部存储值；None 表示默认命名空间"""
    if scope is None:
        return ""
    if not isinstance(scope, str) or not scope:
        raise ValueError("blackboard scope must be a non-empty string or None")
    return scope


def validate_blackboard_max_entries(
        max_entries: Optional[int],
) -> Optional[int]:
    """校验 Blackboard 全局条目上限；None 表示不限制"""
    if max_entries is None:
        return None
    if isinstance(max_entries, bool) or not isinstance(max_entries, int):
        raise ValueError("max_entries must be a positive integer or None")
    if max_entries < 1:
        raise ValueError("max_entries must be >= 1")
    return max_entries


class QueueRepository(ABC):
    """Repository interface for task queue."""

    supports_persistent_delayed = False

    @abstractmethod
    async def push(self, task_id: str, priority: int, delay: float = 0) -> None:
        """Push task to queue with priority."""
        pass

    async def push_batch(self, items: List[Tuple[str, int]]) -> int:
        """批量入队，返回成功入队的数量。

        默认实现退化为逐条 ``push``；支持批量写入的后端应覆盖为一次往返
        （SQLite ``executemany``、Redis ``pipeline``）。

        Args:
            items: ``[(task_id, priority), ...]``
        """
        for task_id, priority in items:
            await self.push(task_id, priority)
        return len(items)

    async def push_with_capacity(
            self, task_id: str, priority: int, delay: float, max_size: int
    ) -> Optional[bool]:
        """原子地按容量入队；None 表示后端不支持该能力。"""
        return None

    async def push_batch_with_capacity(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> Optional[List[bool]]:
        """原子地按容量批量入队；None 表示后端不支持该能力。"""
        return None

    async def push_batch_all_or_nothing(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> Optional[bool]:
        """容量不足时不入队任何任务；None 表示后端不支持该能力。"""
        return None

    @abstractmethod
    async def pop(self, count: int = 1) -> List[str]:
        """Pop highest priority tasks from queue."""
        pass

    @abstractmethod
    async def remove(self, task_id: str) -> bool:
        """Remove task from queue."""
        pass

    @abstractmethod
    async def size(self) -> int:
        """Get queue size."""
        pass

    @abstractmethod
    async def peek(self, count: int = 1) -> List[str]:
        """Peek at top tasks without removing."""
        pass

    @abstractmethod
    async def clear(self) -> None:
        """Clear all tasks from queue."""
        pass

    async def delayed_size(self) -> int:
        return 0

    async def promote_delayed(self) -> int:
        return 0

    async def contains(self, task_id: str) -> bool:
        return False

    async def is_delayed(self, task_id: str) -> bool:
        """任务是否位于延迟队列；不支持持久化延迟的后端返回 False。"""
        return False

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        """就地修改队列中任务优先级；任务不在队列则返回 False。"""
        return False

    async def snapshot(self) -> List[Tuple[str, int, float]]:
        """返回队列快照 ``(task_id, priority, remaining_delay)``。

        用于备份/迁移；默认不支持的后端返回空列表。``remaining_delay`` 为
        距离到期的剩余秒数，即时任务为 ``0``。
        """
        return []

    async def count_by_priority(self) -> Dict[Any, int]:
        """统计各优先级的排队任务数；不支持的后端返回空字典。

        键为用户优先级整数；系统保留带（v1.9，负值）聚合为 ``"system"``。
        监控快照用它展示队列深度分布。只统计优先级队列，延迟队列有独立的
        ``size``，避免把「还没到执行时间」的任务混进深度指标。
        """
        return {}

    async def close(self) -> None:
        """Release underlying resources; no-op for memory implementations."""
        return None
