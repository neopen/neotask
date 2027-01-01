"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: task.py
@Description: 数据模型
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 18:23
"""

import copy
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

from neotask.common.exceptions import InvalidPriorityError


class TaskStatus(str, Enum):
    """Task status enumeration.

    成员名大写、值小写；``str`` 混入后 ``str(status)`` 显式走字符串实现，
    保证 Python 3.8–3.12 下日志、JSON 与存储值统一输出小写。
    """
    PENDING = "pending"
    RUNNING = "running"
    WAITING = "waiting"
    PAUSED = "paused"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SCHEDULED = "scheduled"

    __str__ = str.__str__

    def is_terminal(self) -> bool:
        """Check if status is terminal (no further changes)."""
        return self in (TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.CANCELLED)

    @classmethod
    def from_value(cls, value: Any) -> "TaskStatus":
        """按小写值或成员名还原状态；未知/缺失回退到 ``PENDING``。

        ``PAUSED`` 属于 NeoTask 2.0 状态，1.x 明确拒绝读取而不是回退为 ``PENDING``。
        """
        if isinstance(value, cls):
            return value
        text = str(value or "").strip()
        if not text:
            return cls.PENDING
        if text.upper() == "PAUSED":
            raise ValueError("PAUSED requires NeoTask 2.0; NeoTask 1.x cannot read paused tasks")
        try:
            return cls(text.lower())
        except ValueError:
            pass
        try:
            return cls[text.upper()]
        except KeyError:
            return cls.PENDING


class TaskPriority(Enum):
    """Task priority enumeration."""
    CRITICAL = 0
    HIGH = 1
    NORMAL = 2
    LOW = 3

    @classmethod
    def from_value(cls, value: int) -> "TaskPriority":
        """宽松还原（内部兼容）：未知值回退 ``NORMAL``。

        公开入口必须使用 :meth:`coerce`，系统保留带不会被静默接受。
        """
        for priority in cls:
            if priority.value == value:
                return priority
        return cls.NORMAL

    @classmethod
    def coerce(cls, value: Any) -> "TaskPriority":
        """严格转换公开优先级：只接受枚举或 ``0..3`` 的整数。"""
        if isinstance(value, cls):
            return value
        if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value not in (0, 1, 2, 3)
        ):
            raise InvalidPriorityError(value)
        return cls(value)


def _elapsed_ms(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    """计算两个时间点之间的毫秒数；缺失或时区不可比时返回 None"""
    if start is None or end is None:
        return None
    try:
        return max(0.0, (end - start).total_seconds() * 1000.0)
    except TypeError:
        # 一个带时区、一个不带时区，无法直接相减
        return None


def _parse_json_field(value: Any, expected_type: type):
    """解析对象/数组字段：storage 可能给已解析值或 JSON 文本"""
    if value is None or value == "":
        return None
    if isinstance(value, expected_type):
        return value
    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return None
    return parsed if isinstance(parsed, expected_type) else None


@dataclass
class Task:
    """Task entity representing a unit of work."""

    task_id: str
    data: Dict[str, Any]
    status: TaskStatus = TaskStatus.PENDING
    priority: TaskPriority = TaskPriority.NORMAL
    progress: float = 0.0  # 任务进度 (0.0 - 1.0)
    progress_message: str = ""  # 进度消息
    #: 可选阶段进度（从 1 开始）；None 表示未上报阶段
    progress_step: Optional[int] = None
    progress_total_steps: Optional[int] = None
    node_id: str = ""
    retry_count: int = 0
    ttl: int = 3600  # 结果保留期（秒，终态后按完成时间计算）
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    #: 业务级失败原因（如 ``qa_failed``）。状态仍是 ``FAILED``，
    #: 仅用于与系统异常区分，不引入新状态。
    failure_reason: Optional[str] = None
    #: 业务分组，仅用于本进程的分组并发/速率限制；None 表示不分组
    group: Optional[str] = None
    #: v1.7 业务类型（可索引）
    task_type: str = ""
    #: v1.7 批次 ID（可索引）
    batch_id: str = ""
    #: v1.14 会话 ID（可索引）；空串表示未归属会话
    session_id: str = ""
    #: v1.14 P2 智能体身份（可索引）；空串表示未归属智能体
    agent_id: str = ""
    agent_version: str = ""
    #: v1.7 业务标签（语义为集合，顺序不参与查询）
    tags: List[str] = field(default_factory=list)
    #: v1.7 任意 JSON 元数据；只有白名单键承诺索引查询
    metadata: Dict[str, Any] = field(default_factory=dict)
    #: v1.7 单任务重试次数覆盖；None 继承全局配置
    max_retries: Optional[int] = None
    #: v1.7 单任务重试间隔覆盖（秒）；None 继承全局配置
    retry_delay: Optional[float] = None
    #: v1.11 重试退避方式：空串等价 linear；可选 fixed / exponential
    retry_backoff: str = ""
    #: v1.11 指数退避上限（秒）；None 表示不封顶
    retry_max_delay: Optional[float] = None
    #: v1.7 结构化错误；仅终态失败任务有值
    error_info: Optional[Dict[str, Any]] = None
    #: checkpoint 版本号，0 表示没有 checkpoint
    checkpoint_version: int = 0
    #: 父任务 ID；``parent_trigger="success"`` 时作为依赖父
    parent_task_id: Optional[str] = None
    #: v1.11 父触发方式：none = 仅关联；success = 父成功后才释放执行
    parent_trigger: str = "none"
    #: 可聚合的成本金额（多币种时按明细中的 currency 解读）
    estimated_cost: float = 0.0
    #: 成本明细 ``{tokens_in, tokens_out, api_calls, currency}``，落库为 JSON 文本
    cost_tracking: Dict[str, Any] = field(default_factory=dict)
    #: v1.14 评估结果 ``{score, labels, evaluator}``；None 表示未评估
    evaluation: Optional[Dict[str, Any]] = None
    #: v1.13 预算护栏：成本上限（严格大于触发）；None 表示不限
    max_cost: Optional[float] = None
    #: v1.13 预算护栏：累计 token 上限（tokens_in + tokens_out 严格大于触发）
    max_tokens: Optional[int] = None
    #: v1.14 P2 预算作用域：同域任务汇总成本/Token 受域上限约束；空串表示未加入
    budget_scope_id: str = ""
    budget_scope_max_cost: Optional[float] = None
    budget_scope_max_tokens: Optional[int] = None
    #: 排队等待时长（毫秒）= started_at - created_at
    queue_wait_ms: Optional[float] = None
    #: 执行时长（毫秒）= completed_at - started_at
    duration_ms: Optional[float] = None
    #: 是否允许重启恢复；仅显式创建但未入队的任务为 False
    restore_pending: bool = True
    #: v1.8 执行锁的 fencing token；None 表示该次执行未使用 fencing（旧数据同）
    lock_fence: Optional[int] = None
    #: v1.8 执行器透传选项（不透明 JSON）；核心不解释，执行时原样交给执行器
    executor_options: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for storage - 修复 None 值问题"""
        return {
            "task_id": self.task_id,
            "data": json.dumps(self.data) if self.data is not None else "{}",
            "status": self.status.value,
            "priority": self.priority.value,
            "progress": self.progress,
            "progress_message": self.progress_message or "",
            "progress_step": self.progress_step,
            "progress_total_steps": self.progress_total_steps,
            "node_id": self.node_id or "",
            "retry_count": self.retry_count,
            "ttl": self.ttl,
            "created_at": self.created_at.isoformat() if self.created_at else datetime.now(timezone.utc).isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else "",
            "completed_at": self.completed_at.isoformat() if self.completed_at else "",
            "result": json.dumps(self.result) if self.result is not None else "",
            "error": self.error or "",
            "failure_reason": self.failure_reason or "",
            "task_group": self.group or "",
            "task_type": self.task_type or "",
            "batch_id": self.batch_id or "",
            "session_id": self.session_id or "",
            "agent_id": self.agent_id or "",
            "agent_version": self.agent_version or "",
            "tags": list(self.tags or []),
            "metadata": dict(self.metadata or {}),
            "max_retries": self.max_retries,
            "retry_delay": self.retry_delay,
            "retry_backoff": self.retry_backoff or "",
            "retry_max_delay": self.retry_max_delay,
            "error_info": dict(self.error_info) if self.error_info else None,
            "checkpoint_version": self.checkpoint_version,
            "parent_task_id": self.parent_task_id or "",
            "parent_trigger": self.parent_trigger or "none",
            "estimated_cost": self.estimated_cost,
            "cost_tracking": json.dumps(self.cost_tracking) if self.cost_tracking else "",
            "evaluation": dict(self.evaluation) if self.evaluation else None,
            "max_cost": self.max_cost,
            "max_tokens": self.max_tokens,
            "budget_scope_id": self.budget_scope_id or "",
            "budget_scope_max_cost": self.budget_scope_max_cost,
            "budget_scope_max_tokens": self.budget_scope_max_tokens,
            "queue_wait_ms": self.queue_wait_ms,
            "duration_ms": self.duration_ms,
            "restore_pending": self.restore_pending,
            "lock_fence": self.lock_fence,
            "executor_options": (
                dict(self.executor_options) if self.executor_options else None
            ),
        }

    def update_progress(
            self,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> None:
        """更新任务进度；step/total_steps 未提供时保留原阶段信息。"""
        self.progress = min(1.0, max(0.0, progress))
        if message:
            self.progress_message = message
        if step is not None:
            self.progress_step = step
        if total_steps is not None:
            self.progress_total_steps = total_steps

    def clone(self) -> "Task":
        """返回状态一致的独立副本，供仓储隔离调用方与内部数据。

        只深拷贝容器字段；时间戳、枚举、字符串等不可变字段直接共享。
        ``copy.deepcopy`` 对 ``datetime`` 走 reduce 协议，单次约 9us，
        而内存后端每个任务要拷贝 3 次，这是高并发下的主要单任务开销。
        """
        clone = copy.copy(self)
        clone.data = copy.deepcopy(self.data)
        if self.result is not None:
            clone.result = copy.deepcopy(self.result)
        clone.cost_tracking = copy.deepcopy(self.cost_tracking)
        clone.evaluation = (
            copy.deepcopy(self.evaluation) if self.evaluation else None
        )
        clone.tags = list(self.tags or [])
        clone.metadata = copy.deepcopy(self.metadata or {})
        clone.error_info = (
            copy.deepcopy(self.error_info) if self.error_info else None
        )
        clone.executor_options = (
            copy.deepcopy(self.executor_options) if self.executor_options else None
        )
        return clone

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Task":
        """Create task from dictionary."""
        def parse_datetime(value: Optional[str]) -> Optional[datetime]:
            if not value:
                return None
            try:
                return datetime.fromisoformat(value)
            except (ValueError, TypeError):
                return None

        def parse_json(value: Optional[str]) -> Any:
            if not value:
                return None
            try:
                return json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return None

        def parse_optional_float(value: Any) -> Optional[float]:
            if value is None:
                return None
            try:
                return float(value)
            except (TypeError, ValueError):
                return None

        def parse_optional_int(value: Any) -> Optional[int]:
            if value is None:
                return None
            try:
                return int(value)
            except (TypeError, ValueError):
                return None

        return cls(
            task_id=data.get("task_id", ""),
            data=parse_json(data.get("data")) or {},
            status=TaskStatus.from_value(data.get("status", "pending")),
            priority=TaskPriority(int(data.get("priority", 2))),
            progress=float(data.get("progress") or 0.0),
            progress_message=data.get("progress_message") or "",
            progress_step=(
                int(data["progress_step"])
                if data.get("progress_step") is not None else None
            ),
            progress_total_steps=(
                int(data["progress_total_steps"])
                if data.get("progress_total_steps") is not None else None
            ),
            node_id=data.get("node_id", ""),
            retry_count=int(data.get("retry_count", 0)),
            ttl=int(data.get("ttl", 3600)),
            created_at=parse_datetime(data.get("created_at")) or datetime.now(timezone.utc),
            started_at=parse_datetime(data.get("started_at")),
            completed_at=parse_datetime(data.get("completed_at")),
            result=parse_json(data.get("result")),
            error=data.get("error"),
            failure_reason=data.get("failure_reason") or None,
            group=data.get("task_group") or None,
            task_type=data.get("task_type") or "",
            batch_id=data.get("batch_id") or "",
            session_id=data.get("session_id") or "",
            agent_id=data.get("agent_id") or "",
            agent_version=data.get("agent_version") or "",
            tags=_parse_json_field(data.get("tags"), list) or [],
            metadata=_parse_json_field(data.get("metadata"), dict) or {},
            max_retries=(
                int(data["max_retries"])
                if data.get("max_retries") is not None else None
            ),
            retry_delay=(
                float(data["retry_delay"])
                if data.get("retry_delay") is not None else None
            ),
            retry_backoff=data.get("retry_backoff") or "",
            retry_max_delay=(
                float(data["retry_max_delay"])
                if data.get("retry_max_delay") is not None else None
            ),
            error_info=_parse_json_field(data.get("error_info"), dict),
            checkpoint_version=int(data.get("checkpoint_version") or 0),
            parent_task_id=data.get("parent_task_id") or None,
            parent_trigger=data.get("parent_trigger") or "none",
            estimated_cost=float(data.get("estimated_cost") or 0.0),
            cost_tracking=parse_json(data.get("cost_tracking")) or {},
            evaluation=_parse_json_field(data.get("evaluation"), dict),
            max_cost=parse_optional_float(data.get("max_cost")),
            max_tokens=parse_optional_int(data.get("max_tokens")),
            budget_scope_id=data.get("budget_scope_id") or "",
            budget_scope_max_cost=parse_optional_float(
                data.get("budget_scope_max_cost")
            ),
            budget_scope_max_tokens=parse_optional_int(
                data.get("budget_scope_max_tokens")
            ),
            queue_wait_ms=(
                float(data["queue_wait_ms"])
                if data.get("queue_wait_ms") is not None else None
            ),
            duration_ms=(
                float(data["duration_ms"])
                if data.get("duration_ms") is not None else None
            ),
            restore_pending=bool(data.get("restore_pending", True)),
            lock_fence=(
                int(data["lock_fence"])
                if data.get("lock_fence") is not None else None
            ),
            executor_options=_parse_json_field(data.get("executor_options"), dict),
        )

    def start(self, node_id: str) -> None:
        """Mark task as started."""
        self.status = TaskStatus.RUNNING
        self.node_id = node_id
        self.started_at = datetime.now(timezone.utc)
        self.queue_wait_ms = _elapsed_ms(self.created_at, self.started_at)

    def complete(self, result: Dict[str, Any]) -> None:
        """Mark task as completed successfully."""
        self.status = TaskStatus.SUCCESS
        self.result = result
        self.completed_at = datetime.now(timezone.utc)
        self.duration_ms = _elapsed_ms(self.started_at, self.completed_at)

    def fail(self, error: str, failure_reason: Optional[str] = None) -> None:
        """Mark task as failed.

        Args:
            error: 失败信息（系统异常文本或业务原因描述）
            failure_reason: 业务级失败原因；系统异常时保持 ``None``
        """
        self.status = TaskStatus.FAILED
        self.error = error
        self.failure_reason = failure_reason
        self.completed_at = datetime.now(timezone.utc)
        self.duration_ms = _elapsed_ms(self.started_at, self.completed_at)

    def pause(self) -> None:
        """Mark the task as paused while preserving data and checkpoint."""
        self.status = TaskStatus.PAUSED
        self.node_id = ""
        self.started_at = None
        self.queue_wait_ms = None

    def resume_from_pause(self) -> None:
        """Move a paused task back to PENDING for re-execution."""
        self.status = TaskStatus.PENDING
        self.started_at = None
        self.completed_at = None
        self.node_id = ""
        self.queue_wait_ms = None
        self.duration_ms = None
        self.error = None
        self.error_info = None
        self.failure_reason = None
        self.restore_pending = False

    def cancel(self) -> None:
        """Mark task as cancelled."""
        self.status = TaskStatus.CANCELLED
        self.completed_at = datetime.now(timezone.utc)
        self.duration_ms = _elapsed_ms(self.started_at, self.completed_at)

    def reset_for_retry(self) -> None:
        """Reset a terminal task back to PENDING for manual retry.

        手动重试面对的是已经结束（failed / cancelled）的任务，必须把状态恢复
        成 PENDING，否则 Worker 出队时会因状态不是 PENDING 而直接跳过。
        ``retry_count`` 保持不变，避免手动重试无限延长自动重试预算。
        """
        self.status = TaskStatus.PENDING
        self.started_at = None
        self.completed_at = None
        self.result = None
        self.error = None
        self.error_info = None
        self.failure_reason = None
        self.node_id = ""
        self.progress = 0.0
        self.progress_message = ""
        self.progress_step = None
        self.progress_total_steps = None
        self.queue_wait_ms = None
        self.duration_ms = None
        self.restore_pending = False

    def is_terminal(self) -> bool:
        """Check if task is in terminal state."""
        return self.status.is_terminal()

    def is_retriable(self) -> bool:
        """Check if task can be retried."""
        return self.status == TaskStatus.FAILED and self.retry_count < 3


@dataclass
class BatchSubmitResult:
    """批量提交结果（``partial_on_error=True`` 时返回）

    - ``succeeded``：实际创建并成功入队的 task_id 列表
    - ``failed``：失败条目，每项包含 ``index``（批内下标）、``data`` 与 ``error``

    为兼容按列表使用的调用方，实例本身可迭代、可 ``len()``、可按下标访问，
    行为等价于 ``succeeded`` 列表。
    """

    succeeded: List[str] = field(default_factory=list)
    failed: List[Dict[str, Any]] = field(default_factory=list)

    def __iter__(self):
        return iter(self.succeeded)

    def __len__(self) -> int:
        return len(self.succeeded)

    def __getitem__(self, index):
        return self.succeeded[index]

    def __bool__(self) -> bool:
        return bool(self.succeeded)


class TaskStats:
    """Task statistics container."""

    def __init__(
        self,
        total: int = 0,
        pending: int = 0,
        running: int = 0,
        waiting: int = 0,
        paused: int = 0,
        completed: int = 0,
        failed: int = 0,
        cancelled: int = 0,
    ):
        self.total = total
        self.pending = pending
        self.running = running
        self.waiting = waiting
        self.paused = paused
        self.completed = completed
        self.failed = failed
        self.cancelled = cancelled

    @property
    def success_rate(self) -> float:
        """Calculate success rate."""
        total_completed = self.completed + self.failed
        if total_completed == 0:
            return 1.0
        return self.completed / total_completed
