"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: context.py
@Description: 执行上下文 - 任务执行的上下文信息
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import uuid
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, Optional

if TYPE_CHECKING:
    from neotask.models.task import Task


@dataclass
class TaskContext:
    """任务执行上下文

    包含任务执行过程中的上下文信息，支持链路追踪。
    """

    task_id: str
    trace_id: str
    span_id: str
    parent_span_id: Optional[str] = None
    created_at: datetime = field(default_factory=datetime.now)
    metadata: Dict[str, Any] = field(default_factory=dict)
    parent_task_id: Optional[str] = None
    task_type: str = ""
    group: Optional[str] = None
    retry_count: int = 0

    @classmethod
    def from_task(cls, task: "Task") -> "TaskContext":
        """从任务实体生成只读执行上下文快照。"""
        created_at = getattr(task, "created_at", None)
        if not isinstance(created_at, datetime):
            created_at = datetime.now()
        metadata = getattr(task, "metadata", None)
        try:
            retry_count = int(getattr(task, "retry_count", 0) or 0)
        except (TypeError, ValueError):
            retry_count = 0
        return cls(
            task_id=str(getattr(task, "task_id", "")),
            trace_id=str(uuid.uuid4()),
            span_id=str(uuid.uuid4()),
            created_at=created_at,
            metadata=dict(metadata) if isinstance(metadata, dict) else {},
            parent_task_id=getattr(task, "parent_task_id", None),
            task_type=str(getattr(task, "task_type", "") or ""),
            group=getattr(task, "group", None),
            retry_count=retry_count,
        )

    @classmethod
    def create(cls, task_id: str, parent_context: Optional["TaskContext"] = None) -> "TaskContext":
        """创建新的任务上下文"""
        trace_id = parent_context.trace_id if parent_context else str(uuid.uuid4())
        parent_span_id = parent_context.span_id if parent_context else None

        return cls(
            task_id=task_id,
            trace_id=trace_id,
            span_id=str(uuid.uuid4()),
            parent_span_id=parent_span_id,
        )

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典"""
        return {
            "task_id": self.task_id,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "created_at": self.created_at.isoformat(),
            "metadata": self.metadata,
            "parent_task_id": self.parent_task_id,
            "task_type": self.task_type,
            "group": self.group,
            "retry_count": self.retry_count,
        }

    def with_metadata(self, key: str, value: Any) -> "TaskContext":
        """添加元数据"""
        self.metadata[key] = value
        return self


# ContextVar for propagating context across async boundaries
_current_context: ContextVar[Optional[TaskContext]] = ContextVar(
    "current_task_context", default=None
)


def get_current_context() -> Optional[TaskContext]:
    """获取当前任务上下文。"""
    return _current_context.get()


def current_task() -> Optional[TaskContext]:
    """获取正在执行的任务上下文。

    async / thread 执行器可见；``ProcessExecutor`` 的 ContextVar 不跨进程，
    进程内返回 ``None``，需要时请把 task_id/metadata 显式放入任务数据。
    """
    return _current_context.get()


def set_current_context(context: TaskContext) -> Token:
    """设置当前任务上下文（内部 API）。"""
    return _current_context.set(context)


def reset_current_context(token: Token) -> None:
    """恢复绑定前的任务上下文（内部 API）。"""
    _current_context.reset(token)
