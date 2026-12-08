"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: event.py
@Description: 持久化事件模型（v1.6 可靠事件）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import copy
import time
from dataclasses import dataclass, field
from typing import Any, Dict

from neotask.common.constants import EventType

#: 生命周期事件类；参与状态事务与终态保留策略
EVENT_CLASS_LIFECYCLE = "lifecycle"
#: 进度事件类；仅 persist_progress 开启时写入，独立保留策略
EVENT_CLASS_PROGRESS = "progress"


def event_class_for(event_type: str) -> str:
    """按事件名派生事件类。

    只有 ``task.progress`` 属于进度事件，其余（含未来新增的生命周期事件）
    默认按生命周期处理，避免新增事件名时漏配保留策略。
    """
    return EVENT_CLASS_PROGRESS if event_type == EventType.PROGRESS else EVENT_CLASS_LIFECYCLE


def event_id_for(sequence: int) -> str:
    """由全局序号生成稳定的事件 ID；序号从 1 开始。"""
    if sequence < 1:
        raise ValueError("event sequence must be >= 1")
    return f"evt_{sequence}"


@dataclass(frozen=True)
class EventDraft:
    """调用方构造、仓储在原子写入时分配 sequence/event_id 的事件草稿。"""

    event_type: str
    task_id: str
    data: Any = None
    timestamp: float = field(default_factory=time.time)
    node_id: str = ""
    schema_version: int = 1

    def __post_init__(self) -> None:
        if not isinstance(self.event_type, str) or not self.event_type:
            raise ValueError("event_type must be a non-empty string")
        if not isinstance(self.task_id, str) or not self.task_id:
            raise ValueError("task_id must be a non-empty string")
        if int(self.schema_version) < 1:
            raise ValueError("schema_version must be >= 1")

    def to_record(self, sequence: int) -> "EventRecord":
        """分配序号并生成持久化记录；数据深拷贝由仓储负责。"""
        return EventRecord(
            event_id=event_id_for(sequence),
            sequence=sequence,
            event_type=self.event_type,
            task_id=self.task_id,
            timestamp=self.timestamp,
            node_id=self.node_id,
            schema_version=self.schema_version,
            data=self.data,
        )


@dataclass(frozen=True)
class EventRecord:
    """持久化事件，查询与投递的统一返回类型。"""

    event_id: str
    sequence: int
    event_type: str
    task_id: str
    timestamp: float
    node_id: str = ""
    schema_version: int = 1
    data: Any = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id:
            raise ValueError("event_id must be a non-empty string")
        if self.sequence < 1:
            raise ValueError("sequence must be >= 1")
        if not isinstance(self.event_type, str) or not self.event_type:
            raise ValueError("event_type must be a non-empty string")
        if not isinstance(self.task_id, str) or not self.task_id:
            raise ValueError("task_id must be a non-empty string")
        if int(self.schema_version) < 1:
            raise ValueError("schema_version must be >= 1")

    @property
    def event_class(self) -> str:
        """由 event_type 派生，避免持久化值与会话值不一致。"""
        return event_class_for(self.event_type)

    def clone(self) -> "EventRecord":
        """返回数据深拷贝，避免调用方修改仓储内部对象。"""
        return EventRecord(
            event_id=self.event_id,
            sequence=self.sequence,
            event_type=self.event_type,
            task_id=self.task_id,
            timestamp=self.timestamp,
            node_id=self.node_id,
            schema_version=self.schema_version,
            data=copy.deepcopy(self.data),
        )

    def to_dict(self) -> Dict[str, Any]:
        """转为持久化 JSON 字典；``event_class`` 为派生字段。"""
        return {
            "event_id": self.event_id,
            "sequence": self.sequence,
            "event_type": self.event_type,
            "task_id": self.task_id,
            "timestamp": self.timestamp,
            "node_id": self.node_id,
            "schema_version": self.schema_version,
            "data": self.data,
            "event_class": self.event_class,
        }

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "EventRecord":
        """从持久化字典还原；``event_class`` 忽略并按 event_type 重新派生。"""
        if not isinstance(payload, dict):
            raise ValueError("event record payload must be a mapping")
        try:
            return cls(
                event_id=payload["event_id"],
                sequence=int(payload["sequence"]),
                event_type=payload["event_type"],
                task_id=payload["task_id"],
                timestamp=float(payload["timestamp"]),
                node_id=payload.get("node_id", ""),
                schema_version=int(payload.get("schema_version", 1)),
                data=payload.get("data"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Invalid event record payload: {payload!r}") from exc


@dataclass(frozen=True)
class EventDelivery:
    """一次到期重投的完整快照；投递器据此执行退避与死信判定。"""

    record: EventRecord
    attempts: int
    last_error: str
    next_attempt_at: float

    def __post_init__(self) -> None:
        if self.attempts < 0:
            raise ValueError("attempts must be >= 0")
        if self.next_attempt_at < 0:
            raise ValueError("next_attempt_at must be >= 0")


@dataclass(frozen=True)
class EventDeadLetter:
    """单个消费者的事件死信；保留事件快照，清理事件本体后仍可重放。"""

    consumer: str
    event_id: str
    sequence: int
    attempts: int
    reason: str
    created_at: float
    record: EventRecord

    def __post_init__(self) -> None:
        if not isinstance(self.consumer, str) or not self.consumer:
            raise ValueError("consumer must be a non-empty string")
        if self.attempts < 0:
            raise ValueError("attempts must be >= 0")
        if self.created_at < 0:
            raise ValueError("created_at must be >= 0")

    def clone(self) -> "EventDeadLetter":
        """返回记录深拷贝，避免调用方修改仓储内部快照。"""
        return EventDeadLetter(
            consumer=self.consumer,
            event_id=self.event_id,
            sequence=self.sequence,
            attempts=self.attempts,
            reason=self.reason,
            created_at=self.created_at,
            record=self.record.clone(),
        )
