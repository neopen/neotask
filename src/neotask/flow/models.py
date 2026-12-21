"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: models.py
@Description: v2.0 执行面接入端口 DTO（契约第 12 节冻结形态）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Mapping


class DeliveryState:
    """出站 Delivery State 取值（契约 §12.3）。"""

    PENDING = "pending"
    INFLIGHT = "inflight"
    ACKED = "acked"
    DEAD = "dead"


@dataclass(frozen=True)
class SourceMessage:
    """入站适配器交付的单条原始消息。"""

    delivery_id: str
    body: str | bytes
    redelivered: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.delivery_id, str) or not self.delivery_id:
            raise ValueError("delivery_id must be a non-empty string")
        if not isinstance(self.body, (str, bytes)):
            raise TypeError("body must be str or bytes")


@dataclass(frozen=True)
class InboundDeadLetter:
    """入站/控制死信记录（由适配器持久化与管理）。"""

    dead_letter_id: str
    message_id: str
    error_code: str
    detail: str = ""
    redelivered_count: int = 0
    created_at: float = field(default_factory=time.time)
    body: str | bytes | None = None


@dataclass(frozen=True)
class OutboundEvent:
    """2.0 上报事件信封（契约 §8.1 + §12.3）。"""

    event_id: str
    sequence: int
    event_type: str
    task_id: str
    data: Any = None
    timestamp: float = field(default_factory=time.time)
    node_id: str = ""
    schema_version: int = 1
    execution_id: str | None = None
    sandbox_id: str | None = None
    workspace_id: str | None = None
    assignment_id: str | None = None
    assignment_generation: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id:
            raise ValueError("event_id must be a non-empty string")
        if isinstance(self.sequence, bool) or not isinstance(self.sequence, int) or self.sequence < 1:
            raise ValueError("sequence must be an integer >= 1")
        if not isinstance(self.event_type, str) or not self.event_type:
            raise ValueError("event_type must be a non-empty string")
        if not isinstance(self.task_id, str):
            raise TypeError("task_id must be a string")
        if int(self.schema_version) < 1:
            raise ValueError("schema_version must be >= 1")

    def to_envelope(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "event_id": self.event_id,
            "sequence": self.sequence,
            "event_type": self.event_type,
            "task_id": self.task_id,
            "execution_id": self.execution_id,
            "sandbox_id": self.sandbox_id,
            "workspace_id": self.workspace_id,
            "data": self.data,
            "timestamp": self.timestamp,
            "node_id": self.node_id,
            "schema_version": self.schema_version,
        }
        if self.assignment_id is not None:
            payload["assignment_id"] = self.assignment_id
        if self.assignment_generation is not None:
            payload["assignment_generation"] = self.assignment_generation
        return payload


@dataclass(frozen=True)
class PublishResult:
    """出站批次结果；输入批次每个 event_id 必须恰好出现在一个集合中。"""

    acked_event_ids: tuple[str, ...] = ()
    retryable: Mapping[str, str] = field(default_factory=dict)
    permanent: Mapping[str, str] = field(default_factory=dict)

    def outcome_for(self, event_id: str) -> str | None:
        if event_id in self.acked_event_ids:
            return "acked"
        if event_id in self.retryable:
            return "retryable"
        if event_id in self.permanent:
            return "permanent"
        return None


@dataclass
class DeliveryRecord:
    """按 ``(target_id, event_id)`` 记录的外部投递状态（设计文档 5.3）。"""

    target_id: str
    event_id: str
    task_id: str
    sequence: int
    state: str = DeliveryState.PENDING
    attempt: int = 0
    next_retry_at: float | None = None
    lease_owner: str | None = None
    lease_expires_at: float | None = None
    last_error: dict[str, Any] | None = None
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    acked_at: float | None = None


_REGISTRATION_STATUSES = ("active", "draining", "stopped", "failed")


@dataclass(frozen=True)
class RegistrationPayload:
    """实例注册/心跳载荷（契约 §12.4 冻结形态）。"""

    instance_id: str
    version: str
    status: str = "active"
    started_at: float = field(default_factory=time.time)
    heartbeat_at: float = field(default_factory=time.time)
    schema_version: int = 1
    capabilities: Mapping[str, Any] = field(default_factory=dict)
    resources: Mapping[str, Any] | None = None
    labels: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.instance_id, str) or not self.instance_id:
            raise ValueError("instance_id must be a non-empty string")
        if not isinstance(self.version, str) or not self.version:
            raise ValueError("version must be a non-empty string")
        if self.status not in _REGISTRATION_STATUSES:
            raise ValueError(
                f"status must be one of: {', '.join(_REGISTRATION_STATUSES)}"
            )
        if int(self.schema_version) < 1:
            raise ValueError("schema_version must be >= 1")

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "instance_id": self.instance_id,
            "schema_version": self.schema_version,
            "version": self.version,
            "started_at": self.started_at,
            "heartbeat_at": self.heartbeat_at,
            "status": self.status,
            "capabilities": dict(self.capabilities),
        }
        if self.resources is not None:
            payload["resources"] = dict(self.resources)
        payload["labels"] = dict(self.labels)
        return payload
