"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: ports.py
@Description: v2.0 执行面接入端口协议（TaskSource / EventSink / EventSource / InstanceRegistry）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from typing import Any, Mapping, Protocol, Sequence, runtime_checkable

from neotask.flow.models import (
    InboundDeadLetter,
    OutboundEvent,
    PublishResult,
    RegistrationPayload,
    SourceMessage,
)


@runtime_checkable
class TaskSource(Protocol):
    """入站任务/控制消息传输适配器（Redis Stream / MQ / pull）。"""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def receive(
        self, *, max_messages: int, block_seconds: float
    ) -> Sequence[SourceMessage]: ...

    async def ack(self, message: SourceMessage) -> None: ...

    async def retry(
        self, message: SourceMessage, *, delay_seconds: float = 0.0
    ) -> None: ...

    async def dead_letter(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None: ...

    async def list_dead_letters(
        self, *, limit: int = 100, cursor: str | None = None
    ) -> Sequence[InboundDeadLetter]: ...

    async def replay_dead_letter(self, dead_letter_id: str) -> bool: ...


@runtime_checkable
class EventSink(Protocol):
    """出站事件传输适配器（HTTPS webhook / MQ）。"""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def publish(
        self, events: Sequence[OutboundEvent], *, target_id: str
    ) -> PublishResult: ...


@runtime_checkable
class EventSource(Protocol):
    """可合并的事件来源（核心 EventStore 适配器 / D5 沙箱独立事件流）。"""

    async def list_after(
        self, after_sequence: int, limit: int
    ) -> Sequence[OutboundEvent]: ...

    async def latest_sequence(self) -> int: ...


@runtime_checkable
class InstanceRegistry(Protocol):
    """实例注册与心跳传输适配器。"""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def report(self, payload: RegistrationPayload) -> None: ...


@runtime_checkable
class ExecutionChannel(Protocol):
    """执行面主动端口：Lease 续期、Checkpoint 上报、Inventory 上报与响应回执。"""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def publish_lease_renewal(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None: ...

    async def publish_checkpoint(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None: ...

    async def publish_inventory(self, payload: Mapping[str, Any]) -> None: ...

    async def receive_responses(
        self, *, max_messages: int = 10, block_seconds: float = 0.0
    ) -> Sequence[SourceMessage]: ...

    async def ack_response(self, message: SourceMessage) -> None: ...

    async def dead_letter_response(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None: ...
