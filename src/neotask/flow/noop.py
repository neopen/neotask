"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: noop.py
@Description: 端口 no-op 与内存实现（测试与组合，C1）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
import time
from collections import deque
from dataclasses import replace
from typing import Any, Mapping, Sequence

from neotask.flow.models import (
    InboundDeadLetter,
    OutboundEvent,
    PublishResult,
    RegistrationPayload,
    SourceMessage,
)


class NoopTaskSource:
    """不接收任何消息的入站适配器。"""

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def receive(
        self, *, max_messages: int, block_seconds: float
    ) -> Sequence[SourceMessage]:
        return []

    async def ack(self, message: SourceMessage) -> None:
        return None

    async def retry(
        self, message: SourceMessage, *, delay_seconds: float = 0.0
    ) -> None:
        return None

    async def dead_letter(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        return None

    async def list_dead_letters(
        self, *, limit: int = 100, cursor: str | None = None
    ) -> Sequence[InboundDeadLetter]:
        return []

    async def replay_dead_letter(self, dead_letter_id: str) -> bool:
        return False


class InMemoryTaskSource:
    """内存入站队列：支持 ack / 延迟 retry / 死信与重放。"""

    def __init__(self) -> None:
        self.started = False
        self.acknowledged: list[SourceMessage] = []
        self.retried: list[tuple[SourceMessage, float]] = []
        self._pending: list[SourceMessage] = []
        self._retrying: list[tuple[float, SourceMessage]] = []
        self._dead_letters: list[InboundDeadLetter] = []
        self._delivery_seq = 0
        self._dead_letter_seq = 0

    def push(
        self,
        body: str | bytes,
        *,
        delivery_id: str | None = None,
        redelivered: bool = False,
    ) -> SourceMessage:
        if delivery_id is None:
            self._delivery_seq += 1
            delivery_id = f"delivery-{self._delivery_seq}"
        message = SourceMessage(
            delivery_id=delivery_id,
            body=body,
            redelivered=redelivered,
        )
        self._pending.append(message)
        return message

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def receive(
        self, *, max_messages: int, block_seconds: float
    ) -> Sequence[SourceMessage]:
        if max_messages <= 0:
            return []
        now = time.monotonic()
        due = [msg for ready_at, msg in self._retrying if ready_at <= now]
        if due:
            self._retrying = [
                (ready_at, msg)
                for ready_at, msg in self._retrying
                if ready_at > now
            ]
            self._pending.extend(replace(msg, redelivered=True) for msg in due)
        batch = self._pending[:max_messages]
        del self._pending[: len(batch)]
        return batch

    async def ack(self, message: SourceMessage) -> None:
        self.acknowledged.append(message)

    async def retry(
        self, message: SourceMessage, *, delay_seconds: float = 0.0
    ) -> None:
        self.retried.append((message, delay_seconds))
        self._retrying.append((time.monotonic() + max(0.0, delay_seconds), message))

    async def dead_letter(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        message_id = _extract_message_id(message.body)
        self._dead_letter_seq += 1
        self._dead_letters.append(
            InboundDeadLetter(
                dead_letter_id=f"dlq-{self._dead_letter_seq}",
                message_id=message_id,
                error_code=error_code,
                detail=detail,
                redelivered_count=1 if message.redelivered else 0,
                body=message.body,
            )
        )

    async def list_dead_letters(
        self, *, limit: int = 100, cursor: str | None = None
    ) -> Sequence[InboundDeadLetter]:
        items = list(self._dead_letters)
        if cursor is not None:
            index = next(
                (
                    i + 1
                    for i, item in enumerate(items)
                    if item.dead_letter_id == cursor
                ),
                len(items),
            )
            items = items[index:]
        return items[:limit]

    async def replay_dead_letter(self, dead_letter_id: str) -> bool:
        for index, item in enumerate(self._dead_letters):
            if item.dead_letter_id != dead_letter_id:
                continue
            del self._dead_letters[index]
            self.push(item.body if item.body is not None else "", redelivered=True)
            return True
        return False


def _extract_message_id(body: str | bytes) -> str:
    try:
        text = body.decode("utf-8") if isinstance(body, bytes) else body
        parsed = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
        return ""
    if isinstance(parsed, dict):
        message_id = parsed.get("message_id")
        if isinstance(message_id, str):
            return message_id
    return ""


class NoopEventSink:
    """总是把整批事件标记为 acked 的出站适配器。"""

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(
        self, events: Sequence[OutboundEvent], *, target_id: str
    ) -> PublishResult:
        return PublishResult(
            acked_event_ids=tuple(event.event_id for event in events)
        )


class InMemoryEventSink:
    """内存出站适配器：记录批次，支持脚本化返回结果。"""

    def __init__(self) -> None:
        self.started = False
        self.batches: list[tuple[str, tuple[OutboundEvent, ...]]] = []
        self._scripted: deque[PublishResult] = deque()

    def queue_result(self, result: PublishResult) -> None:
        self._scripted.append(result)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def publish(
        self, events: Sequence[OutboundEvent], *, target_id: str
    ) -> PublishResult:
        batch = tuple(events)
        self.batches.append((target_id, batch))
        if self._scripted:
            return self._scripted.popleft()
        return PublishResult(
            acked_event_ids=tuple(event.event_id for event in batch)
        )


class NoopEventSource:
    """恒空事件来源。"""

    async def list_after(
        self, after_sequence: int, limit: int
    ) -> Sequence[OutboundEvent]:
        return []

    async def latest_sequence(self) -> int:
        return 0


class InMemoryEventSource:
    """内存事件来源，用于报告层合并与重放测试。"""

    def __init__(self) -> None:
        self._events: list[OutboundEvent] = []

    def append(self, event: OutboundEvent) -> None:
        self._events.append(event)

    async def list_after(
        self, after_sequence: int, limit: int
    ) -> Sequence[OutboundEvent]:
        if limit <= 0:
            return []
        ordered = sorted(self._events, key=lambda item: item.sequence)
        return [
            event for event in ordered if event.sequence > after_sequence
        ][:limit]

    async def latest_sequence(self) -> int:
        if not self._events:
            return 0
        return max(event.sequence for event in self._events)


class NoopInstanceRegistry:
    """丢弃全部注册上报的适配器。"""

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def report(self, payload: RegistrationPayload) -> None:
        return None


class InMemoryInstanceRegistry:
    """内存注册适配器：记录载荷并支持失败注入。"""

    def __init__(self) -> None:
        self.started = False
        self.reports: list[RegistrationPayload] = []
        self._failures: deque[BaseException] = deque()

    def fail_next(self, error: BaseException) -> None:
        self._failures.append(error)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def report(self, payload: RegistrationPayload) -> None:
        if self._failures:
            raise self._failures.popleft()
        self.reports.append(payload)


class NoopExecutionChannel:
    """丢弃全部主动上报与响应回执的执行面通道适配器。"""

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish_lease_renewal(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        return None

    async def publish_checkpoint(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        return None

    async def publish_inventory(self, payload: Mapping[str, Any]) -> None:
        return None

    async def receive_responses(
        self, *, max_messages: int = 10, block_seconds: float = 0.0
    ) -> Sequence[SourceMessage]:
        return []

    async def ack_response(self, message: SourceMessage) -> None:
        return None

    async def dead_letter_response(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        return None


class InMemoryExecutionChannel:
    """内存执行面通道：记录主动上报并支持脚本化响应。"""

    def __init__(
        self,
        *,
        worker_instance_id: str = "",
        neotask_instance_id: str = "",
    ) -> None:
        self.worker_instance_id = worker_instance_id
        self.neotask_instance_id = neotask_instance_id
        self.started = False
        self.lease_renewals: list[tuple[str, dict[str, Any]]] = []
        self.checkpoints: list[tuple[str, dict[str, Any]]] = []
        self.inventories: list[dict[str, Any]] = []
        self.acked_responses: list[SourceMessage] = []
        self.dead_letters: list[tuple[SourceMessage, str, str]] = []
        self._responses: deque[SourceMessage] = deque()
        self._failures: deque[BaseException] = deque()
        self._response_seq = 0

    def fail_next(self, error: BaseException) -> None:
        self._failures.append(error)

    def push_response(
        self,
        body: str | bytes,
        *,
        delivery_id: str | None = None,
        redelivered: bool = False,
    ) -> SourceMessage:
        if delivery_id is None:
            self._response_seq += 1
            delivery_id = f"response-{self._response_seq}"
        message = SourceMessage(
            delivery_id=delivery_id,
            body=body,
            redelivered=redelivered,
        )
        self._responses.append(message)
        return message

    def _maybe_fail(self) -> None:
        if self._failures:
            raise self._failures.popleft()

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.started = False

    async def publish_lease_renewal(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        self._maybe_fail()
        self.lease_renewals.append((message_id, dict(payload)))

    async def publish_checkpoint(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        self._maybe_fail()
        self.checkpoints.append((message_id, dict(payload)))

    async def publish_inventory(self, payload: Mapping[str, Any]) -> None:
        self._maybe_fail()
        self.inventories.append(dict(payload))

    async def receive_responses(
        self, *, max_messages: int = 10, block_seconds: float = 0.0
    ) -> Sequence[SourceMessage]:
        if max_messages <= 0:
            return []
        batch: list[SourceMessage] = []
        while self._responses and len(batch) < max_messages:
            batch.append(self._responses.popleft())
        return batch

    async def ack_response(self, message: SourceMessage) -> None:
        self.acked_responses.append(message)

    async def dead_letter_response(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        self.dead_letters.append((message, error_code, detail))
