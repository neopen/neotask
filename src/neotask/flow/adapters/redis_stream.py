"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: redis_stream.py
@Description: NeoFlow Redis Streams 传输适配器（TaskSource / EventSink / InstanceRegistry）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from importlib.util import find_spec
from typing import Any, Mapping, Sequence

from neotask.common.logger import debug, warning
from neotask.flow import protocol
from neotask.flow.errors import (
    AdapterError,
    RegistryRejectedError,
    RegistryUnavailableError,
    TargetErrorCode,
)
from neotask.flow.models import (
    InboundDeadLetter,
    OutboundEvent,
    PublishResult,
    RegistrationPayload,
    SourceMessage,
)
from neotask.utils import redis_compat

HAS_REDIS = find_spec("redis") is not None

_GROUP_BUSY = "BUSYGROUP"
_FIELD_MESSAGE_ID = "message_id"
_FIELD_MESSAGE_TYPE = "message_type"
_FIELD_SUBJECT = "subject"
_FIELD_PAYLOAD = "payload"
_FIELD_HEADERS = "headers"

_REGISTRY_STATUS_TO_WORKER = {
    "active": "READY",
    "draining": "DRAINING",
    "stopped": "STOPPED",
    "failed": "UNAVAILABLE",
}


def _require_redis() -> None:
    if not HAS_REDIS:
        raise RuntimeError("redis not installed. Run: pip install 'neotask[flow]'")


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def _decode(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return "" if value is None else str(value)


def _decode_entry(values: Any) -> dict[str, str]:
    if not isinstance(values, Mapping):
        return {}
    return {_decode(key): _decode(value) for key, value in values.items()}


def _split_stream_id(delivery_id: str) -> tuple[str, str] | None:
    if "|" not in delivery_id:
        return None
    stream, redis_id = delivery_id.split("|", 1)
    if not stream or not redis_id:
        return None
    return stream, redis_id


class RedisStreamTransport:
    """NeoFlow Redis Streams 传输：信封字段与 NeoFlow redisstream 适配器一致。"""

    def __init__(
        self,
        redis_url: str,
        *,
        prefix: str = "neoflow",
        environment: str = "development",
        max_stream_len: int = 10000,
        max_connections: int = 16,
    ) -> None:
        if not redis_url:
            raise ValueError("redis_url must not be empty")
        if not prefix:
            raise ValueError("prefix must not be empty")
        if not environment:
            raise ValueError("environment must not be empty")
        self.redis_url = redis_url
        self.prefix = prefix
        self.environment = environment
        self.max_stream_len = max(1, int(max_stream_len))
        self.max_connections = max(1, int(max_connections))
        self._client: Any = None
        self._refs = 0

    async def start(self) -> None:
        _require_redis()
        self._refs += 1
        await self._get_client()

    async def stop(self) -> None:
        if self._refs > 0:
            self._refs -= 1
        if self._refs == 0:
            await self.close()

    async def close(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.close()

    async def _get_client(self) -> Any:
        _require_redis()
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True,
            )
        return self._client

    def stream_key(self, topic: str) -> str:
        return f"{self.prefix}:{self.environment}:{topic}"

    async def publish(
        self,
        topic: str,
        *,
        message_id: str,
        message_type: str,
        subject: str,
        payload: Any,
        headers: Mapping[str, Any] | None = None,
    ) -> str:
        if not topic:
            raise AdapterError(TargetErrorCode.NETWORK_ERROR, "topic must not be empty")
        if not message_id or not message_type:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR,
                "message_id and message_type must not be empty",
            )
        client = await self._get_client()
        values = {
            _FIELD_MESSAGE_ID: message_id,
            _FIELD_MESSAGE_TYPE: message_type,
            _FIELD_SUBJECT: subject,
            _FIELD_PAYLOAD: _json_dumps(payload),
            _FIELD_HEADERS: _json_dumps(dict(headers or {})),
        }
        try:
            added = await client.xadd(
                self.stream_key(topic),
                values,
                id="*",
                maxlen=self.max_stream_len,
                approximate=True,
            )
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"publish {topic} failed: {exc}"
            ) from exc
        return _decode(added)

    async def ensure_group(self, topic: str, group: str) -> None:
        client = await self._get_client()
        stream = self.stream_key(topic)
        try:
            await client.xgroup_create(stream, group, id="0", mkstream=True)
        except Exception as exc:
            if _GROUP_BUSY not in str(exc):
                raise AdapterError(
                    TargetErrorCode.NETWORK_ERROR,
                    f"create consumer group for {topic} failed: {exc}",
                ) from exc

    async def read_group(
        self,
        topics: Sequence[str],
        *,
        group: str,
        consumer: str,
        count: int,
        block_ms: int | None = None,
    ) -> list[SourceMessage]:
        client = await self._get_client()
        streams = {self.stream_key(topic): topic for topic in topics}
        ids: dict[str, str] = {}
        for key in streams:
            ids[key] = ">"
        kwargs: dict[str, Any] = {
            "groupname": group,
            "consumername": consumer,
            "streams": ids,
            "count": max(1, int(count)),
        }
        if block_ms is not None and block_ms > 0:
            kwargs["block"] = int(block_ms)
        else:
            kwargs["block"] = None
        try:
            result = await client.xreadgroup(**kwargs)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"read group {group} failed: {exc}"
            ) from exc
        if not result:
            return []
        messages: list[SourceMessage] = []
        for stream_entry in result:
            if not isinstance(stream_entry, (list, tuple)) or len(stream_entry) != 2:
                continue
            raw_stream, entries = stream_entry
            stream_key = _decode(raw_stream)
            topic = streams.get(stream_key, stream_key)
            for entry in entries or []:
                if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                    continue
                redis_id, raw_values = entry
                redis_id_text = _decode(redis_id)
                messages.append(
                    self._to_source_message(
                        topic=topic,
                        stream_key=stream_key,
                        redis_id=redis_id_text,
                        fields=_decode_entry(raw_values),
                        redelivered=False,
                    )
                )
        return messages

    async def read_pending(
        self,
        topics: Sequence[str],
        *,
        group: str,
        consumer: str,
        count: int,
    ) -> list[SourceMessage]:
        client = await self._get_client()
        streams = {self.stream_key(topic): topic for topic in topics}
        ids = dict.fromkeys(streams, "0")
        try:
            result = await client.xreadgroup(
                groupname=group,
                consumername=consumer,
                streams=ids,
                count=max(1, int(count)),
                block=None,
            )
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"read pending for {group} failed: {exc}"
            ) from exc
        if not result:
            return []
        messages: list[SourceMessage] = []
        for stream_entry in result:
            if not isinstance(stream_entry, (list, tuple)) or len(stream_entry) != 2:
                continue
            raw_stream, entries = stream_entry
            stream_key = _decode(raw_stream)
            topic = streams.get(stream_key, stream_key)
            for entry in entries or []:
                if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                    continue
                redis_id, raw_values = entry
                messages.append(
                    self._to_source_message(
                        topic=topic,
                        stream_key=stream_key,
                        redis_id=_decode(redis_id),
                        fields=_decode_entry(raw_values),
                        redelivered=True,
                    )
                )
        return messages

    @staticmethod
    def _to_source_message(
        *,
        topic: str,
        stream_key: str,
        redis_id: str,
        fields: Mapping[str, str],
        redelivered: bool,
    ) -> SourceMessage:
        raw_payload = fields.get(_FIELD_PAYLOAD)
        payload: Any = None
        payload_error: str | None = None
        if raw_payload is None:
            payload_error = "missing payload field"
        else:
            try:
                payload = json.loads(raw_payload)
            except json.JSONDecodeError as exc:
                payload_error = f"invalid payload JSON: {exc}"
                payload = raw_payload
        raw_headers = fields.get(_FIELD_HEADERS)
        headers: dict[str, Any] = {}
        if raw_headers:
            try:
                parsed_headers = json.loads(raw_headers)
                if isinstance(parsed_headers, Mapping):
                    headers = dict(parsed_headers)
            except json.JSONDecodeError:
                headers = {}
        envelope: dict[str, Any] = {
            "message_id": fields.get(_FIELD_MESSAGE_ID),
            "message_type": fields.get(_FIELD_MESSAGE_TYPE),
            "subject": fields.get(_FIELD_SUBJECT),
            "payload": payload,
            "headers": headers,
            "stream": stream_key,
            "topic": topic,
        }
        if payload_error is not None:
            envelope["payload_error"] = payload_error
        return SourceMessage(
            delivery_id=f"{stream_key}|{redis_id}",
            body=_json_dumps(envelope),
            redelivered=redelivered,
        )

    async def ack(self, delivery_id: str, *, group: str) -> None:
        parsed = _split_stream_id(delivery_id)
        if parsed is None:
            return
        stream_key, redis_id = parsed
        client = await self._get_client()
        try:
            await client.xack(stream_key, group, redis_id)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"ack {delivery_id} failed: {exc}"
            ) from exc

    async def dead_letter(
        self,
        delivery_id: str,
        *,
        group: str,
        error_code: str,
        detail: str = "",
        redelivered_count: int = 0,
    ) -> str | None:
        parsed = _split_stream_id(delivery_id)
        if parsed is None:
            return None
        stream_key, redis_id = parsed
        client = await self._get_client()
        try:
            entries = await client.xrange(stream_key, min=redis_id, max=redis_id, count=1)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"load dead letter source failed: {exc}"
            ) from exc
        if not entries:
            await self.ack(delivery_id, group=group)
            return None
        _, raw_values = entries[0]
        original = _decode_entry(raw_values)
        dlq_stream = f"{stream_key}:dlq"
        fields = dict(original)
        fields.update(
            {
                "source_stream": stream_key,
                "source_id": redis_id,
                "error_code": error_code,
                "detail": detail[:2048],
                "redelivered_count": str(redelivered_count),
                "failed_at": protocol.utc_now_iso(),
            }
        )
        try:
            dlq_id = await client.xadd(
                dlq_stream,
                fields,
                id="*",
                maxlen=self.max_stream_len,
                approximate=True,
            )
            await client.xack(stream_key, group, redis_id)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"write dead letter failed: {exc}"
            ) from exc
        return f"{dlq_stream}|{_decode(dlq_id)}"

    async def list_dead_letters(
        self,
        stream_topics: Sequence[str],
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> list[InboundDeadLetter]:
        client = await self._get_client()
        items: list[InboundDeadLetter] = []
        skip = cursor is not None
        for topic in stream_topics:
            dlq_stream = f"{self.stream_key(topic)}:dlq"
            try:
                entries = await client.xrange(dlq_stream, min="-", max="+")
            except Exception as exc:
                raise AdapterError(
                    TargetErrorCode.NETWORK_ERROR, f"list dead letters failed: {exc}"
                ) from exc
            for entry in entries or []:
                redis_id, raw_values = entry
                dead_letter_id = f"{dlq_stream}|{_decode(redis_id)}"
                if skip:
                    if dead_letter_id == cursor:
                        skip = False
                    continue
                fields = _decode_entry(raw_values)
                items.append(
                    InboundDeadLetter(
                        dead_letter_id=dead_letter_id,
                        message_id=fields.get(_FIELD_MESSAGE_ID, ""),
                        error_code=fields.get("error_code", ""),
                        detail=fields.get("detail", ""),
                        redelivered_count=int(fields.get("redelivered_count") or 0),
                        body=fields.get(_FIELD_PAYLOAD),
                    )
                )
                if len(items) >= limit:
                    return items
        return items

    async def replay_dead_letter(self, dead_letter_id: str) -> bool:
        parsed = _split_stream_id(dead_letter_id)
        if parsed is None:
            return False
        dlq_stream, dlq_id = parsed
        client = await self._get_client()
        try:
            entries = await client.xrange(dlq_stream, min=dlq_id, max=dlq_id, count=1)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"load dead letter failed: {exc}"
            ) from exc
        if not entries:
            return False
        _, raw_values = entries[0]
        fields = _decode_entry(raw_values)
        source_stream = fields.get("source_stream")
        if not source_stream:
            return False
        original = {
            key: value
            for key, value in fields.items()
            if key
            in (
                _FIELD_MESSAGE_ID,
                _FIELD_MESSAGE_TYPE,
                _FIELD_SUBJECT,
                _FIELD_PAYLOAD,
                _FIELD_HEADERS,
            )
        }
        try:
            await client.xadd(
                source_stream,
                original,
                id="*",
                maxlen=self.max_stream_len,
                approximate=True,
            )
            await client.xdel(dlq_stream, dlq_id)
        except Exception as exc:
            raise AdapterError(
                TargetErrorCode.NETWORK_ERROR, f"replay dead letter failed: {exc}"
            ) from exc
        return True


class NeoFlowTaskSource:
    """消费 NeoFlow 定向授权与控制 Stream 的 ``TaskSource``。"""

    def __init__(
        self,
        transport: RedisStreamTransport,
        *,
        worker_instance_id: str,
        consumer_group: str | None = None,
        consumer_name: str | None = None,
        claim_idle_ms: int = 30000,
        retry_base_delay: float = 0.5,
        retry_max_attempts: int = 5,
    ) -> None:
        if not worker_instance_id:
            raise ValueError("worker_instance_id must not be empty")
        self._transport = transport
        self.worker_instance_id = worker_instance_id
        self.consumer_group = consumer_group or f"neotask-{worker_instance_id}"
        self.consumer_name = consumer_name or worker_instance_id
        self.claim_idle_ms = max(0, int(claim_idle_ms))
        self.retry_base_delay = max(0.0, float(retry_base_delay))
        self.retry_max_attempts = max(1, int(retry_max_attempts))
        self.topics = (
            protocol.TOPIC_EXECUTION_CONTROL_PREFIX + worker_instance_id,
            protocol.TOPIC_EXECUTION_ASSIGN_PREFIX + worker_instance_id,
        )
        self._started = False
        self._groups_ready = False
        self._retry_not_before: dict[str, float] = {}
        self._delivery_counts: dict[str, int] = {}
        self._dead_letter_topics = self.topics

    async def start(self) -> None:
        await self._transport.start()
        self._started = True

    async def stop(self) -> None:
        self._started = False
        await self._transport.stop()

    async def _ensure_groups(self) -> None:
        if self._groups_ready:
            return
        for topic in self.topics:
            await self._transport.ensure_group(topic, self.consumer_group)
        self._groups_ready = True

    def _is_due(self, message: SourceMessage) -> bool:
        due = self._retry_not_before.get(message.delivery_id)
        if due is None:
            return True
        if time.monotonic() < due:
            return False
        self._retry_not_before.pop(message.delivery_id, None)
        return True

    async def receive(self, *, max_messages: int, block_seconds: float) -> Sequence[SourceMessage]:
        if max_messages <= 0:
            return []
        try:
            await self._ensure_groups()
            pending = await self._transport.read_pending(
                self.topics,
                group=self.consumer_group,
                consumer=self.consumer_name,
                count=max_messages * 2,
            )
            ready = [msg for msg in pending if self._is_due(msg)][:max_messages]
            if len(ready) >= max_messages:
                return ready
            block_ms = max(0, int(block_seconds * 1000))
            fresh = await self._transport.read_group(
                self.topics,
                group=self.consumer_group,
                consumer=self.consumer_name,
                count=max_messages - len(ready),
                block_ms=block_ms,
            )
            return ready + fresh
        except AdapterError as exc:
            warning(f"NeoFlow task source receive failed: {exc}")
            return []

    async def ack(self, message: SourceMessage) -> None:
        await self._transport.ack(message.delivery_id, group=self.consumer_group)
        self._retry_not_before.pop(message.delivery_id, None)
        self._delivery_counts.pop(message.delivery_id, None)

    async def retry(self, message: SourceMessage, *, delay_seconds: float = 0.0) -> None:
        delay = max(0.0, float(delay_seconds))
        if delay <= 0:
            delay = self.retry_base_delay
        self._retry_not_before[message.delivery_id] = time.monotonic() + delay

    async def dead_letter(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        await self._transport.dead_letter(
            message.delivery_id,
            group=self.consumer_group,
            error_code=error_code,
            detail=detail,
            redelivered_count=self._delivery_counts.get(message.delivery_id, 0),
        )
        self._retry_not_before.pop(message.delivery_id, None)
        self._delivery_counts.pop(message.delivery_id, None)

    async def list_dead_letters(
        self, *, limit: int = 100, cursor: str | None = None
    ) -> Sequence[InboundDeadLetter]:
        return await self._transport.list_dead_letters(
            self._dead_letter_topics, limit=limit, cursor=cursor
        )

    async def replay_dead_letter(self, dead_letter_id: str) -> bool:
        return await self._transport.replay_dead_letter(dead_letter_id)

    def note_delivery(self, message: SourceMessage) -> int:
        count = self._delivery_counts.get(message.delivery_id, 0) + 1
        self._delivery_counts[message.delivery_id] = count
        return count

    async def publish_assignment_ack(
        self,
        dispatch: protocol.AssignmentDispatch,
        *,
        status: str,
        rejection_code: str | None = None,
        rejection_message: str | None = None,
    ) -> None:
        payload = protocol.build_assignment_acknowledgement(
            dispatch,
            status=status,
            rejection_code=rejection_code,
            rejection_message=rejection_message,
        )
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_ASSIGNMENT_IN,
            message_id=f"ack-{dispatch.assignment_id}-{uuid.uuid4().hex}",
            message_type=(
                protocol.TYPE_ASSIGNMENT_ACCEPTED
                if status == "ACCEPTED"
                else protocol.TYPE_ASSIGNMENT_REJECTED
            ),
            subject=dispatch.assignment_id,
            payload=payload,
        )

    async def publish_assignment_rejection(
        self,
        *,
        assignment_id: str,
        worker_instance_id: str,
        fencing_token: int,
        rejection_code: str,
        rejection_message: str | None = None,
    ) -> None:
        """派发无法在本地构造 ``AssignmentDispatch`` 时，按原始身份回写拒绝确认。"""
        payload: dict[str, Any] = {
            "assignment_id": assignment_id,
            "acknowledged_at": protocol.utc_now_iso(),
            "status": "REJECTED",
            "worker_instance_id": worker_instance_id,
            "fencing_token": int(fencing_token),
            "rejection_code": rejection_code or protocol.REJECT_INTERNAL_ERROR,
        }
        if rejection_message:
            payload["rejection_message"] = rejection_message[:2048]
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_ASSIGNMENT_IN,
            message_id=f"ack-{assignment_id}-{uuid.uuid4().hex}",
            message_type=protocol.TYPE_ASSIGNMENT_REJECTED,
            subject=assignment_id,
            payload=payload,
        )

    async def publish_control_ack(
        self,
        *,
        control_id: str,
        subject_type: str,
        subject_id: str,
        accepted: bool,
        rejection_code: str | None = None,
        rejection_message: str | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "acknowledgement_id": f"control-ack-{uuid.uuid4().hex}",
            "control_id": control_id,
            "subject_type": subject_type,
            "subject_id": subject_id,
            "acknowledgement_status": "ACCEPTED" if accepted else "REJECTED",
            "acknowledged_at": protocol.utc_now_iso(),
        }
        if not accepted:
            payload["rejection_code"] = rejection_code or "INTERNAL_ERROR"
            if rejection_message:
                payload["rejection_message"] = rejection_message[:2048]
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_CONTROL_IN,
            message_id=payload["acknowledgement_id"],
            message_type=protocol.TYPE_CONTROL_ACK,
            subject=control_id,
            payload=payload,
        )

    async def publish_control_result(
        self,
        *,
        control_id: str,
        subject_type: str,
        subject_id: str,
        result_status: str,
        result_message: str = "",
    ) -> None:
        payload: dict[str, Any] = {
            "control_id": control_id,
            "subject_type": subject_type,
            "subject_id": subject_id,
            "result_status": result_status,
            "completed_at": protocol.utc_now_iso(),
        }
        if result_message:
            payload["result_message"] = result_message[:2048]
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_CONTROL_IN,
            message_id=f"control-result-{uuid.uuid4().hex}",
            message_type=protocol.TYPE_CONTROL_RESULT,
            subject=control_id,
            payload=payload,
        )


class NeoFlowExecutionChannel:
    """执行面主动端口：发布续期/检查点/清单并消费定向响应 Stream。"""

    def __init__(
        self,
        transport: RedisStreamTransport,
        *,
        worker_instance_id: str,
        neotask_instance_id: str = "",
    ) -> None:
        if not worker_instance_id:
            raise ValueError("worker_instance_id must not be empty")
        self._transport = transport
        self.worker_instance_id = worker_instance_id
        self.neotask_instance_id = neotask_instance_id
        self.consumer_group = f"neotask-exec-{worker_instance_id}"
        self.consumer_name = worker_instance_id
        self.response_topics = (
            protocol.TOPIC_EXECUTION_LEASE_RENEW_PREFIX + worker_instance_id,
            protocol.TOPIC_EXECUTION_CHECKPOINT_ACK_PREFIX + worker_instance_id,
        )
        self._started = False
        self._groups_ready = False

    async def start(self) -> None:
        await self._transport.start()
        self._started = True

    async def stop(self) -> None:
        self._started = False
        await self._transport.stop()

    async def _ensure_groups(self) -> None:
        if self._groups_ready:
            return
        for topic in self.response_topics:
            await self._transport.ensure_group(topic, self.consumer_group)
        self._groups_ready = True

    async def publish_lease_renewal(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        subject = payload.get("assignment_id") or payload.get("lease_id") or message_id
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_LEASE_RENEWAL_IN,
            message_id=message_id,
            message_type=protocol.TYPE_LEASE_RENEWAL,
            subject=str(subject),
            payload=dict(payload),
        )

    async def publish_checkpoint(
        self, payload: Mapping[str, Any], *, message_id: str
    ) -> None:
        subject = payload.get("checkpoint_id") or message_id
        await self._transport.publish(
            protocol.TOPIC_EXECUTION_CHECKPOINT_IN,
            message_id=message_id,
            message_type=protocol.TYPE_CHECKPOINT_REPORTED,
            subject=str(subject),
            payload=dict(payload),
        )

    async def publish_inventory(self, payload: Mapping[str, Any]) -> None:
        await self._transport.publish(
            protocol.TOPIC_RUNTIME_INVENTORY,
            message_id=f"inventory-msg-{uuid.uuid4().hex}",
            message_type=protocol.TYPE_EXECUTION_INVENTORY,
            subject=self.worker_instance_id,
            payload=dict(payload),
        )

    async def receive_responses(
        self, *, max_messages: int = 10, block_seconds: float = 0.0
    ) -> list[SourceMessage]:
        if max_messages <= 0:
            return []
        try:
            await self._ensure_groups()
            pending = await self._transport.read_pending(
                self.response_topics,
                group=self.consumer_group,
                consumer=self.consumer_name,
                count=max_messages,
            )
            ready = pending[:max_messages]
            if len(ready) >= max_messages:
                return ready
            fresh = await self._transport.read_group(
                self.response_topics,
                group=self.consumer_group,
                consumer=self.consumer_name,
                count=max_messages - len(ready),
                block_ms=max(0, int(block_seconds * 1000)),
            )
            return ready + fresh
        except AdapterError as exc:
            warning(f"NeoFlow execution channel receive failed: {exc}")
            return []

    async def ack_response(self, message: SourceMessage) -> None:
        await self._transport.ack(message.delivery_id, group=self.consumer_group)

    async def dead_letter_response(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None:
        await self._transport.dead_letter(
            message.delivery_id,
            group=self.consumer_group,
            error_code=error_code,
            detail=detail[:2048],
        )


class NeoFlowEventSink:
    """把 EventStore 生命周期事件映射为 NeoFlow I-08/I-09 消息的 ``EventSink``。"""

    def __init__(self, transport: RedisStreamTransport, *, producer_id: str = "neotask") -> None:
        if not producer_id:
            raise ValueError("producer_id must not be empty")
        self._transport = transport
        self.producer_id = producer_id
        self._started = False

    async def start(self) -> None:
        await self._transport.start()
        self._started = True

    async def stop(self) -> None:
        self._started = False
        await self._transport.stop()

    async def publish(self, events: Sequence[OutboundEvent], *, target_id: str) -> PublishResult:
        acked: list[str] = []
        retryable: dict[str, str] = {}
        permanent: dict[str, str] = {}
        for event in events:
            outcome_topic = self._route(event)
            if outcome_topic is None:
                acked.append(event.event_id)
                continue
            topic, message_type, payload = outcome_topic
            try:
                await self._transport.publish(
                    topic,
                    message_id=f"{self.producer_id}:{event.event_id}",
                    message_type=message_type,
                    subject=event.execution_id or event.task_id,
                    payload=payload,
                )
            except AdapterError as exc:
                code = exc.code or TargetErrorCode.NETWORK_ERROR
                if code in (
                    TargetErrorCode.AUTH_ERROR,
                    TargetErrorCode.CLIENT_ERROR,
                    TargetErrorCode.REDIRECT_REJECTED,
                    TargetErrorCode.TLS_ERROR,
                ):
                    permanent[event.event_id] = code
                else:
                    retryable[event.event_id] = TargetErrorCode.NETWORK_ERROR
            except Exception as exc:
                debug(f"NeoFlow event publish failed for {event.event_id}: {exc}")
                retryable[event.event_id] = TargetErrorCode.NETWORK_ERROR
            else:
                acked.append(event.event_id)
        return PublishResult(
            acked_event_ids=tuple(acked),
            retryable=retryable,
            permanent=permanent,
        )

    @staticmethod
    def _route(event: OutboundEvent) -> tuple[str, str, dict[str, Any]] | None:
        try:
            if event.event_type == "task.progress":
                payload = protocol.build_execution_progress_payload(event)
                return (
                    protocol.TOPIC_EXECUTION_PROGRESS_IN,
                    protocol.TYPE_EXECUTION_PROGRESS,
                    payload,
                )
            if event.event_type in ("task.completed", "task.failed", "task.cancelled"):
                payload = protocol.build_execution_result_payload(event)
                message_type = (
                    protocol.TYPE_EXECUTION_SUCCEEDED
                    if payload["result_status"] == "SUCCEEDED"
                    else protocol.TYPE_EXECUTION_FAILED
                )
                return (
                    protocol.TOPIC_EXECUTION_RESULT_IN,
                    message_type,
                    payload,
                )
        except ValueError as exc:
            debug(f"skip NeoFlow event {event.event_id}: {exc}")
            return None
        return None


class NeoFlowInstanceRegistry:
    """通过 Redis Streams 上报 runtime-registration 与 worker-heartbeat 的注册端口。"""

    def __init__(
        self,
        transport: RedisStreamTransport,
        *,
        worker_id: str,
        worker_instance_id: str,
        neotask_instance_id: str,
        agent_id: str,
        agent_version: str,
        capability_types: Sequence[str],
        runtime_version: str,
        contract_version: str = protocol.CONTRACT_VERSION,
        sandbox_support: Mapping[str, Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        registration_expires_seconds: float | None = None,
        advertised_replay_safety: str | None = None,
    ) -> None:
        if not worker_id or not worker_instance_id or not neotask_instance_id:
            raise ValueError("worker_id, worker_instance_id and neotask_instance_id are required")
        if not capability_types:
            raise ValueError("capability_types must not be empty")
        self._transport = transport
        self.worker_id = worker_id
        self.worker_instance_id = worker_instance_id
        self.neotask_instance_id = neotask_instance_id
        self.agent_id = agent_id
        self.agent_version = agent_version
        self.capability_types = tuple(capability_types)
        self.runtime_version = runtime_version
        self.contract_version = contract_version
        self.sandbox_support = dict(sandbox_support) if sandbox_support is not None else None
        self.metadata = dict(metadata or {})
        self.registration_expires_seconds = registration_expires_seconds
        self.advertised_replay_safety = advertised_replay_safety
        self._registration_id = f"registration-{worker_instance_id}-{uuid.uuid4().hex}"
        self._registered_at = time.time()
        self._registered = False
        self._sequence = 0
        self._started = False

    async def start(self) -> None:
        await self._transport.start()
        self._started = True
        self._registered_at = time.time()
        self._registration_id = f"registration-{self.worker_instance_id}-{uuid.uuid4().hex}"
        self._registered = False
        self._sequence = 0

    async def stop(self) -> None:
        self._started = False
        self._registered = False
        await self._transport.stop()

    def _registration_payload(self) -> dict[str, Any]:
        registered_at = self._registered_at
        reported_at = protocol.utc_now_iso(registered_at)
        advertisement = protocol.build_capability_advertisement(
            worker_id=self.worker_id,
            worker_instance_id=self.worker_instance_id,
            agent_id=self.agent_id,
            agent_version=self.agent_version,
            capability_types=self.capability_types,
            reported_at=reported_at,
            replay_safety=self.advertised_replay_safety,
        )
        expires_at = None
        if self.registration_expires_seconds and self.registration_expires_seconds > 0:
            expires_at = protocol.utc_now_iso(registered_at + self.registration_expires_seconds)
        return protocol.build_runtime_registration(
            registration_id=self._registration_id,
            neotask_instance_id=self.neotask_instance_id,
            worker_id=self.worker_id,
            worker_instance_id=self.worker_instance_id,
            runtime_version=self.runtime_version,
            advertisements=[advertisement],
            registered_at=protocol.utc_now_iso(registered_at),
            expires_at=expires_at,
            contract_version=self.contract_version,
            sandbox_support=self.sandbox_support,
            metadata=self.metadata,
        )

    async def report(self, payload: RegistrationPayload) -> None:
        if not self._started:
            raise RegistryUnavailableError(message="NeoFlow registry transport is not started")
        now = float(payload.heartbeat_at or time.time())
        if not self._registered:
            try:
                await self._transport.publish(
                    protocol.TOPIC_RUNTIME_REGISTER,
                    message_id=self._registration_id,
                    message_type=protocol.TYPE_RUNTIME_REGISTER,
                    subject=self.worker_instance_id,
                    payload=self._registration_payload(),
                )
            except RegistryRejectedError:
                raise
            except AdapterError as exc:
                raise RegistryUnavailableError(message=str(exc)) from exc
            self._registered = True
            self._sequence = 0

        self._sequence += 1
        heartbeat_id = f"heartbeat-{self.worker_instance_id}-{self._sequence}"
        resources = payload.resources if isinstance(payload.resources, Mapping) else {}
        queue = resources.get("queue") if isinstance(resources, Mapping) else None
        running = queue.get("running") if isinstance(queue, Mapping) else None
        queued = queue.get("queued") if isinstance(queue, Mapping) else None
        heartbeat = protocol.build_worker_heartbeat(
            heartbeat_id=heartbeat_id,
            worker_id=self.worker_id,
            worker_instance_id=self.worker_instance_id,
            sequence=self._sequence,
            worker_status=_REGISTRY_STATUS_TO_WORKER.get(payload.status, "READY"),
            sent_at=protocol.utc_now_iso(now),
            active_execution_count=(
                running if isinstance(running, int) and not isinstance(running, bool) else None
            ),
            queued_execution_count=(
                queued if isinstance(queued, int) and not isinstance(queued, bool) else None
            ),
            load_summary=dict(resources) if resources else None,
            runtime_summary=dict(payload.capabilities or {}),
            worker_version=self.runtime_version,
        )
        try:
            await self._transport.publish(
                protocol.TOPIC_RUNTIME_HEARTBEAT,
                message_id=heartbeat_id,
                message_type=protocol.TYPE_RUNTIME_HEARTBEAT,
                subject=self.worker_instance_id,
                payload=heartbeat,
            )
        except RegistryRejectedError:
            raise
        except AdapterError as exc:
            # 心跳失败不能影响本地执行；注册身份已建立，下次 report 继续心跳。
            raise RegistryUnavailableError(message=str(exc)) from exc


@dataclass
class NeoFlowAdapterConfig:
    """NeoFlow Redis Streams 适配器配置。"""

    redis_url: str
    worker_instance_id: str
    capability_types: Sequence[str]
    worker_id: str = ""
    neotask_instance_id: str = ""
    agent_id: str = "neotask"
    agent_version: str = "1.0.0"
    runtime_version: str = ""
    contract_version: str = protocol.CONTRACT_VERSION
    prefix: str = "neoflow"
    environment: str = "development"
    consumer_group: str | None = None
    consumer_name: str | None = None
    max_stream_len: int = 10000
    max_connections: int = 16
    claim_idle_ms: int = 30000
    sandbox_support: Mapping[str, Any] | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)
    registration_expires_seconds: float | None = None
    advertised_replay_safety: str | None = None

    def __post_init__(self) -> None:
        if not self.redis_url:
            raise ValueError("redis_url must not be empty")
        if not self.worker_instance_id:
            raise ValueError("worker_instance_id must not be empty")
        capabilities = tuple(str(item) for item in self.capability_types)
        if not capabilities:
            raise ValueError("capability_types must not be empty")
        self.capability_types = capabilities
        if not self.worker_id:
            self.worker_id = self.worker_instance_id
        if not self.neotask_instance_id:
            self.neotask_instance_id = self.worker_instance_id
        if not self.runtime_version:
            from neotask import __version__ as version

            self.runtime_version = version


class NeoFlowAdapter:
    """一次构造三个 NeoFlow 端口，共享同一 Redis Streams 传输。"""

    def __init__(self, config: NeoFlowAdapterConfig) -> None:
        self.config = config
        self.transport = RedisStreamTransport(
            config.redis_url,
            prefix=config.prefix,
            environment=config.environment,
            max_stream_len=config.max_stream_len,
            max_connections=config.max_connections,
        )
        self.task_source = NeoFlowTaskSource(
            self.transport,
            worker_instance_id=config.worker_instance_id,
            consumer_group=config.consumer_group,
            consumer_name=config.consumer_name,
            claim_idle_ms=config.claim_idle_ms,
        )
        self.event_sink = NeoFlowEventSink(
            self.transport, producer_id=f"{config.worker_instance_id}:{config.neotask_instance_id}"
        )
        self.execution_channel = NeoFlowExecutionChannel(
            self.transport,
            worker_instance_id=config.worker_instance_id,
            neotask_instance_id=config.neotask_instance_id,
        )
        self.instance_registry = NeoFlowInstanceRegistry(
            self.transport,
            worker_id=config.worker_id,
            worker_instance_id=config.worker_instance_id,
            neotask_instance_id=config.neotask_instance_id,
            agent_id=config.agent_id,
            agent_version=config.agent_version,
            capability_types=config.capability_types,
            runtime_version=config.runtime_version,
            contract_version=config.contract_version,
            sandbox_support=config.sandbox_support,
            metadata=config.metadata,
            registration_expires_seconds=config.registration_expires_seconds,
            advertised_replay_safety=config.advertised_replay_safety,
        )
