"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: redis.py
@Description: Redis Delivery State 仓储（独立键族 + 转发租约领取 Lua）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict
from typing import Any, Sequence

from neotask.flow.models import DeliveryRecord, DeliveryState
from neotask.flow.storage.base import OutboundDeliveryRepository
from neotask.utils import redis_compat

_PREFIX = "neotask:flow:delivery:"

_CLAIM_SCRIPT = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    redis.call('ZREM', KEYS[2], ARGV[1])
    return nil
end
local rec = cjson.decode(raw)
local now = tonumber(ARGV[2])
local due = false
if rec['state'] == 'pending' then
    local nr = rec['next_retry_at']
    if nr == nil or nr == cjson.null or tonumber(nr) <= now then
        due = true
    end
elseif rec['state'] == 'inflight' then
    local le = rec['lease_expires_at']
    if le ~= nil and le ~= cjson.null and tonumber(le) <= now then
        due = true
    end
end
if not due then
    return nil
end
local ttl = tonumber(ARGV[3])
rec['state'] = 'inflight'
rec['lease_owner'] = ARGV[4]
rec['lease_expires_at'] = now + ttl
rec['updated_at'] = now
local encoded = cjson.encode(rec)
redis.call('SET', KEYS[1], encoded)
redis.call('ZADD', KEYS[2], now + ttl, ARGV[1])
return encoded
"""

_SET_CURSOR_SCRIPT = """
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local target = tonumber(ARGV[1])
if target > current then
    redis.call('SET', KEYS[1], target)
end
return target
"""


def _encode_record(record: DeliveryRecord) -> str:
    data = {key: value for key, value in asdict(record).items() if value is not None}
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)


def _decode_record(raw: Any) -> DeliveryRecord | None:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if not isinstance(raw, str):
        raw = str(raw)
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    return DeliveryRecord(
        target_id=str(data["target_id"]),
        event_id=str(data["event_id"]),
        task_id=str(data["task_id"]),
        sequence=int(data["sequence"]),
        state=str(data.get("state", DeliveryState.PENDING)),
        attempt=int(data.get("attempt", 0)),
        next_retry_at=(
            float(data["next_retry_at"]) if data.get("next_retry_at") is not None else None
        ),
        lease_owner=data.get("lease_owner"),
        lease_expires_at=(
            float(data["lease_expires_at"]) if data.get("lease_expires_at") is not None else None
        ),
        last_error=data.get("last_error"),
        created_at=float(data.get("created_at", time.time())),
        updated_at=float(data.get("updated_at", time.time())),
        acked_at=(float(data["acked_at"]) if data.get("acked_at") is not None else None),
    )


class RedisOutboundDeliveryRepository(OutboundDeliveryRepository):
    """Redis 持久化 Delivery State；键族与 1.x 事件存储分离。"""

    def __init__(self, redis_url: str, *, max_connections: int = 10) -> None:
        if not redis_url:
            raise ValueError("redis_url must not be empty")
        self.redis_url = redis_url
        self.max_connections = max(1, int(max_connections))
        self._client: Any = None
        self._claim_script: Any = None
        self._cursor_script: Any = None

    async def _get_client(self) -> Any:
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True,
            )
        return self._client

    async def ensure_ready(self) -> None:
        await self._get_client()

    async def close(self) -> None:
        client = self._client
        self._client = None
        self._claim_script = None
        self._cursor_script = None
        if client is not None:
            await client.close()

    @staticmethod
    def _record_key(target_id: str, event_id: str) -> str:
        return f"{_PREFIX}{target_id}:record:{event_id}"

    @staticmethod
    def _due_key(target_id: str) -> str:
        return f"{_PREFIX}{target_id}:due"

    @staticmethod
    def _ids_key(target_id: str) -> str:
        return f"{_PREFIX}{target_id}:ids"

    @staticmethod
    def _cursor_key(target_id: str, source_key: str) -> str:
        return f"{_PREFIX}{target_id}:cursor:{source_key}"

    async def get_cursor(self, target_id: str, source_key: str) -> int:
        client = await self._get_client()
        raw = await client.get(self._cursor_key(target_id, source_key))
        try:
            return int(raw or 0)
        except (TypeError, ValueError):
            return 0

    async def set_cursor(self, target_id: str, source_key: str, sequence: int) -> None:
        client = await self._get_client()
        if self._cursor_script is None:
            self._cursor_script = client.register_script(_SET_CURSOR_SCRIPT)
        await self._cursor_script(
            keys=[self._cursor_key(target_id, source_key)],
            args=[int(sequence)],
        )

    async def create_if_absent(self, record: DeliveryRecord) -> bool:
        client = await self._get_client()
        key = self._record_key(record.target_id, record.event_id)
        created = await client.set(key, _encode_record(record), nx=True)
        if not created:
            return False
        await client.sadd(self._ids_key(record.target_id), record.event_id)
        score = (
            record.next_retry_at
            if record.state == DeliveryState.PENDING and record.next_retry_at is not None
            else 0.0
        )
        await client.zadd(self._due_key(record.target_id), {record.event_id: score})
        return True

    async def claim_due(
        self,
        target_id: str,
        *,
        owner: str,
        now: float,
        lease_ttl: float,
        limit: int,
    ) -> list[DeliveryRecord]:
        if limit <= 0:
            return []
        client = await self._get_client()
        if self._claim_script is None:
            self._claim_script = client.register_script(_CLAIM_SCRIPT)
        due = await client.zrangebyscore(
            self._due_key(target_id),
            min="-inf",
            max=now,
            start=0,
            num=max(limit * 2, limit),
        )
        claimed: list[DeliveryRecord] = []
        for event_id in due:
            raw = await self._claim_script(
                keys=[
                    self._record_key(target_id, str(event_id)),
                    self._due_key(target_id),
                ],
                args=[str(event_id), now, lease_ttl, owner],
            )
            if raw is None:
                continue
            record = _decode_record(raw)
            if record is not None:
                claimed.append(record)
            if len(claimed) >= limit:
                break
        return claimed

    async def _mutate(self, target_id: str, event_id: str, mutate) -> DeliveryRecord | None:
        client = await self._get_client()
        key = self._record_key(target_id, event_id)
        raw = await client.get(key)
        record = _decode_record(raw)
        if record is None:
            return None
        mutate(record)
        await client.set(key, _encode_record(record))
        return record

    async def mark_acked(self, target_id: str, event_ids: Sequence[str], *, now: float) -> None:
        client = await self._get_client()
        for event_id in event_ids:

            def _mark(record: DeliveryRecord) -> None:
                record.state = DeliveryState.ACKED
                record.acked_at = now
                record.updated_at = now
                record.lease_owner = None
                record.lease_expires_at = None
                record.next_retry_at = None
                record.last_error = None

            await self._mutate(target_id, event_id, _mark)
            await client.zrem(self._due_key(target_id), event_id)

    async def mark_retryable(
        self,
        target_id: str,
        event_id: str,
        *,
        code: str,
        detail: str,
        attempt: int,
        next_retry_at: float,
        now: float,
    ) -> None:
        def _mark(record: DeliveryRecord) -> None:
            record.state = DeliveryState.PENDING
            record.attempt = int(attempt)
            record.next_retry_at = float(next_retry_at)
            record.last_error = {"code": code, "detail": detail}
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now

        record = await self._mutate(target_id, event_id, _mark)
        if record is not None:
            client = await self._get_client()
            await client.zadd(self._due_key(target_id), {event_id: float(next_retry_at)})

    async def mark_dead(
        self,
        target_id: str,
        event_id: str,
        *,
        code: str,
        detail: str,
        attempt: int,
        now: float,
    ) -> None:
        def _mark(record: DeliveryRecord) -> None:
            record.state = DeliveryState.DEAD
            record.attempt = int(attempt)
            record.next_retry_at = None
            record.last_error = {"code": code, "detail": detail}
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now

        record = await self._mutate(target_id, event_id, _mark)
        if record is not None:
            client = await self._get_client()
            await client.zrem(self._due_key(target_id), event_id)

    async def requeue_dead(self, target_id: str, event_id: str, *, now: float) -> bool:
        def _mark(record: DeliveryRecord) -> None:
            record.state = DeliveryState.PENDING
            record.attempt = 0
            record.next_retry_at = None
            record.last_error = None
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now

        client = await self._get_client()
        raw = await client.get(self._record_key(target_id, event_id))
        existing = _decode_record(raw)
        if existing is None or existing.state != DeliveryState.DEAD:
            return False
        record = await self._mutate(target_id, event_id, _mark)
        if record is not None:
            await client.zadd(self._due_key(target_id), {event_id: 0.0})
            return True
        return False

    async def list_dead(self, target_id: str, *, limit: int = 100) -> list[DeliveryRecord]:
        return await self.list_records(target_id, state=DeliveryState.DEAD, limit=limit)

    async def list_records(
        self, target_id: str, *, state: str | None = None, limit: int = 1000
    ) -> list[DeliveryRecord]:
        client = await self._get_client()
        ids = await client.smembers(self._ids_key(target_id))
        if not ids:
            return []
        event_ids = sorted(str(item) for item in ids)
        keys = [self._record_key(target_id, event_id) for event_id in event_ids]
        raws = await client.mget(keys)
        records: list[DeliveryRecord] = []
        for raw in raws:
            record = _decode_record(raw)
            if record is None:
                continue
            if state is not None and record.state != state:
                continue
            records.append(record)
        records.sort(key=lambda item: (item.sequence, item.event_id))
        return records[:limit]

    async def counts(self, target_id: str) -> dict[str, int]:
        records = await self.list_records(target_id, limit=1_000_000)
        result = {
            DeliveryState.PENDING: 0,
            DeliveryState.INFLIGHT: 0,
            DeliveryState.ACKED: 0,
            DeliveryState.DEAD: 0,
        }
        for record in records:
            result[record.state] = result.get(record.state, 0) + 1
        return result
