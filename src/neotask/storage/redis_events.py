"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: redis_events.py
@Description: Redis 持久化事件存储（v1.6 可靠事件）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import json
import time
from importlib.util import find_spec
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from neotask.common.constants import redis_key
from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
)
from neotask.models.config import EventStoreConfig
from neotask.models.event import (
    EventDeadLetter,
    EventDelivery,
    EventDraft,
    EventRecord,
    event_class_for,
)
from neotask.storage.base import EventRepository
from neotask.utils import redis_compat

HAS_REDIS = find_spec("redis") is not None

#: 全局事件序号（最后分配的 sequence）与总量
_EVENT_SEQUENCE_KEY = redis_key("events:sequence")
_EVENT_COUNT_KEY = redis_key("events:count")
#: 已清理水位：清理过的最大 sequence
_EVENT_PRUNED_KEY = redis_key("events:pruned")
#: event_id -> 完整事件 JSON
_EVENT_BODY_KEY = redis_key("events:body")
#: 全局 sequence 索引：score=sequence，member=event_id
_EVENT_INDEX_KEY = redis_key("events:index")
#: 按事件类的时间索引：score=timestamp
_EVENT_TIME_LIFECYCLE_KEY = redis_key("events:time:lifecycle")
_EVENT_TIME_PROGRESS_KEY = redis_key("events:time:progress")
#: 生命周期事件序号索引：容量裁剪按最旧生命周期事件淘汰
_EVENT_LIFECYCLE_SEQ_KEY = redis_key("events:lifecycle")
#: 死信全局计数（所有消费者共享上限）；与 ``events:dlq:*`` 消费者键分开命名
_EVENT_DLQ_COUNT_KEY = redis_key("events:dlq-count")

_EVENT_TASK_PREFIX = redis_key("events:task:")
_EVENT_TASKMETA_PREFIX = redis_key("events:taskmeta:")
_EVENT_OFFSET_PREFIX = redis_key("events:offset:")
_EVENT_RETRY_PREFIX = redis_key("events:retry:")
_EVENT_RETRY_DETAIL_PREFIX = redis_key("events:retry:detail:")
_EVENT_DLQ_PREFIX = redis_key("events:dlq:")
_EVENT_DLQ_DETAIL_PREFIX = redis_key("events:dlq:detail:")

_EVENT_APPEND_LUA = """
local max_total = tonumber(ARGV[1])
local max_task = tonumber(ARGV[2])
local overflow = ARGV[3] == '1'
local task_prefix = ARGV[4]
local meta_prefix = ARGV[5]
local n = tonumber(ARGV[6])

local events = {}
local base = 6
for i = 1, n do
    local b = base + (i - 1) * 5
    events[i] = {
        slot = tonumber(ARGV[b + 1]),
        task_id = ARGV[b + 2],
        template = ARGV[b + 3],
        timestamp = tonumber(ARGV[b + 4]),
        class = ARGV[b + 5],
    }
end

local added = {}
for i = 1, n do
    local slot = events[i].slot
    local task_key = KEYS[9 + (slot - 1) * 2]
    local current = tonumber(redis.call('ZCARD', task_key) or '0')
    added[slot] = (added[slot] or 0) + 1
    if current + added[slot] > max_task then
        return {-3, events[i].task_id}
    end
end

local total = tonumber(redis.call('GET', KEYS[2]) or '0')
if total + n > max_total then
    if not overflow then
        return {-2, total}
    end
    local need = total + n - max_total
    local ids = redis.call('ZRANGE', KEYS[8], 0, need - 1)
    if #ids < need then
        return {-2, total}
    end
    local removed = {}
    for i, event_id in ipairs(ids) do
        local raw = redis.call('HGET', KEYS[4], event_id)
        if not raw then
            return {-2, total}
        end
        local decoded = cjson.decode(raw)
        removed[i] = {
            id = event_id,
            seq = tonumber(decoded.sequence),
            task_id = decoded.task_id,
            class = decoded.event_class,
        }
    end
    local max_removed = 0
    for _, item in ipairs(removed) do
        redis.call('HDEL', KEYS[4], item.id)
        redis.call('ZREM', KEYS[5], item.id)
        redis.call('ZREM', KEYS[8], item.id)
        if item.class == 'progress' then
            redis.call('ZREM', KEYS[7], item.id)
        else
            redis.call('ZREM', KEYS[6], item.id)
        end
        redis.call('ZREM', task_prefix .. item.task_id, item.id)
        local meta = meta_prefix .. item.task_id
        local pruned = tonumber(
            redis.call('HGET', meta, 'last_pruned_sequence') or '0'
        )
        if item.seq > pruned then
            redis.call('HSET', meta, 'last_pruned_sequence', item.seq)
        end
        if item.seq > max_removed then
            max_removed = item.seq
        end
    end
    total = total - #removed
    if max_removed > 0 then
        local global_pruned = tonumber(
            redis.call('GET', KEYS[3]) or '0'
        )
        if max_removed > global_pruned then
            redis.call('SET', KEYS[3], max_removed)
        end
    end
    if total + n > max_total then
        return {-2, total}
    end
end

local last = redis.call('INCRBY', KEYS[1], n)
local start = last - n + 1
local result = {}
for i = 1, n do
    local seq = start + i - 1
    local event_id = 'evt_' .. seq
    local ev = events[i]
    local body = '{"event_id":"evt_' .. seq .. '","sequence":' .. seq ..
        ',' .. string.sub(ev.template, 2)
    redis.call('HSET', KEYS[4], event_id, body)
    redis.call('ZADD', KEYS[5], seq, event_id)
    if ev.class == 'progress' then
        redis.call('ZADD', KEYS[7], ev.timestamp, event_id)
    else
        redis.call('ZADD', KEYS[6], ev.timestamp, event_id)
        redis.call('ZADD', KEYS[8], seq, event_id)
    end
    local task_key = KEYS[9 + (ev.slot - 1) * 2]
    local meta_key = KEYS[10 + (ev.slot - 1) * 2]
    redis.call('ZADD', task_key, seq, event_id)
    if redis.call('HEXISTS', meta_key, 'last_pruned_sequence') == 0 then
        redis.call('HSET', meta_key, 'last_pruned_sequence', 0)
    end
    result[i] = seq
end
redis.call('SET', KEYS[2], total + n)
return result
"""

_EVENT_REMOVE_LUA = """
local task_prefix = ARGV[1]
local meta_prefix = ARGV[2]
local n = tonumber(ARGV[3])
local base = 3
local removed = 0
local max_pruned = 0
local per_task = {}
for i = 1, n do
    local b = base + (i - 1) * 4
    local event_id = ARGV[b + 1]
    local seq = tonumber(ARGV[b + 2])
    local task_id = ARGV[b + 3]
    local class = ARGV[b + 4]
    local hit = redis.call('HDEL', KEYS[1], event_id)
    if hit > 0 then
        removed = removed + 1
        redis.call('ZREM', KEYS[2], event_id)
        if class == 'progress' then
            redis.call('ZREM', KEYS[4], event_id)
        else
            redis.call('ZREM', KEYS[3], event_id)
        end
        redis.call('ZREM', KEYS[5], event_id)
        redis.call('ZREM', task_prefix .. task_id, event_id)
        local previous = per_task[task_id] or 0
        if seq > previous then
            per_task[task_id] = seq
        end
        if seq > max_pruned then
            max_pruned = seq
        end
    end
end
for task_id, seq in pairs(per_task) do
    local meta = meta_prefix .. task_id
    local old = tonumber(
        redis.call('HGET', meta, 'last_pruned_sequence') or '0'
    )
    if seq > old then
        redis.call('HSET', meta, 'last_pruned_sequence', seq)
    end
end
if removed > 0 then
    local total = tonumber(redis.call('GET', KEYS[6]) or '0')
    redis.call('SET', KEYS[6], math.max(0, total - removed))
end
if max_pruned > 0 then
    local pruned = tonumber(redis.call('GET', KEYS[7]) or '0')
    if max_pruned > pruned then
        redis.call('SET', KEYS[7], max_pruned)
    end
end
return removed
"""

_EVENT_RETRY_FAIL_LUA = """
local attempts = redis.call('HINCRBY', KEYS[2], ARGV[1] .. ':attempts', 1)
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[2], ARGV[1] .. ':error', ARGV[3])
redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
return attempts
"""

_EVENT_RETRY_CLEAR_LUA = """
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call(
    'HDEL', KEYS[2], ARGV[1], ARGV[1] .. ':attempts', ARGV[1] .. ':error'
)
return 1
"""

_EVENT_MOVE_TO_DLQ_LUA = """
local existing = redis.call('ZSCORE', KEYS[3], ARGV[1])
local total = tonumber(redis.call('GET', KEYS[5]) or '0')
if not existing and total >= tonumber(ARGV[5]) then
    return -1
end
local attempts = tonumber(
    redis.call('HGET', KEYS[2], ARGV[1] .. ':attempts') or '0'
)
if attempts < 1 then
    attempts = 1
end
redis.call('ZADD', KEYS[3], ARGV[4], ARGV[1])
redis.call('HSET', KEYS[4], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[4], ARGV[1] .. ':attempts', attempts)
redis.call('HSET', KEYS[4], ARGV[1] .. ':reason', ARGV[3])
redis.call('HSET', KEYS[4], ARGV[1] .. ':created_at', ARGV[4])
if not existing then
    redis.call('INCR', KEYS[5])
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call(
    'HDEL', KEYS[2], ARGV[1], ARGV[1] .. ':attempts', ARGV[1] .. ':error'
)
return attempts
"""

_EVENT_REPLAY_DLQ_LUA = """
local raw = redis.call('HGET', KEYS[2], ARGV[1])
if not raw then
    return 0
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call(
    'HDEL', KEYS[2], ARGV[1], ARGV[1] .. ':attempts',
    ARGV[1] .. ':reason', ARGV[1] .. ':created_at'
)
local total = tonumber(redis.call('GET', KEYS[5]) or '0')
redis.call('SET', KEYS[5], math.max(0, total - 1))
redis.call('HSET', KEYS[4], ARGV[1], raw)
redis.call('HSET', KEYS[4], ARGV[1] .. ':attempts', 0)
redis.call('HSET', KEYS[4], ARGV[1] .. ':error', '')
redis.call('ZADD', KEYS[3], ARGV[2], ARGV[1])
return 1
"""

_EVENT_PURGE_DLQ_LUA = """
local total = tonumber(redis.call('ZCARD', KEYS[1]) or '0')
if total > 0 then
    local counter = tonumber(redis.call('GET', KEYS[3]) or '0')
    redis.call('DEL', KEYS[1], KEYS[2])
    redis.call('SET', KEYS[3], math.max(0, counter - total))
end
return total
"""


def _event_json(record: EventRecord) -> str:
    """事件快照 JSON；用于重试/死信在事件本体清理后继续投递"""
    return json.dumps(record.to_dict(), ensure_ascii=False, default=str)


def _event_from_raw(raw: Any) -> Optional[EventRecord]:
    if not raw:
        return None
    try:
        return EventRecord.from_dict(json.loads(raw))
    except (TypeError, ValueError, KeyError):
        return None


class RedisEventRepository(EventRepository):
    """Redis 持久化事件存储（v1.6）。

    以 ``events:*`` 键族记录全局序号、事件本体、查询索引、位点、重试与死信。
    容量检查与追加在单条 Lua 内完成，脚本失败不产生部分写入；单机模式下
    容量裁剪会按事件归属动态访问任务索引键，不做 Cluster 跨槽保证。
    """

    def __init__(
            self,
            redis_url: str,
            max_connections: int = 10,
            *,
            config: Optional[EventStoreConfig] = None,
    ):
        self.redis_url = redis_url
        self.max_connections = max_connections
        self.config = config or EventStoreConfig(enabled=True)
        self._client: Optional[Any] = None
        self._append_script: Optional[Any] = None
        self._remove_script: Optional[Any] = None
        self._retry_fail_script: Optional[Any] = None
        self._retry_clear_script: Optional[Any] = None
        self._move_dlq_script: Optional[Any] = None
        self._replay_dlq_script: Optional[Any] = None
        self._purge_dlq_script: Optional[Any] = None

    async def _get_client(self) -> Any:
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True,
            )
        return self._client

    async def ensure_ready(self) -> None:
        """建立连接即可；事件键按需惰性创建"""
        await self._get_client()

    async def append(self, drafts: Sequence[EventDraft]) -> List[EventRecord]:
        """原子追加一批事件；容量不足时不产生部分写入。"""
        items = self._validate_drafts(drafts)
        if not items:
            return []
        client = await self._get_client()
        script = self._append_script
        if script is None:
            script = client.register_script(_EVENT_APPEND_LUA)
            self._append_script = script

        slots: Dict[str, int] = {}
        task_keys: List[str] = []
        for draft in items:
            if draft.task_id not in slots:
                slots[draft.task_id] = len(slots) + 1
                task_keys.extend([
                    _EVENT_TASK_PREFIX + draft.task_id,
                    _EVENT_TASKMETA_PREFIX + draft.task_id,
                ])

        keys = [
            _EVENT_SEQUENCE_KEY,
            _EVENT_COUNT_KEY,
            _EVENT_PRUNED_KEY,
            _EVENT_BODY_KEY,
            _EVENT_INDEX_KEY,
            _EVENT_TIME_LIFECYCLE_KEY,
            _EVENT_TIME_PROGRESS_KEY,
            _EVENT_LIFECYCLE_SEQ_KEY,
            *task_keys,
        ]
        args: List[Any] = [
            self.config.max_total_events,
            self.config.max_events_per_task,
            "1" if self.config.overflow_policy == "prune_terminal" else "0",
            _EVENT_TASK_PREFIX,
            _EVENT_TASKMETA_PREFIX,
            len(items),
        ]
        for draft in items:
            template = {
                "event_type": draft.event_type,
                "task_id": draft.task_id,
                "timestamp": draft.timestamp,
                "node_id": draft.node_id,
                "schema_version": draft.schema_version,
                "data": draft.data,
                "event_class": event_class_for(draft.event_type),
            }
            args.extend([
                slots[draft.task_id],
                draft.task_id,
                json.dumps(template, ensure_ascii=False, default=str),
                draft.timestamp,
                event_class_for(draft.event_type),
            ])

        raw = await script(keys=keys, args=args)
        if raw and isinstance(raw, list) and raw and raw[0] == -2:
            raise EventStoreFullError("total", self.config.max_total_events)
        if raw and isinstance(raw, list) and raw and raw[0] == -3:
            raise EventStoreFullError(
                "task",
                self.config.max_events_per_task,
                task_id=str(raw[1]),
            )
        sequences = [int(value) for value in raw]
        return [
            draft.to_record(sequence).clone()
            for draft, sequence in zip(items, sequences)
        ]

    async def list_by_task(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """按任务查询事件；游标早于该任务清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None
        if wanted is not None and not wanted:
            return []

        client = await self._get_client()
        task_key = _EVENT_TASK_PREFIX + task_id
        records = await self._collect_records(
            client, task_key, after_sequence, limit, wanted
        )

        row = await client.hget(
            _EVENT_TASKMETA_PREFIX + task_id, "last_pruned_sequence"
        )
        watermark = int(row) if row is not None else 0
        if after_sequence < watermark:
            entries = await client.zrange(task_key, 0, 0, withscores=True)
            oldest = int(entries[0][1]) if entries else watermark + 1
            raise EventCursorExpiredError(
                after_sequence,
                oldest,
                last_pruned_sequence=watermark,
                task_id=task_id,
            )
        return records

    async def list_after(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """跨任务查询事件；游标早于全局清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None
        if wanted is not None and not wanted:
            return []

        client = await self._get_client()
        records = await self._collect_records(
            client, _EVENT_INDEX_KEY, after_sequence, limit, wanted
        )

        row = await client.get(_EVENT_PRUNED_KEY)
        watermark = int(row) if row is not None else 0
        if after_sequence < watermark:
            entries = await client.zrange(
                _EVENT_INDEX_KEY, 0, 0, withscores=True
            )
            oldest = int(entries[0][1]) if entries else watermark + 1
            raise EventCursorExpiredError(
                after_sequence,
                oldest,
                last_pruned_sequence=watermark,
            )
        return records

    async def _collect_records(
            self,
            client: Any,
            index_key: str,
            after_sequence: int,
            limit: int,
            wanted: Optional[set],
    ) -> List[EventRecord]:
        """按序号翻页取事件；event_types 过滤在分页内完成，避免漏取"""
        records: List[EventRecord] = []
        cursor = after_sequence
        chunk = max(50, min(200, limit))
        while len(records) < limit:
            entries = await client.zrangebyscore(
                index_key,
                f"({cursor}",
                "+inf",
                start=0,
                num=chunk,
                withscores=True,
            )
            if not entries:
                break
            ids = [member for member, _ in entries]
            raws = await client.hmget(_EVENT_BODY_KEY, ids)
            for (_, score), raw in zip(entries, raws):
                cursor = int(float(score))
                record = _event_from_raw(raw)
                if record is None:
                    continue
                if wanted is not None and record.event_type not in wanted:
                    continue
                records.append(record)
                if len(records) >= limit:
                    break
            if len(entries) < chunk:
                break
        return records

    async def get(self, event_id: str) -> Optional[EventRecord]:
        """按事件 ID 读取；不存在返回 None。"""
        client = await self._get_client()
        return _event_from_raw(await client.hget(_EVENT_BODY_KEY, event_id))

    async def latest_sequence(self) -> int:
        """已分配的最大序号；清理不改变该值。"""
        client = await self._get_client()
        row = await client.get(_EVENT_SEQUENCE_KEY)
        return int(row) if row is not None else 0

    async def oldest_sequence(self) -> int:
        """当前仍保留的最小序号；空存储返回 0。"""
        client = await self._get_client()
        entries = await client.zrange(_EVENT_INDEX_KEY, 0, 0, withscores=True)
        return int(entries[0][1]) if entries else 0

    async def prune(self) -> int:
        """按保留策略清理单批事件，并清理过期死信。"""
        client = await self._get_client()
        now = time.time()
        batch = max(1, int(self.config.prune_batch_size))
        lifecycle = self.config.terminal_retention_seconds
        progress = self.config.progress_retention_seconds

        entries: List[Tuple[Any, float]] = []
        if lifecycle > 0:
            entries.extend(await client.zrangebyscore(
                _EVENT_TIME_LIFECYCLE_KEY,
                "-inf",
                now - lifecycle,
                start=0,
                num=batch,
                withscores=True,
            ))
        if progress > 0:
            entries.extend(await client.zrangebyscore(
                _EVENT_TIME_PROGRESS_KEY,
                "-inf",
                now - progress,
                start=0,
                num=batch,
                withscores=True,
            ))
        entries.sort(key=lambda item: float(item[1]))
        expired = [member for member, _ in entries[:batch]]

        removed = 0
        if expired:
            raws = await client.hmget(_EVENT_BODY_KEY, expired)
            items = [
                (
                    event_id,
                    record.sequence,
                    record.task_id,
                    record.event_class,
                )
                for event_id, raw in zip(expired, raws)
                if (record := _event_from_raw(raw)) is not None
            ]
            removed = await self._remove_events(client, items)

        retention = self.config.dead_letter_retention_seconds
        if retention > 0:
            await self._prune_dead_letters(client, now - retention)
        return removed

    async def purge_task(self, task_id: str) -> int:
        """删除某任务的全部事件并推进该任务清理水位。"""
        client = await self._get_client()
        task_key = _EVENT_TASK_PREFIX + task_id
        entries = await client.zrange(task_key, 0, -1, withscores=True)
        if not entries:
            return 0
        ids = [member for member, _ in entries]
        raws = await client.hmget(_EVENT_BODY_KEY, ids)
        items = [
            (event_id, record.sequence, record.task_id, record.event_class)
            for event_id, raw in zip(ids, raws)
            if (record := _event_from_raw(raw)) is not None
        ]
        return await self._remove_events(client, items)

    async def get_offset(self, consumer: str) -> int:
        """读取消费者位点；未提交返回 0。"""
        self._require_consumer(consumer)
        client = await self._get_client()
        row = await client.get(_EVENT_OFFSET_PREFIX + consumer)
        return int(row) if row is not None else 0

    async def commit_offset(self, consumer: str, sequence: int) -> None:
        """提交消费者位点；允许回退，但不得越过已分配的最大序号。"""
        self._require_consumer(consumer)
        if sequence < 0:
            raise ValueError("sequence must be >= 0")
        client = await self._get_client()
        latest = await client.get(_EVENT_SEQUENCE_KEY)
        if int(latest or 0) < sequence:
            raise ValueError(
                "cannot commit offset beyond latest event sequence"
            )
        await client.set(_EVENT_OFFSET_PREFIX + consumer, int(sequence))

    async def record_delivery_failure(
            self,
            consumer: str,
            record: EventRecord,
            error: str,
            next_attempt_at: float,
    ) -> int:
        """记录一次失败并返回累计失败次数；保留完整事件快照。"""
        self._require_consumer(consumer)
        next_at = float(next_attempt_at)
        if next_at < 0:
            raise ValueError("next_attempt_at must be >= 0")
        client = await self._get_client()
        script = self._retry_fail_script
        if script is None:
            script = client.register_script(_EVENT_RETRY_FAIL_LUA)
            self._retry_fail_script = script
        attempts = await script(
            keys=[
                _EVENT_RETRY_PREFIX + consumer,
                _EVENT_RETRY_DETAIL_PREFIX + consumer,
            ],
            args=[
                record.event_id,
                _event_json(record),
                str(error),
                next_at,
            ],
        )
        return int(attempts)

    async def due_deliveries(
            self,
            consumer: str,
            now: float,
            limit: int,
    ) -> List[EventDelivery]:
        """返回已到期的重投快照，按到期时间与序号升序。"""
        self._require_consumer(consumer)
        limit = int(limit)
        if limit <= 0:
            return []
        client = await self._get_client()
        detail_key = _EVENT_RETRY_DETAIL_PREFIX + consumer
        entries = await client.zrangebyscore(
            _EVENT_RETRY_PREFIX + consumer,
            "-inf",
            float(now),
            start=0,
            num=limit,
            withscores=True,
        )
        deliveries: List[EventDelivery] = []
        for event_id, score in entries:
            fields = await client.hmget(
                detail_key,
                [event_id, event_id + ":attempts", event_id + ":error"],
            )
            record = _event_from_raw(fields[0])
            if record is None:
                continue
            deliveries.append(EventDelivery(
                record=record,
                attempts=int(fields[1] or 0),
                last_error=fields[2] or "",
                next_attempt_at=float(score),
            ))
        deliveries.sort(
            key=lambda item: (
                item.next_attempt_at,
                item.record.sequence,
            )
        )
        return deliveries

    async def clear_delivery_failure(self, consumer: str, event_id: str) -> None:
        """清除指定事件的重试记录。"""
        self._require_consumer(consumer)
        client = await self._get_client()
        script = self._retry_clear_script
        if script is None:
            script = client.register_script(_EVENT_RETRY_CLEAR_LUA)
            self._retry_clear_script = script
        await script(
            keys=[
                _EVENT_RETRY_PREFIX + consumer,
                _EVENT_RETRY_DETAIL_PREFIX + consumer,
            ],
            args=[event_id],
        )

    async def move_to_dead_letter(
            self,
            consumer: str,
            record: EventRecord,
            reason: str,
    ) -> None:
        """移入死信；死信总量达到配置上限时抛容量错误。"""
        self._require_consumer(consumer)
        client = await self._get_client()
        script = self._move_dlq_script
        if script is None:
            script = client.register_script(_EVENT_MOVE_TO_DLQ_LUA)
            self._move_dlq_script = script
        result = await script(
            keys=[
                _EVENT_RETRY_PREFIX + consumer,
                _EVENT_RETRY_DETAIL_PREFIX + consumer,
                _EVENT_DLQ_PREFIX + consumer,
                _EVENT_DLQ_DETAIL_PREFIX + consumer,
                _EVENT_DLQ_COUNT_KEY,
            ],
            args=[
                record.event_id,
                _event_json(record),
                str(reason),
                time.time(),
                self.config.max_dead_letters,
            ],
        )
        if int(result) == -1:
            raise EventStoreFullError(
                "dead_letter",
                self.config.max_dead_letters,
                consumer=consumer,
            )

    async def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ) -> List[EventDeadLetter]:
        """分页查询死信；``consumer`` 为空时跨消费者查询。"""
        if consumer is not None:
            self._require_consumer(consumer)
        if offset < 0:
            raise ValueError("offset must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        client = await self._get_client()
        consumers = (
            [consumer]
            if consumer is not None
            else await self._scan_dlq_consumers(client)
        )
        letters: List[EventDeadLetter] = []
        for name in consumers:
            letters.extend(await self._load_dead_letters(client, name))
        letters.sort(
            key=lambda item: (
                item.created_at,
                item.sequence,
                item.consumer,
            )
        )
        return letters[offset:offset + limit]

    async def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回重试队列，等待下一次投递。"""
        if consumer is not None:
            self._require_consumer(consumer)
        client = await self._get_client()
        if consumer is None:
            for name in await self._scan_dlq_consumers(client):
                if await client.zscore(
                    _EVENT_DLQ_PREFIX + name, event_id
                ) is not None:
                    consumer = name
                    break
            if consumer is None:
                return False

        script = self._replay_dlq_script
        if script is None:
            script = client.register_script(_EVENT_REPLAY_DLQ_LUA)
            self._replay_dlq_script = script
        result = await script(
            keys=[
                _EVENT_DLQ_PREFIX + consumer,
                _EVENT_DLQ_DETAIL_PREFIX + consumer,
                _EVENT_RETRY_PREFIX + consumer,
                _EVENT_RETRY_DETAIL_PREFIX + consumer,
                _EVENT_DLQ_COUNT_KEY,
            ],
            args=[event_id, time.time()],
        )
        return int(result) == 1

    async def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除死信；``consumer`` 为空时删除全部消费者的死信。"""
        if consumer is not None:
            self._require_consumer(consumer)
        client = await self._get_client()
        consumers = (
            [consumer]
            if consumer is not None
            else await self._scan_dlq_consumers(client)
        )
        script = self._purge_dlq_script
        if script is None:
            script = client.register_script(_EVENT_PURGE_DLQ_LUA)
            self._purge_dlq_script = script
        total = 0
        for name in consumers:
            total += int(await script(
                keys=[
                    _EVENT_DLQ_PREFIX + name,
                    _EVENT_DLQ_DETAIL_PREFIX + name,
                    _EVENT_DLQ_COUNT_KEY,
                ],
            ))
        return total

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()
            self._client = None
        self._append_script = None
        self._remove_script = None
        self._retry_fail_script = None
        self._retry_clear_script = None
        self._move_dlq_script = None
        self._replay_dlq_script = None
        self._purge_dlq_script = None

    async def _remove_events(
            self,
            client: Any,
            items: Sequence[Tuple[str, int, str, str]],
    ) -> int:
        """删除事件并回写总量、任务/全局清理水位"""
        if not items:
            return 0
        script = self._remove_script
        if script is None:
            script = client.register_script(_EVENT_REMOVE_LUA)
            self._remove_script = script
        args: List[Any] = [
            _EVENT_TASK_PREFIX,
            _EVENT_TASKMETA_PREFIX,
            len(items),
        ]
        for event_id, sequence, task_id, event_class in items:
            args.extend([event_id, sequence, task_id, event_class])
        return int(await script(
            keys=[
                _EVENT_BODY_KEY,
                _EVENT_INDEX_KEY,
                _EVENT_TIME_LIFECYCLE_KEY,
                _EVENT_TIME_PROGRESS_KEY,
                _EVENT_LIFECYCLE_SEQ_KEY,
                _EVENT_COUNT_KEY,
                _EVENT_PRUNED_KEY,
            ],
            args=args,
        ))

    async def _scan_dlq_consumers(self, client: Any) -> List[str]:
        consumers: List[str] = []
        cursor = 0
        while True:
            cursor, keys = await client.scan(
                cursor=cursor, match=_EVENT_DLQ_PREFIX + "*", count=200
            )
            for key in keys:
                suffix = key[len(_EVENT_DLQ_PREFIX):]
                if suffix.startswith("detail:"):
                    continue
                consumers.append(suffix)
            if int(cursor) == 0:
                break
        return consumers

    async def _load_dead_letters(
            self,
            client: Any,
            consumer: str,
    ) -> List[EventDeadLetter]:
        detail_key = _EVENT_DLQ_DETAIL_PREFIX + consumer
        entries = await client.zrange(
            _EVENT_DLQ_PREFIX + consumer, 0, -1, withscores=True
        )
        letters: List[EventDeadLetter] = []
        for event_id, score in entries:
            fields = await client.hmget(
                detail_key,
                [
                    event_id,
                    event_id + ":attempts",
                    event_id + ":reason",
                    event_id + ":created_at",
                ],
            )
            record = _event_from_raw(fields[0])
            if record is None:
                continue
            letters.append(EventDeadLetter(
                consumer=consumer,
                event_id=event_id,
                sequence=record.sequence,
                attempts=int(fields[1] or 0),
                reason=fields[2] or "",
                created_at=float(fields[3] or score),
                record=record,
            ))
        return letters

    async def _prune_dead_letters(self, client: Any, cutoff: float) -> None:
        for consumer in await self._scan_dlq_consumers(client):
            expired = await client.zrangebyscore(
                _EVENT_DLQ_PREFIX + consumer, "-inf", cutoff
            )
            if not expired:
                continue
            for start in range(0, len(expired), 500):
                chunk = expired[start:start + 500]
                fields: List[str] = []
                for event_id in chunk:
                    fields.extend([
                        event_id,
                        event_id + ":attempts",
                        event_id + ":reason",
                        event_id + ":created_at",
                    ])
                pipe = client.pipeline(transaction=True)
                pipe.zrem(_EVENT_DLQ_PREFIX + consumer, *chunk)
                pipe.hdel(_EVENT_DLQ_DETAIL_PREFIX + consumer, *fields)
                pipe.decrby(_EVENT_DLQ_COUNT_KEY, len(chunk))
                await pipe.execute()

    @staticmethod
    def _validate_drafts(drafts: Sequence[EventDraft]) -> List[EventDraft]:
        items = list(drafts)
        for draft in items:
            if not isinstance(draft, EventDraft):
                raise TypeError("drafts must contain EventDraft instances")
        return items

    @staticmethod
    def _require_consumer(consumer: str) -> None:
        if not isinstance(consumer, str) or not consumer:
            raise ValueError("consumer must be a non-empty string")
