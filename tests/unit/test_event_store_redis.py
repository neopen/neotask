"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event_store_redis.py
@Description: v1.6 Redis 事件存储单元测试（Lua 原子写、容量、游标、重试与死信）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pytest

from neotask.common.constants import EventType
from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
)
from neotask.models.config import EventStoreConfig, StorageConfig
from neotask.models.event import EventDraft
from neotask.storage.factory import StorageFactory
from neotask.storage.redis import RedisEventRepository

REDIS_URL = os.environ.get(
    "TEST_REDIS_URL", "redis://127.0.0.1:6379/12"
)
EVENT_KEY_PATTERN = "neotask:events:*"


def make_draft(
    event_type=EventType.CREATED,
    task_id="task-1",
    data=None,
    timestamp=None,
):
    kwargs = {"timestamp": timestamp} if timestamp is not None else {}
    return EventDraft(event_type, task_id, data, **kwargs)


async def _clean_events(client) -> None:
    cursor = 0
    while True:
        cursor, keys = await client.scan(
            cursor=cursor, match=EVENT_KEY_PATTERN, count=500
        )
        if keys:
            await client.delete(*keys)
        if int(cursor) == 0:
            break


@asynccontextmanager
async def open_repo(*, clean=True, **config_kwargs):
    repo = RedisEventRepository(
        REDIS_URL,
        config=EventStoreConfig(enabled=True, **config_kwargs),
    )
    try:
        await repo.ensure_ready()
        client = await repo._get_client()
        await client.ping()
    except Exception:
        await repo.close()
        pytest.skip("Redis not available")
    if clean:
        await _clean_events(client)
    try:
        yield repo
    finally:
        await repo.close()


class TestRedisEventAppend:
    async def test_sequence_starts_at_one_and_persists(self):
        async with open_repo() as repo:
            records = await repo.append(
                [make_draft(task_id="t1"), make_draft(EventType.STARTED, "t1")]
            )
            assert [r.sequence for r in records] == [1, 2]
            assert [r.event_id for r in records] == ["evt_1", "evt_2"]

        async with open_repo(clean=False) as reopened:
            assert await reopened.latest_sequence() == 2
            assert await reopened.oldest_sequence() == 1
            assert [r.sequence for r in await reopened.list_after()] == [1, 2]
            appended = await reopened.append(
                [make_draft(EventType.COMPLETED, "t1")]
            )
            assert appended[0].sequence == 3

    async def test_data_round_trip(self):
        async with open_repo() as repo:
            payload = {
                "items": [1, 2],
                "when": datetime(2026, 1, 1, tzinfo=timezone.utc),
            }
            record = (await repo.append([make_draft(data=payload)]))[0]
            loaded = await repo.get(record.event_id)
            assert loaded is not None
            assert loaded.data["items"] == [1, 2]
            assert isinstance(loaded.data["when"], str)

    async def test_per_task_capacity_rejected_atomically(self):
        async with open_repo(max_events_per_task=2) as repo:
            await repo.append([make_draft(task_id="t1")])
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.append([
                    make_draft(task_id="t1"),
                    make_draft(task_id="t1"),
                ])
            assert excinfo.value.reason == "task"
            assert excinfo.value.task_id == "t1"
            assert await repo.latest_sequence() == 1
            assert len(await repo.list_after()) == 1

    async def test_total_capacity_rejects_without_partial_write(self):
        async with open_repo(max_total_events=2) as repo:
            await repo.append([
                make_draft(EventType.PROGRESS, "t1"),
                make_draft(EventType.PROGRESS, "t1"),
            ])
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.append([make_draft(EventType.PROGRESS, "t1")])
            assert excinfo.value.reason == "total"
            assert await repo.latest_sequence() == 2
            assert len(await repo.list_after()) == 2

    async def test_prune_terminal_removes_oldest_lifecycle(self):
        async with open_repo(
            max_total_events=3, overflow_policy="prune_terminal"
        ) as repo:
            await repo.append(
                [make_draft(task_id="t1") for _ in range(3)]
            )
            added = await repo.append([make_draft(EventType.STARTED, "t1")])
            assert added[0].sequence == 4
            assert [r.sequence for r in await repo.list_after(1)] == [2, 3, 4]
            with pytest.raises(EventCursorExpiredError):
                await repo.list_after(0)

    async def test_prune_terminal_insufficient_lifecycle_keeps_events(self):
        async with open_repo(
            max_total_events=3, overflow_policy="prune_terminal"
        ) as repo:
            await repo.append([
                make_draft(EventType.PROGRESS, "t1") for _ in range(3)
            ])
            with pytest.raises(EventStoreFullError):
                await repo.append([make_draft(task_id="t1")])
            assert await repo.latest_sequence() == 3
            assert len(await repo.list_after()) == 3


class TestRedisEventQueries:
    async def test_filters_limits_and_negative_cursor(self):
        async with open_repo() as repo:
            await repo.append([
                make_draft(EventType.CREATED, "a"),
                make_draft(EventType.STARTED, "a"),
                make_draft(EventType.COMPLETED, "b"),
                make_draft(EventType.PROGRESS, "b"),
            ])
            assert [r.sequence for r in await repo.list_by_task("a")] == [1, 2]
            assert [
                r.sequence
                for r in await repo.list_by_task("a", after_sequence=1)
            ] == [2]
            assert [
                r.sequence for r in await repo.list_by_task("a", limit=1)
            ] == [1]
            assert await repo.list_by_task("a", limit=0) == []
            assert [
                r.sequence
                for r in await repo.list_by_task(
                    "a", event_types=[EventType.STARTED]
                )
            ] == [2]
            assert [
                r.sequence
                for r in await repo.list_after(
                    event_types=[EventType.PROGRESS]
                )
            ] == [4]
            assert await repo.list_after(event_types=[]) == []

            with pytest.raises(ValueError):
                await repo.list_after(-1)
            with pytest.raises(ValueError):
                await repo.list_by_task("a", after_sequence=-1)

    async def test_task_cursor_expires_after_purge(self):
        async with open_repo() as repo:
            await repo.append([
                make_draft(task_id="a"),
                make_draft(task_id="a"),
                make_draft(task_id="a"),
            ])
            assert await repo.purge_task("a") == 3

            with pytest.raises(EventCursorExpiredError) as excinfo:
                await repo.list_by_task("a", after_sequence=2)
            assert excinfo.value.last_pruned_sequence == 3
            assert excinfo.value.task_id == "a"
            assert await repo.list_by_task("a", after_sequence=3) == []
            assert await repo.latest_sequence() == 3

    async def test_global_cursor_expires_after_prune(self):
        async with open_repo(
            terminal_retention_seconds=10,
            progress_retention_seconds=10,
            prune_batch_size=100,
        ) as repo:
            old = time.time() - 100
            await repo.append([
                make_draft(task_id="t1", timestamp=old) for _ in range(3)
            ])
            assert await repo.prune() == 3
            with pytest.raises(EventCursorExpiredError) as excinfo:
                await repo.list_after(0)
            assert excinfo.value.last_pruned_sequence == 3
            assert await repo.list_after(3) == []
            assert await repo.oldest_sequence() == 0
            assert await repo.latest_sequence() == 3

    async def test_retention_zero_disables_time_pruning(self):
        async with open_repo(
            terminal_retention_seconds=0,
            progress_retention_seconds=0,
        ) as repo:
            old = time.time() - 10_000
            await repo.append([
                make_draft(EventType.CREATED, "t1", timestamp=old),
                make_draft(EventType.PROGRESS, "t1", timestamp=old),
            ])
            assert await repo.prune() == 0
            assert len(await repo.list_after()) == 2

    async def test_prune_uses_class_specific_retention_and_batch(self):
        async with open_repo(
            terminal_retention_seconds=1_000,
            progress_retention_seconds=10,
            prune_batch_size=1,
        ) as repo:
            old = time.time() - 100
            await repo.append([
                make_draft(EventType.PROGRESS, "t1", timestamp=old),
                make_draft(EventType.PROGRESS, "t1", timestamp=old),
                make_draft(EventType.CREATED, "t2", timestamp=old),
            ])
            assert await repo.prune() == 1
            remaining = await repo.list_after(1)
            assert [r.event_type for r in remaining] == [
                EventType.PROGRESS,
                EventType.CREATED,
            ]
            assert await repo.prune() == 1
            remaining = await repo.list_after(2)
            assert [r.event_type for r in remaining] == [EventType.CREATED]


class TestRedisEventOffsets:
    async def test_offset_default_commit_rewind_and_bounds(self):
        async with open_repo() as repo:
            await repo.append([make_draft(task_id="t1"), make_draft(task_id="t2")])
            assert await repo.get_offset("billing") == 0
            await repo.commit_offset("billing", 2)
            assert await repo.get_offset("billing") == 2
            await repo.commit_offset("billing", 1)
            assert await repo.get_offset("billing") == 1

            with pytest.raises(ValueError):
                await repo.commit_offset("billing", 3)
            with pytest.raises(ValueError):
                await repo.commit_offset("billing", -1)
            with pytest.raises(ValueError):
                await repo.commit_offset("", 0)


class TestRedisEventDelivery:
    async def test_retry_attempts_and_due_snapshot(self):
        async with open_repo() as repo:
            record = (
                await repo.append([make_draft(task_id="t1", data={"n": 1})])
            )[0]
            now = time.time()
            assert await repo.record_delivery_failure(
                "c1", record, "boom", now - 10
            ) == 1
            assert await repo.record_delivery_failure(
                "c1", record, "boom2", now - 5
            ) == 2

            due = await repo.due_deliveries("c1", now, 10)
            assert len(due) == 1
            assert due[0].attempts == 2
            assert due[0].last_error == "boom2"
            assert due[0].record.data == {"n": 1}
            assert await repo.due_deliveries("c1", now - 100, 10) == []

            await repo.clear_delivery_failure("c1", record.event_id)
            assert await repo.due_deliveries("c1", now, 10) == []

    async def test_retry_snapshot_survives_event_purge(self):
        async with open_repo() as repo:
            record = (await repo.append([make_draft(task_id="t1")]))[0]
            now = time.time()
            await repo.record_delivery_failure("c1", record, "boom", now - 1)
            assert await repo.purge_task("t1") == 1
            due = await repo.due_deliveries("c1", now, 10)
            assert due[0].record.event_id == record.event_id

    async def test_due_deliveries_ordered_by_due_time(self):
        async with open_repo() as repo:
            records = await repo.append([
                make_draft(task_id="t1"), make_draft(task_id="t1")
            ])
            now = time.time()
            await repo.record_delivery_failure("c1", records[0], "e", now - 1)
            await repo.record_delivery_failure("c1", records[1], "e", now - 2)
            due = await repo.due_deliveries("c1", now, 10)
            assert [d.record.event_id for d in due] == [
                records[1].event_id,
                records[0].event_id,
            ]

    async def test_dead_letter_capacity_replay_and_purge(self):
        async with open_repo(max_dead_letters=2) as repo:
            records = await repo.append([
                make_draft(task_id="t1") for _ in range(3)
            ])
            await repo.move_to_dead_letter("c1", records[0], "bad")
            await repo.move_to_dead_letter("c2", records[1], "bad")
            assert await repo.count_dead_letters() == 2
            assert await repo.count_dead_letters("c1") == 1
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.move_to_dead_letter("c1", records[2], "bad")
            assert excinfo.value.reason == "dead_letter"

            await repo.move_to_dead_letter("c1", records[0], "worse")
            letters = await repo.list_dead_letters()
            assert len(letters) == 2
            by_id = {letter.event_id: letter for letter in letters}
            assert by_id[records[0].event_id].reason == "worse"

            assert await repo.replay_dead_letter(
                records[1].event_id, "c2"
            ) is True
            assert await repo.replay_dead_letter("evt_404") is False
            due = await repo.due_deliveries("c2", time.time() + 1, 10)
            assert due[0].attempts == 0
            assert due[0].record.event_id == records[1].event_id

            assert len(await repo.list_dead_letters(consumer="c1")) == 1
            assert await repo.purge_dead_letters("c1") == 1
            assert await repo.count_dead_letters() == 0
            assert await repo.purge_dead_letters() == 0

    async def test_dead_letter_snapshot_survives_event_purge(self):
        async with open_repo() as repo:
            record = (
                await repo.append([make_draft(task_id="t1", data={"k": "v"})])
            )[0]
            await repo.move_to_dead_letter("c1", record, "boom")
            await repo.purge_task("t1")

            letters = await repo.list_dead_letters()
            assert letters[0].record.data == {"k": "v"}
            assert await repo.replay_dead_letter(
                record.event_id, "c1"
            ) is True
            due = await repo.due_deliveries("c1", time.time() + 1, 10)
            assert due[0].record.data == {"k": "v"}


class TestRedisEventFactory:
    def test_redis_repository_created(self):
        repo = StorageFactory.create_event_repository(
            StorageConfig.redis("redis://127.0.0.1:6379/12"),
            EventStoreConfig(enabled=True),
        )
        assert isinstance(repo, RedisEventRepository)

    def test_missing_url_rejected(self):
        with pytest.raises(ValueError):
            StorageFactory.create_event_repository(
                StorageConfig.redis(""),
                EventStoreConfig(enabled=True),
            )
