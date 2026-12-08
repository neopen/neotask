"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_redis_atomic_events.py
@Description: Redis 任务写入与持久化事件的原子性测试（v1.6 任务脚本内嵌事件）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import os
from contextlib import asynccontextmanager

import pytest

from neotask.common.constants import EventType
from neotask.common.constants import redis_key
from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
    UnsupportedFeatureError,
)
from neotask.models.config import EventStoreConfig
from neotask.models.event import EventDraft
from neotask.models.task import Task, TaskStatus
from neotask.storage.memory import MemoryEventRepository
from neotask.storage.redis import RedisEventRepository, RedisTaskRepository

REDIS_URL = os.environ.get(
    "TEST_REDIS_URL", "redis://127.0.0.1:6379/12"
)
EVENT_KEY_PATTERN = "neotask:events:*"
TASK_KEY_PATTERN = "neotask:task:atomic-*"


def make_draft(event_type=EventType.CREATED, task_id="task-1", data=None):
    return EventDraft(event_type, task_id, data)


def make_task(task_id, status=TaskStatus.PENDING):
    task = Task(task_id=task_id, data={"k": task_id})
    task.status = status
    return task


async def _clean(client, pattern):
    cursor = 0
    while True:
        cursor, keys = await client.scan(
            cursor=cursor, match=pattern, count=500
        )
        if keys:
            await client.delete(*keys)
        if int(cursor) == 0:
            break


@asynccontextmanager
async def open_repos(**config_kwargs):
    """任务仓储 + 事件仓储（已装配），测试前后清理本用例的键"""
    event_repo = RedisEventRepository(
        REDIS_URL,
        config=EventStoreConfig(enabled=True, **config_kwargs),
    )
    task_repo = RedisTaskRepository(REDIS_URL)
    task_repo.attach_event_repository(event_repo)
    try:
        await event_repo.ensure_ready()
        client = await event_repo._get_client()
        await client.ping()
    except Exception:
        await task_repo.close()
        await event_repo.close()
        pytest.skip("Redis not available")
    await _clean(client, EVENT_KEY_PATTERN)
    await _clean(client, TASK_KEY_PATTERN)
    try:
        yield task_repo, event_repo
    finally:
        await task_repo.close()
        await event_repo.close()


class TestRedisTaskEventsAtomic:
    async def test_created_event_committed_with_enqueue(self):
        async with open_repos() as (task_repo, event_repo):
            task = make_task("atomic-1")
            queued = await task_repo.save_if_absent_and_enqueue(
                task, 10, events=(make_draft(task_id="atomic-1"),)
            )
            assert queued is True
            stored = await task_repo.get("atomic-1")
            assert stored is not None
            records = await event_repo.list_by_task("atomic-1")
            assert [r.event_type for r in records] == [EventType.CREATED]
            assert records[0].data is None

    async def test_cas_failure_does_not_append_event(self):
        async with open_repos() as (task_repo, event_repo):
            task = make_task("atomic-2")
            await task_repo.save_if_absent(task)
            task.status = TaskStatus.RUNNING
            assert await task_repo.save_fields_if_status(
                task, ("status",), TaskStatus.PENDING,
                events=(make_draft(EventType.STARTED, "atomic-2"),),
            ) is True
            assert await task_repo.save_fields_if_status(
                task, ("status",), TaskStatus.PENDING,
                events=(make_draft(EventType.STARTED, "atomic-2"),),
            ) is False
            records = await event_repo.list_by_task("atomic-2")
            assert [r.event_type for r in records] == [EventType.STARTED]

    async def test_delete_appends_event_only_for_existing_task(self):
        async with open_repos() as (task_repo, event_repo):
            await task_repo.save_if_absent(make_task("atomic-3"))
            assert await task_repo.delete(
                "atomic-3", events=(make_draft(EventType.DELETED, "atomic-3"),)
            ) is True
            assert await task_repo.delete(
                "atomic-ghost",
                events=(make_draft(EventType.DELETED, "atomic-ghost"),),
            ) is False
            assert await task_repo.get("atomic-3") is None
            records = await event_repo.list_by_task("atomic-3")
            assert [r.event_type for r in records] == [EventType.DELETED]
            assert await event_repo.list_by_task("atomic-ghost") == []

    async def test_save_overwrite_appends_event(self):
        async with open_repos() as (task_repo, event_repo):
            task = make_task("atomic-4")
            await task_repo.save(task)
            task.status = TaskStatus.RUNNING
            await task_repo.save(
                task, events=(make_draft(EventType.STARTED, "atomic-4"),)
            )
            stored = await task_repo.get("atomic-4")
            assert stored.status == TaskStatus.RUNNING
            records = await event_repo.list_by_task("atomic-4")
            assert [r.event_type for r in records] == [EventType.STARTED]

    async def test_save_batch_appends_only_new_task_events(self):
        async with open_repos() as (task_repo, event_repo):
            existing = make_task("atomic-5")
            await task_repo.save_if_absent(existing)
            tasks = [make_task("atomic-5"), make_task("atomic-6")]
            saved = await task_repo.save_batch(
                tasks,
                events=(
                    make_draft(task_id="atomic-5"),
                    make_draft(task_id="atomic-6"),
                ),
            )
            assert saved == ["atomic-6"]
            assert await event_repo.list_by_task("atomic-5") == []
            records = await event_repo.list_by_task("atomic-6")
            assert [r.event_type for r in records] == [EventType.CREATED]

    async def test_batch_capacity_full_writes_nothing(self):
        async with open_repos(max_total_events=1) as (task_repo, event_repo):
            tasks = [make_task("atomic-7"), make_task("atomic-8")]
            with pytest.raises(EventStoreFullError) as excinfo:
                await task_repo.save_batch(
                    tasks,
                    events=(
                        make_draft(task_id="atomic-7"),
                        make_draft(task_id="atomic-8"),
                    ),
                )
            assert excinfo.value.reason == "total"
            assert await task_repo.get("atomic-7") is None
            assert await task_repo.get("atomic-8") is None
            assert await event_repo.latest_sequence() == 0

    async def test_total_capacity_full_leaves_task_unwritten(self):
        async with open_repos(max_total_events=1) as (task_repo, event_repo):
            await event_repo.append([make_draft(task_id="atomic-seed")])
            with pytest.raises(EventStoreFullError) as excinfo:
                await task_repo.save_if_absent_and_enqueue(
                    make_task("atomic-9"), 10,
                    events=(make_draft(task_id="atomic-9"),),
                )
            assert excinfo.value.reason == "total"
            assert await task_repo.get("atomic-9") is None
            assert await event_repo.latest_sequence() == 1

    async def test_per_task_capacity_full_leaves_state_unchanged(self):
        async with open_repos(max_events_per_task=1) as (task_repo, event_repo):
            task = make_task("atomic-10")
            await task_repo.save_if_absent(task)
            await event_repo.append([make_draft(task_id="atomic-10")])
            task.status = TaskStatus.RUNNING
            with pytest.raises(EventStoreFullError) as excinfo:
                await task_repo.save_fields_if_status(
                    task, ("status",), TaskStatus.PENDING,
                    events=(make_draft(EventType.STARTED, "atomic-10"),),
                )
            assert excinfo.value.reason == "task"
            assert excinfo.value.task_id == "atomic-10"
            stored = await task_repo.get("atomic-10")
            assert stored.status == TaskStatus.PENDING
            assert await event_repo.latest_sequence() == 1

    async def test_overflow_prunes_oldest_lifecycle_event(self):
        async with open_repos(
            max_total_events=2, overflow_policy="prune_terminal"
        ) as (task_repo, event_repo):
            await event_repo.append([make_draft(task_id="atomic-old")])
            await event_repo.append(
                [make_draft(EventType.STARTED, "atomic-old")]
            )
            await task_repo.save_if_absent(
                make_task("atomic-11"),
                events=(make_draft(task_id="atomic-11"),),
            )
            assert await task_repo.get("atomic-11") is not None
            records = await event_repo.list_after(1)
            assert [r.sequence for r in records] == [2, 3]
            with pytest.raises(EventCursorExpiredError):
                await event_repo.list_after(0)

    async def test_plain_scripts_still_work_without_events(self):
        async with open_repos() as (task_repo, event_repo):
            await task_repo.save_if_absent(make_task("atomic-12"))
            await task_repo.save_batch([make_task("atomic-13")])
            assert await task_repo.get("atomic-12") is not None
            assert await task_repo.get("atomic-13") is not None
            assert await event_repo.latest_sequence() == 0

    async def test_batch_enqueue_appends_only_new_task_events(self):
        async with open_repos() as (task_repo, event_repo):
            await task_repo.save_if_absent(make_task("atomic-16"))
            tasks = [make_task("atomic-16"), make_task("atomic-17")]
            saved_ids, queued = await task_repo.save_batch_if_absent_and_enqueue(
                tasks, 10,
                events=(
                    make_draft(task_id="atomic-16"),
                    make_draft(task_id="atomic-17"),
                ),
            )
            assert saved_ids == ["atomic-17"]
            assert queued == [True]
            assert await event_repo.list_by_task("atomic-16") == []
            records = await event_repo.list_by_task("atomic-17")
            assert [r.event_type for r in records] == [EventType.CREATED]

    async def test_batch_enqueue_capacity_full_writes_nothing(self):
        async with open_repos(max_total_events=1) as (task_repo, event_repo):
            tasks = [make_task("atomic-18"), make_task("atomic-19")]
            with pytest.raises(EventStoreFullError):
                await task_repo.save_batch_if_absent_and_enqueue(
                    tasks, 10,
                    events=(
                        make_draft(task_id="atomic-18"),
                        make_draft(task_id="atomic-19"),
                    ),
                )
            assert await task_repo.get("atomic-18") is None
            assert await task_repo.get("atomic-19") is None
            client = await event_repo._get_client()
            assert await client.zscore(
                redis_key("queue:priority"), "atomic-18"
            ) is None
            assert await event_repo.latest_sequence() == 0

    async def test_missing_event_repository_raises(self):
        async with open_repos() as (task_repo, _):
            task_repo.attach_event_repository(None)
            with pytest.raises(RuntimeError):
                await task_repo.save_if_absent(
                    make_task("atomic-14"),
                    events=(make_draft(task_id="atomic-14"),),
                )

    async def test_foreign_event_repository_rejected(self):
        async with open_repos() as (task_repo, _):
            task_repo.attach_event_repository(
                MemoryEventRepository(EventStoreConfig(enabled=True))
            )
            with pytest.raises(UnsupportedFeatureError):
                await task_repo.save_if_absent(
                    make_task("atomic-15"),
                    events=(make_draft(task_id="atomic-15"),),
                )
