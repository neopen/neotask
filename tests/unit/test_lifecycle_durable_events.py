"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_lifecycle_durable_events.py
@Description: v1.6 生命周期状态写入与持久化事件的原子接入测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import asyncio
import time

import pytest

from neotask.api.task_pool import TaskPool
from neotask.common.constants import EventType
from neotask.common.exceptions import (
    EventStoreFullError,
    TaskAlreadyExistsError,
    UnsupportedFeatureError,
)
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.config import (
    EventStoreConfig,
    StorageConfig,
    TaskPoolConfig,
)
from neotask.models.event import EVENT_CLASS_PROGRESS
from neotask.models.task import TaskStatus
from neotask.storage.factory import StorageFactory
from neotask.storage.memory import MemoryEventRepository, MemoryTaskRepository


async def build_memory(event_config=None, persist_progress=False):
    task_repo = MemoryTaskRepository()
    event_repo = MemoryEventRepository(
        event_config or EventStoreConfig(enabled=True),
        lock=task_repo.event_lock,
    )
    task_repo.attach_event_repository(event_repo)
    manager = TaskLifecycleManager(
        task_repo,
        durable_events=True,
        node_id="node-1",
        persist_progress=persist_progress,
    )
    return task_repo, event_repo, manager


async def build_sqlite(tmp_path, **event_kwargs):
    config = StorageConfig.sqlite(str(tmp_path / "events.db"))
    task_repo = StorageFactory.create_task_repository(config)
    event_repo = StorageFactory.create_event_repository(
        config,
        EventStoreConfig(enabled=True, **event_kwargs),
        task_repo=task_repo,
    )
    task_repo.attach_event_repository(event_repo)
    await task_repo.ensure_ready()
    await event_repo.ensure_ready()
    manager = TaskLifecycleManager(
        task_repo,
        durable_events=True,
        node_id="node-1",
    )
    return task_repo, event_repo, manager


async def close_sqlite(task_repo, event_repo):
    await event_repo.close()
    await task_repo.close()


class TestMemoryLifecycleEvents:
    async def test_create_start_complete_events(self):
        task_repo, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")

        events = await event_repo.list_by_task("t1")
        assert [e.event_type for e in events] == [EventType.CREATED]
        assert events[0].node_id == "node-1"
        assert events[0].data["task_id"] == "t1"
        assert events[0].data["status"] == TaskStatus.PENDING.value

        assert await manager.start_task("t1", "node-1") is True
        assert await manager.complete_task("t1", "done") is True

        events = await event_repo.list_by_task("t1")
        assert [e.event_type for e in events] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
        ]
        assert [e.sequence for e in events] == [1, 2, 3]
        assert events[2].data == "done"
        assert (await task_repo.get("t1")).status == TaskStatus.SUCCESS

    async def test_capacity_failure_keeps_task_state(self):
        task_repo, event_repo, manager = await build_memory(
            EventStoreConfig(enabled=True, max_total_events=1)
        )
        await manager.create_task({"n": 1}, task_id="t1")

        with pytest.raises(EventStoreFullError):
            await manager.start_task("t1", "node-1")

        stored = await task_repo.get("t1")
        assert stored is not None
        assert stored.status == TaskStatus.PENDING
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]

    async def test_cas_failure_does_not_write_event(self):
        _, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")

        assert await manager.complete_task("t1", "done") is False
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]

    async def test_failed_and_cancelled_payloads(self):
        _, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")
        await manager.start_task("t1", "node-1")
        assert await manager.fail_task("t1", "boom") is True

        failed = (await event_repo.list_by_task("t1"))[-1]
        assert failed.event_type == EventType.FAILED
        assert failed.data["error"] == "boom"
        assert failed.data["old_status"] == TaskStatus.RUNNING.value

        await manager.create_task({"n": 2}, task_id="t2")
        assert await manager.cancel_task("t2") is True
        cancelled = (await event_repo.list_by_task("t2"))[-1]
        assert cancelled.event_type == EventType.CANCELLED
        assert cancelled.data == {"old_status": TaskStatus.PENDING.value}

    async def test_retry_events_are_persisted(self):
        task_repo, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")
        await manager.start_task("t1", "node-1")

        assert await manager.prepare_retry(
            "t1", 1, "boom", max_retries=3
        ) is True
        retry = (await event_repo.list_by_task("t1"))[-1]
        assert retry.event_type == EventType.RETRY
        assert retry.data["retry_count"] == 1
        assert retry.data["max_retries"] == 3
        assert retry.data["manual"] is False

        await manager.start_task("t1", "node-1")
        await manager.fail_task("t1", "dead")
        assert await manager.reset_for_retry("t1") is True
        manual = (await event_repo.list_by_task("t1"))[-1]
        assert manual.event_type == EventType.RETRY
        assert manual.data["manual"] is True
        assert (await task_repo.get("t1")).status == TaskStatus.PENDING

    async def test_waiting_and_signal_events(self):
        _, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")
        await manager.start_task("t1", "node-1")
        assert await manager.suspend_for_signal("t1", "approve") is True

        waiting = (await event_repo.list_by_task("t1"))[-1]
        assert waiting.event_type == EventType.WAITING
        assert waiting.data["signal"] == "approve"

        assert await manager.signal_task("t1", {"ok": True}) is True
        signal = (await event_repo.list_by_task("t1"))[-1]
        assert signal.event_type == EventType.SIGNAL_RECEIVED
        assert signal.data == {"signal": "approve", "payload": {"ok": True}}

        assert await manager.revert_signal("t1") is True
        reverted = (await event_repo.list_by_task("t1"))[-1]
        assert reverted.event_type == EventType.SIGNAL_REVERTED

    async def test_delete_only_persists_when_task_exists(self):
        _, event_repo, manager = await build_memory()
        await manager.delete_task("missing")
        assert await event_repo.list_after() == []

        await manager.create_task({"n": 1}, task_id="t1")
        await manager.delete_task("t1")
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED, EventType.DELETED]

    async def test_duplicate_create_does_not_duplicate_event(self):
        _, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")
        with pytest.raises(TaskAlreadyExistsError):
            await manager.create_task({"n": 2}, task_id="t1")
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]

    async def test_create_and_enqueue_fallback_writes_one_event(self):
        _, event_repo, manager = await build_memory()
        task, queued = await manager.create_task_and_enqueue(
            {"n": 1}, max_size=10, task_id="t1"
        )
        assert queued is None
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]
        assert task.task_id == "t1"

    async def test_batch_create_events_only_for_saved_tasks(self):
        _, event_repo, manager = await build_memory()
        tasks = manager.build_tasks([{"n": 1}, {"n": 2}])

        first = await manager.persist_tasks(tasks)
        assert len(first) == 2
        assert len(await event_repo.list_after()) == 2

        second = await manager.persist_tasks(tasks)
        assert second == []
        assert len(await event_repo.list_after()) == 2


class TestSQLiteLifecycleEvents:
    async def test_atomic_create_start_complete_persists(self, tmp_path):
        task_repo, event_repo, manager = await build_sqlite(tmp_path)
        try:
            await manager.create_task({"n": 1}, task_id="t1")
            await manager.start_task("t1", "node-1")
            await manager.complete_task("t1", {"ok": True})

            events = await event_repo.list_by_task("t1")
            assert [e.event_type for e in events] == [
                EventType.CREATED,
                EventType.STARTED,
                EventType.COMPLETED,
            ]
            assert events[2].data == {"ok": True}
            assert (await task_repo.get("t1")).status == TaskStatus.SUCCESS
        finally:
            await close_sqlite(task_repo, event_repo)

    async def test_capacity_failure_rolls_back_state(self, tmp_path):
        task_repo, event_repo, manager = await build_sqlite(
            tmp_path, max_total_events=1
        )
        try:
            await manager.create_task({"n": 1}, task_id="t1")
            with pytest.raises(EventStoreFullError):
                await manager.start_task("t1", "node-1")

            stored = await task_repo.get("t1")
            assert stored is not None
            assert stored.status == TaskStatus.PENDING
            assert [
                e.event_type for e in await event_repo.list_by_task("t1")
            ] == [EventType.CREATED]
            assert await event_repo.latest_sequence() == 1
        finally:
            await close_sqlite(task_repo, event_repo)

    async def test_events_survive_task_repository_restart(self, tmp_path):
        path = tmp_path / "events.db"
        config = StorageConfig.sqlite(str(path))
        task_repo = StorageFactory.create_task_repository(config)
        event_repo = StorageFactory.create_event_repository(
            config, EventStoreConfig(enabled=True), task_repo=task_repo
        )
        task_repo.attach_event_repository(event_repo)
        await task_repo.ensure_ready()
        await event_repo.ensure_ready()
        manager = TaskLifecycleManager(
            task_repo, durable_events=True, node_id="node-1"
        )
        try:
            await manager.create_task({"n": 1}, task_id="t1")
            await manager.start_task("t1", "node-1")
        finally:
            await close_sqlite(task_repo, event_repo)

        reopened = await build_sqlite(tmp_path)
        try:
            _, events_repo, _ = reopened
            events = await events_repo.list_by_task("t1")
            assert [e.event_type for e in events] == [
                EventType.CREATED,
                EventType.STARTED,
            ]
            assert [e.sequence for e in events] == [1, 2]
        finally:
            await close_sqlite(reopened[0], reopened[1])

    async def test_manual_retry_persists_event(self, tmp_path):
        task_repo, event_repo, manager = await build_sqlite(tmp_path)
        try:
            await manager.create_task({"n": 1}, task_id="t1")
            await manager.start_task("t1", "node-1")
            await manager.fail_task("t1", "boom")
            assert await manager.reset_for_retry("t1") is True

            retry = (await event_repo.list_by_task("t1"))[-1]
            assert retry.event_type == EventType.RETRY
            assert retry.data["manual"] is True
            assert (await task_repo.get("t1")).status == TaskStatus.PENDING
        finally:
            await close_sqlite(task_repo, event_repo)


class TestProgressDurableEvents:
    async def test_progress_events_disabled_by_default(self):
        _, event_repo, manager = await build_memory()
        await manager.create_task({"n": 1}, task_id="t1")

        assert await manager.update_progress("t1", 0.5, "half") is True
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]

    async def test_progress_events_throttled_and_forced_at_full(self):
        _, event_repo, manager = await build_memory(persist_progress=True)
        await manager.create_task({"n": 1}, task_id="t1")

        assert await manager.update_progress("t1", 0.1, "start") is True
        assert await manager.update_progress("t1", 0.2, "skip") is True
        assert await manager.update_progress("t1", 1.0, "done") is True

        events = await event_repo.list_by_task("t1")
        assert [e.event_type for e in events] == [
            EventType.CREATED,
            EventType.PROGRESS,
            EventType.PROGRESS,
        ]
        assert [e.sequence for e in events] == [1, 2, 3]
        assert events[1].data["progress"] == 0.1
        assert events[1].data["message"] == "start"
        assert events[1].event_class == EVENT_CLASS_PROGRESS
        assert events[1].node_id == "node-1"
        assert events[2].data["progress"] == 1.0

    async def test_progress_capacity_full_keeps_update_successful(self):
        _, event_repo, manager = await build_memory(
            EventStoreConfig(enabled=True, max_events_per_task=1),
            persist_progress=True,
        )
        await manager.create_task({"n": 1}, task_id="t1")

        assert await manager.update_progress("t1", 0.5) is True
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [EventType.CREATED]

    async def test_terminal_task_writes_no_progress_event(self):
        _, event_repo, manager = await build_memory(persist_progress=True)
        await manager.create_task({"n": 1}, task_id="t1")
        await manager.start_task("t1", "node-1")
        await manager.complete_task("t1", "ok")

        assert await manager.update_progress("t1", 0.5) is False
        assert [
            e.event_type for e in await event_repo.list_by_task("t1")
        ] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
        ]


def test_task_pool_sqlite_persists_lifecycle_events(tmp_path):
    config = TaskPoolConfig.sqlite(str(tmp_path / "pool.db"))
    config.event_store = EventStoreConfig(
        enabled=True, prune_interval=0.05
    )

    with TaskPool(executor=lambda data: data, config=config) as pool:
        task_id = pool.submit({"n": 1})
        pool.wait_for_result(task_id, timeout=10)

        records = pool.list_task_events(task_id)
        assert [record.event_type for record in records] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
        ]
        assert pool.latest_event_sequence() == 3
        assert pool.get_event(records[0].event_id).event_type == EventType.CREATED
        assert [
            record.event_type
            for record in pool.list_events(event_types=[EventType.STARTED])
        ] == [EventType.STARTED]
        assert pool.purge_task_events(task_id) == 3
        assert pool.list_task_events(task_id, after_sequence=3) == []


def test_task_pool_event_queries_require_enabled_config():
    import asyncio

    pool = TaskPool(
        executor=lambda data: data,
        config=TaskPoolConfig.memory(),
    )
    with pytest.raises(UnsupportedFeatureError):
        asyncio.run(pool.list_task_events_async("missing"))


def test_task_pool_wires_redis_durable_events():
    from neotask.storage.redis import RedisEventRepository

    config = TaskPoolConfig.redis("redis://127.0.0.1:6379/12")
    config.event_store = EventStoreConfig(enabled=True)
    pool = TaskPool(executor=lambda data: data, config=config)
    assert isinstance(pool._event_repo, RedisEventRepository)
    assert pool._task_repo.event_repository is pool._event_repo


def test_task_pool_dead_letter_management(tmp_path):
    config = TaskPoolConfig.sqlite(str(tmp_path / "dlq.db"))
    config.event_store = EventStoreConfig(enabled=True, prune_interval=0)

    with TaskPool(executor=lambda data: data, config=config) as pool:
        task_id = pool.submit({"n": 1})
        pool.wait_for_result(task_id, timeout=10)

        async def _fill():
            repository = pool._event_repo
            records = await repository.list_after()
            await repository.move_to_dead_letter("audit", records[0], "demo")
            await repository.move_to_dead_letter("audit", records[1], "demo")

        asyncio.run(_fill())

        letters = pool.list_dead_letters(consumer="audit")
        assert [letter.event_id for letter in letters] == ["evt_1", "evt_2"]
        assert pool.replay_dead_letter("evt_1", "audit") is True
        assert pool.replay_dead_letter("evt_404", "audit") is False
        assert [
            letter.event_id for letter in pool.list_dead_letters(consumer="audit")
        ] == ["evt_2"]
        assert pool.purge_dead_letters("audit") == 1
        assert pool.list_dead_letters() == []


def test_task_pool_metrics_include_event_store(tmp_path):
    config = TaskPoolConfig.sqlite(str(tmp_path / "metrics.db"))
    config.event_store = EventStoreConfig(enabled=True, prune_interval=0)

    with TaskPool(executor=lambda data: data, config=config) as pool:
        task_id = pool.submit({"n": 1})
        pool.wait_for_result(task_id, timeout=10)
        snapshot = pool.get_metrics()["event_store"]

    assert snapshot["enabled"] is True
    assert snapshot["latest_sequence"] == 3
    assert snapshot["oldest_sequence"] == 1
    assert snapshot["dead_letter_count"] == 0
    assert snapshot["pruned_total"] == 0
    assert snapshot["consumers"] == {}
    assert snapshot["consumer_lag"] == {}
    assert snapshot["delivery"] == {
        "delivered": 0,
        "retried": 0,
        "dead_lettered": 0,
    }


def test_task_pool_metrics_mark_event_store_disabled():
    with TaskPool(
        executor=lambda data: data,
        config=TaskPoolConfig.memory(),
    ) as pool:
        snapshot = pool.get_metrics()["event_store"]

    assert snapshot == {"enabled": False}


def test_task_pool_consumer_receives_lifecycle_events(tmp_path):
    config = TaskPoolConfig.sqlite(str(tmp_path / "consumer.db"))
    config.event_store = EventStoreConfig(
        enabled=True, delivery_poll_interval=0.01
    )
    received = []

    async def handler(record):
        received.append(record.event_type)

    with TaskPool(executor=lambda data: data, config=config) as pool:
        pool.register_event_consumer("audit", handler, start_from="earliest")
        task_id = pool.submit({"n": 1})
        pool.wait_for_result(task_id, timeout=10)

        deadline = time.monotonic() + 5
        while len(received) < 3 and time.monotonic() < deadline:
            time.sleep(0.01)

    assert received == [
        EventType.CREATED,
        EventType.STARTED,
        EventType.COMPLETED,
    ]
