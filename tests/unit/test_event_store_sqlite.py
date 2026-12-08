"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event_store_sqlite.py
@Description: v1.6 SQLite 事件存储单元测试（持久化、容量、游标、重试与死信）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import time
from datetime import datetime, timezone

import pytest

from neotask.common.constants import EventType
from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
    UnsupportedFeatureError,
)
from neotask.models.config import EventStoreConfig, StorageConfig
from neotask.models.event import EventDraft
from neotask.storage.factory import StorageFactory
from neotask.storage.sqlite import SQLiteEventRepository


def make_draft(
    event_type=EventType.CREATED,
    task_id="task-1",
    data=None,
    timestamp=None,
):
    kwargs = {"timestamp": timestamp} if timestamp is not None else {}
    return EventDraft(event_type, task_id, data, **kwargs)


async def open_repo(path, **config_kwargs):
    config = StorageConfig.sqlite(str(path))
    repo = StorageFactory.create_event_repository(
        config,
        EventStoreConfig(enabled=True, **config_kwargs),
    )
    assert repo is not None
    await repo.ensure_ready()
    return repo


@pytest.fixture
async def repo(tmp_path):
    instance = await open_repo(tmp_path / "events.db")
    try:
        yield instance
    finally:
        await instance.close()


class TestSQLiteEventAppend:
    async def test_sequence_starts_at_one_and_persists(self, tmp_path):
        path = tmp_path / "persist.db"
        first = await open_repo(path)
        try:
            records = await first.append(
                [make_draft(task_id="t1"), make_draft(EventType.STARTED, "t1")]
            )
            assert [r.sequence for r in records] == [1, 2]
            assert [r.event_id for r in records] == ["evt_1", "evt_2"]
        finally:
            await first.close()

        second = await open_repo(path)
        try:
            assert await second.latest_sequence() == 2
            assert await second.oldest_sequence() == 1
            assert [r.sequence for r in await second.list_after()] == [1, 2]
            appended = await second.append(
                [make_draft(EventType.COMPLETED, "t1")]
            )
            assert appended[0].sequence == 3
        finally:
            await second.close()

    async def test_data_round_trip_uses_json_default_str(self, repo):
        payload = {"items": [1, 2], "when": datetime(2026, 1, 1, tzinfo=timezone.utc)}
        record = (await repo.append([make_draft(data=payload)]))[0]

        loaded = await repo.get(record.event_id)
        assert loaded is not None
        assert loaded.data["items"] == [1, 2]
        assert isinstance(loaded.data["when"], str)

    async def test_batch_sequences_are_contiguous(self, repo):
        records = await repo.append(
            [make_draft(task_id=f"t{i}") for i in range(5)]
        )
        assert [r.sequence for r in records] == [1, 2, 3, 4, 5]
        assert [r.task_id for r in records] == [f"t{i}" for i in range(5)]

    async def test_per_task_capacity_rejected_atomically(self, tmp_path):
        repo = await open_repo(tmp_path / "cap.db", max_events_per_task=2)
        try:
            await repo.append([make_draft(task_id="t1")])
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.append([make_draft(task_id="t1"), make_draft(task_id="t1")])
            assert excinfo.value.reason == "task"
            assert excinfo.value.task_id == "t1"
            assert await repo.latest_sequence() == 1
            assert len(await repo.list_after()) == 1
        finally:
            await repo.close()

    async def test_total_capacity_rejects_without_partial_write(self, tmp_path):
        repo = await open_repo(
            tmp_path / "total.db",
            max_total_events=2,
        )
        try:
            await repo.append(
                [
                    make_draft(EventType.PROGRESS, "t1"),
                    make_draft(EventType.PROGRESS, "t1"),
                ]
            )
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.append([make_draft(EventType.PROGRESS, "t1")])
            assert excinfo.value.reason == "total"
            assert await repo.latest_sequence() == 2
            assert len(await repo.list_after()) == 2
        finally:
            await repo.close()

    async def test_prune_terminal_removes_oldest_lifecycle_first(self, tmp_path):
        repo = await open_repo(
            tmp_path / "prune.db",
            max_total_events=3,
            overflow_policy="prune_terminal",
        )
        try:
            await repo.append([make_draft(task_id="t1") for _ in range(3)])
            added = await repo.append([make_draft(EventType.STARTED, "t1")])
            assert added[0].sequence == 4
            remaining = await repo.list_after(1)
            assert [r.sequence for r in remaining] == [2, 3, 4]
            with pytest.raises(EventCursorExpiredError):
                await repo.list_after(0)
            assert [r.sequence for r in await repo.list_after(1)] == [2, 3, 4]
        finally:
            await repo.close()

    async def test_prune_terminal_insufficient_lifecycle_keeps_events(self, tmp_path):
        repo = await open_repo(
            tmp_path / "prune2.db",
            max_total_events=3,
            overflow_policy="prune_terminal",
        )
        try:
            await repo.append(
                [make_draft(EventType.PROGRESS, "t1") for _ in range(3)]
            )
            with pytest.raises(EventStoreFullError):
                await repo.append([make_draft(task_id="t1")])
            assert await repo.latest_sequence() == 3
            assert len(await repo.list_after()) == 3
        finally:
            await repo.close()

    async def test_append_within_task_transaction_rolls_back_both(self, tmp_path):
        path = str(tmp_path / "atomic.db")
        config = StorageConfig.sqlite(path)
        task_repo = StorageFactory.create_task_repository(config)
        event_repo = StorageFactory.create_event_repository(
            config,
            EventStoreConfig(enabled=True, max_total_events=1),
            task_repo=task_repo,
        )
        assert isinstance(event_repo, SQLiteEventRepository)
        await task_repo.ensure_ready()
        await event_repo.ensure_ready()
        try:
            assert task_repo._conn is event_repo._conn
            conn = task_repo._conn

            async def _transaction(db):
                cursor = await db.execute(
                    "INSERT INTO tasks "
                    "(task_id, data, status, priority, node_id, "
                    "retry_count, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        "t-atomic",
                        "{}",
                        "pending",
                        1,
                        "node",
                        0,
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )
                await cursor.close()
                await event_repo.append_in_transaction(
                    db,
                    [make_draft(task_id="t-atomic"), make_draft(task_id="t-atomic")],
                )

            with pytest.raises(EventStoreFullError):
                await conn.run_transaction(_transaction)

            assert await task_repo.get("t-atomic") is None
            assert await event_repo.latest_sequence() == 0
        finally:
            await event_repo.close()
            await task_repo.close()


class TestSQLiteEventQueries:
    async def test_filters_limits_and_negative_cursor(self, repo):
        await repo.append(
            [
                make_draft(EventType.CREATED, "a"),
                make_draft(EventType.STARTED, "a"),
                make_draft(EventType.COMPLETED, "b"),
                make_draft(EventType.PROGRESS, "b"),
            ]
        )

        assert [r.sequence for r in await repo.list_by_task("a")] == [1, 2]
        assert [r.sequence for r in await repo.list_by_task("a", after_sequence=1)] == [2]
        assert [r.sequence for r in await repo.list_by_task("a", limit=1)] == [1]
        assert await repo.list_by_task("a", limit=0) == []
        assert [
            r.sequence
            for r in await repo.list_by_task(
                "a", event_types=[EventType.STARTED]
            )
        ] == [2]
        assert [
            r.sequence
            for r in await repo.list_after(event_types=[EventType.PROGRESS])
        ] == [4]
        assert await repo.list_after(event_types=[]) == []

        with pytest.raises(ValueError):
            await repo.list_after(-1)
        with pytest.raises(ValueError):
            await repo.list_by_task("a", after_sequence=-1)

    async def test_task_cursor_expires_after_purge(self, repo):
        await repo.append([make_draft(task_id="a"), make_draft(task_id="a"), make_draft(task_id="a")])
        assert await repo.purge_task("a") == 3

        with pytest.raises(EventCursorExpiredError) as excinfo:
            await repo.list_by_task("a", after_sequence=2)
        assert excinfo.value.cursor == 2
        assert excinfo.value.last_pruned_sequence == 3
        assert excinfo.value.task_id == "a"

        assert await repo.list_by_task("a", after_sequence=3) == []
        assert await repo.latest_sequence() == 3

    async def test_global_cursor_expires_after_retention_prune(self, tmp_path):
        repo = await open_repo(
            tmp_path / "cursor.db",
            terminal_retention_seconds=10,
            progress_retention_seconds=10,
            prune_batch_size=100,
        )
        try:
            old = time.time() - 100
            await repo.append([make_draft(task_id="t1", timestamp=old) for _ in range(3)])
            assert await repo.prune() == 3
            with pytest.raises(EventCursorExpiredError) as excinfo:
                await repo.list_after(0)
            assert excinfo.value.last_pruned_sequence == 3
            assert await repo.list_after(3) == []
            assert await repo.oldest_sequence() == 0
            assert await repo.latest_sequence() == 3
        finally:
            await repo.close()

    async def test_retention_zero_disables_time_pruning(self, tmp_path):
        repo = await open_repo(
            tmp_path / "zero.db",
            terminal_retention_seconds=0,
            progress_retention_seconds=0,
        )
        try:
            old = time.time() - 10_000
            await repo.append(
                [
                    make_draft(EventType.CREATED, "t1", timestamp=old),
                    make_draft(EventType.PROGRESS, "t1", timestamp=old),
                ]
            )
            assert await repo.prune() == 0
            assert len(await repo.list_after()) == 2
        finally:
            await repo.close()

    async def test_prune_uses_class_specific_retention_and_batch(self, tmp_path):
        repo = await open_repo(
            tmp_path / "class.db",
            terminal_retention_seconds=1_000,
            progress_retention_seconds=10,
            prune_batch_size=1,
        )
        try:
            old = time.time() - 100
            await repo.append(
                [
                    make_draft(EventType.PROGRESS, "t1", timestamp=old),
                    make_draft(EventType.PROGRESS, "t1", timestamp=old),
                    make_draft(EventType.CREATED, "t2", timestamp=old),
                ]
            )
            # 生命周期未过期，只有进度事件可清理；单批只删 1 条
            assert await repo.prune() == 1
            remaining = await repo.list_after(1)
            assert [r.event_type for r in remaining] == [
                EventType.PROGRESS,
                EventType.CREATED,
            ]
            assert await repo.prune() == 1
            remaining = await repo.list_after(2)
            assert [r.event_type for r in remaining] == [EventType.CREATED]
        finally:
            await repo.close()


class TestSQLiteEventOffsets:
    async def test_offset_default_commit_rewind_and_bounds(self, repo):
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
        with pytest.raises(ValueError):
            await repo.get_offset("")


class TestSQLiteEventDelivery:
    async def test_retry_attempts_and_due_snapshot(self, repo):
        record = (await repo.append([make_draft(task_id="t1", data={"n": 1})]))[0]
        now = time.time()
        assert await repo.record_delivery_failure("c1", record, "boom", now - 10) == 1
        assert await repo.record_delivery_failure("c1", record, "boom2", now - 5) == 2

        due = await repo.due_deliveries("c1", now, 10)
        assert len(due) == 1
        assert due[0].attempts == 2
        assert due[0].last_error == "boom2"
        assert due[0].next_attempt_at == pytest.approx(now - 5)
        assert due[0].record.data == {"n": 1}
        assert await repo.due_deliveries("c1", now - 100, 10) == []

        await repo.clear_delivery_failure("c1", record.event_id)
        assert await repo.due_deliveries("c1", now, 10) == []

    async def test_retry_snapshot_survives_event_purge(self, repo):
        record = (await repo.append([make_draft(task_id="t1")]))[0]
        now = time.time()
        await repo.record_delivery_failure("c1", record, "boom", now - 1)
        assert await repo.purge_task("t1") == 1

        due = await repo.due_deliveries("c1", now, 10)
        assert len(due) == 1
        assert due[0].record.event_id == record.event_id

    async def test_due_deliveries_ordered_by_due_time(self, repo):
        records = await repo.append([make_draft(task_id="t1"), make_draft(task_id="t1")])
        now = time.time()
        await repo.record_delivery_failure("c1", records[0], "e", now - 1)
        await repo.record_delivery_failure("c1", records[1], "e", now - 2)

        due = await repo.due_deliveries("c1", now, 10)
        assert [d.record.event_id for d in due] == [
            records[1].event_id,
            records[0].event_id,
        ]

    async def test_dead_letter_capacity_replay_and_purge(self, tmp_path):
        repo = await open_repo(
            tmp_path / "dlq.db",
            max_dead_letters=2,
        )
        try:
            records = await repo.append([make_draft(task_id="t1") for _ in range(3)])
            await repo.move_to_dead_letter("c1", records[0], "bad")
            await repo.move_to_dead_letter("c2", records[1], "bad")
            assert await repo.count_dead_letters() == 2
            assert await repo.count_dead_letters("c1") == 1
            with pytest.raises(EventStoreFullError) as excinfo:
                await repo.move_to_dead_letter("c1", records[2], "bad")
            assert excinfo.value.reason == "dead_letter"

            # 已存在的死信允许覆盖（不占新容量）
            await repo.move_to_dead_letter("c1", records[0], "worse")
            letters = await repo.list_dead_letters()
            assert len(letters) == 2
            by_id = {letter.event_id: letter for letter in letters}
            assert by_id[records[0].event_id].reason == "worse"

            assert await repo.replay_dead_letter(records[1].event_id, "c2") is True
            assert await repo.replay_dead_letter("evt_404") is False
            due = await repo.due_deliveries("c2", time.time(), 10)
            assert due[0].attempts == 0
            assert due[0].record.event_id == records[1].event_id

            assert len(await repo.list_dead_letters(consumer="c1")) == 1
            assert await repo.purge_dead_letters("c1") == 1
            assert await repo.count_dead_letters() == 0
            assert await repo.purge_dead_letters() == 0
        finally:
            await repo.close()

    async def test_dead_letter_snapshot_survives_event_purge(self, repo):
        record = (await repo.append([make_draft(task_id="t1", data={"k": "v"})]))[0]
        await repo.move_to_dead_letter("c1", record, "boom")
        await repo.purge_task("t1")

        letters = await repo.list_dead_letters()
        assert letters[0].record.data == {"k": "v"}
        assert await repo.replay_dead_letter(record.event_id, "c1") is True
        due = await repo.due_deliveries("c1", time.time(), 10)
        assert due[0].record.data == {"k": "v"}


class TestSQLiteEventFactory:
    def test_disabled_returns_none(self):
        config = StorageConfig.memory()
        assert StorageFactory.create_event_repository(config, None) is None

    def test_sqlite_repository_created(self, tmp_path):
        config = StorageConfig.sqlite(str(tmp_path / "factory.db"))
        repo = StorageFactory.create_event_repository(
            config, EventStoreConfig(enabled=True)
        )
        assert isinstance(repo, SQLiteEventRepository)

    def test_unsupported_type_raises(self):
        config = StorageConfig.sqlite("unused.db")
        config.type = "unknown"
        with pytest.raises(UnsupportedFeatureError):
            StorageFactory.create_event_repository(
                config, EventStoreConfig(enabled=True)
            )

    async def test_ensure_ready_is_idempotent(self, tmp_path):
        config = StorageConfig.sqlite(str(tmp_path / "idem.db"))
        repo = StorageFactory.create_event_repository(
            config, EventStoreConfig(enabled=True)
        )
        assert isinstance(repo, SQLiteEventRepository)
        await repo.ensure_ready()
        await repo.ensure_ready()
        try:
            assert await repo.latest_sequence() == 0
        finally:
            await repo.close()
