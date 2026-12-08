"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event_store.py
@Description: v1.6 事件模型、配置、仓储端口与 Memory 事件存储单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import asyncio
import time

import pytest

from neotask import EngineConfig
from neotask.common.constants import EventType
from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
)
from neotask.models.config import (
    EventStoreConfig,
    SchedulerConfig,
    StorageConfig,
    TaskPoolConfig,
)
from neotask.models.event import (
    EventDeadLetter,
    EventDraft,
    EventRecord,
    event_class_for,
    event_id_for,
)
from neotask.storage.factory import StorageFactory
from neotask.storage.memory import MemoryEventRepository, MemoryTaskRepository


def make_draft(
    event_type=EventType.CREATED,
    task_id="task-1",
    data=None,
    timestamp=None,
):
    kwargs = {}
    if timestamp is not None:
        kwargs["timestamp"] = timestamp
    return EventDraft(event_type, task_id, data, **kwargs)


def make_repo(**kwargs):
    return MemoryEventRepository(EventStoreConfig(enabled=True, **kwargs))


class TestEventModels:
    def test_draft_assigns_event_id_and_class(self):
        draft = make_draft(EventType.PROGRESS, "task-1", {"progress": 0.5}, timestamp=1.0)
        record = draft.to_record(7)

        assert record.event_id == "evt_7"
        assert record.sequence == 7
        assert record.event_class == "progress"
        assert record.data == {"progress": 0.5}
        assert event_class_for(EventType.CREATED) == "lifecycle"
        assert event_id_for(3) == "evt_3"

        with pytest.raises(ValueError):
            draft.to_record(0)

    def test_record_round_trip(self):
        record = make_draft("task.created", "task-1", {"nested": [1]}).to_record(3)
        payload = record.to_dict()

        assert payload["event_class"] == "lifecycle"
        assert EventRecord.from_dict(payload) == record

    def test_record_derives_class_ignoring_payload_value(self):
        payload = make_draft(EventType.PROGRESS, "task-1", {"progress": 1}).to_record(
            1
        ).to_dict()
        payload["event_class"] = "lifecycle"
        assert EventRecord.from_dict(payload).event_class == "progress"

    @pytest.mark.parametrize(
        "payload",
        [
            {},
            {"event_id": "evt_1", "sequence": 0, "event_type": "x",
             "task_id": "t", "timestamp": 1.0},
            {"event_id": "evt_1", "sequence": 1, "event_type": "",
             "task_id": "t", "timestamp": 1.0},
            {"event_id": "evt_1", "sequence": 1, "event_type": "x",
             "task_id": "", "timestamp": 1.0},
        ],
    )
    def test_invalid_record_payload_rejected(self, payload):
        with pytest.raises(ValueError):
            EventRecord.from_dict(payload)

    def test_draft_rejects_empty_ids(self):
        with pytest.raises(ValueError):
            EventDraft("", "task-1")
        with pytest.raises(ValueError):
            EventDraft(EventType.CREATED, "")

    def test_dead_letter_clone_is_isolated(self):
        record = make_draft(data={"items": [1]}).to_record(1)
        letter = EventDeadLetter(
            consumer="worker",
            event_id=record.event_id,
            sequence=record.sequence,
            attempts=1,
            reason="boom",
            created_at=1.0,
            record=record,
        )
        cloned = letter.clone()

        cloned.record.data["items"].append(2)
        assert letter.record.data == {"items": [1]}


class TestEventStoreConfig:
    def test_defaults_and_nested_registration(self):
        config = EventStoreConfig()
        assert config.enabled is False
        assert config.overflow_policy == "reject"

        assert TaskPoolConfig().event_store.enabled is False
        assert TaskPoolConfig(event_store={"enabled": True}).event_store.enabled is True
        assert SchedulerConfig(event_store={"enabled": True}).event_store.enabled is True
        assert EngineConfig(event_store={"enabled": True}).event_store.enabled is True

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"terminal_retention_seconds": -1},
            {"progress_retention_seconds": -1},
            {"max_total_events": 0},
            {"max_events_per_task": 0},
            {"overflow_policy": "drop"},
            {"prune_interval": -1},
            {"prune_batch_size": 0},
            {"delivery_poll_interval": 0},
            {"delivery_batch_size": 0},
            {"delivery_max_attempts": 0},
            {"delivery_retry_base_seconds": 0},
            {"delivery_retry_base_seconds": 2, "delivery_retry_max_seconds": 1},
            {"max_dead_letters": 0},
            {"dead_letter_retention_seconds": -1},
        ],
    )
    def test_invalid_values_rejected(self, kwargs):
        with pytest.raises(ValueError):
            EventStoreConfig(**kwargs)

    def test_zero_retention_and_prune_interval_allowed(self):
        config = EventStoreConfig(
            terminal_retention_seconds=0,
            progress_retention_seconds=0,
            prune_interval=0,
        )
        assert config.prune_interval == 0

    @pytest.mark.parametrize("config_class", [TaskPoolConfig, SchedulerConfig, EngineConfig])
    def test_event_store_requires_immediate_running_persist(self, config_class):
        with pytest.raises(ValueError, match="running_persist_delay"):
            config_class(
                event_store=EventStoreConfig(enabled=True),
                running_persist_delay=5,
            )

    def test_invalid_mapping_rejected(self):
        with pytest.raises(TypeError):
            TaskPoolConfig(event_store=1)
        with pytest.raises(TypeError):
            TaskPoolConfig(event_store={"unknown": 1})


class TestMemoryEventAppend:
    async def test_append_allocates_global_sequence(self):
        repo = make_repo()
        records = await repo.append([
            make_draft(EventType.CREATED, "task-1", {"n": 1}),
            make_draft(EventType.STARTED, "task-2", {"node_id": "node-a"}),
            make_draft(EventType.PROGRESS, "task-1", {"progress": 0.2}),
        ])

        assert [record.sequence for record in records] == [1, 2, 3]
        assert [record.event_id for record in records] == ["evt_1", "evt_2", "evt_3"]
        assert [record.event_class for record in records] == [
            "lifecycle", "lifecycle", "progress",
        ]
        assert await repo.latest_sequence() == 3
        assert await repo.oldest_sequence() == 1
        assert await repo.get("evt_2") == records[1]
        assert await repo.get("evt_999") is None
        assert await repo.append([]) == []

    async def test_append_and_read_are_data_isolated(self):
        repo = make_repo()
        payload = {"nested": [1]}
        record = (await repo.append([make_draft(data=payload)]))[0]

        payload["nested"].append(2)
        assert (await repo.get(record.event_id)).data == {"nested": [1]}

        fetched = await repo.get(record.event_id)
        fetched.data["nested"].append(3)
        assert (await repo.get(record.event_id)).data == {"nested": [1]}

    async def test_total_and_per_task_capacity_reject_without_partial_write(self):
        repo = make_repo(max_total_events=2, max_events_per_task=2)
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.CREATED, "task-2"),
        ])

        with pytest.raises(EventStoreFullError) as total_error:
            await repo.append([make_draft(EventType.CREATED, "task-3")])
        assert total_error.value.reason == "total"
        assert await repo.latest_sequence() == 2
        assert len(await repo.list_after(0)) == 2

        task_repo = make_repo(max_total_events=10, max_events_per_task=2)
        await task_repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.STARTED, "task-1"),
        ])
        with pytest.raises(EventStoreFullError) as task_error:
            await task_repo.append([make_draft(EventType.COMPLETED, "task-1")])
        assert task_error.value.reason == "task"
        assert task_error.value.task_id == "task-1"
        assert len(await task_repo.list_by_task("task-1")) == 2

    async def test_prune_terminal_frees_capacity_by_lifecycle_only(self):
        repo = make_repo(max_total_events=3, overflow_policy="prune_terminal")
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.CREATED, "task-2"),
            make_draft(EventType.PROGRESS, "task-3"),
        ])

        await repo.append([make_draft(EventType.CREATED, "task-4")])

        assert await repo.get("evt_1") is None
        assert await repo.get("evt_3") is not None
        assert await repo.get("evt_4") is not None
        assert await repo.latest_sequence() == 4

    async def test_prune_terminal_still_rejects_when_no_lifecycle_left(self):
        repo = make_repo(max_total_events=1, overflow_policy="prune_terminal")
        await repo.append([make_draft(EventType.PROGRESS, "task-1")])

        with pytest.raises(EventStoreFullError) as error:
            await repo.append([make_draft(EventType.PROGRESS, "task-2")])
        assert error.value.reason == "total"
        assert await repo.get("evt_1") is not None

    async def test_prune_terminal_rejection_does_not_prune_partially(self):
        repo = make_repo(max_total_events=2, overflow_policy="prune_terminal")
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.PROGRESS, "task-2"),
        ])

        with pytest.raises(EventStoreFullError):
            await repo.append([
                make_draft(EventType.CREATED, "task-3"),
                make_draft(EventType.CREATED, "task-4"),
            ])

        assert await repo.get("evt_1") is not None
        assert await repo.get("evt_2") is not None
        assert await repo.latest_sequence() == 2

    async def test_concurrent_appends_get_unique_sequences(self):
        repo = make_repo(max_total_events=1000, max_events_per_task=1000)

        async def append_one(index):
            records = await repo.append([
                make_draft(EventType.CREATED, f"task-{index}", {"index": index})
            ])
            return records[0].sequence

        sequences = await asyncio.gather(*(append_one(i) for i in range(50)))
        assert sorted(sequences) == list(range(1, 51))


class TestMemoryEventQueries:
    async def test_query_filters_and_limits(self):
        repo = make_repo()
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.STARTED, "task-1"),
            make_draft(EventType.CREATED, "task-2"),
            make_draft(EventType.PROGRESS, "task-1", {"progress": 1}),
        ])

        assert [r.sequence for r in await repo.list_by_task("task-1")] == [1, 2, 4]
        assert [r.sequence for r in await repo.list_by_task("task-1", 1)] == [2, 4]
        assert [r.sequence for r in await repo.list_by_task(
            "task-1", event_types=[EventType.PROGRESS]
        )] == [4]
        assert [r.sequence for r in await repo.list_by_task("task-1", limit=1)] == [1]
        assert await repo.list_by_task("task-1", limit=0) == []

        with pytest.raises(ValueError):
            await repo.list_by_task("task-1", -1)

        assert [r.sequence for r in await repo.list_after(2)] == [3, 4]
        assert [r.sequence for r in await repo.list_after(
            0, event_types=[EventType.CREATED]
        )] == [1, 3]
        assert await repo.list_after(99) == []
        with pytest.raises(ValueError):
            await repo.list_after(-1)

    async def test_purge_task_advances_task_and_global_watermarks(self):
        repo = make_repo()
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.STARTED, "task-1"),
            make_draft(EventType.CREATED, "task-2"),
        ])

        assert await repo.purge_task("task-1") == 2
        assert await repo.purge_task("task-1") == 0
        assert await repo.oldest_sequence() == 3

        with pytest.raises(EventCursorExpiredError) as task_error:
            await repo.list_by_task("task-1", 0)
        assert task_error.value.cursor == 0
        assert task_error.value.last_pruned_sequence == 2
        assert task_error.value.oldest_sequence == 3
        assert task_error.value.task_id == "task-1"
        assert await repo.list_by_task("task-1", 2) == []

        with pytest.raises(EventCursorExpiredError) as global_error:
            await repo.list_after(0)
        assert global_error.value.last_pruned_sequence == 2
        assert [r.sequence for r in await repo.list_after(2)] == [3]

        await repo.append([make_draft(EventType.RETRY, "task-1")])
        assert [r.sequence for r in await repo.list_by_task("task-1", 2)] == [4]
        with pytest.raises(EventCursorExpiredError):
            await repo.list_by_task("task-1", 1)

    async def test_prune_applies_lifecycle_and_progress_retention(self):
        now = time.time()
        repo = make_repo(
            terminal_retention_seconds=10,
            progress_retention_seconds=5,
            max_total_events=100,
        )
        await repo.append([
            make_draft(EventType.CREATED, "task-1", timestamp=now - 100),
            make_draft(EventType.PROGRESS, "task-2", timestamp=now - 100),
            make_draft(EventType.CREATED, "task-3", timestamp=now),
            make_draft(EventType.PROGRESS, "task-4", timestamp=now),
        ])

        assert await repo.prune() == 2
        assert await repo.get("evt_1") is None
        assert await repo.get("evt_2") is None
        assert await repo.get("evt_3") is not None
        assert await repo.get("evt_4") is not None
        assert await repo.oldest_sequence() == 3

        with pytest.raises(EventCursorExpiredError):
            await repo.list_after(1)
        assert [r.sequence for r in await repo.list_after(2)] == [3, 4]

    async def test_zero_retention_disables_time_prune(self):
        now = time.time()
        repo = make_repo(
            terminal_retention_seconds=0,
            progress_retention_seconds=0,
        )
        await repo.append([
            make_draft(EventType.CREATED, "task-1", timestamp=now - 1000),
            make_draft(EventType.PROGRESS, "task-2", timestamp=now - 1000),
        ])

        assert await repo.prune() == 0
        assert len(await repo.list_after(0)) == 2

    async def test_prune_respects_batch_size(self):
        now = time.time()
        repo = make_repo(
            terminal_retention_seconds=10,
            prune_batch_size=1,
        )
        await repo.append([
            make_draft(EventType.CREATED, "task-1", timestamp=now - 100),
            make_draft(EventType.CREATED, "task-2", timestamp=now - 100),
        ])

        assert await repo.prune() == 1
        assert await repo.get("evt_1") is None
        assert await repo.get("evt_2") is not None
        assert await repo.prune() == 1
        assert await repo.get("evt_2") is None


class TestMemoryEventOffsets:
    async def test_offsets_default_to_zero_and_commit(self):
        repo = make_repo()
        await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.STARTED, "task-1"),
        ])

        assert await repo.get_offset("consumer-a") == 0
        await repo.commit_offset("consumer-a", 2)
        assert await repo.get_offset("consumer-a") == 2

        await repo.commit_offset("consumer-a", 1)
        assert await repo.get_offset("consumer-a") == 1

        with pytest.raises(ValueError):
            await repo.commit_offset("consumer-a", 3)
        with pytest.raises(ValueError):
            await repo.commit_offset("consumer-a", -1)
        with pytest.raises(ValueError):
            await repo.get_offset("")


class TestMemoryEventDelivery:
    async def test_retry_tracks_attempts_and_due_time(self):
        repo = make_repo()
        record = (await repo.append([make_draft()]))[0]
        now = time.time()

        assert await repo.record_delivery_failure(
            "consumer-a", record, "first", now + 100
        ) == 1
        assert await repo.due_deliveries("consumer-a", now, 10) == []

        assert await repo.record_delivery_failure(
            "consumer-a", record, "second", now - 1
        ) == 2
        due = await repo.due_deliveries("consumer-a", now, 10)
        assert len(due) == 1
        assert due[0].record.event_id == record.event_id
        assert due[0].attempts == 2
        assert due[0].last_error == "second"
        assert due[0].record.data == record.data

        await repo.clear_delivery_failure("consumer-a", record.event_id)
        assert await repo.due_deliveries("consumer-a", now, 10) == []

    async def test_retry_snapshot_survives_event_purge(self):
        repo = make_repo()
        record = (await repo.append([make_draft(data={"value": 1})]))[0]
        await repo.record_delivery_failure(
            "consumer-a", record, "boom", time.time() - 1
        )
        await repo.purge_task(record.task_id)

        assert await repo.get(record.event_id) is None
        due = await repo.due_deliveries("consumer-a", time.time(), 10)
        assert len(due) == 1
        assert due[0].record.data == {"value": 1}

    async def test_dead_letter_capacity_replay_and_purge(self):
        repo = make_repo(max_dead_letters=2)
        records = await repo.append([
            make_draft(EventType.CREATED, "task-1"),
            make_draft(EventType.CREATED, "task-2"),
            make_draft(EventType.CREATED, "task-3"),
        ])
        first, second, third = records

        await repo.record_delivery_failure(
            "consumer-a", first, "boom", time.time() - 1
        )
        await repo.move_to_dead_letter("consumer-a", first, "retry exhausted")
        letters = await repo.list_dead_letters("consumer-a")
        assert len(letters) == 1
        assert letters[0].attempts == 1
        assert letters[0].reason == "retry exhausted"
        assert await repo.count_dead_letters() == 1
        assert await repo.count_dead_letters("consumer-a") == 1
        assert await repo.count_dead_letters("consumer-b") == 0

        await repo.move_to_dead_letter("consumer-a", second, "bad")
        with pytest.raises(EventStoreFullError) as error:
            await repo.move_to_dead_letter("consumer-a", third, "bad")
        assert error.value.reason == "dead_letter"
        assert error.value.consumer == "consumer-a"
        assert await repo.count_dead_letters() == 2

        assert [letter.event_id for letter in await repo.list_dead_letters()] == [
            first.event_id,
            second.event_id,
        ]
        page = await repo.list_dead_letters(limit=1, offset=1)
        assert [letter.event_id for letter in page] == [second.event_id]

        assert await repo.replay_dead_letter(first.event_id) is True
        assert [letter.event_id for letter in await repo.list_dead_letters()] == [
            second.event_id
        ]
        due = await repo.due_deliveries("consumer-a", time.time(), 10)
        assert [(item.record.event_id, item.attempts) for item in due] == [
            (first.event_id, 0)
        ]

        await repo.move_to_dead_letter("consumer-a", third, "bad")
        assert await repo.replay_dead_letter("evt_missing") is False
        assert await repo.count_dead_letters() == 2
        assert await repo.purge_dead_letters("consumer-a") == 2
        assert await repo.count_dead_letters() == 0
        assert await repo.purge_dead_letters() == 0

    async def test_dead_letter_snapshot_survives_event_purge(self):
        repo = make_repo()
        record = (await repo.append([make_draft(data={"value": 2})]))[0]
        await repo.purge_task(record.task_id)
        await repo.move_to_dead_letter("consumer-a", record, "bad")

        assert await repo.get(record.event_id) is None
        letters = await repo.list_dead_letters("consumer-a")
        assert letters[0].record.data == {"value": 2}


class TestEventRepositoryFactory:
    def test_disabled_returns_none(self):
        assert StorageFactory.create_event_repository(
            StorageConfig.memory(), EventStoreConfig()
        ) is None

    def test_memory_repository_created(self):
        task_repo = MemoryTaskRepository()
        repo = StorageFactory.create_event_repository(
            StorageConfig.memory(),
            {"enabled": True},
            task_repo=task_repo,
        )
        assert isinstance(repo, MemoryEventRepository)

    def test_redis_repository_created(self):
        from neotask.storage.redis import RedisEventRepository

        repo = StorageFactory.create_event_repository(
            StorageConfig.redis("redis://127.0.0.1:6379/12"),
            EventStoreConfig(enabled=True),
        )
        assert isinstance(repo, RedisEventRepository)
