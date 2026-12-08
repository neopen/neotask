"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event_dispatcher.py
@Description: v1.6 持久化事件分发器测试（位点、退避重试、死信与背压）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/7
"""

import asyncio
import time

import pytest

from neotask.common.constants import EventType
from neotask.event.durable import DurableEventDispatcher
from neotask.models.config import EventStoreConfig
from neotask.models.event import EventDraft
from neotask.storage.memory import MemoryEventRepository


def make_repo(**config):
    return MemoryEventRepository(EventStoreConfig(enabled=True, **config))


def dispatcher_config(**kwargs):
    defaults = {
        "delivery_poll_interval": 0.01,
        "delivery_batch_size": 10,
        "delivery_max_attempts": 3,
        "delivery_retry_base_seconds": 0.01,
        "delivery_retry_max_seconds": 0.02,
    }
    defaults.update(kwargs)
    return EventStoreConfig(enabled=True, **defaults)


def draft(event_type=EventType.CREATED, task_id="t1"):
    return EventDraft(event_type, task_id)


async def wait_until(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met in time")


class TestEventDispatcherDelivery:
    async def test_earliest_delivers_history_and_commits_offset(self):
        repo = make_repo()
        await repo.append([draft("t1"), draft("t2")])
        dispatcher = DurableEventDispatcher(repo, dispatcher_config())
        received = []

        async def handler(record):
            received.append(record.sequence)

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            await wait_until(lambda: len(received) == 2)
            assert received == [1, 2]
            assert await repo.get_offset("c1") == 2
        finally:
            await dispatcher.stop()

    async def test_latest_skips_existing_history(self):
        repo = make_repo()
        await repo.append([draft("t1")])
        dispatcher = DurableEventDispatcher(repo, dispatcher_config())
        received = []

        async def handler(record):
            received.append(record.sequence)

        await dispatcher.register("c1", handler, "latest")
        await repo.append([draft("t2")])
        await dispatcher.start()
        try:
            await wait_until(lambda: received == [2])
        finally:
            await dispatcher.stop()

    async def test_retry_then_success_advances_offset(self):
        repo = make_repo()
        await repo.append([draft("t1")])
        dispatcher = DurableEventDispatcher(
            repo, dispatcher_config(delivery_max_attempts=3)
        )
        calls = []

        async def handler(record):
            calls.append(record.sequence)
            if len(calls) == 1:
                raise RuntimeError("transient")

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            await wait_until(lambda: len(calls) >= 2)
            assert calls == [1, 1]
            assert await repo.get_offset("c1") == 1
            assert await repo.due_deliveries(
                "c1", time.time() + 1, 10
            ) == []
            assert dispatcher.stats == {
                "delivered": 1,
                "retried": 1,
                "dead_lettered": 0,
            }
        finally:
            await dispatcher.stop()

    async def test_exhausted_retries_move_to_dead_letter(self):
        repo = make_repo()
        await repo.append([draft("t1")])
        dispatcher = DurableEventDispatcher(
            repo,
            dispatcher_config(
                delivery_max_attempts=2,
                delivery_retry_base_seconds=0.001,
                delivery_retry_max_seconds=0.002,
            ),
        )

        async def handler(record):
            raise RuntimeError("always")

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            deadline = time.monotonic() + 2.0
            letters = []
            while time.monotonic() < deadline:
                letters = await repo.list_dead_letters("c1")
                if letters:
                    break
                await asyncio.sleep(0.01)
        finally:
            await dispatcher.stop()

        assert len(letters) == 1
        assert letters[0].event_id == "evt_1"
        assert await repo.get_offset("c1") == 1
        assert dispatcher.stats["dead_lettered"] == 1
        assert dispatcher.stats["retried"] == 2
        assert dispatcher.stats["delivered"] == 0

    async def test_dead_letter_full_applies_backpressure(self):
        repo = make_repo(max_dead_letters=1)
        first = (await repo.append([draft("t1")]))[0]
        await repo.move_to_dead_letter("other", first, "filled")
        await repo.append([draft("t2")])

        dispatcher = DurableEventDispatcher(
            repo,
            dispatcher_config(
                delivery_max_attempts=1,
                delivery_retry_base_seconds=0.001,
                delivery_retry_max_seconds=0.002,
            ),
        )
        calls = []

        async def handler(record):
            calls.append(record.sequence)
            raise RuntimeError("always")

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            await wait_until(lambda: len(calls) >= 1)
            await asyncio.sleep(0.05)
            assert await repo.get_offset("c1") == 0
            assert len(await repo.list_dead_letters()) == 1
        finally:
            await dispatcher.stop()


class TestEventDispatcherControl:
    async def test_duplicate_register_and_invalid_start_from(self):
        repo = make_repo()
        dispatcher = DurableEventDispatcher(repo, dispatcher_config())

        async def handler(record):
            return None

        await dispatcher.register("c1", handler)

        with pytest.raises(ValueError):
            await dispatcher.register("c1", handler)
        with pytest.raises(ValueError):
            await dispatcher.register("c2", handler, "middle")
        with pytest.raises(ValueError):
            await dispatcher.register("", handler)
        with pytest.raises(TypeError):
            await dispatcher.register("c3", "not-callable")

    async def test_reset_validates_and_rewinds(self):
        repo = make_repo()
        await repo.append([draft("t1"), draft("t2")])
        dispatcher = DurableEventDispatcher(repo, dispatcher_config())

        async def handler(record):
            return None

        await dispatcher.register("c1", handler, "latest")
        assert await repo.get_offset("c1") == 2

        await dispatcher.reset("c1", 1)
        assert await repo.get_offset("c1") == 1
        with pytest.raises(ValueError):
            await dispatcher.reset("c1", 3)
        with pytest.raises(ValueError):
            await dispatcher.reset("c1", -1)

    async def test_unregister_keeps_offset_for_resume(self):
        repo = make_repo()
        await repo.append([draft("t1")])
        dispatcher = DurableEventDispatcher(repo, dispatcher_config())
        received = []

        async def handler(record):
            received.append(record.sequence)

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        await wait_until(lambda: received == [1])
        await dispatcher.unregister("c1")
        assert await repo.get_offset("c1") == 1

        await repo.append([draft("t2")])
        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            await wait_until(lambda: received == [1, 2])
        finally:
            await dispatcher.stop()

    async def test_cursor_expired_realigns_to_watermark(self):
        repo = make_repo()
        await repo.append([draft("t1"), draft("t2")])
        await repo.purge_task("t1")

        dispatcher = DurableEventDispatcher(repo, dispatcher_config())
        received = []

        async def handler(record):
            received.append(record.sequence)

        await dispatcher.register("c1", handler, "earliest")
        await dispatcher.start()
        try:
            await asyncio.sleep(0.05)
            assert await repo.get_offset("c1") == 2
            await repo.append([draft("t3")])
            await wait_until(lambda: received == [3])
        finally:
            await dispatcher.stop()


def test_dispatcher_constructs_without_running_event_loop():
    """Python 3.8：无运行中循环的线程构造 Dispatcher 不得触碰事件循环"""
    dispatcher = DurableEventDispatcher(make_repo(), dispatcher_config())

    assert dispatcher.consumers == {}
    assert dispatcher.stats == {
        "delivered": 0,
        "retried": 0,
        "dead_lettered": 0,
    }
