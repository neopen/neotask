"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_group_limits_integration.py
@Description: 分组限流集成测试 — 准入、挂起释放、取消、严格校验与持久化
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

import asyncio
import os
import time

import pytest

from neotask import (
    GroupLimit,
    SchedulerConfig,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
    UnknownGroupError,
    wait_for_signal,
)
from neotask.core.engine import EngineConfig, TaskEngine
from neotask.models.config import StorageType
from neotask.models.task import Task
from neotask.storage.redis import RedisTaskRepository


def _engine_config(work, **overrides) -> EngineConfig:
    values = {"executor_func": work, "event_queue_max_size": 1000}
    values.update(overrides)
    return EngineConfig(**values)


async def _await_until(predicate, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met before timeout")


async def test_group_concurrency_cap_and_metrics():
    active = 0
    peak = 0
    gate_open = asyncio.Event()

    async def work(data):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await gate_open.wait()
        active -= 1
        return data["index"]

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=8,
            group_limits={"llm": GroupLimit(max_concurrency=2)},
        )
    )
    await engine.start()
    try:
        task_ids = [
            await engine.submit({"index": index}, group="llm") for index in range(4)
        ]

        async def two_running() -> bool:
            return await _running(engine, "llm") == 2

        await _await_until(two_running)
        await asyncio.sleep(0.05)
        assert peak == 2

        gate_open.set()
        results = [await engine.wait(task_id, timeout=5) for task_id in task_ids]

        assert sorted(results) == [0, 1, 2, 3]
        assert (await engine.get_stats())["group_running"] == {}
    finally:
        await engine.stop()


async def _running(engine: TaskEngine, group: str) -> int:
    stats = await engine.get_stats()
    return stats["group_running"].get(group, 0)


async def test_rate_limit_defers_without_failing():
    async def work(data):
        await asyncio.sleep(0.01)
        return data["index"]

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=4,
            group_limits={"llm": GroupLimit(rate=1, per_seconds=0.1)},
        )
    )
    await engine.start()
    try:
        task_ids = [
            await engine.submit({"index": index}, group="llm") for index in range(3)
        ]
        results = [await engine.wait(task_id, timeout=10) for task_id in task_ids]

        stats = await engine.get_stats()
        assert sorted(results) == [0, 1, 2]
        assert stats["group_deferrals_total"] > 0
        assert stats["group_deferrals"]["llm"] == stats["group_deferrals_total"]
        assert stats["failed"] == 0
        assert stats["group_running"] == {}
    finally:
        await engine.stop()


async def test_queue_rejection_falls_back_to_blocking_acquire():
    """队列拒绝延迟重排时，worker 必须阻塞等待名额而不是丢弃任务"""
    release = asyncio.Event()
    rejected = asyncio.Event()
    active = 0
    peak = 0

    async def work(data):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if data["index"] == 0:
            await release.wait()
        active -= 1
        return data["index"]

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=2,
            group_limits={"llm": GroupLimit(max_concurrency=1)},
        )
    )
    await engine.start()
    queue = engine._queue_scheduler
    original_push = queue.push

    async def rejecting_push(task_id, priority, delay=0):
        # 只拒绝分组饱和后的延迟重排，正常提交仍入队
        if delay > 0:
            rejected.set()
            return False
        return await original_push(task_id, priority, delay)

    queue.push = rejecting_push
    try:
        first = await engine.submit({"index": 0}, group="llm")

        async def one_running() -> bool:
            return await _running(engine, "llm") == 1

        await _await_until(one_running)

        second = await engine.submit({"index": 1}, group="llm")
        await asyncio.wait_for(rejected.wait(), timeout=5)

        await asyncio.sleep(0.05)
        assert await engine.get_status(second) == "pending"

        release.set()
        assert await engine.wait(first, timeout=5) == 0
        assert await engine.wait(second, timeout=5) == 1

        stats = await engine.get_stats()
        assert peak == 1
        assert stats["failed"] == 0
        assert stats["group_deferrals_total"] == 0
        assert stats["group_running"] == {}
    finally:
        release.set()
        await engine.stop()


async def test_admission_wait_is_not_counted_by_task_timeout():
    async def work(data):
        return data["index"]

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=2,
            task_timeout=0.3,
            group_limits={"llm": GroupLimit(rate=1, per_seconds=0.3)},
        )
    )
    await engine.start()
    try:
        first = await engine.submit({"index": 0}, group="llm")
        second = await engine.submit({"index": 1}, group="llm")

        assert await engine.wait(first, timeout=5) == 0
        assert await engine.wait(second, timeout=5) == 1
        assert (await engine.get_stats())["failed"] == 0
    finally:
        await engine.stop()


async def test_suspended_task_releases_group_slot():
    async def work(data):
        if data.get("wait"):
            payload = await wait_for_signal("approve", timeout=5)
            return {"approved": payload}
        return "plain"

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=2,
            group_limits={"llm": GroupLimit(max_concurrency=1)},
        )
    )
    await engine.start()
    try:
        waiting_id = await engine.submit({"wait": True}, group="llm")

        async def is_waiting() -> bool:
            return await _status(engine, waiting_id) == "waiting"

        await _await_until(is_waiting)

        plain_id = await engine.submit({"wait": False}, group="llm")
        assert await engine.wait(plain_id, timeout=5) == "plain"

        assert await engine.signal(waiting_id, "ok") is True
        assert await engine.wait(waiting_id, timeout=5) == {"approved": "ok"}
        assert (await engine.get_stats())["group_running"] == {}
    finally:
        await engine.stop()


async def _status(engine: TaskEngine, task_id: str):
    return await engine.get_status(task_id)


async def test_cancel_deferred_task_does_not_leak_slot():
    release = asyncio.Event()

    async def work(data):
        if data["index"] == 0:
            await release.wait()
        return data["index"]

    engine = TaskEngine(
        _engine_config(
            work,
            worker_concurrency=4,
            group_limits={"llm": GroupLimit(max_concurrency=1)},
        )
    )
    await engine.start()
    try:
        first_id = await engine.submit({"index": 0}, group="llm")

        async def one_running() -> bool:
            return await _running(engine, "llm") == 1

        await _await_until(one_running)

        second_id = await engine.submit({"index": 1}, group="llm")

        async def has_deferrals() -> bool:
            return await _deferrals(engine) > 0

        await _await_until(has_deferrals)

        assert await engine.cancel(second_id) is True
        assert await engine.get_status(second_id) == "cancelled"

        release.set()
        assert await engine.wait(first_id, timeout=5) == 0

        assert await _running(engine, "llm") == 0
    finally:
        await engine.stop()


async def _deferrals(engine: TaskEngine) -> int:
    return (await engine.get_stats())["group_deferrals_total"]


async def test_strict_groups_reject_unregistered_group():
    async def work(data):
        return data

    engine = TaskEngine(
        _engine_config(
            work,
            strict_groups=True,
            group_limits={"llm": GroupLimit(max_concurrency=1)},
        )
    )
    await engine.start()
    try:
        with pytest.raises(UnknownGroupError):
            await engine.submit({"x": 1}, group="other")

        stats = await engine.get_stats()
        assert stats["total"] == 0
    finally:
        await engine.stop()


async def test_engine_batch_shares_single_group():
    async def work(data):
        return data["index"]

    engine = TaskEngine(
        _engine_config(work, group_limits={"llm": GroupLimit(max_concurrency=2)})
    )
    await engine.start()
    try:
        task_ids = await engine.submit_batch(
            [{"index": 0}, {"index": 1}], group="llm"
        )
        results = [await engine.wait(task_id, timeout=5) for task_id in task_ids]

        assert results == [0, 1]
        for task_id in task_ids:
            assert (await engine.get_task(task_id))["task_group"] == "llm"
    finally:
        await engine.stop()


async def test_group_persists_in_redis():
    url = os.environ.get("REDIS_TEST_URL", "redis://127.0.0.1:16379/0")
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(url, decode_responses=True, socket_connect_timeout=2)
        try:
            await client.ping()
        finally:
            await client.close()
    except Exception:
        pytest.skip("Redis not available")

    repo = RedisTaskRepository(url)
    await repo.ensure_ready()
    task = Task(task_id="TSK_GROUP_REDIS", data={"x": 1}, group="crawl")
    try:
        await repo.save(task)
        restored = await repo.get("TSK_GROUP_REDIS")
        assert restored.group == "crawl"
    finally:
        try:
            await repo.delete("TSK_GROUP_REDIS")
        finally:
            await repo.close()


async def test_group_persists_across_sqlite_reopen(tmp_path):
    async def work(data):
        return data["index"]

    db_path = str(tmp_path / "group.db")

    engine = TaskEngine(
        _engine_config(
            work,
            storage_type=StorageType.SQLITE,
            sqlite_path=db_path,
            group_limits={"llm": GroupLimit(max_concurrency=1)},
        )
    )
    await engine.start()
    try:
        task_id = await engine.submit(
            {"index": 7}, task_id="TSK_GROUP_SQLITE", group="llm"
        )
        assert await engine.wait(task_id, timeout=5) == 7
    finally:
        await engine.stop()

    reopened = TaskEngine(
        _engine_config(
            work,
            storage_type=StorageType.SQLITE,
            sqlite_path=db_path,
        )
    )
    await reopened.start()
    try:
        task = await reopened.get_task("TSK_GROUP_SQLITE")
        assert task["task_group"] == "llm"
        assert task["status"] == "success"
    finally:
        await reopened.stop()


def test_pool_strict_groups_reject_unregistered_group():
    async def work(data):
        return data

    config = TaskPoolConfig(
        strict_groups=True,
        group_limits={"llm": GroupLimit(max_concurrency=1)},
    )
    with TaskPool(executor=work, config=config) as pool:
        with pytest.raises(UnknownGroupError):
            pool.submit({"x": 1}, group="other")


def test_scheduler_strict_groups_reject_periodic():
    async def work(data):
        return data

    config = SchedulerConfig(
        strict_groups=True,
        group_limits={"llm": GroupLimit(max_concurrency=1)},
        enable_periodic_manager=False,
        enable_time_wheel=False,
        scan_interval=0.05,
    )
    scheduler = TaskScheduler(executor=work, config=config)
    scheduler.start()
    try:
        with pytest.raises(UnknownGroupError):
            scheduler.submit_interval(
                {"x": 1}, interval_seconds=60, group="other"
            )
    finally:
        scheduler.shutdown()


def test_pool_and_scheduler_forward_group():
    async def work(data):
        return data

    pool_config = TaskPoolConfig(
        group_limits={"llm": GroupLimit(max_concurrency=1)}
    )
    with TaskPool(executor=work, config=pool_config) as pool:
        task_id = pool.submit({"x": 1}, group="llm")
        assert pool.wait_for_result(task_id, timeout=10) == {"x": 1}
        assert pool.get_task(task_id)["task_group"] == "llm"

        batch_ids = pool.submit_many([{"x": 2}, {"x": 3}], group="llm")
        for batch_id in batch_ids:
            pool.wait_for_result(batch_id, timeout=10)
            assert pool.get_task(batch_id)["task_group"] == "llm"

    scheduler_config = SchedulerConfig(
        group_limits={"llm": GroupLimit(max_concurrency=1)},
        enable_periodic_manager=False,
        enable_time_wheel=False,
        scan_interval=0.05,
    )
    scheduler = TaskScheduler(executor=work, config=scheduler_config)
    scheduler.start()
    try:
        delayed_id = scheduler.submit_delayed(
            {"x": 4}, delay_seconds=0.01, group="llm"
        )
        assert scheduler.wait_for_result(delayed_id, timeout=10) == {"x": 4}
        assert scheduler.get_task(delayed_id)["task_group"] == "llm"
    finally:
        scheduler.shutdown()
