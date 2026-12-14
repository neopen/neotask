"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_internal_priority.py
@Description: v1.9 系统内部优先级保留带、公开入口校验与内部重排队接线
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import asyncio
import os
import time

import pytest

from neotask import (
    InvalidPriorityError,
    TaskPool,
    TaskPoolConfig,
    wait_for_signal,
)
from neotask.common.constants import RequeueSource, SystemPriority
from neotask.common.exceptions import TaskSchedulerError
from neotask.contrib.prometheus import MetricsExporter
from neotask.models.task import TaskPriority
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.redis import RedisQueueRepository


def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def test_coerce_rejects_system_and_out_of_range():
    assert TaskPriority.coerce(0) is TaskPriority.CRITICAL
    assert TaskPriority.coerce(TaskPriority.LOW) is TaskPriority.LOW

    for bad in (-1, -3, 4, True, 1.5, "2", None):
        with pytest.raises(InvalidPriorityError):
            TaskPriority.coerce(bad)

    assert issubclass(InvalidPriorityError, ValueError)
    assert issubclass(InvalidPriorityError, TaskSchedulerError)


@pytest.mark.asyncio
async def test_memory_queue_internal_band_ordering_and_counters():
    queue = QueueScheduler(max_size=100)
    await queue.push("user-low", TaskPriority.LOW.value)
    await queue.push("user-critical", TaskPriority.CRITICAL.value)
    await queue.push_internal("recovery", SystemPriority.RECOVERY, source=RequeueSource.RECOVERY)
    await queue.push_internal("timeout", SystemPriority.TIMEOUT, source=RequeueSource.TIMEOUT)
    await queue.push_internal("signal", SystemPriority.SIGNAL, source=RequeueSource.SIGNAL)

    depth = await queue.count_by_priority()
    assert depth["system"] == 3
    assert depth[TaskPriority.CRITICAL.value] == 1
    assert depth[TaskPriority.LOW.value] == 1

    assert queue.internal_requeues_snapshot() == {
        RequeueSource.SIGNAL: 1,
        RequeueSource.TIMEOUT: 1,
        RequeueSource.RECOVERY: 1,
    }
    assert queue.resolve_priority("signal") == SystemPriority.SIGNAL
    assert queue.resolve_priority("user-low") is None

    assert await queue.pop(5) == [
        "signal",
        "timeout",
        "recovery",
        "user-critical",
        "user-low",
    ]


@pytest.mark.asyncio
async def test_restore_internal_bypasses_capacity_and_records_source():
    queue = QueueScheduler(max_size=1)
    assert await queue.push("user", TaskPriority.NORMAL.value) is True
    assert await queue.restore_internal("recovered") is True
    assert await queue.size() == 2
    assert queue.resolve_priority("recovered") == SystemPriority.RECOVERY
    assert queue.internal_requeues_snapshot()[RequeueSource.RECOVERY] == 1


@pytest.mark.asyncio
async def test_push_internal_rejects_user_and_out_of_band_values():
    queue = QueueScheduler(max_size=10)
    for bad in (0, 3, SystemPriority.MIN - 1, 1):
        with pytest.raises(InvalidPriorityError):
            await queue.push_internal("x", bad, source=RequeueSource.TIMEOUT)


@pytest.mark.asyncio
async def test_sqlite_queue_internal_band_and_system_bucket(sqlite_queue_repo):
    queue = QueueScheduler(sqlite_queue_repo, max_size=100)
    await queue.push("user", TaskPriority.NORMAL.value)
    await queue.push_internal("signal", SystemPriority.SIGNAL, source=RequeueSource.SIGNAL)

    depth = await queue.count_by_priority()
    assert depth["system"] == 1

    # SQLite 的 DELETE ... RETURNING 不保证返回行顺序，逐条出队验证选择顺序
    assert await queue.pop(1) == ["signal"]
    assert await queue.pop(1) == ["user"]


@pytest.mark.asyncio
async def test_redis_queue_internal_band_and_system_bucket():
    redis_url = os.environ.get("REDIS_TEST_URL")
    if not redis_url:
        pytest.skip("REDIS_TEST_URL not set")

    import redis.asyncio as aioredis

    client = aioredis.from_url(redis_url, decode_responses=True)
    repo = RedisQueueRepository(redis_url)
    try:
        await client.flushdb()
        queue = QueueScheduler(repo, max_size=100)
        await queue.push("user", TaskPriority.LOW.value)
        await queue.push_internal("timeout", SystemPriority.TIMEOUT, source=RequeueSource.TIMEOUT)

        depth = await queue.count_by_priority()
        assert depth["system"] == 1
        assert depth[TaskPriority.LOW.value] == 1

        assert await queue.pop(2) == ["timeout", "user"]
    finally:
        await repo.close()
        await client.close()


def test_task_pool_public_entries_reject_system_priority():
    def handler(data):
        return None

    pool = TaskPool(handler, TaskPoolConfig.memory())
    pool.start()
    try:
        for bad in (-1, 4, True):
            with pytest.raises(InvalidPriorityError):
                pool.submit({}, priority=bad)
            with pytest.raises(InvalidPriorityError):
                pool.submit_many([{}], priority=bad)
            with pytest.raises(InvalidPriorityError):
                pool.submit_batch([{}], priority=bad)
            with pytest.raises(InvalidPriorityError):
                pool.create_pending_task({}, priority=bad)
    finally:
        pool.shutdown()


def test_signal_wakeup_uses_signal_band():
    async def handler(data):
        return {"approved": await wait_for_signal("go")}

    pool = TaskPool(handler, TaskPoolConfig.memory())
    captured = []
    original = pool._queue_scheduler.push_internal

    async def spy(task_id, priority, *, source, delay=0.0):
        captured.append((priority, source))
        return await original(task_id, priority, source=source, delay=delay)

    pool._queue_scheduler.push_internal = spy
    pool.start()
    try:
        task_id = pool.submit({"job": "signal"})
        assert _wait_until(lambda: (pool.get_task(task_id) or {}).get("status") == "waiting")
        assert pool.signal(task_id, "resume") is True
        assert pool.wait_for_result(task_id, timeout=10) == {"approved": "resume"}
        assert captured[0] == (SystemPriority.SIGNAL, RequeueSource.SIGNAL)
    finally:
        pool.shutdown()


def test_normal_retry_keeps_user_priority():
    async def flaky_handler(data):
        raise RuntimeError("boom")

    config = TaskPoolConfig.memory()
    config.max_retries = 1
    config.retry_delay = 0
    config.enable_prefetch = False
    pool = TaskPool(flaky_handler, config)
    pushed = []
    internal = []
    original_push = pool._queue_scheduler.push
    original_internal = pool._queue_scheduler.push_internal

    async def push_spy(task_id, priority, delay=0.0):
        pushed.append(priority)
        return await original_push(task_id, priority, delay=delay)

    async def internal_spy(task_id, priority, *, source, delay=0.0):
        internal.append((priority, source))
        return await original_internal(task_id, priority, source=source, delay=delay)

    pool._queue_scheduler.push = push_spy
    pool._queue_scheduler.push_internal = internal_spy
    pool.start()
    try:
        pool.submit({"job": "retry"}, priority=TaskPriority.LOW)
        assert _wait_until(lambda: bool(pushed), timeout=10)
        assert pushed[0] == TaskPriority.LOW.value
        assert internal == []
    finally:
        pool.shutdown()


def test_timeout_retry_uses_timeout_band():
    async def slow_handler(data):
        await asyncio.sleep(0.5)

    config = TaskPoolConfig.memory()
    config.task_timeout = 0.05
    config.max_retries = 1
    config.retry_delay = 0
    config.enable_prefetch = False
    pool = TaskPool(slow_handler, config)
    captured = []
    original = pool._queue_scheduler.push_internal

    async def spy(task_id, priority, *, source, delay=0.0):
        captured.append((priority, source))
        return await original(task_id, priority, source=source, delay=delay)

    pool._queue_scheduler.push_internal = spy
    pool.start()
    try:
        pool.submit({"job": "timeout"})
        assert _wait_until(lambda: bool(captured), timeout=10)
        assert captured[0] == (SystemPriority.TIMEOUT, RequeueSource.TIMEOUT)
    finally:
        pool.shutdown()


def test_prometheus_exports_system_queue_and_internal_requeues():
    snapshot = {
        "queue_depth_by_priority": {0: 0, 1: 0, 2: 1, 3: 0, "system": 2},
        "internal_requeues": {
            RequeueSource.SIGNAL: 1,
            RequeueSource.TIMEOUT: 2,
            RequeueSource.RECOVERY: 3,
        },
    }
    provider = type(
        "Provider",
        (),
        {
            "get_metrics": lambda self: dict(snapshot),
            "get_metrics_async": None,
        },
    )()
    text = MetricsExporter(provider).render()

    assert 'neotask_queue_depth{node_id="",storage_backend="",priority="system"} 2' in text
    assert (
        'neotask_internal_requeues_total{node_id="",storage_backend="",source="signal"} 1' in text
    )
    assert (
        'neotask_internal_requeues_total{node_id="",storage_backend="",source="recovery"} 3' in text
    )
    assert 'neotask_queue_size{node_id="",storage_backend=""} 3' in text
