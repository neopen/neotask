"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_update_priority.py
@Description: v1.11 update_priority：PENDING 限定、三后端重排与延迟任务兼容
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import pytest
import redis.asyncio as aioredis

from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import TaskPool, TaskPoolConfig
from neotask.common.exceptions import InvalidPriorityError
from neotask.models.task import TaskPriority, TaskStatus


async def _noop(data):
    return data


@pytest.fixture
async def redis_clean():
    client = aioredis.from_url(
        TEST_REDIS_URL, socket_connect_timeout=2, socket_timeout=2
    )
    try:
        await client.ping()
        await client.flushdb()
    except Exception:
        pytest.skip("Redis not available")
    finally:
        await client.close()


class TestUpdatePriorityValidation:
    async def test_invalid_priority_values_raise(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.LOW
            )
            for bad in (-1, 4, 2.0, "1", True, None):
                with pytest.raises(InvalidPriorityError):
                    await pool.update_priority_async(task_id, bad)
            with pytest.raises(InvalidPriorityError):
                pool.update_priority(task_id, -1)
            task = await pool._lifecycle.get_task(task_id, refresh=True)
            assert task.priority == TaskPriority.LOW
        finally:
            pool.shutdown(graceful=False)

    async def test_missing_task_returns_false(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            assert pool.update_priority("missing", 0) is False
            assert await pool.update_priority_async("missing", 0) is False

    async def test_non_pending_task_rejected(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task = await pool._lifecycle.create_task(
                {"n": 1}, priority=TaskPriority.LOW
            )
            task.status = TaskStatus.RUNNING
            await pool._task_repo.save(task)

            assert await pool.update_priority_async(task.task_id, 0) is False
            refreshed = await pool._lifecycle.get_task(
                task.task_id, refresh=True
            )
            assert refreshed.priority == TaskPriority.LOW
        finally:
            pool.shutdown(graceful=False)

    async def test_priority_enum_accepted(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.LOW
            )
            assert await pool.update_priority_async(
                task_id, TaskPriority.CRITICAL
            )
            task = await pool._lifecycle.get_task(task_id, refresh=True)
            assert task.priority == TaskPriority.CRITICAL
        finally:
            pool.shutdown(graceful=False)


class TestUpdatePriorityBackends:
    async def test_memory_reorders_immediate_queue(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            first = await pool.submit_async({"n": 1}, priority=TaskPriority.LOW)
            second = await pool.submit_async(
                {"n": 2}, priority=TaskPriority.NORMAL
            )
            before = await pool._queue_scheduler._priority_queue.peek(10)
            assert before == [second, first]

            assert pool.update_priority(first, 0) is True
            after = await pool._queue_scheduler._priority_queue.peek(10)
            assert after == [first, second]
            assert pool.get_task(first)["priority"] == 0
            assert await pool._queue_scheduler.size() == 2
        finally:
            pool.shutdown(graceful=False)

    async def test_sqlite_reorders_immediate_queue(self, tmp_path):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.sqlite(str(tmp_path / "priority.db")),
        )
        pool.start()
        pool.pause()
        try:
            first = await pool.submit_async({"n": 1}, priority=TaskPriority.LOW)
            second = await pool.submit_async(
                {"n": 2}, priority=TaskPriority.HIGH
            )
            before = await pool._queue_scheduler._priority_queue.peek(10)
            assert before == [second, first]

            assert await pool.update_priority_async(first, 0) is True
            after = await pool._queue_scheduler._priority_queue.peek(10)
            assert after == [first, second]
            task = await pool._lifecycle.get_task(first, refresh=True)
            assert task.priority == TaskPriority.CRITICAL
        finally:
            pool.shutdown(graceful=False)

    @skip_if_no_redis
    async def test_redis_reorders_immediate_queue(self, redis_clean, clean_redis):
        pool = TaskPool(
            executor=_noop, config=TaskPoolConfig.redis(TEST_REDIS_URL)
        )
        pool.start()
        pool.pause()
        try:
            first = await pool.submit_async({"n": 1}, priority=TaskPriority.LOW)
            second = await pool.submit_async(
                {"n": 2}, priority=TaskPriority.HIGH
            )
            before = await pool._queue_scheduler._priority_queue.peek(10)
            assert before == [second, first]

            assert await pool.update_priority_async(first, 0) is True
            after = await pool._queue_scheduler._priority_queue.peek(10)
            assert after == [first, second]
            task = await pool._lifecycle.get_task(first, refresh=True)
            assert task.priority == TaskPriority.CRITICAL
        finally:
            pool.shutdown(graceful=False)


class TestUpdatePriorityDelayedAndBlocked:
    async def test_memory_delayed_task_updates_priority_record(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.LOW, delay=30
            )
            assert await pool.update_priority_async(task_id, 0) is True
            delayed_task = pool._queue_scheduler._delayed_queue._tasks[task_id]
            assert delayed_task.priority == 0
            assert await pool._queue_scheduler.queue_state(task_id) == {
                "queued": False,
                "delayed": True,
            }
        finally:
            pool.shutdown(graceful=False)

    async def test_sqlite_delayed_task_updates_priority_record(self, tmp_path):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.sqlite(str(tmp_path / "priority_delay.db")),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.LOW, delay=30
            )
            assert await pool.update_priority_async(task_id, 0) is True
            snapshot = await pool._queue_repo.snapshot()
            entry = next(item for item in snapshot if item[0] == task_id)
            assert entry[1] == 0
            assert entry[2] > 0
        finally:
            pool.shutdown(graceful=False)

    @skip_if_no_redis
    async def test_redis_delayed_task_updates_priority_record(
        self, redis_clean, clean_redis
    ):
        pool = TaskPool(
            executor=_noop, config=TaskPoolConfig.redis(TEST_REDIS_URL)
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.LOW, delay=30
            )
            assert await pool.update_priority_async(task_id, 0) is True
            snapshot = await pool._queue_repo.snapshot()
            entry = next(item for item in snapshot if item[0] == task_id)
            assert entry[1] == 0
            assert entry[2] > 0
        finally:
            pool.shutdown(graceful=False)

    async def test_blocked_child_updates_field_only(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            parent = await pool._lifecycle.create_task({"step": "parent"})
            child_id = await pool.submit_async(
                {"step": "child"},
                priority=TaskPriority.LOW,
                depends_on=parent.task_id,
            )
            assert await pool.update_priority_async(child_id, 0) is True
            task = await pool._lifecycle.get_task(child_id, refresh=True)
            assert task.priority == TaskPriority.CRITICAL
            assert task.restore_pending is False
            explain = await pool.explain_task_async(child_id)
            assert explain["priority"] == 0
            assert explain["dependency"]["blocked"] is True
        finally:
            pool.shutdown(graceful=False)

    async def test_same_priority_is_noop_success(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, priority=TaskPriority.HIGH
            )
            assert await pool.update_priority_async(
                task_id, TaskPriority.HIGH
            ) is True
            assert await pool._queue_scheduler.size() == 1
        finally:
            pool.shutdown(graceful=False)
