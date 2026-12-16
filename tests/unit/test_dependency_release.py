"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_dependency_release.py
@Description: v1.11 父成功释放：入队顺序、幂等、崩溃恢复与启动补偿
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

from datetime import datetime, timezone

import pytest
import redis.asyncio as aioredis

from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import TaskPool, TaskPoolConfig
from neotask.models.task import TaskStatus


@pytest.fixture
async def redis_clean():
    """探测并清空测试库，避免残留 PENDING 任务被启动恢复执行"""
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


async def _make_terminal_parent(pool, status):
    parent = await pool._lifecycle.create_task({"step": "parent"})
    parent.status = status
    parent.completed_at = datetime.now(timezone.utc)
    if status == TaskStatus.SUCCESS:
        parent.result = {"ok": True}
    else:
        parent.error = "boom"
    await pool._lifecycle._task_repo.save(parent)
    return parent.task_id


def _executor_recording(order):
    async def handler(data):
        order.append(data.get("step"))
        return {"step": data.get("step")}
    return handler


# ========== 端到端：父成功自动释放子任务 ==========

class TestReleaseEndToEnd:
    def test_memory_releases_child(self):
        order = []
        with TaskPool(
            executor=_executor_recording(order),
            config=TaskPoolConfig.memory(),
        ) as pool:
            parent_id = pool.submit({"step": "parent"})
            child_id = pool.submit({"step": "child"}, depends_on=parent_id)

            result = pool.wait_for_result(child_id, timeout=10)

            assert result == {"step": "child"}
            assert order == ["parent", "child"]
            assert pool.get_parent(child_id) == parent_id

    def test_sqlite_releases_child(self, tmp_path):
        order = []
        config = TaskPoolConfig.sqlite(str(tmp_path / "dep.db"))
        with TaskPool(
            executor=_executor_recording(order), config=config,
        ) as pool:
            parent_id = pool.submit({"step": "parent"})
            child_id = pool.submit({"step": "child"}, depends_on=parent_id)

            result = pool.wait_for_result(child_id, timeout=10)

            assert result == {"step": "child"}
            assert order == ["parent", "child"]

    @skip_if_no_redis
    async def test_redis_releases_child(self, redis_clean, clean_redis):
        order = []
        pool = TaskPool(
            executor=_executor_recording(order),
            config=TaskPoolConfig.redis(TEST_REDIS_URL),
        )
        pool.start()
        try:
            parent_id = await pool.submit_async({"step": "parent"})
            child_id = await pool.submit_async(
                {"step": "child"}, depends_on=parent_id
            )

            result = await pool.wait_for_result_async(child_id, timeout=10)

            assert result == {"step": "child"}
            assert order == ["parent", "child"]
        finally:
            pool.shutdown(graceful=False)


# ========== 阻塞 + 幂等（三后端原子路径） ==========

class TestBlockedIdempotencyBackends:
    async def test_sqlite_blocked_idempotent(self, tmp_path):
        pool = TaskPool(
            executor=_executor_recording([]),
            config=TaskPoolConfig.sqlite(str(tmp_path / "idem.db")),
        )
        pool.start()
        pool.pause()
        try:
            parent = await pool._lifecycle.create_task({"step": "parent"})
            first = await pool.submit_async(
                {"step": "child"}, depends_on=parent.task_id,
                idempotency_key="blocked-sqlite",
            )
            second = await pool.submit_async(
                {"step": "child"}, depends_on=parent.task_id,
                idempotency_key="blocked-sqlite",
            )

            assert first == second
            child = await pool._lifecycle.get_task(first, refresh=True)
            assert child.restore_pending is False
            assert await pool._queue_scheduler.size() == 0
        finally:
            pool.shutdown(graceful=False)

    @skip_if_no_redis
    async def test_redis_blocked_idempotent(self, redis_clean, clean_redis):
        pool = TaskPool(
            executor=_executor_recording([]),
            config=TaskPoolConfig.redis(TEST_REDIS_URL),
        )
        pool.start()
        pool.pause()
        try:
            parent = await pool._lifecycle.create_task({"step": "parent"})
            first = await pool.submit_async(
                {"step": "child"}, depends_on=parent.task_id,
                idempotency_key="blocked-redis",
            )
            second = await pool.submit_async(
                {"step": "child"}, depends_on=parent.task_id,
                idempotency_key="blocked-redis",
            )

            assert first == second
            child = await pool._lifecycle.get_task(first, refresh=True)
            assert child.restore_pending is False
            assert await pool._queue_scheduler.size() == 0
            # 父索引已写入，释放路径可枚举到该子任务
            children = await pool.get_children_async(parent.task_id)
            assert children == [first]
        finally:
            pool.shutdown(graceful=False)


# ========== 释放幂等与崩溃安全 ==========

class TestReleaseSafety:
    @pytest.fixture
    def pool(self):
        pool = TaskPool(
            executor=_executor_recording([]), config=TaskPoolConfig.memory()
        )
        pool.start()
        pool.pause()
        yield pool
        pool.shutdown(graceful=False)

    async def test_release_is_idempotent(self, pool):
        parent_id = await _make_terminal_parent(pool, TaskStatus.SUCCESS)
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        manager = pool._dependency_manager

        await manager.release_children(parent_id)
        size_after_first = await pool._queue_scheduler.size()
        await manager.release_children(parent_id)

        assert size_after_first == 1
        assert await pool._queue_scheduler.size() == 1
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.restore_pending is True

    async def test_restore_after_marked_release(self, pool):
        """模拟「已标记可恢复但未入队」后崩溃，启动恢复应补入队"""
        parent_id = await _make_terminal_parent(pool, TaskStatus.SUCCESS)
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        child.restore_pending = True
        await pool._lifecycle._task_repo.save_fields_if_status(
            child, ("restore_pending",), TaskStatus.PENDING
        )

        restored = await pool._lifecycle.restore_pending_tasks(
            pool._queue_scheduler.restore_recovery,
            contains=pool._queue_scheduler.contains,
        )

        assert restored == 1
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.restore_pending is True
        assert await pool._queue_scheduler.size() == 1

    async def test_reconcile_releases_succeeded_parent(self, pool):
        parent_id = await _make_terminal_parent(pool, TaskStatus.SUCCESS)
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        released = await pool._dependency_manager.reconcile()

        assert released == 1
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.restore_pending is True
        assert await pool._queue_scheduler.size() == 1

    async def test_reconcile_propagates_failed_parent(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        parent = await pool._lifecycle.get_task(parent_id, refresh=True)
        parent.status = TaskStatus.FAILED
        parent.error = "boom"
        parent.completed_at = datetime.now(timezone.utc)
        await pool._lifecycle._task_repo.save(parent)

        handled = await pool._dependency_manager.reconcile()

        assert handled == 1
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_FAILED"
        assert await pool._queue_scheduler.size() == 1  # 只有父任务

    async def test_release_skips_cancelled_child(self, pool):
        parent_id = await _make_terminal_parent(pool, TaskStatus.SUCCESS)
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        assert pool.cancel(child_id) is True

        released = await pool._dependency_manager.release_children(parent_id)

        assert released == 0
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.CANCELLED
        assert await pool._queue_scheduler.size() == 0