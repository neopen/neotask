"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_dependency_propagation.py
@Description: v1.11 父失败/取消传播、缺失补齐与终态清理保护
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import time
from datetime import datetime, timezone

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.models.task import TaskStatus


async def _noop(data):
    return {}


def _pool(**config_kwargs):
    config = TaskPoolConfig.memory()
    for key, value in config_kwargs.items():
        setattr(config, key, value)
    pool = TaskPool(executor=_noop, config=config)
    pool.start()
    pool.pause()
    return pool


@pytest.fixture
def pool():
    pool = _pool()
    yield pool
    pool.shutdown(graceful=False)


async def _make_succeeded_parent(pool, completed_at=None):
    parent = await pool._lifecycle.create_task({"step": "parent"})
    parent.status = TaskStatus.SUCCESS
    parent.result = {"ok": True}
    parent.completed_at = completed_at or datetime.now(timezone.utc)
    await pool._lifecycle._task_repo.save(parent)
    return parent.task_id


class TestPropagation:
    async def test_parent_failed_propagates_child(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        assert await pool._lifecycle.fail_task(
            parent_id, "boom", allow_pending=True
        )

        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_FAILED"
        assert child.error_info["retryable"] is False
        assert child.restore_pending is False

    async def test_parent_cancelled_propagates_child(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        assert pool.cancel(parent_id) is True

        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.CANCELLED
        assert child.error_info["code"] == "PARENT_CANCELLED"
        assert child.restore_pending is False

    async def test_chain_propagation_is_recursive(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        grandchild_id = pool.create_pending_task(
            {"step": "grandchild"}, depends_on=child_id
        )

        assert await pool._lifecycle.fail_task(
            parent_id, "boom", allow_pending=True
        )

        child = await pool._lifecycle.get_task(child_id, refresh=True)
        grandchild = await pool._lifecycle.get_task(
            grandchild_id, refresh=True
        )
        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_FAILED"
        assert grandchild.status == TaskStatus.FAILED
        assert grandchild.error_info["code"] == "PARENT_FAILED"

    async def test_propagation_is_idempotent(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        manager = pool._dependency_manager

        first = await manager.on_parent_terminal(
            parent_id, TaskStatus.FAILED
        )
        second = await manager.on_parent_terminal(
            parent_id, TaskStatus.FAILED
        )

        assert first == 1
        assert second == 0
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.FAILED

    async def test_success_then_cancel_does_not_propagate(self, pool):
        parent_id = await _make_succeeded_parent(pool)
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        # 父已成功，取消必须失败；子任务保持阻塞等待释放
        assert pool.cancel(parent_id) is False
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.PENDING
        assert child.restore_pending is False


class TestReconcileAndCleanup:
    async def test_reconcile_missing_parent(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        await pool._lifecycle._task_repo.delete(parent_id)

        handled = await pool._dependency_manager.reconcile()

        assert handled == 1
        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_MISSING"

    async def test_cleanup_propagates_before_delete(self, pool):
        past = datetime.now(timezone.utc).replace(year=2020)
        parent_id = await _make_succeeded_parent(pool, completed_at=past)
        # 构造父已成功但子仍阻塞的残留（模拟释放前崩溃）
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )
        parent = await pool._lifecycle.get_task(parent_id, refresh=True)
        parent.status = TaskStatus.FAILED
        parent.error = "boom"
        await pool._lifecycle._task_repo.save(parent)

        deleted = await pool._lifecycle.purge_terminal_before(
            time.time() - 1, (TaskStatus.SUCCESS, TaskStatus.FAILED)
        )

        child = await pool._lifecycle.get_task(child_id, refresh=True)
        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_FAILED"
        assert deleted == 1
        assert await pool._lifecycle.get_task(parent_id) is None

    async def test_cleanup_skipped_when_release_keeps_blocked(self):
        pool = _pool(queue_max_size=1)
        try:
            parent_id = await _make_succeeded_parent(
                pool, completed_at=datetime.now(timezone.utc).replace(year=2020)
            )
            child_id = pool.create_pending_task(
                {"step": "child"}, depends_on=parent_id
            )
            # 队列塞满，释放子任务必然失败
            pool.submit({"step": "filler"})

            deleted = await pool._lifecycle.purge_terminal_before(
                time.time(), (TaskStatus.SUCCESS,)
            )

            assert deleted == 0
            assert await pool._lifecycle.get_task(parent_id) is not None
            child = await pool._lifecycle.get_task(child_id, refresh=True)
            assert child.status == TaskStatus.PENDING
            assert child.restore_pending is False
        finally:
            pool.shutdown(graceful=False)