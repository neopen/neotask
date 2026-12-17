"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_task_dependency.py
@Description: v1.11 单父依赖提交契约：字段、depends_on 糖、父状态校验与
             阻塞创建（释放行为由后续用例覆盖）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import sqlite3
from datetime import datetime, timezone
from uuid import uuid4

import pytest
import redis.asyncio as aioredis
from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import TaskPool, TaskPoolConfig, TaskScheduler
from neotask.common.exceptions import (
    IdempotencyConflictError,
    InvalidTaskFieldError,
    ParentTaskNotFoundError,
    ParentTaskNotSuccessError,
)
from neotask.models.idempotency import build_submit_payload
from neotask.models.task import Task, TaskStatus
from neotask.models.task_fields import resolve_parent_trigger
from neotask.storage.redis import RedisTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


async def _noop(data):
    return {"ok": True}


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


# ========== 字段与归一化 ==========

class TestDependencyFields:
    def test_task_roundtrip_defaults(self):
        task = Task(task_id="t-default", data={})
        payload = task.to_dict()

        assert payload["parent_trigger"] == "none"
        assert payload["retry_backoff"] == ""
        assert payload["retry_max_delay"] is None
        assert Task.from_dict(payload).parent_trigger == "none"

    def test_task_roundtrip_explicit(self):
        task = Task(
            task_id="t-explicit",
            data={},
            parent_task_id="parent-1",
            parent_trigger="success",
            retry_backoff="exponential",
            retry_max_delay=30.0,
        )
        restored = Task.from_dict(task.to_dict())

        assert restored.parent_task_id == "parent-1"
        assert restored.parent_trigger == "success"
        assert restored.retry_backoff == "exponential"
        assert restored.retry_max_delay == 30.0

    def test_depends_on_sugar(self):
        assert resolve_parent_trigger(depends_on="p-1") == ("p-1", "success")

    def test_depends_on_conflicts_with_parent(self):
        with pytest.raises(InvalidTaskFieldError):
            resolve_parent_trigger(
                parent_task_id="p-1", depends_on="p-2"
            )

    def test_depends_on_conflicts_with_trigger(self):
        with pytest.raises(InvalidTaskFieldError):
            resolve_parent_trigger(
                depends_on="p-1", parent_trigger="none"
            )

    def test_success_requires_parent(self):
        with pytest.raises(InvalidTaskFieldError):
            resolve_parent_trigger(parent_trigger="success")

    def test_invalid_trigger_rejected(self):
        with pytest.raises(InvalidTaskFieldError):
            resolve_parent_trigger(
                parent_task_id="p-1", parent_trigger="failure"
            )

    def test_none_submission_digest_unchanged(self):
        payload = build_submit_payload(
            data={"a": 1},
            priority=2,
            delay=0,
            ttl=3600,
            task_group=None,
            parent_task_id="p-1",
            task_type="",
            batch_id="",
            tags=[],
            metadata={},
            max_retries=None,
            retry_delay=None,
        )
        assert "parent_trigger" not in payload

    def test_success_submission_digest_includes_trigger(self):
        payload = build_submit_payload(
            data={"a": 1},
            priority=2,
            delay=0,
            ttl=3600,
            task_group=None,
            parent_task_id="p-1",
            task_type="",
            batch_id="",
            tags=[],
            metadata={},
            max_retries=None,
            retry_delay=None,
            parent_trigger="success",
        )
        assert payload["parent_trigger"] == "success"


# ========== SQLite 持久化与旧库升级 ==========

_LEGACY_SCHEMA = """
CREATE TABLE tasks (
    task_id TEXT PRIMARY KEY,
    data TEXT NOT NULL,
    status TEXT NOT NULL,
    priority INTEGER NOT NULL,
    node_id TEXT NOT NULL,
    retry_count INTEGER NOT NULL,
    ttl INTEGER DEFAULT 3600,
    created_at TEXT NOT NULL,
    started_at TEXT,
    completed_at TEXT,
    result TEXT,
    error TEXT,
    progress REAL DEFAULT 0.0,
    progress_message TEXT DEFAULT ''
);
"""


class TestDependencyStorage:
    async def test_sqlite_roundtrip(self, tmp_path):
        repo = SQLiteTaskRepository(tmp_path / "dep.db")
        await repo.ensure_ready()
        task = Task(
            task_id="sqlite-dep-1",
            data={"x": 1},
            parent_task_id="sqlite-parent",
            parent_trigger="success",
            retry_backoff="fixed",
            retry_max_delay=5.0,
        )

        await repo.save(task)
        stored = await repo.get("sqlite-dep-1")

        assert stored.parent_trigger == "success"
        assert stored.parent_task_id == "sqlite-parent"
        assert stored.retry_backoff == "fixed"
        assert stored.retry_max_delay == 5.0

    async def test_sqlite_legacy_database_upgrades(self, tmp_path):
        db_path = tmp_path / "legacy.db"
        conn = sqlite3.connect(db_path)
        conn.executescript(_LEGACY_SCHEMA)
        conn.execute(
            "INSERT INTO tasks (task_id, data, status, priority, node_id, "
            "retry_count, ttl, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("legacy-1", "{}", "success", 2, "node", 0, 3600,
             "2026-12-16T00:00:00+00:00"),
        )
        conn.commit()
        conn.close()

        repo = SQLiteTaskRepository(db_path)
        await repo.ensure_ready()

        legacy = await repo.get("legacy-1")
        assert legacy.parent_trigger == "none"
        assert legacy.retry_backoff == ""
        assert legacy.retry_max_delay is None

        await repo.save(Task(
            task_id="legacy-2",
            data={},
            parent_task_id="legacy-1",
            parent_trigger="success",
        ))
        upgraded = await repo.get("legacy-2")
        assert upgraded.parent_trigger == "success"

    @skip_if_no_redis
    async def test_redis_roundtrip(self, redis_clean):
        repo = RedisTaskRepository(TEST_REDIS_URL)
        task_id = f"redis-dep-{uuid4().hex}"
        task = Task(
            task_id=task_id,
            data={"x": 1},
            parent_task_id="redis-parent",
            parent_trigger="success",
            retry_backoff="exponential",
            retry_max_delay=12.0,
        )

        await repo.save(task)
        stored = await repo.get(task_id)

        assert stored.parent_trigger == "success"
        assert stored.parent_task_id == "redis-parent"
        assert stored.retry_backoff == "exponential"
        assert stored.retry_max_delay == 12.0


# ========== 提交契约（TaskPool） ==========

class TestDependencySubmit:
    @pytest.fixture
    def pool(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        yield pool
        pool.shutdown(graceful=False)

    async def _make_parent(self, pool, status, *, result=None, error=None):
        parent = await pool._lifecycle.create_task({"parent": True})
        parent.status = status
        parent.completed_at = datetime.now(timezone.utc)
        parent.result = result
        parent.error = error
        await pool._lifecycle._task_repo.save(parent)
        return parent.task_id

    async def test_blocked_child_not_queued(self, pool):
        parent_id = pool.submit({"step": "parent"})
        size_before = await pool._queue_scheduler.size()

        child_id = pool.submit({"step": "child"}, depends_on=parent_id)
        child = await pool._lifecycle.get_task(child_id)

        assert child.status == TaskStatus.PENDING
        assert child.parent_task_id == parent_id
        assert child.parent_trigger == "success"
        assert child.restore_pending is False
        assert await pool._queue_scheduler.size() == size_before

    async def test_parent_success_enqueues_directly(self, pool):
        parent_id = await self._make_parent(
            pool, TaskStatus.SUCCESS, result={"ok": True}
        )

        child_id = pool.submit({"step": "child"}, depends_on=parent_id)
        child = await pool._lifecycle.get_task(child_id)

        assert child.parent_trigger == "success"
        assert child.restore_pending is True

    async def test_parent_failed_rejected(self, pool):
        parent_id = await self._make_parent(
            pool, TaskStatus.FAILED, error="boom"
        )

        with pytest.raises(ParentTaskNotSuccessError):
            pool.submit({"step": "child"}, depends_on=parent_id)

    async def test_parent_cancelled_rejected(self, pool):
        parent_id = await self._make_parent(pool, TaskStatus.CANCELLED)

        with pytest.raises(ParentTaskNotSuccessError):
            pool.submit({"step": "child"}, depends_on=parent_id)

    async def test_missing_parent_rejected(self, pool):
        with pytest.raises(ParentTaskNotFoundError):
            pool.submit({"step": "child"}, depends_on="TSK-missing")

    async def test_weak_parent_link_still_allowed(self, pool):
        """parent_trigger=none 保持 1.10 的弱关联行为，立即入队"""
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.submit(
            {"step": "child"}, parent_task_id=parent_id
        )
        child = await pool._lifecycle.get_task(child_id)

        assert child.parent_task_id == parent_id
        assert child.parent_trigger == "none"
        assert child.restore_pending is True

    async def test_blocked_rejects_delay(self, pool):
        parent_id = pool.submit({"step": "parent"})

        with pytest.raises(InvalidTaskFieldError):
            pool.submit(
                {"step": "child"}, depends_on=parent_id, delay=1
            )

    async def test_blocked_idempotency_returns_same_task(self, pool):
        parent_id = pool.submit({"step": "parent"})
        first = pool.submit(
            {"step": "child"}, depends_on=parent_id,
            idempotency_key="dep-blocked-key",
        )
        second = pool.submit(
            {"step": "child"}, depends_on=parent_id,
            idempotency_key="dep-blocked-key",
        )

        assert first == second
        child = await pool._lifecycle.get_task(first, refresh=True)
        assert child.status == TaskStatus.PENDING
        assert child.restore_pending is False
        assert await pool._queue_scheduler.size() == 1  # 只有父任务

    async def test_blocked_idempotency_conflict(self, pool):
        parent_id = pool.submit({"step": "parent"})
        pool.submit(
            {"step": "child"}, depends_on=parent_id,
            idempotency_key="dep-conflict-key",
        )

        with pytest.raises(IdempotencyConflictError):
            pool.submit(
                {"step": "other"}, depends_on=parent_id,
                idempotency_key="dep-conflict-key",
            )

    async def test_manual_enqueue_respects_blocked(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        assert pool.enqueue_task(child_id) is False
        child = await pool._lifecycle.get_task(child_id)
        assert child.status == TaskStatus.PENDING
        assert child.restore_pending is False

    async def test_manual_enqueue_allows_succeeded_parent(self, pool):
        parent_id = await self._make_parent(
            pool, TaskStatus.SUCCESS, result={"ok": True}
        )
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        assert pool.enqueue_task(child_id) is True
        child = await pool._lifecycle.get_task(child_id)
        assert child.restore_pending is True

    async def test_redispatch_respects_blocked(self, pool):
        parent_id = pool.submit({"step": "parent"})
        child_id = pool.create_pending_task(
            {"step": "child"}, depends_on=parent_id
        )

        assert pool.retry(child_id) is False
        child = await pool._lifecycle.get_task(child_id)
        assert child.status == TaskStatus.PENDING
        assert child.restore_pending is False

    async def test_blocked_rejects_resume(self, pool):
        parent_id = pool.submit({"step": "parent"})

        with pytest.raises(InvalidTaskFieldError):
            pool.submit(
                {"step": "child"}, task_id=f"child-{uuid4().hex}",
                depends_on=parent_id, resume_from_checkpoint=True,
            )


# ========== 延迟/周期入口拒绝 ==========

class TestDependencyEntryRejection:
    def test_submit_delayed_rejects_depends_on(self):
        with TaskScheduler(executor=_noop) as scheduler:
            with pytest.raises(InvalidTaskFieldError):
                scheduler.submit_delayed(
                    {"x": 1}, 0.1, depends_on="TSK-parent"
                )

    def test_submit_interval_rejects_depends_on(self):
        with TaskScheduler(executor=_noop) as scheduler:
            with pytest.raises(InvalidTaskFieldError):
                scheduler.submit_interval(
                    {"x": 1}, 60, depends_on="TSK-parent"
                )

    def test_submit_cron_rejects_parent_trigger(self):
        with TaskScheduler(executor=_noop) as scheduler:
            with pytest.raises(InvalidTaskFieldError):
                scheduler.submit_cron(
                    {"x": 1}, "* * * * *", parent_trigger="success"
                )
