"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_explain_task.py
@Description: v1.11 explain_task：稳定 schema、队列/依赖/重试解释与建议规则
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import asyncio
import json
import time

import pytest
import redis.asyncio as aioredis

from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import RetryPolicy, TaskPool, TaskPoolConfig
from neotask.core.explain import EXPLAIN_SCHEMA_VERSION, build_task_explanation
from neotask.models.task import Task, TaskPriority, TaskStatus


async def _noop(data):
    return data


async def _wait_terminal(pool, task_id, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        task = await pool._lifecycle.get_task(task_id, refresh=True)
        if task is not None and task.status.is_terminal():
            return task
        await asyncio.sleep(0.01)
    raise AssertionError(f"task {task_id} did not finish in {timeout}s")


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


def _explain_task(task, **overrides):
    kwargs = {
        "queue_state": {"queued": False, "delayed": False},
        "parent_status": None,
        "default_max_retries": 3,
        "default_retry_delay": 1.0,
    }
    kwargs.update(overrides)
    return build_task_explanation(task, **kwargs)


class TestExplainTaskPool:
    async def test_missing_task_returns_none(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            assert pool.explain_task("missing") is None
            assert await pool.explain_task_async("missing") is None

    async def test_queued_task_schema_and_no_payload(self):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.memory(),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async({"secret": "payload-value"})
            explain = await pool.explain_task_async(task_id)
            sync_explain = pool.explain_task(task_id)
        finally:
            pool.shutdown(graceful=False)

        assert sync_explain == explain
        assert set(explain) == {
            "schema_version",
            "task_id",
            "status",
            "priority",
            "node_id",
            "queue",
            "dependency",
            "retry",
            "last_error",
            "suggestions",
        }
        assert explain["schema_version"] == EXPLAIN_SCHEMA_VERSION == 1
        assert explain["task_id"] == task_id
        assert explain["status"] == "pending"
        assert explain["priority"] == TaskPriority.NORMAL.value
        assert explain["queue"] == {"queued": True, "delayed": False}
        assert explain["dependency"] == {
            "parent_task_id": None,
            "parent_trigger": "none",
            "parent_status": None,
            "blocked": False,
        }
        assert explain["retry"] == {
            "retry_count": 0,
            "max_retries": 3,
            "retry_delay": 1.0,
            "backoff": "linear",
            "max_delay": None,
            "next_delay": 1.0,
        }
        assert explain["last_error"] == {"code": None, "retryable": False}
        assert explain["suggestions"] == [
            "task is queued and waiting for a worker"
        ]
        serialized = json.dumps(explain)
        assert "payload-value" not in serialized
        assert '"data"' not in serialized
        assert '"result"' not in serialized

    async def test_delayed_task_flags(self):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.memory(),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async({"n": 1}, delay=30)
            explain = await pool.explain_task_async(task_id)
        finally:
            pool.shutdown(graceful=False)

        assert explain["status"] == "pending"
        assert explain["queue"] == {"queued": False, "delayed": True}
        assert "task is delayed; it will enter the ready queue when due" in (
            explain["suggestions"]
        )

    async def test_blocked_child_explained(self):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.memory(),
        )
        pool.start()
        pool.pause()
        try:
            parent = await pool._lifecycle.create_task({"step": "parent"})
            child_id = await pool.submit_async(
                {"step": "child"}, depends_on=parent.task_id
            )
            explain = await pool.explain_task_async(child_id)
            parent_explain = await pool.explain_task_async(parent.task_id)
        finally:
            pool.shutdown(graceful=False)

        assert explain["queue"] == {"queued": False, "delayed": False}
        assert explain["dependency"] == {
            "parent_task_id": parent.task_id,
            "parent_trigger": "success",
            "parent_status": "pending",
            "blocked": True,
        }
        assert explain["suggestions"] == [
            "parent is still pending; child will be released after parent SUCCESS"
        ]
        assert parent_explain["dependency"]["parent_task_id"] is None
        assert parent_explain["dependency"]["blocked"] is False

    async def test_policy_retry_explained(self):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.memory(),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1},
                retry_policy=RetryPolicy(
                    max_retries=5,
                    delay=2.0,
                    backoff="exponential",
                    max_delay=5.0,
                ),
            )
            explain = await pool.explain_task_async(task_id)
        finally:
            pool.shutdown(graceful=False)

        assert explain["retry"] == {
            "retry_count": 0,
            "max_retries": 5,
            "retry_delay": 2.0,
            "backoff": "exponential",
            "max_delay": 5.0,
            "next_delay": 2.0,
        }

    async def test_failed_task_last_error_and_suggestions(self):
        async def boom(data):
            raise RuntimeError("boom")

        pool = TaskPool(
            executor=boom,
            config=TaskPoolConfig(
                storage_type="memory", max_retries=0, retry_delay=0.01
            ),
        )
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            await _wait_terminal(pool, task_id)
            explain = await pool.explain_task_async(task_id)
        finally:
            pool.shutdown(graceful=False)

        assert explain["status"] == "failed"
        assert explain["queue"] == {"queued": False, "delayed": False}
        assert explain["last_error"]["code"] is not None
        assert explain["retry"]["next_delay"] is None
        assert explain["suggestions"], "failed task should carry a suggestion"
        if explain["last_error"]["retryable"]:
            assert any(
                "automatic retries are exhausted" in item
                for item in explain["suggestions"]
            )

    async def test_sqlite_queue_state(self, tmp_path):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.sqlite(str(tmp_path / "explain.db")),
        )
        pool.start()
        pool.pause()
        try:
            queued_id = await pool.submit_async({"n": 1})
            delayed_id = await pool.submit_async({"n": 2}, delay=30)
            queued = await pool.explain_task_async(queued_id)
            delayed = await pool.explain_task_async(delayed_id)
        finally:
            pool.shutdown(graceful=False)

        assert queued["queue"] == {"queued": True, "delayed": False}
        assert delayed["queue"] == {"queued": False, "delayed": True}

    @skip_if_no_redis
    async def test_redis_queue_state(self, redis_clean, clean_redis):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.redis(TEST_REDIS_URL),
        )
        pool.start()
        pool.pause()
        try:
            queued_id = await pool.submit_async({"n": 1})
            delayed_id = await pool.submit_async({"n": 2}, delay=30)
            queued = await pool.explain_task_async(queued_id)
            delayed = await pool.explain_task_async(delayed_id)
        finally:
            pool.shutdown(graceful=False)

        assert queued["queue"] == {"queued": True, "delayed": False}
        assert delayed["queue"] == {"queued": False, "delayed": True}


class TestExplainBuilder:
    def test_next_delay_capped_and_exhausted(self):
        task = Task(
            task_id="t1",
            data={},
            max_retries=5,
            retry_delay=2.0,
            retry_backoff="exponential",
            retry_max_delay=5.0,
            retry_count=2,
        )
        explain = _explain_task(task)
        assert explain["retry"]["next_delay"] == 5.0

        task.retry_count = 5
        exhausted = _explain_task(task)
        assert exhausted["retry"]["next_delay"] is None

    def test_parent_status_suggestions(self):
        child = Task(
            task_id="c1",
            data={},
            parent_task_id="p1",
            parent_trigger="success",
            restore_pending=False,
        )
        assert _explain_task(child, parent_status="success")["suggestions"] == [
            "parent succeeded; child is awaiting dependency release"
        ]
        assert _explain_task(child, parent_status="failed")["suggestions"] == [
            "parent is failed; child will be propagated as failed"
        ]
        assert _explain_task(child, parent_status=None)["suggestions"] == [
            "parent task is missing; child will fail with PARENT_MISSING "
            "during reconciliation"
        ]

    def test_waiting_and_running_suggestions(self):
        waiting = Task(task_id="w1", data={}, status=TaskStatus.WAITING)
        assert _explain_task(waiting)["suggestions"] == [
            "task is waiting for an external signal"
        ]

        running = Task(task_id="r1", data={}, status=TaskStatus.RUNNING)
        assert _explain_task(running)["suggestions"] == [
            "task is currently running"
        ]

    def test_error_code_suggestions(self):
        parent_failed = Task(
            task_id="f1",
            data={},
            status=TaskStatus.FAILED,
            max_retries=3,
            retry_count=0,
            error_info={"code": "PARENT_FAILED", "retryable": False},
        )
        suggestions = _explain_task(parent_failed)["suggestions"]
        assert suggestions == [
            "dependency did not succeed; retry the parent chain or resubmit"
        ]

        waiting_timeout = Task(
            task_id="f2",
            data={},
            status=TaskStatus.FAILED,
            max_retries=0,
            retry_count=0,
            error_info={"code": "WAITING_TIMEOUT", "retryable": False},
        )
        assert _explain_task(waiting_timeout)["suggestions"] == [
            "task timed out waiting for signal"
        ]

        non_retryable = Task(
            task_id="f3",
            data={},
            status=TaskStatus.FAILED,
            max_retries=0,
            retry_count=0,
            error_info={"code": "HANDLER_ERROR", "retryable": False},
        )
        assert _explain_task(non_retryable)["suggestions"] == [
            "last error is marked non-retryable; fix the cause before "
            "retrying manually"
        ]
