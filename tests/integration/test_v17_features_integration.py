"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_v17_features_integration.py
@Description: v1.7 幂等提交 / 结构化查询 / 结构化错误 / wait_all 集成测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import asyncio

import pytest

from neotask.api.task_pool import TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import TaskScheduler
from neotask.common.exceptions import (
    IdempotencyConflictError,
    QueueFullError,
    UnsupportedQueryError,
    WaitAllTimeoutError,
)
from neotask.models.config import SchedulerConfig
from neotask.models.query import TaskQuery


async def _handler(data):
    if data.get("bad"):
        raise ValueError("boom-" + "x" * 64)
    if data.get("sleep"):
        await asyncio.sleep(data["sleep"])
    return {"ok": data.get("n")}


@pytest.fixture
async def pool():
    config = TaskPoolConfig(
        storage_type="memory",
        max_retries=0,
        error_traceback_max_bytes=128,
        metadata_index_keys=["k"],
    )
    instance = TaskPool(_handler, config=config)
    instance.start()
    try:
        yield instance
    finally:
        instance.shutdown()


class TestIdempotentSubmit:
    async def test_duplicate_and_record(self, pool):
        first = await pool.submit_async(
            {"n": 1},
            task_type="etl",
            tags=["a", "b"],
            metadata={"k": "v"},
            idempotency_key="k-dup",
        )
        second = await pool.submit_async(
            {"n": 1},
            task_type="etl",
            tags=["b", "a"],
            metadata={"k": "v"},
            idempotency_key="k-dup",
        )
        assert first == second
        assert await pool.count_tasks_async(TaskQuery(task_type="etl")) == 1

        record = await pool.get_idempotency_record_async("k-dup")
        assert record["task_id"] == first
        assert record["request_digest"].startswith("v1:sha256:")

    async def test_conflict_raises(self, pool):
        first = await pool.submit_async({"n": 1}, idempotency_key="k-conf")
        with pytest.raises(IdempotencyConflictError) as excinfo:
            await pool.submit_async({"n": 2}, idempotency_key="k-conf")
        assert excinfo.value.existing_task_id == first

    async def test_delay_participates_in_digest(self, pool):
        first = await pool.submit_async({"n": 1}, delay=0.01, idempotency_key="k-delay")
        with pytest.raises(IdempotencyConflictError):
            await pool.submit_async({"n": 1}, delay=0.02, idempotency_key="k-delay")
        assert first

    async def test_duplicate_of_failed_task_reuses_id(self, pool):
        first = await pool.submit_async({"bad": True}, idempotency_key="k-fail-dup")
        results = await pool.wait_all_async([first], timeout=10)
        assert results[0]["status"] == "failed"
        again = await pool.submit_async({"bad": True}, idempotency_key="k-fail-dup")
        assert again == first

    async def test_concurrent_same_key_creates_single_task(self, pool):
        results = await asyncio.gather(
            *(pool.submit_async({"n": 1}, idempotency_key="k-conc") for _ in range(100))
        )
        assert len(set(results)) == 1
        assert await pool.count_tasks_async(TaskQuery()) == 1

    async def test_queue_full_retains_nothing_and_key_is_reusable(self):
        config = TaskPoolConfig(
            storage_type="memory", queue_max_size=1, max_retries=0
        )
        instance = TaskPool(_handler, config=config)
        instance.start()
        try:
            await instance.pause_async()
            first = await instance.submit_async({"n": 1}, idempotency_key="k-full-1")
            with pytest.raises(QueueFullError):
                await instance.submit_async({"n": 2}, idempotency_key="k-full-2")
            assert await instance.get_idempotency_record_async("k-full-2") is None
            assert await instance.count_tasks_async(TaskQuery()) == 1

            await instance.resume_async()
            await instance.wait_all_async([first], timeout=10)
            retried = await instance.submit_async(
                {"n": 2}, idempotency_key="k-full-2"
            )
            await instance.wait_all_async([retried], timeout=10)
        finally:
            instance.shutdown()


class TestWaitAll:
    async def test_order_duplicates_and_missing(self, pool):
        left = await pool.submit_async({"n": 1})
        right = await pool.submit_async({"n": 2})
        views = await pool.wait_all_async([right, "missing-task", left, right], timeout=10)
        assert len(views) == 4
        assert views[0]["task_id"] == right
        assert views[1] is None
        assert views[2]["task_id"] == left
        assert views[3]["task_id"] == right

    async def test_empty_list(self, pool):
        assert await pool.wait_all_async([]) == []

    async def test_shared_deadline_timeout(self, pool):
        await pool.pause_async()
        pending = await pool.submit_async({"n": 3})
        try:
            with pytest.raises(WaitAllTimeoutError) as excinfo:
                await pool.wait_all_async([pending], timeout=0.2)
            assert excinfo.value.timed_out == [pending]
            assert excinfo.value.results == [None]
        finally:
            await pool.resume_async()
        views = await pool.wait_all_async([pending], timeout=10)
        assert views[0]["status"] == "success"


class TestResultViewAndErrors:
    async def test_view_contains_v17_fields(self, pool):
        task_id = await pool.submit_async(
            {"n": 1},
            task_type="t",
            batch_id="b",
            tags=["x"],
            metadata={"k": "v"},
        )
        await pool.wait_all_async([task_id], timeout=10)
        view = await pool.get_result_async(task_id)
        assert view["task_type"] == "t"
        assert view["batch_id"] == "b"
        assert view["tags"] == ["x"]
        assert view["metadata"] == {"k": "v"}
        assert view["error_info"] is None

    async def test_handler_error_info_and_truncation(self, pool):
        task_id = await pool.submit_async({"bad": True})
        await pool.wait_all_async([task_id], timeout=10)
        view = await pool.get_result_async(task_id)
        info = view["error_info"]
        assert info["code"] == "HANDLER_ERROR"
        assert info["exception_type"] == "ValueError"
        assert info["retryable"] is True
        assert info["traceback"].endswith("...[truncated]")

    async def test_retry_override_and_error_info_cleared(self):
        calls = []

        async def flaky(data):
            calls.append(1)
            if len(calls) == 1:
                raise ValueError("first attempt fails")
            return {"ok": True}

        config = TaskPoolConfig(storage_type="memory", max_retries=5, retry_delay=1.0)
        instance = TaskPool(flaky, config=config)
        instance.start()
        try:
            task_id = await instance.submit_async({"n": 1}, max_retries=1, retry_delay=0)
            views = await instance.wait_all_async([task_id], timeout=10)
            assert views[0]["status"] == "success"
            assert views[0]["error_info"] is None
            assert len(calls) == 2
        finally:
            instance.shutdown()

    async def test_retry_budget_override_caps_attempts(self):
        calls = []

        async def always_fail(data):
            calls.append(1)
            raise ValueError("always")

        config = TaskPoolConfig(storage_type="memory", max_retries=5, retry_delay=1.0)
        instance = TaskPool(always_fail, config=config)
        instance.start()
        try:
            task_id = await instance.submit_async({"n": 1}, max_retries=1, retry_delay=0)
            views = await instance.wait_all_async([task_id], timeout=10)
            assert views[0]["status"] == "failed"
            assert len(calls) == 2
        finally:
            instance.shutdown()


class TestQueryAndPurge:
    async def test_query_count_and_whitelist(self, pool):
        first = await pool.submit_async(
            {"n": 1},
            task_type="q",
            batch_id="b1",
            tags=["a", "b"],
            metadata={"k": "v"},
        )
        second = await pool.submit_async(
            {"n": 2},
            task_type="q",
            batch_id="b1",
            tags=["a"],
            metadata={"k": "v"},
        )
        await pool.wait_all_async([first, second], timeout=10)

        found = await pool.query_tasks_async(
            TaskQuery(task_type="q", tags=["a", "b"], metadata={"k": "v"})
        )
        assert [item["task_id"] for item in found] == [first]
        assert await pool.count_tasks_async(TaskQuery(batch_id="b1")) == 2

        with pytest.raises(UnsupportedQueryError):
            await pool.query_tasks_async(TaskQuery(metadata={"secret": 1}))

    async def test_purge_skips_non_terminal(self, pool):
        done = await pool.submit_async({"n": 1}, task_type="purge")
        await pool.wait_all_async([done], timeout=10)

        await pool.pause_async()
        pending = await pool.submit_async({"n": 2}, task_type="purge")
        try:
            stats = await pool.purge_tasks_async(TaskQuery(task_type="purge"))
            assert stats == {
                "matched": 2,
                "deleted": 1,
                "skipped_non_terminal": 1,
            }
            assert await pool.task_exists_async(pending)
            assert not await pool.task_exists_async(done)
        finally:
            await pool.resume_async()
        await pool.wait_all_async([pending], timeout=10)


class TestSchedulerDelayedIdempotency:
    async def test_submit_delayed_duplicate(self):
        config = SchedulerConfig(
            storage_type="memory",
            enable_periodic_manager=False,
            enable_time_wheel=False,
        )
        scheduler = TaskScheduler(executor=_handler, config=config)
        scheduler.start()
        try:
            first = await scheduler.submit_delayed_async({"n": 1}, 0.01, idempotency_key="sched-k")
            second = await scheduler.submit_delayed_async({"n": 1}, 0.01, idempotency_key="sched-k")
            assert first == second
            views = await scheduler._pool.wait_all_async([first], timeout=10)
            assert views[0]["status"] == "success"
        finally:
            scheduler.shutdown()
