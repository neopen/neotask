"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_submission_guard.py
@Description: 提交入口统一校验：data 必须为 JSON 对象、ttl 必须为正整数
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/31
"""

import pytest

from neotask import (
    EngineConfig,
    InvalidTaskFieldError,
    SchedulerConfig,
    TaskEngine,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
)


async def _noop(data):
    return data


class TestTaskPoolSubmissionGuard:
    def test_sync_submit_rejects_invalid_data_and_ttl(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig(worker_concurrency=1))
        pool.start()
        try:
            for bad_data in ([1, 2], "hello", None, 7):
                with pytest.raises(InvalidTaskFieldError) as excinfo:
                    pool.submit(bad_data)
                assert excinfo.value.field == "data"
            for bad_ttl in (0, -5, True, 1.5, "10", None):
                with pytest.raises(InvalidTaskFieldError) as excinfo:
                    pool.submit({"n": 1}, ttl=bad_ttl)
                assert excinfo.value.field == "ttl"
        finally:
            pool.shutdown(graceful=False)

    async def test_async_submit_variants_reject_invalid_data_and_ttl(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig(worker_concurrency=1))
        pool.start()
        pool.pause()
        try:
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await pool.submit_async([1])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await pool.submit_async({"n": 1}, ttl=0)
            assert excinfo.value.field == "ttl"

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.submit_many(["not-a-dict"])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.submit_many([{"n": 1}], ttl=-1)
            assert excinfo.value.field == "ttl"

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.submit_batch([1])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.submit_batch([
                    {"data": {"n": 1}, "max_cost": 1.0, "ttl": 0}
                ])
            assert excinfo.value.field == "ttl"

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.create_pending_task("not-a-dict")
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.create_pending_task({"n": 1}, ttl=0)
            assert excinfo.value.field == "ttl"

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                pool.submit_chain([
                    {"data": {"step": 1}},
                    {"data": {"step": 2}, "ttl": 0},
                ])
            assert excinfo.value.field == "ttl"
        finally:
            pool.shutdown(graceful=False)


class TestSchedulerAndEngineSubmissionGuard:
    async def test_scheduler_rejects_invalid_data_and_ttl(self):
        scheduler = TaskScheduler(executor=_noop, config=SchedulerConfig.memory())
        scheduler.start()
        try:
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await scheduler.submit_async([1])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await scheduler.submit_async({"n": 1}, ttl=0)
            assert excinfo.value.field == "ttl"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await scheduler.submit_delayed_async("not-a-dict", 0.05)
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await scheduler.submit_delayed_async({"n": 1}, 0.05, ttl=0)
            assert excinfo.value.field == "ttl"
        finally:
            scheduler.shutdown(graceful=False)

    async def test_engine_rejects_invalid_data_and_ttl(self):
        engine = TaskEngine(EngineConfig(executor_func=_noop))
        await engine.start()
        try:
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await engine.submit([1])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await engine.submit({"n": 1}, ttl=0)
            assert excinfo.value.field == "ttl"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await engine.submit_batch(["not-a-dict"])
            assert excinfo.value.field == "data"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await engine.submit_batch([
                    {"data": {"n": 1}, "max_cost": 1.0, "ttl": 0}
                ])
            assert excinfo.value.field == "ttl"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await engine.submit_batch([{"n": 1}], session_id=123)
            assert excinfo.value.field == "session_id"
        finally:
            await engine.stop()
