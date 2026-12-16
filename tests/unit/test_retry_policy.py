"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_retry_policy.py
@Description: v1.11 RetryPolicy：退避计算、提交校验冲突、幂等摘要与三后端持久化
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
import redis.asyncio as aioredis

from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import RetryPolicy, TaskPool, TaskPoolConfig
from neotask.common.exceptions import (
    IdempotencyConflictError,
    InvalidTaskFieldError,
)
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.idempotency import build_submit_payload
from neotask.models.retry import compute_retry_delay
from neotask.models.task import Task, TaskPriority
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.worker.pool import WorkerPool, WorkerStats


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


class TestRetryPolicyModel:
    def test_defaults_and_coercion(self):
        policy = RetryPolicy(max_retries=5, delay=2, backoff="fixed")

        assert policy.max_retries == 5
        assert policy.delay == 2.0
        assert isinstance(policy.delay, float)
        assert policy.backoff == "fixed"
        assert policy.max_delay is None

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"backoff": "random"},
            {"backoff": ""},
            {"max_retries": -1},
            {"max_retries": True},
            {"delay": -0.1},
            {"delay": True},
            {"max_delay": -1},
            {"max_delay": False},
        ],
    )
    def test_invalid_values(self, kwargs):
        with pytest.raises(InvalidTaskFieldError):
            RetryPolicy(**kwargs)

    @pytest.mark.parametrize(
        "backoff, attempt, expected",
        [
            ("", 1, 2.0),
            ("", 3, 6.0),
            ("linear", 2, 4.0),
            ("fixed", 5, 2.0),
            ("exponential", 1, 2.0),
            ("exponential", 2, 4.0),
            ("exponential", 5, 32.0),
        ],
    )
    def test_compute_delay_modes(self, backoff, attempt, expected):
        assert compute_retry_delay(2.0, backoff, attempt) == expected

    def test_compute_delay_cap(self):
        assert compute_retry_delay(2.0, "exponential", 5, 5.0) == 5.0
        assert compute_retry_delay(10.0, "fixed", 1, 4.0) == 4.0
        assert compute_retry_delay(2.0, "linear", 2, 3.0) == 3.0

    def test_compute_zero_delay(self):
        assert compute_retry_delay(0.0, "exponential", 10, 5.0) == 0.0

    def test_compute_exponential_overflow_with_cap(self):
        assert compute_retry_delay(1.0, "exponential", 10_000, 30.0) == 30.0


class TestSubmitPolicyValidation:
    def test_mapping_and_field_mapping(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            task_id = pool.submit(
                {"n": 1},
                retry_policy={
                    "max_retries": 4,
                    "delay": 1.5,
                    "backoff": "exponential",
                    "max_delay": 10,
                },
            )
            task = pool.get_task(task_id)

        assert task["max_retries"] == 4
        assert task["retry_delay"] == 1.5
        assert task["retry_backoff"] == "exponential"
        assert task["retry_max_delay"] == 10.0

    def test_linear_policy_keeps_empty_backoff_field(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            task_id = pool.submit(
                {"n": 1},
                retry_policy=RetryPolicy(max_retries=2, delay=0.5),
            )
            task = pool.get_task(task_id)

        assert task["retry_backoff"] == ""
        assert task["retry_max_delay"] is None
        assert task["max_retries"] == 2
        assert task["retry_delay"] == 0.5

    def test_equal_explicit_fields_allowed(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            task_id = pool.submit(
                {"n": 1},
                max_retries=3,
                retry_delay=1.0,
                retry_policy=RetryPolicy(max_retries=3, delay=1.0),
            )
            assert pool.get_task(task_id)["max_retries"] == 3

    def test_conflicting_explicit_fields_rejected(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            with pytest.raises(InvalidTaskFieldError):
                pool.submit(
                    {"n": 1},
                    max_retries=1,
                    retry_policy=RetryPolicy(max_retries=3),
                )
            with pytest.raises(InvalidTaskFieldError):
                pool.submit(
                    {"n": 1},
                    retry_delay=1.0,
                    retry_policy=RetryPolicy(delay=2.0),
                )

    def test_unknown_policy_mapping_key_rejected(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            with pytest.raises(InvalidTaskFieldError):
                pool.submit({"n": 1}, retry_policy={"jitter": 0.2})

    def test_chain_step_accepts_policy(self):
        with TaskPool(executor=_noop, config=TaskPoolConfig.memory()) as pool:
            task_ids = pool.submit_chain(
                [
                    {
                        "data": {"step": "a"},
                        "retry_policy": RetryPolicy(
                            max_retries=2,
                            delay=1.0,
                            backoff="exponential",
                            max_delay=5.0,
                        ),
                    },
                    {"data": {"step": "b"}, "retry_policy": {"backoff": "fixed"}},
                ]
            )
            first = pool.get_task(task_ids[0])
            second = pool.get_task(task_ids[1])

        assert first["retry_backoff"] == "exponential"
        assert first["retry_max_delay"] == 5.0
        assert second["retry_backoff"] == "fixed"


class TestPolicyPersistence:
    def test_memory_sqlite_and_redis_persist_fields(self, tmp_path):
        configs = [
            TaskPoolConfig.memory(),
            TaskPoolConfig.sqlite(str(tmp_path / "retry.db")),
        ]
        policy = RetryPolicy(
            max_retries=4,
            delay=1.5,
            backoff="exponential",
            max_delay=12.0,
        )
        for config in configs:
            pool = TaskPool(executor=_noop, config=config)
            pool.start()
            pool.pause()
            try:
                task_id = pool.submit({"n": 1}, retry_policy=policy)
                task = pool._run_coroutine(
                    pool._lifecycle.get_task(task_id, refresh=True)
                )
                assert task.max_retries == 4
                assert task.retry_delay == 1.5
                assert task.retry_backoff == "exponential"
                assert task.retry_max_delay == 12.0
            finally:
                pool.shutdown(graceful=False)

    @skip_if_no_redis
    async def test_redis_persists_fields(self, redis_clean, clean_redis):
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.redis(TEST_REDIS_URL),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1},
                retry_policy=RetryPolicy(
                    max_retries=2,
                    delay=0.5,
                    backoff="fixed",
                    max_delay=3.0,
                ),
            )
            task = await pool._lifecycle.get_task(task_id, refresh=True)
            assert task.max_retries == 2
            assert task.retry_delay == 0.5
            assert task.retry_backoff == "fixed"
            assert task.retry_max_delay == 3.0
        finally:
            pool.shutdown(graceful=False)


class TestPolicyDigest:
    def test_default_payload_unchanged(self):
        base = dict(
            data={"n": 1},
            priority=2,
            delay=0.0,
            ttl=3600,
            task_group=None,
            parent_task_id=None,
            task_type=None,
            batch_id=None,
            tags=None,
            metadata=None,
            max_retries=2,
            retry_delay=1.0,
        )
        payload = build_submit_payload(**base)

        assert "retry_backoff" not in payload
        assert "retry_max_delay" not in payload

        extended = build_submit_payload(
            **base, retry_backoff="", retry_max_delay=None
        )
        assert extended == payload

    def test_non_default_fields_enter_payload(self):
        payload = build_submit_payload(
            data={"n": 1},
            priority=2,
            delay=0.0,
            ttl=3600,
            task_group=None,
            parent_task_id=None,
            task_type=None,
            batch_id=None,
            tags=None,
            metadata=None,
            max_retries=2,
            retry_delay=1.0,
            retry_backoff="exponential",
            retry_max_delay=30.0,
        )

        assert payload["retry_backoff"] == "exponential"
        assert payload["retry_max_delay"] == 30.0

    def test_idempotent_submit_distinguishes_policy(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            policy = RetryPolicy(
                max_retries=2, delay=1.0, backoff="exponential", max_delay=5.0
            )
            first = pool._run_coroutine(
                pool.submit_async(
                    {"n": 1}, idempotency_key="retry-key", retry_policy=policy
                )
            )
            same = pool._run_coroutine(
                pool.submit_async(
                    {"n": 1}, idempotency_key="retry-key", retry_policy=policy
                )
            )
            assert first == same

            with pytest.raises(IdempotencyConflictError):
                pool._run_coroutine(
                    pool.submit_async(
                        {"n": 1},
                        idempotency_key="retry-key",
                        retry_policy=RetryPolicy(
                            max_retries=2,
                            delay=1.0,
                            backoff="fixed",
                            max_delay=5.0,
                        ),
                    )
                )
        finally:
            pool.shutdown(graceful=False)


class TestWorkerRetryDelay:
    @pytest.mark.asyncio
    async def test_worker_applies_exponential_with_cap(self):
        task = Mock(spec=Task)
        task.task_id = "t-retry"
        task.priority = TaskPriority.NORMAL
        task.max_retries = 5
        task.retry_delay = 2.0
        task.retry_backoff = "exponential"
        task.retry_max_delay = 5.0

        lifecycle = Mock(spec=TaskLifecycleManager)
        lifecycle.get_task = AsyncMock(return_value=task)
        lifecycle.prepare_retry = AsyncMock(return_value=True)

        queue = Mock(spec=QueueScheduler)
        queue.push = AsyncMock(return_value=True)

        pool = WorkerPool(
            executor=Mock(),
            task_repo=Mock(),
            queue_scheduler=queue,
            event_bus=Mock(),
            lifecycle_manager=lifecycle,
            concurrency=1,
            enable_prefetch=False,
        )
        pool._semaphore = asyncio.Semaphore(1)
        pool._worker_stats = {
            0: WorkerStats(worker_id=0, active_tasks=0, is_busy=False)
        }

        delays = []
        for retry_count in (0, 1, 2):
            queue.push.reset_mock()
            await pool._handle_task_failure(
                "t-retry", "boom", retry_count, 0
            )
            delays.append(queue.push.await_args.kwargs["delay"])

        assert delays == [2.0, 4.0, 5.0]
