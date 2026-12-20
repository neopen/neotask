"""v1.13 跨实例流式等待与 SQLite 重启持久化集成测试。

覆盖计划 §6 集成项：
- Redis 跨实例完成时 ``iter_results_async`` / ``as_completed`` 依赖 0.05s 回查兜底，
  且每轮回查走一次 ``get_many`` 批量读取而非逐条 ``get``。
- SQLite 重启后预算字段、``BUDGET_EXCEEDED``、``NON_RETRYABLE_ERROR`` 与可重试业务
  失败收尾状态保持，并可直接按输入顺序流式产出终态视图。
"""

import asyncio
import os
import time
from uuid import uuid4

import pytest

from neotask import (
    NonRetryableError,
    TaskErrorCode,
    TaskPool,
    TaskPoolConfig,
    TaskStatus,
    report_cost,
    report_failure,
)
from neotask.storage.redis import RedisTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


def _redis_url() -> str:
    return os.environ["REDIS_TEST_URL"]


async def _delete_redis_tasks(url: str, task_ids) -> None:
    repo = RedisTaskRepository(url)
    try:
        for task_id in task_ids:
            if task_id:
                await repo.delete(task_id)
    finally:
        await repo.close()


async def _remote_handler(data):
    delay = data.get("delay", 0)
    if delay:
        await asyncio.sleep(delay)
    return {"n": data["n"]}


@pytest.mark.skipif(
    not os.environ.get("REDIS_TEST_URL"),
    reason="REDIS_TEST_URL environment variable not set",
)
class TestRedisCrossInstanceStreaming:
    async def test_iter_results_uses_batched_poll_until_remote_completion(self):
        url = _redis_url()
        suffix = uuid4().hex[:8]
        producer_cfg = TaskPoolConfig.production(
            "redis", redis_url=url, node_id=f"v113-producer-{suffix}"
        )
        producer_cfg.enable_metrics = False
        producer_cfg.enable_health_check = False
        producer_cfg.max_retries = 0
        consumer_cfg = TaskPoolConfig.production(
            "redis", redis_url=url, node_id=f"v113-consumer-{suffix}"
        )
        consumer_cfg.enable_metrics = False
        consumer_cfg.enable_health_check = False
        consumer_cfg.max_retries = 0
        consumer_cfg.worker_concurrency = 3

        producer = TaskPool(_remote_handler, producer_cfg)
        consumer = TaskPool(_remote_handler, consumer_cfg)
        producer.start()
        await producer.pause_async()
        consumer.start()
        task_ids = []
        try:
            delays = [0.7, 0.05, 0.35]
            task_ids = [
                await producer.submit_async({"n": index, "delay": delay})
                for index, delay in enumerate(delays)
            ]

            repo = producer._lifecycle._task_repo
            original_get_many = repo.get_many
            original_get = repo.get
            batch_calls = []
            single_calls = []

            async def counting_get_many(ids):
                batch_calls.append(list(ids))
                return await original_get_many(ids)

            async def counting_get(task_id):
                single_calls.append(task_id)
                return await original_get(task_id)

            repo.get_many = counting_get_many
            repo.get = counting_get

            started = time.perf_counter()
            views = [
                view
                async for view in producer.iter_results_async(task_ids, timeout=10)
            ]
            elapsed = time.perf_counter() - started

            assert [view["task_id"] for view in views] == [
                task_ids[1],
                task_ids[2],
                task_ids[0],
            ]
            assert all(view["status"] == "success" for view in views)
            assert [view["result"]["n"] for view in views] == [1, 2, 0]
            assert elapsed < 5.0

            assert batch_calls, "跨实例等待应通过仓储批量回查观察终态"
            assert batch_calls[0] == task_ids
            assert any(len(call) > 1 for call in batch_calls)
            assert [
                task_id for task_id in single_calls if task_id in set(task_ids)
            ] == []
        finally:
            consumer.shutdown(graceful=False)
            producer.shutdown(graceful=False)
            await _delete_redis_tasks(url, task_ids)

    async def test_as_completed_observes_remote_completion_from_caller_thread(self):
        url = _redis_url()
        suffix = uuid4().hex[:8]
        producer_cfg = TaskPoolConfig.production(
            "redis", redis_url=url, node_id=f"v113-sync-producer-{suffix}"
        )
        producer_cfg.enable_metrics = False
        producer_cfg.enable_health_check = False
        producer_cfg.max_retries = 0
        consumer_cfg = TaskPoolConfig.production(
            "redis", redis_url=url, node_id=f"v113-sync-consumer-{suffix}"
        )
        consumer_cfg.enable_metrics = False
        consumer_cfg.enable_health_check = False
        consumer_cfg.max_retries = 0
        consumer_cfg.worker_concurrency = 2

        producer = TaskPool(_remote_handler, producer_cfg)
        consumer = TaskPool(_remote_handler, consumer_cfg)
        producer.start()
        producer.pause()
        consumer.start()
        task_ids = []
        try:
            task_ids = [
                producer.submit({"n": 10 + index, "delay": 0.05 * (3 - index)})
                for index in range(3)
            ]
            views = list(
                producer.as_completed([*task_ids, "missing-stream-id"], timeout=10)
            )
            assert len(views) == 3
            assert {view["task_id"] for view in views} == set(task_ids)
            assert all(view["status"] == "success" for view in views)
            assert sorted(view["result"]["n"] for view in views) == [10, 11, 12]
        finally:
            consumer.shutdown(graceful=False)
            producer.shutdown(graceful=False)
            await _delete_redis_tasks(url, task_ids)


class TestSQLitePersistenceAcrossRestart:
    async def test_v113_terminal_states_and_budgets_survive_restart(self, tmp_path):
        db_path = str(tmp_path / "v113-restart.db")
        attempts = {}

        async def executor(data):
            kind = data["kind"]
            if kind == "success":
                assert report_cost(
                    tokens_in=3, tokens_out=2, estimated_cost=0.2
                ) is True
                return {"ok": True}
            if kind == "over_budget_cost":
                assert report_cost(estimated_cost=0.6) is True
                return {"ok": True}
            if kind == "over_budget_tokens":
                assert report_cost(tokens_in=4, tokens_out=3) is True
                return {"ok": True}
            if kind == "non_retryable":
                raise NonRetryableError("permanent failure")
            if kind == "retry_then_success":
                key = data["key"]
                attempts[key] = attempts.get(key, 0) + 1
                if attempts[key] == 1:
                    assert report_failure(
                        "rate_limited", "429", retryable=True
                    ) is True
                return {"attempt": attempts[key]}
            raise AssertionError(f"unexpected kind: {kind}")

        config = TaskPoolConfig.sqlite(db_path)
        config.worker_concurrency = 2
        config.max_retries = 2
        config.retry_delay = 0.01
        config.enable_metrics = False
        config.enable_health_check = False
        pool = TaskPool(executor, config)
        pool.start()
        try:
            success_id = await pool.submit_async(
                {"kind": "success"}, max_cost=1.0, max_tokens=10
            )
            cost_id = await pool.submit_async(
                {"kind": "over_budget_cost"},
                max_cost=0.5,
                max_tokens=100,
            )
            tokens_id = await pool.submit_async(
                {"kind": "over_budget_tokens"},
                max_cost=5.0,
                max_tokens=5,
            )
            non_retryable_id = await pool.submit_async(
                {"kind": "non_retryable"}, max_retries=2
            )
            retryable_id = await pool.submit_async(
                {"kind": "retry_then_success", "key": "retry-1"},
                max_cost=2.0,
                max_retries=2,
            )
            ids = [
                success_id,
                cost_id,
                tokens_id,
                non_retryable_id,
                retryable_id,
            ]
            await pool.wait_all_async(ids, timeout=15)
        finally:
            pool.shutdown(graceful=False)

        repo = SQLiteTaskRepository(db_path)
        try:
            persisted_success = await repo.get(success_id)
            assert persisted_success.status == TaskStatus.SUCCESS
            assert persisted_success.max_cost == pytest.approx(1.0)
            assert persisted_success.max_tokens == 10
            assert persisted_success.estimated_cost == pytest.approx(0.2)
            assert persisted_success.cost_tracking["tokens_in"] == 3
            assert persisted_success.cost_tracking["tokens_out"] == 2

            persisted_cost = await repo.get(cost_id)
            assert persisted_cost.status == TaskStatus.FAILED
            assert persisted_cost.error_info["code"] == (
                TaskErrorCode.BUDGET_EXCEEDED
            )
            assert persisted_cost.error_info["retryable"] is False
            assert persisted_cost.failure_reason == "budget_exceeded"
            assert persisted_cost.retry_count == 0
            assert persisted_cost.estimated_cost == pytest.approx(0.6)
            assert persisted_cost.max_cost == pytest.approx(0.5)

            persisted_tokens = await repo.get(tokens_id)
            assert persisted_tokens.status == TaskStatus.FAILED
            assert persisted_tokens.error_info["code"] == (
                TaskErrorCode.BUDGET_EXCEEDED
            )
            assert persisted_tokens.cost_tracking["tokens_in"] == 4
            assert persisted_tokens.cost_tracking["tokens_out"] == 3
            assert persisted_tokens.max_tokens == 5

            persisted_non_retryable = await repo.get(non_retryable_id)
            assert persisted_non_retryable.status == TaskStatus.FAILED
            assert persisted_non_retryable.error_info["code"] == (
                TaskErrorCode.NON_RETRYABLE_ERROR
            )
            assert persisted_non_retryable.error_info["retryable"] is False
            assert persisted_non_retryable.retry_count == 0

            persisted_retryable = await repo.get(retryable_id)
            assert persisted_retryable.status == TaskStatus.SUCCESS
            assert persisted_retryable.retry_count == 1
            assert persisted_retryable.failure_reason is None
            assert attempts["retry-1"] == 2
        finally:
            await repo.close()

        reopened_config = TaskPoolConfig.sqlite(db_path)
        reopened_config.enable_metrics = False
        reopened_config.enable_health_check = False
        reopened = TaskPool(executor, reopened_config)
        reopened.start()
        try:
            input_order = [
                retryable_id,
                cost_id,
                "missing-restart-id",
                non_retryable_id,
                tokens_id,
                success_id,
            ]
            views = [
                view
                async for view in reopened.iter_results_async(
                    input_order, timeout=10
                )
            ]
            assert [view["task_id"] for view in views] == [
                retryable_id,
                cost_id,
                non_retryable_id,
                tokens_id,
                success_id,
            ]
            by_id = {view["task_id"]: view for view in views}
            assert by_id[retryable_id]["status"] == "success"
            assert by_id[cost_id]["status"] == "failed"
            assert by_id[cost_id]["error_info"]["code"] == (
                TaskErrorCode.BUDGET_EXCEEDED
            )
            assert by_id[non_retryable_id]["error_info"]["code"] == (
                TaskErrorCode.NON_RETRYABLE_ERROR
            )
            assert by_id[tokens_id]["error_info"]["code"] == (
                TaskErrorCode.BUDGET_EXCEEDED
            )
            assert by_id[success_id]["status"] == "success"
            assert by_id[success_id]["estimated_cost"] == pytest.approx(0.2)

            explained = await reopened.explain_task_async(cost_id)
            assert explained["schema_version"] == 1
            assert explained["budget"]["max_cost"] == pytest.approx(0.5)
            assert explained["budget"]["estimated_cost"] == pytest.approx(0.6)
            assert explained["budget"]["exceeded"] is True
            assert explained["last_error"]["code"] == (
                TaskErrorCode.BUDGET_EXCEEDED
            )
        finally:
            reopened.shutdown(graceful=False)
