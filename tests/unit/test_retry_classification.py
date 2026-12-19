"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_retry_classification.py
@Description: v1.13 C3 重试分类：NonRetryableError、可重试业务失败、explain 与契约映射
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/19
"""

import asyncio
import inspect
import time
from unittest.mock import AsyncMock

import pytest

from neotask import (
    EventType,
    NonRetryableError,
    TaskErrorCode,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
    report_cost,
    report_failure,
)
from neotask.common.error_codes import build_error_info
from neotask.contracts.helpenx import map_task_error
from neotask.core.explain import build_task_explanation
from neotask.core.failure import BusinessFailure
from neotask.models.task import Task, TaskStatus
from neotask.queue.dead_letter import DeadLetterReason


async def _noop(data):
    return data


async def _wait_task(pool, task_id, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        task = await pool._lifecycle.get_task(task_id, refresh=True)
        if task is not None and task.status.is_terminal():
            return task
        await asyncio.sleep(0.01)
    raise AssertionError(f"task {task_id} did not reach a terminal state")


async def _wait_for(predicate, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met before timeout")


def _event_type(event):
    event_type = event.event_type
    return event_type.value if hasattr(event_type, "value") else event_type


def _explain(task):
    return build_task_explanation(
        task,
        queue_state={"queued": False, "delayed": False},
        parent_status=None,
        default_max_retries=3,
        default_retry_delay=1.0,
    )


class TestNonRetryableErrorModel:
    def test_exception_and_error_info(self):
        assert issubclass(NonRetryableError, Exception)
        assert NonRetryableError.code == TaskErrorCode.NON_RETRYABLE_ERROR
        exc = NonRetryableError("invalid input")

        assert str(exc) == "invalid input"
        info = build_error_info(
            TaskErrorCode.NON_RETRYABLE_ERROR,
            exception=exc,
            retryable=False,
        )
        assert info["code"] == "NON_RETRYABLE_ERROR"
        assert info["exception_type"] == "NonRetryableError"
        assert info["retryable"] is False
        assert "NonRetryableError" in info["traceback"]

    def test_business_failure_recorder_retryable_flag(self):
        recorder = BusinessFailure()
        assert recorder.retryable is False

        recorder.record("qa_failed", "score=10")
        assert recorder.retryable is False

        retryable = BusinessFailure()
        retryable.record("upstream_busy", "429", retryable=True)
        assert retryable.reason == "upstream_busy"
        assert retryable.message == "upstream_busy: 429"
        assert retryable.retryable is True

        retryable.record("other", retryable=False)
        assert retryable.reason == "upstream_busy"
        assert retryable.retryable is True

    def test_report_failure_outside_worker_returns_false(self):
        assert report_failure("qa_failed") is False
        assert report_failure("upstream_busy", "429", retryable=True) is False


class TestNonRetryableExecution:
    async def test_non_retryable_error_fails_once_without_dead_letter(self):
        invocations = []
        events = []

        async def executor(data):
            invocations.append(data)
            assert report_cost(tokens_in=2, estimated_cost=0.1) is True
            raise NonRetryableError("invalid input")

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=3, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            await _wait_task(pool, task_id)
            await _wait_for(
                lambda: any(
                    _event_type(event) == EventType.FAILED for event in events
                )
            )
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        task = await pool._lifecycle.get_task(task_id, refresh=True)
        assert task.status == TaskStatus.FAILED
        assert task.error == "invalid input"
        assert task.failure_reason is None
        assert task.retry_count == 0
        assert task.error_info["code"] == TaskErrorCode.NON_RETRYABLE_ERROR
        assert task.error_info["retryable"] is False
        assert task.error_info["exception_type"] == "NonRetryableError"
        assert task.estimated_cost == pytest.approx(0.1)
        assert task.cost_tracking["tokens_in"] == 2
        assert invocations == [{"n": 1}]
        dead_letter.send.assert_not_awaited()

        event_types = [_event_type(event) for event in events]
        assert EventType.FAILED in event_types
        assert EventType.RETRY not in event_types
        assert EventType.COMPLETED not in event_types
        failed_event = next(
            event for event in events if _event_type(event) == EventType.FAILED
        )
        assert failed_event.data["error_info"]["code"] == (
            TaskErrorCode.NON_RETRYABLE_ERROR
        )

    async def test_non_retryable_error_in_thread_executor(self):
        invocations = []

        def executor(data):
            invocations.append(data)
            raise NonRetryableError("policy rejected")

        config = TaskPoolConfig(
            executor_type="thread",
            worker_concurrency=1,
            max_retries=2,
            retry_delay=0.01,
        )
        pool = TaskPool(executor=executor, config=config)
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            task = await _wait_task(pool, task_id)
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.FAILED
        assert task.error == "policy rejected"
        assert task.retry_count == 0
        assert task.error_info["code"] == TaskErrorCode.NON_RETRYABLE_ERROR
        assert task.error_info["retryable"] is False
        assert invocations == [{"n": 1}]
        dead_letter.send.assert_not_awaited()

    async def test_non_retryable_error_after_budget_exceeded_keeps_budget_terminal(
        self,
    ):
        async def executor(data):
            assert report_cost(tokens_in=6, estimated_cost=0.3) is True
            raise NonRetryableError("invalid input")

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=2, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1}, max_cost=0.25)
            task = await _wait_task(pool, task_id)
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.FAILED
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.failure_reason == "budget_exceeded"
        assert task.retry_count == 0
        assert task.estimated_cost == pytest.approx(0.3)
        dead_letter.send.assert_not_awaited()

    async def test_base_exception_mapping_unchanged(self):
        async def executor(data):
            raise SystemExit("stop")

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=0),
        )
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            task = await _wait_task(pool, task_id)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.FAILED
        assert task.error_info["code"] == TaskErrorCode.EXECUTOR_ERROR
        assert task.error_info["retryable"] is True
        assert task.retry_count == 0


class TestRetryableBusinessFailure:
    async def test_retryable_report_failure_retries_then_dead_letters(self):
        invocations = []
        events = []

        async def executor(data):
            invocations.append(len(invocations) + 1)
            assert report_failure("upstream_busy", "429", retryable=True) is True
            return {"never": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=2, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            await _wait_task(pool, task_id)
            await _wait_for(lambda: dead_letter.send.await_count >= 1)
        finally:
            pool.shutdown(graceful=False)

        task = await pool._lifecycle.get_task(task_id, refresh=True)
        assert task.status == TaskStatus.FAILED
        assert task.error == "upstream_busy: 429"
        assert task.failure_reason == "upstream_busy"
        assert task.retry_count == 2
        assert task.error_info["code"] == TaskErrorCode.BUSINESS_FAILURE
        assert task.error_info["retryable"] is True
        assert invocations == [1, 2, 3]
        dead_letter.send.assert_awaited_once()
        dead_letter_task, dead_letter_reason, error_msg, metadata = (
            dead_letter.send.await_args.args
        )
        assert dead_letter_task.task_id == task_id
        assert dead_letter_reason == DeadLetterReason.MAX_RETRIES
        assert error_msg == "upstream_busy: 429"
        assert metadata["failure_reason"] == "upstream_busy"

        retry_events = [
            event for event in events if _event_type(event) == EventType.RETRY
        ]
        assert len(retry_events) == 2
        assert [event.data["retry_count"] for event in retry_events] == [1, 2]

    async def test_retryable_report_failure_can_succeed_on_retry(self):
        invocations = []

        async def executor(data):
            invocations.append(data)
            if len(invocations) == 1:
                assert report_failure(
                    "upstream_busy", "429", retryable=True
                ) is True
                return {"stale": True}
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=2, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            task = await _wait_task(pool, task_id)
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.SUCCESS
        assert task.retry_count == 1
        assert task.failure_reason is None
        assert task.error_info is None
        assert task.result == {"ok": True}
        assert invocations == [{"n": 1}, {"n": 1}]
        dead_letter.send.assert_not_awaited()

    async def test_retryable_report_failure_stops_when_budget_exceeded(self):
        invocations = []

        async def executor(data):
            invocations.append(data)
            assert report_cost(tokens_in=6, estimated_cost=0.3) is True
            assert report_failure("upstream_busy", "429", retryable=True) is True
            return {"never": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=2, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1}, max_cost=0.25)
            task = await _wait_task(pool, task_id)
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.FAILED
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.failure_reason == "budget_exceeded"
        assert task.retry_count == 0
        assert task.estimated_cost == pytest.approx(0.3)
        assert invocations == [{"n": 1}]
        dead_letter.send.assert_not_awaited()

    def test_pool_report_failure_does_not_expose_retryable(self):
        assert "retryable" not in inspect.signature(
            TaskPool.report_failure
        ).parameters
        assert "retryable" not in inspect.signature(
            TaskPool.report_failure_async
        ).parameters
        assert "retryable" not in inspect.signature(
            TaskScheduler.report_failure
        ).parameters
        assert "retryable" not in inspect.signature(
            TaskScheduler.report_failure_async
        ).parameters


class TestRetryClassificationExplainAndContract:
    def test_explain_suggestion_for_non_retryable_error(self):
        task = Task(
            task_id="nr-1",
            data={},
            status=TaskStatus.FAILED,
            max_retries=3,
            retry_count=0,
            error="invalid input",
            error_info={
                "code": TaskErrorCode.NON_RETRYABLE_ERROR,
                "retryable": False,
            },
        )
        explain = _explain(task)
        assert explain["last_error"] == {
            "code": "NON_RETRYABLE_ERROR",
            "retryable": False,
        }
        assert explain["suggestions"] == [
            "task failed with a non-retryable error; fix the input or cause "
            "before resubmitting"
        ]

    def test_explain_suggestion_for_retryable_business_failure_exhausted(self):
        task = Task(
            task_id="rb-1",
            data={},
            status=TaskStatus.FAILED,
            max_retries=2,
            retry_count=2,
            error="upstream_busy: 429",
            failure_reason="upstream_busy",
            error_info={
                "code": TaskErrorCode.BUSINESS_FAILURE,
                "retryable": True,
            },
        )
        explain = _explain(task)
        assert explain["last_error"] == {
            "code": "BUSINESS_FAILURE",
            "retryable": True,
        }
        assert explain["suggestions"] == [
            "automatic retries are exhausted; inspect the error before "
            "retrying manually"
        ]

    def test_helpenx_maps_non_retryable_error_to_permanent(self):
        error = map_task_error(
            {
                "task_id": "nr-2",
                "status": "failed",
                "error": "invalid input",
                "error_info": {
                    "code": TaskErrorCode.NON_RETRYABLE_ERROR,
                    "retryable": False,
                },
                "data": "{}",
                "completed_at": "2026-12-19T00:00:00+00:00",
            }
        )
        assert error["error_code"] == "NON_RETRYABLE_ERROR"
        assert error["error_category"] == "PERMANENT"
        assert error["classification"]["retryable"] is False
