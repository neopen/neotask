"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_budget_guard.py
@Description: v1.13 C2 预算护栏：字段校验、超限终结、持久化、explain 与执行体预算快照
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/19
"""

import asyncio
import logging
import math
import os
import threading
import time
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import aiosqlite
import pytest

from neotask import (
    EventType,
    InvalidTaskFieldError,
    SchedulerConfig,
    TaskErrorCode,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
    remaining_budget,
    report_cost,
)
from neotask.common.error_codes import build_error_info
from neotask.contracts.helpenx import map_task_error
from neotask.core.budget import build_budget_snapshot
from neotask.core.explain import EXPLAIN_SCHEMA_VERSION, build_task_explanation
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.config import EventStoreConfig
from neotask.models.task import Task, TaskStatus
from neotask.models.task_fields import (
    normalize_budget_fields,
    normalize_submission_fields,
    split_batch_entry,
)
from neotask.storage.memory import MemoryEventRepository, MemoryTaskRepository
from neotask.storage.redis import RedisTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


async def _noop(data):
    return data


async def _wait_task(pool, task_id, timeout=10.0, predicate=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        task = await pool._lifecycle.get_task(task_id, refresh=True)
        if task is not None:
            if predicate is not None:
                if predicate(task):
                    return task
            elif task.status.is_terminal():
                return task
        await asyncio.sleep(0.01)
    raise AssertionError(f"task {task_id} did not reach expected state")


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


class TestBudgetFieldValidation:
    def test_defaults_and_zero_boundaries(self):
        assert normalize_budget_fields(None, None) == {
            "max_cost": None,
            "max_tokens": None,
        }
        assert normalize_budget_fields(0, 0) == {
            "max_cost": 0.0,
            "max_tokens": 0,
        }
        normalized = normalize_submission_fields(max_cost=1.5, max_tokens=10)
        assert normalized["max_cost"] == 1.5
        assert normalized["max_tokens"] == 10
        assert isinstance(normalized["max_cost"], float)

    @pytest.mark.parametrize(
        "value",
        [-0.01, True, False, math.nan, math.inf, -math.inf, "1", [1]],
    )
    def test_invalid_max_cost_rejected(self, value):
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_budget_fields(value, None)
        assert exc.value.field == "max_cost"
        assert exc.value.code == "INVALID_TASK_FIELD"

    @pytest.mark.parametrize(
        "value",
        [-1, True, False, 1.5, "3", math.nan, [1]],
    )
    def test_invalid_max_tokens_rejected(self, value):
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_budget_fields(None, value)
        assert exc.value.field == "max_tokens"
        assert exc.value.code == "INVALID_TASK_FIELD"

    def test_model_dict_and_clone_preserve_fields(self):
        task = Task(
            task_id="budget-model",
            data={"n": 1},
            max_cost=0.5,
            max_tokens=20,
        )
        payload = task.to_dict()
        assert payload["max_cost"] == 0.5
        assert payload["max_tokens"] == 20

        restored = Task.from_dict(payload)
        assert restored.max_cost == 0.5
        assert restored.max_tokens == 20

        cloned = task.clone()
        assert cloned.max_cost == 0.5
        assert cloned.max_tokens == 20

        legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
        assert legacy.max_cost is None
        assert legacy.max_tokens is None

    def test_batch_entry_structured_and_raw_detection(self):
        structured, data, raw = split_batch_entry({
            "data": {"n": 1},
            "max_cost": 0.5,
            "priority": 1,
        })
        assert structured is True
        assert data == {"n": 1}
        assert raw["max_cost"] == 0.5
        assert raw["priority"] == 1

        raw_entry = {"data": {"nested": True}}
        structured, data, raw = split_batch_entry(raw_entry)
        assert structured is False
        assert data == raw_entry
        assert raw is None

        plain = {"n": 2}
        structured, data, raw = split_batch_entry(plain)
        assert structured is False
        assert data == plain
        assert raw is None

        with pytest.raises(InvalidTaskFieldError) as exc:
            split_batch_entry({"data": {}, "max_tokens": 5, "bogus": 1})
        assert exc.value.field == "batch_entry"

    async def test_public_submit_rejects_invalid_budget_without_creating_task(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            for kwargs, field in (
                ({"max_cost": -1}, "max_cost"),
                ({"max_cost": math.nan}, "max_cost"),
                ({"max_cost": True}, "max_cost"),
                ({"max_tokens": -1}, "max_tokens"),
                ({"max_tokens": True}, "max_tokens"),
            ):
                with pytest.raises(InvalidTaskFieldError) as exc:
                    await pool.submit_async(
                        {"n": 1}, task_id=f"bad-{field}", **kwargs
                    )
                assert exc.value.field == field
                assert await pool.get_task_async(f"bad-{field}") is None
        finally:
            pool.shutdown(graceful=False)


class TestLifecycleBudgetEnforcement:
    async def _running_manager(self, *, max_cost=None, max_tokens=None):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1},
            task_id="budget-task",
            max_cost=max_cost,
            max_tokens=max_tokens,
        )
        assert await manager.start_task("budget-task", "node-1") is True
        return manager

    async def test_equal_limits_do_not_trigger(self):
        manager = await self._running_manager(max_cost=0.25, max_tokens=10)

        assert await manager.apply_cost(
            "budget-task",
            {
                "estimated_cost": 0.25,
                "tokens_in": 5,
                "tokens_out": 5,
                "api_calls": 1,
            },
        ) is True

        task = await manager.get_task("budget-task")
        assert task.status == TaskStatus.RUNNING
        assert task.failure_reason is None
        assert task.error_info is None
        assert task.estimated_cost == pytest.approx(0.25)
        assert task.cost_tracking["tokens_in"] == 5
        assert task.cost_tracking["tokens_out"] == 5

    async def test_cost_strictly_over_limit_fails_once(self):
        manager = await self._running_manager(max_cost=0.25, max_tokens=10)

        assert await manager.apply_cost(
            "budget-task",
            {
                "estimated_cost": 0.26,
                "tokens_in": 2,
                "tokens_out": 1,
                "api_calls": 1,
                "currency": "USD",
            },
        ) is True

        task = await manager.get_task("budget-task")
        assert task.status == TaskStatus.FAILED
        assert task.failure_reason == "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.error_info["retryable"] is False
        assert "0.26" in task.error
        assert "0.25" in task.error
        assert "max_cost" in task.error
        assert task.estimated_cost == pytest.approx(0.26)
        assert task.cost_tracking["tokens_in"] == 2
        assert task.cost_tracking["tokens_out"] == 1
        assert task.cost_tracking["api_calls"] == 1
        assert task.retry_count == 0

    async def test_budget_failure_complete_is_debug_not_warning(self, caplog):
        manager = await self._running_manager(max_cost=0.25)
        with caplog.at_level(logging.WARNING, logger="NeoTask"):
            assert await manager.apply_cost(
                "budget-task", {"estimated_cost": 0.5}
            ) is True
            assert await manager.complete_task(
                "budget-task", {"ok": True}
            ) is False
        assert "Cannot complete task" not in caplog.text

    async def test_tokens_strictly_over_limit_fails(self):
        manager = await self._running_manager(max_cost=None, max_tokens=10)

        assert await manager.apply_cost(
            "budget-task",
            {"tokens_in": 6, "tokens_out": 5},
        ) is True

        task = await manager.get_task("budget-task")
        assert task.status == TaskStatus.FAILED
        assert task.failure_reason == "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert "11" in task.error
        assert "10" in task.error
        assert "max_tokens" in task.error
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5

    async def test_terminal_success_only_appends_cost(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1}, task_id="done", max_cost=0.1, max_tokens=10
        )
        assert await manager.start_task("done", "node-1") is True
        assert await manager.complete_task("done", {"ok": True}) is True

        assert await manager.apply_cost(
            "done",
            {"estimated_cost": 0.5, "tokens_in": 6, "tokens_out": 5},
        ) is True

        task = await manager.get_task("done")
        assert task.status == TaskStatus.SUCCESS
        assert task.result == {"ok": True}
        assert task.error is None
        assert task.failure_reason is None
        assert task.error_info is None
        assert task.estimated_cost == pytest.approx(0.5)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5

    async def test_terminal_failure_only_appends_cost(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1}, task_id="failed", max_cost=0.1, max_tokens=10
        )
        assert await manager.start_task("failed", "node-1") is True
        original_error_info = build_error_info(
            TaskErrorCode.HANDLER_ERROR, retryable=True
        )
        assert await manager.fail_task(
            "failed", "boom", error_info=original_error_info
        ) is True

        assert await manager.apply_cost(
            "failed",
            {"estimated_cost": 0.5, "tokens_in": 6, "tokens_out": 5},
        ) is True

        task = await manager.get_task("failed")
        assert task.status == TaskStatus.FAILED
        assert task.error == "boom"
        assert task.failure_reason is None
        assert task.error_info == original_error_info
        assert task.estimated_cost == pytest.approx(0.5)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5

    async def test_complete_task_cost_applied_does_not_double_merge(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task({"n": 1}, task_id="once")
        assert await manager.start_task("once", "node-1") is True
        cost = {"estimated_cost": 0.25, "tokens_in": 2, "tokens_out": 1}

        assert await manager.apply_cost("once", cost) is True
        assert await manager.complete_task(
            "once", {"ok": True}, cost=cost, cost_applied=True
        ) is True

        task = await manager.get_task("once")
        assert task.status == TaskStatus.SUCCESS
        assert task.estimated_cost == pytest.approx(0.25)
        assert task.cost_tracking["tokens_in"] == 2
        assert task.cost_tracking["tokens_out"] == 1


class TestPoolBudgetEnforcement:
    async def test_over_budget_success_fails_without_retry_or_dead_letter(self):
        invocations = []
        events = []

        async def executor(data):
            invocations.append(data)
            assert report_cost(
                tokens_in=6,
                tokens_out=5,
                estimated_cost=0.3,
                currency="USD",
            ) is True
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=3, retry_delay=0.01),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=0.25, max_tokens=10
            )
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
        assert task.failure_reason == "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.error_info["retryable"] is False
        assert "0.3" in task.error and "0.25" in task.error
        assert "11" in task.error and "10" in task.error
        assert task.estimated_cost == pytest.approx(0.3)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5
        assert task.retry_count == 0
        assert invocations == [{"n": 1}]
        dead_letter.send.assert_not_awaited()

        event_types = [_event_type(event) for event in events]
        assert EventType.COST_REPORTED in event_types
        assert event_types.index(EventType.COST_REPORTED) < event_types.index(
            EventType.FAILED
        )
        assert EventType.COMPLETED not in event_types
        assert EventType.RETRY not in event_types

        result = await pool.get_result_async(task_id)
        assert result["status"] == "failed"
        assert result["failure_reason"] == "budget_exceeded"
        assert result["estimated_cost"] == pytest.approx(0.3)

    @pytest.mark.parametrize("max_retries", [0, 2])
    async def test_over_budget_failure_stops_retry_and_exhausted_paths(
        self, max_retries
    ):
        invocations = []

        async def executor(data):
            invocations.append(data)
            assert report_cost(
                tokens_in=6, tokens_out=5, estimated_cost=0.3
            ) is True
            raise RuntimeError("handler failed after consuming budget")

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(
                max_retries=max_retries,
                retry_delay=0.01,
            ),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=0.25, max_tokens=10
            )
            await _wait_task(pool, task_id)
            await asyncio.sleep(0.05)
        finally:
            pool.shutdown(graceful=False)

        task = await pool._lifecycle.get_task(task_id, refresh=True)
        assert task.status == TaskStatus.FAILED
        assert task.failure_reason == "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.error_info["retryable"] is False
        assert task.retry_count == 0
        assert task.estimated_cost == pytest.approx(0.3)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5
        assert invocations == [{"n": 1}]
        dead_letter.send.assert_not_awaited()

    async def test_under_budget_failure_retries_and_dead_letters(self):
        invocations = []

        async def executor(data):
            invocations.append(data)
            assert report_cost(tokens_in=1, estimated_cost=0.2) is True
            raise RuntimeError("boom")

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(
                max_retries=1,
                retry_delay=0.01,
            ),
        )
        dead_letter = AsyncMock()
        pool._worker_pool._dead_letter = dead_letter
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=1.0, max_tokens=10
            )
            await _wait_task(pool, task_id)
            await _wait_for(lambda: dead_letter.send.await_count >= 1)
        finally:
            pool.shutdown(graceful=False)

        task = await pool._lifecycle.get_task(task_id, refresh=True)
        assert task.status == TaskStatus.FAILED
        assert task.error == "boom"
        assert task.failure_reason != "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.HANDLER_ERROR
        assert task.error_info["retryable"] is True
        assert task.retry_count == 1
        assert task.estimated_cost == pytest.approx(0.4)
        assert task.cost_tracking["tokens_in"] == 2
        assert invocations == [{"n": 1}, {"n": 1}]
        dead_letter.send.assert_awaited_once()

    async def test_pending_task_report_over_budget_fails(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=1.0, max_tokens=5
            )
            assert await pool.report_cost_async(
                task_id, tokens_in=4, tokens_out=2, estimated_cost=0.1
            ) is True
            task = await _wait_task(
                pool,
                task_id,
                predicate=lambda item: item.status == TaskStatus.FAILED,
            )
        finally:
            pool.shutdown(graceful=False)

        assert task.failure_reason == "budget_exceeded"
        assert task.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task.error_info["retryable"] is False
        assert task.estimated_cost == pytest.approx(0.1)
        assert task.cost_tracking["tokens_in"] == 4
        assert task.cost_tracking["tokens_out"] == 2

    async def test_report_cost_after_success_only_appends(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=0.5, max_tokens=10
            )
            await _wait_task(pool, task_id)
            assert await pool.report_cost_async(
                task_id,
                tokens_in=6,
                tokens_out=5,
                estimated_cost=1.0,
                currency="USD",
            ) is True
        finally:
            pool.shutdown(graceful=False)

        task = await pool._lifecycle.get_task(task_id, refresh=True)
        assert task.status == TaskStatus.SUCCESS
        assert task.result == {"n": 1}
        assert task.error is None
        assert task.failure_reason is None
        assert task.error_info is None
        assert task.estimated_cost == pytest.approx(1.0)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5

    async def test_cancelled_task_cost_is_persisted_once(self):
        started = threading.Event()

        async def executor(data):
            assert report_cost(
                tokens_in=2, tokens_out=1, estimated_cost=0.05
            ) is True
            started.set()
            await asyncio.sleep(30)
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=0),
        )
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1}, max_cost=1.0)
            await _wait_for(started.is_set)
            assert await pool.cancel_async(task_id) is True
            task = await _wait_task(
                pool,
                task_id,
                predicate=lambda item: (
                    item.status == TaskStatus.CANCELLED
                    and int(item.cost_tracking.get("tokens_in", 0)) == 2
                ),
            )
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.CANCELLED
        assert task.error_info is None
        assert task.estimated_cost == pytest.approx(0.05)
        assert task.cost_tracking["tokens_in"] == 2
        assert task.cost_tracking["tokens_out"] == 1


class TestSQLiteBudgetPersistence:
    LEGACY_DDL = """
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
        )
    """

    async def test_legacy_database_adds_budget_columns(self, tmp_path):
        db_path = str(tmp_path / "v108-budget.db")
        async with aiosqlite.connect(db_path) as conn:
            await conn.execute(self.LEGACY_DDL)
            await conn.execute(
                "INSERT INTO tasks (task_id, data, status, priority, node_id,"
                " retry_count, created_at) VALUES ('legacy-budget', '{}',"
                " 'pending', 2, 'node-a', 0, '2026-01-01T00:00:00+00:00')"
            )
            await conn.commit()

        repo = SQLiteTaskRepository(db_path)
        try:
            loaded = await repo.get("legacy-budget")
            assert loaded.max_cost is None
            assert loaded.max_tokens is None

            async with aiosqlite.connect(db_path) as conn:
                cursor = await conn.execute("PRAGMA table_info(tasks)")
                columns = {row[1] for row in await cursor.fetchall()}
                await cursor.close()
            assert {"max_cost", "max_tokens"} <= columns

            loaded.max_cost = 0.75
            loaded.max_tokens = 42
            assert await repo.save_fields(loaded, ("max_cost", "max_tokens"))

            again = await repo.get("legacy-budget")
            assert again.max_cost == pytest.approx(0.75)
            assert again.max_tokens == 42

            new_task = Task(
                task_id="new-budget",
                data={"n": 1},
                max_cost=1.25,
                max_tokens=99,
            )
            await repo.save(new_task)
            reloaded = await repo.get("new-budget")
            assert reloaded.max_cost == pytest.approx(1.25)
            assert reloaded.max_tokens == 99
        finally:
            await repo.close()

    async def test_pool_submit_variants_roundtrip_sqlite(self, tmp_path):
        db_path = str(tmp_path / "budget-pool.db")
        pool = TaskPool(
            executor=_noop,
            config=TaskPoolConfig.sqlite(db_path),
        )
        pool.start()
        pool.pause()
        try:
            single_id = await pool.submit_async(
                {"kind": "single"}, max_cost=0.5, max_tokens=12
            )

            many_ids = await pool.submit_many_async(
                [{"n": 1}, {"n": 2}], max_cost=1.5, max_tokens=30
            )

            with pytest.raises(InvalidTaskFieldError) as exc:
                await pool.submit_batch_async(
                    [{"data": {"n": 9}, "max_cost": 0.1, "bogus": True}]
                )
            assert exc.value.field == "batch_entry"

            with pytest.raises(InvalidTaskFieldError) as exc:
                await pool.submit_batch_async([{"n": 9}], max_cost=-1)
            assert exc.value.field == "max_cost"

            batch_ids = await pool.submit_batch_async(
                [
                    {
                        "data": {"n": 3},
                        "max_cost": 0.25,
                        "max_tokens": 20,
                        "priority": 1,
                        "ttl": 60,
                    },
                    {"data": {"raw": "payload"}},
                    {"n": 4},
                ],
                max_cost=2.5,
                max_tokens=40,
            )

            chain_ids = await pool.submit_chain_async(
                [
                    {"data": {"step": 1}},
                    {"data": {"step": 2}, "max_cost": 9.0, "max_tokens": 90},
                ],
                max_cost=3.5,
                max_tokens=50,
            )

            single = await pool._lifecycle.get_task(
                single_id, refresh=True
            )
            assert single.max_cost == pytest.approx(0.5)
            assert single.max_tokens == 12

            many_tasks = [
                await pool._lifecycle.get_task(task_id, refresh=True)
                for task_id in many_ids
            ]
            assert all(
                task.max_cost == pytest.approx(1.5)
                and task.max_tokens == 30
                for task in many_tasks
            )

            batch_tasks = [
                await pool._lifecycle.get_task(task_id, refresh=True)
                for task_id in batch_ids
            ]
            structured, raw_with_data, raw_plain = batch_tasks
            assert structured.data == {"n": 3}
            assert structured.priority.value == 1
            assert structured.ttl == 60
            assert structured.max_cost == pytest.approx(0.25)
            assert structured.max_tokens == 20

            assert raw_with_data.data == {"data": {"raw": "payload"}}
            assert raw_with_data.max_cost == pytest.approx(2.5)
            assert raw_with_data.max_tokens == 40
            assert raw_plain.data == {"n": 4}
            assert raw_plain.max_cost == pytest.approx(2.5)
            assert raw_plain.max_tokens == 40

            chain_tasks = [
                await pool._lifecycle.get_task(task_id, refresh=True)
                for task_id in chain_ids
            ]
            first, second = chain_tasks
            assert first.data == {"step": 1}
            assert first.max_cost == pytest.approx(3.5)
            assert first.max_tokens == 50
            assert first.parent_task_id is None

            assert second.data == {"step": 2}
            assert second.max_cost == pytest.approx(9.0)
            assert second.max_tokens == 90
            assert second.parent_task_id == first.task_id
            assert second.parent_trigger == "success"
            assert second.status == TaskStatus.PENDING
            assert second.restore_pending is False
        finally:
            pool.shutdown(graceful=False)

        repo = SQLiteTaskRepository(db_path)
        try:
            persisted_single = await repo.get(single_id)
            assert persisted_single.max_cost == pytest.approx(0.5)
            assert persisted_single.max_tokens == 12

            for task_id in many_ids:
                task = await repo.get(task_id)
                assert task.max_cost == pytest.approx(1.5)
                assert task.max_tokens == 30

            persisted_structured = await repo.get(batch_ids[0])
            assert persisted_structured.max_cost == pytest.approx(0.25)
            assert persisted_structured.max_tokens == 20

            persisted_raw = await repo.get(batch_ids[1])
            assert persisted_raw.max_cost == pytest.approx(2.5)
            assert persisted_raw.max_tokens == 40

            persisted_second = await repo.get(chain_ids[1])
            assert persisted_second.max_cost == pytest.approx(9.0)
            assert persisted_second.max_tokens == 90
        finally:
            await repo.close()

    @pytest.mark.skipif(
        not os.environ.get("REDIS_TEST_URL"),
        reason="REDIS_TEST_URL not configured",
    )
    async def test_redis_persistence_roundtrip(self):
        repo = RedisTaskRepository(os.environ["REDIS_TEST_URL"])
        task_id = "budget-redis-roundtrip"
        try:
            await repo.delete(task_id)
            task = Task(
                task_id=task_id,
                data={"n": 1},
                max_cost=0.75,
                max_tokens=42,
            )
            await repo.save(task)
            loaded = await repo.get(task_id)
            assert loaded.max_cost == pytest.approx(0.75)
            assert loaded.max_tokens == 42
        finally:
            await repo.delete(task_id)
            await repo.close()

    async def test_scheduler_forwards_budget_parameters(self):
        scheduler = TaskScheduler(executor=_noop, config=SchedulerConfig.memory())
        scheduler.start()
        scheduler._pool.pause()
        try:
            delayed_id = await scheduler.submit_delayed_async(
                {"kind": "delayed"},
                3600,
                max_cost=0.5,
                max_tokens=10,
            )
            at_id = await scheduler.submit_at_async(
                {"kind": "at"},
                datetime.now() + timedelta(hours=1),
                max_cost=0.75,
                max_tokens=15,
            )
            immediate_id = await scheduler.submit_async(
                {"kind": "immediate"}, max_cost=1.0, max_tokens=20
            )
            many_ids = await scheduler.submit_many_async(
                [{"kind": "many-1"}, {"kind": "many-2"}],
                max_cost=1.25,
                max_tokens=25,
            )
            chain_ids = await scheduler.submit_chain_async(
                [
                    {"data": {"step": 1}},
                    {"data": {"step": 2}, "max_cost": 2.0, "max_tokens": 40},
                ],
                max_cost=1.5,
                max_tokens=30,
            )

            expected = {
                delayed_id: (0.5, 10),
                at_id: (0.75, 15),
                immediate_id: (1.0, 20),
                **dict.fromkeys(many_ids, (1.25, 25)),
                chain_ids[0]: (1.5, 30),
                chain_ids[1]: (2.0, 40),
            }
            for task_id, (max_cost, max_tokens) in expected.items():
                task = await scheduler._pool._lifecycle.get_task(
                    task_id, refresh=True
                )
                assert task.max_cost == pytest.approx(max_cost), task_id
                assert task.max_tokens == max_tokens, task_id
        finally:
            scheduler.shutdown(graceful=False)


class TestExplainAndContract:
    def test_explain_without_budget_keeps_exact_schema(self):
        task = Task(task_id="plain", data={})
        result = build_task_explanation(
            task,
            queue_state={"queued": False, "delayed": False},
            parent_status=None,
            default_max_retries=3,
            default_retry_delay=1.0,
        )
        assert result["schema_version"] == EXPLAIN_SCHEMA_VERSION == 1
        assert set(result) == {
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
        assert "budget" not in result

    def test_explain_budget_failure_snapshot_and_suggestion(self):
        task = Task(
            task_id="e1",
            data={},
            status=TaskStatus.FAILED,
            error="Budget exceeded: estimated_cost 0.3 > max_cost 0.25",
            error_info=build_error_info(
                TaskErrorCode.BUDGET_EXCEEDED, retryable=False
            ),
            failure_reason="budget_exceeded",
            max_cost=0.25,
            max_tokens=10,
            estimated_cost=0.3,
            cost_tracking={"tokens_in": 6, "tokens_out": 5},
        )
        result = build_task_explanation(
            task,
            queue_state={"queued": False, "delayed": False},
            parent_status=None,
            default_max_retries=3,
            default_retry_delay=1.0,
        )
        assert result["schema_version"] == 1
        assert result["last_error"] == {
            "code": TaskErrorCode.BUDGET_EXCEEDED,
            "retryable": False,
        }
        assert result["suggestions"] == [
            "task exceeded its budget limit; raise max_cost/max_tokens or "
            "reduce usage before retrying manually"
        ]
        budget = result["budget"]
        assert budget["max_cost"] == pytest.approx(0.25)
        assert budget["max_tokens"] == 10
        assert budget["estimated_cost"] == pytest.approx(0.3)
        assert budget["tokens_used"] == 11
        assert budget["remaining_cost"] == 0.0
        assert budget["remaining_tokens"] == 0
        assert budget["cost_exceeded"] is True
        assert budget["tokens_exceeded"] is True
        assert budget["exceeded"] is True

    def test_shared_contract_maps_budget_error(self):
        mapped = map_task_error({
            "task_id": "e1",
            "status": "failed",
            "error": "Budget exceeded: tokens 11 > max_tokens 10",
            "failure_reason": "budget_exceeded",
            "data": "{}",
            "error_info": build_error_info(
                TaskErrorCode.BUDGET_EXCEEDED, retryable=False
            ),
        })
        assert mapped["error_code"] == "BUDGET_EXCEEDED"
        assert mapped["error_category"] == "PERMANENT"
        assert mapped["classification"]["retryable"] is False
        assert mapped["details"]["native_error_code"] == "BUDGET_EXCEEDED"
        assert mapped["details"]["failure_reason"] == "budget_exceeded"


class TestRemainingBudget:
    def test_outside_execution_returns_none(self):
        assert remaining_budget() is None
        assert build_budget_snapshot(
            estimated_cost=0.1, tokens_in=1, max_cost=1.0
        )["remaining_cost"] == pytest.approx(0.9)

    async def test_async_executor_live_snapshot_and_copy(self):
        snapshots = {}

        async def executor(data):
            snapshots["before"] = remaining_budget()
            assert report_cost(
                tokens_in=4, tokens_out=2, estimated_cost=0.3
            ) is True
            live = remaining_budget()
            snapshots["live"] = dict(live)
            live["remaining_cost"] = -999
            snapshots["fresh"] = remaining_budget()
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=0),
        )
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=1.0, max_tokens=10
            )
            task = await _wait_task(pool, task_id)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.SUCCESS
        assert task.estimated_cost == pytest.approx(0.3)
        assert task.cost_tracking["tokens_in"] == 4
        assert task.cost_tracking["tokens_out"] == 2

        before = snapshots["before"]
        assert before["max_cost"] == pytest.approx(1.0)
        assert before["max_tokens"] == 10
        assert before["estimated_cost"] == 0.0
        assert before["tokens_used"] == 0
        assert before["remaining_cost"] == pytest.approx(1.0)
        assert before["remaining_tokens"] == 10
        assert before["exceeded"] is False

        live = snapshots["live"]
        assert live["estimated_cost"] == pytest.approx(0.3)
        assert live["tokens_in"] == 4
        assert live["tokens_out"] == 2
        assert live["tokens_used"] == 6
        assert live["remaining_cost"] == pytest.approx(0.7)
        assert live["remaining_tokens"] == 4
        assert live["exceeded"] is False

        fresh = snapshots["fresh"]
        assert fresh["remaining_cost"] == pytest.approx(0.7)
        assert fresh["remaining_tokens"] == 4

    async def test_snapshot_combines_persisted_baseline_and_live_usage(self):
        snapshots = {}

        async def executor(data):
            snapshots["before"] = remaining_budget()
            assert report_cost(
                tokens_in=2, tokens_out=1, estimated_cost=0.1
            ) is True
            snapshots["after"] = remaining_budget()
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=0),
        )
        pool.start()
        pool.pause()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=1.0, max_tokens=10
            )
            assert await pool.report_cost_async(
                task_id, tokens_in=4, estimated_cost=0.2
            ) is True
            pool.resume()
            task = await _wait_task(pool, task_id)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.SUCCESS
        assert task.estimated_cost == pytest.approx(0.3)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 1

        before = snapshots["before"]
        assert before["estimated_cost"] == pytest.approx(0.2)
        assert before["tokens_in"] == 4
        assert before["tokens_out"] == 0
        assert before["tokens_used"] == 4
        assert before["remaining_cost"] == pytest.approx(0.8)
        assert before["remaining_tokens"] == 6

        after = snapshots["after"]
        assert after["estimated_cost"] == pytest.approx(0.3)
        assert after["tokens_in"] == 6
        assert after["tokens_out"] == 1
        assert after["tokens_used"] == 7
        assert after["remaining_cost"] == pytest.approx(0.7)
        assert after["remaining_tokens"] == 3

    async def test_thread_executor_keeps_budget_context(self):
        seen = {}

        def executor(data):
            seen["before"] = remaining_budget()
            assert report_cost(
                tokens_in=3, tokens_out=1, estimated_cost=0.2
            ) is True
            seen["after"] = remaining_budget()
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(
                executor_type="thread",
                worker_concurrency=1,
                max_retries=0,
            ),
        )
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=0.5, max_tokens=10
            )
            task = await _wait_task(pool, task_id)
        finally:
            pool.shutdown(graceful=False)

        assert task.status == TaskStatus.SUCCESS
        assert task.estimated_cost == pytest.approx(0.2)
        assert task.cost_tracking["tokens_in"] == 3
        assert task.cost_tracking["tokens_out"] == 1

        assert seen["before"]["estimated_cost"] == 0.0
        assert seen["before"]["remaining_cost"] == pytest.approx(0.5)
        assert seen["after"]["estimated_cost"] == pytest.approx(0.2)
        assert seen["after"]["tokens_used"] == 4
        assert seen["after"]["remaining_cost"] == pytest.approx(0.3)
        assert seen["after"]["remaining_tokens"] == 6

    async def test_task_without_budget_gets_none_snapshot(self):
        seen = {}

        async def executor(data):
            seen["snapshot"] = remaining_budget()
            return {"ok": True}

        pool = TaskPool(
            executor=executor,
            config=TaskPoolConfig(max_retries=0),
        )
        pool.start()
        try:
            task_id = await pool.submit_async({"n": 1})
            await _wait_task(pool, task_id)
        finally:
            pool.shutdown(graceful=False)

        assert seen["snapshot"] is None


class TestDurableEventsOrdering:
    async def test_memory_manager_budget_failure_events_ordered(self):
        task_repo = MemoryTaskRepository()
        event_repo = MemoryEventRepository(
            EventStoreConfig(enabled=True), lock=task_repo.event_lock
        )
        task_repo.attach_event_repository(event_repo)
        manager = TaskLifecycleManager(
            task_repo,
            durable_events=True,
            node_id="node-1",
        )
        await manager.create_task(
            {"n": 1}, task_id="budget-durable", max_cost=0.5, max_tokens=10
        )
        assert await manager.start_task("budget-durable", "node-1") is True
        assert await manager.apply_cost(
            "budget-durable",
            {"estimated_cost": 0.75, "tokens_in": 4},
        ) is True

        records = await event_repo.list_by_task("budget-durable")
        assert [record.event_type for record in records] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COST_REPORTED,
            EventType.FAILED,
        ]
        assert [record.sequence for record in records] == [1, 2, 3, 4]
        assert records[2].data["estimated_cost"] == pytest.approx(0.75)
        failed_data = records[-1].data
        assert failed_data["error_info"]["code"] == (
            TaskErrorCode.BUDGET_EXCEEDED
        )
        assert failed_data["error_info"]["retryable"] is False
        assert failed_data["reason"] == "budget_exceeded"
        assert failed_data["cost"]["estimated_cost"] == pytest.approx(0.75)

        task = await manager.get_task("budget-durable")
        assert task.status == TaskStatus.FAILED
        assert task.estimated_cost == pytest.approx(0.75)
        assert task.cost_tracking["tokens_in"] == 4

    async def test_task_pool_durable_events_keep_order_on_budget_failure(
        self, tmp_path
    ):
        async def executor(data):
            assert report_cost(
                tokens_in=6, tokens_out=5, estimated_cost=0.3
            ) is True
            return {"ok": True}

        config = TaskPoolConfig.sqlite(str(tmp_path / "durable-budget.db"))
        config.event_store = EventStoreConfig(enabled=True, prune_interval=0)
        pool = TaskPool(executor=executor, config=config)
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"n": 1}, max_cost=0.25, max_tokens=10
            )
            await _wait_task(pool, task_id)
            records = await pool.list_task_events_async(task_id)
            latest_sequence = pool.latest_event_sequence()
            task = await pool._lifecycle.get_task(task_id, refresh=True)
        finally:
            pool.shutdown(graceful=False)

        assert [record.event_type for record in records] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COST_REPORTED,
            EventType.FAILED,
        ]
        assert [record.sequence for record in records] == [1, 2, 3, 4]
        assert latest_sequence == 4
        assert records[2].data["tokens_in"] == 6
        failed_data = records[-1].data
        assert failed_data["error_info"]["code"] == (
            TaskErrorCode.BUDGET_EXCEEDED
        )
        assert failed_data["reason"] == "budget_exceeded"
        assert task.status == TaskStatus.FAILED
        assert task.estimated_cost == pytest.approx(0.3)
        assert task.cost_tracking["tokens_in"] == 6
        assert task.cost_tracking["tokens_out"] == 5


class TestBudgetFailureLogging:
    async def test_retry_budget_termination_suppresses_conflicting_warning(
            self, caplog):
        async def failing_with_cost(data):
            report_cost(estimated_cost=0.07)
            raise RuntimeError("transient boom")

        config = TaskPoolConfig.memory()
        config.worker_concurrency = 1
        config.max_retries = 2
        config.retry_delay = 0.01
        pool = TaskPool(executor=failing_with_cost, config=config)
        pool.start()
        try:
            with caplog.at_level(logging.WARNING, logger="NeoTask"):
                task_id = await pool.submit_async({"n": 1}, max_cost=0.1)
                await _wait_task(pool, task_id)
            task = await pool._lifecycle.get_task(task_id, refresh=True)
            assert task.status == TaskStatus.FAILED
            assert task.failure_reason == "budget_exceeded"
            assert task.retry_count == 1
            assert "cannot be retried" not in caplog.text
            assert "already finalized by another executor" not in caplog.text
        finally:
            pool.shutdown(graceful=False)


class TestSingleNodeReclaimerLogging:
    async def test_single_node_pool_does_not_warn_reclaim_skipped(self, caplog):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig.memory())
        pool.start()
        try:
            assert pool._reclaimer is not None
            assert pool._reclaimer._config.enable_timeout_reclaim is False
            assert pool._reclaimer._config.enable_orphan_reclaim is False
            with caplog.at_level(logging.WARNING, logger="NeoTask"):
                await pool._reclaimer._execute_reclaim()
            assert "reclaim skipped" not in caplog.text
        finally:
            pool.shutdown(graceful=False)
