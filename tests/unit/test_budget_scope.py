"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_budget_scope.py
@Description: v1.14 P2 链级 / 父子 / Session 预算作用域与聚合超限
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import asyncio
import math
import uuid
from unittest.mock import AsyncMock

import aiosqlite
import pytest
from fixtures.test_redis import TEST_REDIS_URL

from neotask import (
    BudgetLimit,
    EngineConfig,
    IdempotencyConflictError,
    InvalidTaskFieldError,
    SchedulerConfig,
    TaskEngine,
    TaskErrorCode,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
)
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.config import coerce_budget_limit, coerce_session_budgets
from neotask.models.task import Task, TaskStatus
from neotask.models.task_fields import (
    normalize_budget_scope_fields,
    normalize_submission_fields,
)
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


async def _noop(data):
    return data


async def _get(pool, task_id):
    return await pool._lifecycle.get_task(task_id, refresh=True)


class TestBudgetScopeValidation:
    def test_defaults_and_normalize(self):
        fields = normalize_submission_fields()
        assert fields["budget_scope_id"] == ""
        assert fields["budget_scope_max_cost"] is None
        assert fields["budget_scope_max_tokens"] is None

        normalized = normalize_submission_fields(
            budget_scope_id="scope-a",
            budget_scope_max_cost=1.5,
            budget_scope_max_tokens=100,
        )
        assert normalized["budget_scope_id"] == "scope-a"
        assert normalized["budget_scope_max_cost"] == pytest.approx(1.5)
        assert isinstance(normalized["budget_scope_max_cost"], float)
        assert normalized["budget_scope_max_tokens"] == 100

    def test_limits_require_scope_id(self):
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_budget_scope_fields(None, 1.0, None)
        assert exc.value.field == "budget_scope_id"
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_budget_scope_fields("", None, 10)
        assert exc.value.field == "budget_scope_id"

    @pytest.mark.parametrize(
        "kwargs,field",
        [
            ({"budget_scope_max_cost": -1}, "budget_scope_max_cost"),
            ({"budget_scope_max_cost": math.nan}, "budget_scope_max_cost"),
            ({"budget_scope_max_cost": True}, "budget_scope_max_cost"),
            ({"budget_scope_max_tokens": -1}, "budget_scope_max_tokens"),
            ({"budget_scope_max_tokens": 1.5}, "budget_scope_max_tokens"),
        ],
    )
    def test_invalid_scope_limits(self, kwargs, field):
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_submission_fields(
                budget_scope_id="scope-a", **kwargs
            )
        assert exc.value.field == field

    def test_scope_id_length_and_type(self):
        value = "s" * 128
        assert normalize_budget_scope_fields(value, None, None)[
            "budget_scope_id"
        ] == value
        with pytest.raises(InvalidTaskFieldError) as exc:
            normalize_submission_fields(budget_scope_id="s" * 129)
        assert exc.value.field == "budget_scope_id"
        with pytest.raises(InvalidTaskFieldError):
            normalize_submission_fields(budget_scope_id=123)

    def test_budget_limit_coercion_and_validation(self):
        limit = BudgetLimit(max_cost=0)
        assert limit.max_cost == 0.0
        assert coerce_budget_limit({"max_tokens": 5}).max_tokens == 5
        assert coerce_session_budgets(
            {"s1": {"max_cost": 1.25}, "s2": BudgetLimit(max_tokens=10)}
        ) == {
            "s1": BudgetLimit(max_cost=1.25),
            "s2": BudgetLimit(max_tokens=10),
        }
        assert coerce_session_budgets({}) == {}

        with pytest.raises(ValueError):
            BudgetLimit()
        with pytest.raises(ValueError):
            BudgetLimit(max_cost=-0.1)
        with pytest.raises(ValueError):
            BudgetLimit(max_cost=math.inf)
        with pytest.raises(ValueError):
            BudgetLimit(max_cost=True)
        with pytest.raises(ValueError):
            BudgetLimit(max_tokens=1.5)
        with pytest.raises(ValueError):
            BudgetLimit(max_tokens=-1)
        with pytest.raises(ValueError):
            coerce_budget_limit({"unknown": 1})
        with pytest.raises(TypeError):
            coerce_budget_limit(1)
        with pytest.raises(ValueError):
            coerce_session_budgets({"": {"max_cost": 1}})
        with pytest.raises(ValueError):
            coerce_session_budgets({"s" * 129: {"max_cost": 1}})
        with pytest.raises(TypeError):
            coerce_session_budgets(["s1"])
        with pytest.raises(TypeError):
            coerce_session_budgets("s1")

    def test_configs_coerce_session_budgets(self):
        for config_cls in (TaskPoolConfig, SchedulerConfig, EngineConfig):
            config = config_cls(
                session_budgets={"s1": {"max_cost": 1.5, "max_tokens": 20}}
            )
            assert config.session_budgets["s1"].max_cost == pytest.approx(1.5)
            assert config.session_budgets["s1"].max_tokens == 20
            with pytest.raises(ValueError):
                config_cls(session_budgets={"s1": {"max_cost": -1}})
            with pytest.raises(TypeError):
                config_cls(session_budgets=["s1"])


class TestBudgetScopeModelAndStorage:
    def test_model_roundtrip_clone_and_legacy(self):
        task = Task(
            task_id="scope-model",
            data={"n": 1},
            budget_scope_id="chain:1",
            budget_scope_max_cost=2.5,
            budget_scope_max_tokens=50,
        )
        payload = task.to_dict()
        assert payload["budget_scope_id"] == "chain:1"
        assert payload["budget_scope_max_cost"] == pytest.approx(2.5)
        assert payload["budget_scope_max_tokens"] == 50

        restored = Task.from_dict(payload)
        assert restored.budget_scope_id == "chain:1"
        assert restored.budget_scope_max_cost == pytest.approx(2.5)
        assert restored.budget_scope_max_tokens == 50
        cloned = task.clone()
        assert cloned.budget_scope_id == "chain:1"
        assert cloned.budget_scope_max_cost == pytest.approx(2.5)

        legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
        assert legacy.budget_scope_id == ""
        assert legacy.budget_scope_max_cost is None
        assert legacy.budget_scope_max_tokens is None
        assert Task(task_id="empty", data={}).to_dict()["budget_scope_id"] == ""

    async def test_memory_scope_summary_includes_anchor_and_members(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": "anchor"}, task_id="anchor", max_cost=1.0
        )
        await manager.create_task(
            {"n": "child"},
            task_id="child",
            parent_task_id="anchor",
            budget_scope_id="anchor",
            budget_scope_max_cost=1.0,
        )
        await manager.create_task(
            {"n": "other"}, task_id="other", budget_scope_id="scope-2"
        )
        assert await manager.apply_cost(
            "anchor", {"estimated_cost": 0.4, "tokens_in": 10, "tokens_out": 5}
        ) is True
        assert await manager.apply_cost(
            "child", {"estimated_cost": 0.6, "tokens_in": 3, "tokens_out": 2}
        ) is True
        await manager.start_task("other", "node")
        assert await manager.apply_cost(
            "other", {"estimated_cost": 99.0}
        ) is True

        summary = await manager._task_repo.budget_scope_cost_summary("anchor")
        assert summary["task_count"] == 2
        assert summary["tasks_with_cost"] == 2
        assert summary["estimated_cost"] == pytest.approx(1.0)
        assert summary["tokens_in"] == 13
        assert summary["tokens_out"] == 7

    async def test_sqlite_scope_columns_aggregate_and_legacy_upgrade(self, tmp_path):
        db_path = str(tmp_path / "scope.db")
        repo = SQLiteTaskRepository(db_path)
        try:
            await repo.save(
                Task(
                    task_id="anchor",
                    data={},
                    max_cost=1.0,
                    estimated_cost=0.25,
                    cost_tracking={"tokens_in": 4, "tokens_out": 1},
                )
            )
            await repo.save(
                Task(
                    task_id="child",
                    data={},
                    budget_scope_id="anchor",
                    budget_scope_max_cost=1.0,
                    estimated_cost=0.5,
                    cost_tracking={"tokens_in": 6, "tokens_out": 2},
                )
            )
            loaded = await repo.get("child")
            assert loaded.budget_scope_id == "anchor"
            assert loaded.budget_scope_max_cost == pytest.approx(1.0)

            summary = await repo.budget_scope_cost_summary("anchor")
            assert summary["task_count"] == 2
            assert summary["tasks_with_cost"] == 2
            assert summary["estimated_cost"] == pytest.approx(0.75)
            assert summary["tokens_in"] == 10
            assert summary["tokens_out"] == 3
            assert (await repo.budget_scope_cost_summary("missing"))["task_count"] == 0
        finally:
            await repo.close()

        legacy_path = str(tmp_path / "legacy-scope.db")
        async with aiosqlite.connect(legacy_path) as conn:
            await conn.execute(
                "CREATE TABLE tasks ("
                "task_id TEXT PRIMARY KEY, data TEXT NOT NULL, status TEXT NOT NULL,"
                " priority INTEGER NOT NULL, node_id TEXT NOT NULL,"
                " retry_count INTEGER NOT NULL, ttl INTEGER DEFAULT 3600,"
                " created_at TEXT NOT NULL, started_at TEXT, completed_at TEXT,"
                " result TEXT, error TEXT, progress REAL DEFAULT 0.0,"
                " progress_message TEXT DEFAULT '')"
            )
            await conn.execute(
                "INSERT INTO tasks (task_id, data, status, priority, node_id,"
                " retry_count, created_at) VALUES ('old', '{}', 'pending', 2,"
                " 'n', 0, '2026-01-01T00:00:00+00:00')"
            )
            await conn.commit()
        legacy_repo = SQLiteTaskRepository(legacy_path)
        try:
            task = await legacy_repo.get("old")
            assert task.budget_scope_id == ""
            assert task.budget_scope_max_cost is None
            async with aiosqlite.connect(legacy_path) as conn:
                cursor = await conn.execute("PRAGMA table_info(tasks)")
                columns = {row[1] for row in await cursor.fetchall()}
                await cursor.close()
            assert {
                "budget_scope_id",
                "budget_scope_max_cost",
                "budget_scope_max_tokens",
            } <= columns
        finally:
            await legacy_repo.close()

    async def test_redis_scope_summary_uses_index_and_anchor(self):
        from neotask.storage.redis import RedisTaskRepository, _query_index_key

        member = Task(
            task_id="member", data={}, budget_scope_id="scope-r",
            estimated_cost=0.3, cost_tracking={"tokens_in": 3, "tokens_out": 1},
        )
        anchor = Task(
            task_id="scope-r", data={},
            estimated_cost=0.2, cost_tracking={"tokens_in": 1, "tokens_out": 1},
        )
        other = Task(task_id="other", data={}, estimated_cost=9.0)

        class _FakeClient:
            async def get(self, key):
                assert key.endswith("scope-r")
                return None

            async def smembers(self, key):
                assert key == _query_index_key("budget_scope", "scope-r")
                return {"member"}

        repo = RedisTaskRepository("redis://unused")
        repo._get_client = AsyncMock(return_value=_FakeClient())
        repo.get_many = AsyncMock(return_value=[member, anchor, other])
        summary = await repo.budget_scope_cost_summary("scope-r")
        assert summary["task_count"] == 2
        assert summary["estimated_cost"] == pytest.approx(0.5)
        assert summary["tokens_in"] == 4
        assert summary["tokens_out"] == 2
        repo.get_many.assert_awaited_once_with(["member", "scope-r"])

        empty = await repo.budget_scope_cost_summary("")
        assert empty["task_count"] == 0

    async def test_memory_delete_retains_scope_cost(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1},
            task_id="done",
            budget_scope_id="scope-del",
            budget_scope_max_cost=1.0,
        )
        assert await manager.apply_cost("done", {"estimated_cost": 0.7}) is True
        assert await manager._task_repo.delete("done") is True

        await manager.create_task(
            {"n": 2},
            task_id="next",
            budget_scope_id="scope-del",
            budget_scope_max_cost=1.0,
        )
        assert await manager.apply_cost("next", {"estimated_cost": 0.4}) is True
        task = await manager.get_task("next")
        assert task.status == TaskStatus.FAILED
        assert task.failure_reason == "budget_exceeded"
        summary = await manager._task_repo.budget_scope_cost_summary(
            "scope-del"
        )
        assert summary["task_count"] == 2
        assert summary["estimated_cost"] == pytest.approx(1.1)

    async def test_sqlite_delete_retains_scope_cost(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "retired.db"))
        manager = TaskLifecycleManager(repo)
        try:
            await manager.create_task(
                {"n": 1},
                task_id="done",
                budget_scope_id="scope-del",
                budget_scope_max_cost=1.0,
            )
            assert await manager.apply_cost(
                "done", {"estimated_cost": 0.7}
            ) is True
            await repo.delete("done")

            await manager.create_task(
                {"n": 2},
                task_id="next",
                budget_scope_id="scope-del",
                budget_scope_max_cost=1.0,
            )
            assert await manager.apply_cost(
                "next", {"estimated_cost": 0.4}
            ) is True
            task = await manager.get_task("next")
            assert task.status == TaskStatus.FAILED
            assert task.failure_reason == "budget_exceeded"
            summary = await repo.budget_scope_cost_summary("scope-del")
            assert summary["task_count"] == 2
            assert summary["estimated_cost"] == pytest.approx(1.1)
        finally:
            await repo.close()

    async def test_redis_delete_retains_scope_cost(self):
        import json

        from neotask.storage.base import new_cost_summary
        from neotask.storage.redis import RedisTaskRepository

        retired_task = Task(
            task_id="done",
            data={},
            budget_scope_id="scope-del",
            budget_scope_max_cost=1.0,
            estimated_cost=0.7,
            cost_tracking={"tokens_in": 4},
        )
        live_task = Task(
            task_id="next",
            data={},
            budget_scope_id="scope-del",
            budget_scope_max_cost=1.0,
            estimated_cost=0.4,
        )

        class _FakeClient:
            def __init__(self):
                self.raw = {}
                self.retired = {}

            async def get(self, key):
                return self.raw.get(key) or self.retired.get(key)

            async def mget(self, keys):
                return [self.raw.get(key) for key in keys]

            async def smembers(self, key):
                return set()

            def register_script(self, body):
                async def script(keys=None, args=None):
                    if "task_count" in body:
                        delta = {
                            "task_count": int(args[0]),
                            "tasks_with_cost": int(args[1]),
                            "tokens_in": int(args[2]),
                            "tokens_out": int(args[3]),
                            "api_calls": int(args[4]),
                            "estimated_cost": float(args[5]),
                            "currency": str(args[6]),
                        }
                        target = keys[0]
                        existing = new_cost_summary()
                        raw = self.retired.get(target)
                        if raw:
                            existing.update(json.loads(raw))
                        existing["task_count"] += delta["task_count"]
                        existing["tasks_with_cost"] += delta["tasks_with_cost"]
                        existing["tokens_in"] += delta["tokens_in"]
                        existing["tokens_out"] += delta["tokens_out"]
                        existing["api_calls"] += delta["api_calls"]
                        existing["estimated_cost"] += delta["estimated_cost"]
                        self.retired[target] = json.dumps(existing)
                        return 1
                    self.raw.pop(args[0], None)
                    return 1

                return script

        repo = RedisTaskRepository("redis://unused")
        fake = _FakeClient()
        repo._get_client = AsyncMock(return_value=fake)
        repo._unindex_task_ids = AsyncMock()
        fake.raw[repo._task_key("done")] = json.dumps(retired_task.to_dict())

        assert await repo.delete("done") is True
        repo.get_many = AsyncMock(return_value=[live_task])
        summary = await repo.budget_scope_cost_summary("scope-del")
        assert summary["task_count"] == 2
        assert summary["estimated_cost"] == pytest.approx(1.1)
        assert summary["tokens_in"] == 4

    @pytest.mark.parametrize("backend", ["memory", "sqlite"])
    async def test_reserved_scope_prefix_ignores_task_id_anchor(
            self, backend, tmp_path
    ):
        repo = (
            MemoryTaskRepository()
            if backend == "memory"
            else SQLiteTaskRepository(str(tmp_path / "reserved.db"))
        )
        try:
            colliding = Task(
                task_id="session:s1",
                data={},
                max_cost=10.0,
                estimated_cost=99.0,
            )
            member = Task(
                task_id="member",
                data={},
                budget_scope_id="session:s1",
                budget_scope_max_cost=1.0,
                estimated_cost=0.4,
            )
            await repo.save(colliding)
            await repo.save(member)
            summary = await repo.budget_scope_cost_summary("session:s1")
            assert summary["task_count"] == 1
            assert summary["estimated_cost"] == pytest.approx(0.4)

            chain_colliding = Task(
                task_id="chain:legacy",
                data={},
                max_cost=10.0,
                estimated_cost=50.0,
            )
            await repo.save(chain_colliding)
            chain_summary = await repo.budget_scope_cost_summary(
                "chain:legacy"
            )
            assert chain_summary["task_count"] == 0
            assert chain_summary["estimated_cost"] == 0.0
        finally:
            if hasattr(repo, "close"):
                await repo.close()


class TestBudgetScopeEnforcement:
    async def _manager_with_scope(
        self, *, max_cost=None, max_tokens=None
    ):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1},
            task_id="a",
            budget_scope_id="scope-1",
            budget_scope_max_cost=max_cost,
            budget_scope_max_tokens=max_tokens,
        )
        await manager.create_task(
            {"n": 2},
            task_id="b",
            budget_scope_id="scope-1",
            budget_scope_max_cost=max_cost,
            budget_scope_max_tokens=max_tokens,
        )
        return manager

    async def test_aggregate_cost_exceeded_fails_reporting_task_only(self):
        manager = await self._manager_with_scope(max_cost=1.0)
        assert await manager.apply_cost("a", {"estimated_cost": 0.6}) is True
        task_a = await manager.get_task("a")
        assert task_a.status == TaskStatus.PENDING

        assert await manager.apply_cost(
            "b", {"estimated_cost": 0.5, "tokens_in": 2, "tokens_out": 1}
        ) is True
        task_b = await manager.get_task("b")
        assert task_b.status == TaskStatus.FAILED
        assert task_b.failure_reason == "budget_exceeded"
        assert task_b.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert task_b.error_info["retryable"] is False
        assert "scope-1" in task_b.error
        assert "1.1" in task_b.error
        assert "1.0" in task_b.error
        assert task_b.estimated_cost == pytest.approx(0.5)
        assert (await manager.get_task("a")).status == TaskStatus.PENDING

    async def test_aggregate_equal_limit_does_not_trigger(self):
        manager = await self._manager_with_scope(max_cost=1.0, max_tokens=10)
        assert await manager.apply_cost(
            "a", {"estimated_cost": 0.5, "tokens_in": 3, "tokens_out": 2}
        ) is True
        assert await manager.apply_cost(
            "b", {"estimated_cost": 0.5, "tokens_in": 3, "tokens_out": 2}
        ) is True
        assert (await manager.get_task("b")).status == TaskStatus.PENDING

    async def test_aggregate_tokens_exceeded(self):
        manager = await self._manager_with_scope(max_tokens=10)
        assert await manager.apply_cost("a", {"tokens_in": 6}) is True
        assert await manager.apply_cost("b", {"tokens_out": 5}) is True
        task_b = await manager.get_task("b")
        assert task_b.status == TaskStatus.FAILED
        assert task_b.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
        assert "11" in task_b.error and "10" in task_b.error

    async def test_task_level_limit_checked_before_scope(self):
        manager = await self._manager_with_scope(max_cost=10.0)
        manager_task = await manager.get_task("a")
        manager_task.max_cost = 0.2
        assert await manager.apply_cost("a", {"estimated_cost": 0.3}) is True
        task_a = await manager.get_task("a")
        assert task_a.status == TaskStatus.FAILED
        assert "Budget scope" not in task_a.error
        assert "max_cost" in task_a.error

    async def test_cost_precision_four_decimals_avoids_false_positive(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1},
            task_id="precise",
            max_cost=0.3,
            budget_scope_id="scope-precise",
            budget_scope_max_cost=0.3,
        )
        assert await manager.apply_cost(
            "precise", {"estimated_cost": 0.1}
        ) is True
        assert await manager.apply_cost(
            "precise", {"estimated_cost": 0.2}
        ) is True
        task = await manager.get_task("precise")
        assert task.status == TaskStatus.PENDING
        assert task.estimated_cost == 0.3
        summary = await manager._task_repo.budget_scope_cost_summary(
            "scope-precise"
        )
        assert summary["estimated_cost"] == 0.3

        assert await manager.apply_cost(
            "precise", {"estimated_cost": 0.00001}
        ) is True
        assert (await manager.get_task("precise")).estimated_cost == 0.3

        assert await manager.apply_cost(
            "precise", {"estimated_cost": 0.0001}
        ) is True
        failed = await manager.get_task("precise")
        assert failed.status == TaskStatus.FAILED
        assert failed.failure_reason == "budget_exceeded"
        assert "0.3001" in failed.error
        assert "0.3" in failed.error

    @pytest.mark.parametrize(
        "cost,field",
        [
            ({"estimated_cost": -0.1}, "estimated_cost"),
            ({"estimated_cost": math.nan}, "estimated_cost"),
            ({"estimated_cost": math.inf}, "estimated_cost"),
            ({"estimated_cost": True}, "estimated_cost"),
            ({"estimated_cost": "1"}, "estimated_cost"),
            ({"tokens_in": -1}, "tokens_in"),
            ({"tokens_out": math.nan}, "tokens_out"),
            ({"api_calls": 1.5}, "api_calls"),
        ],
    )
    async def test_invalid_cost_values_rejected(self, cost, field):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1}, task_id="invalid-cost", max_cost=1.0
        )
        with pytest.raises(InvalidTaskFieldError) as exc:
            await manager.apply_cost("invalid-cost", cost)
        assert exc.value.field == field
        task = await manager.get_task("invalid-cost")
        assert task.status == TaskStatus.PENDING
        assert task.estimated_cost == 0.0
        assert task.cost_tracking == {}

    async def test_terminal_scope_members_still_count(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        await manager.create_task(
            {"n": 1}, task_id="done",
            budget_scope_id="s", budget_scope_max_cost=1.0,
        )
        assert await manager.start_task("done", "n") is True
        assert await manager.complete_task("done", {"ok": True}) is True
        assert await manager.apply_cost("done", {"estimated_cost": 0.7}) is True
        assert (await manager.get_task("done")).status == TaskStatus.SUCCESS

        await manager.create_task(
            {"n": 2}, task_id="next",
            budget_scope_id="s", budget_scope_max_cost=1.0,
        )
        assert await manager.apply_cost("next", {"estimated_cost": 0.4}) is True
        task = await manager.get_task("next")
        assert task.status == TaskStatus.FAILED
        assert task.failure_reason == "budget_exceeded"
        # 终态任务追加成本不改写终态
        assert await manager.apply_cost("done", {"estimated_cost": 99}) is True
        assert (await manager.get_task("done")).status == TaskStatus.SUCCESS


class TestBudgetScopeSubmission:
    async def test_chain_budget_scope_and_aggregate_limit(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            ids = await pool.submit_chain_async(
                [{"data": {"step": 1}}, {"data": {"step": 2}}],
                chain_max_cost=1.0,
                chain_max_tokens=20,
            )
            first = await _get(pool, ids[0])
            second = await _get(pool, ids[1])
            assert first.budget_scope_id.startswith("chain:")
            assert first.budget_scope_id == second.budget_scope_id
            assert first.budget_scope_max_cost == pytest.approx(1.0)
            assert second.budget_scope_max_tokens == 20
            # 原有 per-step max_cost/max_tokens 语义保持不变
            assert first.max_cost is None and second.max_cost is None

            assert await pool.report_cost_async(ids[0], estimated_cost=0.6)
            assert (await _get(pool, ids[0])).status == TaskStatus.PENDING
            assert await pool.report_cost_async(ids[1], estimated_cost=0.5)
            failed = await _get(pool, ids[1])
            assert failed.status == TaskStatus.FAILED
            assert failed.failure_reason == "budget_exceeded"
            assert failed.error_info["code"] == TaskErrorCode.BUDGET_EXCEEDED
            assert "Budget scope" in failed.error
            assert (await _get(pool, ids[0])).status == TaskStatus.PENDING
        finally:
            pool.shutdown(graceful=False)

    async def test_chain_step_max_cost_and_chain_max_coexist(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            ids = await pool.submit_chain_async(
                [
                    {"data": {"step": 1}, "max_cost": 0.8},
                    {"data": {"step": 2}, "max_cost": 0.9},
                ],
                max_cost=1.0,
                max_tokens=30,
                chain_max_cost=0.75,
            )
            first = await _get(pool, ids[0])
            second = await _get(pool, ids[1])
            assert first.max_cost == pytest.approx(0.8)
            assert second.max_cost == pytest.approx(0.9)
            assert first.max_tokens == 30 and second.max_tokens == 30
            assert first.budget_scope_max_cost == pytest.approx(0.75)
            assert second.budget_scope_max_cost == pytest.approx(0.75)
        finally:
            pool.shutdown(graceful=False)

    async def test_chain_budget_validation_and_idempotent_scope_id(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            with pytest.raises(InvalidTaskFieldError) as exc:
                await pool.submit_chain_async(
                    [{"data": {"step": 1}}], chain_max_cost=-1
                )
            assert exc.value.field == "chain_max_cost"
            with pytest.raises(InvalidTaskFieldError) as exc:
                await pool.submit_chain_async(
                    [{"data": {"step": 1}}], chain_max_tokens=1.5
                )
            assert exc.value.field == "chain_max_tokens"

            steps = [{"data": {"step": 1}}, {"data": {"step": 2}}]
            first_ids = await pool.submit_chain_async(
                steps,
                idempotency_key="chain-key-1",
                chain_max_cost=1.0,
            )
            second_ids = await pool.submit_chain_async(
                steps,
                idempotency_key="chain-key-1",
                chain_max_cost=1.0,
            )
            assert first_ids == second_ids
            first = await _get(pool, first_ids[0])
            assert first.budget_scope_id.startswith("chain:")
            assert len(first.budget_scope_id) <= 128

            # 幂等记录清理后同 key 重新提交必须获得独立作用域
            import time as _time

            assert await pool.purge_idempotency_records_async(
                _time.time() + 1
            ) >= 1
            assert await pool.report_cost_async(
                first_ids[0], estimated_cost=0.7
            )
            new_ids = await pool.submit_chain_async(
                steps,
                idempotency_key="chain-key-1",
                chain_max_cost=1.0,
            )
            assert new_ids != first_ids
            new_first = await _get(pool, new_ids[0])
            assert new_first.budget_scope_id != first.budget_scope_id
            assert await pool.report_cost_async(
                new_ids[0], estimated_cost=0.4
            )
            assert (await _get(pool, new_ids[0])).status == TaskStatus.PENDING
        finally:
            pool.shutdown(graceful=False)

    async def test_concurrent_chain_idempotency_creates_single_chain(
            self, tmp_path
    ):
        async def noop(data):
            return data

        db_path = str(tmp_path / "chain-race.db")
        p1 = TaskPool(
            executor=noop,
            config=TaskPoolConfig.sqlite(db_path, node_id="n1"),
        )
        p2 = TaskPool(
            executor=noop,
            config=TaskPoolConfig.sqlite(db_path, node_id="n2"),
        )
        p1.start()
        p1.pause()
        p2.start()
        p2.pause()
        try:
            steps = [
                {"data": {"step": 1}},
                {"data": {"step": 2}},
                {"data": {"step": 3}},
            ]
            first, second = await asyncio.gather(
                p1.submit_chain_async(
                    steps,
                    idempotency_key="chain-race",
                    chain_max_cost=1.0,
                ),
                p2.submit_chain_async(
                    steps,
                    idempotency_key="chain-race",
                    chain_max_cost=1.0,
                ),
            )
            assert first == second
            assert len(first) == 3
            children = await p1._task_repo.list_by_parent(first[0], limit=100)
            assert len(children) == 1
            with pytest.raises(IdempotencyConflictError):
                await p2.submit_chain_async(
                    steps,
                    idempotency_key="chain-race",
                    chain_max_cost=2.0,
                )
        finally:
            p1.shutdown(graceful=False)
            p2.shutdown(graceful=False)

    async def test_parent_budget_anchor_and_child_inheritance(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            parent_id = await pool.submit_async({"role": "parent"}, max_cost=1.0)
            parent = await _get(pool, parent_id)
            assert parent.budget_scope_id == ""

            child_id = await pool.submit_async(
                {"role": "child"}, parent_task_id=parent_id
            )
            parent = await _get(pool, parent_id)
            child = await _get(pool, child_id)
            assert parent.budget_scope_id == parent_id
            assert parent.budget_scope_max_cost == pytest.approx(1.0)
            assert child.budget_scope_id == parent_id
            assert child.budget_scope_max_cost == pytest.approx(1.0)
            assert child.max_cost is None

            assert await pool.report_cost_async(child_id, estimated_cost=0.7)
            assert (await _get(pool, child_id)).status == TaskStatus.PENDING
            # 父任务成为锚点后自身上报也按作用域汇总判定
            assert await pool.report_cost_async(parent_id, estimated_cost=0.4)
            failed_parent = await _get(pool, parent_id)
            assert failed_parent.status == TaskStatus.FAILED
            assert failed_parent.failure_reason == "budget_exceeded"
            assert "Budget scope" in failed_parent.error
            assert (await _get(pool, child_id)).status == TaskStatus.PENDING
        finally:
            pool.shutdown(graceful=False)

    async def test_parent_without_budget_does_not_scope_child(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            parent_id = await pool.submit_async({"role": "parent"})
            child_id = await pool.submit_async(
                {"role": "child"}, parent_task_id=parent_id
            )
            parent = await _get(pool, parent_id)
            child = await _get(pool, child_id)
            assert parent.budget_scope_id == ""
            assert child.budget_scope_id == ""
        finally:
            pool.shutdown(graceful=False)

    async def test_parent_tokens_scope_and_chain_without_chain_budget(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            ids = await pool.submit_chain_async(
                [{"data": {"step": 1}}, {"data": {"step": 2}}],
                max_tokens=10,
            )
            first = await _get(pool, ids[0])
            second = await _get(pool, ids[1])
            assert first.budget_scope_id == first.task_id
            assert first.budget_scope_max_tokens == 10
            assert second.budget_scope_id == first.task_id
            assert second.budget_scope_max_tokens == 10

            assert await pool.report_cost_async(ids[0], tokens_in=6)
            assert await pool.report_cost_async(ids[1], tokens_out=5)
            second = await _get(pool, ids[1])
            assert second.status == TaskStatus.FAILED
            assert second.failure_reason == "budget_exceeded"
        finally:
            pool.shutdown(graceful=False)

    async def test_create_pending_task_inherits_parent_scope(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            parent_id = await pool.submit_async({"p": 1}, max_cost=2.0)
            child_id = await pool.create_pending_task_async(
                {"c": 1}, parent_task_id=parent_id
            )
            parent = await _get(pool, parent_id)
            child = await _get(pool, child_id)
            assert parent.budget_scope_id == parent_id
            assert child.budget_scope_id == parent_id
            assert child.budget_scope_max_cost == pytest.approx(2.0)
        finally:
            pool.shutdown(graceful=False)

    async def test_session_budgets_attach_scope_and_enforce_aggregate(self):
        config = TaskPoolConfig(
            session_budgets={"s1": {"max_cost": 1.0, "max_tokens": 15}}
        )
        pool = TaskPool(executor=_noop, config=config)
        pool.start()
        pool.pause()
        try:
            t1 = await pool.submit_async({"n": 1}, session_id="s1")
            t2 = await pool.submit_async({"n": 2}, session_id="s1")
            other = await pool.submit_async({"n": 3}, session_id="s2")
            plain = await pool.submit_async({"n": 4})
            for task_id in (t1, t2):
                task = await _get(pool, task_id)
                assert task.budget_scope_id == "session:s1"
                assert task.budget_scope_max_cost == pytest.approx(1.0)
                assert task.budget_scope_max_tokens == 15
            assert (await _get(pool, other)).budget_scope_id == ""
            assert (await _get(pool, plain)).budget_scope_id == ""

            assert await pool.report_cost_async(t1, estimated_cost=0.7)
            assert await pool.report_cost_async(t2, estimated_cost=0.4)
            failed = await _get(pool, t2)
            assert failed.status == TaskStatus.FAILED
            assert failed.failure_reason == "budget_exceeded"
            assert "session:s1" in failed.error

            explanation = pool.explain_task(t2)
            assert explanation["budget_scope"] == {
                "id": "session:s1",
                "max_cost": pytest.approx(1.0),
                "max_tokens": 15,
            }
        finally:
            pool.shutdown(graceful=False)

    async def test_long_session_id_scope_fits_field_limit(self):
        session_id = "s" * 128
        config = TaskPoolConfig(
            session_budgets={session_id: {"max_cost": 1.0}}
        )
        pool = TaskPool(executor=_noop, config=config)
        pool.start()
        pool.pause()
        try:
            first = await pool.submit_async({"n": 1}, session_id=session_id)
            second = await pool.submit_async({"n": 2}, session_id=session_id)
            task1 = await _get(pool, first)
            task2 = await _get(pool, second)
            assert task1.budget_scope_id.startswith("session:")
            assert len(task1.budget_scope_id) <= 128
            assert task1.budget_scope_id == task2.budget_scope_id
            assert await pool.report_cost_async(
                first, estimated_cost=0.6
            ) is True
            assert await pool.report_cost_async(
                second, estimated_cost=0.5
            ) is True
            assert (await _get(pool, second)).status == TaskStatus.FAILED
        finally:
            pool.shutdown(graceful=False)

    async def test_session_budget_applies_to_many_chain_and_batch(self):
        config = TaskPoolConfig(session_budgets={"s1": {"max_cost": 2.0}})
        pool = TaskPool(executor=_noop, config=config)
        pool.start()
        pool.pause()
        try:
            many = await pool.submit_many_async(
                [{"n": 1}, {"n": 2}], session_id="s1"
            )
            chain = await pool.submit_chain_async(
                [{"data": {"step": 1}}, {"data": {"step": 2}}],
                session_id="s1",
            )
            batch = await pool.submit_batch_async(
                [{"n": 3}, {"n": 4}], session_id="s1"
            )
            for task_id in [*many, *chain, *batch]:
                task = await _get(pool, task_id)
                assert task.budget_scope_id == "session:s1"
                assert task.budget_scope_max_cost == pytest.approx(2.0)

            # 显式链级预算优先于会话预算
            explicit_chain = await pool.submit_chain_async(
                [{"data": {"step": 1}}, {"data": {"step": 2}}],
                session_id="s1",
                chain_max_cost=0.5,
            )
            for task_id in explicit_chain:
                task = await _get(pool, task_id)
                assert task.budget_scope_id.startswith("chain:")
                assert task.budget_scope_max_cost == pytest.approx(0.5)
        finally:
            pool.shutdown(graceful=False)

    async def test_scheduler_forwards_session_config_and_chain_budget(self):
        config = SchedulerConfig(session_budgets={"s1": {"max_cost": 1.0}})
        scheduler = TaskScheduler(executor=_noop, config=config)
        scheduler.start()
        scheduler._pool.pause()
        try:
            delayed = await scheduler.submit_delayed_async(
                {"n": 1}, 3600, session_id="s1"
            )
            chain = await scheduler.submit_chain_async(
                [{"data": {"step": 1}}, {"data": {"step": 2}}],
                chain_max_cost=0.5,
            )
            delayed_task = await _get(scheduler._pool, delayed)
            assert delayed_task.budget_scope_id == "session:s1"
            assert delayed_task.budget_scope_max_cost == pytest.approx(1.0)
            for task_id in chain:
                task = await _get(scheduler._pool, task_id)
                assert task.budget_scope_id.startswith("chain:")
                assert task.budget_scope_max_cost == pytest.approx(0.5)
        finally:
            scheduler.shutdown(graceful=False)

    async def test_engine_session_budget_attaches_scope(self):
        engine = TaskEngine(
            EngineConfig(
                executor_func=_noop,
                session_budgets={"s1": {"max_cost": 1.0}},
            )
        )
        await engine.start()
        try:
            task_id = await engine.submit({"n": 1}, session_id="s1")
            task = await engine._lifecycle_manager.get_task(
                task_id, refresh=True
            )
            assert task.budget_scope_id == "session:s1"
            assert task.budget_scope_max_cost == pytest.approx(1.0)
        finally:
            await engine.stop()

    async def test_explain_omits_scope_when_absent(self):
        pool = TaskPool(executor=_noop, config=TaskPoolConfig())
        pool.start()
        pool.pause()
        try:
            plain = await pool.submit_async({"n": 1}, max_cost=1.0)
            assert "budget_scope" not in pool.explain_task(plain)
        finally:
            pool.shutdown(graceful=False)


class TestBudgetScopeConcurrency:
    """同一作用域并发上报成本时不得因「先落库再汇总」而集体误杀。"""

    async def _assert_three_of_four_succeed(self, manager, task_ids):
        await asyncio.gather(*(
            manager.apply_cost(task_id, {"tokens_in": 30})
            for task_id in task_ids
        ))
        tasks = [
            await manager.get_task(task_id, refresh=True)
            for task_id in task_ids
        ]
        failed = [task for task in tasks if task.status == TaskStatus.FAILED]
        succeeded = [task for task in tasks if task.status != TaskStatus.FAILED]
        assert len(failed) == 1, [task.status.value for task in tasks]
        assert failed[0].failure_reason == "budget_exceeded"
        assert len(succeeded) == 3

    async def test_memory_concurrent_costs_do_not_overkill(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        scope_id = f"mem-{uuid.uuid4().hex[:8]}"
        task_ids = [f"{scope_id}-{i}" for i in range(4)]
        for task_id in task_ids:
            await manager.create_task(
                {"n": task_id}, task_id=task_id,
                budget_scope_id=scope_id,
                budget_scope_max_tokens=100,
            )
        await self._assert_three_of_four_succeed(manager, task_ids)
        summary = await manager._task_repo.budget_scope_cost_summary(scope_id)
        assert summary["tokens_in"] == 120

    async def test_sqlite_concurrent_costs_do_not_overkill(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "scope-concurrent.db"))
        manager = TaskLifecycleManager(repo)
        scope_id = f"sqlite-{uuid.uuid4().hex[:8]}"
        task_ids = [f"{scope_id}-{i}" for i in range(4)]
        try:
            for task_id in task_ids:
                await manager.create_task(
                    {"n": task_id}, task_id=task_id,
                    budget_scope_id=scope_id,
                    budget_scope_max_tokens=100,
                )
            await self._assert_three_of_four_succeed(manager, task_ids)
            summary = await repo.budget_scope_cost_summary(scope_id)
            assert summary["tokens_in"] == 120
        finally:
            await repo.close()

    async def test_redis_concurrent_costs_do_not_overkill(self):
        from neotask.storage.redis import RedisTaskRepository

        repo = RedisTaskRepository(TEST_REDIS_URL)
        manager = TaskLifecycleManager(repo)
        scope_id = f"redis-{uuid.uuid4().hex[:8]}"
        task_ids = [f"{scope_id}-{i}" for i in range(4)]
        try:
            try:
                await repo.ensure_ready()
            except Exception:
                pytest.skip("Redis not available")
            for task_id in task_ids:
                await manager.create_task(
                    {"n": task_id}, task_id=task_id,
                    budget_scope_id=scope_id,
                    budget_scope_max_tokens=100,
                )
            await self._assert_three_of_four_succeed(manager, task_ids)
            summary = await repo.budget_scope_cost_summary(scope_id)
            assert summary["tokens_in"] == 120
        finally:
            try:
                await repo.delete_batch(task_ids)
            except Exception:
                pass
            await repo.close()

    async def test_redis_cross_instance_concurrent_costs_do_not_overkill(self):
        from neotask.storage.redis import RedisTaskRepository

        repo_a = RedisTaskRepository(TEST_REDIS_URL)
        repo_b = RedisTaskRepository(TEST_REDIS_URL)
        manager_a = TaskLifecycleManager(repo_a)
        manager_b = TaskLifecycleManager(repo_b)
        scope_id = f"dual-{uuid.uuid4().hex[:8]}"
        task_ids = [f"{scope_id}-{i}" for i in range(3)]
        try:
            try:
                await repo_a.ensure_ready()
                await repo_b.ensure_ready()
            except Exception:
                pytest.skip("Redis not available")
            for task_id in task_ids:
                await manager_a.create_task(
                    {"n": task_id}, task_id=task_id,
                    budget_scope_id=scope_id,
                    budget_scope_max_cost=0.25,
                )
            await asyncio.gather(
                manager_a.apply_cost(task_ids[0], {"estimated_cost": 0.1}),
                manager_b.apply_cost(task_ids[1], {"estimated_cost": 0.1}),
                manager_a.apply_cost(task_ids[2], {"estimated_cost": 0.1}),
            )
            tasks = [
                await manager_a.get_task(task_id, refresh=True)
                for task_id in task_ids
            ]
            failed = [task for task in tasks if task.status == TaskStatus.FAILED]
            succeeded = [
                task for task in tasks if task.status != TaskStatus.FAILED
            ]
            assert len(failed) == 1, [task.status.value for task in tasks]
            assert failed[0].failure_reason == "budget_exceeded"
            assert len(succeeded) == 2
        finally:
            try:
                await repo_a.delete_batch(task_ids)
            except Exception:
                pass
            await repo_a.close()
            await repo_b.close()
