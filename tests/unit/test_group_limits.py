"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_group_limits.py
@Description: 分组限流单元测试 — 配置校验、准入门控与任务字段序列化
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

import asyncio

import pytest

from neotask import GroupLimit, TaskPoolConfig, UnknownGroupError
from neotask.core.engine import EngineConfig
from neotask.models.config import (
    SchedulerConfig,
    coerce_group_limit,
    coerce_group_limits,
)
from neotask.models.task import Task
from neotask.worker.group_gate import GroupGate


class TestGroupLimitConfig:
    def test_burst_defaults_to_rate(self):
        limit = GroupLimit(rate=5, per_seconds=2)

        assert limit.burst == 5
        assert limit.enabled is True

    def test_empty_limit_is_disabled(self):
        assert GroupLimit().enabled is False

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"max_concurrency": 0},
            {"rate": 0},
            {"rate": 1, "per_seconds": 0},
            {"rate": 1, "burst": 0},
        ],
    )
    def test_invalid_limits_are_rejected(self, kwargs):
        with pytest.raises(ValueError):
            GroupLimit(**kwargs)

    def test_coerce_mapping_and_instance(self):
        limit = GroupLimit(max_concurrency=2)
        assert coerce_group_limit(limit) is limit
        assert coerce_group_limit({"max_concurrency": 3}) == GroupLimit(max_concurrency=3)

    def test_coerce_rejects_invalid_input(self):
        with pytest.raises(TypeError):
            coerce_group_limit(3)
        with pytest.raises(TypeError):
            coerce_group_limit({"unknown": 1})
        with pytest.raises(ValueError):
            coerce_group_limits({"": GroupLimit(max_concurrency=1)})

    @pytest.mark.parametrize(
        "config_factory",
        [
            TaskPoolConfig,
            SchedulerConfig,
            EngineConfig,
        ],
    )
    def test_configs_coerce_group_limits(self, config_factory):
        config = config_factory(group_limits={"llm": {"max_concurrency": 2}})

        assert isinstance(config.group_limits["llm"], GroupLimit)
        assert config.group_limits["llm"].max_concurrency == 2

    def test_default_limit_is_coerced(self):
        config = TaskPoolConfig(group_limit_default={"max_concurrency": 1})

        assert isinstance(config.group_limit_default, GroupLimit)
        assert config.group_limit_default.max_concurrency == 1

    def test_defer_interval_must_be_positive(self):
        with pytest.raises(ValueError):
            TaskPoolConfig(rate_limit_defer_interval=0)

    def test_unknown_group_error_exposes_group(self):
        error = UnknownGroupError("missing")

        assert isinstance(error, ValueError)
        assert error.group == "missing"
        assert "missing" in str(error)


class TestGroupGate:
    def test_groups_without_limits_bypass_gate(self):
        gate = GroupGate()

        assert gate.has_limit("llm") is False
        assert gate.try_acquire("llm") is True
        assert gate.group_running() == {}

    def test_disabled_limit_bypasses_gate(self):
        gate = GroupGate({"llm": GroupLimit()})

        assert gate.has_limit("llm") is False
        assert gate.try_acquire("llm") is True

    def test_concurrency_cap_and_release(self):
        gate = GroupGate({"llm": GroupLimit(max_concurrency=2)})

        assert gate.try_acquire("llm") is True
        assert gate.try_acquire("llm") is True
        assert gate.try_acquire("llm") is False
        assert gate.group_running() == {"llm": 2}

        gate.release("llm")

        assert gate.group_running() == {"llm": 1}
        assert gate.try_acquire("llm") is True

    def test_release_without_permit_is_clamped(self):
        gate = GroupGate({"llm": GroupLimit(max_concurrency=1)})
        gate.release("llm")

        assert gate.group_running() == {}

    def test_rate_bucket_refills_over_time(self):
        gate = GroupGate({"llm": GroupLimit(rate=2, per_seconds=1)})
        base = gate._states["llm"].last_refill

        assert gate.try_acquire("llm", now=base) is True
        assert gate.try_acquire("llm", now=base) is True
        assert gate.try_acquire("llm", now=base) is False

        # 0.5s 补充 1 个令牌，且受 burst=2 上限约束
        assert gate.try_acquire("llm", now=base + 0.5) is True
        assert gate.try_acquire("llm", now=base + 0.5) is False
        assert gate.try_acquire("llm", now=base + 2.0) is True

    def test_default_limit_applies_to_unregistered_groups(self):
        gate = GroupGate({}, default=GroupLimit(max_concurrency=1))

        assert gate.has_limit("anything") is True
        assert gate.try_acquire("anything") is True
        assert gate.try_acquire("anything") is False
        gate.release("anything")
        assert gate.try_acquire("anything") is True

    def test_deferral_counters(self):
        gate = GroupGate({"llm": GroupLimit(max_concurrency=1)})
        gate.record_deferral("llm")
        gate.record_deferral("llm")

        assert gate.group_deferrals() == {"llm": 2}
        assert gate.total_deferrals() == 2
        assert gate.snapshot()["llm"]["deferrals"] == 2

    async def test_blocking_acquire_waits_for_release(self):
        gate = GroupGate({"llm": GroupLimit(max_concurrency=1)})
        assert gate.try_acquire("llm") is True

        waiter = asyncio.create_task(gate.acquire("llm"))
        while gate._states["llm"].event is None:
            await asyncio.sleep(0)
        assert waiter.done() is False

        gate.release("llm")
        await asyncio.wait_for(waiter, timeout=1)

        assert gate.group_running() == {"llm": 1}
        gate.release("llm")
        assert gate.group_running() == {}


class TestTaskGroupField:
    def test_group_roundtrips_through_dict(self):
        task = Task(task_id="g-1", data={"x": 1}, group="llm")

        payload = task.to_dict()
        restored = Task.from_dict(payload)

        assert payload["task_group"] == "llm"
        assert restored.group == "llm"

    def test_missing_group_is_none(self):
        task = Task(task_id="g-2", data={})

        assert task.to_dict()["task_group"] == ""
        assert Task.from_dict(task.to_dict()).group is None
