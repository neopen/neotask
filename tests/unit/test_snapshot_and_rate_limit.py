"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See License File For Details.

@FileName: test_snapshot_and_rate_limit.py
@Description: v1.10 snapshot 展示契约与 rate_limit_key group 别名
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import pytest

from neotask import (
    GroupLimit,
    InvalidTaskFieldError,
    TaskPool,
    TaskPoolConfig,
)


async def _handler(data):
    return {"ok": True}


def _config() -> TaskPoolConfig:
    config = TaskPoolConfig.memory()
    config.group_limits = {"user:1": GroupLimit(max_concurrency=1, rate=10, per_seconds=60)}
    return config


def test_snapshot_is_stable_display_contract():
    with TaskPool(_handler, _config()) as pool:
        snapshot = pool.snapshot()
        second = pool.snapshot()

    assert snapshot["schema_version"] == 1
    assert snapshot["node_id"]
    assert snapshot["storage"] == "memory"
    assert set(snapshot["workers"]) == {"active", "total", "utilization"}
    assert snapshot["workers"]["total"] == second["workers"]["total"]
    assert "tasks" not in snapshot
    assert "data" not in snapshot
    assert isinstance(snapshot["queue_by_priority"], dict)


def test_rate_limit_key_alias_and_conflict():
    with TaskPool(_handler, _config()) as pool:
        task_id = pool.submit({}, rate_limit_key="user:1")
        assert pool.get_task(task_id)["task_group"] == "user:1"

        many = pool.submit_many([{"index": 1}], rate_limit_key="user:1")
        assert pool.get_task(many[0])["task_group"] == "user:1"

        with pytest.raises(InvalidTaskFieldError):
            pool.submit({}, group="other", rate_limit_key="user:1")

        with pytest.raises(InvalidTaskFieldError):
            pool.submit({}, rate_limit_key="  ")
