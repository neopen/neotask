"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_submit_chain.py
@Description: v1.11 submit_chain：顺序依赖、父结果注入、整链幂等与失败传播
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

import asyncio
import time

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.common.exceptions import InvalidPriorityError, InvalidTaskFieldError
from neotask.models.task import TaskStatus


async def _wait_terminal(pool, task_id, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        task = await pool._lifecycle.get_task(task_id, refresh=True)
        if task is not None and task.status.is_terminal():
            return task
        await asyncio.sleep(0.01)
    raise AssertionError(f"task {task_id} did not finish in {timeout}s")


class TestSubmitChain:
    async def test_injects_parent_result(self):
        order = []
        payloads = {}
        markers = {}

        async def handler(data):
            step = data["step"]
            order.append(step)
            payloads[step] = data.get("__parent_result__", "<missing>")
            markers[step] = "__inject_parent_result__" in data
            return {"step": step, "value": step.upper()}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            task_ids = pool.submit_chain(
                [
                    {"data": {"step": "a"}},
                    {"data": {"step": "b"}},
                    {"data": {"step": "c"}},
                ],
                inject_parent_result=True,
            )
            assert len(task_ids) == 3
            for task_id in task_ids:
                await _wait_terminal(pool, task_id)

        assert order == ["a", "b", "c"]
        assert payloads["a"] == "<missing>"
        assert payloads["b"] == {"step": "a", "value": "A"}
        assert payloads["c"] == {"step": "b", "value": "B"}
        assert markers == {"a": False, "b": False, "c": False}

    async def test_no_injection_by_default(self):
        payloads = {}

        async def handler(data):
            payloads[data["step"]] = data.get("__parent_result__", "<missing>")
            return {"step": data["step"]}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            task_ids = pool.submit_chain(
                [{"data": {"step": "a"}}, {"data": {"step": "b"}}]
            )
            for task_id in task_ids:
                await _wait_terminal(pool, task_id)

        assert payloads == {"a": "<missing>", "b": "<missing>"}

    async def test_chain_idempotency_returns_same_ids(self):
        runs = []

        async def handler(data):
            runs.append(data["step"])
            return {"step": data["step"]}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            steps = [
                {"data": {"step": "a"}},
                {"data": {"step": "b"}},
            ]
            first = pool.submit_chain(steps, idempotency_key="chain-key")
            for task_id in first:
                await _wait_terminal(pool, task_id)
            runs_after_first = len(runs)

            second = pool.submit_chain(steps, idempotency_key="chain-key")
            for task_id in second:
                await _wait_terminal(pool, task_id)

        assert first == second
        assert len(runs) == runs_after_first == 2

    async def test_chain_starts_after_external_parent(self):
        order = []

        async def handler(data):
            order.append(data["step"])
            return {"step": data["step"]}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            parent_id = pool.submit({"step": "parent"})
            chain = pool.submit_chain(
                [{"data": {"step": "a"}}, {"data": {"step": "b"}}],
                parent_task_id=parent_id,
                inject_parent_result=True,
            )
            await _wait_terminal(pool, chain[-1])

        assert order == ["parent", "a", "b"]

    async def test_failed_step_only_affects_followers(self):
        async def handler(data):
            if data["step"] == "b":
                raise RuntimeError("b failed")
            return {"step": data["step"]}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            task_ids = pool.submit_chain(
                [
                    {"data": {"step": "a"}, "max_retries": 0},
                    {"data": {"step": "b"}, "max_retries": 0},
                    {"data": {"step": "c"}, "max_retries": 0},
                ]
            )
            first = await _wait_terminal(pool, task_ids[0])
            second = await _wait_terminal(pool, task_ids[1])
            third = await _wait_terminal(pool, task_ids[2])

        assert first.status == TaskStatus.SUCCESS
        assert second.status == TaskStatus.FAILED
        assert third.status == TaskStatus.FAILED
        assert third.error_info["code"] == "PARENT_FAILED"

    async def test_invalid_result_fails_child(self):
        async def handler(data):
            if data["step"] == "a":
                return {"bad": {1, 2}}
            return {"step": data["step"]}

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            task_ids = pool.submit_chain(
                [{"data": {"step": "a"}}, {"data": {"step": "b"}}],
                inject_parent_result=True,
            )
            child = await _wait_terminal(pool, task_ids[1])

        assert child.status == TaskStatus.FAILED
        assert child.error_info["code"] == "PARENT_RESULT_INVALID"

    async def test_sqlite_chain_persists_injection(self, tmp_path):
        payloads = {}

        async def handler(data):
            payloads[data["step"]] = data.get("__parent_result__")
            return {"step": data["step"]}

        with TaskPool(
            executor=handler,
            config=TaskPoolConfig.sqlite(str(tmp_path / "chain.db")),
        ) as pool:
            task_ids = pool.submit_chain(
                [{"data": {"step": "a"}}, {"data": {"step": "b"}}],
                inject_parent_result=True,
            )
            for task_id in task_ids:
                await _wait_terminal(pool, task_id)

        assert payloads["a"] is None
        assert payloads["b"] == {"step": "a"}

    async def test_invalid_steps_rejected(self):
        async def handler(data):
            return data

        with TaskPool(
            executor=handler, config=TaskPoolConfig.memory()
        ) as pool:
            assert pool.submit_chain([]) == []
            with pytest.raises(InvalidTaskFieldError):
                pool.submit_chain([{"priority": 1}])
            with pytest.raises(InvalidTaskFieldError):
                pool.submit_chain([{"data": {"a": 1}, "unknown": True}])

    @pytest.mark.parametrize(
        "second_step",
        [
            {"data": {"a": 2}, "priority": 99},
            {"data": {"a": 2}, "max_retries": "x"},
            {"data": {"a": 2}, "retry_delay": -1},
            {"data": {"a": 2}, "metadata": 123},
            {"data": {"a": 2}, "tags": [1]},
            {"data": {"a": 2}, "max_cost": -1},
            {"data": {"a": 2}, "max_tokens": -1},
            {"data": {"a": 2}, "ttl": 0},
        ],
    )
    async def test_later_step_invalid_field_rejects_whole_chain(self, second_step):
        """后续步骤字段非法时，整条链不得有任何任务被创建。"""
        async def handler(data):
            return data

        with TaskPool(executor=handler, config=TaskPoolConfig.memory()) as pool:
            with pytest.raises((InvalidTaskFieldError, InvalidPriorityError)):
                pool.submit_chain([{"data": {"a": 1}}, second_step])
            assert pool.get_stats()["total"] == 0