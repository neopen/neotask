"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_current_task.py
@Description: v1.10 current_task 执行上下文：async/thread 可见性与 reset
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import asyncio

from neotask import TaskPool, TaskPoolConfig, current_task


def test_current_task_async_context_and_reset():
    captured = []

    async def handler(data):
        context = current_task()
        captured.append(context)
        await asyncio.sleep(0.01)
        return {"task_id": context.task_id}

    with TaskPool(handler, TaskPoolConfig.memory()) as pool:
        task_id = pool.submit(
            {},
            parent_task_id="parent-1",
            task_type="qa",
            metadata={"user": "u1"},
        )
        result = pool.wait_for_result(task_id, timeout=10)

    assert result == {"task_id": task_id}
    assert len(captured) == 1
    context = captured[0]
    assert context.task_id == task_id
    assert context.parent_task_id == "parent-1"
    assert context.task_type == "qa"
    assert context.metadata == {"user": "u1"}
    assert context.retry_count == 0
    assert current_task() is None


def test_current_task_thread_executor_uses_copied_context():
    captured = []

    def handler(data):
        context = current_task()
        captured.append(context)
        return {"task_id": context.task_id, "metadata": context.metadata}

    config = TaskPoolConfig.memory()
    config.executor_type = "thread"
    config.worker_concurrency = 1

    with TaskPool(handler, config) as pool:
        first = pool.submit({}, metadata={"index": 1})
        second = pool.submit({}, metadata={"index": 2})
        pool.wait_all([first, second], timeout=10)

    assert {context.task_id for context in captured} == {first, second}
    assert {context.metadata["index"] for context in captured} == {1, 2}
    assert current_task() is None
