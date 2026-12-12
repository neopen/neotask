"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_executor_options.py
@Description: v1.8 执行器透传选项（executor_options）测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/12
"""

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.common.exceptions import InvalidTaskFieldError
from neotask.executor import get_registry
from neotask.executor.base import TaskExecutor
from neotask.models.task import Task
from neotask.models.task_fields import normalize_executor_options


class _EchoOptionsExecutor(TaskExecutor):
    """自定义执行器：把收到的透明选项回显到结果里。"""

    def __init__(self, options=None):
        self.options = options

    async def execute(self, task_data):
        return task_data

    async def execute_with_progress(
        self, task_data, progress_callback=None, executor_options=None
    ):
        return {"received": executor_options, "constructor": self.options}


def _echo_factory(func, *, options=None, max_workers=None):
    return _EchoOptionsExecutor(options=options)


def test_normalize_executor_options_accepts_object_and_returns_copy():
    out = normalize_executor_options({"a": 1, "b": {"c": 2}})
    assert out == {"a": 1, "b": {"c": 2}}
    assert out is not None


def test_normalize_executor_options_empty_is_none():
    assert normalize_executor_options(None) is None
    assert normalize_executor_options({}) is None


def test_normalize_executor_options_rejects_non_mapping():
    with pytest.raises(InvalidTaskFieldError):
        normalize_executor_options(["a", "b"])


def test_normalize_executor_options_rejects_non_serializable():
    with pytest.raises(InvalidTaskFieldError):
        normalize_executor_options({"fn": lambda: None})


def test_task_roundtrip_executor_options():
    task = Task(task_id="T1", data={}, executor_options={"backend": "sandbox"})
    restored = Task.from_dict(task.to_dict())
    assert restored.executor_options == {"backend": "sandbox"}


def test_submit_persists_executor_options_memory():
    pool = TaskPool(config=TaskPoolConfig(storage_type="memory"))
    pool.start()
    try:
        task_id = pool.submit({"v": 1}, executor_options={"gpu": 0})
        task = pool.get_task(task_id)
        assert task["executor_options"] == {"gpu": 0}
    finally:
        pool.shutdown()


def test_custom_executor_receives_options_at_execution():
    get_registry().register("tests.echo", _echo_factory)
    pool = TaskPool(
        config=TaskPoolConfig(
            storage_type="memory",
            executor_type="tests.echo",
            executor_options={"constructor": "ctx"},
        )
    )
    pool.start()
    try:
        task_id = pool.submit({"v": 1}, executor_options={"gpu": 0})
        result = pool.wait_for_result(task_id, timeout=10)
        assert result == {
            "received": {"gpu": 0},
            "constructor": {"constructor": "ctx"},
        }
    finally:
        pool.shutdown()


async def test_sqlite_roundtrip_executor_options(tmp_path):
    """SQLite 走完整 INSERT/读取往返，验证 executor_options 列写入与还原。"""
    from neotask.storage.sqlite import SQLiteTaskRepository

    repo = SQLiteTaskRepository(str(tmp_path / "t.db"))
    await repo.ensure_ready()
    try:
        task = Task(task_id="T1", data={}, executor_options={"k": "v"})
        await repo.save(task)
        restored = await repo.get("T1")
        assert restored.executor_options == {"k": "v"}
    finally:
        await repo.close()