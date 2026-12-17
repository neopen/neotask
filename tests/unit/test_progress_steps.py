"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_progress_steps.py
@Description: v1.10 进度子步骤：Task 字段、Reporter 契约与三后端落库
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import os

import pytest

from neotask import TaskPool, TaskPoolConfig, report_progress
from neotask.common.exceptions import InvalidTaskFieldError
from neotask.core.progress import ProgressReporter
from neotask.models.task import Task


def _task() -> Task:
    return Task(task_id="task-1", data={})


def test_task_progress_fields_roundtrip_and_reset():
    task = _task()
    task.update_progress(0.5, "inference", step=2, total_steps=3)
    assert task.progress_step == 2
    assert task.progress_total_steps == 3

    restored = Task.from_dict(task.to_dict())
    assert restored.progress_step == 2
    assert restored.progress_total_steps == 3

    restored.reset_for_retry()
    assert restored.progress_step is None
    assert restored.progress_total_steps is None


@pytest.mark.asyncio
async def test_progress_reporter_supports_steps_and_legacy_callbacks():
    calls = []

    async def with_steps(progress, message, step, total_steps):
        calls.append(("steps", progress, message, step, total_steps))

    reporter = ProgressReporter(with_steps)
    await reporter.report(0.5, "inference", step=2, total_steps=3)
    assert calls == [("steps", 0.5, "inference", 2, 3)]

    legacy_calls = []

    async def legacy(progress, message):
        legacy_calls.append((progress, message))

    legacy_reporter = ProgressReporter(legacy)
    await legacy_reporter.report(0.6, "legacy", step=2, total_steps=3)
    assert legacy_calls == [(0.6, "legacy")]


@pytest.mark.asyncio
async def test_progress_reporter_rejects_invalid_steps():
    async def callback(progress, message, step, total_steps):
        return None

    reporter = ProgressReporter(callback)
    with pytest.raises(InvalidTaskFieldError):
        await reporter.report(0.5, "x", step=2)
    with pytest.raises(InvalidTaskFieldError):
        await reporter.report(0.5, "x", step=0, total_steps=3)
    with pytest.raises(InvalidTaskFieldError):
        await reporter.report(0.5, "x", step=4, total_steps=3)


@pytest.mark.parametrize("backend", ["memory", "sqlite", "redis"])
def test_taskpool_progress_steps_persist(backend, tmp_path):
    async def handler(data):
        await report_progress(0.5, "inference", step=2, total_steps=3)
        return {"ok": True}

    if backend == "memory":
        config = TaskPoolConfig.memory()
    elif backend == "sqlite":
        config = TaskPoolConfig.sqlite(str(tmp_path / "tasks.db"))
    else:
        redis_url = os.environ.get("REDIS_URL")
        if not redis_url:
            pytest.skip("REDIS_URL not set")
        import redis

        probe = redis.Redis.from_url(redis_url, socket_connect_timeout=1)
        try:
            probe.ping()
        except Exception:
            pytest.skip("Redis not available")
        finally:
            probe.close()
        config = TaskPoolConfig.redis(redis_url)
    config.worker_concurrency = 1

    with TaskPool(handler, config) as pool:
        progress_events = []

        async def on_progress(event):
            progress_events.append(dict(event.data))

        pool.on_progress(on_progress)
        task_id = pool.submit({})
        assert pool.wait_for_result(task_id, timeout=10) == {"ok": True}
        task = pool.get_task(task_id)

    assert task["progress_step"] == 2
    assert task["progress_total_steps"] == 3
    assert any(
        event.get("step") == 2 and event.get("total_steps") == 3 for event in progress_events
    )
