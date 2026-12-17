"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_purge_completed.py
@Description: v1.10 终态清理：状态过滤、before 时间与 SQLite compact
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.cli.commands import storage as storage_cli
from neotask.models.task import Task, TaskStatus
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


def _terminal_task(
    task_id: str,
    status: TaskStatus,
    completed_at: datetime,
) -> Task:
    return Task(
        task_id=task_id,
        data={},
        status=status,
        created_at=completed_at - timedelta(minutes=1),
        completed_at=completed_at,
    )


@pytest.mark.parametrize("backend", ["memory", "sqlite"])
@pytest.mark.asyncio
async def test_delete_terminal_before_filters_status_and_time(backend, tmp_path):
    if backend == "memory":
        repo = MemoryTaskRepository()
    else:
        repo = SQLiteTaskRepository(str(tmp_path / "tasks.db"))
    now = datetime.now(timezone.utc)
    old_success = _terminal_task("old-success", TaskStatus.SUCCESS, now - timedelta(hours=2))
    old_failed = _terminal_task("old-failed", TaskStatus.FAILED, now - timedelta(hours=2))
    new_success = _terminal_task("new-success", TaskStatus.SUCCESS, now - timedelta(minutes=1))
    try:
        await repo.save(old_success)
        await repo.save(old_failed)
        await repo.save(new_success)
        deleted = await repo.delete_terminal_before(
            (now - timedelta(hours=1)).timestamp(),
            statuses=(TaskStatus.SUCCESS,),
        )
        assert deleted == ["old-success"]
        assert await repo.get("old-success") is None
        assert await repo.get("old-failed") is not None
        assert await repo.get("new-success") is not None
    finally:
        await repo.close()


@pytest.mark.parametrize("backend", ["memory", "sqlite", "redis"])
def test_taskpool_purge_completed_before_and_status(backend, tmp_path):
    async def handler(data):
        if data.get("fail"):
            raise RuntimeError("boom")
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
    config.max_retries = 0

    with TaskPool(handler, config) as pool:
        success_id = pool.submit({})
        failed_id = pool.submit({"fail": True})
        pool.wait_all([success_id, failed_id], timeout=10)

        removed = pool.purge_completed(
            before=datetime.now(timezone.utc),
            statuses=("success",),
        )
        assert removed >= 1
        assert pool.get_task(success_id) is None
        assert pool.get_task(failed_id) is not None

        with pytest.raises(ValueError):
            pool.purge_completed(statuses=("pending",))


def test_sqlite_compact_cli_keeps_data(tmp_path, capsys):
    path = tmp_path / "tasks.db"
    import asyncio

    async def seed():
        repo = SQLiteTaskRepository(str(path))
        try:
            await repo.save(_terminal_task("t1", TaskStatus.SUCCESS, datetime.now(timezone.utc)))
        finally:
            await repo.close()

    asyncio.run(seed())
    assert (
        storage_cli.main(
            [
                "compact",
                "--sqlite-path",
                str(path),
                "--vacuum",
                "--json",
            ]
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["integrity"] == "ok"
    assert payload["vacuum"] is True
    assert payload["after_bytes"] > 0
