"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_storage_archive.py
@Description: v1.9 存储逻辑归档：快照、恢复与迁移脚本
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import asyncio
import json
import sys
from pathlib import Path

from neotask.core.lifecycle import TaskLifecycleManager
from neotask.models.config import StorageConfig
from neotask.models.task import Task, TaskStatus
from neotask.storage.factory import StorageFactory
from neotask.storage.sqlite import SQLiteTaskRepository

SCRIPTS_DIR = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS_DIR))

import storage_archive  # noqa: E402
from storage_backup import main as backup_main  # noqa: E402
from storage_migrate import main as migrate_main  # noqa: E402
from storage_restore import main as restore_main  # noqa: E402


async def _seed(db_path: str) -> None:
    config = StorageConfig.sqlite(db_path)
    task_repo, queue_repo = StorageFactory.create(config)
    checkpoint_repo = StorageFactory.create_checkpoint_repo(config)
    periodic_store = storage_archive._periodic_store(config)
    try:
        pending = Task(
            task_id="pending-1",
            data={"job": "pending"},
            status=TaskStatus.PENDING,
            checkpoint_version=2,
        )
        delayed = Task(
            task_id="delayed-1",
            data={"job": "delayed"},
            status=TaskStatus.PENDING,
        )
        failed = Task(
            task_id="failed-1",
            data={"job": "failed"},
            status=TaskStatus.FAILED,
            error="boom",
        )
        running = Task(
            task_id="running-1",
            data={"job": "running"},
            status=TaskStatus.RUNNING,
        )
        await task_repo.save_batch([pending, delayed, failed, running])
        await queue_repo.push("pending-1", 1)
        await queue_repo.push("delayed-1", 3, delay=60)
        await checkpoint_repo.save("pending-1", 2, {"offset": 42})
        await periodic_store.save_task(
            "periodic-1",
            {"task_id": "periodic-1", "name": "demo", "priority": 2},
        )
        await periodic_store.save_execution(
            "exec-1",
            {"execution_id": "exec-1", "task_id": "periodic-1", "status": "success"},
        )
    finally:
        for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
            close = getattr(repo, "close", None)
            if close is not None:
                await close()


def test_snapshot_and_restore_sqlite_round_trip(tmp_path):
    source = str(tmp_path / "source.db")
    target = str(tmp_path / "target.db")
    asyncio.run(_seed(source))

    archive = asyncio.run(storage_archive.snapshot_storage(StorageConfig.sqlite(source)))
    assert archive["format_version"] == storage_archive.FORMAT_VERSION
    assert archive["counts"]["tasks"] == 4
    assert archive["counts"]["queue"] == 2
    assert archive["counts"]["checkpoints"] == 1
    assert archive["counts"]["periodic_tasks"] == 1
    assert archive["counts"]["periodic_executions"] == 1

    report = asyncio.run(
        storage_archive.restore_archive(StorageConfig.sqlite(target), archive, apply=True)
    )
    assert report["saved_tasks"] == 4
    assert report["requeued_running"] == 1
    assert report["enqueued"] == 3
    assert report["saved_checkpoints"] == 1

    async def verify():
        task_repo, queue_repo = StorageFactory.create(StorageConfig.sqlite(target))
        checkpoint_repo = StorageFactory.create_checkpoint_repo(StorageConfig.sqlite(target))
        periodic_store = storage_archive._periodic_store(StorageConfig.sqlite(target))
        try:
            assert await task_repo.count_by_status(TaskStatus.PENDING) == 3
            entries = {item[0]: item for item in await queue_repo.snapshot()}
            assert entries["running-1"][1] == 2
            assert entries["pending-1"][1] == 1
            assert entries["delayed-1"][1] == 3
            assert entries["delayed-1"][2] > 50
            checkpoint = await checkpoint_repo.load_latest("pending-1")
            assert checkpoint.version == 2
            assert checkpoint.state == {"offset": 42}
            assert (await periodic_store.load_task("periodic-1"))["name"] == "demo"
            executions = await periodic_store.load_executions("periodic-1")
            assert executions[0]["execution_id"] == "exec-1"
        finally:
            for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
                close = getattr(repo, "close", None)
                if close is not None:
                    await close()

    asyncio.run(verify())


def test_archive_preserves_retired_budget_scope_ledger(tmp_path):
    source = str(tmp_path / "source.db")
    target = str(tmp_path / "target.db")

    async def seed():
        repo = SQLiteTaskRepository(source)
        try:
            manager = TaskLifecycleManager(repo)
            await manager.create_task(
                {"n": 1},
                task_id="done",
                budget_scope_id="scope-archive",
                budget_scope_max_cost=1.0,
            )
            await manager.apply_cost("done", {"estimated_cost": 0.7})
            await repo.delete("done")
        finally:
            await repo.close()

    asyncio.run(seed())
    archive = asyncio.run(
        storage_archive.snapshot_storage(StorageConfig.sqlite(source))
    )
    assert archive["counts"]["budget_scope_retired"] == 1
    assert archive["budget_scope_retired"]["scope-archive"][
        "estimated_cost"
    ] == 0.7

    report = asyncio.run(
        storage_archive.restore_archive(
            StorageConfig.sqlite(target), archive, apply=True
        )
    )
    assert report["budget_scope_retired"] == 1
    assert report["saved_budget_scope_retired"] == 1

    async def verify():
        repo = SQLiteTaskRepository(target)
        try:
            summary = await repo.budget_scope_cost_summary("scope-archive")
            assert summary["task_count"] == 1
            assert summary["estimated_cost"] == 0.7
        finally:
            await repo.close()

    asyncio.run(verify())


def test_restore_dry_run_does_not_write(tmp_path):
    source = str(tmp_path / "source.db")
    target = str(tmp_path / "target.db")
    asyncio.run(_seed(source))
    archive = asyncio.run(storage_archive.snapshot_storage(StorageConfig.sqlite(source)))
    report = asyncio.run(
        storage_archive.restore_archive(StorageConfig.sqlite(target), archive, apply=False)
    )
    assert report["applied"] is False
    assert not Path(target).exists() or Path(target).stat().st_size == 0


def test_backup_restore_and_migrate_cli(tmp_path):
    source = str(tmp_path / "source.db")
    target = str(tmp_path / "target.db")
    archive_path = str(tmp_path / "archive.json")
    asyncio.run(_seed(source))

    assert (
        backup_main(
            [
                "--from",
                "sqlite",
                "--sqlite-path",
                source,
                "--output",
                archive_path,
            ]
        )
        == 0
    )
    payload = json.loads(Path(archive_path).read_text(encoding="utf-8"))
    assert payload["counts"]["tasks"] == 4

    assert (
        restore_main(
            [
                "--input",
                archive_path,
                "--to",
                "sqlite",
                "--sqlite-path",
                target,
                "--apply",
                "--json",
            ]
        )
        == 0
    )

    migrated = str(tmp_path / "migrated.db")
    assert (
        migrate_main(
            [
                "--from",
                "sqlite",
                "--from-sqlite-path",
                source,
                "--to",
                "sqlite",
                "--to-sqlite-path",
                migrated,
                "--apply",
                "--json",
            ]
        )
        == 0
    )

    archive = asyncio.run(storage_archive.snapshot_storage(StorageConfig.sqlite(migrated)))
    assert archive["counts"]["tasks"] == 4
    assert archive["counts"]["queue"] == 3
