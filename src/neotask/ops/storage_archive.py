"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_archive.py
@Description: v1.9 存储逻辑归档：任务/队列/checkpoint/周期任务的备份、恢复与迁移
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

from neotask.models.config import StorageConfig
from neotask.models.task import Task, TaskStatus
from neotask.storage.factory import StorageFactory
from neotask.storage.periodic import create_periodic_store

FORMAT_VERSION = 1
SUPPORTED_BACKENDS = ("sqlite", "redis")


def build_storage_config(
    backend: str,
    *,
    sqlite_path: Optional[str] = None,
    redis_url: Optional[str] = None,
) -> StorageConfig:
    if backend == "sqlite":
        if not sqlite_path:
            raise ValueError("sqlite 后端需要 --sqlite-path")
        return StorageConfig.sqlite(sqlite_path)
    if backend == "redis":
        if not redis_url:
            raise ValueError("redis 后端需要 --redis-url")
        return StorageConfig.redis(redis_url)
    raise ValueError(f"不支持的存储后端: {backend}")


def _periodic_store(config: StorageConfig):
    return create_periodic_store(
        config.type,
        sqlite_path=config.sqlite_path or "neotask.db",
        redis_url=config.redis_url,
    )


async def snapshot_storage(
    config: StorageConfig,
    *,
    batch_size: int = 500,
    include_checkpoints: bool = True,
    include_periodic: bool = True,
) -> Dict[str, Any]:
    """读取一个逻辑快照；事件存储与幂等记录不在本归档范围。"""
    if config.type.value not in SUPPORTED_BACKENDS:
        raise ValueError("归档仅支持 sqlite / redis")

    task_repo, queue_repo = StorageFactory.create(config)
    checkpoint_repo = StorageFactory.create_checkpoint_repo(config) if include_checkpoints else None
    periodic_store = _periodic_store(config) if include_periodic else None
    try:
        for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
            ready = getattr(repo, "ensure_ready", None)
            if ready is not None:
                await ready()

        tasks: List[Task] = []
        for status in TaskStatus:
            offset = 0
            while True:
                page = await task_repo.list_by_status(status, limit=batch_size, offset=offset)
                tasks.extend(page)
                if len(page) < batch_size:
                    break
                offset += len(page)

        queue_entries = await queue_repo.snapshot()
        checkpoints = []
        if checkpoint_repo is not None:
            for task in tasks:
                if not getattr(task, "checkpoint_version", 0):
                    continue
                record = await checkpoint_repo.load_latest(task.task_id)
                if record is not None:
                    checkpoints.append(
                        {
                            "task_id": record.task_id,
                            "version": record.version,
                            "state": record.state,
                        }
                    )

        periodic_tasks: List[Dict[str, Any]] = []
        periodic_executions: List[Dict[str, Any]] = []
        if periodic_store is not None:
            periodic_tasks = await periodic_store.load_all_tasks()
            for payload in periodic_tasks:
                task_id = payload.get("task_id")
                if not task_id:
                    continue
                for execution in await periodic_store.load_executions(task_id, limit=1000):
                    periodic_executions.append(execution)

        budget_scope_retired = await task_repo.export_budget_scope_retired()
        return {
            "format_version": FORMAT_VERSION,
            "tool_version": _version(),
            "source_backend": config.type.value,
            "created_at": datetime.now().astimezone().isoformat(),
            "counts": {
                "tasks": len(tasks),
                "queue": len(queue_entries),
                "checkpoints": len(checkpoints),
                "periodic_tasks": len(periodic_tasks),
                "periodic_executions": len(periodic_executions),
                "budget_scope_retired": len(budget_scope_retired),
            },
            "excluded": ["event_store", "idempotency"],
            "budget_scope_retired": budget_scope_retired,
            "tasks": [task.to_dict() for task in tasks],
            "queue": [
                {
                    "task_id": task_id,
                    "priority": priority,
                    "remaining_delay": delay,
                }
                for task_id, priority, delay in queue_entries
            ],
            "checkpoints": checkpoints,
            "periodic_tasks": periodic_tasks,
            "periodic_executions": periodic_executions,
        }
    finally:
        for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
            close = getattr(repo, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    pass


async def restore_archive(
    config: StorageConfig,
    archive: Dict[str, Any],
    *,
    apply: bool = False,
    requeue_running: bool = True,
) -> Dict[str, Any]:
    """把逻辑快照写回目标存储；``apply=False`` 只做预检。"""
    if config.type.value not in SUPPORTED_BACKENDS:
        raise ValueError("归档恢复仅支持 sqlite / redis")
    if not isinstance(archive, dict):
        raise ValueError("归档内容必须是 JSON 对象")
    if int(archive.get("format_version", 0)) != FORMAT_VERSION:
        raise ValueError(f"不支持的归档 format_version: {archive.get('format_version')}")

    tasks = [Task.from_dict(item) for item in archive.get("tasks", [])]
    queue_entries = list(archive.get("queue", []))
    checkpoints = archive.get("checkpoints", [])
    periodic_tasks = archive.get("periodic_tasks", [])
    periodic_executions = archive.get("periodic_executions", [])
    retired_entries = archive.get("budget_scope_retired") or {}
    if not isinstance(retired_entries, Mapping):
        raise ValueError("budget_scope_retired must be a mapping")
    for scope_id, summary in retired_entries.items():
        if not isinstance(scope_id, str) or not scope_id:
            raise ValueError("budget_scope_retired scope ids must be non-empty strings")
        if not isinstance(summary, Mapping):
            raise ValueError(
                f"budget_scope_retired[{scope_id!r}] must be a mapping"
            )
    requeued_running = 0
    if requeue_running:
        queued_ids = {entry["task_id"] for entry in queue_entries}
        for task in tasks:
            if task.status != TaskStatus.RUNNING:
                continue
            task.status = TaskStatus.PENDING
            task.started_at = None
            task.node_id = ""
            requeued_running += 1
            if task.task_id not in queued_ids:
                queue_entries.append(
                    {
                        "task_id": task.task_id,
                        "priority": task.priority.value,
                        "remaining_delay": 0.0,
                    }
                )
                queued_ids.add(task.task_id)
    report = {
        "applied": bool(apply),
        "tasks": len(tasks),
        "queue": len(queue_entries),
        "checkpoints": len(checkpoints),
        "periodic_tasks": len(periodic_tasks),
        "periodic_executions": len(periodic_executions),
        "budget_scope_retired": len(retired_entries),
        "requeued_running": requeued_running,
        "saved_tasks": 0,
        "enqueued": 0,
        "saved_checkpoints": 0,
        "saved_periodic_tasks": 0,
        "saved_periodic_executions": 0,
        "saved_budget_scope_retired": 0,
    }
    if not apply:
        return report

    task_repo, queue_repo = StorageFactory.create(config)
    checkpoint_repo = StorageFactory.create_checkpoint_repo(config)
    periodic_store = _periodic_store(config)
    try:
        for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
            ready = getattr(repo, "ensure_ready", None)
            if ready is not None:
                await ready()

        saved_ids = set(await task_repo.save_batch(tasks)) if tasks else set()
        report["saved_tasks"] = len(saved_ids)
        if retired_entries:
            report["saved_budget_scope_retired"] = (
                await task_repo.import_budget_scope_retired(retired_entries)
            )

        pending_ids = {task.task_id for task in tasks if task.status == TaskStatus.PENDING}
        known_ids = {task.task_id for task in tasks} | saved_ids
        for entry in queue_entries:
            task_id = entry["task_id"]
            if task_id not in pending_ids:
                continue
            await queue_repo.push(
                task_id,
                int(entry.get("priority", 2)),
                delay=max(0.0, float(entry.get("remaining_delay", 0.0))),
            )
            report["enqueued"] += 1

        for item in checkpoints:
            if item["task_id"] not in known_ids:
                continue
            await checkpoint_repo.save(item["task_id"], int(item["version"]), item["state"])
            report["saved_checkpoints"] += 1

        for payload in periodic_tasks:
            task_id = payload.get("task_id")
            if not task_id:
                continue
            await periodic_store.save_task(task_id, payload)
            report["saved_periodic_tasks"] += 1
        for execution in periodic_executions:
            execution_id = execution.get("execution_id")
            if not execution_id:
                continue
            await periodic_store.save_execution(execution_id, execution)
            report["saved_periodic_executions"] += 1
        return report
    finally:
        for repo in (task_repo, queue_repo, checkpoint_repo, periodic_store):
            close = getattr(repo, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    pass


def write_archive(path: str, archive: Dict[str, Any]) -> None:
    target = Path(path)
    target.write_text(
        json.dumps(archive, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )


def read_archive(path: str) -> Dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def _version() -> str:
    from neotask import __version__

    return __version__
