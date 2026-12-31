"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: diagnose.py
@Description: neotask diagnose 命令 — 离线诊断信息包（脱敏 JSON）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

from neotask.cli.commands._storage_guard import require_existing_sqlite
from neotask.models.config import StorageConfig
from neotask.models.task import TaskStatus

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask diagnose",
        description="导出脱敏诊断信息包（离线读取存储，不启动任务池）",
    )
    parser.add_argument(
        "--storage",
        choices=("sqlite", "redis"),
        default="sqlite",
        help="存储后端（默认 sqlite）",
    )
    parser.add_argument("--sqlite-path", default=None)
    parser.add_argument("--redis-url", default=None)
    parser.add_argument("--limit", type=int, default=10, help="近期错误条数（默认 10）")
    parser.add_argument("--output", default="-", help="输出文件；默认 - 输出到 stdout")
    return parser


def _storage_config(args: argparse.Namespace, parser: argparse.ArgumentParser) -> StorageConfig:
    if args.storage == "sqlite":
        if not args.sqlite_path:
            parser.error("--storage sqlite 需要同时提供 --sqlite-path")
        return StorageConfig.sqlite(args.sqlite_path)
    if not args.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")
    return StorageConfig.redis(args.redis_url)


async def _build_bundle(config: StorageConfig, recent_error_limit: int) -> Dict[str, Any]:
    from neotask.monitor.diagnostics import (
        build_diagnostics,
        redact_url,
        summarize_task_error,
    )
    from neotask.storage.factory import StorageFactory

    task_repo, queue_repo = StorageFactory.create(config)
    counts: Dict[str, int] = {}
    depth: Dict[Any, int] = {}
    recent: list = []
    storage_status = "healthy"
    storage_error: Optional[str] = None
    size = 0
    try:
        task_ready = getattr(task_repo, "ensure_ready", None)
        if task_ready is not None:
            await task_ready()
        queue_ready = getattr(queue_repo, "ensure_ready", None)
        if queue_ready is not None:
            await queue_ready()
        for status in TaskStatus:
            counts[status.value] = await task_repo.count_by_status(status)
        depth = await queue_repo.count_by_priority()
        size = await queue_repo.size()
        limit = max(0, int(recent_error_limit))
        if limit:
            tasks = await task_repo.list_by_status(TaskStatus.FAILED, limit=max(limit * 4, limit))
            tasks.sort(
                key=lambda task: task.completed_at or task.created_at,
                reverse=True,
            )
            recent = [summarize_task_error(task) for task in tasks[:limit]]
    except Exception as exc:
        storage_status = "unavailable"
        storage_error = str(exc)
    finally:
        for repo in (task_repo, queue_repo):
            close = getattr(repo, "close", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    pass

    storage_type = config.type
    backend = storage_type.value if hasattr(storage_type, "value") else str(storage_type)
    health: Dict[str, Any] = {
        "storage": {"status": storage_status},
        "runtime_metrics": {
            "available": False,
            "reason": "no running pool (offline diagnose)",
        },
    }
    if storage_error:
        health["storage"]["error"] = storage_error
    return build_diagnostics(
        node_id="offline",
        config={
            "storage_backend": backend,
            "sqlite_path": config.sqlite_path,
            "redis_url": redact_url(config.redis_url),
        },
        metrics={
            "task_counts": counts,
            "queue_size": size,
            "queue_depth_by_priority": depth,
        },
        health=health,
        recent_errors=recent,
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit 不能为负数")
    config = _storage_config(args, parser)

    try:
        require_existing_sqlite(config)
        bundle = asyncio.run(_build_bundle(config, args.limit))
    except ImportError as exc:
        print(f"诊断依赖缺失：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"诊断失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    text = json.dumps(bundle, ensure_ascii=False, indent=2, default=str)
    if args.output == "-":
        print(text)
        return 0
    try:
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    except OSError as exc:
        print(f"写入诊断文件失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    print(f"诊断信息已写入：{args.output}")
    return 0
