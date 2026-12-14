"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: worker.py
@Description: neotask worker 命令 — 单机多进程受管启动与状态查看
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask worker",
        description="单机多进程受管启动器（workers > 1 仅支持 Redis）",
    )
    parser.add_argument(
        "--executor",
        required=True,
        metavar="MODULE:FUNC",
        help="任务执行器，如 my_tasks:handle",
    )
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument(
        "--storage",
        choices=("redis", "sqlite", "memory"),
        default="redis",
    )
    parser.add_argument("--sqlite-path", default=None)
    parser.add_argument("--redis-url", default=None)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--shutdown-timeout", type=float, default=30.0)
    parser.add_argument("--metrics-interval", type=float, default=5.0)
    parser.add_argument("--state-file", default=None, help="聚合指标状态文件")
    return parser


def _build_status_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask worker status",
        description="读取多进程聚合指标状态文件",
    )
    parser.add_argument("--state-file", required=True)
    parser.add_argument("--json", action="store_true")
    return parser


def _status(argv: Sequence[str]) -> int:
    parser = _build_status_parser()
    args = parser.parse_args(argv)
    path = Path(args.state_file)
    if not path.exists():
        print(f"状态文件不存在：{path}", file=sys.stderr)
        return _EXIT_FAILED
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"读取状态文件失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    processes = payload.get("processes") or []
    aggregate = payload.get("aggregate") or {}
    print(f"updated_at: {payload.get('updated_at')}")
    print(f"{'IDX':>3}  {'ROLE':<8}  {'PID':>8}  {'ALIVE':<5}  {'RESTARTS':>8}")
    for process in processes:
        print(
            f"{process.get('index', 0):>3}  {process.get('role', '')!s:<8}  "
            f"{process.get('pid')!s:>8}  {process.get('alive')!s:<5}  "
            f"{process.get('restarts', 0):>8}"
        )
    print("---")
    for key in (
        "node_id",
        "pending",
        "running",
        "waiting",
        "completed",
        "failed",
        "active_workers",
        "worker_concurrency",
        "queue_depth_by_priority",
        "storage_healthy",
    ):
        if key in aggregate:
            print(f"{key}: {aggregate[key]}")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if args and args[0] == "status":
        return _status(args[1:])

    parser = _build_parser()
    parsed = parser.parse_args(args)
    if parsed.shutdown_timeout <= 0:
        parser.error("--shutdown-timeout 必须 > 0")
    if parsed.metrics_interval < 0:
        parser.error("--metrics-interval 不能为负")
    if parsed.concurrency < 1:
        parser.error("--concurrency 必须 >= 1")
    if parsed.workers > 1 and parsed.storage != "redis":
        parser.error("--workers > 1 仅支持 --storage redis")
    if parsed.storage == "redis" and not parsed.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")
    if parsed.storage == "sqlite" and not parsed.sqlite_path:
        parser.error("--storage sqlite 需要同时提供 --sqlite-path")

    try:
        from neotask.benchmark import load_executor
        from neotask.worker.process_supervisor import ProcessSupervisor

        load_executor(parsed.executor)
        supervisor = ProcessSupervisor(
            executor=parsed.executor,
            workers=parsed.workers,
            storage=parsed.storage,
            sqlite_path=parsed.sqlite_path,
            redis_url=parsed.redis_url,
            concurrency=parsed.concurrency,
            shutdown_timeout=parsed.shutdown_timeout,
            metrics_interval=parsed.metrics_interval,
            state_file=parsed.state_file,
        )
        return supervisor.run()
    except (ValueError, ImportError) as exc:
        print(f"启动失败：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"启动失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
