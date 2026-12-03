"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: webui.py
@Description: neotask webui 命令 — 启动单节点操作台
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 19:03
"""

import argparse
import sys
import time
from typing import Optional, Sequence

from neotask.models.config import SchedulerConfig


def _build_config(args: argparse.Namespace) -> SchedulerConfig:
    """按存储参数构造调度器配置。"""
    if args.storage == "sqlite":
        return SchedulerConfig.sqlite(args.sqlite_path or "/data/neotask.db")
    if args.storage == "redis":
        return SchedulerConfig.redis(args.redis_url)
    return SchedulerConfig.memory()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask webui",
        description="启动单节点任务操作台（查看任务并执行 signal / cancel / retry）",
    )
    parser.add_argument(
        "--executor",
        required=True,
        metavar="MODULE:FUNC",
        help="任务执行器，如 my_tasks:handle 或 ./tasks.py:handle",
    )
    parser.add_argument("--host", default="127.0.0.1", help="监听地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=8080, help="监听端口（默认 8080）")
    parser.add_argument(
        "--storage",
        choices=("memory", "sqlite", "redis"),
        default="memory",
        help="存储后端（默认 memory）",
    )
    parser.add_argument("--sqlite-path", default=None, help="--storage sqlite 时的数据库路径")
    parser.add_argument("--redis-url", default=None, help="--storage redis 时的连接 URL")
    parser.add_argument("--token", default=None, help="写操作访问令牌（可选）")
    parser.add_argument("--metrics", action="store_true", help="同时暴露 Prometheus 文本端点")
    parser.add_argument("--metrics-path", default="/metrics", help="Prometheus 端点路径（默认 /metrics）")
    parser.add_argument("-o", "--open", action="store_true", help="启动后自动打开浏览器")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """启动调度器与操作台，直到收到 Ctrl+C。"""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.storage == "redis" and not args.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")

    try:
        from neotask import TaskScheduler
        from neotask.benchmark import load_executor
        from neotask.web.server import WebUIServer
    except ImportError as exc:
        print(f'操作台依赖缺失，请先安装：pip install "neotask[ui]"\n({exc})', file=sys.stderr)
        return 1

    try:
        executor = load_executor(args.executor)
    except (ValueError, ImportError) as exc:
        print(f"加载执行器失败: {exc}", file=sys.stderr)
        return 2

    scheduler = TaskScheduler(executor, config=_build_config(args))
    scheduler.start()
    ui = WebUIServer(
        scheduler,
        host=args.host,
        port=args.port,
        auto_open=args.open,
        token=args.token,
        enable_metrics=args.metrics,
        metrics_path=args.metrics_path,
    )
    exit_code = 0
    try:
        ui.start()
        print(f"NeoTask 操作台已启动：http://{args.host}:{args.port}  （Ctrl+C 停止）")
        try:
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            print("\n正在停止操作台…")
    except RuntimeError as exc:
        print(f"操作台启动失败: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        try:
            ui.stop()
        finally:
            scheduler.shutdown()
    return exit_code
