"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: analytics.py
@Description: neotask analytics 命令 — 只读本地质量报表（消费持久化事件聚合）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import argparse
import asyncio
import json
import sys
from typing import Any, Dict, Optional, Sequence

from neotask.common.exceptions import EventCursorExpiredError
from neotask.cli.commands._storage_guard import require_existing_sqlite
from neotask.contrib.analytics import DEFAULT_MIN_SAMPLES, build_quality_report
from neotask.models.config import EventStoreConfig, StorageConfig

_EXIT_USAGE = 2
_EXIT_CURSOR_EXPIRED = 3
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask analytics",
        description="只读本地质量报表（消费持久化事件，不启动任务池）",
    )
    parser.add_argument(
        "--storage",
        choices=("sqlite", "redis"),
        default="sqlite",
        help="事件存储后端（默认 sqlite）",
    )
    parser.add_argument("--sqlite-path", default=None, help="--storage sqlite 时的数据库路径")
    parser.add_argument("--redis-url", default=None, help="--storage redis 时的连接 URL")
    parser.add_argument(
        "--min-samples",
        type=int,
        default=DEFAULT_MIN_SAMPLES,
        help=f"冷启动样本量下限（终态任务数，默认 {DEFAULT_MIN_SAMPLES}）",
    )
    parser.add_argument(
        "--after",
        type=int,
        default=None,
        help="只统计序号大于 N 的事件；默认从最旧保留事件开始",
    )
    parser.add_argument("--json", action="store_true", help="输出 JSON，便于脚本消费")
    return parser


def _build_storage_config(
        args: argparse.Namespace, parser: argparse.ArgumentParser
) -> StorageConfig:
    if args.storage == "sqlite":
        if not args.sqlite_path:
            parser.error("--storage sqlite 需要同时提供 --sqlite-path")
        return StorageConfig.sqlite(args.sqlite_path)
    if not args.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")
    return StorageConfig.redis(args.redis_url)


async def _read_report(args: argparse.Namespace, config: StorageConfig) -> Dict[str, Any]:
    from neotask.storage.factory import StorageFactory

    repository = StorageFactory.create_event_repository(
        config, EventStoreConfig(enabled=True)
    )
    if repository is None:
        raise RuntimeError("事件存储未启用")
    try:
        await repository.ensure_ready()
        return await build_quality_report(
            repository,
            min_samples=args.min_samples,
            after_sequence=args.after,
        )
    finally:
        close = getattr(repository, "close", None)
        if close is not None:
            await close()


def _format_rate(value: Optional[float]) -> str:
    return "-" if value is None else f"{value:.1%}"


def _format_metrics(metrics: Dict[str, Any]) -> str:
    currency = metrics["currency"] or "-"
    return (
        f"tasks={metrics['task_count']} "
        f"completed={metrics['completed_count']} "
        f"failed={metrics['failed_count']} "
        f"cancelled={metrics['cancelled_count']} "
        f"sample={metrics['sample_size']} "
        f"success={_format_rate(metrics['success_rate'])} "
        f"retry={_format_rate(metrics['retry_rate'])} "
        f"tokens_in={metrics['tokens_in']} "
        f"tokens_out={metrics['tokens_out']} "
        f"api_calls={metrics['api_calls']} "
        f"cost={metrics['estimated_cost']:.4f} {currency} "
        f"cold_start={'yes' if metrics['cold_start'] else 'no'}"
    )


def _print_dimension(title: str, groups: Dict[str, Dict[str, Any]]) -> None:
    print(f"{title}:")
    if not groups:
        print("  (none)")
        return
    for key in sorted(groups):
        label = key if key else "(unset)"
        print(f"  {label}: {_format_metrics(groups[key])}")


def _print_text(report: Dict[str, Any]) -> None:
    window = report["window"]
    print("NeoTask quality report")
    print(
        "window: "
        f"after_sequence={window['after_sequence']} "
        f"oldest_sequence={window['oldest_sequence']} "
        f"latest_sequence={window['latest_sequence']} "
        f"events_scanned={window['events_scanned']} "
        f"partial={'yes' if window['partial'] else 'no'}"
    )
    print(f"min_samples: {report['min_samples']}")
    print()
    print(f"overall: {_format_metrics(report['overall'])}")
    print()
    _print_dimension("by_task_type", report["by_task_type"])
    print()
    _print_dimension("by_session", report["by_session"])
    print()
    _print_dimension("by_group", report["by_group"])


def _validate_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    if args.min_samples < 1:
        parser.error("--min-samples 必须 >= 1")
    if args.after is not None and args.after < 0:
        parser.error("--after 不能为负数")


def main(argv: Optional[Sequence[str]] = None) -> int:
    """生成并打印只读质量报表，返回进程退出码。"""
    parser = _build_parser()
    args = parser.parse_args(argv)
    _validate_args(args, parser)
    config = _build_storage_config(args, parser)

    try:
        require_existing_sqlite(config)
        report = asyncio.run(_read_report(args, config))
    except ImportError as exc:
        print(f"质量报表依赖缺失：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except EventCursorExpiredError as exc:
        print(f"事件游标已过期：{exc}", file=sys.stderr)
        return _EXIT_CURSOR_EXPIRED
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"质量报表生成失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    if args.json:
        print(json.dumps(report, ensure_ascii=False, default=str))
    else:
        _print_text(report)
    return 0
