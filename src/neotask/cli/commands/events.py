"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: events.py
@Description: neotask events 命令 — 只读查看持久化事件
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import argparse
import asyncio
import json
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

from neotask.common.exceptions import EventCursorExpiredError
from neotask.cli.commands._storage_guard import require_existing_sqlite
from neotask.models.config import EventStoreConfig, StorageConfig

#: 退出码：参数错误 / 依赖缺失 / 游标过期 / 读取失败
_EXIT_USAGE = 2
_EXIT_CURSOR_EXPIRED = 3
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask events",
        description="只读查看持久化事件（不启动任务池，直接读取事件存储）",
    )
    parser.add_argument(
        "--storage",
        choices=("sqlite", "redis"),
        default="sqlite",
        help="事件存储后端（默认 sqlite）",
    )
    parser.add_argument("--sqlite-path", default=None, help="--storage sqlite 时的数据库路径")
    parser.add_argument("--redis-url", default=None, help="--storage redis 时的连接 URL")
    parser.add_argument("--task-id", default=None, help="只看某个任务的事件")
    parser.add_argument("--after", type=int, default=0, help="只返回序号大于该值的事件")
    parser.add_argument("--limit", type=int, default=100, help="最多返回条数（默认 100）")
    parser.add_argument(
        "--event-type",
        action="append",
        dest="event_types",
        default=None,
        metavar="TYPE",
        help="按事件类型过滤，可重复传入",
    )
    parser.add_argument("--json", action="store_true", help="输出 JSON，便于脚本消费")
    return parser


def _build_storage_config(args: argparse.Namespace, parser: argparse.ArgumentParser) -> StorageConfig:
    if args.storage == "sqlite":
        if not args.sqlite_path:
            parser.error("--storage sqlite 需要同时提供 --sqlite-path")
        return StorageConfig.sqlite(args.sqlite_path)
    if not args.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")
    return StorageConfig.redis(args.redis_url)


def _format_row(record: Any) -> str:
    when = datetime.fromtimestamp(record.timestamp).astimezone().isoformat(timespec="seconds")
    data = json.dumps(record.data, ensure_ascii=False, default=str)
    return f"{record.sequence:>8}  {record.event_id:<12}  {when}  {record.task_id}  {record.event_type}  {data}"


def _print_text(records: List[Any], latest: Optional[int]) -> None:
    if latest is not None:
        print(f"latest_sequence: {latest}")
    if not records:
        print("（无事件）")
        return
    print(f"{'SEQ':>8}  {'EVENT_ID':<12}  {'TIME':<25}  {'TASK_ID':<20}  {'TYPE':<24}  DATA")
    for record in records:
        print(_format_row(record))


async def _read_events(args: argparse.Namespace, config: StorageConfig) -> Dict[str, Any]:
    from neotask.storage.factory import StorageFactory

    repository = StorageFactory.create_event_repository(
        config, EventStoreConfig(enabled=True)
    )
    if repository is None:
        raise RuntimeError("事件存储未启用")
    try:
        await repository.ensure_ready()
        if args.task_id:
            records = await repository.list_by_task(
                args.task_id, args.after, args.limit, args.event_types
            )
            latest = None
        else:
            records = await repository.list_after(
                args.after, args.limit, args.event_types
            )
            latest = await repository.latest_sequence()
        return {"records": records, "latest_sequence": latest}
    finally:
        close = getattr(repository, "close", None)
        if close is not None:
            await close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    """读取并打印持久化事件，返回进程退出码。"""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.after < 0:
        parser.error("--after 不能为负数")
    if args.limit < 1:
        parser.error("--limit 必须 >= 1")

    config = _build_storage_config(args, parser)

    try:
        require_existing_sqlite(config)
        result = asyncio.run(_read_events(args, config))
    except ImportError as exc:
        print(f'事件读取依赖缺失：{exc}', file=sys.stderr)
        return _EXIT_FAILED
    except EventCursorExpiredError as exc:
        print(f"事件游标已过期：{exc}", file=sys.stderr)
        return _EXIT_CURSOR_EXPIRED
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"事件读取失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    records = result["records"]
    if args.json:
        payload = {
            "events": [record.to_dict() for record in records],
            "count": len(records),
            "latest_sequence": result["latest_sequence"],
        }
        print(json.dumps(payload, ensure_ascii=False, default=str))
    else:
        _print_text(records, result["latest_sequence"])
    return 0
