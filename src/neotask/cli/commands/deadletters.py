"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: deadletters.py
@Description: neotask deadletters 命令 — 事件/任务死信巡检、重放与清理
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import argparse
import asyncio
import json
import sys
from datetime import datetime
from typing import Any, Dict, Optional, Sequence

from neotask.cli.commands._storage_guard import require_existing_sqlite
from neotask.models.config import EventStoreConfig, StorageConfig

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _add_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--storage",
        choices=("sqlite", "redis"),
        default="sqlite",
        help="死信所在存储后端（默认 sqlite）",
    )
    parser.add_argument("--sqlite-path", default=None, help="--storage sqlite 时的数据库路径")
    parser.add_argument("--redis-url", default=None, help="--storage redis 时的连接 URL")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask deadletters",
        description="巡检、重放或清理事件/任务死信（不启动任务池）",
    )
    sub = parser.add_subparsers(dest="action", required=True)
    common = argparse.ArgumentParser(add_help=False)
    _add_storage_args(common)

    list_parser = sub.add_parser("list", parents=[common], help="列出死信")
    list_parser.add_argument("--kind", choices=("event", "task"), default="event")
    list_parser.add_argument("--consumer", default=None, help="只看某个事件消费者")
    list_parser.add_argument("--reason", default=None, help="按任务死信原因过滤")
    list_parser.add_argument("--limit", type=int, default=50)
    list_parser.add_argument("--offset", type=int, default=0)
    list_parser.add_argument("--json", action="store_true")

    count_parser = sub.add_parser("count", parents=[common], help="统计死信数量")
    count_parser.add_argument("--kind", choices=("event", "task"), default="event")
    count_parser.add_argument("--consumer", default=None)
    count_parser.add_argument("--json", action="store_true")

    status_parser = sub.add_parser("status", parents=[common], help="查看水位、滞后与死信状态")
    status_parser.add_argument("--kind", choices=("event", "task"), default="event")
    status_parser.add_argument("--consumer", default=None, help="计算该消费者的 lag")
    status_parser.add_argument("--json", action="store_true")

    replay_parser = sub.add_parser(
        "replay", parents=[common], help="重放单条事件死信（任务死信不支持）"
    )
    replay_parser.add_argument("--event-id", required=True)
    replay_parser.add_argument("--consumer", default=None)
    replay_parser.add_argument("--json", action="store_true")

    purge_parser = sub.add_parser("purge", parents=[common], help="清理死信")
    purge_parser.add_argument("--kind", choices=("event", "task"), default="event")
    purge_parser.add_argument("--consumer", default=None)
    purge_parser.add_argument("--yes", action="store_true", help="确认执行删除")
    purge_parser.add_argument("--json", action="store_true")

    return parser


def _storage_config(args: argparse.Namespace, parser: argparse.ArgumentParser) -> StorageConfig:
    if args.storage == "sqlite":
        if not args.sqlite_path:
            parser.error("--storage sqlite 需要同时提供 --sqlite-path")
        return StorageConfig.sqlite(args.sqlite_path)
    if not args.redis_url:
        parser.error("--storage redis 需要同时提供 --redis-url")
    return StorageConfig.redis(args.redis_url)


def _event_repository(config: StorageConfig):
    from neotask.storage.factory import StorageFactory

    return StorageFactory.create_event_repository(config, EventStoreConfig(enabled=True))


def _task_dlq(config: StorageConfig):
    from neotask.queue.dead_letter import DeadLetterQueue

    if config.type.value != "redis" or not config.redis_url:
        raise ValueError("任务死信仅支持 --storage redis")
    return DeadLetterQueue(config.redis_url)


async def _event_count(repository: Any, consumer: Optional[str]) -> int:
    return await repository.count_dead_letters(consumer)


async def _event_status(repository: Any, consumer: Optional[str]) -> Dict[str, Any]:
    latest = await repository.latest_sequence()
    oldest = await repository.oldest_sequence()
    dead_letters = await repository.count_dead_letters(consumer)
    payload: Dict[str, Any] = {
        "kind": "event",
        "latest_sequence": latest,
        "oldest_sequence": oldest,
        "dead_letters": dead_letters,
    }
    if consumer:
        offset = await repository.get_offset(consumer)
        payload.update(
            {
                "consumer": consumer,
                "consumer_offset": offset,
                "lag": max(0, latest - offset),
            }
        )
    return payload


async def _event_list(
    repository: Any,
    consumer: Optional[str],
    limit: int,
    offset: int,
) -> list:
    letters = await repository.list_dead_letters(consumer, limit, offset)
    return [
        {
            "consumer": letter.consumer,
            "event_id": letter.event_id,
            "sequence": letter.sequence,
            "attempts": letter.attempts,
            "reason": letter.reason,
            "created_at": letter.created_at,
            "event": letter.record.to_dict(),
        }
        for letter in letters
    ]


def _format_time(timestamp: Any) -> str:
    try:
        return datetime.fromtimestamp(float(timestamp)).astimezone().isoformat(timespec="seconds")
    except (TypeError, ValueError, OSError):
        return "--"


async def _run(args: argparse.Namespace, parser: argparse.ArgumentParser) -> Dict[str, Any]:
    config = _storage_config(args, parser)
    if getattr(args, "kind", "event") != "task":
        require_existing_sqlite(config)
    if getattr(args, "kind", "event") == "task":
        dlq = _task_dlq(config)
        try:
            if args.action == "count":
                return {"kind": "task", "count": await dlq.count()}
            if args.action == "status":
                stats = dlq.get_stats()
                return {
                    "kind": "task",
                    "count": await dlq.count(),
                    "max_size": stats.get("max_size"),
                    "ttl_seconds": stats.get("ttl_seconds"),
                }
            if args.action == "list":
                from neotask.queue.dead_letter import DeadLetterReason

                reason = None
                if args.reason:
                    try:
                        reason = DeadLetterReason(args.reason)
                    except ValueError as exc:
                        raise ValueError(f"未知任务死信原因: {args.reason}") from exc
                entries = await dlq.list(args.limit, args.offset, reason)
                return {
                    "kind": "task",
                    "entries": [
                        {
                            "task_id": entry.task_id,
                            "reason": entry.reason.value,
                            "failure_count": entry.failure_count,
                            "last_error": entry.last_error,
                            "created_at": entry.created_at,
                            "metadata": entry.metadata,
                        }
                        for entry in entries
                    ],
                }
            raise ValueError(
                "任务死信只支持 list/count/status/purge；重放请使用运行中任务池的 retry 或重新提交"
            )
        finally:
            await dlq.close()

    repository = _event_repository(config)
    if repository is None:
        raise RuntimeError("事件存储未启用")
    try:
        await repository.ensure_ready()
        if args.action == "count":
            return {
                "kind": "event",
                "count": await _event_count(repository, args.consumer),
            }
        if args.action == "status":
            return await _event_status(repository, args.consumer)
        if args.action == "list":
            return {
                "kind": "event",
                "entries": await _event_list(repository, args.consumer, args.limit, args.offset),
            }
        if args.action == "replay":
            replayed = await repository.replay_dead_letter(args.event_id, args.consumer)
            return {
                "kind": "event",
                "event_id": args.event_id,
                "consumer": args.consumer,
                "replayed": replayed,
            }
        if args.action == "purge":
            removed = await repository.purge_dead_letters(args.consumer)
            return {"kind": "event", "removed": removed}
    finally:
        close = getattr(repository, "close", None)
        if close is not None:
            await close()
    raise ValueError(f"未知操作: {args.action}")


def _print_text(action: str, payload: Dict[str, Any]) -> None:
    kind = payload.get("kind")
    if action == "count":
        print(f"{kind} dead letters: {payload['count']}")
        return
    if action == "status":
        for key, value in payload.items():
            if key != "kind":
                print(f"{key}: {value}")
        return
    if action == "replay":
        state = "replayed" if payload.get("replayed") else "not_found"
        print(f"event {payload['event_id']}: {state}")
        return
    if action == "purge":
        print(f"removed: {payload['removed']}")
        return
    entries = payload.get("entries") or []
    if not entries:
        print("（无死信）")
        return
    if kind == "event":
        print(f"{'TIME':<25}  {'CONSUMER':<16}  {'EVENT_ID':<12}  {'SEQ':>8}  {'TRIES':>5}  REASON")
        for item in entries:
            print(
                f"{_format_time(item['created_at']):<25}  "
                f"{str(item['consumer'])[:16]:<16}  "
                f"{str(item['event_id'])[:12]:<12}  "
                f"{item['sequence']:>8}  {item['attempts']:>5}  {item['reason']}"
            )
    else:
        print(f"{'TIME':<25}  {'TASK_ID':<20}  {'TRIES':>5}  {'REASON':<14}  ERROR")
        for item in entries:
            print(
                f"{_format_time(item['created_at']):<25}  "
                f"{str(item['task_id'])[:20]:<20}  "
                f"{item['failure_count']:>5}  "
                f"{item['reason']:<14}  {str(item['last_error'])[:60]}"
            )


def main(argv: Optional[Sequence[str]] = None) -> int:
    """执行死信运维命令，返回进程退出码。"""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if getattr(args, "limit", 1) < 1 or getattr(args, "offset", 0) < 0:
        parser.error("--limit 必须 >= 1，--offset 必须 >= 0")
    if args.action == "purge" and not args.yes:
        parser.error("purge 会删除死信，请显式传入 --yes")
    if args.action == "replay" and getattr(args, "kind", "event") == "task":
        parser.error("任务死信不支持 replay；请使用任务池 retry 或重新提交")
    if args.action == "replay" and args.storage == "sqlite" and not args.sqlite_path:
        parser.error("--storage sqlite 需要同时提供 --sqlite-path")

    try:
        payload = asyncio.run(_run(args, parser))
    except ImportError as exc:
        print(f"死信运维依赖缺失：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"死信运维失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    if getattr(args, "json", False):
        print(json.dumps(payload, ensure_ascii=False, default=str))
    else:
        _print_text(args.action, payload)
    if args.action == "replay" and not payload.get("replayed"):
        return _EXIT_FAILED
    return 0
