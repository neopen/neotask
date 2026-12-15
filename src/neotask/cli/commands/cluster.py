"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: cluster.py
@Description: neotask cluster status — 只读查看 Redis 节点心跳与进程摘要
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/14
"""

import argparse
import asyncio
import json
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from neotask.common.constants import REDIS_KEY_PREFIX
from neotask.utils import redis_compat

_EXIT_FAILED = 1

_NODE_KEY_PREFIX = f"{REDIS_KEY_PREFIX}node:"
_NODES_SET_KEY = f"{REDIS_KEY_PREFIX}nodes"

_ACTIVE_STATUSES = ("active", "draining")


def _as_float(value: Any) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _as_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _parse_summary(raw: Any) -> Optional[Dict[str, Any]]:
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _classify_node(
    node_id: str,
    data: Dict[str, Any],
    *,
    now: float,
    stale_after: float,
) -> Dict[str, Any]:
    """把节点 hash 归一化为 CLI/JSON 使用的节点视图。"""
    if not data:
        return {
            "node_id": node_id,
            "hostname": None,
            "pid": None,
            "status": "missing",
            "alive": False,
            "heartbeat_age": None,
            "started_at": None,
            "summary": None,
            "summary_age": None,
        }

    heartbeat_at = _as_float(data.get("last_heartbeat"))
    heartbeat_age = max(0.0, now - heartbeat_at) if heartbeat_at is not None else None
    raw_status = str(data.get("status") or "unknown")
    if raw_status in _ACTIVE_STATUSES:
        if heartbeat_age is None:
            effective_status = "unknown"
        elif heartbeat_age > stale_after:
            effective_status = "stale"
        else:
            effective_status = raw_status
    else:
        effective_status = raw_status

    summary = _parse_summary(data.get("summary"))
    summary_at = _as_float(data.get("summary_updated_at"))
    summary_age = (
        max(0.0, now - summary_at) if summary is not None and summary_at is not None else None
    )

    return {
        "node_id": node_id,
        "hostname": data.get("hostname") or None,
        "pid": _as_int(data.get("pid")),
        "status": effective_status,
        "alive": effective_status in _ACTIVE_STATUSES,
        "heartbeat_age": heartbeat_age,
        "started_at": _as_float(data.get("started_at")),
        "summary": summary,
        "summary_age": summary_age,
    }


async def _load_nodes(
    client: Any,
    *,
    stale_after: float,
    now: Optional[float] = None,
) -> List[Dict[str, Any]]:
    current = time.time() if now is None else now
    node_ids = sorted(await client.smembers(_NODES_SET_KEY))
    nodes: List[Dict[str, Any]] = []
    for node_id in node_ids:
        data = await client.hgetall(f"{_NODE_KEY_PREFIX}{node_id}")
        nodes.append(
            _classify_node(
                node_id,
                data,
                now=current,
                stale_after=stale_after,
            )
        )
    return nodes


async def _global_counts(redis_url: str, *, full: bool) -> Dict[str, Any]:
    from neotask.models.config import StorageConfig
    from neotask.models.task import TaskStatus
    from neotask.storage.factory import StorageFactory

    task_repo, queue_repo = StorageFactory.create(StorageConfig.redis(redis_url))
    try:
        queue_depth = await queue_repo.count_by_priority()
        task_counts = None
        if full:
            statuses = (
                TaskStatus.PENDING,
                TaskStatus.RUNNING,
                TaskStatus.WAITING,
                TaskStatus.SUCCESS,
                TaskStatus.FAILED,
                TaskStatus.CANCELLED,
            )
            task_counts = {
                status.value: await task_repo.count_by_status(status) for status in statuses
            }
    finally:
        try:
            await queue_repo.close()
        finally:
            await task_repo.close()

    return {
        "queue_depth_by_priority": {str(level): int(count) for level, count in queue_depth.items()},
        "task_counts": task_counts,
    }


async def _run(redis_url: str, args: argparse.Namespace) -> Dict[str, Any]:
    client = redis_compat.create_client(redis_url, decode_responses=True)
    try:
        nodes = await _load_nodes(client, stale_after=args.stale_after)
    finally:
        await client.close()

    global_counts = await _global_counts(redis_url, full=getattr(args, "full", False))
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "stale_after": args.stale_after,
        "nodes": nodes,
        "global": global_counts,
    }


def _age_text(value: Optional[float]) -> str:
    if value is None:
        return "-"
    if value < 10:
        return f"{value:.1f}s"
    return f"{value:.0f}s"


def _cell(value: Any, width: int) -> str:
    text = "-" if value is None or value == "" else str(value)
    if len(text) > width:
        text = text[: max(0, width - 1)] + "~"
    return text.ljust(width)


def _queue_text(counts: Dict[str, Any]) -> str:
    parts = []
    for level in (0, 1, 2, 3):
        value = counts.get(str(level), 0)
        parts.append(f"p{level}={int(value or 0)}")
    system = counts.get("system")
    if system:
        parts.append(f"system={int(system)}")
    return " ".join(parts)


def _print_text(payload: Dict[str, Any]) -> None:
    nodes = payload.get("nodes") or []
    header = (
        f"{_cell('NODE', 30)}  {_cell('HOST', 16)}  "
        f"{_cell('STATUS', 9)}  {_cell('AGE', 8)}  "
        f"{_cell('WORKERS', 8)}  {_cell('RUNNING', 8)}  "
        f"{_cell('FAILED', 7)}  {_cell('SUMMARY_AGE', 12)}  "
        f"{_cell('VERSION', 9)}"
    )
    print(header)
    if not nodes:
        print("（未发现节点）")
    for node in nodes:
        summary = node.get("summary") or {}
        print(
            f"{_cell(node.get('node_id'), 30)}  "
            f"{_cell(node.get('hostname'), 16)}  "
            f"{_cell(node.get('status'), 9)}  "
            f"{_cell(_age_text(node.get('heartbeat_age')), 8)}  "
            f"{_cell(summary.get('workers'), 8)}  "
            f"{_cell(summary.get('running'), 8)}  "
            f"{_cell(summary.get('failed'), 7)}  "
            f"{_cell(_age_text(node.get('summary_age')), 12)}  "
            f"{_cell(summary.get('version'), 9)}"
        )

    global_counts = payload.get("global") or {}
    queue = global_counts.get("queue_depth_by_priority") or {}
    print()
    print(f"GLOBAL  queue {_queue_text(queue)}")
    task_counts = global_counts.get("task_counts")
    if task_counts:
        ordered = ("pending", "running", "waiting", "success", "failed", "cancelled")
        details = "  ".join(f"{name}={int(task_counts.get(name, 0))}" for name in ordered)
        print(f"        tasks {details}")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask cluster",
        description="只读查看 Redis 节点心跳与进程摘要",
    )
    sub = parser.add_subparsers(dest="action", required=True)
    status = sub.add_parser(
        "status",
        help="列出节点心跳、进程摘要与全局队列深度",
    )
    status.add_argument(
        "--redis-url",
        default=None,
        help="Redis 连接 URL；缺省读取 NEOTASK_REDIS_URL",
    )
    status.add_argument(
        "--stale-after",
        type=float,
        default=30.0,
        help="心跳超过多少秒视为 stale（默认 30）",
    )
    status.add_argument(
        "--full",
        action="store_true",
        help="额外读取全局任务状态计数",
    )
    status.add_argument("--json", action="store_true", help="输出 JSON")
    status.add_argument(
        "--strict",
        action="store_true",
        help="存在非 active/draining 节点时返回非零退出码",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """执行 cluster 只读命令，返回进程退出码。"""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.action != "status":
        parser.error(f"未知操作: {args.action}")
    if args.stale_after <= 0:
        parser.error("--stale-after 必须 > 0")

    redis_url = args.redis_url or os.getenv("NEOTASK_REDIS_URL")
    if not redis_url:
        parser.error("需要 --redis-url 或 NEOTASK_REDIS_URL")

    try:
        payload = asyncio.run(_run(redis_url, args))
    except ImportError as exc:
        print(f"cluster status 依赖缺失：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except Exception as exc:
        print(f"cluster status 失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    if args.json:
        print(json.dumps(payload, ensure_ascii=False, default=str))
    else:
        _print_text(payload)

    if args.strict:
        nodes = payload.get("nodes") or []
        if not nodes or any(not node.get("alive") for node in nodes):
            return _EXIT_FAILED
    return 0
