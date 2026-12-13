"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_migrate.py
@Description: v1.9 统一迁移 — sqlite/redis 间经逻辑快照迁移任务、队列、checkpoint 与周期任务
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import argparse
import asyncio
import json
import sys
from typing import Optional, Sequence

from storage_archive import (
    SUPPORTED_BACKENDS,
    build_storage_config,
    restore_archive,
    snapshot_storage,
)

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="storage_migrate.py",
        description=(
            "在 sqlite/redis 之间迁移任务、队列、checkpoint 与周期任务；"
            "默认只预检，加 --apply 执行。源进程必须先停机"
        ),
    )
    parser.add_argument("--from", dest="source", choices=SUPPORTED_BACKENDS, required=True)
    parser.add_argument("--to", dest="target", choices=SUPPORTED_BACKENDS, required=True)
    parser.add_argument("--from-sqlite-path", default=None)
    parser.add_argument("--from-redis-url", default=None)
    parser.add_argument("--to-sqlite-path", default=None)
    parser.add_argument("--to-redis-url", default=None)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--apply", action="store_true", help="实际写入；缺省只预检")
    parser.add_argument(
        "--keep-running",
        action="store_true",
        help="保留 RUNNING 状态（默认重置为 PENDING 并重新入队）",
    )
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size 必须 >= 1")
    try:
        source = build_storage_config(
            args.source,
            sqlite_path=args.from_sqlite_path,
            redis_url=args.from_redis_url,
        )
        target = build_storage_config(
            args.target,
            sqlite_path=args.to_sqlite_path,
            redis_url=args.to_redis_url,
        )
        archive = asyncio.run(snapshot_storage(source, batch_size=args.batch_size))
        report = asyncio.run(
            restore_archive(
                target,
                archive,
                apply=args.apply,
                requeue_running=not args.keep_running,
            )
        )
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"迁移失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    payload = {
        "source": args.source,
        "target": args.target,
        "snapshot": archive["counts"],
        "restore": report,
    }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        mode = "已迁移" if report["applied"] else "预检通过（未写入，加 --apply 执行）"
        print(f"{mode}：{json.dumps(payload, ensure_ascii=False)}")
    return 0
