"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_backup.py
@Description: v1.9 逻辑备份 — 把 sqlite/redis 的任务、队列、checkpoint 与周期任务写入归档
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
    snapshot_storage,
    write_archive,
)

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="storage_backup.py",
        description=(
            "逻辑备份 sqlite/redis 的任务、队列、checkpoint 与周期任务；"
            "事件存储与幂等记录不在归档范围"
        ),
    )
    parser.add_argument("--from", dest="source", choices=SUPPORTED_BACKENDS, required=True)
    parser.add_argument("--sqlite-path", default=None)
    parser.add_argument("--redis-url", default=None)
    parser.add_argument("--output", required=True, help="归档 JSON 路径")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--no-checkpoints", action="store_true")
    parser.add_argument("--no-periodic", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="只统计，不写文件")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.batch_size < 1:
        parser.error("--batch-size 必须 >= 1")
    try:
        config = build_storage_config(
            args.source,
            sqlite_path=args.sqlite_path,
            redis_url=args.redis_url,
        )
        archive = asyncio.run(
            snapshot_storage(
                config,
                batch_size=args.batch_size,
                include_checkpoints=not args.no_checkpoints,
                include_periodic=not args.no_periodic,
            )
        )
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except Exception as exc:
        print(f"备份失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    counts = archive["counts"]
    if args.dry_run:
        print(json.dumps({"dry_run": True, **counts}, ensure_ascii=False))
        return 0
    try:
        write_archive(args.output, archive)
    except OSError as exc:
        print(f"写入归档失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    print(f"归档已写入：{args.output}")
    print(json.dumps(counts, ensure_ascii=False))
    return 0
