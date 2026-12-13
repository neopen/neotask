"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_restore.py
@Description: v1.9 逻辑恢复 — 把归档写回 sqlite/redis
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
    read_archive,
    restore_archive,
)

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="storage_restore.py",
        description="把逻辑归档恢复到一个空或部分占用的 sqlite/redis；默认只预检",
    )
    parser.add_argument("--input", required=True, help="归档 JSON 路径")
    parser.add_argument("--to", dest="target", choices=SUPPORTED_BACKENDS, required=True)
    parser.add_argument("--sqlite-path", default=None)
    parser.add_argument("--redis-url", default=None)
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
    try:
        config = build_storage_config(
            args.target,
            sqlite_path=args.sqlite_path,
            redis_url=args.redis_url,
        )
        archive = read_archive(args.input)
        report = asyncio.run(
            restore_archive(
                config,
                archive,
                apply=args.apply,
                requeue_running=not args.keep_running,
            )
        )
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except OSError as exc:
        print(f"读取归档失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except Exception as exc:
        print(f"恢复失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED

    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        mode = "已恢复" if report["applied"] else "预检通过（未写入，加 --apply 执行）"
        print(f"{mode}：{json.dumps(report, ensure_ascii=False)}")
    return 0
