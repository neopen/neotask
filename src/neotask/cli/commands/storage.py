"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage.py
@Description: neotask backup/restore/migrate — 存储逻辑归档的包内 CLI
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import argparse
import asyncio
import json
import sqlite3
import sys
from pathlib import Path
from typing import Optional, Sequence

from neotask.ops.storage_archive import (
    SUPPORTED_BACKENDS,
    build_storage_config,
    read_archive,
    restore_archive,
    snapshot_storage,
    write_archive,
)

_EXIT_USAGE = 2
_EXIT_FAILED = 1


def _add_storage_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--sqlite-path", default=None)
    parser.add_argument("--redis-url", default=None)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neotask storage",
        description="存储逻辑归档：备份、恢复与 sqlite/redis 间迁移",
    )
    sub = parser.add_subparsers(dest="action", required=True)

    backup = sub.add_parser("backup", help="备份到归档 JSON")
    backup.add_argument("--from", dest="source", choices=SUPPORTED_BACKENDS, required=True)
    _add_storage_args(backup)
    backup.add_argument("--output", required=True)
    backup.add_argument("--batch-size", type=int, default=500)
    backup.add_argument("--no-checkpoints", action="store_true")
    backup.add_argument("--no-periodic", action="store_true")
    backup.add_argument("--dry-run", action="store_true")

    restore = sub.add_parser("restore", help="从归档 JSON 恢复")
    restore.add_argument("--input", required=True)
    restore.add_argument("--to", dest="target", choices=SUPPORTED_BACKENDS, required=True)
    _add_storage_args(restore)
    restore.add_argument("--apply", action="store_true")
    restore.add_argument("--keep-running", action="store_true")
    restore.add_argument("--json", action="store_true")

    migrate = sub.add_parser("migrate", help="sqlite/redis 间迁移")
    migrate.add_argument("--from", dest="source", choices=SUPPORTED_BACKENDS, required=True)
    migrate.add_argument("--to", dest="target", choices=SUPPORTED_BACKENDS, required=True)
    migrate.add_argument("--from-sqlite-path", default=None)
    migrate.add_argument("--from-redis-url", default=None)
    migrate.add_argument("--to-sqlite-path", default=None)
    migrate.add_argument("--to-redis-url", default=None)
    migrate.add_argument("--batch-size", type=int, default=500)
    migrate.add_argument("--apply", action="store_true")
    migrate.add_argument("--keep-running", action="store_true")
    migrate.add_argument("--json", action="store_true")

    compact = sub.add_parser(
        "compact", help="SQLite 空间整理（PRAGMA optimize / VACUUM）"
    )
    compact.add_argument("--sqlite-path", required=True)
    compact.add_argument(
        "--vacuum", action="store_true", help="执行 VACUUM（需要独占锁）"
    )
    compact.add_argument("--json", action="store_true")
    return parser


def _config(backend: str, sqlite_path: Optional[str], redis_url: Optional[str]):
    return build_storage_config(backend, sqlite_path=sqlite_path, redis_url=redis_url)


def _backup(args: argparse.Namespace) -> int:
    archive = asyncio.run(
        snapshot_storage(
            _config(args.source, args.sqlite_path, args.redis_url),
            batch_size=args.batch_size,
            include_checkpoints=not args.no_checkpoints,
            include_periodic=not args.no_periodic,
        )
    )
    if args.dry_run:
        print(json.dumps({"dry_run": True, **archive["counts"]}, ensure_ascii=False))
        return 0
    write_archive(args.output, archive)
    print(f"归档已写入：{args.output}")
    print(json.dumps(archive["counts"], ensure_ascii=False))
    return 0


def _restore(args: argparse.Namespace) -> int:
    archive = read_archive(args.input)
    report = asyncio.run(
        restore_archive(
            _config(args.target, args.sqlite_path, args.redis_url),
            archive,
            apply=args.apply,
            requeue_running=not args.keep_running,
        )
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        mode = "已恢复" if report["applied"] else "预检通过（未写入，加 --apply 执行）"
        print(f"{mode}：{json.dumps(report, ensure_ascii=False)}")
    return 0


def _migrate(args: argparse.Namespace) -> int:
    source = _config(args.source, args.from_sqlite_path, args.from_redis_url)
    target = _config(args.target, args.to_sqlite_path, args.to_redis_url)
    archive = asyncio.run(snapshot_storage(source, batch_size=args.batch_size))
    report = asyncio.run(
        restore_archive(
            target,
            archive,
            apply=args.apply,
            requeue_running=not args.keep_running,
        )
    )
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


def _compact(args: argparse.Namespace) -> int:
    path = Path(args.sqlite_path)
    if not path.exists():
        raise OSError(f"SQLite 文件不存在：{path}")
    before = path.stat().st_size
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("PRAGMA optimize")
        if args.vacuum:
            conn.execute("VACUUM")
        integrity = conn.execute("PRAGMA integrity_check").fetchone()
    finally:
        conn.close()
    after = path.stat().st_size
    payload = {
        "path": str(path),
        "vacuum": bool(args.vacuum),
        "integrity": integrity[0] if integrity else "unknown",
        "before_bytes": before,
        "after_bytes": after,
    }
    if args.json:
        print(json.dumps(payload, ensure_ascii=False))
    else:
        print(f"SQLite compact: {path}")
        print(f"  vacuum: {payload['vacuum']}")
        print(f"  integrity: {payload['integrity']}")
        print(f"  bytes: {before} -> {after}")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if getattr(args, "batch_size", 1) < 1:
        parser.error("--batch-size 必须 >= 1")
    try:
        if args.action == "backup":
            return _backup(args)
        if args.action == "restore":
            return _restore(args)
        if args.action == "compact":
            return _compact(args)
        return _migrate(args)
    except ValueError as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return _EXIT_USAGE
    except OSError as exc:
        print(f"文件读写失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
    except Exception as exc:
        print(f"存储操作失败：{exc}", file=sys.stderr)
        return _EXIT_FAILED
