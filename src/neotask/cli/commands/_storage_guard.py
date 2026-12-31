"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: _storage_guard.py
@Description: 离线只读 CLI 的 SQLite 路径存在性保护（不新建空库）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/31
"""

from pathlib import Path

from neotask.models.config import StorageConfig, StorageType


def require_existing_sqlite(config: StorageConfig) -> None:
    """SQLite 路径不存在时抛出 FileNotFoundError，避免只读命令创建空库。"""
    if config.type != StorageType.SQLITE or not config.sqlite_path:
        return
    if not Path(config.sqlite_path).exists():
        raise FileNotFoundError(f"SQLite 数据库不存在：{config.sqlite_path}")
