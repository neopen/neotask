"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_archive.py
@Description: 兼容层 — 归档实现已移入 neotask.ops.storage_archive，随包发布
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

from neotask.ops.storage_archive import (  # noqa: F401
    FORMAT_VERSION,
    SUPPORTED_BACKENDS,
    _periodic_store,
    build_storage_config,
    read_archive,
    restore_archive,
    snapshot_storage,
    write_archive,
)

__all__ = [
    "FORMAT_VERSION",
    "SUPPORTED_BACKENDS",
    "build_storage_config",
    "read_archive",
    "restore_archive",
    "snapshot_storage",
    "write_archive",
]
