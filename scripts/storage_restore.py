"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: storage_restore.py
@Description: 兼容入口 — 推荐使用 neotask restore；实现随包发布
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import sys
from typing import Optional, Sequence


def main(argv: Optional[Sequence[str]] = None) -> int:
    from neotask.cli.commands.storage import main as storage_main

    args = list(sys.argv[1:] if argv is None else argv)
    return storage_main(["restore", *args])


if __name__ == "__main__":
    raise SystemExit(main())
