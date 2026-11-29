"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: async_utils.py
@Description: 异步任务取消与收尾工具
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/28
"""

import asyncio
from typing import Awaitable, TypeVar

T = TypeVar("T")


async def run_uninterruptibly(awaitable: Awaitable[T]) -> T:
    task = asyncio.ensure_future(awaitable)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise
