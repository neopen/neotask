"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: thread_executor.py
@Description: 线程执行器 - 在线程池中执行同步函数
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import contextvars
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Callable, Optional

from neotask.executor.base import TaskExecutor
from neotask.utils.async_utils import run_uninterruptibly


class ThreadExecutor(TaskExecutor):
    """线程执行器

    在线程池中执行同步函数，避免阻塞事件循环。

    使用示例：
        >>> def sync_func(data):
        ...     return {"result": data}
        >>>
        >>> executor = ThreadExecutor(sync_func, max_workers=4)
        >>> result = await executor.execute({"key": "value"})
    """

    def __init__(self, func: Callable, max_workers: int = 10):
        """初始化线程执行器

        Args:
            func: 要执行的函数（同步或异步）
            max_workers: 最大工作线程数
        """
        self._func = func
        self._max_workers = max_workers
        self._executor: Optional[ThreadPoolExecutor] = None
        self._shutdown_task: Optional[asyncio.Task] = None

    def _get_executor(self) -> ThreadPoolExecutor:
        """获取线程池"""
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=self._max_workers,
                thread_name_prefix="neotask-worker"
            )
            self._shutdown_task = None
        return self._executor

    async def _wait_for_shutdown(self) -> None:
        if self._shutdown_task is not None:
            await run_uninterruptibly(self._shutdown_task)
            self._shutdown_task = None

    async def execute(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """执行任务

        Args:
            task_data: 任务数据

        Returns:
            执行结果
        """
        import inspect

        # 如果是协程函数，直接await
        if inspect.iscoroutinefunction(self._func):
            return await self._func(task_data)

        await self._wait_for_shutdown()

        # 同步函数在线程池中执行。
        # run_in_executor 不会自动传递 contextvars，这里显式复制上下文，
        # 使 Worker 绑定的进度上报器（report_progress_sync）在线程内可见。
        loop = asyncio.get_event_loop()
        context = contextvars.copy_context()
        return await loop.run_in_executor(
            self._get_executor(),
            context.run,
            self._func,
            task_data
        )

    async def _shutdown_executor(self, executor: ThreadPoolExecutor) -> None:
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, executor.shutdown, True)
        finally:
            if self._executor is executor:
                self._executor = None

    async def shutdown(self) -> None:
        """关闭线程池；等待工作线程时不能阻塞事件循环。"""
        if self._shutdown_task is None:
            if self._executor is None:
                return
            self._shutdown_task = asyncio.create_task(
                self._shutdown_executor(self._executor)
            )
        await run_uninterruptibly(self._shutdown_task)

    def __repr__(self) -> str:
        return f"ThreadExecutor(func={self._func.__name__}, max_workers={self._max_workers})"