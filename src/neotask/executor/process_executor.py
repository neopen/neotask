"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: process_executor.py
@Description: 进程执行器 - 在进程池中执行CPU密集型任务（支持 cloudpickle 处理嵌套函数）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Dict, Callable, Optional

try:
    import cloudpickle
    HAS_CLOUDPICKLE = True
except ImportError:
    HAS_CLOUDPICKLE = False

from neotask.executor.base import TaskExecutor
from neotask.utils.async_utils import run_uninterruptibly


class ProcessExecutor(TaskExecutor):
    """进程执行器

    在进程池中执行CPU密集型任务，绕过GIL限制。

    注意：``neotask.current_task()`` 依赖 ContextVar，不会跨进程传播；
    进程内返回 ``None``。需要任务上下文时，请把 task_id/metadata 显式
    放入任务数据。

    支持：
    - 模块级函数
    - 静态方法
    - 使用 cloudpickle 时支持嵌套函数和 lambda

    使用示例：
        >>> # 模块级函数
        >>> def cpu_task(data):
        ...     return {"result": sum(range(data["value"]))}
        >>> executor = ProcessExecutor(cpu_task)
        >>>
        >>> # 使用 cloudpickle 支持嵌套函数
        >>> executor = ProcessExecutor(cpu_task, use_cloudpickle=True)
    """

    def __init__(
            self,
            func: Callable,
            max_workers: Optional[int] = None,
            use_cloudpickle: bool = False
    ):
        """初始化进程执行器

        Args:
            func: 要执行的函数（必须是可pickle的）
            max_workers: 最大工作进程数，默认使用CPU核心数
            use_cloudpickle: 是否使用 cloudpickle 序列化（支持嵌套函数）
        """
        self._func = func
        self._max_workers = max_workers
        self._executor: Optional[ProcessPoolExecutor] = None
        self._shutdown_task: Optional[asyncio.Task] = None
        self._use_cloudpickle = use_cloudpickle and HAS_CLOUDPICKLE

        if self._use_cloudpickle:
            self._pickled_func = cloudpickle.dumps(func)
        else:
            self._pickled_func = None

    def _get_func(self) -> Callable:
        """获取可调用的函数"""
        if self._use_cloudpickle and self._pickled_func:
            return cloudpickle.loads(self._pickled_func)
        return self._func

    def _get_executor(self) -> ProcessPoolExecutor:
        """获取进程池"""
        if self._executor is None:
            self._executor = ProcessPoolExecutor(
                max_workers=self._max_workers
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

        func = self._get_func()

        # 如果是协程函数，直接 await
        if inspect.iscoroutinefunction(func):
            return await func(task_data)

        # 检查是否需要回退到线程执行器
        if not self._use_cloudpickle and not self._is_picklable(func):
            from neotask.executor.thread_executor import ThreadExecutor
            fallback = ThreadExecutor(func, max_workers=1)
            return await fallback.execute(task_data)

        await self._wait_for_shutdown()

        # 同步函数在进程池中执行
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(
            self._get_executor(),
            func,
            task_data
        )

    def _is_picklable(self, func: Callable) -> bool:
        """检查函数是否可 pickle"""
        import pickle
        try:
            pickle.dumps(func)
            return True
        except (pickle.PicklingError, TypeError, AttributeError):
            return False

    async def _shutdown_executor(self, executor: ProcessPoolExecutor) -> None:
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(None, executor.shutdown, True)
        finally:
            if self._executor is executor:
                self._executor = None

    async def shutdown(self) -> None:
        """关闭进程池；等待子进程时不能阻塞事件循环。"""
        if self._shutdown_task is None:
            if self._executor is None:
                return
            self._shutdown_task = asyncio.create_task(
                self._shutdown_executor(self._executor)
            )
        await run_uninterruptibly(self._shutdown_task)

    def __repr__(self) -> str:
        return f"ProcessExecutor(func={self._func.__name__}, max_workers={self._max_workers})"
