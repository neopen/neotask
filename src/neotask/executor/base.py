"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: base.py
@Description: 执行器接口
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/3/27 23:52
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Callable, Optional
import inspect


class TaskExecutor(ABC):
    """Abstract task executor interface."""

    @abstractmethod
    async def execute(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """Execute task and return result."""
        pass

    async def execute_with_progress(
        self,
        task_data: Dict[str, Any],
        progress_callback: Optional[Callable] = None,
        executor_options: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """Execute task with progress reporting and opaque executor options.

        Args:
            task_data: Task data
            progress_callback: Async callback for progress updates
                               signature: async def callback(progress: float, message: str)
            executor_options: Opaque per-task execution options carried by the
                              task and passed through verbatim; core does not
                              interpret them. Built-in executors ignore this.

        Returns:
            Task result
        """
        # Default implementation falls back to execute(); built-in executors
        # ignore ``executor_options``.
        return await self.execute(task_data)

    async def shutdown(self) -> None:
        """Optional shutdown hook for cleanup."""
        pass


class CallbackExecutor(TaskExecutor):
    """Executor wrapper for callback functions."""

    def __init__(self, func: Callable):
        self._func = func

    async def execute(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        """Execute callback function."""
        if inspect.iscoroutinefunction(self._func):
            return await self._func(task_data)
        else:
            import asyncio
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(None, self._func, task_data)