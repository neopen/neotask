"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: factory.py
@Description: 执行器工厂 - Factory Pattern + 第三方执行器注册表接入
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import inspect
from enum import Enum
from typing import Any, Callable, Dict, Optional

from neotask.executor.async_executor import AsyncExecutor
from neotask.executor.base import TaskExecutor
from neotask.executor.class_executor import ClassExecutor
from neotask.executor.exceptions import ExecutorNotFoundError
from neotask.executor.process_executor import ProcessExecutor
from neotask.executor.registry import get_registry
from neotask.executor.thread_executor import ThreadExecutor


class ExecutorType(Enum):
    """执行器类型枚举"""
    ASYNC = "async"
    THREAD = "thread"
    PROCESS = "process"
    CLASS = "class"
    AUTO = "auto"


class ExecutorFactory:
    """执行器工厂

    设计模式：Factory Pattern。内置执行器按 :class:`ExecutorType` 创建；未归一化到
    枚举的字符串会被当作 ``neotask.executors`` 注册表中的自定义执行器名，交给对应
    工厂创建，工厂缺失时抛 :class:`ExecutorNotFoundError`。
    """

    @staticmethod
    def create(
            func: Callable,
            executor_type: Any = ExecutorType.AUTO,
            max_workers: Optional[int] = None,
            executor_options: Optional[Dict[str, Any]] = None
    ) -> TaskExecutor:
        """创建执行器

        Args:
            func: 要执行的函数（自定义执行器可忽略）
            executor_type: 内置执行器枚举（async/thread/process/class/auto）或
                           已注册自定义执行器名；字符串大小写不敏感
            max_workers: 最大工作线程/进程数
            executor_options: 执行器构造期不透明参数，原样交给自定义工厂；内置忽略

        Returns:
            TaskExecutor 实例
        """
        # 兼容字符串输入（如 "thread"）；未知字符串交给注册表
        if isinstance(executor_type, str):
            lowered = executor_type.lower()
            try:
                executor_type = ExecutorType(lowered)
            except ValueError:
                return ExecutorFactory._create_registered(
                    executor_type, func, max_workers, executor_options
                )

        if executor_type == ExecutorType.AUTO:
            # 自动选择执行器类型
            if inspect.iscoroutinefunction(func):
                return ExecutorFactory._create_async(func)
            elif hasattr(func, 'execute') and callable(func.execute):
                # 如果对象有 execute 方法，使用 ClassExecutor
                return ExecutorFactory._create_class(func)
            else:
                return ExecutorFactory._create_thread(func, max_workers or 10)
        elif executor_type == ExecutorType.ASYNC:
            return ExecutorFactory._create_async(func)
        elif executor_type == ExecutorType.THREAD:
            return ExecutorFactory._create_thread(func, max_workers or 10)
        elif executor_type == ExecutorType.PROCESS:
            return ExecutorFactory._create_process(func, max_workers)
        elif executor_type == ExecutorType.CLASS:
            return ExecutorFactory._create_class(func)
        else:
            raise ValueError(f"Unknown executor type: {executor_type}")

    @staticmethod
    def _create_registered(
            name: str,
            func: Callable,
            max_workers: Optional[int],
            executor_options: Optional[Dict[str, Any]]
    ) -> TaskExecutor:
        """按注册名创建自定义执行器。"""
        factory = get_registry().get(name)
        if factory is None:
            raise ExecutorNotFoundError(name, get_registry().names())

        executor = factory(func, options=executor_options, max_workers=max_workers)
        if not isinstance(executor, TaskExecutor):
            raise TypeError(
                f"Executor factory {name!r} returned {type(executor).__name__}; "
                "expected a TaskExecutor instance"
            )
        return executor

    @staticmethod
    def _create_async(func: Callable) -> AsyncExecutor:
        """创建异步执行器"""
        # 如果是同步函数，包装为异步函数
        if not inspect.iscoroutinefunction(func):
            async def wrapper(data):
                return func(data)

            func = wrapper
        return AsyncExecutor(func)

    @staticmethod
    def _create_thread(func: Callable, max_workers: int) -> ThreadExecutor:
        """创建线程执行器"""
        return ThreadExecutor(func, max_workers=max_workers)

    @staticmethod
    def _create_process(func: Callable, max_workers: Optional[int]) -> ProcessExecutor:
        """创建进程执行器"""
        return ProcessExecutor(func, max_workers=max_workers)

    @staticmethod
    def _create_class(obj: object) -> ClassExecutor:
        """创建类执行器"""
        return ClassExecutor(obj)


def create_executor(
        func: Callable,
        executor_type: Any = ExecutorType.AUTO,
        max_workers: Optional[int] = None,
        executor_options: Optional[Dict[str, Any]] = None
) -> TaskExecutor:
    """创建执行器的便捷函数"""
    return ExecutorFactory.create(func, executor_type, max_workers, executor_options)
