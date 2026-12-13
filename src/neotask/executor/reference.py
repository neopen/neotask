"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: reference.py
@Description: 参考执行器工厂 - 展示第三方执行器如何接入 neotask.executors
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/12
"""

from typing import Any, Callable, Dict, Optional

from neotask.executor.base import TaskExecutor
from neotask.executor.process_executor import ProcessExecutor


def create_reference_executor(
    func: Callable,
    *,
    options: Optional[Dict[str, Any]] = None,
    max_workers: Optional[int] = None,
) -> TaskExecutor:
    """参考执行器工厂：复用内置进程执行器，展示 entry-point 注册约定。

    工厂签名是 ``neotask.executors`` 的约定：``factory(func, /, *, options=None,
    max_workers=None)`` 并返回 :class:`TaskExecutor`。``options`` 是构造期不透明
    参数，本参考实现只读取 ``use_cloudpickle``，其余忽略。

    在发行版 ``pyproject.toml`` 中声明：

    .. code-block:: toml

        [project.entry-points.neotask.executors]
        reference-process = "neotask.executor.reference:create_reference_executor"

    之后 ``TaskPoolConfig(executor_type="reference.process")`` 即可引用。
    """
    use_cloudpickle = bool((options or {}).get("use_cloudpickle", False))
    return ProcessExecutor(
        func,
        max_workers=max_workers,
        use_cloudpickle=use_cloudpickle,
    )