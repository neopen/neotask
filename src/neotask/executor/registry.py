"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: registry.py
@Description: 执行器注册表 - 通过 ``neotask.executors`` entry-point 发现第三方执行器
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/12
"""

import importlib.metadata
from typing import Callable, Dict, Optional

from neotask.common.logger import warning
from neotask.executor.base import TaskExecutor

#: entry-point 组名：第三方执行器在此注册，值为工厂函数
ENTRY_POINT_GROUP = "neotask.executors"

#: 工厂函数签名：factory(func, /, *, options=None, max_workers=None) -> TaskExecutor
ExecutorFactoryFunc = Callable[..., TaskExecutor]


class ExecutorRegistry:
    """执行器注册表

    维护「注册名 → 工厂函数」的映射。内置执行器（async/thread/process/class/auto）
    不经过注册表；自定义执行器通过以下两种方式注册：

    1. entry-point：在发行版 ``pyproject.toml`` / ``setup.cfg`` 中声明
       ``[project.entry-points.neotask.executors]``，值为可导入工厂的
       ``module:attr`` 路径，由 :meth:`discover` 惰性加载。
    2. 进程内注册：调用 :meth:`register`，供测试或无发行版的环境使用。

    工厂签名约定：``factory(func, /, *, options=None, max_workers=None)``，
    必须返回 :class:`TaskExecutor` 实例。``func`` 是任务提交给池/引擎的处理器
    （可能是默认 noop），自定义执行器可忽略；``options`` 是执行器构造期的不透明
    参数（来源于 ``ExecutorConfig.options``）。
    """

    def __init__(self) -> None:
        self._factories: Dict[str, ExecutorFactoryFunc] = {}
        self._discovered = False

    def register(self, name: str, factory: ExecutorFactoryFunc) -> None:
        """进程内注册一个执行器工厂，覆盖同名 entry-point。"""
        if not name:
            raise ValueError("executor name must not be empty")
        if not callable(factory):
            raise TypeError(f"executor factory for '{name}' must be callable")
        self._factories[name] = factory

    def discover(self) -> int:
        """从 ``neotask.executors`` entry-point 加载工厂（幂等）。

        Returns:
            本次新增的工厂数量。
        """
        if self._discovered:
            return 0
        self._discovered = True

        added = 0
        for ep in _entry_points(ENTRY_POINT_GROUP):
            if ep.name in self._factories:
                continue
            try:
                factory = ep.load()
            except Exception as exc:
                warning(f"跳过无法加载的执行器 entry-point '{ep.name}': {exc}")
                continue
            if not callable(factory):
                warning(f"跳过非 callable 的执行器 entry-point '{ep.name}'")
                continue
            self._factories[ep.name] = factory
            added += 1
        return added

    def get(self, name: str) -> Optional[ExecutorFactoryFunc]:
        """按名查找工厂；未发现时触发一次 entry-point 发现。"""
        if name not in self._factories:
            self.discover()
        return self._factories.get(name)

    def names(self) -> list:
        """返回已注册的执行器名（含 entry-point），按字典序。"""
        self.discover()
        return sorted(self._factories)

    def clear(self) -> None:
        """清空全部工厂并重置发现标记（供测试隔离）。"""
        self._factories.clear()
        self._discovered = False


def _entry_points(group: str):
    """兼容 Python 3.10–3.13 的 entry-point 枚举。"""
    eps = importlib.metadata.entry_points()
    if hasattr(eps, "select"):
        return eps.select(group=group)
    return eps.get(group, [])  # pragma: no cover - Python < 3.10


_registry: Optional[ExecutorRegistry] = None


def get_registry() -> ExecutorRegistry:
    """返回进程级共享注册表（惰性单例）。"""
    global _registry
    if _registry is None:
        _registry = ExecutorRegistry()
    return _registry
