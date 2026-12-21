"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: components.py
@Description: TaskPool 可选后台组件生命周期协议（v2.0 扩展点）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable


@runtime_checkable
class PoolComponent(Protocol):
    """挂载到 TaskPool 生命周期的可选后台组件。

    组件只能通过 ``TaskPool.add_pool_component()`` 在 ``start()`` 前注册，
    按注册顺序在核心组件就绪后启动；停机时先执行 ``on_shutdown_begin``
    （停止入站拉取/标记 draining），待 WorkerPool 与队列停止后再逆序执行
    ``on_stop``（刷新出站并释放连接）。
    """

    async def on_start(self) -> None:
        """在核心组件就绪后启动；抛错会使 ``TaskPool.start()`` 失败。"""

    async def on_shutdown_begin(self) -> None:
        """停机第一阶段：核心组件仍在运行，组件应停止接收新工作。"""

    async def on_stop(self) -> None:
        """停机第二阶段：执行组件已停止，在事件总线与仓储关闭前释放资源。"""
