"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: progress.py
@Description: 任务进度上报上下文 - 让 executor 中的业务代码把进度回传给 Worker。
             Task progress reporting context so user task code can publish progress
             updates to the worker that is executing it.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/10/28
"""

import asyncio
import contextvars
import inspect
from typing import Awaitable, Callable, Optional

from neotask.common.exceptions import InvalidTaskFieldError

# 进度回调签名：async def callback(progress: float, message: str) -> None
# 内部回调可额外接收 step / total_steps；旧的两参数回调继续兼容。
ProgressCallback = Callable[[float, str], Awaitable[None]]


def _accepts_steps(callback: Callable) -> bool:
    """判断回调是否能接收 step / total_steps 两个位置参数。"""
    try:
        parameters = list(inspect.signature(callback).parameters.values())
    except (TypeError, ValueError):
        return False
    if any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in parameters):
        return True
    positional = [
        p
        for p in parameters
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        )
    ]
    return len(positional) >= 4


def _validate_steps(step: Optional[int], total_steps: Optional[int]) -> None:
    if (step is None) != (total_steps is None):
        raise InvalidTaskFieldError(
            "progress_step", "step and total_steps must be provided together"
        )
    if step is None:
        return
    for name, value in (("progress_step", step), ("progress_total_steps", total_steps)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise InvalidTaskFieldError(name, "must be a positive integer")
    if step > total_steps:
        raise InvalidTaskFieldError("progress_step", "step must be <= total_steps")


# 当前任务绑定的进度上报器；由 WorkerPool 在执行任务前设置。
_current_progress_reporter: "contextvars.ContextVar[Optional[ProgressReporter]]" = (
    contextvars.ContextVar("neotask_progress_reporter", default=None)
)


class ProgressReporter:
    """绑定到单个任务与事件循环的进度上报器

    业务代码通常不需要直接创建它，只需调用 :func:`report_progress`（异步任务）
    或 :func:`report_progress_sync`（线程中的同步任务）。自定义 executor 也可以
    通过 ``execute_with_progress(task_data, progress_callback)`` 拿到等价的回调。

    上报在失败时是「尽力而为」的：当任务已被删除、事件循环已关闭或存储不可写时，
    不会让业务任务因此失败。
    """

    def __init__(
        self, callback: ProgressCallback, loop: Optional[asyncio.AbstractEventLoop] = None
    ):
        self._callback = callback
        self._loop = loop or asyncio.get_running_loop()
        self._accepts_steps = _accepts_steps(callback)

    def _args(
        self,
        progress: float,
        message: str,
        step: Optional[int],
        total_steps: Optional[int],
    ) -> tuple:
        if step is not None and self._accepts_steps:
            return progress, message, step, total_steps
        return progress, message

    async def report(
        self,
        progress: float,
        message: str = "",
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> None:
        """异步上报进度；旧回调只接收 progress/message。"""
        _validate_steps(step, total_steps)
        await self._callback(*self._args(progress, message, step, total_steps))

    async def __call__(
        self,
        progress: float,
        message: str = "",
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> None:
        """支持直接 ``await reporter(progress, message, step=..., total_steps=...)``"""
        await self.report(progress, message, step, total_steps)

    def report_sync(
        self,
        progress: float,
        message: str = "",
        timeout: float = 5.0,
        step: Optional[int] = None,
        total_steps: Optional[int] = None,
    ) -> bool:
        """同步上报进度（供线程执行器中的同步任务调用）

        - 在 Worker 的事件循环线程内调用：用 ``create_task`` 调度，避免阻塞死锁；
        - 在线程池线程内调用：通过 ``run_coroutine_threadsafe`` 提交并等待完成，
          保证进度事件在任务继续执行前已按顺序入队。

        Returns:
            是否成功提交（事件循环已关闭或跨循环调用时返回 False）
        """
        if self._loop.is_closed():
            return False

        _validate_steps(step, total_steps)
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        coro = self._callback(*self._args(progress, message, step, total_steps))

        if running_loop is self._loop:
            self._loop.create_task(coro)
            return True

        if running_loop is not None:
            # 不同事件循环之间无法安全同步等待，放弃本次上报。
            coro.close()
            return False

        try:
            future = asyncio.run_coroutine_threadsafe(coro, self._loop)
            future.result(timeout=timeout)
            return True
        except Exception:
            return False


def set_progress_reporter(reporter: ProgressReporter) -> contextvars.Token:
    """绑定当前任务的进度上报器（内部 API，由 WorkerPool 调用）"""
    return _current_progress_reporter.set(reporter)


def reset_progress_reporter(token: contextvars.Token) -> None:
    """恢复绑定前的进度上报器（内部 API，由 WorkerPool 调用）"""
    _current_progress_reporter.reset(token)


def get_progress_reporter() -> Optional[ProgressReporter]:
    """获取当前任务绑定的进度上报器，没有则返回 None"""
    return _current_progress_reporter.get()


async def report_progress(
    progress: float,
    message: str = "",
    step: Optional[int] = None,
    total_steps: Optional[int] = None,
) -> bool:
    """在异步任务中上报执行进度

    Args:
        progress: 进度值，范围 0.0 - 1.0（超出范围会被 Worker 收敛到边界）
        message: 可选的进度描述
        step: 可选阶段序号（从 1 开始）；必须与 total_steps 同时提供
        total_steps: 可选阶段总数

    Returns:
        是否成功上报。任务不在 Worker 执行上下文中时返回 False。

    Example:
        >>> from neotask import report_progress
        >>> async def my_task(data):
        ...     await report_progress(0.5, "inference", step=2, total_steps=3)
        ...     return {"ok": True}
    """
    reporter = _current_progress_reporter.get()
    if reporter is None:
        return False
    await reporter.report(progress, message, step, total_steps)
    return True


def report_progress_sync(
    progress: float,
    message: str = "",
    step: Optional[int] = None,
    total_steps: Optional[int] = None,
) -> bool:
    """在线程中执行的同步任务里上报进度

    异步任务请使用 :func:`report_progress`。进程执行器（``ProcessExecutor``）
    运行在独立进程中，无法共享该上下文，因此不支持进度上报。

    Returns:
        是否成功提交进度上报
    """
    reporter = _current_progress_reporter.get()
    if reporter is None:
        return False
    return reporter.report_sync(progress, message, step=step, total_steps=total_steps)
