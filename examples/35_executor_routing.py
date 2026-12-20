"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 35_executor_routing.py
@Description: v1.12 执行器路由配方 — 注册自定义路由执行器，按逐任务 executor_options 选择 inline/thread
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/18

说明：
    路由规则由宿主自定义，核心不解释 executor_options。本示例通过 neotask.executors
    注册表注册 ``example.routing`` 工厂：
    - route="inline"：直接在当前事件循环调用处理器，适合快速非阻塞逻辑；
    - route="thread"：交给内部 ThreadExecutor 在线程池执行，适合同步阻塞逻辑；
      ThreadExecutor 会复制 contextvars，current_task() 在处理器内仍可见。
    路由执行器按需缓存内部执行器并在 shutdown() 统一关闭；process 路由不在示例中运行，
    其 ContextVar 不透传（current_task() 返回 None）且处理器/数据需可序列化，需要强隔离
    时建议使用独立 TaskPool 或 neotask worker 多进程部署。
"""

import threading
import time

from neotask import TaskPool, TaskPoolConfig, current_task
from neotask.executor import TaskExecutor, get_registry
from neotask.executor.async_executor import AsyncExecutor
from neotask.executor.thread_executor import ThreadExecutor


class RoutingExecutor(TaskExecutor):
    """按逐任务 executor_options["route"] 分发到 inline / thread 策略。"""

    def __init__(self, func, *, options=None, max_workers=None):
        self._func = func
        self._options = dict(options or {})
        self._inline = AsyncExecutor(func)
        self._thread_workers = int(self._options.get("thread_workers", max_workers or 4))
        self._thread = None

    def _thread_executor(self) -> ThreadExecutor:
        if self._thread is None:
            self._thread = ThreadExecutor(self._func, max_workers=self._thread_workers)
        return self._thread

    async def execute(self, task_data):
        return await self.execute_with_progress(task_data)

    async def execute_with_progress(
        self,
        task_data,
        progress_callback=None,
        executor_options=None,
    ):
        route = (executor_options or {}).get("route", "inline")
        if route == "inline":
            return await self._inline.execute(task_data)
        if route == "thread":
            return await self._thread_executor().execute(task_data)
        raise ValueError(f"unknown route {route!r}; expected 'inline' or 'thread'")

    async def shutdown(self):
        if self._thread is not None:
            await self._thread.shutdown()
            self._thread = None


def routing_factory(func, /, *, options=None, max_workers=None):
    """neotask.executors 工厂约定：
    factory(func, /, *, options=None, max_workers=None) -> TaskExecutor
    """
    return RoutingExecutor(func, options=options, max_workers=max_workers)


def mixed_handler(data: dict) -> dict:
    """同步处理器：inline 直接在事件循环执行，thread 在线程池执行。"""
    time.sleep(0.01)
    task = current_task()
    return {
        "value": data["value"],
        "task_id": task.task_id if task else None,
        "thread": threading.current_thread().name,
    }


def main() -> None:
    print("=== 执行器路由配方示例（v1.12）===\n")

    # 1) 进程内注册（发行版可在 pyproject 配置 neotask.executors entry-point）
    get_registry().register("example.routing", routing_factory)
    print("1. 已注册执行器:", get_registry().names())

    # 2) 配置引用注册名；构造期 options 交给路由执行器
    config = TaskPoolConfig.memory()
    config.executor_type = "example.routing"
    config.executor_options = {"thread_workers": 3}

    with TaskPool(mixed_handler, config=config) as pool:
        # 3) 逐任务指定路由：同一处理器分别走 inline 与 thread
        inline_id = pool.submit({"value": "fast"}, executor_options={"route": "inline"})
        thread_id = pool.submit({"value": "blocking"}, executor_options={"route": "thread"})
        views = pool.wait_all([inline_id, thread_id], timeout=10)

        print("\n2. 按 route 路由执行：")
        for view in views:
            print(f"   task={view['task_id']} status={view['status']}")
            print(f"   result={view['result']}")

    print("\n说明：路由键与策略由宿主定义，核心不解释 executor_options；")
    print("      process 路由的 current_task() 不可见且需可序列化参数。")


if __name__ == "__main__":
    main()
