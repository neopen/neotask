"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 28_custom_executor.py
@Description: v1.8 执行扩展点 - 注册自定义执行器、构造期选项与逐任务透传选项
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/12
"""

from neotask import TaskPool, TaskPoolConfig
from neotask.executor import TaskExecutor, get_registry


class LabelExecutor(TaskExecutor):
    """示例自定义执行器：把处理器结果附上运行时的透明选项。

    内置执行器只调用 ``execute(task_data)``；自定义执行器可覆盖
    ``execute_with_progress`` 读取 ``executor_options``（逐任务透传、核心不解释）。
    """

    def __init__(self, func, *, options=None, max_workers=None):
        self._func = func
        self.options = options or {}

    async def execute(self, task_data):
        return self._func(task_data)

    async def execute_with_progress(
        self, task_data, progress_callback=None, executor_options=None
    ):
        result = await self.execute(task_data)
        result["executor_options"] = executor_options
        result["constructor_options"] = self.options
        return result


def label_factory(func, *, options=None, max_workers=None):
    """``neotask.executors`` 的工厂约定：
    factory(func, /, *, options=None, max_workers=None) -> TaskExecutor
    """
    return LabelExecutor(func, options=options, max_workers=max_workers)


def uppercase_handler(data):
    return {"value": str(data["value"]).upper()}


def main() -> None:
    # 1) 进程内注册（发行版可用 pyproject 的 [project.entry-points.neotask.executors]）
    get_registry().register("example.label", label_factory)
    print("已注册执行器：", get_registry().names())

    # 2) 配置引用注册名：executor_type 用自定义名而非内置枚举；
    #    executor_options 是构造期不透明选项，交给工厂
    config = TaskPoolConfig.memory()
    config.executor_type = "example.label"
    config.executor_options = {"env": "example"}

    with TaskPool(uppercase_handler, config=config) as pool:
        # 3) 逐任务透传选项：核心不解释，执行时原样交给执行器
        task_id = pool.submit({"value": "hello"}, executor_options={"run": 1})
        result = pool.wait_for_result(task_id, timeout=10)
        print("handler result with options:", result)


if __name__ == "__main__":
    main()