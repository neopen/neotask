"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_executors.py
@Description: Executor module tests.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import pytest
import asyncio
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from neotask import TaskPool, TaskPoolConfig
from neotask.core.engine import EngineConfig
from neotask.executor import (
    AsyncExecutor, ThreadExecutor, ProcessExecutor,
    ClassExecutor, ExecutorFactory, ExecutorType,
    ExecutorNotFoundError, TaskExecutor, get_registry,
    ExecutorRegistry,
)
from neotask.executor.exceptions import ExecutionTimeoutError


@pytest.mark.asyncio
async def test_async_executor():
    async def my_task(data):
        return {"result": data["value"] * 2}

    executor = AsyncExecutor(my_task)
    result = await executor.execute({"value": 10})
    assert result == {"result": 20}


@pytest.mark.asyncio
async def test_async_executor_timeout():
    async def slow_task(data):
        await asyncio.sleep(2)
        return {"result": data["value"]}

    executor = AsyncExecutor(slow_task, timeout=0.5)

    with pytest.raises(ExecutionTimeoutError):
        await executor.execute({"value": 10})


@pytest.mark.asyncio
async def test_thread_executor():
    def sync_task(data):
        return {"result": data["value"] * 2}

    executor = ThreadExecutor(sync_task)
    result = await executor.execute({"value": 10})
    assert result == {"result": 20}


@pytest.mark.asyncio
async def test_process_executor():
    def cpu_task(data):
        # Simulate CPU-intensive work
        total = sum(range(data["value"]))
        return {"result": total}

    executor = ProcessExecutor(cpu_task)
    result = await executor.execute({"value": 1000})
    assert result["result"] == sum(range(1000))


@pytest.mark.asyncio
async def test_class_executor_async():
    class AsyncWorker:
        async def execute(self, data):
            return {"result": data["value"] * 2}

    executor = ClassExecutor(AsyncWorker())
    result = await executor.execute({"value": 10})
    assert result == {"result": 20}


@pytest.mark.asyncio
async def test_factory_auto_detect():
    async def async_func(data):
        return data

    def sync_func(data):
        return data

    class Worker:
        async def execute(self, data):
            return data

    # Auto-detect async function
    executor1 = ExecutorFactory.create(async_func)
    assert isinstance(executor1, AsyncExecutor)

    # Auto-detect sync function
    executor2 = ExecutorFactory.create(sync_func)
    assert isinstance(executor2, ThreadExecutor)

    # Auto-detect class instance
    executor3 = ExecutorFactory.create(Worker())
    assert isinstance(executor3, ClassExecutor)


@pytest.mark.asyncio
async def test_factory_manual_type():
    def sync_func(data):
        return data

    # Force create as process executor
    executor = ExecutorFactory.create(sync_func, executor_type=ExecutorType.PROCESS)
    assert isinstance(executor, ProcessExecutor)


class _RecordingExecutor(TaskExecutor):
    """测试用自定义执行器：记录构造参数并把执行选项回显到结果。"""

    def __init__(self, options=None, max_workers=None):
        self.options = options
        self.max_workers = max_workers

    async def execute(self, task_data):
        return {"options": self.options, "data": task_data}


def _recording_factory(func, *, options=None, max_workers=None):
    return _RecordingExecutor(options=options, max_workers=max_workers)


def test_factory_creates_registered_executor_with_options():
    get_registry().register("tests.recording", _recording_factory)
    executor = ExecutorFactory.create(
        lambda data: None,
        executor_type="tests.recording",
        executor_options={"backend": "x"},
        max_workers=2,
    )
    assert isinstance(executor, _RecordingExecutor)
    assert executor.options == {"backend": "x"}
    assert executor.max_workers == 2


def test_factory_unknown_registered_name_raises():
    with pytest.raises(ExecutorNotFoundError):
        ExecutorFactory.create(lambda data: None, executor_type="tests.does_not_exist")


def test_task_pool_builds_registered_executor_from_config():
    get_registry().register("tests.recording", _recording_factory)
    pool = TaskPool(
        config=TaskPoolConfig(
            storage_type="memory",
            executor_type="tests.recording",
            executor_options={"backend": "y"},
        )
    )
    assert isinstance(pool._executor, _RecordingExecutor)
    assert pool._executor.options == {"backend": "y"}


def test_registry_discovers_entry_points_idempotently(monkeypatch):
    class _FakeEntryPoint:
        name = "tests.fake"

        def load(self):
            return _recording_factory

    monkeypatch.setattr(
        "neotask.executor.registry._entry_points",
        lambda group: [_FakeEntryPoint()],
    )
    registry = ExecutorRegistry()
    assert registry.discover() == 1
    assert registry.get("tests.fake") is _recording_factory
    assert registry.discover() == 0


def test_registry_skips_broken_entry_points(monkeypatch):
    class _BrokenEntryPoint:
        name = "tests.broken"

        def load(self):
            raise ImportError("no such module")

    monkeypatch.setattr(
        "neotask.executor.registry._entry_points",
        lambda group: [_BrokenEntryPoint()],
    )
    registry = ExecutorRegistry()
    assert registry.discover() == 0
    assert registry.get("tests.broken") is None


def test_reference_factory_builds_process_executor():
    from neotask.executor.reference import create_reference_executor

    executor = create_reference_executor(
        _echo_for_executor, options={"use_cloudpickle": False}, max_workers=2
    )
    assert isinstance(executor, ProcessExecutor)


def test_task_pool_config_normalizes_executor_type_string():
    """字符串 executor_type 在配置入口归一化为枚举，避免下游身份比较失效"""
    assert TaskPoolConfig(executor_type="thread").executor_type is ExecutorType.THREAD
    assert TaskPoolConfig(executor_type="PROCESS").executor_type is ExecutorType.PROCESS


def test_task_pool_config_keeps_custom_executor_name():
    """自定义注册名在配置入口原样保留，存在性延后到执行器创建时校验"""
    assert TaskPoolConfig(executor_type="myorg.custom").executor_type == "myorg.custom"


def test_task_pool_config_normalizes_executor_type_assignment():
    """构造后再赋字符串同样归一化：内置名转枚举，自定义名原样保留"""
    config = TaskPoolConfig(storage_type="memory")
    config.executor_type = "thread"
    assert config.executor_type is ExecutorType.THREAD
    config.executor_type = "PROCESS"
    assert config.executor_type is ExecutorType.PROCESS
    config.executor_type = "myorg.custom"
    assert config.executor_type == "myorg.custom"


def test_task_pool_honors_late_executor_type_assignment():
    """后置赋值 "thread" 也必须落到线程执行器，而不是被包装成协程"""
    def sync_func(data):
        return data

    config = TaskPoolConfig(storage_type="memory")
    config.executor_type = "thread"
    pool = TaskPool(executor=sync_func, config=config)
    assert isinstance(pool._executor, ThreadExecutor)


def test_engine_config_normalizes_executor_type_assignment():
    """EngineConfig 与 TaskPoolConfig 口径一致"""
    config = EngineConfig()
    config.executor_type = "thread"
    assert config.executor_type is ExecutorType.THREAD
    config.executor_type = "myorg.custom"
    assert config.executor_type == "myorg.custom"


@pytest.mark.parametrize(
    "executor_type, expected_type",
    [
        ("thread", ThreadExecutor),
        ("process", ProcessExecutor),
        (ExecutorType.THREAD, ThreadExecutor),
    ],
)
def test_task_pool_honors_explicit_executor_type(executor_type, expected_type):
    """显式 thread/process 时同步函数应交给对应执行器，而不是包装成协程"""
    def sync_func(data):
        return data

    pool = TaskPool(
        executor=sync_func,
        config=TaskPoolConfig(storage_type="memory", executor_type=executor_type),
    )
    assert isinstance(pool._executor, expected_type)


def test_task_pool_default_async_keeps_sync_function_inline():
    """默认 async 模式保持原行为：同步函数包装后在事件循环内执行"""
    def sync_func(data):
        return data

    pool = TaskPool(
        executor=sync_func,
        config=TaskPoolConfig(storage_type="memory"),
    )
    assert isinstance(pool._executor, AsyncExecutor)


def test_task_pool_honors_class_executor_for_object():
    """显式 class 时带 execute() 的对象不应被包装成协程函数"""
    class Worker:
        async def execute(self, data):
            return data

    pool = TaskPool(
        executor=Worker(),
        config=TaskPoolConfig(storage_type="memory", executor_type="class"),
    )
    assert isinstance(pool._executor, ClassExecutor)


def test_task_pool_thread_executor_runs_off_event_loop():
    """thread 模式下任务实际运行在 worker 线程，而非 TaskPool 事件循环线程"""
    def sync_func(data):
        return {"thread": threading.current_thread().name}

    pool = TaskPool(
        executor=sync_func,
        config=TaskPoolConfig(storage_type="memory", executor_type="thread"),
    )
    pool.start()
    try:
        task_id = pool.submit({})
        result = pool.wait_for_result(task_id, timeout=10)
        assert result["thread"].startswith("neotask-worker")
    finally:
        pool.shutdown()


@pytest.mark.asyncio
async def test_thread_executor_shutdown_keeps_event_loop_responsive():
    release = threading.Event()
    started = threading.Event()

    def blocking_task(data):
        started.set()
        release.wait(5)
        return data

    executor = ThreadExecutor(blocking_task, max_workers=1)
    execution = asyncio.create_task(executor.execute({}))
    deadline = asyncio.get_running_loop().time() + 2
    while not started.is_set() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.005)
    assert started.is_set()

    ticks_at_release = []

    async def release_later():
        await asyncio.sleep(0.01)
        ticks_at_release.append(True)
        release.set()

    safety = threading.Timer(2, release.set)
    safety.daemon = True
    safety.start()
    releaser = asyncio.create_task(release_later())
    try:
        await asyncio.wait_for(executor.shutdown(), timeout=3)
        assert ticks_at_release == [True]
        assert await execution == {}
    finally:
        release.set()
        safety.cancel()
        await releaser
        await executor.shutdown()


@pytest.mark.asyncio
async def test_process_executor_shutdown_keeps_event_loop_responsive(monkeypatch):
    from neotask.executor.process_executor import ProcessExecutor

    started = threading.Event()
    release = threading.Event()
    ticks = []

    class BlockingPool:
        def shutdown(self, wait):
            started.set()
            release.wait(5)

    executor = object.__new__(ProcessExecutor)
    executor._executor = BlockingPool()
    executor._shutdown_task = None

    ticks_at_release = []

    async def release_later():
        for _ in range(3):
            await asyncio.sleep(0.01)
            ticks.append(True)
        ticks_at_release.append(len(ticks))
        release.set()

    safety = threading.Timer(2, release.set)
    safety.daemon = True
    safety.start()
    releaser = asyncio.create_task(release_later())
    try:
        await asyncio.wait_for(executor.shutdown(), timeout=3)
        assert started.is_set()
        assert ticks_at_release == [3]
    finally:
        release.set()
        safety.cancel()
        await releaser


@pytest.mark.asyncio
async def test_thread_executor_shutdown_survives_repeated_cancellation():
    release = threading.Event()
    started = threading.Event()
    shutdown_started = threading.Event()

    def blocking_task(data):
        started.set()
        release.wait(5)
        return data

    class BlockingPool(ThreadPoolExecutor):
        def shutdown(self, wait=True):
            shutdown_started.set()
            release.wait(5)
            super().shutdown(wait)

    executor = ThreadExecutor(blocking_task, max_workers=1)
    executor._executor = BlockingPool(max_workers=1)
    execution = asyncio.create_task(executor.execute({}))
    deadline = asyncio.get_running_loop().time() + 2
    while not started.is_set() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.005)
    assert started.is_set()

    shutdown = asyncio.create_task(executor.shutdown())
    safety = threading.Timer(2, release.set)
    safety.daemon = True
    safety.start()
    try:
        while not shutdown_started.is_set():
            await asyncio.sleep(0.005)
        shutdown.cancel()
        await asyncio.sleep(0)
        shutdown.cancel()
        assert not shutdown.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await shutdown
        assert executor._executor is None
        assert await execution == {}
        await executor.shutdown()
    finally:
        release.set()
        safety.cancel()
        await execution


@pytest.mark.asyncio
async def test_process_executor_shutdown_survives_repeated_cancellation():
    release = threading.Event()
    shutdown_started = threading.Event()

    class BlockingPool:
        def shutdown(self, wait):
            shutdown_started.set()
            release.wait(5)

    executor = object.__new__(ProcessExecutor)
    executor._executor = BlockingPool()
    executor._shutdown_task = None
    shutdown = asyncio.create_task(executor.shutdown())
    safety = threading.Timer(2, release.set)
    safety.daemon = True
    safety.start()
    try:
        while not shutdown_started.is_set():
            await asyncio.sleep(0.005)
        shutdown.cancel()
        await asyncio.sleep(0)
        shutdown.cancel()
        assert not shutdown.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await shutdown
        assert executor._executor is None
        await executor.shutdown()
    finally:
        release.set()
        safety.cancel()


def _echo_for_executor(data):
    return data


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "executor_type,pool_name,module_name",
    [
        (ThreadExecutor, "ThreadPoolExecutor", "neotask.executor.thread_executor"),
        (ProcessExecutor, "ProcessPoolExecutor", "neotask.executor.process_executor"),
    ],
)
async def test_execute_waits_for_in_progress_shutdown(
    executor_type, pool_name, module_name, monkeypatch
):
    shutdown_started = threading.Event()
    release_shutdown = threading.Event()

    class ImmediatePool:
        def submit(self, func, *args, **kwargs):
            if getattr(self, "closed", False):
                raise RuntimeError("cannot schedule new futures after shutdown")
            future = Future()
            future.set_result(func(*args, **kwargs))
            return future

    class ClosingPool(ImmediatePool):
        closed = False

        def shutdown(self, wait=True):
            self.closed = True
            shutdown_started.set()
            if not release_shutdown.wait(5):
                raise RuntimeError("timed out waiting to release shutdown")

    executor = executor_type(_echo_for_executor)
    closing_pool = ClosingPool()
    replacement_pool = ImmediatePool()
    executor._executor = closing_pool
    monkeypatch.setattr(
        f"{module_name}.{pool_name}", lambda **kwargs: replacement_pool
    )

    shutdown = asyncio.create_task(executor.shutdown())
    loop = asyncio.get_running_loop()
    assert await loop.run_in_executor(None, shutdown_started.wait, 5)

    execution = asyncio.create_task(executor.execute({"value": 1}))
    await asyncio.sleep(0)
    waited_for_shutdown = not execution.done()
    release_shutdown.set()
    outcomes = await asyncio.wait_for(
        asyncio.gather(shutdown, execution, return_exceptions=True),
        timeout=5,
    )

    assert waited_for_shutdown
    assert outcomes[0] is None
    assert outcomes[1] == {"value": 1}
    assert closing_pool.closed is True


@pytest.mark.asyncio
async def test_executor_shutdown():
    def sync_task(data):
        return data

    executor = ThreadExecutor(sync_task)
    await executor.execute({"test": "data"})
    await executor.shutdown()

    # Should be able to shutdown multiple times
    await executor.shutdown()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--asyncio-mode=auto"])
