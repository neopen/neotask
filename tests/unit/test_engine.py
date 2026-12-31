"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_engine.py
@Description: TaskEngine 单元测试 - checkpoint 仓储注入路径（显式注入、
             自动创建、关闭）与任务执行
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/15
"""

import asyncio
import time

import pytest

from neotask import save_checkpoint
from neotask.common.exceptions import InvalidPriorityError, InvalidTaskFieldError
from neotask.core.engine import EngineConfig, TaskEngine
from neotask.models.config import StorageType
from neotask.storage.memory import (
    MemoryCheckpointRepository,
    MemoryQueueRepository,
    MemoryTaskRepository,
)


def test_engine_available_from_package_root():
    """文档承诺的 from neotask import TaskEngine, EngineConfig 必须可用"""
    from neotask import EngineConfig as RootEngineConfig
    from neotask import TaskEngine as RootTaskEngine

    assert RootTaskEngine is TaskEngine
    assert RootEngineConfig is EngineConfig


class _ClosingRepo(MemoryCheckpointRepository):
    def __init__(self):
        super().__init__()
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class TestTaskEngineCheckpointRepo:
    async def test_injected_repo_is_used_by_engine(self):
        repo = MemoryCheckpointRepository()
        seen = {}

        async def work(data):
            seen["saved"] = await save_checkpoint({"step": 1})
            return {"ok": True}

        engine = TaskEngine(EngineConfig(executor_func=work), checkpoint_repo=repo)
        await engine.start()
        try:
            assert engine._checkpoint_repo is repo
            assert engine._lifecycle_manager.checkpoint_enabled

            task_id = await engine.submit({"job": "inject"}, task_id="TSK_ENGINE_INJECT")
            assert await engine.wait(task_id, timeout=10) == {"ok": True}

            assert seen["saved"] is True
            record = await repo.load_latest(task_id)
            assert record is not None
            assert record.version == 1
            assert record.state == {"step": 1}
        finally:
            await engine.stop()

    async def test_enabled_config_auto_creates_repo(self):
        engine = TaskEngine(EngineConfig())
        await engine.start()
        try:
            assert isinstance(engine._checkpoint_repo, MemoryCheckpointRepository)
            assert engine._lifecycle_manager.checkpoint_enabled
        finally:
            await engine.stop()

    async def test_disabled_config_leaves_repo_empty(self):
        async def work(data):
            assert await save_checkpoint({"step": 1}) is False
            return {"ok": True}

        engine = TaskEngine(EngineConfig(executor_func=work, enable_checkpoint=False))
        await engine.start()
        try:
            assert engine._checkpoint_repo is None
            assert not engine._lifecycle_manager.checkpoint_enabled

            task_id = await engine.submit({"job": "disabled"})
            assert await engine.wait(task_id, timeout=10) == {"ok": True}
        finally:
            await engine.stop()

    async def test_injected_repo_closed_on_stop(self):
        repo = _ClosingRepo()
        engine = TaskEngine(EngineConfig(), checkpoint_repo=repo)
        await engine.start()
        await engine.stop()

        assert repo.closed is True


class TestTaskEngineContextManager:
    async def test_async_with_starts_and_stops_engine(self):
        async def work(data):
            return {"ok": data["x"]}

        engine = TaskEngine(EngineConfig(
            executor_func=work,
            enable_metrics=False,
            enable_checkpoint=False,
        ))
        async with engine as entered:
            assert entered is engine
            assert engine.is_running is True
            task_id = await engine.submit({"x": 1})
            assert await engine.wait(task_id, timeout=10) == {"ok": 1}
        assert engine.is_running is False


class TestTaskEngineStop:
    async def test_cancelled_stop_can_be_retried_until_cleanup_finishes(self):
        shutdown_started = asyncio.Event()
        release_shutdown = asyncio.Event()

        class BlockingExecutor:
            def __init__(self):
                self.closed = False

            async def shutdown(self):
                shutdown_started.set()
                await release_shutdown.wait()
                self.closed = True

        engine = TaskEngine(EngineConfig(enable_metrics=False, enable_checkpoint=False))
        await engine.start()
        executor = BlockingExecutor()
        engine._executor = executor
        stop = asyncio.create_task(engine.stop())
        await asyncio.wait_for(shutdown_started.wait(), timeout=5)

        stop.cancel()
        await asyncio.sleep(0)
        stop.cancel()
        assert not stop.done()
        assert engine._initialized is True
        assert executor.closed is False

        retry = asyncio.create_task(engine.stop())
        release_shutdown.set()
        await asyncio.wait_for(retry, timeout=5)
        with pytest.raises(asyncio.CancelledError):
            await stop
        assert executor.closed is True
        assert engine._initialized is False
        assert engine.is_running is False

    @pytest.mark.asyncio
    async def test_stop_during_initialize_waits_for_start(self, monkeypatch):
        initialize_started = asyncio.Event()
        release_initialize = asyncio.Event()

        class BlockingRepo(MemoryTaskRepository):
            async def ensure_ready(self):
                initialize_started.set()
                await release_initialize.wait()

        async def init_storage():
            engine._task_repo = BlockingRepo()
            engine._queue_repo = MemoryQueueRepository()

        engine = TaskEngine(EngineConfig(
            enable_metrics=False,
            enable_checkpoint=False,
        ))
        monkeypatch.setattr(engine, "_init_storage", init_storage)
        start = asyncio.create_task(engine.start())
        await asyncio.wait_for(initialize_started.wait(), timeout=2)
        stop = asyncio.create_task(engine.stop())
        await asyncio.sleep(0)
        stopped_early = stop.done()

        release_initialize.set()
        await asyncio.wait_for(asyncio.gather(start, stop), timeout=5)
        try:
            assert not stopped_early
            assert engine._initialized is False
            assert engine.is_running is False
        finally:
            if engine._initialized:
                await engine.stop()

    @pytest.mark.asyncio
    async def test_concurrent_start_waits_for_first_start(self, monkeypatch):
        bus_started = asyncio.Event()
        release_bus = asyncio.Event()
        engine = TaskEngine(EngineConfig(
            enable_metrics=False,
            enable_checkpoint=False,
        ))
        await engine.initialize()
        original_start = engine._event_bus.start

        async def blocking_start():
            bus_started.set()
            await release_bus.wait()
            await original_start()

        monkeypatch.setattr(engine._event_bus, "start", blocking_start)
        first = asyncio.create_task(engine.start())
        await asyncio.wait_for(bus_started.wait(), timeout=2)
        second = asyncio.create_task(engine.start())
        await asyncio.sleep(0)
        returned_early = second.done()

        release_bus.set()
        await asyncio.wait_for(asyncio.gather(first, second), timeout=5)
        try:
            assert not returned_early
            assert engine.is_running is True
        finally:
            await engine.stop()


class TestTaskEngineRestart:
    async def test_sqlite_restores_prefetched_pending_task(self, tmp_path):
        async def work(data):
            return data

        config = EngineConfig(
            storage_type=StorageType.SQLITE,
            sqlite_path=str(tmp_path / "engine-restore.db"),
            executor_func=work,
            enable_metrics=False,
            enable_checkpoint=False,
        )
        first = TaskEngine(config)
        await first.start()
        try:
            await first._queue_scheduler.pause()
            task_id = await first.submit({"x": 1})
            await first._queue_scheduler.clear()
            assert (await first.get_task(task_id))["status"] == "pending"
        finally:
            await first.stop(graceful=False)

        recovered = TaskEngine(config)
        await recovered.start()
        try:
            assert await recovered.wait(task_id, timeout=10) == {"x": 1}
        finally:
            await recovered.stop()

    async def test_stop_start_rebuilds_closed_components(self):
        async def work(data):
            return data

        engine = TaskEngine(EngineConfig(
            executor_func=work,
            enable_metrics=False,
            enable_checkpoint=False,
        ))
        await engine.start()
        try:
            first = await engine.submit({"run": 1})
            assert await engine.wait(first, timeout=5) == {"run": 1}
        finally:
            await engine.stop()

        await engine.start()
        try:
            assert engine._queue_scheduler._disabled is False
            second = await engine.submit({"run": 2})
            assert await engine.wait(second, timeout=5) == {"run": 2}
        finally:
            await engine.stop()


class TestTaskEngineStats:
    async def test_get_stats_running_is_task_count(self):
        """get_stats()["running"] 是运行中任务数，与 TaskPool 口径一致；
        引擎开关状态看 is_running"""
        started = asyncio.Event()
        release = asyncio.Event()

        async def work(data):
            started.set()
            await release.wait()
            return {"ok": True}

        engine = TaskEngine(EngineConfig(executor_func=work))
        await engine.start()
        try:
            stats = await engine.get_stats()
            assert stats["running"] == 0
            assert stats["is_running"] is True

            task_id = await engine.submit({"job": "block"})
            await asyncio.wait_for(started.wait(), timeout=5)

            stats = await engine.get_stats()
            assert stats["running"] == 1
            assert stats["is_running"] is True

            release.set()
            assert await engine.wait(task_id, timeout=10) == {"ok": True}

            deadline = time.time() + 5
            while time.time() < deadline:
                stats = await engine.get_stats()
                if stats["running"] == 0:
                    break
                await asyncio.sleep(0.01)
            assert stats["running"] == 0
            assert stats["is_running"] is True
        finally:
            release.set()
            await engine.stop()

        assert engine.is_running is False


class TestTaskEngineBatchValidation:
    @pytest.mark.parametrize(
        "bad_second",
        [
            {"data": {"a": 2}, "max_cost": 1.0, "max_retries": "x"},
            {"data": {"a": 2}, "max_cost": 1.0, "priority": 99},
            {"data": {"a": 2}, "max_cost": 1.0, "ttl": 0},
            {"data": {"a": 2}, "max_cost": 1.0, "metadata": 123},
        ],
    )
    async def test_submit_batch_rejects_invalid_later_entry_without_partial(
        self, bad_second
    ):
        """后续条目字段非法时，前面条目也不得被创建。"""
        async def echo(data):
            return data

        engine = TaskEngine(EngineConfig(executor_func=echo))
        await engine.start()
        try:
            with pytest.raises((InvalidTaskFieldError, InvalidPriorityError)):
                await engine.submit_batch([
                    {"data": {"a": 1}, "max_cost": 1.0},
                    bad_second,
                ])
            await asyncio.sleep(0.05)
            stats = await engine._lifecycle_manager.get_task_stats()
            assert stats.total == 0
        finally:
            await engine.stop()
