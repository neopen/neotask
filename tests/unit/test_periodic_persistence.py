"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_periodic_persistence.py
@Description: 周期任务持久化测试（存储层往返 + 序列化 + 跨实例恢复）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/10/3
"""


import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, Mock

import pytest

from neotask import SchedulerConfig, TaskScheduler

from neotask.scheduler.periodic import PeriodicTaskManager
from neotask.models.schedule import MissedExecutionPolicy
from neotask.storage.periodic import (
    MemoryPeriodicStore,
    SQLitePeriodicStore,
    create_periodic_store,
)


def _mock_pool():
    pool = Mock()
    pool.submit_async = AsyncMock(return_value="task_instance_123")
    pool.wait_for_result_async = AsyncMock(return_value={"result": "ok"})
    return pool


class TestPeriodicStore:
    """周期任务存储层测试"""

    async def test_memory_store_task_roundtrip(self):
        store = MemoryPeriodicStore()
        await store.save_task("T1", {"task_id": "T1", "run_count": 3})
        loaded = await store.load_task("T1")
        assert loaded["run_count"] == 3

        all_tasks = await store.load_all_tasks()
        assert len(all_tasks) == 1

        await store.delete_task("T1")
        assert await store.load_task("T1") is None
        assert await store.load_all_tasks() == []

    async def test_memory_store_isolation(self):
        """内存存储应存副本，修改返回值不影响内部状态"""
        store = MemoryPeriodicStore()
        payload = {"task_id": "T1", "task_data": {"a": 1}}
        await store.save_task("T1", payload)
        got = await store.load_task("T1")
        got["task_data"]["a"] = 999
        again = await store.load_task("T1")
        assert again["task_data"]["a"] == 1

    async def test_sqlite_store_roundtrip(self, tmp_path):
        db = str(tmp_path / "periodic.db")
        store = SQLitePeriodicStore(db)
        await store.save_task("S1", {"task_id": "S1", "cron_expr": "* * * * *", "next_run": None})
        await store.save_task("S2", {"task_id": "S2", "interval_seconds": 30})

        # 新实例读取同一文件，验证真正落库
        store2 = SQLitePeriodicStore(db)
        all_tasks = await store2.load_all_tasks()
        ids = {t["task_id"] for t in all_tasks}
        assert ids == {"S1", "S2"}

        await store2.delete_task("S1")
        assert await store2.load_task("S1") is None
        await store.close()
        await store2.close()

    async def test_execution_history(self, tmp_path):
        db = str(tmp_path / "exec.db")
        store = SQLitePeriodicStore(db)
        for i in range(3):
            await store.save_execution(
                f"E{i}", {"execution_id": f"E{i}", "task_id": "T1", "scheduled_time": f"2026-01-0{i + 1}T00:00:00"}
            )
        history = await store.load_executions("T1", limit=2)
        assert len(history) == 2
        await store.close()

    async def test_factory_memory(self):
        store = create_periodic_store("memory")
        assert isinstance(store, MemoryPeriodicStore)

    async def test_factory_unknown(self):
        with pytest.raises(ValueError):
            create_periodic_store("unknown")


class TestSerializeDeserialize:
    """序列化 / 反序列化保真度测试"""

    async def test_interval_roundtrip(self):
        manager = PeriodicTaskManager(_mock_pool(), storage=None)
        await manager.start()
        task_id = await manager.create_interval(
            interval_seconds=120,
            task_data={"action": "sync", "payload": [1, 2, 3]},
            name="interval_task",
            priority=1,
            max_runs=5,
            missed_policy=MissedExecutionPolicy.CATCH_UP,
        )
        instance = manager._tasks[task_id]
        payload = manager._serialize_instance(instance)
        restored = manager._deserialize_instance(payload)

        assert restored is not None
        assert restored.task_id == task_id
        assert restored.definition.task_data == {"action": "sync", "payload": [1, 2, 3]}
        assert restored.definition.interval_seconds == 120
        assert restored.definition.max_runs == 5
        assert restored.definition.missed_policy == MissedExecutionPolicy.CATCH_UP
        assert restored.next_run == instance.next_run
        await manager.stop(graceful=False)

    async def test_cron_rebuilds_cron_obj(self):
        manager = PeriodicTaskManager(_mock_pool(), storage=None)
        await manager.start()
        task_id = await manager.create_cron(
            cron_expr="0 9 * * *",
            task_data={"action": "report"},
            name="daily",
        )
        instance = manager._tasks[task_id]
        restored = manager._deserialize_instance(manager._serialize_instance(instance))

        assert restored.definition.cron_expr == "0 9 * * *"
        assert restored.definition.cron_obj is not None
        # cron_obj 可正常计算下一次执行时间
        assert restored.definition.cron_obj.next() is not None
        await manager.stop(graceful=False)


class TestManagerRestoreAcrossInstances:
    """端到端：一个实例持久化，另一个实例启动时恢复"""

    async def test_restore_from_shared_store(self):
        store = MemoryPeriodicStore()

        manager1 = PeriodicTaskManager(_mock_pool(), storage=store)
        manager1._scan_interval = 1000  # 避免测试期间真正触发执行
        await manager1.start()
        task_id = await manager1.create_interval(
            interval_seconds=60,
            task_data={"action": "persist_me"},
            name="to_restore",
        )
        # create_interval 内部已调用 _save_task 落库
        assert await store.load_task(task_id) is not None
        await manager1.stop(graceful=True)

        manager2 = PeriodicTaskManager(_mock_pool(), storage=store)
        manager2._scan_interval = 1000
        await manager2.start()  # start() 内部 _load_tasks 恢复
        assert task_id in manager2._tasks
        restored = manager2._tasks[task_id]
        assert restored.definition.task_data == {"action": "persist_me"}
        assert await manager2.get_task(task_id) is not None
        await manager2.stop(graceful=False)

    async def test_deleted_task_not_restored(self):
        store = MemoryPeriodicStore()
        manager1 = PeriodicTaskManager(_mock_pool(), storage=store)
        manager1._scan_interval = 1000
        await manager1.start()
        keep = await manager1.create_interval(interval_seconds=60, task_data={"a": 1}, task_id="keep")
        drop = await manager1.create_interval(interval_seconds=60, task_data={"b": 2}, task_id="drop")
        await manager1.delete_task(drop)
        await manager1.stop(graceful=True)

        manager2 = PeriodicTaskManager(_mock_pool(), storage=store)
        manager2._scan_interval = 1000
        await manager2.start()
        assert keep in manager2._tasks
        assert drop not in manager2._tasks
        await manager2.stop(graceful=False)



class TestPeriodicPersistenceRaces:
    """删除、重建与旧实例保存竞争时，存储必须收敛到最新生命周期。"""

    async def test_delete_wins_over_inflight_save(self):
        store = MemoryPeriodicStore()
        manager = PeriodicTaskManager(_mock_pool(), storage=store)
        task_id = await manager.create_interval(60, {"version": "old"}, task_id="same")
        instance = manager._tasks[task_id]
        save_started = asyncio.Event()
        release_save = asyncio.Event()
        real_save = store.save_task

        async def blocked_save(task_id, payload):
            save_started.set()
            await release_save.wait()
            await real_save(task_id, payload)

        store.save_task = blocked_save
        save = asyncio.create_task(manager._save_task(instance))
        await asyncio.wait_for(save_started.wait(), timeout=1)
        delete = asyncio.create_task(manager.delete_task(task_id))
        await asyncio.sleep(0)
        release_save.set()
        await asyncio.gather(save, delete)

        assert await store.load_task(task_id) is None

    async def test_replacement_save_cannot_be_overwritten_by_stale_instance(self):
        store = MemoryPeriodicStore()
        manager = PeriodicTaskManager(_mock_pool(), storage=store)
        task_id = await manager.create_interval(60, {"version": "old"}, task_id="same")
        old_instance = manager._tasks[task_id]
        save_started = asyncio.Event()
        release_save = asyncio.Event()
        real_save = store.save_task
        save_calls = 0

        async def blocked_save(task_id, payload):
            nonlocal save_calls
            save_calls += 1
            if save_calls == 1:
                save_started.set()
                await release_save.wait()
            await real_save(task_id, payload)

        store.save_task = blocked_save
        stale_save = asyncio.create_task(manager._save_task(old_instance))
        await asyncio.wait_for(save_started.wait(), timeout=1)
        replacement = asyncio.create_task(
            manager.create_interval(60, {"version": "new"}, task_id=task_id)
        )
        await asyncio.sleep(0)
        release_save.set()
        await asyncio.gather(stale_save, replacement)

        payload = await store.load_task(task_id)
        assert payload is not None
        assert payload["task_data"] == {"version": "new"}

    async def test_recreated_task_survives_delayed_delete(self):
        store = MemoryPeriodicStore()
        manager = PeriodicTaskManager(_mock_pool(), storage=store)
        task_id = await manager.create_interval(60, {"version": "old"}, task_id="same")
        delete_started = asyncio.Event()
        release_delete = asyncio.Event()
        real_delete = store.delete_task

        async def blocked_delete(task_id):
            delete_started.set()
            await release_delete.wait()
            await real_delete(task_id)

        store.delete_task = blocked_delete
        delete = asyncio.create_task(manager.delete_task(task_id))
        await asyncio.wait_for(delete_started.wait(), timeout=1)
        recreate = asyncio.create_task(
            manager.create_interval(60, {"version": "new"}, task_id=task_id)
        )
        await asyncio.sleep(0)
        release_delete.set()
        await asyncio.gather(delete, recreate)

        payload = await store.load_task(task_id)
        assert payload is not None
        assert payload["task_data"] == {"version": "new"}

    async def test_delete_waiter_does_not_remove_replacement(self):
        store = MemoryPeriodicStore()
        manager = PeriodicTaskManager(_mock_pool(), storage=store)
        task_id = await manager.create_interval(60, {"version": "old"}, task_id="same")
        old_instance = manager._tasks[task_id]
        save_started = asyncio.Event()
        release_save = asyncio.Event()
        real_save = store.save_task

        async def blocked_save(task_id, payload):
            save_started.set()
            await release_save.wait()
            await real_save(task_id, payload)

        store.save_task = blocked_save
        save = asyncio.create_task(manager._save_task(old_instance))
        await asyncio.wait_for(save_started.wait(), timeout=1)
        delete = asyncio.create_task(manager.delete_task(task_id))
        replacement = asyncio.create_task(
            manager.create_interval(60, {"version": "new"}, task_id=task_id)
        )

        for _ in range(100):
            with manager._persistence_locks_guard:
                entry = manager._persistence_locks.get(task_id)
                waiting = entry is not None and entry[1] == 3
            if waiting:
                break
            await asyncio.sleep(0.001)
        else:
            pytest.fail("delete and replacement did not queue behind the save")

        release_save.set()
        deleted, _ = await asyncio.gather(delete, replacement)
        await save

        assert deleted is False
        assert manager._tasks[task_id] is not old_instance
        payload = await store.load_task(task_id)
        assert payload is not None
        assert payload["task_data"] == {"version": "new"}

    async def test_persistence_wait_does_not_occupy_default_executor(self):
        manager = PeriodicTaskManager(_mock_pool(), storage=MemoryPeriodicStore())
        loop = asyncio.get_running_loop()
        executor = ThreadPoolExecutor(max_workers=1)
        loop.set_default_executor(executor)
        waiter = None
        try:
            async with manager._persistence_guard("same"):
                async def wait_for_guard():
                    async with manager._persistence_guard("same"):
                        pass

                waiter = asyncio.create_task(wait_for_guard())
                await asyncio.sleep(0.01)
                result = loop.run_in_executor(None, lambda: 42)
                assert await asyncio.wait_for(result, timeout=0.5) == 42
            await waiter
        finally:
            if waiter is not None and not waiter.done():
                await waiter
            executor.shutdown(wait=True)



def _identity_executor(task_data):
    """同步 executor：只回显数据，周期任务测试中不真正执行"""
    return {"result": task_data}


class TestSchedulerPersistenceDefaults:
    """TaskScheduler 周期任务持久化的默认行为与降级告警"""

    def test_persistence_enabled_by_default(self):
        """持久化默认开启，避免用户按默认配置注册周期任务后重启即丢"""
        assert SchedulerConfig().enable_persistence is True

    def test_durable_config_does_not_warn(self, caplog, tmp_path):
        """sqlite + enable_persistence 时应保持安静"""
        scheduler = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig.sqlite(str(tmp_path / "sched.db")),
        )
        try:
            with caplog.at_level(logging.WARNING, logger="NeoTask"):
                scheduler.submit_interval(
                    {"action": "report"},
                    interval_seconds=3600,
                    run_immediately=False,
                )
            assert not any(
                "LOST after restart" in record.getMessage()
                for record in caplog.records
            )
        finally:
            scheduler.shutdown(graceful=False)

    def test_memory_storage_warns_about_restart_loss(self, caplog):
        """memory 存储下注册周期任务必须明确告警，而不是静默丢失"""
        scheduler = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig(storage_type="memory"),
        )
        try:
            with caplog.at_level(logging.WARNING, logger="NeoTask"):
                scheduler.submit_interval(
                    {"action": "ping"},
                    interval_seconds=3600,
                    run_immediately=False,
                )
            messages = [record.getMessage() for record in caplog.records]
            assert any("LOST after restart" in message for message in messages)
            assert any("storage_type='memory'" in message for message in messages)
        finally:
            scheduler.shutdown(graceful=False)

    def test_persistence_disabled_warns(self, caplog, tmp_path):
        """显式关闭持久化时同样给出降级警告"""
        scheduler = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig(
                storage_type="sqlite",
                sqlite_path=str(tmp_path / "sched.db"),
                enable_persistence=False,
            ),
        )
        try:
            with caplog.at_level(logging.WARNING, logger="NeoTask"):
                scheduler.submit_cron({"action": "report"}, "0 9 * * *")
            assert any(
                "enable_persistence=False" in record.getMessage()
                for record in caplog.records
            )
        finally:
            scheduler.shutdown(graceful=False)

    def test_sqlite_periodic_task_survives_restart(self, tmp_path):
        """同一个 sqlite 文件上重建调度器，周期任务应被自动恢复"""
        db_path = str(tmp_path / "scheduler.db")
        task_id = "PRD_test_restore"

        scheduler1 = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig.sqlite(db_path),
        )
        try:
            scheduler1.start()
            scheduler1.submit_interval(
                {"action": "report"},
                interval_seconds=3600,
                task_id=task_id,
                run_immediately=False,
                name="nightly",
            )
        finally:
            scheduler1.shutdown(graceful=False)

        scheduler2 = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig.sqlite(db_path),
        )
        try:
            scheduler2.start()
            restored = scheduler2.get_periodic_task(task_id)
            assert restored is not None
            assert restored["name"] == "nightly"
            assert restored["interval_seconds"] == 3600
        finally:
            scheduler2.shutdown(graceful=False)



class TestPeriodicShutdownSummary:
    def test_durable_periodic_shutdown_summary_is_informational(
            self, caplog, tmp_path):
        scheduler = TaskScheduler(
            executor=_identity_executor,
            config=SchedulerConfig.sqlite(str(tmp_path / "shutdown.db")),
        )
        try:
            scheduler.start()
            scheduler.submit_interval(
                {"action": "report"},
                interval_seconds=3600,
                run_immediately=False,
            )
            with caplog.at_level(logging.INFO, logger="NeoTask"):
                scheduler.shutdown(graceful=False)
            summaries = [
                record for record in caplog.records
                if "Shutdown summary" in record.getMessage()
                and "periodic" in record.getMessage()
            ]
            assert summaries, caplog.text
            assert any(
                record.levelno == logging.INFO
                and "persisted" in record.getMessage()
                for record in summaries
            )
            assert all(
                "not executed" not in record.getMessage()
                for record in summaries
            )
        finally:
            scheduler.shutdown(graceful=False)
