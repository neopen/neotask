"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_periodic_dedupe.py
@Description: 周期任务 slot 去重与分组透传测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

from datetime import datetime, timedelta
from unittest.mock import AsyncMock, Mock

from neotask.common.exceptions import TaskAlreadyExistsError
from neotask.scheduler.periodic import PeriodicTaskManager
from neotask.storage.periodic import MemoryPeriodicStore


def _mock_pool():
    pool = Mock()
    pool.submit_async = AsyncMock(return_value="task_instance_123")
    pool.wait_for_result_async = AsyncMock(return_value={"result": "ok"})
    return pool


class TestPeriodicSlotDedupe:
    async def _manager(self, pool=None, store=None):
        return PeriodicTaskManager(pool or _mock_pool(), storage=store or MemoryPeriodicStore())

    async def test_execution_id_is_slot_deterministic_and_group_passed(self):
        pool = _mock_pool()
        manager = await self._manager(pool)
        task_id = await manager.create_interval(
            60, {"job": "sync"}, group="llm", task_id="PRD_TEST"
        )
        instance = manager._tasks[task_id]
        scheduled = datetime(2026, 1, 1, 12, 0, 0, 123456)
        instance.next_run = scheduled

        assert await manager._submit_once(task_id, instance) is True

        kwargs = pool.submit_async.call_args.kwargs
        assert kwargs["task_id"] == "PRD_PRD_TEST_20260101120000123456"
        assert kwargs["group"] == "llm"
        assert instance.run_count == 1
        assert instance.next_run > scheduled
        assert manager._stats["total_executions"] == 1

    async def test_conflict_is_claim_not_failure(self):
        pool = _mock_pool()
        pool.submit_async.side_effect = TaskAlreadyExistsError("dup")
        store = MemoryPeriodicStore()
        manager = await self._manager(pool, store)
        task_id = await manager.create_interval(
            60, {"job": "sync"}, task_id="PRD_CONFLICT"
        )
        instance = manager._tasks[task_id]
        instance.next_run = datetime.now() + timedelta(seconds=1)
        before = instance.next_run

        assert await manager._submit_once(task_id, instance) is True

        assert instance.run_count == 1
        assert instance.failed_count == 0
        assert instance.next_run > before
        assert manager._stats["claimed_elsewhere"] == 1
        assert manager._stats["last_conflict_at"] is not None
        assert manager._stats["total_executions"] == 0

    async def test_conflict_adopts_newer_stored_state(self):
        pool = _mock_pool()
        pool.submit_async.side_effect = TaskAlreadyExistsError("dup")
        store = MemoryPeriodicStore()
        manager = await self._manager(pool, store)
        task_id = await manager.create_interval(
            60, {"job": "sync"}, task_id="PRD_ADOPT"
        )
        instance = manager._tasks[task_id]
        instance.next_run = datetime(2026, 1, 1, 12, 0, 0)

        winner = manager._serialize_instance(instance)
        winner["run_count"] = 5
        winner["next_run"] = datetime(2026, 2, 1, 12, 0, 0).isoformat()
        await store.save_task(task_id, winner)

        await manager._submit_once(task_id, instance)

        adopted = manager._tasks[task_id]
        assert adopted.run_count == 5
        assert adopted.next_run == datetime(2026, 2, 1, 12, 0, 0)

    async def test_group_survives_serialization_roundtrip(self):
        store = MemoryPeriodicStore()
        manager = await self._manager(store=store)
        task_id = await manager.create_interval(
            60, {"job": "sync"}, group="crawl", task_id="PRD_GROUP"
        )

        restored = PeriodicTaskManager(_mock_pool(), storage=store)
        await restored._load_tasks()

        assert restored._tasks[task_id].definition.group == "crawl"
