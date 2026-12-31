"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_submit_many.py
@Description: 批量提交（submit_many / save_batch / push_batch）测试
"""

import os
from uuid import uuid4

import pytest

from neotask.api.task_pool import TaskPool, TaskPoolConfig
from neotask.common.constants import redis_key
from neotask.common.exceptions import (
    BatchSubmitError,
    InvalidTaskFieldError,
    QueueFullError,
)
from neotask.models.task import BatchSubmitResult, Task, TaskPriority, TaskStatus
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.memory import MemoryQueueRepository, MemoryTaskRepository
from neotask.storage.sqlite import SQLiteQueueRepository, SQLiteTaskRepository


async def echo_executor(data):
    """回显执行器"""
    return data


class TestRepositoryBatch:
    """仓储层批量接口"""

    @pytest.mark.asyncio
    async def test_memory_save_batch_skips_duplicates(self):
        repo = MemoryTaskRepository()
        tasks = [Task(task_id=f"m-{i}", data={"i": i}) for i in range(3)]
        assert await repo.save_batch(tasks) == ["m-0", "m-1", "m-2"]

        # 重复提交同一批任务：应全部跳过，不覆盖已有记录
        assert await repo.save_batch(tasks) == []
        assert await repo.get("m-0") is not None

    @pytest.mark.asyncio
    async def test_memory_push_batch(self):
        repo = MemoryQueueRepository()
        items = [(f"q-{i}", TaskPriority.NORMAL.value) for i in range(3)]
        assert await repo.push_batch(items) == 3
        assert await repo.size() == 3

    @pytest.mark.asyncio
    async def test_sqlite_save_batch_skips_duplicates(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "batch.db"))
        tasks = [Task(task_id=f"s-{i}", data={"i": i}) for i in range(3)]
        assert await repo.save_batch(tasks) == ["s-0", "s-1", "s-2"]

        # 已存在任务不覆盖
        assert await repo.save_batch(tasks) == []
        stored = await repo.get("s-0")
        assert stored is not None and stored.data == {"i": 0}
        await repo.close()

    @pytest.mark.asyncio
    async def test_sqlite_save_batch_rolls_back_on_write_failure(self, tmp_path):
        """单事务：中途写入失败时整批回滚，不留下已写入的半批任务"""
        repo = SQLiteTaskRepository(str(tmp_path / "batch_rollback.db"))
        await repo._ensure_init()
        await repo._conn.execute("""
            CREATE TRIGGER fail_on_bad BEFORE INSERT ON tasks
            WHEN NEW.task_id = 'bad'
            BEGIN
                SELECT RAISE(ABORT, 'forced failure');
            END
        """)
        await repo._conn.commit()

        tasks = [
            Task(task_id="ok-1", data={"i": 1}),
            Task(task_id="ok-2", data={"i": 2}),
            Task(task_id="bad", data={"i": 3}),
        ]
        with pytest.raises(Exception):
            await repo.save_batch(tasks)

        assert await repo.get("ok-1") is None
        assert await repo.get("ok-2") is None
        assert await repo.get("bad") is None
        await repo.close()

    @pytest.mark.asyncio
    async def test_memory_save_if_absent(self):
        repo = MemoryTaskRepository()
        assert await repo.save_if_absent(Task(task_id="m-absent", data={"i": 1})) is True
        # 重复创建：返回 False 且不覆盖已有数据
        assert await repo.save_if_absent(Task(task_id="m-absent", data={"i": 2})) is False
        stored = await repo.get("m-absent")
        assert stored is not None and stored.data == {"i": 1}

    @pytest.mark.asyncio
    async def test_sqlite_save_if_absent(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "absent.db"))
        assert await repo.save_if_absent(Task(task_id="s-absent", data={"i": 1})) is True
        assert await repo.save_if_absent(Task(task_id="s-absent", data={"i": 2})) is False
        stored = await repo.get("s-absent")
        assert stored is not None and stored.data == {"i": 1}
        await repo.close()

    @pytest.mark.asyncio
    async def test_redis_save_if_absent(self):
        pytest.importorskip("redis")
        import redis as redis_lib

        from neotask.storage.redis import RedisTaskRepository

        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/14")
        try:
            redis_lib.Redis.from_url(redis_url, decode_responses=True).ping()
        except Exception as exc:  # noqa: BLE001
            pytest.skip(f"redis unavailable: {exc}")

        repo = RedisTaskRepository(redis_url)
        try:
            assert await repo.save_if_absent(Task(task_id="r-absent", data={"i": 1})) is True
            assert await repo.save_if_absent(Task(task_id="r-absent", data={"i": 2})) is False
            stored = await repo.get("r-absent")
            assert stored is not None and stored.data == {"i": 1}
        finally:
            await repo.delete("r-absent")

    @pytest.mark.asyncio
    async def test_redis_submit_fast_path(self):
        """Redis 单条 Lua：查重 + 写任务 + 入队一次完成"""
        pytest.importorskip("redis")
        import redis as redis_lib

        from neotask.common.exceptions import TaskAlreadyExistsError
        from neotask.storage.redis import RedisQueueRepository, RedisTaskRepository

        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/15")
        try:
            client = redis_lib.Redis.from_url(redis_url, decode_responses=True)
            client.ping()
        except Exception as exc:  # noqa: BLE001
            pytest.skip(f"redis unavailable: {exc}")

        task_repo = RedisTaskRepository(redis_url)
        queue_repo = RedisQueueRepository(redis_url)
        await queue_repo.remove("r-fast")
        await queue_repo.remove("r-full")
        await task_repo.delete("r-fast")
        await task_repo.delete("r-full")

        task = Task(task_id="r-fast", data={"i": 1}, priority=TaskPriority.HIGH)
        assert await task_repo.save_if_absent_and_enqueue(task, 100) is True
        assert await queue_repo.pop(10) == ["r-fast"]

        # 重复 task_id：不覆盖、不入队
        clone = Task(task_id="r-fast", data={"i": 2})
        with pytest.raises(TaskAlreadyExistsError):
            await task_repo.save_if_absent_and_enqueue(clone, 100)
        stored = await task_repo.get("r-fast")
        assert stored is not None and stored.data == {"i": 1}

        # 队列已满：任务仍写入存储，但返回 False（由调用方标记失败）
        full = Task(task_id="r-full", data={"i": 3})
        assert await task_repo.save_if_absent_and_enqueue(full, 0) is False
        assert await queue_repo.pop(10) == []
        await task_repo.delete("r-fast")
        await task_repo.delete("r-full")

    @pytest.mark.asyncio
    async def test_sqlite_non_positive_pop_and_peek_preserve_queue(self, tmp_path):
        repo = SQLiteQueueRepository(str(tmp_path / "nonpositive.db"))
        try:
            await repo.push("kept", TaskPriority.NORMAL.value)
            assert await repo.pop(0) == []
            assert await repo.pop(-1) == []
            assert await repo.peek(0) == []
            assert await repo.peek(-1) == []
            assert await repo.size() == 1
            assert await repo.pop() == ["kept"]
        finally:
            await repo.close()

    @pytest.mark.asyncio
    async def test_sqlite_concurrent_legacy_queue_upgrade(self, tmp_path):
        import asyncio
        import sqlite3

        db = tmp_path / "legacy-queue.db"
        conn = sqlite3.connect(str(db))
        try:
            conn.execute(
                "CREATE TABLE queue (task_id TEXT PRIMARY KEY, "
                "priority INTEGER NOT NULL, created_at TEXT NOT NULL)"
            )
            conn.commit()
        finally:
            conn.close()

        repos = [
            SQLiteQueueRepository(str(db)),
            SQLiteQueueRepository(str(db)),
        ]
        try:
            await asyncio.gather(*(repo._ensure_init() for repo in repos))
            await repos[0].push("upgraded", TaskPriority.NORMAL.value)
            assert await repos[1].pop() == ["upgraded"]
        finally:
            for repo in repos:
                await repo.close()

    @pytest.mark.asyncio
    async def test_redis_delayed_priority_survives_promotion(self):
        import asyncio

        from neotask.storage.redis import RedisQueueRepository

        redis_lib = pytest.importorskip("redis")

        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/14")
        try:
            client = redis_lib.Redis.from_url(redis_url, decode_responses=True)
            client.ping()
        except Exception as exc:
            pytest.skip(f"redis unavailable: {exc}")

        repo = RedisQueueRepository(redis_url)
        ids = ["delayed-critical-regression", "normal-regression"]
        try:
            for task_id in ids:
                await repo.remove(task_id)
            await repo.push(ids[0], TaskPriority.CRITICAL.value, delay=0.01)
            await repo.push(ids[1], TaskPriority.NORMAL.value)
            await asyncio.sleep(0.03)

            assert await repo.pop(0) == []
            assert await repo.pop(-1) == []
            assert await repo.size() == 2
            assert await repo.pop(2) == ids
            assert await repo.delayed_size() == 0
        finally:
            for task_id in ids:
                await repo.remove(task_id)
            await repo.close()

    @pytest.mark.asyncio
    async def test_sqlite_push_batch(self, tmp_path):
        repo = SQLiteQueueRepository(str(tmp_path / "batch.db"))
        items = [(f"sq-{i}", TaskPriority.HIGH.value) for i in range(3)]
        assert await repo.push_batch(items) == 3
        assert await repo.size() == 3
        await repo.close()

    @pytest.mark.asyncio
    async def test_queue_scheduler_push_batch_respects_capacity(self):
        scheduler = QueueScheduler(queue_repo=None, max_size=2)
        results = await scheduler.push_batch([
            ("c-0", TaskPriority.NORMAL.value, 0),
            ("c-1", TaskPriority.NORMAL.value, 0),
            ("c-2", TaskPriority.NORMAL.value, 0),
        ])
        assert results == [True, True, False]
        assert await scheduler.size() == 2

    @pytest.mark.asyncio
    async def test_sqlite_persistent_delayed_capacity_and_stats(self, tmp_path):
        repo = SQLiteQueueRepository(str(tmp_path / "delayed-capacity.db"))
        scheduler = QueueScheduler(queue_repo=repo, max_size=1)
        try:
            assert await scheduler.push("late", TaskPriority.NORMAL.value, delay=60)
            assert await scheduler.size() == 1
            assert await scheduler.priority_size() == 0
            assert await scheduler.delayed_size() == 1
            stats = await scheduler.get_stats()
            assert stats.priority_queue_size == 0
            assert stats.delayed_queue_size == 1
            assert stats.total_size == 1
            detailed = await scheduler.get_detailed_stats()
            assert detailed["priority_queue"]["size"] == 0
            assert detailed["delayed_queue"]["size"] == 1
            assert await scheduler.push("now", TaskPriority.HIGH.value) is False
            assert await scheduler.pop() == []
            assert await scheduler.contains("late") is True

            assert await scheduler.drain_delayed() == 1
            assert await scheduler.size() == 1
            assert await scheduler.priority_size() == 1
            assert await scheduler.delayed_size() == 0
            assert await scheduler.pop() == ["late"]
        finally:
            await repo.close()

    @pytest.mark.asyncio
    async def test_sqlite_batch_delayed_tasks_use_persistent_queue(self, tmp_path):
        repo = SQLiteQueueRepository(str(tmp_path / "delayed-batch.db"))
        scheduler = QueueScheduler(queue_repo=repo, max_size=2)
        try:
            results = await scheduler.push_batch([
                ("late-0", TaskPriority.HIGH.value, 60),
                ("late-1", TaskPriority.NORMAL.value, 60),
                ("overflow", TaskPriority.NORMAL.value, 0),
            ])
            assert results == [True, True, False]
            assert await scheduler.size() == 2
            assert await scheduler.delayed_size() == 2
            assert await repo.contains("late-0") is True
            assert await repo.contains("late-1") is True
        finally:
            await repo.close()


class TestSubmitMany:
    """TaskPool.submit_many"""

    def test_submit_many_memory(self):
        pool = TaskPool(executor=echo_executor, config=TaskPoolConfig.memory())
        pool.start()
        try:
            tasks = [{"i": i} for i in range(50)]
            task_ids = pool.submit_many(tasks)
            assert len(task_ids) == 50
            for index, task_id in enumerate(task_ids):
                assert pool.wait_for_result(task_id, timeout=30) == {"i": index}
        finally:
            pool.shutdown()

    def test_submit_many_sqlite(self, tmp_path):
        config = TaskPoolConfig.sqlite(str(tmp_path / "submit_many.db"))
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        try:
            tasks = [{"i": i} for i in range(50)]
            task_ids = pool.submit_many(tasks, priority=TaskPriority.HIGH)
            assert len(task_ids) == 50
            for index, task_id in enumerate(task_ids):
                assert pool.wait_for_result(task_id, timeout=30) == {"i": index}
        finally:
            pool.shutdown()

    def test_submit_many_empty(self):
        pool = TaskPool(executor=echo_executor, config=TaskPoolConfig.memory())
        pool.start()
        try:
            assert pool.submit_many([]) == []
        finally:
            pool.shutdown()

    def test_submit_many_queue_full(self):
        config = TaskPoolConfig.memory()
        config.queue_max_size = 2
        config.worker_concurrency = 1
        config.enable_prefetch = False
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        pool.pause()
        try:
            with pytest.raises(QueueFullError):
                pool.submit_many([{"i": i} for i in range(3)])
        finally:
            pool.shutdown()

    def test_submit_many_redis(self):
        pytest.importorskip("redis")
        redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/14")
        config = TaskPoolConfig.redis(redis_url)
        try:
            pool = TaskPool(executor=echo_executor, config=config)
        except Exception as exc:  # noqa: BLE001
            pytest.skip(f"redis unavailable: {exc}")
        pool.start()
        try:
            tasks = [{"i": i} for i in range(50)]
            task_ids = pool.submit_many(tasks)
            assert len(task_ids) == 50
            for index, task_id in enumerate(task_ids):
                assert pool.wait_for_result(task_id, timeout=30) == {"i": index}
        finally:
            pool.shutdown()


class TestSubmitBatchAtomic:
    """submit_batch 默认全有或全无语义"""

    def test_empty_batch(self):
        pool = TaskPool(executor=echo_executor, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            assert pool.submit_batch([]) == []
            partial = pool.submit_batch([], partial_on_error=True)
            assert isinstance(partial, BatchSubmitResult)
            assert len(partial) == 0 and partial.failed == []
        finally:
            pool.shutdown(graceful=False)

    def test_sqlite_non_json_data_rejected_before_write(self, tmp_path):
        config = TaskPoolConfig.sqlite(str(tmp_path / "batch_atomic.db"))
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        pool.pause()
        try:
            with pytest.raises(InvalidTaskFieldError) as exc_info:
                pool.submit_batch([{"i": 1}, {"bad": object()}])
            assert exc_info.value.field == "data"

            pending = pool._run_coroutine(
                pool._task_repo.list_by_status(TaskStatus.PENDING, limit=10)
            )
            assert pending == []
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 0
        finally:
            pool.shutdown(graceful=False)

    def test_storage_failure_raises_without_partial_batch(self, monkeypatch):
        pool = TaskPool(executor=echo_executor, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()

        async def fail_persist(tasks):
            raise RuntimeError("disk unavailable")

        monkeypatch.setattr(pool._lifecycle, "persist_tasks", fail_persist)
        try:
            with pytest.raises(BatchSubmitError):
                pool.submit_batch([{"i": 1}, {"i": 2}])
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 0
        finally:
            pool.shutdown(graceful=False)

    @pytest.mark.parametrize("storage", ["memory", "sqlite"])
    def test_large_batch(self, storage, tmp_path):
        if storage == "sqlite":
            config = TaskPoolConfig.sqlite(str(tmp_path / "batch_large.db"))
        else:
            config = TaskPoolConfig.memory()
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        pool.pause()
        try:
            task_ids = pool.submit_batch([{"i": i} for i in range(1200)])
            assert len(task_ids) == 1200
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 1200
        finally:
            pool.shutdown(graceful=False)

    def test_partial_on_error_returns_succeeded_and_failed(self):
        config = TaskPoolConfig.memory()
        config.queue_max_size = 2
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        pool.pause()
        try:
            result = pool.submit_batch(
                [{"i": 0}, {"i": 1}, {"i": 2}], partial_on_error=True
            )
            assert isinstance(result, BatchSubmitResult)
            assert len(result.succeeded) == 2
            assert len(result) == 2
            assert [item["index"] for item in result.failed] == [2]
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 2
        finally:
            pool.shutdown(graceful=False)

    @pytest.mark.asyncio
    async def test_queue_scheduler_atomic_batch_rejects_whole_batch(self):
        scheduler = QueueScheduler(queue_repo=None, max_size=2)
        assert await scheduler.push("existing", TaskPriority.NORMAL.value)
        assert await scheduler.push_batch_all_or_nothing([
            ("new-0", TaskPriority.NORMAL.value, 0),
            ("new-1", TaskPriority.NORMAL.value, 0),
        ]) is False
        assert await scheduler.size() == 1
        assert await scheduler.contains("existing") is True
        assert await scheduler.contains("new-0") is False
        assert await scheduler.contains("new-1") is False

    @pytest.mark.asyncio
    async def test_sqlite_atomic_batch_capacity_is_one_transaction(self, tmp_path):
        repo = SQLiteQueueRepository(str(tmp_path / "batch-atomic.db"))
        try:
            await repo.push("existing", TaskPriority.NORMAL.value)
            assert await repo.push_batch_all_or_nothing([
                ("new-0", TaskPriority.NORMAL.value, 0),
                ("new-1", TaskPriority.NORMAL.value, 0),
            ], 2) is False
            assert await repo.size() == 1
            assert await repo.contains("new-0") is False
            assert await repo.contains("new-1") is False
        finally:
            await repo.close()

    @pytest.mark.asyncio
    async def test_redis_atomic_batch_capacity_is_one_script(self):
        redis_lib = pytest.importorskip("redis")
        from neotask.storage.redis import RedisQueueRepository

        redis_url = os.environ.get(
            "NEOTASK_TEST_REDIS_URL", "redis://127.0.0.1:6379/3"
        )
        client = redis_lib.Redis.from_url(redis_url, decode_responses=True)
        try:
            client.ping()
        except Exception as exc:
            pytest.skip(f"redis unavailable: {exc}")
        finally:
            client.close()

        repo = RedisQueueRepository(redis_url)
        namespace = f"test:atomic-batch-{uuid4().hex}"
        repo._queue_key = redis_key(f"{namespace}:priority")
        repo._delayed_key = redis_key(f"{namespace}:delayed")
        repo._delayed_priority_key = redis_key(f"{namespace}:delayed-priorities")
        ids = [f"atomic-{uuid4().hex}" for _ in range(3)]
        try:
            await repo.push(ids[0], TaskPriority.NORMAL.value)
            assert await repo.push_batch_all_or_nothing([
                (ids[1], TaskPriority.NORMAL.value, 0),
                (ids[2], TaskPriority.NORMAL.value, 0),
            ], 2) is False
            assert await repo.size() == 1
            assert await repo.contains(ids[1]) is False
            assert await repo.contains(ids[2]) is False
        finally:
            client = await repo._get_client()
            await client.delete(
                repo._queue_key,
                repo._delayed_key,
                repo._delayed_priority_key,
            )
            await repo.close()

    def test_atomic_batch_rolls_back_on_capacity_rejection(self):
        config = TaskPoolConfig.memory()
        config.queue_max_size = 1
        pool = TaskPool(executor=echo_executor, config=config)
        pool.start()
        pool.pause()
        try:
            with pytest.raises(BatchSubmitError):
                pool.submit_batch([{"i": 0}, {"i": 1}])
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 0
            assert pool._run_coroutine(
                pool._task_repo.list_by_status(TaskStatus.PENDING, limit=10)
            ) == []
        finally:
            pool.shutdown(graceful=False)
    def test_capacity_race_never_executes_rejected_batch(self, tmp_path):
        config = TaskPoolConfig.sqlite(str(tmp_path / "batch-race.db"))
        config.queue_max_size = 2
        config.worker_concurrency = 1
        config.prefetch_size = 1
        config.enable_terminal_cleanup = False
        executed = []

        async def execute(data):
            executed.append(data["marker"])
            return data

        pool = TaskPool(executor=execute, config=config)
        pool.start()
        pool.pause()
        task_repo = pool._task_repo
        original = task_repo.save_batch_if_absent_and_enqueue
        injected = False

        async def racing_push(tasks, max_size, all_or_nothing=True, *, events=()):
            nonlocal injected
            if not injected:
                injected = True
                await pool.submit_async(
                    {"marker": "competitor"}, task_id="competitor-001"
                )
            return await original(
                tasks, max_size, all_or_nothing, events=events
            )

        task_repo.save_batch_if_absent_and_enqueue = racing_push
        try:
            with pytest.raises(BatchSubmitError, match="no tasks were enqueued"):
                pool.submit_batch([
                    {"marker": "batch-0"},
                    {"marker": "batch-1"},
                ])
            pool.resume()
            pool.wait_for_result("competitor-001", timeout=10)
            pending = pool._run_coroutine(
                pool._task_repo.list_by_status(TaskStatus.PENDING, limit=10)
            )
            assert pending == []
            assert pool._run_coroutine(pool._queue_scheduler.size()) == 0
            assert executed == ["competitor"]
        finally:
            pool.shutdown(graceful=False)


class TestMemoryBatchAtomic:
    """Memory 仓储批量写入失败不留下半批数据"""

    @pytest.mark.asyncio
    async def test_save_batch_clone_failure_leaves_nothing(self, monkeypatch):
        repo = MemoryTaskRepository()
        tasks = [Task(task_id=f"m-a-{i}", data={"i": i}) for i in range(3)]

        original = Task.clone
        calls = {"count": 0}

        def flaky_clone(task):
            calls["count"] += 1
            if calls["count"] == 2:
                raise RuntimeError("clone failed")
            return original(task)

        monkeypatch.setattr(Task, "clone", flaky_clone)
        with pytest.raises(RuntimeError):
            await repo.save_batch(tasks)

        for task in tasks:
            assert await repo.get(task.task_id) is None


class TestTaskPoolCounters:
    """TaskPool 内部计数器与未入队记录跟踪"""

    def test_counters_track_success_and_failure(self):
        async def flaky_executor(data):
            if data.get("fail"):
                raise ValueError("boom")
            return data

        config = TaskPoolConfig.memory()
        config.max_retries = 0
        pool = TaskPool(executor=flaky_executor, config=config)
        pool.start()
        try:
            ok_id = pool.submit({"i": 1})
            bad_id = pool.submit({"fail": True})
            pool.wait_all([ok_id, bad_id], timeout=30)

            stats = pool.get_stats()
            assert stats["pending_count"] == 0
            assert stats["running_count"] == 0
            assert stats["failed_count"] == 1
        finally:
            pool.shutdown()

    def test_unenqueued_pending_is_cleared_after_enqueue(self):
        pool = TaskPool(executor=echo_executor, config=TaskPoolConfig.memory())
        pool.start()
        pool.pause()
        try:
            task_id = pool.create_pending_task({"i": 1})
            assert pool._unenqueued_count() == 1
            assert pool.enqueue_task(task_id) is True
            assert pool._unenqueued_count() == 0
        finally:
            pool.shutdown(graceful=False)
