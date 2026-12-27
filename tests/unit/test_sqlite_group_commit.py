"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_sqlite_group_commit.py
@Description: v1.14 C4b SQLite 组提交测试 - 配置校验、批次合并、回滚重放失败隔离、Pool/Scheduler 集成
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import asyncio
import time

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler
from neotask.core.engine import EngineConfig
from neotask.models.config import StorageConfig
from neotask.utils.sqlite_compat import create_connection


async def _scalar(conn, sql: str, parameters=()):
    cursor = await conn.execute(sql, parameters)
    try:
        row = await cursor.fetchone()
    finally:
        await cursor.close()
    return row[0] if row else None


@pytest.fixture
async def conn(tmp_path):
    connection = create_connection(str(tmp_path / "group_commit.db"))
    await connection.execute(
        "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v INTEGER NOT NULL)"
    )
    await connection.execute(
        "CREATE TABLE IF NOT EXISTS log (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT)"
    )
    await connection.execute("INSERT INTO kv VALUES ('counter', 0)")
    await connection.commit()
    try:
        yield connection
    finally:
        await connection.close()


def _exec(conn, sql, parameters=()):
    async def factory(db):
        cursor = await db.execute(sql, parameters)
        await cursor.close()
    return factory


class TestGroupCommitConfig:
    def test_default_off_and_factory_args(self):
        default = StorageConfig.sqlite("tasks.db")
        assert default.sqlite_group_commit is False
        assert default.sqlite_group_commit_max_batch == 16
        assert default.sqlite_group_commit_window_ms == 1.0

        configured = StorageConfig.sqlite(
            "tasks.db",
            group_commit=True,
            group_commit_max_batch=8,
            group_commit_window_ms=0.5,
        )
        assert configured.sqlite_group_commit is True
        assert configured.sqlite_group_commit_max_batch == 8
        assert configured.sqlite_group_commit_window_ms == 0.5

    @pytest.mark.parametrize("max_batch", [0, -1, True, 1.5])
    def test_invalid_max_batch_rejected(self, max_batch):
        with pytest.raises(ValueError):
            StorageConfig.sqlite("tasks.db", group_commit_max_batch=max_batch)
        with pytest.raises(ValueError):
            TaskPoolConfig(sqlite_group_commit_max_batch=max_batch)
        with pytest.raises(ValueError):
            SchedulerConfig(sqlite_group_commit_max_batch=max_batch)
        with pytest.raises(ValueError):
            EngineConfig(sqlite_group_commit_max_batch=max_batch)

    @pytest.mark.parametrize("window_ms", [-1, -0.1, True, float("inf"), float("nan")])
    def test_invalid_window_rejected(self, window_ms):
        with pytest.raises(ValueError):
            StorageConfig.sqlite("tasks.db", group_commit_window_ms=window_ms)
        with pytest.raises(ValueError):
            TaskPoolConfig(sqlite_group_commit_window_ms=window_ms)
        with pytest.raises(ValueError):
            SchedulerConfig(sqlite_group_commit_window_ms=window_ms)
        with pytest.raises(ValueError):
            EngineConfig(sqlite_group_commit_window_ms=window_ms)

    def test_connection_configure_validation(self):
        conn = create_connection(":memory:")
        with pytest.raises(ValueError):
            conn.configure_group_commit(max_batch=0)
        with pytest.raises(ValueError):
            conn.configure_group_commit(window_ms=-1)
        conn.configure_group_commit(enabled=True, max_batch=4, window_ms=0)


class TestSQLiteGroupCommit:
    async def test_disabled_by_default_does_not_batch(self, conn):
        async def tx(i):
            return await conn.run_transaction(_exec(
                conn, "INSERT INTO log (note) VALUES (?)", (f"n{i}",)
            ))

        await asyncio.gather(*(tx(i) for i in range(6)))
        assert await _scalar(conn, "SELECT COUNT(*) FROM log") == 6
        assert conn._gc_stats["batches"] == 0
        assert conn._gc_stats["transactions"] == 0

    async def test_concurrent_transactions_share_one_commit(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=4, window_ms=500)

        async def tx(i):
            async def factory(db):
                cursor = await db.execute(
                    "UPDATE kv SET v = v + 1 WHERE k = 'counter'"
                )
                await cursor.close()
                return i
            return await conn.run_transaction(factory)

        results = await asyncio.gather(*(tx(i) for i in range(4)))
        assert results == [0, 1, 2, 3]
        assert await _scalar(conn, "SELECT v FROM kv WHERE k = 'counter'") == 4
        assert conn._gc_stats["batches"] == 1
        assert conn._gc_stats["transactions"] == 4
        assert conn._gc_stats["rollbacks"] == 0
        assert conn._gc_stats["commit_failures"] == 0

    async def test_window_flushes_single_transaction(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=16, window_ms=20)
        started = time.perf_counter()

        async def factory(db):
            cursor = await db.execute(
                "UPDATE kv SET v = v + 1 WHERE k = 'counter'"
            )
            await cursor.close()
            return "ok"

        result = await asyncio.wait_for(conn.run_transaction(factory), timeout=2)
        elapsed_ms = (time.perf_counter() - started) * 1000
        assert result == "ok"
        assert elapsed_ms >= 5
        assert await _scalar(conn, "SELECT v FROM kv WHERE k = 'counter'") == 1
        assert conn._gc_stats["batches"] == 1
        assert conn._gc_stats["transactions"] == 1

    async def test_failure_isolated_by_replay(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=8, window_ms=300)

        async def tx(i):
            async def factory(db):
                cursor = await db.execute(
                    "INSERT INTO log (note) VALUES (?)", (f"n{i}",)
                )
                await cursor.close()
                cursor = await db.execute(
                    "UPDATE kv SET v = v + ? WHERE k = 'counter'",
                    (100 if i == 2 else 1,),
                )
                await cursor.close()
                if i == 2:
                    raise RuntimeError("boom")
                return i
            return await conn.run_transaction(factory)

        results = await asyncio.gather(
            *(tx(i) for i in range(8)), return_exceptions=True
        )
        for index, outcome in enumerate(results):
            if index == 2:
                assert isinstance(outcome, RuntimeError)
                assert str(outcome) == "boom"
            else:
                assert outcome == index
        assert await _scalar(conn, "SELECT COUNT(*) FROM log") == 7
        assert await _scalar(
            conn, "SELECT COUNT(*) FROM log WHERE note = 'n2'"
        ) == 0
        assert await _scalar(conn, "SELECT v FROM kv WHERE k = 'counter'") == 7
        assert conn._gc_stats["batches"] == 1
        assert conn._gc_stats["transactions"] == 8
        assert conn._gc_stats["rollbacks"] == 1

    async def test_rolled_back_transaction_not_visible_to_next_in_batch(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=2, window_ms=1000)

        async def failing(db):
            cursor = await db.execute(
                "INSERT INTO log (note) VALUES ('hidden')"
            )
            await cursor.close()
            raise RuntimeError("fail")

        async def reader(db):
            cursor = await db.execute(
                "SELECT COUNT(*) FROM log WHERE note = 'hidden'"
            )
            try:
                row = await cursor.fetchone()
            finally:
                await cursor.close()
            return int(row[0])

        first = asyncio.create_task(conn.run_transaction(failing))
        second = asyncio.create_task(conn.run_transaction(reader))
        first_result, second_result = await asyncio.gather(
            first, second, return_exceptions=True
        )
        assert isinstance(first_result, RuntimeError)
        assert second_result == 0
        assert conn._gc_stats["batches"] == 1
        assert conn._gc_stats["transactions"] == 2

    async def test_max_batch_splits_transactions(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=3, window_ms=30)

        async def tx(i):
            return await conn.run_transaction(_exec(
                conn, "INSERT INTO log (note) VALUES (?)", (f"n{i}",)
            ))

        await asyncio.gather(*(tx(i) for i in range(7)))
        assert await _scalar(conn, "SELECT COUNT(*) FROM log") == 7
        assert conn._gc_stats["transactions"] == 7
        assert conn._gc_stats["batches"] >= 3

    async def test_concurrent_mixed_transactions_conserve_state(self, conn):
        conn.configure_group_commit(enabled=True, max_batch=8, window_ms=2)

        async def tx(i):
            async def factory(db):
                cursor = await db.execute(
                    "UPDATE kv SET v = v + 1 WHERE k = 'counter'"
                )
                await cursor.close()
                if i % 5 == 0:
                    raise RuntimeError(f"fail-{i}")
                cursor = await db.execute(
                    "INSERT INTO log (note) VALUES (?)", (f"n{i}",)
                )
                await cursor.close()
                return i
            return await conn.run_transaction(factory)

        results = await asyncio.gather(
            *(tx(i) for i in range(50)), return_exceptions=True
        )
        failures = sum(1 for r in results if isinstance(r, RuntimeError))
        successes = 50 - failures
        assert failures == 10
        assert await _scalar(conn, "SELECT v FROM kv WHERE k = 'counter'") == successes
        assert await _scalar(conn, "SELECT COUNT(*) FROM log") == successes
        assert conn._gc_stats["transactions"] == 50
        assert conn._gc_stats["rollbacks"] == failures
        assert conn._gc_stats["batches"] < 50

    async def test_close_fails_waiting_group_transactions(self, tmp_path):
        connection = create_connection(str(tmp_path / "close_gc.db"))
        await connection.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT, v INTEGER)")
        await connection.commit()
        connection.configure_group_commit(enabled=True, max_batch=8, window_ms=1000)

        async def factory(db):
            cursor = await db.execute("INSERT INTO kv VALUES ('a', 1)")
            await cursor.close()
            return "done"

        pending = asyncio.create_task(connection.run_transaction(factory))
        await asyncio.sleep(0.05)
        await connection.close()
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(pending, timeout=2)


class TestGroupCommitPoolAndScheduler:
    async def test_pool_commits_and_persists_with_group_commit(self, tmp_path):
        db_path = str(tmp_path / "pool_gc.db")

        async def work(data):
            return data

        config = TaskPoolConfig.sqlite(db_path)
        config.worker_concurrency = 8
        config.sqlite_group_commit = True
        config.sqlite_group_commit_max_batch = 8
        config.sqlite_group_commit_window_ms = 5.0
        pool = TaskPool(executor=work, config=config)
        pool.start()
        try:
            task_ids = await pool.submit_many_async(
                [{"i": index} for index in range(40)]
            )
            views = await pool.wait_all_async(task_ids, timeout=30)
            assert all(view and view["status"] == "success" for view in views)
            stats = pool._task_repo._conn._gc_stats
            assert stats["transactions"] > stats["batches"] >= 1
            assert stats["commit_failures"] == 0
        finally:
            pool.shutdown(graceful=True, timeout=30)

        reopened = TaskPool(executor=work, config=TaskPoolConfig.sqlite(db_path))
        reopened.start()
        try:
            assert len(reopened.list_tasks()) == 40
            assert all(
                item["status"] == "success" for item in reopened.list_tasks()
            )
        finally:
            reopened.shutdown(graceful=True, timeout=30)

    async def test_pool_retry_and_durable_events_with_group_commit(self, tmp_path):
        db_path = str(tmp_path / "pool_gc_events.db")
        attempts = {"count": 0}

        async def flaky(data):
            if data.get("fail"):
                attempts["count"] += 1
                if attempts["count"] == 1:
                    raise ValueError("first attempt fails")
            return data

        config = TaskPoolConfig.sqlite(db_path)
        config.worker_concurrency = 4
        config.max_retries = 1
        config.retry_delay = 0.0
        config.sqlite_group_commit = True
        config.sqlite_group_commit_max_batch = 4
        config.sqlite_group_commit_window_ms = 3.0
        config.event_store.enabled = True
        config.running_persist_delay = 0.0
        pool = TaskPool(executor=flaky, config=config)
        pool.start()
        try:
            ids = [pool.submit({"i": i, "fail": i == 0}) for i in range(12)]
            views = await pool.wait_all_async(ids, timeout=30)
            assert all(view and view["status"] == "success" for view in views)
            assert attempts["count"] == 2
            records = await pool._event_repo.list_after()
            sequences = [record.sequence for record in records]
            assert sequences == sorted(sequences)
            completed = [r for r in records if r.event_type == "task.completed"]
            assert len(completed) == 12
            assert any(r.event_type == "task.retry" for r in records)
        finally:
            pool.shutdown(graceful=True, timeout=30)

    async def test_scheduler_forwards_group_commit_config(self, tmp_path):
        db_path = str(tmp_path / "scheduler_gc.db")

        async def work(data):
            return data

        config = SchedulerConfig.sqlite(db_path)
        config.sqlite_group_commit = True
        config.sqlite_group_commit_max_batch = 4
        config.sqlite_group_commit_window_ms = 2.0
        scheduler = TaskScheduler(executor=work, config=config)
        scheduler.start()
        try:
            assert scheduler._pool._config.sqlite_group_commit is True
            assert scheduler._pool._config.sqlite_group_commit_max_batch == 4
            assert scheduler._pool._config.sqlite_group_commit_window_ms == 2.0
            task_id = scheduler.submit_delayed({"i": 1}, 0)
            scheduler.wait_for_result(task_id, timeout=10)
            assert scheduler.get_status(task_id) == "success"
            stats = scheduler._pool._task_repo._conn._gc_stats
            assert stats["transactions"] >= 2
        finally:
            scheduler.shutdown(graceful=True, timeout=30)
