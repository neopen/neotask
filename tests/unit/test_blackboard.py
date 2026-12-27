"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_blackboard.py
@Description: Blackboard 共享上下文测试 - 三后端读写/TTL/scope/上限/并发、
             Pool 与 Scheduler 注入与 API 透传、Redis 跨实例可见性
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/12
"""

import asyncio
import os

import pytest
import redis.asyncio as redis_client_module

from neotask import TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler
from neotask.storage.memory import MemoryBlackboardStore, MemoryContextStore
from neotask.storage.redis import RedisBlackboardStore
from neotask.storage.sqlite import SQLiteBlackboardStore

REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/12")
REDIS_KEY_PATTERN = "neotask:blackboard*"


async def _redis_clean() -> None:
    client = redis_client_module.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=1,
    )
    try:
        await client.ping()
        cursor = 0
        while True:
            cursor, keys = await client.scan(
                cursor=cursor, match=REDIS_KEY_PATTERN, count=500
            )
            if keys:
                await client.delete(*keys)
            if int(cursor) == 0:
                break
    finally:
        await client.aclose()


@pytest.fixture(params=["memory", "sqlite", "redis"])
async def backend(request, tmp_path):
    """三后端统一的 BlackboardStore 工厂 fixture。"""
    kind = request.param
    stores = []
    if kind == "redis":
        try:
            await _redis_clean()
        except Exception:
            pytest.skip("Redis not available")

    async def make(max_entries=None):
        if kind == "memory":
            store = MemoryBlackboardStore(max_entries=max_entries)
        elif kind == "sqlite":
            store = SQLiteBlackboardStore(
                str(tmp_path / "blackboard.db"),
                max_entries=max_entries,
            )
        else:
            store = RedisBlackboardStore(
                REDIS_URL,
                max_connections=10,
                max_entries=max_entries,
            )
        await store.ensure_ready()
        stores.append(store)
        return store

    try:
        yield make, kind
    finally:
        for store in stores:
            await store.close()
        if kind == "redis":
            try:
                await _redis_clean()
            except Exception:
                pass


# ========== 进程内同步实现（兼容旧 API） ==========


class TestMemoryContextStore:
    async def test_memory_set_get_delete(self):
        store = MemoryContextStore()

        assert store.set("k", {"a": 1}) is True
        assert store.get("k") == {"a": 1}
        assert store.delete("k") is True
        assert store.get("k") is None
        assert store.delete("k") is False

    async def test_memory_ttl_and_deepcopy(self):
        store = MemoryContextStore()
        value = {"nested": [1]}
        store.set("short", value, ttl=0.05)
        value["nested"].append(2)

        assert store.get("short") == {"nested": [1]}
        await asyncio.sleep(0.1)
        assert store.get("short") is None

    async def test_memory_count_ignores_expired(self):
        store = MemoryContextStore()
        store.set("fresh", 1)
        store.set("stale", 2, ttl=0.05)
        assert store.count() == 2

        await asyncio.sleep(0.1)
        assert store.count() == 1

    async def test_write_sweeps_expired_entries(self):
        """写入时顺带清扫已过期条目，避免只写不读时无限增长"""
        store = MemoryContextStore()
        store.set("stale", "old", ttl=0.05)
        await asyncio.sleep(0.1)

        store.set("fresh", "new")

        assert "stale" not in store._data
        assert store.get("fresh") == "new"

    async def test_memory_max_entries_lru(self):
        store = MemoryContextStore(max_entries=2)
        store.set("a", 1)
        store.set("b", 2)
        assert store.get("a") == 1  # a 变为最近使用
        store.set("c", 3)

        assert store.get("b") is None
        assert store.get("a") == 1
        assert store.get("c") == 3
        assert store.count() == 2


# ========== 三后端统一端口语义 ==========


class TestBlackboardPort:
    async def test_set_get_delete_and_scope_isolation(self, backend):
        make, _ = backend
        store = await make()

        assert await store.set("k", {"a": 1}) is True
        assert await store.set("k", "task-value", scope="task:t1") is True
        assert await store.set("k", "task-value-2", scope="task:t2") is True
        assert await store.set("k", "session-value", scope="session:s1") is True
        assert await store.set("k", "group-value", scope="group:g1") is True

        assert await store.get("k") == {"a": 1}
        assert await store.get("k", scope="task:t1") == "task-value"
        assert await store.get("k", scope="task:t2") == "task-value-2"
        assert await store.get("k", scope="session:s1") == "session-value"
        assert await store.get("k", scope="group:g1") == "group-value"
        assert await store.count() == 5

        assert await store.delete("k", scope="task:t1") is True
        assert await store.delete("k", scope="task:t1") is False
        assert await store.get("k", scope="task:t1") is None
        assert await store.get("k") == {"a": 1}
        assert await store.count() == 4

    async def test_ttl_expiry_and_overwrite(self, backend):
        make, _ = backend
        store = await make()

        assert await store.set("short", "v", ttl=0.1) is True
        assert await store.set("long", "v") is True
        assert await store.get("short") == "v"
        assert await store.count() == 2

        await asyncio.sleep(0.2)
        assert await store.get("short") is None
        assert await store.delete("short") is False
        assert await store.count() == 1
        assert await store.get("long") == "v"

        # 覆盖已有键：移除旧 TTL，且不因覆盖触发淘汰
        await store.set("long", "v1", ttl=0.1)
        assert await store.set("long", "v2") is True
        await asyncio.sleep(0.2)
        assert await store.get("long") == "v2"
        assert await store.count() == 1

    async def test_max_entries_lru_eviction(self, backend):
        make, _ = backend
        store = await make(max_entries=2)

        await store.set("a", 1)
        await store.set("b", 2)
        assert await store.get("a") == 1  # a 变为最近使用，b 成为最旧
        await store.set("c", 3)

        assert await store.count() == 2
        assert await store.get("b") is None
        assert await store.get("a") == 1
        assert await store.get("c") == 3

        # 覆盖已有键不触发淘汰
        await store.set("a", 10)
        assert await store.count() == 2
        assert await store.get("a") == 10
        assert await store.get("c") == 3

    async def test_max_entries_scope_shared_cap(self, backend):
        make, _ = backend
        store = await make(max_entries=2)

        await store.set("k", 1, scope="task:t1")
        await store.set("k", 2, scope="task:t2")
        await store.set("k", 3, scope="task:t3")

        assert await store.count() == 2
        assert await store.get("k", scope="task:t1") is None
        assert await store.get("k", scope="task:t2") == 2
        assert await store.get("k", scope="task:t3") == 3

    async def test_concurrent_writes_stay_bounded(self, backend):
        make, _ = backend
        store = await make(max_entries=5)

        async def writer(index: int) -> None:
            scope = f"session:s{index % 3}"
            await store.set(f"k{index}", {"index": index}, scope=scope)
            await store.get(f"k{index}", scope=scope)

        await asyncio.gather(*(writer(i) for i in range(30)))

        assert await store.count() == 5
        remaining = 0
        for i in range(30):
            value = await store.get(f"k{i}", scope=f"session:s{i % 3}")
            if value is not None:
                assert value == {"index": i}
                remaining += 1
        assert remaining == 5

    async def test_validation(self, backend):
        make, _ = backend
        store = await make()

        with pytest.raises(ValueError):
            await store.set("", 1)
        with pytest.raises(ValueError):
            await store.get("k", scope="")
        with pytest.raises(ValueError):
            await store.set("k", 1, scope="")

        with pytest.raises(ValueError):
            MemoryBlackboardStore(max_entries=0)
        with pytest.raises(ValueError):
            SQLiteBlackboardStore(max_entries=True)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            RedisBlackboardStore(REDIS_URL, max_entries=0)

    async def test_config_max_entries_validation(self):
        with pytest.raises(ValueError):
            TaskPoolConfig(blackboard_max_entries=0)
        with pytest.raises(ValueError):
            TaskPoolConfig(blackboard_max_entries=True)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            SchedulerConfig(blackboard_max_entries=-1)


# ========== 后端专属语义 ==========


class TestBackendSpecific:
    async def test_memory_sync_methods(self):
        store = MemoryBlackboardStore(max_entries=2)
        assert store.set_sync("k", [1]) is True
        assert store.get_sync("k") == [1]
        assert store.set_sync("k", "scoped", scope="task:t1") is True
        assert store.get_sync("k", scope="task:t1") == "scoped"
        assert store.delete_sync("k", scope="task:t1") is True
        assert store.get_sync("k", scope="task:t1") is None
        assert store.count_sync() == 1

    async def test_sqlite_persists_across_reopen(self, tmp_path):
        db_path = str(tmp_path / "persist.db")
        first = SQLiteBlackboardStore(db_path)
        await first.ensure_ready()
        await first.set("k", {"v": 1}, ttl=30)
        await first.set("k", "scoped", scope="session:s1")
        await first.close()

        second = SQLiteBlackboardStore(db_path)
        try:
            await second.ensure_ready()
            assert await second.get("k") == {"v": 1}
            assert await second.get("k", scope="session:s1") == "scoped"
            assert await second.count() == 2
        finally:
            await second.close()

    async def test_sqlite_cross_instance_visibility(self, tmp_path):
        db_path = str(tmp_path / "shared.db")
        first = SQLiteBlackboardStore(db_path)
        second = SQLiteBlackboardStore(db_path)
        try:
            await asyncio.gather(first.ensure_ready(), second.ensure_ready())
            await first.set("k", "from-first")
            assert await second.get("k") == "from-first"
            await second.set("k", "from-second", scope="group:g1")
            assert await first.get("k", scope="group:g1") == "from-second"
            assert await first.delete("k") is True
            assert await second.get("k") is None
        finally:
            await first.close()
            await second.close()

    async def test_redis_cross_instance_visibility(self):
        try:
            await _redis_clean()
        except Exception:
            pytest.skip("Redis not available")

        first = RedisBlackboardStore(REDIS_URL, max_connections=5)
        second = RedisBlackboardStore(REDIS_URL, max_connections=5)
        try:
            await first.set("k", {"v": 1})
            await first.set("k", "scoped", scope="session:s1")
            # 两个独立客户端（独立连接池）模拟跨进程共享可见
            assert await second.get("k") == {"v": 1}
            assert await second.get("k", scope="session:s1") == "scoped"
            await second.set("k", "from-second", scope="task:t1")
            assert await first.get("k", scope="task:t1") == "from-second"
            assert await second.count() == 3
            assert await second.delete("k") is True
            assert await first.get("k") is None
        finally:
            await first.close()
            await second.close()
            try:
                await _redis_clean()
            except Exception:
                pass


# ========== TaskPool / TaskScheduler 透传与注入 ==========


class TestPoolAndScheduler:
    async def test_pool_context_api_memory(self):
        async def work(data):
            return "done"

        pool = TaskPool(executor=work, config=TaskPoolConfig.memory())
        try:
            pool.start()
            pool.context_set("job", {"id": 1}, ttl=10)
            pool.context_set("job", "scoped", scope="session:s1")
            assert pool.context_get("job") == {"id": 1}
            assert pool.context_get("job", scope="session:s1") == "scoped"
            assert await pool.context_get_async("job") == {"id": 1}
            assert await pool.context_get_async("job", scope="session:s1") == "scoped"
            await pool.context_set_async("job2", 2)
            assert pool.context_get("job2") == 2
            assert pool.context_delete("job") is True
            assert pool.context_get("job") is None
            assert await pool.context_delete_async("job", scope="session:s1") is True
            assert await pool.context_get_async("job", scope="session:s1") is None
        finally:
            pool.shutdown()

    async def test_pool_context_api_sqlite(self, tmp_path):
        async def work(data):
            return data

        config = TaskPoolConfig.sqlite(str(tmp_path / "pool.db"))
        config.blackboard_max_entries = 2
        pool = TaskPool(executor=work, config=config)
        try:
            pool.start()
            pool.context_set("k", {"v": 1}, ttl=30)
            pool.context_set("k", "scoped", scope="task:t1")
            assert pool.context_get("k") == {"v": 1}
            assert await pool.context_get_async("k", scope="task:t1") == "scoped"
            pool.context_set("k2", 2)
            assert pool.context_get("k2") == 2
            metrics = await pool.get_metrics_async()
            assert metrics["context_key_count"] == 2
            assert pool.context_delete("k2") is True
        finally:
            pool.shutdown()

    async def test_pool_injected_blackboard_store(self):
        injected = MemoryBlackboardStore(max_entries=3)

        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig.memory(),
            blackboard_store=injected,
        )
        try:
            pool.start()
            pool.context_set("k", "v")
            assert injected.get_sync("k") == "v"
            pool.context_set("k", "scoped", scope="group:g1")
            assert injected.get_sync("k", scope="group:g1") == "scoped"
            pool.context_set("k2", "v2")
            assert await pool.context_get_async("k2") == "v2"
            assert pool.context_get("k") == "v"
        finally:
            pool.shutdown()

    async def test_pool_async_context_api_inside_task_sqlite(self, tmp_path):
        holder = {}

        async def work(data):
            await holder["pool"].context_set_async("in-task", data, scope="task:t1")
            return await holder["pool"].context_get_async("in-task", scope="task:t1")

        name = str(tmp_path / "inside.db")
        pool = TaskPool(executor=work, config=TaskPoolConfig.sqlite(name))
        holder["pool"] = pool
        try:
            pool.start()
            task_id = pool.submit({"x": 1})
            result = pool.wait_for_result(task_id, timeout=10)
            assert result == {"x": 1}
        finally:
            pool.shutdown()

    async def test_scheduler_context_delegation_memory(self):
        async def work(data):
            return "done"

        scheduler = TaskScheduler(executor=work, config=SchedulerConfig.memory())
        try:
            scheduler.start()
            scheduler.context_set("k", "v")
            scheduler.context_set("k", "scoped", scope="session:s1")
            assert scheduler.context_get("k") == "v"
            assert await scheduler.context_get_async("k", scope="session:s1") == "scoped"
            assert scheduler.context_delete("k") is True
            assert scheduler.context_get("k") is None
        finally:
            scheduler.shutdown()

    async def test_scheduler_context_delegation_sqlite(self, tmp_path):
        async def work(data):
            return "done"

        config = SchedulerConfig.sqlite(str(tmp_path / "scheduler.db"))
        config.blackboard_max_entries = 4
        scheduler = TaskScheduler(executor=work, config=config)
        try:
            scheduler.start()
            await scheduler.context_set_async("k", {"a": 1})
            assert scheduler.context_get("k") == {"a": 1}
            scheduler.context_set("k", "scoped", scope="task:t1")
            assert await scheduler.context_get_async("k", scope="task:t1") == "scoped"
            assert scheduler.context_delete("k") is True
            assert scheduler.context_get("k") is None
        finally:
            scheduler.shutdown()
