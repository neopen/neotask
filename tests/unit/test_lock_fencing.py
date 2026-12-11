"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_lock_fencing.py
@Description: v1.8 锁 fencing token：任务字段、三后端 CAS 与生命周期校验
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/10
"""

import pytest

from neotask.core.lifecycle import TaskLifecycleManager
from neotask.event.bus import EventBus
from neotask.lock.base import LockCapabilities
from neotask.lock.redis import RedisLock
from neotask.models.task import Task, TaskStatus
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository

_RUNNING_FIELDS = ("status", "node_id", "started_at", "queue_wait_ms", "lock_fence")


@pytest.fixture(params=["memory", "sqlite"])
async def repo(request, tmp_path):
    if request.param == "memory":
        yield MemoryTaskRepository()
        return

    repository = SQLiteTaskRepository(str(tmp_path / "fence.db"))
    try:
        yield repository
    finally:
        await repository.close()


@pytest.fixture
async def event_bus():
    bus = EventBus()
    await bus.start()
    yield bus
    await bus.stop()


@pytest.fixture
async def manager(repo, event_bus):
    return TaskLifecycleManager(repo, event_bus)


def test_legacy_rows_without_fence_read_as_none():
    """旧行（无 lock_fence 字段）读出为 None，行为与升级前一致"""
    legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
    assert legacy.lock_fence is None

    tagged = Task.from_dict(
        {"task_id": "tagged", "data": "{}", "lock_fence": 7}
    )
    assert tagged.lock_fence == 7
    assert tagged.to_dict()["lock_fence"] == 7


async def test_cas_rejects_stale_fence(repo):
    """fence 不匹配时 CAS 拒绝写入，任务状态保持不变"""
    task = Task(task_id="fence-cas", data={"v": 1})
    await repo.save(task)

    running = task.clone()
    running.start("node-a")
    running.lock_fence = 5
    assert await repo.save_fields_if_status(
        running, _RUNNING_FIELDS, TaskStatus.PENDING
    )

    stale = running.clone()
    stale.complete({"ok": True})
    assert await repo.save_fields_if_status(
        stale,
        ("status", "completed_at", "result"),
        TaskStatus.RUNNING,
        expected_fence=4,
    ) is False
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING

    current = running.clone()
    current.complete({"ok": True})
    assert await repo.save_fields_if_status(
        current,
        ("status", "completed_at", "result"),
        TaskStatus.RUNNING,
        expected_fence=5,
    )
    assert (await repo.get(task.task_id)).status == TaskStatus.SUCCESS


async def test_cas_allows_when_stored_fence_missing(repo):
    """存储中尚无 fence（旧数据/首次执行）时不拒绝写入"""
    task = Task(task_id="fence-legacy-cas", data={"v": 1})
    await repo.save(task)

    running = task.clone()
    running.start("node-a")
    running.lock_fence = 9
    assert await repo.save_fields_if_status(
        running,
        _RUNNING_FIELDS,
        TaskStatus.PENDING,
        expected_fence=9,
    )


async def test_start_task_persists_fence(manager, repo):
    """start_task 把 fence 随 RUNNING 一起落库"""
    task = await manager.create_task(data={"id": 1})
    assert await manager.start_task(task.task_id, "node-a", lock_fence=11)

    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.lock_fence == 11


async def test_complete_task_rejects_stale_fence(manager, repo):
    """过期 fence 的完成写入被拒绝，任务保持 RUNNING"""
    task = await manager.create_task(data={"id": 2})
    await manager.start_task(task.task_id, "node-a", lock_fence=11)

    assert await manager.complete_task(
        task.task_id, {"ok": True}, lock_fence=10
    ) is False
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.result is None

    assert await manager.complete_task(
        task.task_id, {"ok": True}, lock_fence=11
    )
    assert (await repo.get(task.task_id)).status == TaskStatus.SUCCESS


async def test_fail_task_rejects_stale_fence(manager, repo):
    """过期 fence 的失败写入被拒绝"""
    task = await manager.create_task(data={"id": 3})
    await manager.start_task(task.task_id, "node-a", lock_fence=21)

    assert await manager.fail_task(
        task.task_id, "boom", lock_fence=20
    ) is False
    assert (await repo.get(task.task_id)).status == TaskStatus.RUNNING

    assert await manager.fail_task(task.task_id, "boom", lock_fence=21)
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.FAILED
    assert stored.error == "boom"


async def test_prepare_retry_rejects_stale_fence(manager, repo):
    """过期 fence 不能把已被接管的 RUNNING 任务重置为 PENDING"""
    task = await manager.create_task(data={"id": 4})
    await manager.start_task(task.task_id, "node-a", lock_fence=31)

    assert await manager.prepare_retry(
        task.task_id, 1, "boom", lock_fence=30
    ) is False
    assert (await repo.get(task.task_id)).status == TaskStatus.RUNNING

    assert await manager.prepare_retry(
        task.task_id, 1, "boom", lock_fence=31
    )
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.PENDING
    assert stored.retry_count == 1


def test_redis_lock_capabilities_and_fence_parsing():
    """Redis 锁声明 fencing 能力，并能从本地 token 解析 fence"""
    lock = RedisLock("redis://127.0.0.1:6379/0")
    assert lock.capabilities.fencing is True
    assert lock.capabilities.renewable is True

    assert lock.get_fence("task:missing") is None
    lock._owners["task:x"] = "3f2a:42"
    assert lock.get_fence("task:x") == 42


def test_memory_lock_has_no_fencing():
    """内存锁为进程内互斥，不提供 fencing"""
    from neotask.lock.memory import MemoryLock

    caps = MemoryLock().capabilities
    assert caps == LockCapabilities(
        renewable=False, fencing=False, cross_process=False
    )


class TestRedisTaskRepoFencing:
    """Redis 任务仓储的 fence CAS（Lua ARGV 校验）"""

    @pytest.fixture
    async def repo(self):
        import redis.asyncio as aioredis

        from neotask.storage.redis import RedisTaskRepository
        from tests.conftest import TEST_REDIS_URL

        client = aioredis.from_url(
            TEST_REDIS_URL, decode_responses=True, socket_connect_timeout=2
        )
        try:
            await client.ping()
        except Exception:
            pytest.skip("Redis not available")
        finally:
            await client.close()

        repository = RedisTaskRepository(TEST_REDIS_URL)
        try:
            yield repository
        finally:
            await repository.close()

    async def test_stale_fence_is_rejected(self, repo):
        task_id = "fence-redis"
        await repo.delete(task_id)
        try:
            task = Task(task_id=task_id, data={"v": 1})
            await repo.save(task)

            running = task.clone()
            running.start("node-a")
            running.lock_fence = 5
            assert await repo.save_fields_if_status(
                running, _RUNNING_FIELDS, TaskStatus.PENDING
            )
            assert (await repo.get(task_id)).lock_fence == 5

            stale = running.clone()
            stale.complete({"ok": True})
            assert await repo.save_fields_if_status(
                stale,
                ("status", "completed_at", "result"),
                TaskStatus.RUNNING,
                expected_fence=4,
            ) is False
            assert (await repo.get(task_id)).status == TaskStatus.RUNNING

            current = running.clone()
            current.complete({"ok": True})
            assert await repo.save_fields_if_status(
                current,
                ("status", "completed_at", "result"),
                TaskStatus.RUNNING,
                expected_fence=5,
            )
            assert (await repo.get(task_id)).status == TaskStatus.SUCCESS
        finally:
            await repo.delete(task_id)

    async def test_missing_stored_fence_is_tolerated(self, repo):
        """旧行没有 lock_fence 字段时，fence 条件不做拦截"""
        task_id = "fence-redis-legacy"
        await repo.delete(task_id)
        try:
            task = Task(task_id=task_id, data={"v": 1})
            await repo.save(task)

            running = task.clone()
            running.start("node-a")
            running.lock_fence = 9
            assert await repo.save_fields_if_status(
                running,
                _RUNNING_FIELDS,
                TaskStatus.PENDING,
                expected_fence=9,
            )
        finally:
            await repo.delete(task_id)


class TestRedisLockFencing:
    """真实 Redis 上的 token / fence 行为（Redis 不可用时跳过）"""

    @pytest.fixture
    async def redis_url(self):
        import redis.asyncio as aioredis

        from tests.conftest import TEST_REDIS_URL

        client = aioredis.from_url(
            TEST_REDIS_URL, decode_responses=True, socket_connect_timeout=2
        )
        try:
            await client.ping()
        except Exception:
            pytest.skip("Redis not available")
        finally:
            await client.close()
        return TEST_REDIS_URL

    async def test_tokens_are_monotonic_and_releasable(self, redis_url):
        lock = RedisLock(redis_url, key_prefix="test_fence:")
        key = "fence-test"
        try:
            assert await lock.acquire(key, ttl=30)
            first = lock.get_fence(key)
            assert first is not None
            assert await lock.release(key)

            assert await lock.acquire(key, ttl=30)
            second = lock.get_fence(key)
            assert second is not None and second > first
            assert await lock.extend(key, 30)
            assert await lock.release(key)
            assert lock.get_fence(key) is None
        finally:
            await lock.cleanup_all_locks()
            await lock.close()
