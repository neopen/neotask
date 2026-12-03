"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_storage.py
@Description: 存储模块完整单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone

import pytest

from neotask.common.constants import redis_key
from neotask.models.config import StorageConfig
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.storage.factory import StorageFactory
from neotask.storage.memory import MemoryQueueRepository, MemoryTaskRepository
from neotask.storage.redis import (
    _CREATED_INDEX_KEY,
    _CREATED_INDEX_READY_KEY,
    RedisCheckpointRepository,
    RedisQueueRepository,
    RedisTaskRepository,
)
from neotask.storage.sqlite import (
    SQLiteCheckpointRepository,
    SQLiteQueueRepository,
    SQLiteTaskRepository,
)


async def assert_stable_recent_pages(repo):
    base = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    specs = [
        ("recent-old-a", base, TaskStatus.PENDING),
        ("recent-tie-c", base + timedelta(seconds=1), TaskStatus.FAILED),
        ("recent-new", base + timedelta(seconds=2), TaskStatus.WAITING),
        ("recent-tie-a", base + timedelta(seconds=1), TaskStatus.PENDING),
        ("recent-tie-b", base + timedelta(seconds=1), TaskStatus.SUCCESS),
    ]
    expected = [
        "recent-new", "recent-tie-a", "recent-tie-b",
        "recent-tie-c", "recent-old-a",
    ]
    try:
        for task_id, created_at, status in specs:
            await repo.save(Task(
                task_id=task_id, data={}, status=status, created_at=created_at
            ))

        pages = []
        for offset in range(0, len(expected), 2):
            page = await repo.list_recent(limit=2, offset=offset)
            pages.extend(task.task_id for task in page)
        assert pages == expected
        assert await repo.list_recent(limit=0) == []
        assert await repo.list_recent(limit=2, offset=99) == []

        pending = await repo.list_by_status(TaskStatus.PENDING, limit=10)
        assert [task.task_id for task in pending] == ["recent-tie-a", "recent-old-a"]
        assert await repo.list_by_status(TaskStatus.PENDING, limit=1, offset=1) == [
            await repo.get("recent-old-a")
        ]

        await repo.delete("recent-tie-c")
        remaining = await repo.list_recent(limit=2, offset=1)
        assert [task.task_id for task in remaining] == ["recent-tie-a", "recent-tie-b"]
        for task_id in expected:
            if task_id != "recent-tie-c":
                assert await repo.get(task_id) is not None
    finally:
        await repo.delete_batch([task_id for task_id, _, _ in specs])


# ========== 内存存储测试 ==========

class TestMemoryStorage:
    """测试内存存储"""

    @pytest.mark.asyncio
    async def test_task_repository_crud(self):
        """测试任务存储 CRUD"""
        repo = MemoryTaskRepository()

        task = Task(
            task_id="test-1",
            data={"key": "value"},
            priority=TaskPriority.HIGH
        )

        # Create
        await repo.save(task)

        # Read
        retrieved = await repo.get("test-1")
        assert retrieved is not None
        assert retrieved.task_id == "test-1"
        assert retrieved.data["key"] == "value"

        # Update
        task.status = TaskStatus.RUNNING
        await repo.save(task)
        updated = await repo.get("test-1")
        assert updated.status == TaskStatus.RUNNING

        # Delete
        await repo.delete("test-1")
        assert await repo.get("test-1") is None

    @pytest.mark.asyncio
    async def test_task_exists(self):
        """测试任务存在性检查"""
        repo = MemoryTaskRepository()

        task = Task(task_id="test-exists", data={})
        await repo.save(task)

        assert await repo.exists("test-exists") is True
        assert await repo.exists("non-existent") is False

    @pytest.mark.asyncio
    async def test_list_by_status(self):
        """测试按状态列出任务"""
        repo = MemoryTaskRepository()

        tasks = [
            Task(task_id="pending-1", data={}, status=TaskStatus.PENDING),
            Task(task_id="pending-2", data={}, status=TaskStatus.PENDING),
            Task(task_id="running-1", data={}, status=TaskStatus.RUNNING),
            Task(task_id="success-1", data={}, status=TaskStatus.SUCCESS),
        ]

        for task in tasks:
            await repo.save(task)

        pending = await repo.list_by_status(TaskStatus.PENDING)
        assert len(pending) == 2

        running = await repo.list_by_status(TaskStatus.RUNNING)
        assert len(running) == 1

    @pytest.mark.asyncio
    async def test_recent_pages_are_stable_across_statuses(self):
        repo = MemoryTaskRepository()
        await assert_stable_recent_pages(repo)

    @pytest.mark.asyncio
    async def test_count_by_status(self):
        """测试按状态计数（不加载任务实体）"""
        repo = MemoryTaskRepository()

        for i in range(3):
            await repo.save(Task(task_id=f"count-p-{i}", data={}, status=TaskStatus.PENDING))
        await repo.save(Task(task_id="count-r-1", data={}, status=TaskStatus.RUNNING))

        assert await repo.count_by_status(TaskStatus.PENDING) == 3
        assert await repo.count_by_status(TaskStatus.RUNNING) == 1
        assert await repo.count_by_status(TaskStatus.SUCCESS) == 0

    @pytest.mark.asyncio
    async def test_oldest_pending_created_at(self):
        """最早 PENDING 任务时间只统计 PENDING 状态"""
        repo = MemoryTaskRepository()
        now = datetime.now(timezone.utc)

        assert await repo.oldest_pending_created_at() is None

        await repo.save(Task(
            task_id="old-pending", data={}, status=TaskStatus.PENDING,
            created_at=now - timedelta(seconds=30),
        ))
        await repo.save(Task(
            task_id="new-running", data={}, status=TaskStatus.RUNNING,
            created_at=now - timedelta(seconds=60),
        ))

        oldest = await repo.oldest_pending_created_at()
        assert oldest.timestamp() == pytest.approx(
            (now - timedelta(seconds=30)).timestamp()
        )

        await repo.update_status("old-pending", TaskStatus.SUCCESS)
        assert await repo.oldest_pending_created_at() is None

    @pytest.mark.asyncio
    async def test_queue_count_by_priority(self):
        """队列按优先级分组计数"""
        repo = MemoryQueueRepository()

        await repo.push("q-1", 0)
        await repo.push("q-2", 2)
        await repo.push("q-3", 2)

        assert await repo.count_by_priority() == {0: 1, 2: 2}

        await repo.clear()
        assert await repo.count_by_priority() == {}

    @pytest.mark.asyncio
    async def test_checkpoint_count(self):
        """checkpoint 版本总数"""
        from neotask.storage.memory import MemoryCheckpointRepository

        repo = MemoryCheckpointRepository()
        assert await repo.count() == 0

        await repo.save("ckpt-task", 1, {"step": 1})
        await repo.save("ckpt-task", 2, {"step": 2})
        await repo.save("other-task", 1, {"step": 1})

        assert await repo.count() == 3

        await repo.delete("ckpt-task")
        assert await repo.count() == 1

    @pytest.mark.asyncio
    async def test_delete_expired_terminal(self):
        """测试按 ttl 与统一保留时长清理终态任务"""
        repo = MemoryTaskRepository()
        now = datetime.now(timezone.utc)

        await repo.save(Task(
            task_id="exp-ttl", data={}, status=TaskStatus.SUCCESS,
            ttl=1, completed_at=now - timedelta(seconds=10),
        ))
        await repo.save(Task(
            task_id="fresh", data={}, status=TaskStatus.SUCCESS,
            ttl=3600, completed_at=now,
        ))
        await repo.save(Task(
            task_id="active", data={}, status=TaskStatus.PENDING,
            ttl=1, created_at=now - timedelta(seconds=10),
        ))

        deleted = await repo.delete_expired_terminal()

        assert deleted == ["exp-ttl"]
        assert await repo.get("fresh") is not None
        assert await repo.get("active") is not None

        await repo.save(Task(
            task_id="exp-time", data={}, status=TaskStatus.FAILED,
            ttl=3600, completed_at=now - timedelta(seconds=10),
        ))
        deleted = await repo.delete_expired_terminal(max_age_seconds=5)
        assert deleted == ["exp-time"]

    @pytest.mark.asyncio
    async def test_update_status(self):
        """测试更新状态"""
        repo = MemoryTaskRepository()

        task = Task(task_id="test-status", data={}, status=TaskStatus.PENDING)
        await repo.save(task)

        await repo.update_status("test-status", TaskStatus.RUNNING)

        updated = await repo.get("test-status")
        assert updated.status == TaskStatus.RUNNING

    @pytest.mark.asyncio
    async def test_queue_repository(self):
        """测试队列存储"""
        repo = MemoryQueueRepository()

        await repo.push("task-1", 5)
        await repo.push("task-2", 1)
        await repo.push("task-3", 3)

        assert await repo.size() == 3

        popped = await repo.pop(2)
        assert popped == ["task-2", "task-3"]

        assert await repo.size() == 1

        await repo.clear()
        assert await repo.size() == 0


# ========== SQLite 存储测试 ==========

class TestSQLiteStorage:
    """测试 SQLite 存储"""

    @pytest.fixture
    async def sqlite_task_repo(self):
        """创建 SQLite 任务存储"""
        db_path = None
        repo = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
                db_path = f.name
            repo = SQLiteTaskRepository(db_path)
            await repo._ensure_init()
            yield repo
        finally:
            if repo:
                # 确保关闭数据库连接
                if hasattr(repo, 'close'):
                    await repo.close()
            if db_path and os.path.exists(db_path):
                # 等待文件释放
                await asyncio.sleep(0.1)
                try:
                    os.unlink(db_path)
                except PermissionError:
                    # 如果还是被占用，延迟删除
                    await asyncio.sleep(0.5)
                    try:
                        os.unlink(db_path)
                    except PermissionError:
                        pass  # 忽略，让系统清理

    @pytest.fixture
    async def sqlite_queue_repo(self):
        """创建 SQLite 队列存储"""
        db_path = None
        repo = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
                db_path = f.name
            repo = SQLiteQueueRepository(db_path)
            yield repo
        finally:
            if repo:
                # 确保关闭数据库连接
                if hasattr(repo, 'close'):
                    await repo.close()
            if db_path and os.path.exists(db_path):
                await asyncio.sleep(0.1)
                try:
                    os.unlink(db_path)
                except PermissionError:
                    await asyncio.sleep(0.5)
                    try:
                        os.unlink(db_path)
                    except PermissionError:
                        pass

    @pytest.mark.asyncio
    async def test_task_crud(self, sqlite_task_repo):
        """测试任务 CRUD"""
        repo = sqlite_task_repo

        task = Task(
            task_id="sqlite-test-1",
            data={"test": "data"},
            priority=TaskPriority.NORMAL
        )

        await repo.save(task)
        retrieved = await repo.get("sqlite-test-1")
        assert retrieved is not None
        assert retrieved.task_id == "sqlite-test-1"

        await repo.delete("sqlite-test-1")
        assert await repo.get("sqlite-test-1") is None

    @pytest.mark.asyncio
    async def test_task_exists(self, sqlite_task_repo):
        """测试任务存在性"""
        repo = sqlite_task_repo

        task = Task(task_id="exists-test", data={})
        await repo.save(task)

        assert await repo.exists("exists-test") is True
        assert await repo.exists("non-existent") is False

    @pytest.mark.asyncio
    async def test_list_by_status(self, sqlite_task_repo):
        """测试按状态列出"""
        repo = sqlite_task_repo

        tasks = [
            Task(task_id="s-pending-1", data={}, status=TaskStatus.PENDING),
            Task(task_id="s-pending-2", data={}, status=TaskStatus.PENDING),
            Task(task_id="s-running-1", data={}, status=TaskStatus.RUNNING),
        ]

        for task in tasks:
            await repo.save(task)

        pending = await repo.list_by_status(TaskStatus.PENDING)
        assert len(pending) == 2

    @pytest.mark.asyncio
    async def test_recent_pages_are_stable_across_statuses(self, sqlite_task_repo):
        await assert_stable_recent_pages(sqlite_task_repo)

    @pytest.mark.asyncio
    async def test_count_by_status(self, sqlite_task_repo):
        """测试按状态计数"""
        repo = sqlite_task_repo

        for i in range(4):
            await repo.save(Task(task_id=f"s-count-{i}", data={}, status=TaskStatus.SUCCESS))
        await repo.save(Task(task_id="s-count-failed", data={}, status=TaskStatus.FAILED))

        assert await repo.count_by_status(TaskStatus.SUCCESS) == 4
        assert await repo.count_by_status(TaskStatus.FAILED) == 1
        assert await repo.count_by_status(TaskStatus.PENDING) == 0

    @pytest.mark.asyncio
    async def test_oldest_pending_created_at(self, sqlite_task_repo):
        """最早 PENDING 任务时间走 MIN(created_at) 查询"""
        repo = sqlite_task_repo
        now = datetime.now(timezone.utc)

        assert await repo.oldest_pending_created_at() is None

        await repo.save(Task(
            task_id="s-old-pending", data={}, status=TaskStatus.PENDING,
            created_at=now - timedelta(seconds=30),
        ))
        await repo.save(Task(
            task_id="s-new-running", data={}, status=TaskStatus.RUNNING,
            created_at=now - timedelta(seconds=60),
        ))

        oldest = await repo.oldest_pending_created_at()
        assert oldest.timestamp() == pytest.approx(
            (now - timedelta(seconds=30)).timestamp()
        )

    @pytest.mark.asyncio
    async def test_delete_expired_terminal(self, sqlite_task_repo):
        """测试 SQLite 终态任务清理"""
        repo = sqlite_task_repo
        now = datetime.now(timezone.utc)

        await repo.save(Task(
            task_id="s-exp-ttl", data={}, status=TaskStatus.SUCCESS,
            ttl=1, completed_at=now - timedelta(seconds=10),
        ))
        await repo.save(Task(
            task_id="s-fresh", data={}, status=TaskStatus.SUCCESS,
            ttl=3600, completed_at=now,
        ))
        await repo.save(Task(
            task_id="s-active", data={}, status=TaskStatus.RUNNING,
            ttl=1, created_at=now - timedelta(seconds=10),
        ))

        deleted = await repo.delete_expired_terminal()

        assert deleted == ["s-exp-ttl"]
        assert await repo.get("s-fresh") is not None
        assert await repo.get("s-active") is not None

    @pytest.mark.asyncio
    async def test_queue_crud(self, sqlite_queue_repo):
        """测试队列 CRUD"""
        repo = sqlite_queue_repo

        await repo.push("q-task-1", 5)
        await repo.push("q-task-2", 1)

        assert await repo.size() == 2

        popped = await repo.pop(2)
        assert set(popped) == {"q-task-1", "q-task-2"}

        assert await repo.size() == 0

    @pytest.mark.asyncio
    async def test_queue_remove(self, sqlite_queue_repo):
        """测试队列移除"""
        repo = sqlite_queue_repo

        await repo.push("remove-test-1", 5)
        await repo.push("remove-test-2", 1)

        removed = await repo.remove("remove-test-1")
        assert removed is True

        assert await repo.size() == 1

    @pytest.mark.asyncio
    async def test_queue_count_by_priority(self, sqlite_queue_repo):
        """队列按优先级分组计数"""
        repo = sqlite_queue_repo

        await repo.push("s-q-1", 0)
        await repo.push("s-q-2", 2)
        await repo.push("s-q-3", 2)

        assert await repo.count_by_priority() == {0: 1, 2: 2}

    @pytest.mark.asyncio
    async def test_checkpoint_count(self):
        """checkpoint 版本总数"""
        db_path = None
        repo = None
        task_repo = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
                db_path = f.name
            # save() 会同步更新 tasks.checkpoint_version，需要先建任务表
            task_repo = SQLiteTaskRepository(db_path)
            await task_repo.ensure_ready()
            repo = SQLiteCheckpointRepository(db_path)
            assert await repo.count() == 0

            await repo.save("s-ckpt-task", 1, {"step": 1})
            await repo.save("s-ckpt-task", 2, {"step": 2})
            await repo.save("s-other-task", 1, {"step": 1})

            assert await repo.count() == 3

            await repo.delete("s-ckpt-task")
            assert await repo.count() == 1
        finally:
            if repo is not None:
                await repo.close()
            if task_repo is not None:
                await task_repo.close()
            if db_path and os.path.exists(db_path):
                try:
                    os.unlink(db_path)
                except PermissionError:
                    pass


# ========== Redis 存储测试（需要 Redis 服务） ==========

@pytest.mark.skipif(
    not os.environ.get("REDIS_TEST_URL"),
    reason="REDIS_TEST_URL environment variable not set"
)
class TestRedisStorage:
    """测试 Redis 存储（需要 Redis 服务）"""

    @pytest.fixture
    async def redis_task_repo(self):
        """创建 Redis 任务存储"""
        redis_url = os.environ["REDIS_TEST_URL"]
        repo = RedisTaskRepository(redis_url)
        yield repo
        await repo.close()

    @pytest.fixture
    async def redis_queue_repo(self):
        """创建 Redis 队列存储"""
        redis_url = os.environ["REDIS_TEST_URL"]
        repo = RedisQueueRepository(redis_url)
        yield repo
        await repo.close()

    @pytest.fixture(autouse=True)
    async def redis_raw(self):
        """清空测试库并返回原始客户端。

        其它模块（尤其集成测试）可能在同一个测试库遗留键，精确分页/索引断言
        需要从空库开始；只在专用测试库执行，绝不指向生产库。
        """
        import redis.asyncio as aioredis

        client = aioredis.from_url(
            os.environ["REDIS_TEST_URL"], decode_responses=True
        )
        await client.flushdb()
        try:
            yield client
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_task_crud(self, redis_task_repo):
        """测试任务 CRUD"""
        repo = redis_task_repo

        task = Task(
            task_id="redis-test-1",
            data={"test": "redis"},
            priority=TaskPriority.CRITICAL
        )

        await repo.save(task)
        retrieved = await repo.get("redis-test-1")
        assert retrieved is not None
        assert retrieved.task_id == "redis-test-1"

        await repo.delete("redis-test-1")
        assert await repo.get("redis-test-1") is None

    @pytest.mark.asyncio
    async def test_task_exists(self, redis_task_repo):
        """测试任务存在性"""
        repo = redis_task_repo

        task = Task(task_id="redis-exists", data={})
        await repo.save(task)

        assert await repo.exists("redis-exists") is True
        await repo.delete("redis-exists")

    @pytest.mark.asyncio
    async def test_recent_pages_are_stable_across_statuses(self, redis_task_repo):
        await assert_stable_recent_pages(redis_task_repo)

    @pytest.mark.asyncio
    async def test_created_index_is_maintained_by_all_creation_paths(
        self, redis_task_repo, redis_queue_repo, redis_raw
    ):
        base = datetime(2026, 1, 1, tzinfo=timezone.utc)
        specs = [
            Task(task_id="redis-index-save", data={}, created_at=base),
            Task(task_id="redis-index-absent", data={}, created_at=base),
            Task(task_id="redis-index-batch", data={}, created_at=base),
            Task(task_id="redis-index-submit", data={}, created_at=base),
            Task(task_id="redis-index-submit-batch", data={}, created_at=base),
        ]
        try:
            await redis_task_repo.save(specs[0])
            assert await redis_task_repo.save_if_absent(specs[1])
            assert await redis_task_repo.save_batch(specs[2:3]) == [specs[2].task_id]
            assert await redis_task_repo.save_if_absent_and_enqueue(specs[3], 100)
            saved, queued = await redis_task_repo.save_batch_if_absent_and_enqueue(
                specs[4:], 100
            )
            assert saved == [specs[4].task_id]
            assert queued == [True]

            recent = await redis_task_repo.list_recent(limit=10)
            assert {task.task_id for task in recent} >= {task.task_id for task in specs}
            for task in specs:
                score = await redis_raw.zscore(_CREATED_INDEX_KEY, task.task_id)
                assert score == -task.created_at.timestamp()
        finally:
            await redis_task_repo.delete_batch([task.task_id for task in specs])
            for task in specs:
                await redis_queue_repo.remove(task.task_id)

    @pytest.mark.asyncio
    async def test_created_index_backfills_legacy_tasks_and_cleans_stale_members(
        self, redis_task_repo, redis_raw
    ):
        task_id = "redis-index-legacy"
        stale_id = "redis-index-stale"
        marker_before = await redis_raw.get(_CREATED_INDEX_READY_KEY)
        created_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
        task = Task(task_id=task_id, data={}, status=TaskStatus.PENDING, created_at=created_at)
        try:
            await redis_raw.delete(_CREATED_INDEX_READY_KEY)
            await redis_raw.set(redis_key(f"task:{task_id}"), json.dumps(task.to_dict()))
            await redis_raw.zadd(_CREATED_INDEX_KEY, {stale_id: 0.0})

            await redis_task_repo.ensure_ready()

            assert await redis_raw.zscore(_CREATED_INDEX_KEY, task_id) == (
                -created_at.timestamp()
            )
            recent = await redis_task_repo.list_recent(limit=1)
            assert recent[0].task_id == task_id
            assert await redis_raw.zscore(_CREATED_INDEX_KEY, stale_id) is None
        finally:
            await redis_raw.delete(redis_key(f"task:{task_id}"))
            await redis_raw.zrem(_CREATED_INDEX_KEY, task_id, stale_id)
            if marker_before is None:
                await redis_raw.delete(_CREATED_INDEX_READY_KEY)
            else:
                await redis_raw.set(_CREATED_INDEX_READY_KEY, marker_before)

    @pytest.mark.asyncio
    async def test_count_by_status(self, redis_task_repo):
        """测试按状态计数（SCARD，不读取任务实体）"""
        repo = redis_task_repo
        before = await repo.count_by_status(TaskStatus.PENDING)
        task_ids = [f"redis-count-{i}" for i in range(2)]

        for task_id in task_ids:
            await repo.save(Task(task_id=task_id, data={}, status=TaskStatus.PENDING))

        assert await repo.count_by_status(TaskStatus.PENDING) == before + 2

        for task_id in task_ids:
            await repo.delete(task_id)

    @pytest.mark.asyncio
    async def test_oldest_pending_created_at(self, redis_task_repo):
        """最早 PENDING 任务时间（状态集合 + MGET）"""
        repo = redis_task_repo
        now = datetime.now(timezone.utc)
        old_id = "redis-old-pending"
        running_id = "redis-old-running"

        await repo.save(Task(
            task_id=old_id, data={}, status=TaskStatus.PENDING,
            created_at=now - timedelta(seconds=30),
        ))
        await repo.save(Task(
            task_id=running_id, data={}, status=TaskStatus.RUNNING,
            created_at=now - timedelta(seconds=60),
        ))

        try:
            oldest = await repo.oldest_pending_created_at()
            assert oldest is not None
            assert oldest.timestamp() <= (
                now - timedelta(seconds=29)
            ).timestamp()
        finally:
            await repo.delete(old_id)
            await repo.delete(running_id)

    @pytest.mark.asyncio
    async def test_delete_expired_terminal(self, redis_task_repo):
        """测试 Redis 终态过期索引清理"""
        repo = redis_task_repo
        now = datetime.now(timezone.utc)
        expired_id = "redis-exp-ttl"
        fresh_id = "redis-fresh"

        await repo.save(Task(
            task_id=expired_id, data={}, status=TaskStatus.SUCCESS,
            ttl=1, completed_at=now - timedelta(seconds=10),
        ))
        await repo.save(Task(
            task_id=fresh_id, data={}, status=TaskStatus.SUCCESS,
            ttl=3600, completed_at=now,
        ))

        deleted = await repo.delete_expired_terminal()

        assert expired_id in deleted
        assert await repo.get(expired_id) is None
        assert await repo.get(fresh_id) is not None

        await repo.delete(fresh_id)

    @pytest.mark.asyncio
    async def test_queue_crud(self, redis_queue_repo):
        """测试队列 CRUD"""
        repo = redis_queue_repo

        await repo.push("redis-q-1", 5)
        await repo.push("redis-q-2", 1)

        assert await repo.size() == 2

        popped = await repo.pop(2)
        assert set(popped) == {"redis-q-1", "redis-q-2"}

        assert await repo.size() == 0

    @pytest.mark.asyncio
    async def test_queue_count_by_priority(self, redis_queue_repo):
        """队列按优先级分组计数（pipeline ZCOUNT）"""
        repo = redis_queue_repo
        task_ids = ["redis-pq-a", "redis-pq-b", "redis-pq-c"]
        before = await repo.count_by_priority()

        await repo.push(task_ids[0], TaskPriority.CRITICAL.value)
        await repo.push(task_ids[1], TaskPriority.NORMAL.value)
        await repo.push(task_ids[2], TaskPriority.NORMAL.value)

        try:
            after = await repo.count_by_priority()
            critical = TaskPriority.CRITICAL.value
            normal = TaskPriority.NORMAL.value
            assert after.get(critical, 0) == before.get(critical, 0) + 1
            assert after.get(normal, 0) == before.get(normal, 0) + 2
        finally:
            for task_id in task_ids:
                await repo.remove(task_id)

    @pytest.mark.asyncio
    async def test_checkpoint_count(self):
        """checkpoint 版本总数（SCAN + HLEN）"""
        repo = RedisCheckpointRepository(os.environ["REDIS_TEST_URL"])
        task_id = "redis-ckpt-count"
        try:
            before = await repo.count()
            await repo.save(task_id, 1, {"step": 1})
            await repo.save(task_id, 2, {"step": 2})

            assert await repo.count() == before + 2

            await repo.delete(task_id)
            assert await repo.count() == before
        finally:
            await repo.delete(task_id)
            await repo.close()


# ========== 存储工厂测试 ==========

class TestStorageFactory:
    """测试存储工厂"""

    @pytest.mark.asyncio
    async def test_create_memory(self):
        """测试创建内存存储"""
        config = StorageConfig.memory()
        task_repo, queue_repo = StorageFactory.create(config)

        assert task_repo is not None
        assert queue_repo is not None
        assert isinstance(task_repo, MemoryTaskRepository)
        assert isinstance(queue_repo, MemoryQueueRepository)

    @pytest.mark.asyncio
    async def test_create_sqlite(self):
        """测试创建 SQLite 存储"""
        db_path = None
        task_repo = None
        queue_repo = None

        try:
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
                db_path = f.name

            config = StorageConfig.sqlite(db_path)
            task_repo, queue_repo = StorageFactory.create(config)

            assert task_repo is not None
            assert queue_repo is not None

        finally:
            # 关闭连接
            if task_repo and hasattr(task_repo, 'close'):
                await task_repo.close()
            if queue_repo and hasattr(queue_repo, 'close'):
                await queue_repo.close()

            # 删除文件
            if db_path and os.path.exists(db_path):
                await asyncio.sleep(0.1)
                try:
                    os.unlink(db_path)
                except PermissionError:
                    await asyncio.sleep(0.5)
                    try:
                        os.unlink(db_path)
                    except PermissionError:
                        pass

    def test_create_redis_without_url(self):
        """测试创建 Redis 存储但未提供 URL"""
        config = StorageConfig.redis(None)  # type: ignore
        with pytest.raises(ValueError):
            StorageFactory.create(config)

    @pytest.mark.skipif(
        not os.environ.get("REDIS_TEST_URL"),
        reason="REDIS_TEST_URL not set"
    )
    @pytest.mark.asyncio
    async def test_create_redis(self):
        """测试创建 Redis 存储"""
        config = StorageConfig.redis(os.environ["REDIS_TEST_URL"])
        task_repo, queue_repo = StorageFactory.create(config)

        assert task_repo is not None
        assert queue_repo is not None
        assert isinstance(task_repo, RedisTaskRepository)
        assert isinstance(queue_repo, RedisQueueRepository)

        await task_repo.close()
        await queue_repo.close()


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--asyncio-mode=auto"])
