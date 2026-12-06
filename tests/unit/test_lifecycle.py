"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_lifecycle.py
@Description: 任务生命周期管理器单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import subprocess
import sys
import textwrap
from datetime import datetime, timedelta, timezone

import pytest

from neotask.core.lifecycle import TaskLifecycleManager
from neotask.event.bus import EventBus
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.storage.memory import MemoryTaskRepository

# ========== 测试辅助函数 ==========

def get_utc_now():
    """获取当前 UTC 时间"""
    return datetime.now(timezone.utc)


class TestPendingRestoreContract:
    async def test_zero_limit_restores_nothing(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo)
        await repo.save(Task(task_id="pending", data={}))
        await repo.save(Task(
            task_id="abandoned", data={},
            status=TaskStatus.RUNNING, node_id="dead-node",
        ))
        pushed = []

        async def push(task_id, priority):
            pushed.append(task_id)
            return True

        monkeypatch.setattr(
            manager, "_is_abandoned_local_node", lambda node_id: True
        )
        assert await manager.restore_pending_tasks(push, limit=0) == 0
        assert await manager.restore_abandoned_running_tasks(
            push, limit=0
        ) == 0
        assert pushed == []

    async def test_restore_skips_tasks_never_enqueued(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        restorable = await manager.create_task({"kind": "queued"})
        explicit = await manager.create_task(
            {"kind": "explicit"}, restore_pending=False
        )
        pushed = []

        async def push(task_id, priority):
            pushed.append(task_id)
            return True

        assert await manager.restore_pending_tasks(push) == 1
        assert pushed == [restorable.task_id]
        assert (await manager.get_task(explicit.task_id)).restore_pending is False

    async def test_restore_scans_beyond_default_page_size(self):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo)
        tasks = [
            Task(task_id=f"restore-{index}", data={"index": index})
            for index in range(1005)
        ]
        await repo.save_batch(tasks)
        pushed = []

        async def push(task_id, priority):
            pushed.append(task_id)
            return True

        assert await manager.restore_pending_tasks(push) == 1005
        assert len(set(pushed)) == 1005

    async def test_restore_does_not_skip_shifted_page(self, monkeypatch):
        """分页间任务状态变化时，固定 offset 不得漏掉边界任务"""
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo)
        tasks = [
            Task(task_id=f"restore-{index}", data={"index": index})
            for index in range(1005)
        ]
        await repo.save_batch(tasks)
        original_list = repo.list_by_status
        calls = 0

        async def shifting_list(status, limit=100, offset=0):
            nonlocal calls
            calls += 1
            page = await original_list(status, limit=limit, offset=offset)
            if calls == 1 and page:
                page[0].status = TaskStatus.RUNNING
                await repo.save(page[0])
            return page

        monkeypatch.setattr(repo, "list_by_status", shifting_list)
        pushed = []

        async def push(task_id, priority):
            pushed.append(task_id)
            return True

        assert await manager.restore_pending_tasks(push) == 1005
        assert len(set(pushed)) == 1005
        assert "restore-1000" in pushed

    async def test_abandoned_restore_scans_beyond_default_page_size(
            self, monkeypatch
    ):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo)
        tasks = [
            Task(
                task_id=f"abandoned-{index}",
                data={"index": index},
                status=TaskStatus.RUNNING,
                node_id="dead-node",
            )
            for index in range(1005)
        ]
        await repo.save_batch(tasks)
        monkeypatch.setattr(
            manager, "_is_abandoned_local_node", lambda node_id: True
        )
        pushed = []

        async def push(task_id, priority):
            pushed.append(task_id)
            return True

        assert await manager.restore_abandoned_running_tasks(push) == 1005
        assert len(set(pushed)) == 1005

    async def test_failed_explicit_enqueue_keeps_restore_disabled(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        task = await manager.create_task({}, restore_pending=False)

        async def reject(task_id, priority, delay):
            return False

        assert await manager.enqueue_pending_task(
            task.task_id, task.priority.value, 0, 1, reject
        ) is False
        assert (await manager.get_task(task.task_id)).restore_pending is False

        async def accept(task_id, priority, delay):
            return True

        assert await manager.enqueue_pending_task(
            task.task_id, task.priority.value, 0, 1, accept
        ) is True
        assert (await manager.get_task(task.task_id)).restore_pending is True
    async def test_concurrent_enqueue_failure_cannot_undo_success(self):
        manager = TaskLifecycleManager(MemoryTaskRepository())
        task = await manager.create_task({}, restore_pending=False)
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        calls = 0

        async def push(task_id, priority, delay):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                await release_first.wait()
                return False
            return True

        first = asyncio.create_task(manager.enqueue_pending_task(
            task.task_id, task.priority.value, 0, 1, push
        ))
        await first_started.wait()
        second = asyncio.create_task(manager.enqueue_pending_task(
            task.task_id, task.priority.value, 0, 1, push
        ))
        await asyncio.sleep(0)
        assert calls == 1
        release_first.set()
        assert await asyncio.gather(first, second) == [False, True]
        assert (await manager.get_task(task.task_id)).restore_pending is True

    async def test_atomic_enqueue_does_not_restore_stale_cache(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo)
        task = await manager.create_task({}, restore_pending=False)

        async def finish_before_return(task_id, priority, delay, max_size):
            current = await repo.get(task_id)
            current.status = TaskStatus.SUCCESS
            current.result = {"done": True}
            await repo.save(current)
            return True

        monkeypatch.setattr(repo, "mark_restorable_and_enqueue", finish_before_return)
        assert await manager.enqueue_pending_task(
            task.task_id, task.priority.value, 0, 1, None
        ) is True
        cached = await manager.get_task(task.task_id)
        assert cached.status == TaskStatus.SUCCESS
        assert cached.result == {"done": True}


# ========== 基础功能测试 ==========

class TestLifecycleBasic:
    """测试基础功能"""

    @pytest.fixture
    async def lifecycle(self):
        """创建生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus)
        yield manager, event_bus
        # 清理
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_create_task(self, lifecycle):
        """测试创建任务"""
        manager, _ = lifecycle

        task = await manager.create_task(
            data={"test": "data"},
            priority=TaskPriority.HIGH
        )

        assert task is not None
        assert task.task_id is not None
        assert task.data == {"test": "data"}
        assert task.status == TaskStatus.PENDING
        assert task.priority == TaskPriority.HIGH

    @pytest.mark.asyncio
    async def test_get_task(self, lifecycle):
        """测试获取任务"""
        manager, _ = lifecycle

        created = await manager.create_task(data={"test": "get"})
        retrieved = await manager.get_task(created.task_id)

        assert retrieved is not None
        assert retrieved.task_id == created.task_id
        assert retrieved.data == {"test": "get"}

    @pytest.mark.asyncio
    async def test_get_nonexistent_task(self, lifecycle):
        """测试获取不存在的任务"""
        manager, _ = lifecycle

        task = await manager.get_task("nonexistent")
        assert task is None

    @pytest.mark.asyncio
    async def test_start_task(self, lifecycle):
        """测试开始任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "start"})
        assert task.status == TaskStatus.PENDING

        success = await manager.start_task(task.task_id, "node-1")
        assert success is True

        updated = await manager.get_task(task.task_id)
        assert updated.status == TaskStatus.RUNNING
        assert updated.node_id == "node-1"
        assert updated.started_at is not None

    @pytest.mark.asyncio
    async def test_start_already_running_task(self, lifecycle):
        """测试开始已运行的任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "start"})
        await manager.start_task(task.task_id, "node-1")

        # 第二次启动应该失败
        success = await manager.start_task(task.task_id, "node-2")
        assert success is False

    @pytest.mark.asyncio
    async def test_complete_task(self, lifecycle):
        """测试完成任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "complete"})
        await manager.start_task(task.task_id, "node-1")

        success = await manager.complete_task(task.task_id, {"result": "ok"})
        assert success is True

        updated = await manager.get_task(task.task_id)
        assert updated.status == TaskStatus.SUCCESS
        assert updated.result == {"result": "ok"}
        assert updated.completed_at is not None

    @pytest.mark.asyncio
    async def test_fail_task(self, lifecycle):
        """测试任务失败"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "fail"})
        await manager.start_task(task.task_id, "node-1")

        success = await manager.fail_task(task.task_id, "Something went wrong")
        assert success is True

        updated = await manager.get_task(task.task_id)
        assert updated.status == TaskStatus.FAILED
        assert updated.error == "Something went wrong"

    @pytest.mark.asyncio
    async def test_cancel_task(self, lifecycle):
        """测试取消任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "cancel"})

        success = await manager.cancel_task(task.task_id)
        assert success is True

        updated = await manager.get_task(task.task_id)
        assert updated.status == TaskStatus.CANCELLED

    @pytest.mark.asyncio
    async def test_cancel_running_task(self, lifecycle):
        """测试取消运行中的任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "cancel"})
        await manager.start_task(task.task_id, "node-1")

        success = await manager.cancel_task(task.task_id)
        assert success is True

        updated = await manager.get_task(task.task_id)
        assert updated.status == TaskStatus.CANCELLED

    @pytest.mark.asyncio
    async def test_delete_task(self, lifecycle):
        """测试删除任务"""
        manager, _ = lifecycle

        task = await manager.create_task(data={"test": "delete"})

        success = await manager.delete_task(task.task_id)
        assert success is True

        deleted = await manager.get_task(task.task_id)
        assert deleted is None


# ========== 统计功能测试 ==========

class TestLifecycleStats:
    """测试统计功能"""

    @pytest.fixture
    async def lifecycle(self):
        """创建生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus)
        yield manager
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_get_stats_empty(self, lifecycle):
        """测试空统计"""
        manager = lifecycle

        stats = await manager.get_task_stats()

        assert stats.total == 0
        assert stats.pending == 0
        assert stats.running == 0
        assert stats.completed == 0
        assert stats.failed == 0
        assert stats.cancelled == 0

    @pytest.mark.asyncio
    async def test_get_stats_with_tasks(self, lifecycle):
        """测试有任务时的统计"""
        manager = lifecycle

        # 创建各种状态的任务
        pending = await manager.create_task(data={"id": 1})
        running = await manager.create_task(data={"id": 2})
        await manager.start_task(running.task_id, "node-1")
        success = await manager.create_task(data={"id": 3})
        await manager.start_task(success.task_id, "node-1")
        await manager.complete_task(success.task_id, {"ok": True})
        failed = await manager.create_task(data={"id": 4})
        await manager.start_task(failed.task_id, "node-1")
        await manager.fail_task(failed.task_id, "error")
        cancelled = await manager.create_task(data={"id": 5})
        await manager.cancel_task(cancelled.task_id)

        stats = await manager.get_task_stats()

        assert stats.total == 5
        assert stats.pending == 1
        assert stats.running == 1
        assert stats.completed == 1
        assert stats.failed == 1
        assert stats.cancelled == 1

    @pytest.mark.asyncio
    async def test_success_rate(self, lifecycle):
        """测试成功率计算"""
        manager = lifecycle

        # 创建成功和失败的任务
        for i in range(8):
            task = await manager.create_task(data={"id": i})
            await manager.start_task(task.task_id, "node-1")
            await manager.complete_task(task.task_id, {"ok": True})

        for i in range(2):
            task = await manager.create_task(data={"id": i + 8})
            await manager.start_task(task.task_id, "node-1")
            await manager.fail_task(task.task_id, "error")

        stats = await manager.get_task_stats()

        # 成功率 = 8 / (8 + 2) = 0.8
        assert stats.success_rate == 0.8

    @pytest.mark.asyncio
    async def test_get_stats_not_capped_above_ten_thousand(self, lifecycle):
        """统计超过 1 万任务时不能被内部批量上限截断"""
        manager = lifecycle
        total = 10_005
        tasks = [
            Task(task_id=f"bulk-{i}", data={}, status=TaskStatus.SUCCESS)
            for i in range(total)
        ]
        await manager._task_repo.save_batch(tasks)

        stats = await manager.get_task_stats()

        assert stats.total == total
        assert stats.completed == total


# ========== 过期清理测试 ==========

class TestLifecycleCleanup:
    """测试过期清理功能"""

    @pytest.fixture
    async def lifecycle(self):
        """创建生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus)
        yield manager
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_cleanup_expired_tasks(self, lifecycle):
        """测试清理过期任务"""
        manager = lifecycle

        # 创建新任务（不应被清理）
        new_task = await manager.create_task(
            data={"test": "new"},
            ttl=3600
        )

        # 创建已完成的任务
        completed_task = await manager.create_task(
            data={"test": "completed"},
            ttl=1  # TTL 1秒
        )
        await manager.start_task(completed_task.task_id, "node-1")
        await manager.complete_task(completed_task.task_id, {"ok": True})

        # 等待任务过期
        await asyncio.sleep(1.5)

        # 执行清理
        cleaned = await manager.cleanup_expired()

        # 验证
        assert cleaned >= 1

        # 新任务应该还在
        assert await manager.get_task(new_task.task_id) is not None

        # 过期任务应该被删除
        assert await manager.get_task(completed_task.task_id) is None

    @pytest.mark.asyncio
    async def test_cleanup_by_time(self, lifecycle):
        """测试按时间清理"""
        manager = lifecycle

        # 创建旧任务 - 直接通过存储层创建并手动修改时间
        old_task = await manager.create_task(data={"test": "old"})

        # 完成旧任务（这样才能被清理）
        await manager.start_task(old_task.task_id, "node-1")
        await manager.complete_task(old_task.task_id, {"ok": True})

        # 手动修改 completed_at 为过去时间（2天前）；必须作用于当前任务对象，
        # 生命周期写入会换用独立副本，早期拿到的句柄可能已不是缓存里的那个
        stored = await manager.get_task(old_task.task_id)
        stored.completed_at = datetime.now(timezone.utc) - timedelta(days=2)
        await manager._task_repo.save(stored)

        # 更新缓存
        if manager._cache_enabled:
            with manager._lock:
                manager._cache[stored.task_id] = stored

        # 创建新任务
        new_task = await manager.create_task(data={"test": "new"})
        await manager.start_task(new_task.task_id, "node-1")
        await manager.complete_task(new_task.task_id, {"ok": True})

        # 验证旧任务的 completed_at 已修改
        verify_old = await manager.get_task(old_task.task_id)
        assert verify_old is not None
        assert verify_old.completed_at is not None
        age = (datetime.now(timezone.utc) - verify_old.completed_at).total_seconds()
        print(f"Old task age: {age} seconds (should be ~172800)")

        # 按1天时间清理
        cleaned = await manager.cleanup_expired_by_time(max_age_seconds=86400)

        print(f"Cleaned count: {cleaned}")
        assert cleaned >= 1, f"Expected at least 1 cleaned, got {cleaned}"

        # 旧任务应该被删除
        assert await manager.get_task(old_task.task_id) is None

        # 新任务应该还在
        assert await manager.get_task(new_task.task_id) is not None

    @pytest.mark.asyncio
    async def test_no_cleanup_active_tasks(self, lifecycle):
        """测试不会清理活跃任务"""
        manager = lifecycle

        # 创建运行中的任务（不应被清理）
        running_task = await manager.create_task(
            data={"test": "running"},
            ttl=1
        )
        await manager.start_task(running_task.task_id, "node-1")

        await asyncio.sleep(1.5)

        cleaned = await manager.cleanup_expired()

        # 运行中的任务不应被清理
        assert await manager.get_task(running_task.task_id) is not None


# ========== 等待功能测试 ==========

class TestLifecycleWait:
    """测试等待功能"""

    @pytest.fixture
    async def lifecycle(self):
        """创建生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus)
        yield manager
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_wait_for_completion(self, lifecycle):
        """测试等待任务完成"""
        manager = lifecycle

        task = await manager.create_task(data={"test": "wait"})

        # 异步完成任务
        async def complete_after_delay():
            await asyncio.sleep(0.2)
            await manager.start_task(task.task_id, "node-1")
            await manager.complete_task(task.task_id, {"result": "done"})

        # 创建任务但不等待
        asyncio.create_task(complete_after_delay())

        # 给任务一点时间启动
        await asyncio.sleep(0.05)

        # 等待完成
        result = await manager.wait_for_task(task.task_id, timeout=5)

        assert result == {"result": "done"}

    @pytest.mark.asyncio
    async def test_wait_for_failure(self, lifecycle):
        """测试等待失败任务"""
        manager = lifecycle

        task = await manager.create_task(data={"test": "wait_fail"})

        async def fail_after_delay():
            await asyncio.sleep(0.2)
            await manager.start_task(task.task_id, "node-1")
            await manager.fail_task(task.task_id, "Task failed")

        asyncio.create_task(fail_after_delay())
        await asyncio.sleep(0.05)

        with pytest.raises(Exception) as exc_info:
            await manager.wait_for_task(task.task_id, timeout=5)

        assert "failed" in str(exc_info.value).lower()

    @pytest.mark.asyncio
    async def test_wait_for_already_completed(self, lifecycle):
        """测试等待已完成的任务"""
        manager = lifecycle

        task = await manager.create_task(data={"test": "already_done"})
        await manager.start_task(task.task_id, "node-1")
        await manager.complete_task(task.task_id, {"result": "done"})

        # 直接返回结果，不需要等待
        result = await manager.wait_for_task(task.task_id, timeout=1)

        assert result == {"result": "done"}

    @pytest.mark.asyncio
    async def test_wait_for_nonexistent_task(self, lifecycle):
        """测试等待不存在的任务"""
        manager = lifecycle

        from neotask.common.exceptions import TaskNotFoundError

        with pytest.raises(TaskNotFoundError):
            await manager.wait_for_task("nonexistent", timeout=1)


# ========== 缓存测试 ==========

class TestLifecycleCache:
    """测试缓存功能"""

    class _DelayedReadRepo(MemoryTaskRepository):
        """可阻塞 get 读取的仓储，用于构造「读快照期间发生本地写」竞态"""

        def __init__(self):
            super().__init__()
            self.delay_next_read = False
            self.read_started = asyncio.Event()
            self.release_read = asyncio.Event()

        async def get(self, task_id):
            if not self.delay_next_read:
                return await super().get(task_id)
            self.delay_next_read = False
            snapshot = await super().get(task_id)
            self.read_started.set()
            await self.release_read.wait()
            return snapshot

    @pytest.fixture
    async def lifecycle_with_cache(self):
        """创建带缓存的生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus, cache_enabled=True)
        yield manager
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.fixture
    async def lifecycle_without_cache(self):
        """创建禁用缓存的生命周期管理器"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        # 传入 cache_enabled=False
        yield TaskLifecycleManager(repo, event_bus, cache_enabled=False)
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_cache_enabled(self, lifecycle_with_cache):
        """测试缓存启用"""
        manager = lifecycle_with_cache

        task = await manager.create_task(data={"test": "cache"})

        # 第一次获取（从缓存）
        retrieved1 = await manager.get_task(task.task_id)
        # 第二次获取（从缓存）
        retrieved2 = await manager.get_task(task.task_id)

        # 应该是同一个对象
        assert retrieved1 is retrieved2

    @pytest.mark.asyncio
    async def test_stale_storage_read_does_not_overwrite_local_transition(self):
        """慢读返回的旧 PENDING 快照不能覆盖本地已写入的 RUNNING"""
        repo = self._DelayedReadRepo()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(repo, event_bus, cache_enabled=True)
        try:
            task = await manager.create_task(data={"test": "stale-read"})
            task_id = task.task_id
            # 先缓存 PENDING，确保 start_task 走缓存而不是这次慢读
            assert (await manager.get_task(task_id)).status == TaskStatus.PENDING

            repo.delay_next_read = True
            slow_read = asyncio.create_task(manager.get_task(task_id, refresh=True))
            await repo.read_started.wait()

            assert await manager.start_task(task_id, "test-node")
            assert manager._cache[task_id].status == TaskStatus.RUNNING

            repo.release_read.set()
            await slow_read

            assert manager._cache[task_id].status == TaskStatus.RUNNING
            assert await manager.complete_task(task_id, {"ok": True})
            assert (await manager.get_task(task_id)).status == TaskStatus.SUCCESS
        finally:
            await event_bus.stop()
            await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_cache_disabled(self, lifecycle_without_cache):
        """测试缓存禁用"""
        manager = lifecycle_without_cache

        task = await manager.create_task(data={"test": "no_cache"})

        # 每次获取都从存储读取
        retrieved1 = await manager.get_task(task.task_id)
        retrieved2 = await manager.get_task(task.task_id)

        # 应该是不同的对象（因为存储层返回深拷贝）
        assert retrieved1 is not retrieved2
        assert retrieved1.task_id == retrieved2.task_id
        assert retrieved1.data == retrieved2.data

    @pytest.fixture
    async def lifecycle_small_cache(self):
        """创建缓存上限极小的生命周期管理器，便于触发淘汰"""
        repo = MemoryTaskRepository()
        event_bus = EventBus()
        await event_bus.start()
        manager = TaskLifecycleManager(
            repo,
            event_bus,
            cache_enabled=True,
            cache_max_size=2,
        )
        yield manager
        await event_bus.stop()
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_cache_eviction_is_bounded_and_stats_complete(self, lifecycle_small_cache):
        """缓存超限时批量淘汰终态任务，统计仍以存储为准"""
        manager = lifecycle_small_cache

        for i in range(6):
            task = await manager.create_task(data={"i": i})
            await manager.start_task(task.task_id, "test-node")
            await manager.complete_task(task.task_id, {"i": i})

        # 高水位 = 上限 * 2：超过后一次性回收到上限附近
        assert len(manager._cache) <= 4
        assert manager._cache_evicted is True

        # 缓存不完整时必须回退到存储聚合，避免统计随淘汰缩水
        stats = await manager.get_task_stats()
        assert stats.total == 6
        assert stats.completed == 6


class TestAbandonedRunningRecovery:
    @pytest.mark.asyncio
    async def test_only_confirmed_dead_node_is_requeued(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo, EventBus())
        dead = Task(task_id="dead", data={})
        dead.start("dead-node")
        live = Task(task_id="live", data={})
        live.start("live-node")
        await repo.save(dead)
        await repo.save(live)
        monkeypatch.setattr(
            manager, "_is_abandoned_local_node", lambda node_id: node_id == "dead-node"
        )
        queued = []

        async def push(task_id, priority):
            queued.append(task_id)
            return True

        assert await manager.restore_abandoned_running_tasks(push) == 1
        assert queued == ["dead"]
        assert (await repo.get("dead")).status == TaskStatus.PENDING
        assert (await repo.get("live")).status == TaskStatus.RUNNING

    @pytest.mark.asyncio
    async def test_requeue_failure_restores_running(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo, EventBus())
        task = Task(task_id="dead", data={})
        task.start("dead-node")
        await repo.save(task)
        monkeypatch.setattr(manager, "_is_abandoned_local_node", lambda node_id: True)

        async def push(task_id, priority):
            raise RuntimeError("queue unavailable")

        assert await manager.restore_abandoned_running_tasks(push) == 0
        stored = await repo.get("dead")
        assert stored.status == TaskStatus.RUNNING
        assert stored.node_id == "dead-node"


    @pytest.mark.asyncio
    async def test_requeue_rejection_restores_running(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo, EventBus())
        task = Task(task_id="dead", data={})
        task.start("dead-node")
        await repo.save(task)
        monkeypatch.setattr(manager, "_is_abandoned_local_node", lambda node_id: True)

        async def push(task_id, priority):
            return False

        assert await manager.restore_abandoned_running_tasks(push) == 0
        stored = await repo.get("dead")
        assert stored.status == TaskStatus.RUNNING
        assert stored.node_id == "dead-node"
        assert stored.started_at == task.started_at

    @pytest.mark.asyncio
    async def test_restores_running_task_after_real_process_exit(self, tmp_path):
        from neotask.storage.sqlite import SQLiteTaskRepository

        db_path = str(tmp_path / "abandoned.db")
        child_code = textwrap.dedent(
            """
            import asyncio
            import os
            import socket
            import sys
            from neotask.models.task import Task
            from neotask.storage.sqlite import SQLiteTaskRepository

            async def main():
                repo = SQLiteTaskRepository(sys.argv[1])
                task = Task(task_id="crashed", data={"payload": 1})
                task.start(f"{socket.gethostname()}-{os.getpid()}")
                await repo.save(task)
                await repo.close()
                print(os.getpid())

            asyncio.run(main())
            """
        )
        def run_child():
            return subprocess.run(
                [sys.executable, "-c", child_code, db_path],
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )

        completed = await asyncio.get_running_loop().run_in_executor(None, run_child)
        assert completed.stdout.strip().isdigit()

        repo = SQLiteTaskRepository(db_path)
        manager = TaskLifecycleManager(repo, EventBus())
        queued = []

        async def push(task_id, priority):
            queued.append((task_id, priority))
            return True

        try:
            assert await manager.restore_abandoned_running_tasks(push) == 1
            assert queued == [("crashed", TaskPriority.NORMAL.value)]
            stored = await repo.get("crashed")
            assert stored.status == TaskStatus.PENDING
            assert stored.node_id == ""
        finally:
            await repo.close()


    @pytest.mark.asyncio
    async def test_cancellation_waits_for_abandoned_requeue(self, monkeypatch):
        repo = MemoryTaskRepository()
        manager = TaskLifecycleManager(repo, EventBus())
        task = Task(task_id="dead", data={})
        task.start("dead-node")
        await repo.save(task)
        monkeypatch.setattr(manager, "_is_abandoned_local_node", lambda node_id: True)
        push_started = asyncio.Event()
        release_push = asyncio.Event()
        queued = []

        async def push(task_id, priority):
            push_started.set()
            await release_push.wait()
            queued.append(task_id)
            return True

        restore = asyncio.create_task(manager.restore_abandoned_running_tasks(push))
        await push_started.wait()
        restore.cancel()
        await asyncio.sleep(0)
        assert not restore.done()
        release_push.set()
        with pytest.raises(asyncio.CancelledError):
            await restore

        assert queued == ["dead"]
        assert (await repo.get("dead")).status == TaskStatus.PENDING


# ========== 独立运行测试 ==========

if __name__ == "__main__":
    # 使用 pytest 运行，避免事件循环问题
    pytest.main([__file__, "-v", "--asyncio-mode=auto", "-x"])
