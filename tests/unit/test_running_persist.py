"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_running_persist.py
@Description: RUNNING 状态延迟落库（执行侧写入优化）单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/8
"""

import asyncio

import pytest

from neotask.core.lifecycle import TaskLifecycleManager
from neotask.event.bus import EventBus
from neotask.models.task import TaskStatus
from neotask.storage.memory import MemoryTaskRepository


class CountingTaskRepository(MemoryTaskRepository):
    """记录每次字段级写入涉及哪些字段"""

    def __init__(self):
        super().__init__()
        self.saved_fields = []

    async def save_fields(self, task, fields, *, events=()):
        self.saved_fields.append(tuple(fields))
        return await super().save_fields(task, fields, events=events)

    async def save_fields_if_status(
            self, task, fields, expected, *, events=(), expected_fence=None,
    ):
        self.saved_fields.append(tuple(fields))
        return await super().save_fields_if_status(
            task, fields, expected, events=events,
            expected_fence=expected_fence,
        )


@pytest.fixture
async def event_bus():
    bus = EventBus()
    await bus.start()
    yield bus
    await bus.stop()


def _block_first_running_write(repo, monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()
    original_save = repo.save_fields_if_status
    original_claim = repo.persist_claimed_start
    blocked = False

    async def wait_if_first(task):
        nonlocal blocked
        if not blocked and task.status == TaskStatus.RUNNING:
            blocked = True
            started.set()
            await release.wait()

    async def blocked_save(
            task, fields, expected, *, events=(), expected_fence=None,
    ):
        await wait_if_first(task)
        return await original_save(
            task, fields, expected, events=events,
            expected_fence=expected_fence,
        )

    async def blocked_claim(task):
        await wait_if_first(task)
        return await original_claim(task)

    monkeypatch.setattr(repo, "save_fields_if_status", blocked_save)
    monkeypatch.setattr(repo, "persist_claimed_start", blocked_claim)
    return started, release


@pytest.mark.asyncio
async def test_default_writes_running_immediately(event_bus):
    """默认 delay=0：保持旧行为，start 立即写 RUNNING"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus)

    task = await manager.create_task(data={"id": 1})
    await manager.start_task(task.task_id, "worker-1")

    assert repo.saved_fields == [("status", "node_id", "started_at", "queue_wait_ms")]
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.started_at is not None

    await manager.complete_task(task.task_id, {"ok": True})
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert ("started_at" in repo.saved_fields[-1])


@pytest.mark.asyncio
async def test_short_task_writes_terminal_state_only(event_bus):
    """窗口内完成：跳过 RUNNING 写入，终态写入补齐 started_at"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=0.3)

    task = await manager.create_task(data={"id": 2})
    await manager.start_task(task.task_id, "worker-1")
    await manager.complete_task(task.task_id, {"ok": True})

    # 只有终态一次写入
    assert len(repo.saved_fields) == 1
    assert "started_at" in repo.saved_fields[0]

    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.started_at is not None
    assert stored.node_id == "worker-1"
    assert stored.queue_wait_ms is not None
    assert stored.result == {"ok": True}

    # 窗口结束后不应再出现迟到的 RUNNING 写入
    await asyncio.sleep(0.35)
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS


@pytest.mark.asyncio
async def test_long_task_persists_running_after_window(event_bus):
    """超出窗口仍在执行：RUNNING 状态在窗口到期后落库"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=0.2)

    task = await manager.create_task(data={"id": 3})
    await manager.start_task(task.task_id, "worker-1")

    await asyncio.sleep(0.3)
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.started_at is not None

    await manager.complete_task(task.task_id, {"ok": True})
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS


@pytest.mark.asyncio
async def test_failure_and_cancel_include_started_at(event_bus):
    """失败/取消的终态写入同样补齐 started_at"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=1.0)

    failed = await manager.create_task(data={"id": 4})
    await manager.start_task(failed.task_id, "worker-1")
    await manager.fail_task(failed.task_id, "boom")
    stored = await repo.get(failed.task_id)
    assert stored.status == TaskStatus.FAILED
    assert stored.started_at is not None
    assert stored.node_id == "worker-1"
    assert stored.queue_wait_ms is not None

    cancelled = await manager.create_task(data={"id": 5})
    await manager.start_task(cancelled.task_id, "worker-1")
    await manager.cancel_task(cancelled.task_id)
    stored = await repo.get(cancelled.task_id)
    assert stored.status == TaskStatus.CANCELLED
    assert stored.started_at is not None
    assert stored.node_id == "worker-1"
    assert stored.queue_wait_ms is not None


@pytest.mark.asyncio
async def test_flush_deferred_running_on_shutdown(event_bus):
    """关闭前把仍在窗口内的 RUNNING 状态立即落库"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)

    task = await manager.create_task(data={"id": 6})
    await manager.start_task(task.task_id, "worker-1")

    # 窗口未到，存储中仍是 PENDING
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.PENDING

    assert await manager.flush_deferred_running() == 1
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.started_at is not None


@pytest.mark.asyncio
async def test_shared_memory_repo_has_single_deferred_start(event_bus):
    """共享内存仓储也必须在延迟落库窗口内原子排除第二个执行者"""
    repo = CountingTaskRepository()
    first = TaskLifecycleManager(repo, event_bus, running_persist_delay=1.0)
    second = TaskLifecycleManager(repo, event_bus, running_persist_delay=1.0)

    task = await first.create_task(data={"id": 8})
    await second.get_task(task.task_id)
    results = await asyncio.gather(
        first.start_task(task.task_id, "worker-a"),
        second.start_task(task.task_id, "worker-b"),
    )

    assert sum(results) == 1
    assert (await repo.get(task.task_id)).status == TaskStatus.PENDING
    winner = first if results[0] else second
    assert await winner.complete_task(task.task_id, {"ok": True}) is True
    assert (await repo.get(task.task_id)).status == TaskStatus.SUCCESS


@pytest.mark.asyncio
async def test_refresh_does_not_roll_back_deferred_running(event_bus):
    """存储快照落后一个写入窗口时，刷新不能把本地 RUNNING 退回 PENDING"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)

    task = await manager.create_task(data={"id": 7})
    assert await manager.start_task(task.task_id, "worker-1")
    assert (await repo.get(task.task_id)).status == TaskStatus.PENDING

    refreshed = await manager.get_task(task.task_id, refresh=True)
    assert refreshed.status == TaskStatus.RUNNING
    assert refreshed.node_id == "worker-1"
    assert refreshed.started_at is not None
    assert await manager.complete_task(task.task_id, {"ok": True}) is True
    assert (await repo.get(task.task_id)).status == TaskStatus.SUCCESS


@pytest.mark.asyncio
async def test_field_update_preserves_deferred_pending(event_bus):
    """成本等字段更新不得提前写入 RUNNING 并破坏终态 CAS"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    task = await manager.create_task(data={"id": 9})
    assert await manager.start_task(task.task_id, "worker-1")

    assert await manager.apply_cost(
        task.task_id, {"estimated_cost": 1.25, "api_calls": 2}
    ) is True
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.PENDING
    assert stored.estimated_cost == 1.25
    assert stored.cost_tracking["api_calls"] == 2

    assert await manager.complete_task(task.task_id, {"ok": True}) is True
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.estimated_cost == 1.25


@pytest.mark.asyncio
async def test_deleted_task_deferred_write_cannot_hit_reused_id(event_bus):
    """删除后复用任务 ID，旧延迟写不得改写新任务"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    old = await manager.create_task(data={"generation": "old"}, task_id="reused")
    assert await manager.start_task(old.task_id, "worker-old")
    old_handle = manager._deferred_running[old.task_id]

    assert await manager.delete_task(old.task_id) is True
    new = await manager.create_task(data={"generation": "new"}, task_id="reused")
    assert await manager.start_task(new.task_id, "worker-new")
    await old_handle.flush_task

    stored = await repo.get(new.task_id)
    assert stored.status == TaskStatus.PENDING
    assert stored.data == {"generation": "new"}
    assert await manager.complete_task(new.task_id, {"ok": True}) is True
    stored = await repo.get(new.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.node_id == "worker-new"


@pytest.mark.asyncio
async def test_flush_running_concurrent_completion(event_bus, monkeypatch):
    """停机刷盘不得提前摘掉句柄，导致完成操作误用 RUNNING 作为 CAS 条件"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    task = await manager.create_task(data={"id": 10})
    assert await manager.start_task(task.task_id, "worker-1")
    write_started, release_write = _block_first_running_write(repo, monkeypatch)

    flush = asyncio.create_task(manager.flush_deferred_running())
    await write_started.wait()
    completion = asyncio.create_task(
        manager.complete_task(task.task_id, {"ok": True})
    )
    await asyncio.sleep(0)
    release_write.set()

    assert await flush == 1
    assert await completion is True
    stored = await repo.get(task.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.node_id == "worker-1"


@pytest.mark.asyncio
async def test_delete_waits_for_inflight_deferred_write(event_bus, monkeypatch):
    """删除必须等在途延迟写收尾，防止随后复用 ID 被旧协程改写"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    old = await manager.create_task(data={"generation": "old"}, task_id="reused")
    assert await manager.start_task(old.task_id, "worker-old")
    write_started, release_write = _block_first_running_write(repo, monkeypatch)
    delete_called = asyncio.Event()
    original_delete = repo.delete

    async def tracked_delete(task_id, *, events=()):
        delete_called.set()
        return await original_delete(task_id, events=events)

    monkeypatch.setattr(repo, "delete", tracked_delete)
    flush = asyncio.create_task(manager.flush_deferred_running())
    await write_started.wait()
    deletion = asyncio.create_task(manager.delete_task(old.task_id))
    await asyncio.sleep(0)

    assert not delete_called.is_set()
    release_write.set()
    assert await flush == 1
    assert await deletion is True

    new = await manager.create_task(data={"generation": "new"}, task_id="reused")
    assert await manager.start_task(new.task_id, "worker-new")
    await manager.complete_task(new.task_id, {"ok": True})
    stored = await repo.get(new.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.node_id == "worker-new"


@pytest.mark.asyncio
async def test_other_instance_cannot_flush_into_reused_id(event_bus):
    """跨实例删除并复用 ID 后，旧认领者不得改写新任务"""
    repo = CountingTaskRepository()
    first = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    second = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)

    old = await first.create_task(
        {"generation": "old"}, task_id="cross-instance-reused"
    )
    assert await first.start_task(old.task_id, "worker-old")
    assert await second.delete_task(old.task_id)
    new = await second.create_task(
        {"generation": "new"}, task_id="cross-instance-reused"
    )
    assert await second.start_task(new.task_id, "worker-new")

    assert await first.flush_deferred_running() == 0
    stored = await repo.get(new.task_id)
    assert stored.status == TaskStatus.PENDING
    assert stored.data == {"generation": "new"}
    assert stored.node_id != "worker-old"
    assert await second.complete_task(new.task_id, {"ok": True}) is True
    stored = await repo.get(new.task_id)
    assert stored.status == TaskStatus.SUCCESS
    assert stored.node_id == "worker-new"


@pytest.mark.asyncio
async def test_refresh_preserves_unflushed_progress(event_bus):
    """刷新不得用存储旧进度覆盖尚未写回的本地执行进度"""
    repo = CountingTaskRepository()
    manager = TaskLifecycleManager(repo, event_bus, running_persist_delay=5.0)
    manager._write_behind_enabled = True
    task = await manager.create_task(data={"id": 11})
    assert await manager.start_task(task.task_id, "worker-1")
    assert await manager.update_progress(task.task_id, 0.8, "working") is True

    refreshed = await manager.get_task(task.task_id, refresh=True)
    assert refreshed.status == TaskStatus.RUNNING
    assert refreshed.progress == 0.8
    assert refreshed.progress_message == "working"
    assert await manager.flush_pending_progress() == 1
    stored = await repo.get(task.task_id)
    assert stored.progress == 0.8
    assert stored.progress_message == "working"
    assert await manager.complete_task(task.task_id, {"ok": True}) is True
