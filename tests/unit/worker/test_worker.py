"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_worker.py
@Description: Worker 池单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/28
"""

import asyncio
from unittest.mock import Mock, AsyncMock

import pytest

from neotask.common.constants import FailureReason
from neotask.core.heartbeat import HeartbeatManager
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.event.bus import EventBus
from neotask.executor.base import TaskExecutor
from neotask.lock.base import LockCapabilities
from neotask.lock.metrics import LockMetrics
from neotask.lock.watchdog import LeaseState, LockLease
from neotask.models.task import Task, TaskStatus, TaskPriority
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.memory import MemoryTaskRepository
from neotask.worker.pool import WorkerPool, WorkerStats
from neotask.worker.reclaimer import ReclaimReason, TaskReclaimer


@pytest.fixture
def mock_task_repo():
    """模拟任务仓库"""
    repo = Mock()
    repo.save = AsyncMock()
    repo.get = AsyncMock()
    repo.delete = AsyncMock()
    repo.exists = AsyncMock(return_value=True)
    repo.update_status = AsyncMock()
    repo.list_by_status = AsyncMock(return_value=[])
    return repo


@pytest.fixture
def mock_queue_scheduler():
    """模拟队列调度器"""
    queue = Mock(spec=QueueScheduler)
    queue.push = AsyncMock(return_value=True)
    queue.push_internal = AsyncMock(return_value=True)
    queue.restore_recovery = AsyncMock(return_value=True)
    queue.resolve_priority = Mock(return_value=None)
    # 默认返回空队列：避免 worker 持续用固定 task_id 覆盖测试手工注入的运行中任务
    queue.pop = AsyncMock(return_value=[])
    queue.remove = AsyncMock(return_value=True)
    queue.size = AsyncMock(return_value=0)
    queue.clear = AsyncMock()
    queue.pause = AsyncMock()
    queue.resume = AsyncMock()
    queue.disable = AsyncMock()
    queue.wait_until_empty = AsyncMock(return_value=True)
    return queue


@pytest.fixture
def mock_event_bus():
    """模拟事件总线"""
    bus = Mock(spec=EventBus)
    bus.emit = AsyncMock()
    bus.start = AsyncMock()
    bus.stop = AsyncMock()
    bus.subscribe = Mock()
    bus.subscribe_global = Mock()
    return bus


@pytest.fixture
def mock_executor():
    """模拟任务执行器"""
    executor = Mock(spec=TaskExecutor)
    executor.execute = AsyncMock(return_value={"result": "success"})
    return executor


@pytest.fixture
def mock_lifecycle(mock_task_repo, mock_event_bus):
    """模拟生命周期管理器"""
    lifecycle = Mock(spec=TaskLifecycleManager)

    # 创建一个模拟任务
    mock_task = Mock(spec=Task)
    mock_task.task_id = "test_task"
    mock_task.status = TaskStatus.PENDING
    mock_task.priority = TaskPriority.NORMAL
    mock_task.data = {"test": "data"}
    mock_task.retry_count = 0
    mock_task.ttl = 3600
    # v1.7 逐任务重试覆盖：未设置时继承全局配置
    mock_task.max_retries = None
    mock_task.retry_delay = None

    lifecycle.get_task = AsyncMock(return_value=mock_task)
    lifecycle.create_task = AsyncMock(return_value=mock_task)
    lifecycle.start_task = AsyncMock(return_value=True)
    lifecycle.complete_task = AsyncMock(return_value=True)
    lifecycle.fail_task = AsyncMock(return_value=True)
    lifecycle.cancel_task = AsyncMock(return_value=True)
    lifecycle.wait_for_task = AsyncMock(return_value={"result": "success"})
    lifecycle.get_task_stats = AsyncMock(return_value=Mock(total=0, pending=0, running=0, completed=0, failed=0, cancelled=0))

    return lifecycle


class TestReclaimEnqueueFailure:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("heartbeat", [False, True])
    async def test_enqueue_exception_restores_running_for_next_scan(self, heartbeat):
        repo = MemoryTaskRepository()
        task = Task(task_id="reclaim-1", data={})
        task.start("dead-node")
        task.update_progress(0.4, "before reclaim")
        await repo.save(task)

        queue = Mock(spec=QueueScheduler)
        queue.push_internal = AsyncMock(
            side_effect=RuntimeError("storage unavailable")
        )

        if heartbeat:
            manager = HeartbeatManager(
                "local", "redis://unused", repo, queue_scheduler=queue
            )
            result = await manager._reclaim_single_task(task.clone())
        else:
            manager = TaskReclaimer(repo, queue)
            reclaim = await manager._reclaim_single_task(
                task.clone(), ReclaimReason.ORPHAN
            )
            result = reclaim.success

        assert result is False
        stored = await repo.get(task.task_id)
        assert stored.status == TaskStatus.RUNNING
        assert stored.node_id == "dead-node"
        assert stored.retry_count == 0
        assert stored.progress == 0.4
        assert stored.progress_message == "before reclaim"


class TestReclaimCancellation:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("heartbeat", [False, True])
    async def test_cancellation_waits_until_requeue_finishes(self, heartbeat):
        repo = MemoryTaskRepository()
        task = Task(task_id="reclaim-cancel", data={})
        task.start("dead-node")
        await repo.save(task)
        push_started = asyncio.Event()
        release_push = asyncio.Event()

        queue = Mock(spec=QueueScheduler)

        async def push(*args, **kwargs):
            push_started.set()
            await release_push.wait()
            return True

        queue.push_internal = AsyncMock(side_effect=push)
        if heartbeat:
            manager = HeartbeatManager(
                "local", "redis://unused", repo, queue_scheduler=queue
            )
            operation = manager._reclaim_single_task(task.clone())
        else:
            manager = TaskReclaimer(repo, queue)
            operation = manager._reclaim_single_task(
                task.clone(), ReclaimReason.ORPHAN
            )

        pending = asyncio.create_task(operation)
        await push_started.wait()
        pending.cancel()
        await asyncio.sleep(0)
        assert not pending.done()
        release_push.set()
        with pytest.raises(asyncio.CancelledError):
            await pending

        stored = await repo.get(task.task_id)
        assert stored.status == TaskStatus.PENDING
        queue.push_internal.assert_awaited_once()


class TestHeartbeatStop:
    @pytest.mark.asyncio
    async def test_stop_waits_for_cancelled_monitor_before_closing_client(self):
        monitor_started = asyncio.Event()
        release_monitor = asyncio.Event()
        monitor_finished = asyncio.Event()
        client_closed = asyncio.Event()

        class FakeClient:
            async def close(self):
                client_closed.set()

        manager = HeartbeatManager("local", "redis://unused", MemoryTaskRepository())
        manager._client = FakeClient()
        manager._running = True

        async def unregister_node():
            pass

        async def finish_monitor():
            await release_monitor.wait()
            monitor_finished.set()

        async def monitor():
            monitor_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                from neotask.utils.async_utils import run_uninterruptibly

                await run_uninterruptibly(finish_monitor())
                raise

        manager._unregister_node = unregister_node
        manager._monitor_task = asyncio.create_task(monitor())
        await monitor_started.wait()
        stop = asyncio.create_task(manager.stop())
        await asyncio.sleep(0)

        assert not stop.done()
        assert not monitor_finished.is_set()
        assert not client_closed.is_set()
        release_monitor.set()
        await asyncio.wait_for(stop, timeout=2)
        assert monitor_finished.is_set()
        assert client_closed.is_set()

    @pytest.mark.asyncio
    async def test_restart_during_stop_keeps_new_tasks(self, monkeypatch):
        monitor_started = asyncio.Event()
        release_monitor = asyncio.Event()
        restarted_monitor = asyncio.Event()

        class FakeClient:
            def __init__(self):
                self.close_count = 0

            async def close(self):
                self.close_count += 1

        client = FakeClient()
        manager = HeartbeatManager("local", "redis://unused", MemoryTaskRepository())
        manager._client = client
        monitor_runs = 0

        async def get_client():
            return client

        async def register_node():
            return None

        async def unregister_node():
            return None

        async def heartbeat_loop():
            await asyncio.Event().wait()

        async def monitor_loop():
            nonlocal monitor_runs
            monitor_runs += 1
            if monitor_runs == 1:
                monitor_started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    await release_monitor.wait()
                    raise
            restarted_monitor.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(manager, "_get_client", get_client)
        monkeypatch.setattr(manager, "_register_node", register_node)
        monkeypatch.setattr(manager, "_unregister_node", unregister_node)
        monkeypatch.setattr(manager, "_heartbeat_loop", heartbeat_loop)
        monkeypatch.setattr(manager, "_monitor_loop", monitor_loop)

        await manager.start()
        stop = asyncio.create_task(manager.stop())
        await asyncio.wait_for(monitor_started.wait(), timeout=2)
        await asyncio.sleep(0)

        restart = asyncio.create_task(manager.start())
        await asyncio.sleep(0)
        restarted_early = restart.done()
        release_monitor.set()
        await asyncio.wait_for(asyncio.gather(stop, restart), timeout=2)

        try:
            assert not restarted_early
            assert manager._running is True
            assert manager._heartbeat_task is not None
            assert manager._monitor_task is not None
            assert not manager._heartbeat_task.done()
            assert not manager._monitor_task.done()
            assert restarted_monitor.is_set()
            assert client.close_count == 1
        finally:
            release_monitor.set()
            await manager.stop()


class TestWorkerPoolStopBoundary:
    @pytest.mark.asyncio
    async def test_graceful_timeout_waits_for_cancelled_task_cleanup(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        cleanup_started = asyncio.Event()
        release_cleanup = asyncio.Event()

        async def stubborn_task():
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cleanup_started.set()
                await release_cleanup.wait()

        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            enable_prefetch=False,
        )
        execution = asyncio.create_task(stubborn_task())
        pool._running_tasks["stubborn"] = execution
        stop = asyncio.create_task(pool.stop(graceful=True, timeout=0.01))
        await asyncio.wait_for(cleanup_started.wait(), timeout=2)
        await asyncio.sleep(0)
        returned_early = stop.done()

        release_cleanup.set()
        await asyncio.wait_for(stop, timeout=2)
        await asyncio.wait_for(execution, timeout=2)
        assert not returned_early
        assert pool._running_tasks == {}

    @pytest.mark.asyncio
    async def test_cancelled_stop_can_be_retried_until_workers_finish(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        release_execution = asyncio.Event()

        async def running_task():
            await release_execution.wait()

        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            enable_prefetch=False,
        )
        pool._running = True
        execution = asyncio.create_task(running_task())
        pool._running_tasks["running"] = execution
        stop = asyncio.create_task(pool.stop(graceful=True, timeout=5))
        await asyncio.sleep(0)
        stop.cancel()
        await asyncio.sleep(0)
        cancelled_early = stop.done()

        retry = asyncio.create_task(pool.stop())
        release_execution.set()
        outcomes = await asyncio.wait_for(
            asyncio.gather(stop, retry, execution, return_exceptions=True),
            timeout=2,
        )

        assert not cancelled_early
        assert isinstance(outcomes[0], asyncio.CancelledError)
        assert outcomes[1] is None
        assert outcomes[2] is None
        assert pool._running is False
        assert pool._running_tasks == {}

    @pytest.mark.asyncio
    async def test_start_during_stop_waits_for_cleanup(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        release_execution = asyncio.Event()

        async def running_task():
            await release_execution.wait()

        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            enable_prefetch=False,
        )
        async def wait_for_queue(timeout):
            await asyncio.sleep(0.001)

        pool._wait_for_queue = wait_for_queue
        pool._running = True
        execution = asyncio.create_task(running_task())
        pool._running_tasks["running"] = execution
        stop = asyncio.create_task(pool.stop())
        await asyncio.sleep(0)
        start = asyncio.create_task(pool.start())
        await asyncio.sleep(0)
        started_early = start.done()

        release_execution.set()
        await asyncio.wait_for(asyncio.gather(stop, start, execution), timeout=2)
        try:
            assert not started_early
            assert pool._running is True
            assert len(pool._workers) == 1
        finally:
            await pool.stop()


class TestWorkerPool:
    """Worker 池测试"""

    @pytest.mark.asyncio
    async def test_start_stop(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                              mock_event_bus, mock_lifecycle):
        """测试启动和停止"""
        # concurrency=2，期望2个worker
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,  # 明确设置为2
            prefetch_size=10
        )

        await pool.start()
        assert pool._running is True
        assert len(pool._workers) == 2

        await pool.stop()
        assert pool._running is False
        assert len(pool._workers) == 0
        assert len(pool._running_tasks) == 0

    @pytest.mark.asyncio
    async def test_active_count(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                                mock_event_bus, mock_lifecycle):
        """测试活跃 worker 数量"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,  # 设置为2
            prefetch_size=10
        )

        await pool.start()

        # 初始活跃任务数为0
        assert pool.active_count() == 0

        # 模拟正在执行的任务
        with pool._lock:
            pool._running_tasks["task_1"] = asyncio.create_task(asyncio.sleep(0.1))
            pool._running_tasks["task_2"] = asyncio.create_task(asyncio.sleep(0.1))

        # 等待任务开始
        await asyncio.sleep(0.05)
        assert pool.active_count() == 2

        await pool.stop()

    @pytest.mark.asyncio
    async def test_cancel_task(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                               mock_event_bus, mock_lifecycle):
        """测试取消任务"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        await pool.start()

        # 模拟一个正在执行的任务
        async def long_task():
            await asyncio.sleep(1)

        with pool._lock:
            pool._running_tasks["task_to_cancel"] = asyncio.create_task(long_task())

        # 取消任务
        result = await pool.cancel_task("task_to_cancel")
        assert result is True

        # 等待取消完成
        await asyncio.sleep(0.1)

        # 验证任务已从运行中移除
        assert "task_to_cancel" not in pool._running_tasks

        await pool.stop()

    @pytest.mark.asyncio
    async def test_cancel_terminal_state_precedes_executor_cancellation(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle
    ):
        """执行器吞掉 CancelledError 时也不能把已取消任务改成成功"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            enable_prefetch=False,
        )
        started = asyncio.Event()
        order = []

        async def suppress_cancellation():
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                order.append("suppressed")
                return {"result": "late success"}

        async def cancel_task(task_id):
            order.append("persisted_cancel")
            return True

        mock_lifecycle.cancel_task.side_effect = cancel_task
        exec_task = asyncio.create_task(suppress_cancellation())
        pool._running_tasks["task_1"] = exec_task
        await started.wait()

        assert await pool.cancel_task("task_1") is True
        await exec_task

        assert order == ["persisted_cancel", "suppressed"]
        assert exec_task.cancelled() is False
        mock_lifecycle.cancel_task.assert_awaited_once_with("task_1")

    @pytest.mark.asyncio
    async def test_get_stats(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                             mock_event_bus, mock_lifecycle):
        """测试获取 worker 统计"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        await pool.start()

        # 更新一些统计
        for i in range(2):
            pool._worker_stats[i] = WorkerStats(
                worker_id=i,
                active_tasks=i,
                completed_tasks=i * 10,
                failed_tasks=i,
                is_busy=i > 0
            )

        stats = pool.get_stats()
        assert len(stats) == 2
        assert stats[0].worker_id == 0
        assert stats[0].completed_tasks == 0
        assert stats[1].worker_id == 1
        assert stats[1].completed_tasks == 10

        await pool.stop()

    @pytest.mark.asyncio
    async def test_set_retry_config(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                                    mock_event_bus, mock_lifecycle):
        """测试设置重试配置"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        assert pool._max_retries == 3
        assert pool._retry_delay == 1.0

        pool.set_retry_config(max_retries=5, retry_delay=2.0)

        assert pool._max_retries == 5
        assert pool._retry_delay == 2.0

    @pytest.mark.asyncio
    async def test_concurrent_execution(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                                        mock_event_bus, mock_lifecycle):
        """测试并发执行限制"""
        # 设置并发数为1
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,  # 单并发
            prefetch_size=10
        )

        await pool.start()

        # 模拟 semaphore 限制
        assert pool._semaphore._value == 1

        # 模拟多个任务，但 semaphore 会限制并发
        tasks = []
        async with pool._semaphore:
            # 只能同时执行一个
            pass

        await pool.stop()

    @pytest.mark.asyncio
    async def test_graceful_stop(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                                 mock_event_bus, mock_lifecycle):
        """测试优雅停止"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        await pool.start()

        # 模拟正在执行的任务
        async def slow_task():
            await asyncio.sleep(0.2)

        with pool._lock:
            pool._running_tasks["slow_task"] = asyncio.create_task(slow_task())

        # 优雅停止，等待任务完成
        await pool.stop(graceful=True, timeout=1.0)

        assert pool._running is False
        assert len(pool._running_tasks) == 0

    @pytest.mark.asyncio
    async def test_force_stop(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                              mock_event_bus, mock_lifecycle):
        """测试强制停止"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        await pool.start()

        # 模拟长时间运行的任务
        async def long_task():
            await asyncio.sleep(10)

        with pool._lock:
            pool._running_tasks["long_task"] = asyncio.create_task(long_task())

        # 强制停止，不等待任务完成
        await pool.stop(graceful=False)

        assert pool._running is False

    @pytest.mark.asyncio
    async def test_worker_stats_update(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                                       mock_event_bus, mock_lifecycle):
        """测试 worker 统计更新"""
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=2,
            prefetch_size=10
        )

        await pool.start()

        # 手动更新统计
        for i in range(2):
            pool._worker_stats[i].completed_tasks = 100
            pool._worker_stats[i].failed_tasks = 5
            pool._worker_stats[i].active_tasks = 2
            pool._worker_stats[i].is_busy = True

        stats = pool.get_stats()
        assert stats[0].completed_tasks == 100
        assert stats[0].failed_tasks == 5
        assert stats[1].completed_tasks == 100
        assert stats[1].failed_tasks == 5

        await pool.stop()


class TestWorkerLockContention:
    """锁竞争下已出队的任务不得被丢弃

    回归场景：任务失败重试会立即重新入队，而上一轮执行者此时可能仍在收尾、
    尚未释放任务锁。抢先取到重试副本的 worker 若在拿锁失败后直接返回，任务会
    永远停在 PENDING 且队列中没有副本（50 任务重试风暴实测稳定复现 2 条）。
    """

    @pytest.mark.asyncio
    async def test_lock_held_requeues_task_with_delay(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        monkeypatch.setattr("neotask.worker.pool.LOCK_CONTENTION_RETRIES", 1)
        lock_manager = Mock()
        lock_manager.acquire = AsyncMock(return_value=False)
        lock_manager.release = AsyncMock(return_value=True)
        lock_manager.extend = AsyncMock(return_value=True)

        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            prefetch_size=10,
            lock_manager=lock_manager,
            enable_prefetch=False,
        )
        # 只测取到任务后的锁竞争分支：不启动后台 worker，避免它们同时
        # 消费同一个 Mock 队列，干扰对目标分支的确定性验证。
        pool._semaphore = asyncio.Semaphore(1)
        pool._worker_stats = {0: WorkerStats(worker_id=0, active_tasks=0)}

        await pool._execute_task(0, "test_task")

        # 未开始执行：任务必须带着延迟放回队列，而不是凭空消失
        mock_lifecycle.start_task.assert_not_awaited()
        mock_queue_scheduler.push.assert_awaited()
        args, kwargs = mock_queue_scheduler.push.await_args
        assert args[0] == "test_task"
        assert kwargs["delay"] > 0


class TestExecuteTaskResourceCleanup:
    """``_execute_task`` 的锁、看门狗与 worker 统计必须在全路径回收

    回归场景：``_worker_stats.active_tasks`` 由调度循环自增，而收尾原来只覆盖
    执行阶段。任务不存在、状态非 PENDING、锁被他人持有、``start_task`` 失败或
    在 ``start_task`` 处被取消时，``active_tasks`` 只增不减、``is_busy`` 永久为真，
    supervisor 会把空闲 worker 判成挂起反复重启；Redis 模式下看门狗还会持续续期，
    让该任务在其它节点永久无法认领。
    """

    def _build_pool(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                    mock_event_bus, mock_lifecycle, lock_manager=None):
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            lock_manager=lock_manager,
            enable_prefetch=False,
        )
        pool._semaphore = asyncio.Semaphore(1)
        pool._worker_stats = {
            0: WorkerStats(worker_id=0, active_tasks=1, is_busy=True)
        }
        return pool

    @pytest.mark.asyncio
    async def test_lock_contention_returns_worker_slot(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        monkeypatch.setattr("neotask.worker.pool.LOCK_CONTENTION_RETRIES", 0)
        lock_manager = Mock()
        lock_manager.acquire = AsyncMock(return_value=False)
        lock_manager.release = AsyncMock(return_value=True)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        stats = pool._worker_stats[0]
        assert stats.active_tasks == 0
        assert stats.is_busy is False

    @pytest.mark.asyncio
    async def test_non_pending_task_returns_worker_slot(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        stale = Mock(spec=Task)
        stale.task_id = "test_task"
        stale.status = TaskStatus.SUCCESS
        mock_lifecycle.get_task = AsyncMock(return_value=stale)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle,
        )

        await pool._execute_task(0, "test_task")

        assert pool._worker_stats[0].active_tasks == 0
        mock_lifecycle.start_task.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cancel_at_start_task_releases_lock_and_watchdog(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        created = []

        class FakeWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                self.stopped = []
                created.append(self)

            async def start(self, key, ttl, task_id=None):
                self.key = key

            async def stop(self, key):
                self.stopped.append(key)

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", FakeWatchDog)
        mock_lifecycle.start_task = AsyncMock(side_effect=asyncio.CancelledError())

        lock_manager = Mock()
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        with pytest.raises(asyncio.CancelledError):
            await pool._execute_task(0, "test_task")

        assert created and created[0].stopped == ["task:test_task"]
        lock_manager.release.assert_awaited_once_with("task:test_task")
        stats = pool._worker_stats[0]
        assert stats.active_tasks == 0
        assert stats.is_busy is False


    @pytest.mark.asyncio
    async def test_watchdog_start_failure_releases_lock_once(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        """看门狗启动失败时只释放一次锁

        就地释放后必须清掉 ``lock_acquired``，否则外层 finally 会二次 release，
        在 Redis 模式下可能删掉其它节点刚拿到的同名锁。
        """
        class BoomWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                pass

            async def start(self, key, ttl, task_id=None):
                raise RuntimeError("watchdog start failed")

            async def stop(self, key):
                raise AssertionError("stop must not be called after failed start")

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", BoomWatchDog)

        lock_manager = Mock()
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        lock_manager.release.assert_awaited_once_with("task:test_task")
        assert pool._worker_stats[0].active_tasks == 0


class TestDeadLetterCasGuard:
    """终态 CAS 失败时不得投递死信

    回归场景：多节点共享队列下同一任务可能被两个执行者先后处理，输掉 CAS 的一方
    若仍投递死信并累加 ``failed_tasks``，会产生重复死信与统计漂移。
    """

    @pytest.mark.asyncio
    async def test_exceeded_retries_skips_dead_letter_when_cas_lost(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        pool = self._build_pool(mock_executor, mock_task_repo, mock_queue_scheduler,
                               mock_event_bus, mock_lifecycle)
        mock_lifecycle.fail_task = AsyncMock(return_value=False)
        pool._send_to_dead_letter = AsyncMock(return_value=True)

        await pool._handle_task_failure("test_task", "boom", 3, 0)

        pool._send_to_dead_letter.assert_not_awaited()
        assert pool._worker_stats[0].failed_tasks == 0

    @pytest.mark.asyncio
    async def test_requeue_rejected_skips_dead_letter_when_cas_lost(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle,
    ):
        pool = self._build_pool(mock_executor, mock_task_repo, mock_queue_scheduler,
                               mock_event_bus, mock_lifecycle)
        mock_queue_scheduler.push = AsyncMock(return_value=False)
        mock_lifecycle.prepare_retry = AsyncMock(return_value=True)
        mock_lifecycle.fail_task = AsyncMock(return_value=False)
        pool._send_to_dead_letter = AsyncMock(return_value=True)

        await pool._handle_task_failure("test_task", "boom", 0, 0)

        pool._send_to_dead_letter.assert_not_awaited()
        assert pool._worker_stats[0].failed_tasks == 0

    def _build_pool(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                    mock_event_bus, mock_lifecycle, lock_manager=None):
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            lock_manager=lock_manager,
            enable_prefetch=False,
        )
        pool._semaphore = asyncio.Semaphore(1)
        pool._worker_stats = {
            0: WorkerStats(worker_id=0, active_tasks=0, is_busy=False)
        }
        return pool


class TestLockLeaseExecution:
    """v1.8 锁可靠性 P0：worker 条件续期与锁丢失中止"""

    def _build_pool(self, mock_executor, mock_task_repo, mock_queue_scheduler,
                    mock_event_bus, mock_lifecycle, lock_manager):
        pool = WorkerPool(
            executor=mock_executor,
            task_repo=mock_task_repo,
            queue_scheduler=mock_queue_scheduler,
            event_bus=mock_event_bus,
            lifecycle_manager=mock_lifecycle,
            concurrency=1,
            lock_manager=lock_manager,
            enable_prefetch=False,
        )
        pool._semaphore = asyncio.Semaphore(1)
        pool._worker_stats = {
            0: WorkerStats(worker_id=0, active_tasks=0, is_busy=False)
        }
        return pool

    @pytest.mark.asyncio
    async def test_non_renewable_lock_uses_no_ttl_and_skips_watchdog(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        class ForbiddenWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                raise AssertionError("watchdog must not start for memory lock")

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", ForbiddenWatchDog)
        mock_executor.execute_with_progress = AsyncMock(
            return_value={"ok": True}
        )
        lock_manager = Mock()
        lock_manager.capabilities = LockCapabilities(renewable=False)
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        lock_manager.acquire.assert_awaited_once_with(
            "task:test_task", ttl=None
        )
        lock_manager.release.assert_awaited_once_with("task:test_task")
        mock_lifecycle.complete_task.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_lock_lost_aborts_execution_without_result(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        class LostWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                pass

            async def start(self, key, ttl, task_id=None):
                lease = LockLease(key=key, ttl=ttl, lost_event=asyncio.Event())

                async def lose():
                    await asyncio.sleep(0.02)
                    lease.state = LeaseState.LOST
                    lease.reason = "owner-mismatch"
                    lease.lost_event.set()

                asyncio.create_task(lose())
                return lease

            async def stop(self, key):
                pass

        async def slow_execute(data, progress_callback, executor_options=None):
            await asyncio.sleep(30)

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", LostWatchDog)
        mock_executor.execute_with_progress = AsyncMock(
            side_effect=slow_execute
        )
        mock_lifecycle.get_task.return_value.max_retries = 0

        lock_manager = Mock()
        lock_manager.capabilities = LockCapabilities(renewable=True)
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        mock_lifecycle.complete_task.assert_not_awaited()
        lock_manager.release.assert_not_awaited()
        mock_lifecycle.fail_task.assert_awaited_once()
        kwargs = mock_lifecycle.fail_task.await_args.kwargs
        assert kwargs["failure_reason"] == "lock_lost"
        stats = pool._worker_stats[0]
        assert stats.active_tasks == 0
        assert stats.is_busy is False

    @pytest.mark.asyncio
    async def test_fencing_lock_passes_fence_to_lifecycle(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        class NoopWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                pass

            async def start(self, key, ttl, task_id=None):
                return LockLease(key=key, ttl=ttl, lost_event=asyncio.Event())

            async def stop(self, key):
                pass

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", NoopWatchDog)
        mock_executor.execute_with_progress = AsyncMock(return_value={"ok": True})

        lock_manager = Mock()
        lock_manager.capabilities = LockCapabilities(
            renewable=True, fencing=True
        )
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)
        lock_manager.get_fence = Mock(return_value=9)

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        assert mock_lifecycle.start_task.await_args.kwargs["lock_fence"] == 9
        assert mock_lifecycle.complete_task.await_args.kwargs["lock_fence"] == 9

    @pytest.mark.asyncio
    async def test_stale_fence_write_is_counted_and_not_completed(
        self, mock_executor, mock_task_repo, mock_queue_scheduler,
        mock_event_bus, mock_lifecycle, monkeypatch,
    ):
        class NoopWatchDog:
            def __init__(self, lock, interval_ratio=0.3):
                pass

            async def start(self, key, ttl, task_id=None):
                return LockLease(key=key, ttl=ttl, lost_event=asyncio.Event())

            async def stop(self, key):
                pass

        monkeypatch.setattr("neotask.lock.watchdog.WatchDog", NoopWatchDog)
        mock_executor.execute_with_progress = AsyncMock(return_value={"ok": True})
        mock_lifecycle.complete_task = AsyncMock(return_value=False)
        mock_lifecycle.pop_conflict_reason = Mock(
            return_value=FailureReason.STALE_FENCE
        )

        lock_metrics = LockMetrics()
        lock_manager = Mock()
        lock_manager.capabilities = LockCapabilities(
            renewable=True, fencing=True
        )
        lock_manager.acquire = AsyncMock(return_value=True)
        lock_manager.release = AsyncMock(return_value=True)
        lock_manager.get_fence = Mock(return_value=9)
        lock_manager.metrics = lock_metrics

        pool = self._build_pool(
            mock_executor, mock_task_repo, mock_queue_scheduler,
            mock_event_bus, mock_lifecycle, lock_manager,
        )

        await pool._execute_task(0, "test_task")

        assert lock_metrics.snapshot()["stale_fence_total"] == 1
        # 写入被拒时不计入完成数：结果已丢弃，任务由新执行者收尾
        assert pool._worker_stats[0].completed_tasks == 0
