"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_lock_observability.py
@Description: v1.8 锁可观测性：计数器、看门狗日志、失败原因与 Prometheus 导出
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/10
"""

import asyncio
import logging

import pytest

from neotask.common.constants import FailureReason
from neotask.contrib.prometheus import MetricsExporter
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.event.bus import EventBus
from neotask.lock.base import ExtendResult, LockCapabilities
from neotask.lock.memory import MemoryLock
from neotask.lock.metrics import LockMetrics
from neotask.lock.watchdog import LeaseState, LockLease, WatchDog
from neotask.models.task import TaskStatus
from neotask.storage.memory import MemoryTaskRepository


class _ScriptedLock:
    """按脚本返回续期结果的自定义锁（不继承 TaskLock）。"""

    capabilities = LockCapabilities(
        renewable=True, fencing=False, cross_process=True
    )

    def __init__(self, statuses=(), regrab_ok=False, metrics=None):
        self.statuses = list(statuses)
        self.regrab_ok = regrab_ok
        self.metrics = metrics

    async def extend_status(self, key, ttl):
        result = self.statuses.pop(0) if self.statuses else ExtendResult.RENEWED
        if isinstance(result, Exception):
            raise result
        return result

    async def regrab(self, key, ttl):
        return self.regrab_ok


class _LockWithMetrics(_ScriptedLock):
    """带指标容器的锁。"""

    def __init__(self, statuses=(), regrab_ok=False):
        super().__init__(statuses, regrab_ok)
        self.metrics = LockMetrics()


@pytest.fixture
async def event_bus():
    bus = EventBus()
    await bus.start()
    yield bus
    await bus.stop()


@pytest.fixture
async def manager(event_bus):
    return TaskLifecycleManager(MemoryTaskRepository(), event_bus)


def _lease(ttl: int = 30, task_id=None) -> LockLease:
    return LockLease(
        key="task:t1", ttl=ttl, lost_event=asyncio.Event(), task_id=task_id
    )


class TestLockMetrics:
    def test_counts_renew_failures_by_reason(self):
        metrics = LockMetrics()
        metrics.record_renew_fail("transient")
        metrics.record_renew_fail("transient")
        metrics.record_renew_fail("missing")
        metrics.record_renew_fail("mismatch")

        snapshot = metrics.snapshot()
        assert snapshot["renew_fail"]["transient"] == 2
        assert snapshot["renew_fail"]["missing"] == 1
        assert snapshot["renew_fail"]["mismatch"] == 1

    def test_counts_regrab_and_losses(self):
        metrics = LockMetrics()
        metrics.record_regrab()
        metrics.record_lost(uncertain=False)
        metrics.record_lost(uncertain=True)
        metrics.record_stale_fence()

        snapshot = metrics.snapshot()
        assert snapshot["regrab_total"] == 1
        assert snapshot["lost_total"] == 1
        assert snapshot["lost_uncertain_total"] == 1
        assert snapshot["stale_fence_total"] == 1

    def test_lock_instance_shares_metrics(self):
        lock = MemoryLock()
        first = lock.metrics
        second = lock.metrics
        assert first is second

        first.record_stale_fence()
        assert second.snapshot()["stale_fence_total"] == 1


class TestWatchDogMetrics:
    @pytest.mark.asyncio
    async def test_transient_failure_is_counted(self):
        lock = _LockWithMetrics([RuntimeError("boom")])
        lease = _lease(ttl=1)
        dog = WatchDog(lock)
        dog.GRACE_DELAYS = (0.01,)

        assert await dog._renew_once(lease) is False
        assert lock.metrics.snapshot()["renew_fail"]["transient"] == 1
        assert lease.renew_fail_count == 1

    @pytest.mark.asyncio
    async def test_missing_and_mismatch_are_counted(self):
        lock = _LockWithMetrics(
            [ExtendResult.MISSING, ExtendResult.MISMATCH], regrab_ok=False
        )
        dog = WatchDog(lock)

        missing_lease = _lease()
        assert await dog._renew_once(missing_lease) is False
        assert lock.metrics.snapshot()["renew_fail"]["missing"] == 1
        assert missing_lease.state is LeaseState.LOST

        mismatch_lease = _lease()
        assert await dog._renew_once(mismatch_lease) is False
        assert lock.metrics.snapshot()["renew_fail"]["mismatch"] == 1
        assert mismatch_lease.state is LeaseState.LOST

    @pytest.mark.asyncio
    async def test_regrab_is_counted(self):
        lock = _LockWithMetrics([ExtendResult.MISSING], regrab_ok=True)
        lease = _lease()
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is True
        assert lock.metrics.snapshot()["regrab_total"] == 1

    @pytest.mark.asyncio
    async def test_lost_counters_distinguish_uncertain(self):
        lock = _LockWithMetrics([ExtendResult.MISMATCH])
        dog = WatchDog(lock)

        await dog._renew_once(_lease())
        snapshot = lock.metrics.snapshot()
        assert snapshot["lost_total"] == 1
        assert snapshot["lost_uncertain_total"] == 0

        uncertain_lock = _LockWithMetrics([RuntimeError("boom")])
        uncertain_dog = WatchDog(uncertain_lock)
        uncertain_lease = _lease(ttl=1)
        assert await uncertain_dog._renew_once(uncertain_lease) is False
        assert uncertain_lock.metrics.snapshot()["lost_uncertain_total"] == 1

    @pytest.mark.asyncio
    async def test_lost_error_logged_once(self, caplog):
        lock = _LockWithMetrics([ExtendResult.MISMATCH])
        dog = WatchDog(lock)
        lease = _lease(task_id="T-1")

        with caplog.at_level(logging.ERROR, logger="NeoTask"):
            await dog._renew_once(lease)
            dog._mark_lost(lease, LeaseState.LOST, "owner-mismatch")

        errors = [
            record for record in caplog.records
            if record.levelno == logging.ERROR
        ]
        assert len(errors) == 1
        assert "T-1" in errors[0].getMessage()

    @pytest.mark.asyncio
    async def test_renew_failure_warning_carries_task_and_key(
            self, caplog
    ):
        lock = _LockWithMetrics([RuntimeError("boom")])
        dog = WatchDog(lock)
        dog.GRACE_DELAYS = (0.01,)
        lease = _lease(ttl=1, task_id="T-2")

        with caplog.at_level(logging.WARNING, logger="NeoTask"):
            await dog._renew_once(lease)

        warnings = [
            record for record in caplog.records
            if record.levelno == logging.WARNING
        ]
        assert warnings
        message = warnings[0].getMessage()
        assert "T-2" in message
        assert "task:t1" in message

    @pytest.mark.asyncio
    async def test_repeated_failures_do_not_spam_warnings(self, caplog):
        lock = _LockWithMetrics(
            [RuntimeError("boom"), RuntimeError("boom"), RuntimeError("boom")]
        )
        dog = WatchDog(lock)
        dog.GRACE_DELAYS = (0.01, 0.01)
        lease = _lease(ttl=2)

        with caplog.at_level(logging.WARNING, logger="NeoTask"):
            await dog._renew_once(lease)

        warnings = [
            record for record in caplog.records
            if record.levelno == logging.WARNING
        ]
        assert len(warnings) == 1


class TestFailureReasonPropagation:
    @pytest.mark.asyncio
    async def test_prepare_retry_records_failure_reason(self, manager):
        task = await manager.create_task(data={"id": 1})
        await manager.start_task(task.task_id, "node-a")

        assert await manager.prepare_retry(
            task.task_id, 1, "lock lost", failure_reason=FailureReason.LOCK_LOST
        )
        stored = await manager.get_task(task.task_id)
        assert stored.status == TaskStatus.PENDING
        assert stored.failure_reason == FailureReason.LOCK_LOST

    @pytest.mark.asyncio
    async def test_success_clears_previous_failure_reason(self, manager):
        task = await manager.create_task(data={"id": 2})
        await manager.start_task(task.task_id, "node-a")
        await manager.prepare_retry(
            task.task_id, 1, "lock lost", failure_reason=FailureReason.LOCK_LOST
        )
        await manager.start_task(task.task_id, "node-a")

        assert await manager.complete_task(task.task_id, {"ok": True})
        stored = await manager.get_task(task.task_id)
        assert stored.status == TaskStatus.SUCCESS
        assert stored.failure_reason is None

    @pytest.mark.asyncio
    async def test_conflict_reason_distinguishes_stale_fence(self, manager):
        task = await manager.create_task(data={"id": 3})
        await manager.start_task(task.task_id, "node-a", lock_fence=5)

        assert await manager.complete_task(
            task.task_id, {"ok": True}, lock_fence=4
        ) is False
        assert manager.pop_conflict_reason(task.task_id) == (
            FailureReason.STALE_FENCE
        )

    @pytest.mark.asyncio
    async def test_conflict_reason_reports_status_change(self, event_bus):
        """另一执行者改了状态但 fence 未变：按状态竞争处理"""
        repo = MemoryTaskRepository()
        first = TaskLifecycleManager(repo, event_bus)
        second = TaskLifecycleManager(repo, event_bus)

        task = await first.create_task(data={"id": 4})
        await first.start_task(task.task_id, "node-a", lock_fence=5)

        # 另一实例把任务重置为 PENDING（重试链路），fence 未变
        stored = await second.get_task(task.task_id, refresh=True)
        stored.status = TaskStatus.PENDING
        await repo.save(stored)

        assert await first.fail_task(task.task_id, "boom", lock_fence=5) is False
        assert first.pop_conflict_reason(task.task_id) == "status_changed"


class TestPrometheusLockMetrics:
    def _render(self, snapshot):
        class Provider:
            def get_metrics(self):
                return dict(snapshot)

        return MetricsExporter(Provider()).render()

    def test_lock_counters_are_exported(self):
        text = self._render({
            "node_id": "node-1",
            "storage_backend": "redis",
            "lock_metrics": {
                "renew_fail": {"transient": 2, "missing": 1, "mismatch": 0},
                "regrab_total": 3,
                "lost_total": 1,
                "lost_uncertain_total": 2,
                "stale_fence_total": 4,
            },
        })

        assert (
            'neotask_lock_renew_fail_total{node_id="node-1",'
            'storage_backend="redis",reason="transient"} 2'
        ) in text
        assert 'reason="missing"' in text
        assert (
            'neotask_lock_regrab_total{node_id="node-1",'
            'storage_backend="redis"} 3'
        ) in text
        assert "neotask_lock_lost_total" in text
        assert "neotask_lock_lost_uncertain_total" in text
        assert "neotask_lock_stale_fence_total" in text

    def test_snapshot_without_lock_metrics_is_accepted(self):
        text = self._render({"node_id": "n", "storage_backend": "memory"})
        assert "neotask_lock_renew_fail_total" not in text
