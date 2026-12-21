"""v2.0 C1 D6：task.reclaimed 与状态同事务持久化到 EventStore。"""

from unittest.mock import AsyncMock, Mock

from neotask.common.constants import EventType
from neotask.models.config import EventStoreConfig
from neotask.models.task import Task, TaskStatus
from neotask.queue.queue_scheduler import QueueScheduler
from neotask.storage.memory import MemoryEventRepository, MemoryTaskRepository
from neotask.worker.reclaimer import ReclaimerConfig, ReclaimReason, TaskReclaimer


def _build_repo_with_events():
    repo = MemoryTaskRepository()
    events = MemoryEventRepository(
        EventStoreConfig(enabled=True),
        lock=repo.event_lock,
    )
    repo.attach_event_repository(events)
    return repo, events


def _running_task(task_id: str, *, retry_count: int = 0) -> Task:
    task = Task(task_id=task_id, data={})
    task.retry_count = retry_count
    task.start("dead-node")
    return task


class TestReclaimedDurableEvents:
    async def test_requeued_persists_reclaimed_event(self):
        repo, events = _build_repo_with_events()
        task = _running_task("reclaim-requeued")
        await repo.save(task)
        queue = Mock(spec=QueueScheduler)
        queue.push_internal = AsyncMock(return_value=True)
        reclaimer = TaskReclaimer(
            repo,
            queue,
            durable_events=True,
            node_id="node-1",
        )

        result = await reclaimer._reclaim_single_task(
            task.clone(), ReclaimReason.ORPHAN
        )

        assert result.success is True
        records = await events.list_by_task("reclaim-requeued")
        assert [record.event_type for record in records] == [EventType.RECLAIMED]
        record = records[0]
        assert record.node_id == "node-1"
        assert record.data == {
            "reason": "orphan",
            "retry_count": 1,
            "action": "requeued",
        }
        stored = await repo.get("reclaim-requeued")
        assert stored.status == TaskStatus.PENDING

    async def test_max_retries_failed_persists_reclaimed_event(self):
        repo, events = _build_repo_with_events()
        task = _running_task("reclaim-failed", retry_count=3)
        await repo.save(task)
        queue = Mock(spec=QueueScheduler)
        queue.push_internal = AsyncMock(return_value=True)
        reclaimer = TaskReclaimer(
            repo,
            queue,
            config=ReclaimerConfig(max_retries=3),
            durable_events=True,
            node_id="node-1",
        )

        result = await reclaimer._reclaim_single_task(
            task.clone(), ReclaimReason.ORPHAN
        )

        assert result.success is True
        records = await events.list_by_task("reclaim-failed")
        assert [record.event_type for record in records] == [EventType.RECLAIMED]
        assert records[0].data == {"reason": "orphan", "action": "failed"}
        stored = await repo.get("reclaim-failed")
        assert stored.status == TaskStatus.FAILED

    async def test_requeue_full_records_requeued_then_failed(self):
        repo, events = _build_repo_with_events()
        task = _running_task("reclaim-full")
        await repo.save(task)
        queue = Mock(spec=QueueScheduler)
        queue.push_internal = AsyncMock(return_value=False)
        reclaimer = TaskReclaimer(
            repo,
            queue,
            durable_events=True,
            node_id="node-1",
        )

        result = await reclaimer._reclaim_single_task(
            task.clone(), ReclaimReason.ORPHAN
        )

        assert result.success is False
        records = await events.list_by_task("reclaim-full")
        assert [record.event_type for record in records] == [
            EventType.RECLAIMED,
            EventType.RECLAIMED,
        ]
        assert [record.data["action"] for record in records] == [
            "requeued",
            "failed",
        ]
        stored = await repo.get("reclaim-full")
        assert stored.status == TaskStatus.FAILED

    async def test_durable_events_disabled_does_not_persist(self):
        repo, events = _build_repo_with_events()
        task = _running_task("reclaim-nondurable")
        await repo.save(task)
        queue = Mock(spec=QueueScheduler)
        queue.push_internal = AsyncMock(return_value=True)
        reclaimer = TaskReclaimer(repo, queue, node_id="node-1")

        await reclaimer._reclaim_single_task(task.clone(), ReclaimReason.ORPHAN)

        assert await events.list_by_task("reclaim-nondurable") == []
