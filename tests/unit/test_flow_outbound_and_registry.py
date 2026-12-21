"""v2.0 Delivery State 仓储、重试决策与 EventReporter 测试。"""

from types import SimpleNamespace

import pytest

from neotask.flow import (
    DeliveryRecord,
    DeliveryState,
    EventReporter,
    InMemoryEventSink,
    OutboundConfig,
    PublishResult,
    TargetErrorCode,
)
from neotask.flow.outbound.delivery import compute_retry_delay, decide_failure
from neotask.flow.storage import (
    MemoryOutboundDeliveryRepository,
    SQLiteOutboundDeliveryRepository,
)

TARGET = "neoflow"


def _record(event_id="evt_1", sequence=1, **overrides):
    base = {
        "target_id": TARGET,
        "event_id": event_id,
        "task_id": "task-1",
        "sequence": sequence,
        "state": DeliveryState.PENDING,
        "attempt": 0,
        "next_retry_at": None,
        "created_at": 100.0,
        "updated_at": 100.0,
    }
    base.update(overrides)
    return DeliveryRecord(**base)


@pytest.fixture(params=["memory", "sqlite"])
def repository(request, tmp_path):
    if request.param == "memory":
        repo = MemoryOutboundDeliveryRepository()
    else:
        repo = SQLiteOutboundDeliveryRepository(tmp_path / "delivery.db")
    yield repo


class TestRetryDecision:
    def test_exponential_backoff_and_jitter_bounds(self):
        assert compute_retry_delay(1, base_delay=1.0, max_delay=10.0, jitter=0.0) == 1.0
        assert compute_retry_delay(2, base_delay=1.0, max_delay=10.0, jitter=0.0) == 2.0
        assert compute_retry_delay(4, base_delay=1.0, max_delay=10.0, jitter=0.0) == 8.0
        assert compute_retry_delay(5, base_delay=1.0, max_delay=10.0, jitter=0.0) == 10.0
        import random

        delay = compute_retry_delay(
            3,
            base_delay=2.0,
            max_delay=100.0,
            jitter=0.2,
            rng=random.Random(7),
        )
        assert 6.4 <= delay <= 9.6

    def test_retryable_permanent_and_exhaustion(self):
        retry = decide_failure(
            TargetErrorCode.SERVER_ERROR,
            attempt=0,
            now=100.0,
            max_attempts=3,
            base_delay=1.0,
            max_delay=10.0,
            jitter=0.0,
        )
        assert retry.state == "pending"
        assert retry.code == TargetErrorCode.SERVER_ERROR
        assert retry.attempt == 1
        assert retry.next_retry_at == pytest.approx(101.0)

        permanent = decide_failure(
            TargetErrorCode.CLIENT_ERROR,
            attempt=0,
            now=100.0,
            max_attempts=3,
            base_delay=1.0,
            max_delay=10.0,
            jitter=0.0,
        )
        assert permanent.state == "dead"
        assert permanent.code == TargetErrorCode.CLIENT_ERROR

        exhausted = decide_failure(
            TargetErrorCode.TIMEOUT,
            attempt=2,
            now=100.0,
            max_attempts=3,
            base_delay=1.0,
            max_delay=10.0,
            jitter=0.0,
        )
        assert exhausted.state == "dead"
        assert exhausted.code == TargetErrorCode.MAX_ATTEMPTS
        assert exhausted.attempt == 3

        unknown = decide_failure(
            "SOMETHING_ELSE",
            attempt=0,
            now=100.0,
            max_attempts=3,
            base_delay=1.0,
            max_delay=10.0,
            jitter=0.0,
        )
        assert unknown.code == TargetErrorCode.NETWORK_ERROR
        assert unknown.state == "pending"


class TestDeliveryRepository:
    async def test_create_cursor_claim_and_ack(self, repository):
        await repository.ensure_ready()
        assert await repository.get_cursor(TARGET, "core") == 0
        await repository.set_cursor(TARGET, "core", 5)
        await repository.set_cursor(TARGET, "core", 3)
        assert await repository.get_cursor(TARGET, "core") == 5

        record = _record(sequence=5)
        assert await repository.create_if_absent(record) is True
        assert await repository.create_if_absent(_record(sequence=5)) is False
        await repository.create_if_absent(_record("evt_2", 6, next_retry_at=200.0))
        await repository.create_if_absent(
            _record(
                "evt_3",
                7,
                state=DeliveryState.INFLIGHT,
                lease_owner="other",
                lease_expires_at=150.0,
            )
        )

        claimed = await repository.claim_due(
            TARGET, owner="owner-a", now=100.0, lease_ttl=30.0, limit=10
        )
        assert [item.event_id for item in claimed] == ["evt_1"]
        assert claimed[0].state == DeliveryState.INFLIGHT
        assert claimed[0].lease_owner == "owner-a"
        assert claimed[0].lease_expires_at == pytest.approx(130.0)

        # 租约期内不可被再次领取
        assert (
            await repository.claim_due(TARGET, owner="owner-b", now=120.0, lease_ttl=30.0, limit=10)
            == []
        )
        # 租约过期后可被重新领取
        reclaimed = await repository.claim_due(
            TARGET, owner="owner-b", now=131.0, lease_ttl=30.0, limit=10
        )
        assert [item.event_id for item in reclaimed] == ["evt_1", "evt_2", "evt_3"][:1]
        assert reclaimed[0].lease_owner == "owner-b"

        await repository.mark_retryable(
            TARGET,
            "evt_1",
            code=TargetErrorCode.SERVER_ERROR,
            detail="boom",
            attempt=1,
            next_retry_at=140.0,
            now=131.0,
        )
        assert (
            await repository.claim_due(TARGET, owner="owner-a", now=139.0, lease_ttl=30.0, limit=10)
            == []
        )
        due = await repository.claim_due(
            TARGET, owner="owner-a", now=140.0, lease_ttl=30.0, limit=10
        )
        assert {item.event_id for item in due} == {"evt_1"}
        await repository.mark_acked(TARGET, ["evt_1"], now=141.0)

        counts = await repository.counts(TARGET)
        assert counts[DeliveryState.ACKED] == 1
        assert counts[DeliveryState.PENDING] == 1
        assert counts[DeliveryState.INFLIGHT] == 1
        records = await repository.list_records(TARGET)
        assert [item.event_id for item in records] == ["evt_1", "evt_2", "evt_3"]
        acked = await repository.list_records(TARGET, state=DeliveryState.ACKED)
        assert [item.event_id for item in acked] == ["evt_1"]
        assert acked[0].acked_at == pytest.approx(141.0)
        later = await repository.claim_due(
            TARGET, owner="owner-a", now=200.0, lease_ttl=30.0, limit=10
        )
        assert {item.event_id for item in later} == {"evt_2", "evt_3"}
        await repository.close()

    async def test_dead_letter_requeue(self, repository):
        await repository.ensure_ready()
        await repository.create_if_absent(_record())
        await repository.claim_due(TARGET, owner="o", now=100.0, lease_ttl=10.0, limit=1)
        await repository.mark_dead(
            TARGET,
            "evt_1",
            code=TargetErrorCode.CLIENT_ERROR,
            detail="bad",
            attempt=1,
            now=101.0,
        )
        dead = await repository.list_dead(TARGET)
        assert [item.event_id for item in dead] == ["evt_1"]
        assert dead[0].last_error == {
            "code": TargetErrorCode.CLIENT_ERROR,
            "detail": "bad",
        }
        assert await repository.requeue_dead(TARGET, "missing", now=102.0) is False
        assert await repository.requeue_dead(TARGET, "evt_1", now=102.0) is True
        requeued = await repository.list_records(TARGET)
        assert requeued[0].state == DeliveryState.PENDING
        assert requeued[0].attempt == 0
        assert requeued[0].next_retry_at is None
        await repository.close()


class _FakeEventRepo:
    def __init__(self):
        self.events = []
        self.by_id = {}

    def add(self, event):
        record = SimpleNamespace(
            event_id=event["event_id"],
            sequence=event["sequence"],
            event_type=event["event_type"],
            task_id=event["task_id"],
            timestamp=event.get("timestamp", 100.0),
            node_id=event.get("node_id", ""),
            schema_version=1,
            data=event.get("data"),
        )
        self.events.append(record)
        self.by_id[record.event_id] = record

    async def list_after(self, after_sequence, limit):
        ordered = sorted(self.events, key=lambda item: item.sequence)
        return [event for event in ordered if event.sequence > after_sequence][:limit]

    async def get(self, event_id):
        return self.by_id.get(event_id)

    async def latest_sequence(self):
        return max((event.sequence for event in self.events), default=0)


class _FakeTaskRepo:
    def __init__(self):
        self.tasks = {}

    def add(self, task_id, assignment_id="assign-1", generation=3):
        self.tasks[task_id] = SimpleNamespace(
            task_id=task_id,
            node_id="node-a",
            data={
                "__helpenx__": {
                    "execution_id": "exec-1",
                    "assignment_id": assignment_id,
                    "assignment_generation": generation,
                }
            },
        )

    async def get_many(self, task_ids):
        return [self.tasks.get(task_id) for task_id in task_ids]

    async def get(self, task_id):
        return self.tasks.get(task_id)


def _reporter(tmp_path, sink=None, **overrides):
    event_repo = _FakeEventRepo()
    task_repo = _FakeTaskRepo()
    task_repo.add("task-1")
    pool = SimpleNamespace(_event_repo=event_repo, _task_repo=task_repo)
    defaults = {
        "sink": sink or InMemoryEventSink(),
        "retry_base_delay": 0.01,
        "retry_max_delay": 1.0,
        "retry_max_attempts": 2,
        "retry_jitter": 0.0,
        "relay_lease_ttl": 5.0,
        "poll_interval": 0.05,
        "flush_interval_seconds": 0.01,
    }
    defaults.update(overrides)
    config = OutboundConfig(**defaults)
    repo = MemoryOutboundDeliveryRepository()
    reporter = EventReporter(pool, config, repo, owner="test-owner")
    return reporter, event_repo, sink or config.sink, repo


class TestEventReporter:
    async def test_scan_enrich_and_publish(self):
        reporter, event_repo, sink, repo = _reporter(None)
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.progress",
                "task_id": "task-1",
                "data": {"progress": 0.5},
            }
        )
        event_repo.add(
            {
                "event_id": "evt_2",
                "sequence": 2,
                "event_type": "task.completed",
                "task_id": "task-1",
                "data": {"answer": 42},
                "timestamp": 101.0,
            }
        )
        assert await reporter.tick(now=100.0) == 2
        assert len(sink.batches) == 1
        target, batch = sink.batches[0]
        assert target == TARGET
        assert [event.event_id for event in batch] == ["evt_1", "evt_2"]
        assert batch[1].execution_id == "exec-1"
        assert batch[1].assignment_id == "assign-1"
        assert batch[1].assignment_generation == 3
        assert await repo.get_cursor(TARGET, "core") == 2
        counts = await repo.counts(TARGET)
        assert counts[DeliveryState.ACKED] == 2

        # 第二轮不重复投递
        assert await reporter.tick(now=100.5) == 0
        assert len(sink.batches) == 1

    async def test_retryable_backoff_then_success(self):
        sink = InMemoryEventSink()
        reporter, event_repo, sink, repo = _reporter(None, sink=sink)
        sink.queue_result(PublishResult(retryable={"evt_1": TargetErrorCode.SERVER_ERROR}))
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.completed",
                "task_id": "task-1",
                "data": {"ok": True},
            }
        )
        assert await reporter.tick(now=100.0) == 1
        record = (await repo.list_records(TARGET))[0]
        assert record.state == DeliveryState.PENDING
        assert record.attempt == 1
        assert record.next_retry_at == pytest.approx(100.01)
        assert record.last_error["code"] == TargetErrorCode.SERVER_ERROR

        assert await reporter.tick(now=100.005) == 0
        assert await reporter.tick(now=100.02) == 1
        record = (await repo.list_records(TARGET))[0]
        assert record.state == DeliveryState.ACKED
        assert len(sink.batches) == 2

    async def test_permanent_failure_dead_letter_and_requeue(self):
        sink = InMemoryEventSink()
        reporter, event_repo, sink, repo = _reporter(None, sink=sink)
        sink.queue_result(PublishResult(permanent={"evt_1": TargetErrorCode.CLIENT_ERROR}))
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.completed",
                "task_id": "task-1",
                "data": {"ok": True},
            }
        )
        assert await reporter.tick(now=100.0) == 1
        dead = await reporter.list_dead()
        assert [item.event_id for item in dead] == ["evt_1"]
        assert dead[0].last_error["code"] == TargetErrorCode.CLIENT_ERROR
        assert await reporter.requeue_dead("evt_1", now=101.0) is True
        assert await reporter.tick(now=101.0) == 1
        record = (await repo.list_records(TARGET))[0]
        assert record.state == DeliveryState.ACKED

    async def test_exhausted_retries_become_dead(self):
        sink = InMemoryEventSink()
        reporter, event_repo, sink, repo = _reporter(None, sink=sink)
        for _ in range(2):
            sink.queue_result(PublishResult(retryable={"evt_1": TargetErrorCode.NETWORK_ERROR}))
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.failed",
                "task_id": "task-1",
                "data": {"error": "boom"},
            }
        )
        assert await reporter.tick(now=100.0) == 1
        assert (await repo.list_records(TARGET))[0].state == DeliveryState.PENDING
        assert await reporter.tick(now=101.0) == 1
        dead = await reporter.list_dead()
        assert dead[0].last_error["code"] == TargetErrorCode.MAX_ATTEMPTS
        assert dead[0].attempt == 2

    async def test_sink_exception_treated_as_retryable(self):
        class BrokenSink:
            async def start(self):
                return None

            async def stop(self):
                return None

            async def publish(self, events, *, target_id):
                raise RuntimeError("network down")

        reporter, event_repo, _sink, repo = _reporter(
            None, sink=InMemoryEventSink(), retry_max_attempts=5
        )
        reporter._logical_sink = BrokenSink()
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.completed",
                "task_id": "task-1",
                "data": {},
            }
        )
        assert await reporter.tick(now=100.0) == 1
        record = (await repo.list_records(TARGET))[0]
        assert record.state == DeliveryState.PENDING
        assert record.last_error["code"] == TargetErrorCode.NETWORK_ERROR

    async def test_flush_publishes_pending(self):
        reporter, event_repo, sink, repo = _reporter(None)
        event_repo.add(
            {
                "event_id": "evt_1",
                "sequence": 1,
                "event_type": "task.completed",
                "task_id": "task-1",
                "data": {"ok": True},
            }
        )
        await reporter.flush(timeout=1.0)
        assert len(sink.batches) == 1
        record = (await repo.list_records(TARGET))[0]
        assert record.state == DeliveryState.ACKED

    async def test_missing_event_dead_letters(self):
        reporter, _event_repo, _sink, repo = _reporter(None)
        await repo.create_if_absent(_record("evt_missing", 1))
        assert await reporter.tick(now=100.0, scan_new=False) == 0
        dead = await reporter.list_dead()
        assert [item.event_id for item in dead] == ["evt_missing"]
        assert dead[0].last_error["code"] == TargetErrorCode.CLIENT_ERROR
