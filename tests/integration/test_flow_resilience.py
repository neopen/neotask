"""v2.0 执行面接入混沌恢复与单端口故障降级矩阵测试。"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from types import SimpleNamespace

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.common.exceptions import QueueFullError
from neotask.flow import (
    EventReporter,
    ExecutionConfig,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryEventSink,
    InMemoryExecutionChannel,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    OutboundConfig,
    RegistryConfig,
    RegistryUnavailableError,
)
from neotask.flow.inbound.consumer import TaskConsumer
from neotask.flow.models import DeliveryState
from neotask.flow.storage import MemoryOutboundDeliveryRepository
from neotask.models.config import EventStoreConfig, StorageType

NOW = 1_700_000_000.0


def _pool_config(tmp_path):
    return TaskPoolConfig(
        storage_type=StorageType.SQLITE,
        sqlite_path=str(tmp_path / "flow-resilience.db"),
        worker_concurrency=1,
        event_store=EventStoreConfig(enabled=True),
        running_persist_delay=0.0,
        enable_metrics=False,
        enable_health_check=False,
        enable_reclaimer=False,
        enable_heartbeat=False,
        maintenance_enabled=False,
    )


def _dispatch(task_id="task-1001", assignment_id="assign-1001", execution_id="exec-1001"):
    return {
        "assignment": {
            "assignment_id": assignment_id,
            "contract_version": "0.4.0",
            "workflow_run_id": "run-1001",
            "node_id": "node-a",
            "node_execution_id": "node-exec-1001",
            "task_id": task_id,
            "execution_id": execution_id,
            "agent_id": "neotask",
            "agent_version": "1.0.0",
            "capability_requirements": [{"capability_type": "noop"}],
            "target": {
                "worker_id": "worker-001",
                "worker_instance_id": "worker-instance-001",
                "neotask_instance_id": "neotask-001",
            },
            "lease": {
                "lease_id": "lease-1001",
                "assignment_id": assignment_id,
                "fencing_token": 7,
                "lease_status": "ACTIVE",
                "owner": {
                    "worker_id": "worker-001",
                    "worker_instance_id": "worker-instance-001",
                    "neotask_instance_id": "neotask-001",
                },
                "issued_at": "2026-11-26T10:00:00Z",
                "expires_at": "2099-11-26T10:05:00Z",
                "renew_count": 0,
            },
            "priority": 50,
            "attempt": 1,
            "dispatched_at": "2026-11-26T10:00:00Z",
            "accept_deadline_at": "2099-11-26T10:00:30Z",
        },
        "task": {
            "task_id": task_id,
            "contract_version": "0.4.0",
            "task_type": "noop",
            "workflow_id": "workflow-1001",
            "workflow_run_id": "run-1001",
            "node_id": "node-a",
            "task_input": {"value": 42},
            "required_capabilities": [{"capability_type": "noop"}],
            "priority": 50,
            "task_group": "analysis",
            "timeout_ms": 30000,
            "dispatch_id": "dispatch-1001",
            "idempotency_key": "assign-1001-task-1001",
            "created_at": "2026-11-26T10:00:00Z",
            "expires_at": "2099-11-26T10:05:00Z",
        },
    }


def _envelope(message_type, payload, message_id="msg-1"):
    return json.dumps(
        {
            "message_id": message_id,
            "message_type": message_type,
            "subject": message_id,
            "payload": payload,
            "headers": {},
            "topic": "out:execution.assign.worker-instance-001",
        }
    )


async def _wait_async(predicate, timeout=8.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return True
        await asyncio.sleep(interval)
    result = predicate()
    if asyncio.iscoroutine(result):
        result = await result
    return bool(result)


class _RecordingSource(InMemoryTaskSource):
    def __init__(self):
        super().__init__()
        self.assignment_acks = []

    async def publish_assignment_ack(
        self, dispatch, *, status, rejection_code=None, rejection_message=None
    ):
        self.assignment_acks.append({"assignment_id": dispatch.assignment_id, "status": status})


class _CrashOnceAckSource(_RecordingSource):
    def __init__(self):
        super().__init__()
        self.fail_ack = True

    async def ack(self, message):
        if self.fail_ack:
            self.fail_ack = False
            raise ConnectionError("broker connection lost before ack")
        await super().ack(message)


class _FlakySubmitPool:
    def __init__(self):
        self.tasks = {}
        self.fail_next_submit = True

    async def get_task_async(self, task_id):
        task = self.tasks.get(task_id)
        if task is None:
            return None
        return {"task_id": task_id, "status": "pending", "data": task["data"]}

    async def submit_async(self, **kwargs):
        if self.fail_next_submit:
            self.fail_next_submit = False
            raise QueueFullError(1)
        self.tasks[kwargs["task_id"]] = kwargs
        return kwargs["task_id"]


class _StaticEventRepo:
    def __init__(self, event):
        self._events = [event]

    async def list_after(self, after_sequence, limit):
        return [event for event in self._events if int(event.sequence) > int(after_sequence)][
            :limit
        ]

    async def latest_sequence(self):
        return max((int(event.sequence) for event in self._events), default=0)

    async def get(self, event_id):
        for event in self._events:
            if event.event_id == event_id:
                return event
        return None


class _CrashAfterAcceptSink:
    def __init__(self):
        self.seen = []

    async def start(self):
        return None

    async def stop(self):
        return None

    async def publish(self, events, *, target_id):
        self.seen.extend(event.event_id for event in events)
        raise asyncio.CancelledError("simulated process crash after target accepted")


class TestInboundChaos:
    async def test_crash_before_persist_retries_then_single_submit(self):
        pool = _FlakySubmitPool()
        source = _RecordingSource()
        consumer = TaskConsumer(
            pool,
            InboundConfig(source=source, control_retry_max_attempts=5),
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            neotask_instance_id="neotask-001",
            supported_capabilities=["noop"],
            now_fn=lambda: NOW,
            retry_base_delay=0.01,
        )
        message = source.push(
            _envelope("execution.assign", _dispatch(), message_id="assign-before-persist")
        )
        assert await consumer.process_message(message) is False
        assert "task-1001" not in pool.tasks
        assert len(source.retried) == 1
        assert not source.acknowledged
        assert consumer.stats["persist_errors"] == 1

        assert await consumer.process_message(message) is True
        assert len(pool.tasks) == 1
        assert len(pool.tasks["task-1001"]["data"]) >= 1
        assert source.acknowledged == [message]
        assert consumer.stats["submitted"] == 1
        assert consumer.stats["retried"] == 1

    async def test_crash_after_persist_before_ack_dedups_on_redelivery(self, tmp_path):
        release = threading.Event()

        async def handler(_data):
            deadline = time.monotonic() + 5.0
            while not release.is_set() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            return {"ok": True}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        source = _CrashOnceAckSource()
        consumer = TaskConsumer(
            pool,
            InboundConfig(source=source),
            worker_id="worker-001",
            worker_instance_id="worker-instance-001",
            neotask_instance_id="neotask-001",
            supported_capabilities=["noop"],
            now_fn=lambda: NOW,
            retry_base_delay=0.01,
        )
        pool.start()
        try:
            message = source.push(
                _envelope("execution.assign", _dispatch(), message_id="assign-ack-crash")
            )
            with pytest.raises(ConnectionError):
                await consumer.process_message(message)
            assert await pool.get_task_async("task-1001") is not None
            assert source.acknowledged == []

            assert await consumer.process_message(message) is True
            release.set()
            assert source.acknowledged == [message]
            assert consumer.stats["submitted"] == 1
            assert consumer.stats["deduplicated"] == 1
            assert consumer.stats["acked"] == 1
        finally:
            release.set()
            pool.shutdown(graceful=False, timeout=2)


class TestOutboundChaos:
    async def test_crash_after_publish_before_ack_reclaims_inflight(self):
        event = SimpleNamespace(
            event_id="evt-1",
            sequence=1,
            event_type="task.completed",
            task_id="task-1",
            data={"ok": True},
            timestamp=100.0,
            node_id="node-a",
            schema_version=1,
        )
        repo = MemoryOutboundDeliveryRepository()
        pool = SimpleNamespace(_event_repo=_StaticEventRepo(event), _task_repo=None)
        crash_sink = _CrashAfterAcceptSink()
        config = OutboundConfig(
            sink=crash_sink,
            retry_base_delay=0.01,
            retry_max_delay=0.05,
            retry_max_attempts=3,
            retry_jitter=0.0,
            relay_lease_ttl=5.0,
            poll_interval=0.05,
        )
        crashed = EventReporter(pool, config, repo, owner="owner-crashed")
        with pytest.raises(asyncio.CancelledError):
            await crashed.tick(now=100.0)
        assert crash_sink.seen == ["evt-1"]
        record = (await repo.list_records("neoflow"))[0]
        assert record.state == DeliveryState.INFLIGHT
        assert record.lease_owner == "owner-crashed"

        recovery_sink = InMemoryEventSink()
        recovered = EventReporter(pool, config, repo, owner="owner-recovered", sink=recovery_sink)
        assert await recovered.tick(now=105.5) == 1
        assert [event.event_id for _, batch in recovery_sink.batches for event in batch] == [
            "evt-1"
        ]
        records = await repo.list_records("neoflow")
        assert len(records) == 1
        assert records[0].state == DeliveryState.ACKED
        assert records[0].attempt == 0


class _BrokenSource(InMemoryTaskSource):
    async def receive(self, *, max_messages, block_seconds):
        raise ConnectionError("inbound broker disconnected")


class _BrokenSink(InMemoryEventSink):
    async def publish(self, events, *, target_id):
        raise RuntimeError("outbound endpoint unavailable")


class _BrokenRegistry(InMemoryInstanceRegistry):
    async def report(self, payload):
        raise RegistryUnavailableError(message="registry unavailable")


class _BrokenChannel(InMemoryExecutionChannel):
    async def publish_inventory(self, payload):
        raise RuntimeError("execution channel unavailable")

    async def receive_responses(self, *, max_messages=10, block_seconds=0.0):
        raise RuntimeError("execution channel disconnected")

    async def publish_lease_renewal(self, payload, *, message_id):
        raise RuntimeError("execution channel unavailable")

    async def publish_checkpoint(self, payload, *, message_id):
        raise RuntimeError("execution channel unavailable")


class TestPortFailureDegradation:
    @pytest.mark.parametrize("broken_port", ["inbound", "outbound", "registry", "execution"])
    async def test_single_port_failure_does_not_block_local_or_other_ports(
        self, tmp_path, broken_port
    ):
        async def handler(_data):
            return {"ok": True}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        source = _BrokenSource() if broken_port == "inbound" else InMemoryTaskSource()
        sink = _BrokenSink() if broken_port == "outbound" else InMemoryEventSink()
        registry = _BrokenRegistry() if broken_port == "registry" else InMemoryInstanceRegistry()
        if broken_port == "execution":
            channel = _BrokenChannel(
                worker_instance_id="worker-instance-001",
                neotask_instance_id="neotask-001",
            )
        else:
            channel = InMemoryExecutionChannel(
                worker_instance_id="worker-instance-001",
                neotask_instance_id="neotask-001",
            )
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                inbound=InboundConfig(source=source, block_seconds=0.05),
                outbound=OutboundConfig(
                    sink=sink,
                    poll_interval=0.02,
                    retry_base_delay=0.01,
                    retry_max_delay=0.05,
                    retry_max_attempts=1,
                    retry_jitter=0.0,
                ),
                registry=RegistryConfig(
                    transport=registry,
                    instance_id="neotask-001",
                    heartbeat_interval_seconds=0.05,
                    collect_resources=False,
                ),
                execution=ExecutionConfig(
                    transport=channel,
                    poll_interval_seconds=0.02,
                    inventory_interval_seconds=0.05,
                    response_block_seconds=0.0,
                ),
            ),
        )
        pool.start()
        try:
            task_id = pool.submit({"value": 1})
            assert await _wait_async(
                lambda: (pool.get_task(task_id) or {}).get("status") == "success"
            ), "local execution was blocked by a failing flow port"

            if broken_port != "outbound":
                assert await _wait_async(
                    lambda: any(
                        event.event_type == "task.completed"
                        for _, batch in sink.batches
                        for event in batch
                    )
                )
            if broken_port != "registry":
                assert await _wait_async(lambda: len(registry.reports) >= 1)
            if broken_port != "execution":
                assert await _wait_async(lambda: len(channel.inventories) >= 1)

            if broken_port == "inbound":
                assert await _wait_async(lambda: integration.consumer.stats["receive_errors"] >= 1)
            elif broken_port == "outbound":
                assert await _wait_async(lambda: integration.reporter.stats["publish_errors"] >= 1)
            elif broken_port == "registry":
                assert await _wait_async(
                    lambda: (
                        integration.registry_reporter.metrics_snapshot()["failures"]["unavailable"]
                        >= 1
                    )
                )
                assert integration.registry_reporter.rejected is False
            else:
                assert await _wait_async(
                    lambda: (
                        (
                            integration.execution_reporter.stats["inventory_errors"]
                            + integration.execution_reporter.stats["response_errors"]
                        )
                        >= 1
                    )
                )
        finally:
            pool.shutdown(graceful=False, timeout=2)
