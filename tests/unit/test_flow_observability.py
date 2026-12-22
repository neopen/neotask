"""v2.0 执行面接入可观测性测试：指标快照、Prometheus 渲染与结构化日志。"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from types import SimpleNamespace

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    ExecutionConfig,
    ExecutionReporter,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryEventSink,
    InMemoryExecutionChannel,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    LatencyMeter,
    OutboundConfig,
    RegistryConfig,
    RegistryReporter,
    protocol,
    render_prometheus,
)
from neotask.models.config import EventStoreConfig, StorageType
from neotask.models.task import TaskStatus

BASE = 1_800_000_000.0


def _pool_config(tmp_path):
    return TaskPoolConfig(
        storage_type=StorageType.SQLITE,
        sqlite_path=str(tmp_path / "flow-metrics.db"),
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


def _wait_for(predicate, timeout=8.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def _iso(epoch):
    return protocol.utc_now_iso(epoch)


class _FakeCheckpointRepo:
    async def load(self, task_id, version):
        return None

    async def load_latest(self, task_id):
        return None


class _FakeLifecycle:
    def __init__(self, tasks):
        self.tasks = list(tasks)
        self._checkpoint_repo = _FakeCheckpointRepo()

    async def list_tasks(self, status=None, limit=100, offset=0):
        values = list(self.tasks)
        if status is not None:
            values = [task for task in values if task.status == status]
        return values[offset : offset + limit]

    async def get_task(self, task_id, refresh=False):
        for task in self.tasks:
            if task.task_id == task_id:
                return task
        return None


class _FakePool:
    def __init__(self, tasks):
        self._lifecycle = _FakeLifecycle(tasks)
        self.event_bus = None


class _RecordingSource(InMemoryTaskSource):
    def __init__(self):
        super().__init__()
        self.assignment_acks = []

    async def publish_assignment_ack(
        self, dispatch, *, status, rejection_code=None, rejection_message=None
    ):
        self.assignment_acks.append(
            {
                "assignment_id": dispatch.assignment_id,
                "status": status,
                "rejection_code": rejection_code,
            }
        )


class TestLatencyMeter:
    def test_histogram_buckets_and_summary(self):
        meter = LatencyMeter()
        meter.record_ms(2.5)
        meter.record_ms(20.0)
        meter.record_ms(200.0)
        snapshot = meter.snapshot()
        assert snapshot["count"] == 3
        assert snapshot["sum_ms"] == pytest.approx(222.5)
        assert snapshot["max_ms"] == pytest.approx(200.0)
        assert snapshot["buckets_ms"]["1"] == 0
        assert snapshot["buckets_ms"]["5"] == 1
        assert snapshot["buckets_ms"]["25"] == 2
        assert snapshot["buckets_ms"]["250"] == 3
        assert snapshot["buckets_ms"]["10000"] == 3

    def test_render_prometheus_escapes_labels_and_handles_empty(self):
        assert render_prometheus({"started": False}) == ""
        text = render_prometheus(
            {
                "outbound": [
                    {
                        "target_id": 'a"b\\c',
                        "state_counts": {"pending": 1},
                        "stats": {"publish_calls": 2},
                        "error_codes": {"TARGET_SERVER_ERROR": 1},
                        "publish_latency": LatencyMeter().snapshot(),
                        "lag": 3,
                    }
                ],
            }
        )
        assert "neotask_flow_info 1" in text
        assert 'target_id="a\\"b\\\\c"' in text
        assert 'neotask_flow_outbound_lag{target_id="a\\"b\\\\c"} 3' in text
        assert "neotask_flow_outbound_errors_total" in text
        assert 'le="+Inf"' in text


class TestComponentMetrics:
    async def test_registry_capability_change_and_heartbeat_age(self):
        transport = InMemoryInstanceRegistry()
        config = RegistryConfig(
            transport=transport,
            instance_id="worker-metrics",
            task_capabilities=("noop",),
            collect_resources=False,
        )
        now = [100.0]
        reporter = RegistryReporter(
            SimpleNamespace(),
            config,
            instance_id="worker-metrics",
            clock=lambda: now[0],
        )
        await reporter.on_start()
        try:
            snapshot = reporter.metrics_snapshot(now=105.0)
            assert snapshot["reports"] >= 1
            assert snapshot["heartbeat_age_seconds"] == pytest.approx(5.0)
            assert snapshot["capability_changes"] == 0
            config.task_capabilities = ("noop", "cpu")
            await reporter._safe_report("active")
            snapshot = reporter.metrics_snapshot(now=106.0)
            assert snapshot["capability_changes"] == 1
            assert snapshot["heartbeat_age_seconds"] == pytest.approx(6.0)
            assert snapshot["resources_age_seconds"] is None
        finally:
            await reporter.on_stop()

    async def test_execution_reporter_gauge_snapshot(self):
        meta = {
            "task_id": "task-1",
            "execution_id": "exec-1",
            "assignment_id": "assign-1",
            "assignment_generation": 3,
            "fencing_token": 3,
            "lease_id": "lease-1",
            "lease_issued_at": _iso(BASE),
            "lease_expires_at": _iso(BASE + 300),
        }
        task = SimpleNamespace(
            task_id="task-1",
            data={"__helpenx__": meta},
            status=TaskStatus.RUNNING,
            checkpoint_version=0,
            completed_at=None,
        )
        channel = InMemoryExecutionChannel(
            worker_instance_id="worker-instance-1",
            neotask_instance_id="neotask-1",
        )
        reporter = ExecutionReporter(
            _FakePool([task]),
            ExecutionConfig(transport=channel, poll_interval_seconds=0.05),
            worker_instance_id="worker-instance-1",
            neotask_instance_id="neotask-1",
            clock=lambda: BASE,
        )
        await reporter.tick(now=BASE + 200.0, force_inventory=False)
        snapshot = reporter.metrics_snapshot(now=BASE + 200.0)
        assert snapshot["worker_instance_id"] == "worker-instance-1"
        assert snapshot["active_leases"] == 1
        assert snapshot["expired_leases"] == 0
        assert snapshot["pending_renewals"] == 1
        assert snapshot["pending_checkpoints"] == 0
        assert snapshot["stats"]["lease_requests_sent"] == 1


class TestFlowIntegrationMetrics:
    async def test_collect_metrics_and_render_for_all_ports(self, tmp_path, caplog):
        release = threading.Event()

        async def handler(_data):
            deadline = time.monotonic() + 5.0
            while not release.is_set() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            return {"ok": True}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        source = _RecordingSource()
        sink = InMemoryEventSink()
        registry = InMemoryInstanceRegistry()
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
                    inventory_interval_seconds=0.1,
                ),
            ),
        )
        with caplog.at_level(logging.INFO, logger="NeoTask"):
            pool.start()
            try:
                source.push(_envelope("execution.assign", _dispatch(), message_id="assign-msg-1"))
                assert _wait_for(lambda: len(source.assignment_acks) >= 1)
                source.push(_envelope("execution.assign", _dispatch(), message_id="assign-msg-2"))
                assert _wait_for(lambda: len(source.assignment_acks) >= 2)
                release.set()
                assert _wait_for(
                    lambda: any(
                        event.event_type == "task.completed"
                        for _, batch in sink.batches
                        for event in batch
                    )
                )
                assert _wait_for(lambda: len(registry.reports) >= 1)

                async def all_inventory_sent():
                    current = await integration.collect_metrics()
                    return (
                        current.get("execution", {}).get("stats", {}).get("inventories_sent", 0)
                        >= 1
                    )

                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    if await all_inventory_sent():
                        break
                    await asyncio.sleep(0.02)

                metrics = await integration.collect_metrics(now=time.time())
                assert metrics["started"] is True

                inbound = metrics["inbound"]
                assert inbound["stats"]["received"] >= 2
                assert inbound["stats"]["submitted"] == 1
                assert inbound["stats"]["deduplicated"] >= 1
                assert inbound["stats"]["acked"] >= 2
                assert inbound["unacked"] == 0
                assert inbound["persist_latency"]["count"] >= 1
                assert inbound["ack_latency"]["count"] >= 2
                assert inbound["dead_letter_by_reason"] == {}

                outbound = metrics["outbound"]
                assert len(outbound) == 1
                target = outbound[0]
                assert target["target_id"] == "neoflow"
                assert target["state_counts"]["acked"] >= 1
                assert target["stats"]["publish_calls"] >= 1
                assert target["stats"]["acked_events"] >= 1
                assert target["publish_latency"]["count"] >= 1
                assert target["error_codes"] == {}

                registered = metrics["registry"]
                assert registered["instance_id"] == "neotask-001"
                assert registered["reports"] >= 1
                assert registered["failures"] == {
                    "rejected": 0,
                    "unavailable": 0,
                    "error": 0,
                }
                assert registered["heartbeat_age_seconds"] is not None
                assert registered["capability_changes"] == 0
                assert registered["resources_age_seconds"] is None

                execution = metrics["execution"]
                assert execution["worker_instance_id"] == "worker-instance-001"
                assert execution["stats"]["inventories_sent"] >= 1
                assert execution["active_leases"] >= 0
                assert "pending_checkpoints" in execution

                text = await integration.render_metrics()
                assert "neotask_flow_inbound_received_total" in text
                assert "neotask_flow_inbound_deduplicated_total" in text
                assert "neotask_flow_inbound_persist_latency_ms_bucket" in text
                assert "neotask_flow_inbound_ack_latency_ms_count" in text
                assert 'target_id="neoflow"' in text
                assert "neotask_flow_outbound_delivery_state" in text
                assert "neotask_flow_outbound_publish_latency_ms_bucket" in text
                assert 'instance_id="neotask-001"' in text
                assert "neotask_flow_registry_heartbeat_age_seconds" in text
                assert 'worker_instance_id="worker-instance-001"' in text
                assert "neotask_flow_execution_operations_total" in text
            finally:
                release.set()
                pool.shutdown(graceful=False, timeout=2)

        messages = [record.getMessage() for record in caplog.records]
        accepted = [msg for msg in messages if "inbound assignment accepted" in msg]
        assert accepted
        assert "message_id=assign-msg-1" in accepted[0]
        assert "task_id=task-1001" in accepted[0]
        assert "assignment_id=assign-1001" in accepted[0]
        assert "execution_id=exec-1001" in accepted[0]
        duplicate = [msg for msg in messages if "inbound assignment duplicate" in msg]
        assert duplicate
        assert "message_id=assign-msg-2" in duplicate[0]
        assert "task_id=task-1001" in duplicate[0]
