"""v2.0 FlowIntegration 运行闭环：入站授权→执行→出站事件与注册心跳。"""

import json
import time

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryEventSink,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    OutboundConfig,
    OutboundEvent,
    RegistryConfig,
)
from neotask.models.config import EventStoreConfig, StorageType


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
            "idempotency_key": f"{assignment_id}-{task_id}",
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


def _pool_config(tmp_path):
    return TaskPoolConfig(
        storage_type=StorageType.SQLITE,
        sqlite_path=str(tmp_path / "flow-e2e.db"),
        worker_concurrency=1,
        event_store=EventStoreConfig(enabled=True),
        running_persist_delay=0.0,
        enable_metrics=False,
        enable_health_check=False,
        enable_reclaimer=False,
        enable_heartbeat=False,
        maintenance_enabled=False,
    )


def _wait_for(predicate, timeout=8.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class TestFlowIntegrationRuntime:
    def test_assignment_to_result_closes_with_ports(self, tmp_path):
        async def handler(data):
            return {"echo": data.get("value"), "note": "ok"}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        source = _RecordingSource()
        sink = InMemoryEventSink()
        registry = InMemoryInstanceRegistry()
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                inbound=InboundConfig(source=source, block_seconds=0.05),
                outbound=OutboundConfig(
                    sink=sink,
                    retry_base_delay=0.01,
                    retry_max_delay=0.05,
                    retry_max_attempts=3,
                    retry_jitter=0.0,
                    poll_interval=0.02,
                    flush_interval_seconds=0.01,
                ),
                registry=RegistryConfig(
                    transport=registry,
                    instance_id="neotask-001",
                    heartbeat_interval_seconds=0.05,
                    collect_resources=False,
                ),
            ),
        )
        pool.start()
        try:
            source.push(_envelope("execution.assign", _dispatch(), message_id="assign-msg-1"))
            assert _wait_for(lambda: len(source.assignment_acks) >= 1)
            assert source.assignment_acks[0]["status"] == "ACCEPTED"

            def completed_published():
                for _, batch in sink.batches:
                    for event in batch:
                        if (
                            event.event_type == "task.completed"
                            and event.execution_id == "exec-1001"
                        ):
                            return True
                return False

            assert _wait_for(completed_published)

            events = [
                event
                for _, batch in sink.batches
                for event in batch
                if event.event_type == "task.completed"
            ]
            assert len(events) == 1
            completed = events[0]
            assert isinstance(completed, OutboundEvent)
            assert completed.assignment_id == "assign-1001"
            assert completed.assignment_generation == 7
            assert completed.data == {"echo": 42, "note": "ok"}
            assert _wait_for(lambda: len(registry.reports) >= 1)
            assert registry.reports[0].status == "active"
        finally:
            pool.shutdown(graceful=False, timeout=2)

        assert integration.started is False
        assert source.started is False
        assert sink.started is False
        assert registry.started is False
        assert any(report.status == "draining" for report in registry.reports)
        assert registry.reports[-1].status == "stopped"


class _AlwaysFailSink:
    def __init__(self):
        self.started = False
        self.attempts = 0

    async def start(self):
        self.started = True

    async def stop(self):
        self.started = False

    async def publish(self, events, *, target_id):
        self.attempts += 1
        raise RuntimeError("target unavailable")


class TestFlowIntegrationPortsWiring:
    async def test_extra_outbounds_isolated_from_primary_failure(self, tmp_path):
        async def handler(_data):
            return {"ok": True}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        failing = _AlwaysFailSink()
        healthy = InMemoryEventSink()
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                outbound=OutboundConfig(
                    sink=failing,
                    target_id="broken-target",
                    retry_max_attempts=1,
                    retry_base_delay=0.01,
                    retry_max_delay=0.05,
                    retry_jitter=0.0,
                    poll_interval=0.02,
                ),
                extra_outbounds=(
                    OutboundConfig(
                        sink=healthy,
                        target_id="healthy-target",
                        retry_max_attempts=3,
                        retry_base_delay=0.01,
                        retry_max_delay=0.05,
                        retry_jitter=0.0,
                        poll_interval=0.02,
                    ),
                ),
            ),
        )
        pool.start()
        try:
            assert len(integration.reporters) == 2
            assert integration.reporter is integration.reporters[0]
            assert [r._config.target_id for r in integration.reporters] == [
                "broken-target",
                "healthy-target",
            ]
            assert failing.started and healthy.started
            pool.submit({"value": 1})

            import asyncio

            deadline = time.monotonic() + 8.0
            healthy_ok = False
            dead_ok = False
            while time.monotonic() < deadline and not (healthy_ok and dead_ok):
                healthy_ok = any(
                    event.event_type == "task.completed"
                    for _, batch in healthy.batches
                    for event in batch
                )
                dead_ok = bool(
                    await integration.reporters[0].repository.list_dead(
                        "broken-target"
                    )
                )
                if not (healthy_ok and dead_ok):
                    await asyncio.sleep(0.02)
            assert healthy_ok
            assert dead_ok
            assert failing.attempts >= 1
            assert integration.reporters[0].repository is not integration.reporters[1].repository
        finally:
            pool.shutdown(graceful=False, timeout=2)
        assert failing.started is False
        assert healthy.started is False

    async def test_components_created_only_for_configured_ports(self, tmp_path):
        pool = TaskPool(config=_pool_config(tmp_path))
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                outbound=OutboundConfig(sink=InMemoryEventSink()),
                registry=RegistryConfig(transport=InMemoryInstanceRegistry()),
            ),
        )
        pool.start()
        try:
            assert integration.consumer is None
            assert integration.reporter is not None
            assert integration.registry_reporter is not None
        finally:
            pool.shutdown(graceful=False, timeout=2)

    async def test_registry_only_does_not_create_consumer_or_reporter(self):
        from neotask import SchedulerConfig, TaskScheduler

        scheduler = TaskScheduler(config=SchedulerConfig.memory())
        integration = FlowIntegration.attach(
            scheduler,
            FlowConfig(registry=RegistryConfig(transport=InMemoryInstanceRegistry())),
        )
        scheduler.start()
        try:
            assert integration.consumer is None
            assert integration.reporter is None
            assert integration.registry_reporter is not None
        finally:
            scheduler.shutdown(graceful=False, timeout=1)
