"""v2.0 执行面接入性能与零开销验收测试。"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryEventSink,
    InMemoryTaskSource,
    OutboundConfig,
)
from neotask.models.config import EventStoreConfig, StorageType

ROOT = Path(__file__).resolve().parents[2]

_DISABLED_SCRIPT = r"""
import sys

from neotask import TaskPool, TaskPoolConfig
from neotask.models.config import EventStoreConfig, StorageType

assert "neotask.flow" not in sys.modules, "flow package imported at taskpool import time"
config = TaskPoolConfig(
    storage_type=StorageType.SQLITE,
    sqlite_path=sys.argv[1],
    worker_concurrency=2,
    event_store=EventStoreConfig(enabled=True),
    enable_metrics=False,
    enable_health_check=False,
    enable_reclaimer=False,
    enable_heartbeat=False,
    maintenance_enabled=False,
)
pool = TaskPool(executor=lambda data: {"ok": True}, config=config)
pool.start()
try:
    ids = [pool.submit({"n": i}) for i in range(20)]
    for task_id in ids:
        pool.wait_for_result(task_id, timeout=10)
    assert getattr(pool, "_flow_integration", None) is None
    assert "neotask.flow" not in sys.modules, "flow package imported with flow disabled"
finally:
    pool.shutdown(graceful=False, timeout=3)
print("FLOW_DISABLED_OK")
"""


def _pool_config(tmp_path):
    return TaskPoolConfig(
        storage_type=StorageType.SQLITE,
        sqlite_path=str(tmp_path / "flow-perf.db"),
        worker_concurrency=2,
        event_store=EventStoreConfig(enabled=True),
        running_persist_delay=0.0,
        enable_metrics=False,
        enable_health_check=False,
        enable_reclaimer=False,
        enable_heartbeat=False,
        maintenance_enabled=False,
    )


def _dispatch(index: int):
    task_id = f"task-{index:04d}"
    assignment_id = f"assign-{index:04d}"
    execution_id = f"exec-{index:04d}"
    return (
        task_id,
        assignment_id,
        execution_id,
        {
            "assignment": {
                "assignment_id": assignment_id,
                "contract_version": "0.4.0",
                "workflow_run_id": "run-perf",
                "node_id": "node-a",
                "node_execution_id": f"node-exec-{index:04d}",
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
                    "lease_id": f"lease-{index:04d}",
                    "assignment_id": assignment_id,
                    "fencing_token": 1,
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
                "workflow_id": "workflow-perf",
                "workflow_run_id": "run-perf",
                "node_id": "node-a",
                "task_input": {"index": index},
                "required_capabilities": [{"capability_type": "noop"}],
                "priority": 50,
                "task_group": "analysis",
                "timeout_ms": 30000,
                "dispatch_id": f"dispatch-{index:04d}",
                "idempotency_key": f"idem-{index:04d}",
                "created_at": "2026-11-26T10:00:00Z",
                "expires_at": "2099-11-26T10:05:00Z",
            },
        },
    )


def _envelope(index: int) -> str:
    *_, payload = _dispatch(index)
    message_id = f"msg-{index:04d}"
    return json.dumps(
        {
            "message_id": message_id,
            "message_type": "execution.assign",
            "subject": message_id,
            "payload": payload,
            "headers": {},
            "topic": "out:execution.assign.worker-instance-001",
        }
    )


async def _wait_async(predicate, timeout: float = 15.0, interval: float = 0.02):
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


class TestFlowPerformance:
    def test_flow_disabled_imports_nothing_and_runs_1x_path(self, tmp_path):
        env = os.environ.copy()
        src = str(ROOT / "src")
        env["PYTHONPATH"] = src + os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else src
        result = subprocess.run(
            [sys.executable, "-c", _DISABLED_SCRIPT, str(tmp_path / "disabled.db")],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr
        assert "FLOW_DISABLED_OK" in result.stdout

    async def test_inbound_backlog_and_outbound_batch_drain(self, tmp_path):
        count = 40
        batch_max_events = 10

        async def handler(_data):
            return {"ok": True}

        pool = TaskPool(executor=handler, config=_pool_config(tmp_path))
        source = InMemoryTaskSource()
        sink = InMemoryEventSink()
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                inbound=InboundConfig(
                    source=source,
                    batch_size=20,
                    block_seconds=0.02,
                ),
                outbound=OutboundConfig(
                    sink=sink,
                    batch_max_events=batch_max_events,
                    poll_interval=0.01,
                    retry_base_delay=0.01,
                    retry_max_delay=0.05,
                    retry_jitter=0.0,
                ),
            ),
        )
        pool.start()
        started = time.perf_counter()
        try:
            for index in range(count):
                source.push(_envelope(index), delivery_id=f"delivery-{index:04d}")

            async def completed_events_published():
                return (
                    sum(
                        1
                        for _, batch in sink.batches
                        for event in batch
                        if event.event_type == "task.completed"
                    )
                    >= count
                )

            assert await _wait_async(completed_events_published, timeout=15.0)

            async def outbound_drained():
                metrics = await integration.collect_metrics()
                outbound = metrics["outbound"][0]
                states = outbound["state_counts"]
                return (
                    states.get("pending", 0) == 0
                    and states.get("inflight", 0) == 0
                    and states.get("acked", 0) >= count
                    and outbound["lag"] == 0
                )

            assert await _wait_async(outbound_drained, timeout=10.0)
            elapsed = time.perf_counter() - started

            metrics = await integration.collect_metrics()
            inbound = metrics["inbound"]["stats"]
            assert inbound["submitted"] == count
            assert inbound["acked"] >= count
            outbound = metrics["outbound"][0]
            assert outbound["stats"]["acked_events"] >= count
            assert outbound["stats"]["dead_events"] == 0
            assert len(sink.batches) >= 1
            assert max(len(batch) for _, batch in sink.batches) <= batch_max_events
            assert elapsed < 15.0
        finally:
            pool.shutdown(graceful=False, timeout=3)
