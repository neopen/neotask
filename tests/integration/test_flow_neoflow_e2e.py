"""v2.0 NeoTask ↔ NeoFlow 真实联调测试（需已运行的 NeoFlow 与 Redis 7+）。

环境变量：
- ``NEOFLOW_E2E_BASE_URL``：NeoFlow HTTP 地址，例如 ``http://127.0.0.1:8080``
- ``NEOFLOW_E2E_REDIS_URL``：与 NeoFlow 配置一致的 Redis URL
- ``NEOFLOW_E2E_REDIS_PREFIX`` / ``NEOFLOW_E2E_REDIS_ENVIRONMENT``：可选，默认
  ``neoflow`` / ``development``
"""

import asyncio
import contextlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from neotask import (
    CHECKPOINT_DATA_KEY,
    TaskPool,
    TaskPoolConfig,
    save_checkpoint,
)
from neotask.flow import (
    ExecutionConfig,
    ExecutionReporter,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    OutboundConfig,
    RegistryConfig,
)
from neotask.flow.adapters import NeoFlowAdapter, NeoFlowAdapterConfig
from neotask.models.config import EventStoreConfig, StorageType
from neotask.models.task import TaskStatus

BASE = os.environ.get("NEOFLOW_E2E_BASE_URL", "").rstrip("/")
REDIS_URL = os.environ.get("NEOFLOW_E2E_REDIS_URL", "")
PREFIX = os.environ.get("NEOFLOW_E2E_REDIS_PREFIX", "neoflow")
ENVIRONMENT = os.environ.get("NEOFLOW_E2E_REDIS_ENVIRONMENT", "development")

pytestmark = pytest.mark.skipif(
    not BASE or not REDIS_URL,
    reason="NEOFLOW_E2E_BASE_URL and NEOFLOW_E2E_REDIS_URL are required",
)


def _http_json(method, path, tenant=None, body=None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if tenant:
        headers["X-NeoFlow-Tenant-ID"] = tenant
    request = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        raise RuntimeError(
            f"HTTP {exc.code} {method} {path}: {raw.decode('utf-8', 'replace')}"
        ) from exc


def _wait_until(predicate, timeout=20.0, interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class _Harness:
    def __init__(self, tmp_path):
        self.suffix = uuid.uuid4().hex[:8]
        self.worker_instance_id = f"worker-instance-{self.suffix}"
        self.worker_id = f"worker-{self.suffix}"
        self.neotask_instance_id = f"neotask-{self.suffix}"
        self.agent_id = f"neotask-agent-{self.suffix}"
        self.tenant = f"tenant-{self.suffix}"
        self.tmpdir = tmp_path

    def create_workflow(self):
        document = f"""apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: e2e-{self.suffix}
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
      agent: {self.agent_id}
  edges:
    - from: START
      to: a
    - from: a
      to: END
"""
        _, workflow = _http_json(
            "POST",
            "/v1/workflows",
            tenant=self.tenant,
            body={"definition_format": "yaml", "definition_document": document},
        )
        workflow_id = workflow["workflow_id"]
        _, run_view = _http_json("POST", f"/v1/workflows/{workflow_id}/runs", tenant=self.tenant)
        return workflow_id, run_view["run"]["run_id"]

    def get_run(self, workflow_id, run_id):
        _, view = _http_json(
            "GET",
            f"/v1/workflows/{workflow_id}/runs/{run_id}",
            tenant=self.tenant,
        )
        assert view["run"]["state"] != "FAILED", view
        return view


@contextlib.contextmanager
def _running_worker(tmp_path, handler, *, with_execution=True):
    harness = _Harness(tmp_path)
    pool = TaskPool(
        executor=handler,
        config=TaskPoolConfig(
            storage_type=StorageType.SQLITE,
            sqlite_path=str(tmp_path / "tasks.db"),
            worker_concurrency=1,
            event_store=EventStoreConfig(enabled=True),
            running_persist_delay=0.0,
            enable_metrics=False,
            enable_health_check=False,
            enable_reclaimer=False,
            enable_heartbeat=False,
            maintenance_enabled=False,
        ),
    )
    adapter = NeoFlowAdapter(
        NeoFlowAdapterConfig(
            redis_url=REDIS_URL,
            worker_instance_id=harness.worker_instance_id,
            worker_id=harness.worker_id,
            neotask_instance_id=harness.neotask_instance_id,
            capability_types=["noop"],
            agent_id=harness.agent_id,
            agent_version="1.0.0",
            prefix=PREFIX,
            environment=ENVIRONMENT,
        )
    )
    execution_config = (
        ExecutionConfig(
            transport=adapter.execution_channel,
            poll_interval_seconds=0.05,
            response_block_seconds=0.05,
            inventory_interval_seconds=0.3,
            lease_retry_seconds=0.2,
            checkpoint_retry_seconds=0.2,
        )
        if with_execution
        else None
    )
    integration = FlowIntegration.attach(
        pool,
        FlowConfig(
            inbound=InboundConfig(source=adapter.task_source, block_seconds=0.1),
            outbound=OutboundConfig(
                sink=adapter.event_sink,
                poll_interval=0.1,
                flush_interval_seconds=0.1,
                retry_base_delay=0.1,
                retry_max_delay=1.0,
                retry_jitter=0.0,
            ),
            registry=RegistryConfig(
                transport=adapter.instance_registry,
                instance_id=harness.neotask_instance_id,
                heartbeat_interval_seconds=1.0,
                collect_resources=True,
            ),
            execution=execution_config,
        ),
    )
    harness.adapter = adapter
    harness.integration = integration
    pool.start()
    try:
        yield harness, pool
    finally:
        pool.shutdown(graceful=False, timeout=3)


def test_assignment_dispatch_execution_and_result_closure(tmp_path):
    seen = {}
    completed = threading.Event()

    async def handler(data):
        meta = data.get("__helpenx__") or {}
        seen.update(
            {
                "task_id": meta.get("task_id"),
                "execution_id": meta.get("execution_id"),
            }
        )
        completed.set()
        await asyncio.sleep(0.05)
        return {
            "ok": True,
            "task_id": meta.get("task_id"),
            "execution_id": meta.get("execution_id"),
            "assignment_id": meta.get("assignment_id"),
            "generation": meta.get("assignment_generation"),
        }

    with _running_worker(tmp_path, handler) as (harness, pool):
        workflow_id, run_id = harness.create_workflow()
        assert completed.wait(20), "worker never started the assigned task"
        assert _wait_until(
            lambda: harness.get_run(workflow_id, run_id)["run"]["state"] == "SUCCEEDED"
        )
        view = harness.get_run(workflow_id, run_id)
        assert view["run"]["state"] == "SUCCEEDED"
        assert len(view["nodes"]) == 1
        node = view["nodes"][0]
        assert node["node_id"] == "a"
        assert node["state"] == "SUCCEEDED"
        assert node["attempt"] == 1

        local = pool.get_task(seen["task_id"])
        assert local is not None
        assert local["status"] == "success"
        assert seen["execution_id"]


def test_cancel_control_cancels_local_task_and_reports_result(tmp_path):
    redis = pytest.importorskip("redis")
    started = threading.Event()
    seen = {}

    async def handler(data):
        meta = data.get("__helpenx__") or {}
        seen.update(
            {
                "task_id": meta.get("task_id"),
                "execution_id": meta.get("execution_id"),
            }
        )
        started.set()
        await asyncio.sleep(30)
        return {"ok": True}

    with _running_worker(tmp_path, handler) as (harness, pool):
        workflow_id, run_id = harness.create_workflow()
        assert started.wait(20), "worker never started the assigned task"
        assert seen["task_id"]

        _, cancel_view = _http_json(
            "POST",
            f"/v1/workflows/{workflow_id}/runs/{run_id}/cancel",
            tenant=harness.tenant,
        )
        assert cancel_view["run"]["state"] == "CANCELLED"

        def local_cancelled():
            task = pool.get_task(seen["task_id"])
            return bool(task) and task.get("status") == "cancelled"

        assert _wait_until(local_cancelled, timeout=10), pool.get_task(seen["task_id"])

        client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        control_stream = f"{PREFIX}:{ENVIRONMENT}:in:execution.control"

        def matched_controls():
            acknowledgements = {}
            results = {}
            for _, fields in client.xrange(control_stream):
                if fields.get("message_type") == "control.acknowledgement":
                    payload = json.loads(fields.get("payload", "{}"))
                    if payload.get("subject_id") == seen["execution_id"]:
                        acknowledgements[payload.get("control_id")] = payload
                elif fields.get("message_type") == "control.result":
                    payload = json.loads(fields.get("payload", "{}"))
                    if payload.get("subject_id") == seen["execution_id"]:
                        results[payload.get("control_id")] = payload
            return acknowledgements, results

        def control_completed():
            acknowledgements, results = matched_controls()
            for control_id, ack in acknowledgements.items():
                if (
                    ack.get("acknowledgement_status") == "ACCEPTED"
                    and results.get(control_id, {}).get("result_status") == "COMPLETED"
                ):
                    return True
            return False

        assert _wait_until(control_completed, timeout=10), matched_controls()


def _stream_group_state(client, stream):
    groups = client.xinfo_groups(stream) if client.exists(stream) else []
    states = []
    for group in groups:
        name = group.get("name")
        if isinstance(name, bytes):
            name = name.decode("utf-8")
        pending = group.get("pending", 0)
        last_delivered = group.get("last-delivered-id") or group.get("last_delivered_id")
        if isinstance(last_delivered, bytes):
            last_delivered = last_delivered.decode("utf-8")
        states.append((name, int(pending), str(last_delivered or "0-0")))
    return states


def test_checkpoint_and_inventory_reports_are_consumed_by_neoflow(tmp_path):
    import redis

    seen = {}
    checkpointed = threading.Event()
    release = threading.Event()

    async def handler(data):
        meta = data.get("__helpenx__") or {}
        task_id = meta.get("task_id") or seen.get("task_id")
        seen.update({"task_id": task_id, "execution_id": meta.get("execution_id")})
        version = await save_checkpoint({"step": 1})
        seen["version"] = version
        checkpointed.set()
        deadline = time.monotonic() + 20
        while not release.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        return {"ok": True}

    with _running_worker(tmp_path, handler) as (harness, _pool):
        client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        workflow_id, run_id = harness.create_workflow()
        assert _wait_until(lambda: checkpointed.is_set(), timeout=20), seen

        reporter = harness.integration.execution_reporter
        assert reporter is not None

        def checkpoint_processed():
            if reporter.stats["checkpoints_acked"] < 1:
                return False
            states = _stream_group_state(client, f"{PREFIX}:{ENVIRONMENT}:in:execution.checkpoint")
            return bool(states) and all(
                pending == 0 and last != "0-0" for _, pending, last in states
            )

        def inventory_processed():
            if reporter.stats["inventories_sent"] < 1:
                return False
            states = _stream_group_state(client, f"{PREFIX}:{ENVIRONMENT}:in:runtime.inventory")
            return bool(states) and all(
                pending == 0 and last != "0-0" for _, pending, last in states
            )

        assert _wait_until(checkpoint_processed, timeout=15), (
            reporter.stats,
            _stream_group_state(client, f"{PREFIX}:{ENVIRONMENT}:in:execution.checkpoint"),
        )
        assert _wait_until(inventory_processed, timeout=15), (
            reporter.stats,
            _stream_group_state(client, f"{PREFIX}:{ENVIRONMENT}:in:runtime.inventory"),
        )
        release.set()
        assert _wait_until(
            lambda: harness.get_run(workflow_id, run_id)["run"]["state"] == "SUCCEEDED",
            timeout=20,
        )


def test_lease_renewal_roundtrip_with_real_neoflow(tmp_path):
    seen = {}
    started = threading.Event()
    release = threading.Event()

    async def handler(data):
        meta = data.get("__helpenx__") or {}
        seen["meta"] = dict(meta)
        started.set()
        deadline = time.monotonic() + 25
        while not release.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        return {"ok": True}

    with _running_worker(tmp_path, handler, with_execution=False) as (harness, _pool):
        workflow_id, run_id = harness.create_workflow()
        assert _wait_until(started.is_set, timeout=20), seen
        meta = dict(seen["meta"])
        task_id = meta["task_id"]

        now = time.time()
        probe_meta = dict(meta)
        probe_meta["lease_issued_at"] = (
            datetime.fromtimestamp(now - 10, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        )
        probe_meta["lease_expires_at"] = (
            datetime.fromtimestamp(now + 2, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        )
        probe_task = SimpleNamespace(
            task_id=task_id,
            status=TaskStatus.RUNNING,
            data={"__helpenx__": probe_meta},
        )

        class _ProbeLifecycle:
            async def list_tasks(self, status=None, limit=100, offset=0):
                if offset > 0:
                    return []
                if status is None or status == TaskStatus.RUNNING:
                    return [probe_task]
                return []

            async def get_task(self, target_id, refresh=True):
                return probe_task if target_id == task_id else None

        probe_pool = SimpleNamespace(_lifecycle=_ProbeLifecycle(), event_bus=None)
        probe = ExecutionReporter(
            probe_pool,
            ExecutionConfig(
                transport=harness.adapter.execution_channel,
                poll_interval_seconds=0.05,
                response_block_seconds=0.05,
                inventory_interval_seconds=60.0,
                lease_retry_seconds=0.2,
                checkpoint_retry_seconds=0.2,
            ),
            worker_instance_id=harness.worker_instance_id,
            neotask_instance_id=harness.neotask_instance_id,
        )

        async def run_probe():
            await probe.on_start()
            try:

                def accepted():
                    return probe.stats["lease_accepted"] >= 1 and probe.stats["lease_rejected"] == 0

                deadline = time.monotonic() + 15
                while time.monotonic() < deadline and not accepted():
                    await asyncio.sleep(0.05)
                return probe.stats, list(probe.leases.values())
            finally:
                await probe.on_stop()

        stats, leases = asyncio.run(run_probe())
        assert stats["lease_requests_sent"] >= 1, stats
        assert stats["lease_accepted"] >= 1, stats
        assert stats["lease_rejected"] == 0, stats
        assert leases and leases[0].expires_at > now + 60, leases[0].expires_at

        release.set()
        assert _wait_until(
            lambda: harness.get_run(workflow_id, run_id)["run"]["state"] == "SUCCEEDED",
            timeout=20,
        )


def test_pause_and_resume_run_with_checkpoint_continuation(tmp_path):
    seen = {"runs": []}
    first_started = threading.Event()
    resumed = threading.Event()

    async def handler(data):
        meta = data.get("__helpenx__") or {}
        restored = data.get(CHECKPOINT_DATA_KEY)
        seen["task_id"] = meta.get("task_id") or seen.get("task_id")
        seen["execution_id"] = meta.get("execution_id")
        seen["runs"].append(restored)
        if restored is None:
            await save_checkpoint({"step": 1})
            first_started.set()
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            return {"resumed_from": None}
        resumed.set()
        return {"resumed_from": restored.get("step")}

    with _running_worker(tmp_path, handler) as (harness, pool):
        workflow_id, run_id = harness.create_workflow()
        assert _wait_until(first_started.is_set, timeout=20), seen
        reporter = harness.integration.execution_reporter
        assert reporter is not None
        assert _wait_until(lambda: reporter.stats["checkpoints_acked"] >= 1, timeout=15), (
            reporter.stats
        )

        _, paused_view = _http_json(
            "POST",
            f"/v1/workflows/{workflow_id}/runs/{run_id}/pause",
            tenant=harness.tenant,
        )
        assert paused_view["run"]["state"] in {"PAUSING", "PAUSED"}, paused_view
        assert _wait_until(
            lambda: harness.get_run(workflow_id, run_id)["run"]["state"] == "PAUSED",
            timeout=20,
        ), harness.get_run(workflow_id, run_id)

        def local_paused():
            task = pool.get_task(seen["task_id"])
            return bool(task) and task.get("status") == "paused"

        assert _wait_until(local_paused, timeout=10), pool.get_task(seen["task_id"])

        _, resume_view = _http_json(
            "POST",
            f"/v1/workflows/{workflow_id}/runs/{run_id}/resume",
            tenant=harness.tenant,
        )
        assert resume_view["run"]["state"] in {"RUNNING", "SUCCEEDED"}, resume_view
        assert _wait_until(resumed.is_set, timeout=20), seen
        assert _wait_until(
            lambda: harness.get_run(workflow_id, run_id)["run"]["state"] == "SUCCEEDED",
            timeout=20,
        )
        assert seen["runs"][0] is None, seen["runs"]
        assert {"step": 1} in seen["runs"][1:], seen["runs"]
        task_view = pool.get_task(seen["task_id"])
        assert task_view is not None, seen
        result = task_view.get("result")
        if isinstance(result, str):
            result = json.loads(result)
        assert isinstance(result, dict) and result.get("resumed_from") == 1, task_view
