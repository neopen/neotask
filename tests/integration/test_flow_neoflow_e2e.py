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

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    OutboundConfig,
    RegistryConfig,
)
from neotask.flow.adapters import NeoFlowAdapter, NeoFlowAdapterConfig
from neotask.models.config import EventStoreConfig, StorageType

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
def _running_worker(tmp_path, handler):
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
    FlowIntegration.attach(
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
        ),
    )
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
