"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 40_flow_mixed_transport.py
@Description: v2.0 执行面接入混合传输示例：MQ 式入站 + HTTPS Webhook 出站/注册 + 执行协调主动端口
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/22

说明：
    - 入站：InMemoryTaskSource 模拟 MQ（生产可换 NeoFlowAdapter Redis Streams）；
    - 出站：WebhookEventSink 把任务事件 POST 到 Webhook（生产使用 https + 证书校验）；
    - 注册：WebhookInstanceRegistry 周期上报实例注册与心跳；
    - 执行协调：InMemoryExecutionChannel 接收 Lease / Checkpoint / Inventory 主动上报；
    - 演示使用本机 127.0.0.1 HTTP 服务，因此显式开启 allow_insecure_http/allow_private_networks，
      仅用于本地示例；生产环境请保持默认值并配置 ca_bundle / allowed_hosts。
"""

from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    ExecutionConfig,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryExecutionChannel,
    InMemoryTaskSource,
    OutboundConfig,
    RegistryConfig,
)
from neotask.flow.adapters import WebhookEventSink, WebhookInstanceRegistry
from neotask.models.config import EventStoreConfig, StorageType


def _iso(offset_seconds: float = 0.0) -> str:
    moment = datetime.fromtimestamp(time.time() + offset_seconds, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def _assignment_envelope(index: int = 1) -> str:
    task_id = f"task-flow-{index:04d}"
    assignment_id = f"assign-flow-{index:04d}"
    execution_id = f"exec-flow-{index:04d}"
    message_id = f"msg-flow-{index:04d}"
    payload = {
        "assignment": {
            "assignment_id": assignment_id,
            "contract_version": "0.4.0",
            "workflow_run_id": "run-flow-demo",
            "node_id": "node-a",
            "node_execution_id": f"node-exec-{index:04d}",
            "task_id": task_id,
            "execution_id": execution_id,
            "agent_id": "neotask",
            "agent_version": "2.0.0",
            "capability_requirements": [{"capability_type": "noop"}],
            "target": {
                "worker_id": "worker-demo",
                "worker_instance_id": "worker-instance-demo",
                "neotask_instance_id": "neotask-demo",
            },
            "lease": {
                "lease_id": f"lease-{index:04d}",
                "assignment_id": assignment_id,
                "fencing_token": 1,
                "lease_status": "ACTIVE",
                "owner": {
                    "worker_id": "worker-demo",
                    "worker_instance_id": "worker-instance-demo",
                    "neotask_instance_id": "neotask-demo",
                },
                "issued_at": _iso(),
                "expires_at": _iso(300),
                "renew_count": 0,
            },
            "priority": 50,
            "attempt": 1,
            "dispatched_at": _iso(),
            "accept_deadline_at": _iso(30),
        },
        "task": {
            "task_id": task_id,
            "contract_version": "0.4.0",
            "task_type": "noop",
            "workflow_id": "workflow-flow-demo",
            "workflow_run_id": "run-flow-demo",
            "node_id": "node-a",
            "task_input": {"value": 42},
            "required_capabilities": [{"capability_type": "noop"}],
            "priority": 50,
            "task_group": "analysis",
            "timeout_ms": 30000,
            "dispatch_id": f"dispatch-{index:04d}",
            "idempotency_key": f"idempotency-{index:04d}",
            "created_at": _iso(),
            "expires_at": _iso(300),
        },
    }
    return json.dumps(
        {
            "message_id": message_id,
            "message_type": "execution.assign",
            "subject": message_id,
            "payload": payload,
            "headers": {},
            "topic": "out:execution.assign.worker-instance-demo",
        }
    )


def _wait_for(predicate, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def main() -> None:
    print("=== v2.0 执行面接入：混合传输四端口示例 ===\n")
    received: dict[str, list] = {"events": [], "registry": []}
    lock = threading.Lock()

    class WebhookHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            try:
                document = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                document = {}
            with lock:
                if self.path == "/events":
                    received["events"].extend(document.get("events", []))
                elif self.path == "/registry":
                    received["registry"].append(document)
            body = b'{"ok":true}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), WebhookHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = int(server.server_address[1])

    async def handler(data: dict) -> dict:
        await asyncio.sleep(0.02)
        return {"echo": data.get("value"), "ok": True}

    try:
        with tempfile.TemporaryDirectory() as tmp:
            pool = TaskPool(
                executor=handler,
                config=TaskPoolConfig(
                    storage_type=StorageType.SQLITE,
                    sqlite_path=f"{tmp}/flow-mixed.db",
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
            source = InMemoryTaskSource()
            sink = WebhookEventSink(
                url=f"http://127.0.0.1:{port}/events",
                allow_insecure_http=True,
                allow_private_networks=True,
                timeout_seconds=2.0,
            )
            registry_transport = WebhookInstanceRegistry(
                url=f"http://127.0.0.1:{port}/registry",
                allow_insecure_http=True,
                allow_private_networks=True,
                timeout_seconds=2.0,
            )
            channel = InMemoryExecutionChannel(
                worker_instance_id="worker-instance-demo",
                neotask_instance_id="neotask-demo",
            )
            integration = FlowIntegration.attach(
                pool,
                FlowConfig(
                    inbound=InboundConfig(source=source, block_seconds=0.05),
                    outbound=OutboundConfig(
                        sink=sink,
                        target_id="webhook-demo",
                        poll_interval=0.02,
                        flush_interval_seconds=0.02,
                        retry_base_delay=0.05,
                        retry_max_delay=0.2,
                        retry_jitter=0.0,
                    ),
                    registry=RegistryConfig(
                        transport=registry_transport,
                        instance_id="neotask-demo",
                        heartbeat_interval_seconds=0.2,
                        collect_resources=False,
                    ),
                    execution=ExecutionConfig(
                        transport=channel,
                        poll_interval_seconds=0.02,
                        inventory_interval_seconds=0.2,
                        response_block_seconds=0.0,
                    ),
                ),
            )
            pool.start()
            try:
                source.push(_assignment_envelope(), delivery_id="delivery-flow-1")
                assert _wait_for(
                    lambda: any(
                        event.get("event_type") == "task.completed" for event in received["events"]
                    )
                ), "webhook did not receive task.completed"
                assert _wait_for(
                    lambda: any(
                        report.get("instance_id") == "neotask-demo"
                        for report in received["registry"]
                    )
                ), "webhook registry did not receive heartbeat"
                assert _wait_for(lambda: len(channel.inventories) >= 1)

                completed = next(
                    event
                    for event in received["events"]
                    if event.get("event_type") == "task.completed"
                )
                assert completed["task_id"] == "task-flow-0001"
                assert completed["data"] == {"echo": 42, "ok": True}

                metrics = asyncio.run(integration.collect_metrics())
                rendered = asyncio.run(integration.render_metrics())
                assert metrics["inbound"]["stats"]["submitted"] == 1
                assert metrics["outbound"][0]["target_id"] == "webhook-demo"
                assert metrics["outbound"][0]["state_counts"]["acked"] >= 1
                assert metrics["registry"]["reports"] >= 1
                assert metrics["execution"]["stats"]["inventories_sent"] >= 1
                assert "neotask_flow_inbound_received_total" in rendered
                assert 'target_id="webhook-demo"' in rendered

                print("1. 入站：InMemoryTaskSource 收到 execution.assign 并提交本地任务")
                print(f"   任务 task-flow-0001 完成，结果 = {completed['data']}")
                print("2. 出站：WebhookEventSink 已收到 task.completed（target=webhook-demo）")
                print(
                    f"   共收到 {len(received['events'])} 条事件，"
                    f"注册心跳 {len(received['registry'])} 条"
                )
                print("3. 注册：WebhookInstanceRegistry 心跳正常，状态 = active")
                print(
                    "4. 执行协调：Inventory 已上报 "
                    f"{len(channel.inventories)} 次，"
                    f"Lease 续期请求 {len(channel.lease_renewals)} 次"
                )
                print(
                    "5. 指标：collect_metrics/render_metrics 已输出 Prometheus 文本，"
                    f"长度 {len(rendered)} 字符"
                )
                print("\n断言通过：混合传输四端口闭环与指标输出正常。")
            finally:
                pool.shutdown(graceful=False, timeout=3)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


if __name__ == "__main__":
    main()
