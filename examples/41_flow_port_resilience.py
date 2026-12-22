"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 41_flow_port_resilience.py
@Description: v2.0 执行面接入单端口故障降级示例：出站目标不可用不阻塞本地执行与注册
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/22

说明：
    - 出站 Webhook 目标不可用时，EventReporter 只按 Delivery State 重试/死信；
    - 本地任务执行、注册心跳、执行协调 Inventory 上报保持正常；
    - 通过 collect_metrics 查看各端口错误计数与死信数量。
"""

from __future__ import annotations

import asyncio
import tempfile
import time

from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    ExecutionConfig,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    InMemoryExecutionChannel,
    InMemoryInstanceRegistry,
    InMemoryTaskSource,
    OutboundConfig,
    PublishResult,
    RegistryConfig,
)
from neotask.models.config import EventStoreConfig, StorageType


class BrokenWebhookSink:
    """模拟目标持续返回 503 的出站 Webhook。"""

    def __init__(self) -> None:
        self.attempts = 0

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(self, events, *, target_id: str) -> PublishResult:
        self.attempts += 1
        raise RuntimeError("webhook target 503 unavailable")


def _wait_for(predicate, timeout: float = 8.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return bool(predicate())


def main() -> None:
    print("=== v2.0 执行面接入：单端口故障降级示例 ===\n")

    async def handler(data: dict) -> dict:
        await asyncio.sleep(0.02)
        return {"ok": True, "value": data.get("value")}

    broken_sink = BrokenWebhookSink()
    registry = InMemoryInstanceRegistry()
    channel = InMemoryExecutionChannel(
        worker_instance_id="worker-instance-demo",
        neotask_instance_id="neotask-demo",
    )

    with tempfile.TemporaryDirectory() as tmp:
        pool = TaskPool(
            executor=handler,
            config=TaskPoolConfig(
                storage_type=StorageType.SQLITE,
                sqlite_path=f"{tmp}/flow-resilience.db",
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
        integration = FlowIntegration.attach(
            pool,
            FlowConfig(
                inbound=InboundConfig(source=InMemoryTaskSource(), block_seconds=0.05),
                outbound=OutboundConfig(
                    sink=broken_sink,
                    target_id="broken-webhook",
                    poll_interval=0.02,
                    retry_base_delay=0.01,
                    retry_max_delay=0.05,
                    retry_max_attempts=1,
                    retry_jitter=0.0,
                ),
                registry=RegistryConfig(
                    transport=registry,
                    instance_id="neotask-demo",
                    heartbeat_interval_seconds=0.1,
                    collect_resources=False,
                ),
                execution=ExecutionConfig(
                    transport=channel,
                    poll_interval_seconds=0.02,
                    inventory_interval_seconds=0.1,
                    response_block_seconds=0.0,
                ),
            ),
        )
        pool.start()
        try:
            task_id = pool.submit({"value": 42})
            assert _wait_for(lambda: (pool.get_task(task_id) or {}).get("status") == "success"), (
                "local task was blocked by the broken outbound target"
            )
            result = pool.get_result(task_id)
            assert result["result"] == {"ok": True, "value": 42}

            assert _wait_for(lambda: integration.reporter.stats["dead_events"] >= 1), (
                "outbound failure should be dead-lettered after retry exhausted"
            )
            assert _wait_for(lambda: len(registry.reports) >= 1)
            assert _wait_for(lambda: len(channel.inventories) >= 1)

            metrics = asyncio.run(integration.collect_metrics())
            outbound = metrics["outbound"][0]
            assert outbound["target_id"] == "broken-webhook"
            assert outbound["stats"]["publish_errors"] >= 1
            assert outbound["state_counts"]["dead"] >= 1
            assert metrics["registry"]["failures"]["unavailable"] == 0
            assert metrics["execution"]["stats"]["inventories_sent"] >= 1

            print(f"1. 本地任务 {task_id} 正常完成：{result['result']}")
            print(
                "2. 出站目标 broken-webhook 持续不可用：publish_errors="
                f"{outbound['stats']['publish_errors']}，"
                f"dead={outbound['state_counts']['dead']}，"
                f"尝试 {broken_sink.attempts} 次"
            )
            print(f"3. 注册心跳正常：reports={metrics['registry']['reports']}")
            print(
                "4. 执行协调 Inventory 正常："
                f"inventories_sent={metrics['execution']['stats']['inventories_sent']}"
            )
            print("\n断言通过：单端口故障不阻塞本地执行与其他端口。")
        finally:
            pool.shutdown(graceful=False, timeout=3)


if __name__ == "__main__":
    main()
