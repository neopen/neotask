"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cluster_status.py
@Description: v1.10 心跳摘要写入与只读 cluster status 聚合
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/14
"""

import asyncio
import json

import pytest

from neotask.cli.commands.cluster import _load_nodes
from neotask.core.heartbeat import HeartbeatManager
from neotask.models.config import HeartbeatConfig


@pytest.mark.asyncio
async def test_heartbeat_summary_visible_to_cluster_status(distributed_redis_url):
    import redis.asyncio as redis

    node_id = "cluster_status_test_node"
    key = f"neotask:node:{node_id}"
    client = redis.from_url(distributed_redis_url, decode_responses=True)

    async def provider():
        return {
            "workers": 2,
            "running": 1,
            "failed": 0,
            "version": "1.10.0",
        }

    manager = HeartbeatManager(
        node_id,
        distributed_redis_url,
        task_repo=object(),
        config=HeartbeatConfig(interval=0.05, timeout=5.0),
        summary_provider=provider,
    )

    try:
        await manager.start()
        deadline = asyncio.get_running_loop().time() + 5.0
        data = {}
        while asyncio.get_running_loop().time() < deadline:
            data = await client.hgetall(key)
            if data.get("summary"):
                break
            await asyncio.sleep(0.05)

        assert data["hostname"]
        assert data["pid"].isdigit()
        assert json.loads(data["summary"])["workers"] == 2

        nodes = await _load_nodes(client, stale_after=5.0)
        node = next(item for item in nodes if item["node_id"] == node_id)
        assert node["status"] == "active"
        assert node["alive"] is True
        assert node["summary"]["workers"] == 2
    finally:
        await manager.stop()
        await client.delete(key)
        await client.srem("neotask:nodes", node_id)
        await client.close()
