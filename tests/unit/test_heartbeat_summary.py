"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_heartbeat_summary.py
@Description: v1.10 HeartbeatManager 进程摘要写入与失败隔离
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/14
"""

import asyncio
import json

import pytest

from neotask.core.heartbeat import HeartbeatManager


class FakeHeartbeatClient:
    def __init__(self):
        self.calls = []
        self._hashes = {}

    async def hset(self, key, field, value):
        self.calls.append((key, field, value))
        self._hashes.setdefault(key, {})[field] = value

    async def expire(self, key, ttl):
        return True

    async def sadd(self, key, value):
        return 1

    async def srem(self, key, value):
        return 1

    def get_hash(self, key):
        return dict(self._hashes.get(key, {}))


def _manager(provider):
    manager = HeartbeatManager(
        "node-1",
        "redis://unused",
        task_repo=object(),
        summary_provider=provider,
    )
    manager._client = FakeHeartbeatClient()
    return manager


@pytest.mark.asyncio
async def test_write_summary_persists_json_and_timestamp():
    async def provider():
        return {"workers": 3, "running": 2, "version": "1.10.0"}

    manager = _manager(provider)
    await manager._write_summary()

    data = manager._client.get_hash("neotask:node:node-1")
    assert json.loads(data["summary"]) == {
        "workers": 3,
        "running": 2,
        "version": "1.10.0",
    }
    assert float(data["summary_updated_at"]) > 0


@pytest.mark.asyncio
async def test_write_summary_swallows_provider_error():
    async def provider():
        raise RuntimeError("metrics unavailable")

    manager = _manager(provider)
    await manager._write_summary()
    assert manager._client.get_hash("neotask:node:node-1") == {}


@pytest.mark.asyncio
async def test_write_summary_times_out_without_failing_heartbeat(monkeypatch):
    async def provider():
        await asyncio.sleep(0.1)
        return {"workers": 1}

    manager = _manager(provider)
    monkeypatch.setattr(manager, "SUMMARY_TIMEOUT", 0.01)
    await manager._write_summary()
    assert manager._client.get_hash("neotask:node:node-1") == {}


@pytest.mark.asyncio
async def test_register_node_writes_hostname_and_pid():
    manager = _manager(None)
    await manager._register_node()
    data = manager._client.get_hash("neotask:node:node-1")
    assert data["node_id"] == "node-1"
    assert data["hostname"]
    assert data["pid"].isdigit()
    assert data["status"] == "active"
