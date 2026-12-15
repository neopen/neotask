"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cli_cluster.py
@Description: v1.10 neotask cluster status 的节点视图与文本输出
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/14
"""

import json

import pytest

from neotask.cli.commands.cluster import (
    _classify_node,
    _load_nodes,
    _print_text,
    main,
)


class FakeRedis:
    def __init__(self, node_ids, hashes):
        self.node_ids = set(node_ids)
        self.hashes = hashes

    async def smembers(self, key):
        return set(self.node_ids)

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))


def _hash(**overrides):
    data = {
        "node_id": "node-a",
        "hostname": "host-a",
        "pid": "123",
        "status": "active",
        "started_at": "990",
        "last_heartbeat": "999",
        "summary_updated_at": "998",
        "summary": json.dumps(
            {
                "workers": 2,
                "running": 1,
                "failed": 0,
                "version": "1.10.0",
            }
        ),
    }
    data.update(overrides)
    return data


def test_classify_node_statuses_and_summary():
    now = 1000.0
    active = _classify_node("node-a", _hash(), now=now, stale_after=30)
    assert active["status"] == "active"
    assert active["alive"] is True
    assert active["heartbeat_age"] == pytest.approx(1.0)
    assert active["summary"]["workers"] == 2
    assert active["summary_age"] == pytest.approx(2.0)

    stale = _classify_node(
        "node-b",
        _hash(status="active", last_heartbeat="900"),
        now=now,
        stale_after=30,
    )
    assert stale["status"] == "stale"
    assert stale["alive"] is False

    stopped = _classify_node("node-c", _hash(status="stopped"), now=now, stale_after=30)
    assert stopped["status"] == "stopped"
    assert stopped["alive"] is False

    missing = _classify_node("node-d", {}, now=now, stale_after=30)
    assert missing["status"] == "missing"
    assert missing["alive"] is False
    assert missing["summary"] is None


@pytest.mark.asyncio
async def test_load_nodes_sorted_and_handles_missing_hash():
    client = FakeRedis(
        ["node-b", "node-a", "node-missing"],
        {
            "neotask:node:node-a": _hash(),
            "neotask:node:node-b": _hash(
                status="draining",
                last_heartbeat="900",
            ),
        },
    )
    nodes = await _load_nodes(client, stale_after=30, now=1000.0)
    assert [node["node_id"] for node in nodes] == [
        "node-a",
        "node-b",
        "node-missing",
    ]
    assert nodes[1]["status"] == "stale"
    assert nodes[2]["status"] == "missing"


def test_print_text_includes_global_queue_and_summary(capsys):
    payload = {
        "nodes": [_classify_node("node-a", _hash(), now=1000.0, stale_after=30)],
        "global": {
            "queue_depth_by_priority": {"0": 0, "1": 2, "2": 10, "3": 4},
            "task_counts": None,
        },
    }
    _print_text(payload)
    out = capsys.readouterr().out
    assert "NODE" in out
    assert "node-a" in out
    assert "host-a" in out
    assert "GLOBAL  queue p0=0 p1=2 p2=10 p3=4" in out
    assert "tasks pending=" not in out


def test_print_text_empty_nodes(capsys):
    _print_text({"nodes": [], "global": {"queue_depth_by_priority": {}}})
    assert "（未发现节点）" in capsys.readouterr().out


def test_main_requires_redis_url_and_positive_stale_after(monkeypatch):
    monkeypatch.delenv("NEOTASK_REDIS_URL", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["status"])
    assert exc.value.code == 2

    with pytest.raises(SystemExit) as exc:
        main(
            [
                "status",
                "--redis-url",
                "redis://127.0.0.1:6379/0",
                "--stale-after",
                "0",
            ]
        )
    assert exc.value.code == 2
