"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_prometheus_exporter.py
@Description: Prometheus 导出器单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/30
"""

import pytest

from neotask.contrib.prometheus import MetricsExporter

METRIC_NAMES = (
    "neotask_pending",
    "neotask_running",
    "neotask_waiting",
    "neotask_completed",
    "neotask_failed",
    "neotask_cancelled",
    "neotask_queue_size",
    "neotask_queue_depth",
    "neotask_active_workers",
    "neotask_worker_concurrency",
    "neotask_retry_queue_size",
    "neotask_success_rate",
    "neotask_oldest_pending_age_seconds",
    "neotask_storage_healthy",
    "neotask_unenqueued_pending",
    "neotask_group_running",
    "neotask_group_deferrals_total",
)


class FakeProvider:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.sync_calls = 0
        self.async_calls = 0

    def get_metrics(self):
        self.sync_calls += 1
        return dict(self.snapshot)

    async def get_metrics_async(self):
        self.async_calls += 1
        return dict(self.snapshot)

    def get_stats(self):
        raise AssertionError("MetricsExporter must only use lightweight metrics snapshots")


class AsyncOnlyProvider:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.async_calls = 0

    async def get_metrics_async(self):
        self.async_calls += 1
        return dict(self.snapshot)


@pytest.fixture
def snapshot():
    return {
        "pending": 3,
        "running": 2,
        "waiting": 1,
        "completed": 10,
        "failed": 2,
        "cancelled": 1,
        "queue_depth_by_priority": {0: 2, 1: 0, 2: 3, 3: 0},
        "active_workers": 2,
        "worker_concurrency": 4,
        "retry_queue_size": 2,
        "success_rate": 10 / 12,
        "oldest_pending_age_seconds": 12.5,
        "storage_healthy": True,
        "node_id": "node-1",
        "storage_backend": "memory",
        "unenqueued_pending": 7,
        "group_running": {"llm": 2},
        "group_deferrals": {"llm": 3},
    }


def sample_value(output, name):
    prefix = name + "{"
    line = next(line for line in output.splitlines() if line.startswith(prefix))
    return line[len(prefix) :].rsplit("}", 1)[1].strip()


def test_render_exports_all_metrics_with_help_type_and_labels(snapshot):
    provider = FakeProvider(snapshot)
    output = MetricsExporter(provider).render()

    assert output.endswith("\n")
    assert output.count("# HELP ") == len(METRIC_NAMES)
    assert output.count("# TYPE ") == len(METRIC_NAMES)
    for name in METRIC_NAMES:
        expected_type = "counter" if name == "neotask_group_deferrals_total" else "gauge"
        assert f"# HELP {name} " in output
        assert f"# TYPE {name} {expected_type}\n" in output
        assert f"{name}{{" in output

    expected = {
        "neotask_pending": "3",
        "neotask_running": "2",
        "neotask_waiting": "1",
        "neotask_completed": "10",
        "neotask_failed": "2",
        "neotask_cancelled": "1",
        "neotask_queue_size": "5",
        "neotask_queue_depth": "2",
        "neotask_active_workers": "2",
        "neotask_worker_concurrency": "4",
        "neotask_retry_queue_size": "2",
        "neotask_success_rate": repr(10 / 12),
        "neotask_oldest_pending_age_seconds": "12.5",
        "neotask_storage_healthy": "1",
        "neotask_unenqueued_pending": "7",
        "neotask_group_running": "2",
        "neotask_group_deferrals_total": "3",
    }
    for name, value in expected.items():
        assert sample_value(output, name) == value
    assert '{node_id="node-1",storage_backend="memory"}' in output
    assert provider.sync_calls == 1
    assert provider.async_calls == 0


@pytest.mark.asyncio
async def test_render_async_uses_async_snapshot(snapshot):
    provider = FakeProvider(snapshot)
    output = await MetricsExporter(provider).render_async()

    assert sample_value(output, "neotask_queue_size") == "5"
    assert sample_value(output, "neotask_completed") == "10"
    assert provider.async_calls == 1
    assert provider.sync_calls == 0


def test_fastapi_attach_returns_raw_text_and_prometheus_content_type(snapshot):
    pytest.importorskip("fastapi")
    pytest.importorskip("httpx")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    provider = AsyncOnlyProvider(snapshot)
    exporter = MetricsExporter(provider)
    app = FastAPI()
    exporter.attach(app, path="/custom/metrics")

    with TestClient(app) as client:
        response = client.get("/custom/metrics")
        assert response.status_code == 200
        assert response.headers["content-type"] == ("text/plain; version=0.0.4; charset=utf-8")
        assert response.text.startswith("# HELP neotask_pending ")
        assert sample_value(response.text, "neotask_pending") == "3"
        assert client.get("/metrics").status_code == 404
        assert client.post("/custom/metrics").status_code == 405

    assert provider.async_calls == 1


def test_missing_and_none_values_are_exported_safely():
    provider = FakeProvider(
        {
            "completed": 3,
            "failed": 1,
            "oldest_pending_age_seconds": None,
            "storage_healthy": None,
        }
    )
    output = MetricsExporter(provider).render()

    assert sample_value(output, "neotask_pending") == "NaN"
    assert sample_value(output, "neotask_running") == "NaN"
    assert sample_value(output, "neotask_cancelled") == "NaN"
    assert sample_value(output, "neotask_queue_size") == "NaN"
    assert sample_value(output, "neotask_active_workers") == "NaN"
    assert sample_value(output, "neotask_oldest_pending_age_seconds") == "NaN"
    assert sample_value(output, "neotask_storage_healthy") == "NaN"
    assert sample_value(output, "neotask_unenqueued_pending") == "0"
    assert sample_value(output, "neotask_success_rate") == "0.75"
    assert '{node_id="",storage_backend=""}' in output


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "NaN"),
        (float("nan"), "NaN"),
        (float("inf"), "+Inf"),
        (float("-inf"), "-Inf"),
        (True, "1"),
        (False, "0"),
        (0, "0"),
        (1.25, "1.25"),
    ],
)
def test_numeric_literals_are_prometheus_compatible(value, expected):
    output = MetricsExporter(FakeProvider({"pending": value})).render()
    assert sample_value(output, "neotask_pending") == expected


def test_label_values_escape_backslash_quote_and_newline():
    provider = FakeProvider(
        {
            "pending": 2,
            "node_id": 'node"\\\nnext',
            "storage_backend": 'mem"\\\nory',
        }
    )
    output = MetricsExporter(provider).render()

    expected_labels = 'node_id="node\\"\\\\\\nnext",storage_backend="mem\\"\\\\\\nory"'
    assert f"neotask_pending{{{expected_labels}}} 2" in output
    # 每个指标一对 HELP/TYPE；14 个标量样本 + 4 个用户优先级 + 1 个系统档样本
    assert len(output.splitlines()) == len(METRIC_NAMES) * 2 + 14 + 5


def test_event_store_metrics_are_exported():
    snapshot = {
        "event_store": {
            "enabled": True,
            "latest_sequence": 42,
            "dead_letter_count": 2,
            "pruned_total": 3,
            "consumer_lag": {"worker-a": 5, "worker-b": 0},
            "delivery": {"delivered": 10, "retried": 1, "dead_lettered": 2},
        }
    }
    output = MetricsExporter(FakeProvider(snapshot)).render()

    assert "neotask_event_latest_sequence{node_id=\"\",storage_backend=\"\"} 42" in output
    assert "neotask_event_dead_letters{node_id=\"\",storage_backend=\"\"} 2" in output
    assert 'neotask_event_consumer_lag{node_id="",storage_backend="",consumer="worker-a"} 5' in output
    assert 'neotask_event_consumer_lag{node_id="",storage_backend="",consumer="worker-b"} 0' in output
    assert "neotask_event_pruned_total{node_id=\"\",storage_backend=\"\"} 3" in output
    assert 'neotask_event_delivery_total{node_id="",storage_backend="",result="delivered"} 10' in output
    assert output.count("# TYPE neotask_event_consumer_lag gauge") == 1


def test_event_store_disabled_emits_no_event_metrics():
    output = MetricsExporter(
        FakeProvider({"event_store": {"enabled": False}})
    ).render()

    assert "neotask_event_latest_sequence" not in output
    assert "neotask_event_delivery_total" not in output


def test_queue_depth_is_exported_per_priority(snapshot):
    output = MetricsExporter(FakeProvider(snapshot)).render()

    assert "priority=\"0\"} 2" in output
    assert "priority=\"1\"} 0" in output
    assert "priority=\"2\"} 3" in output
    assert "priority=\"3\"} 0" in output


def test_group_metrics_are_exported_per_group():
    output = MetricsExporter(
        FakeProvider(
            {
                "group_running": {"llm": 2, "crawl": 1},
                "group_deferrals": {"llm": 4},
            }
        )
    ).render()

    assert 'group="llm"} 2' in output
    assert 'group="crawl"} 1' in output
    assert 'neotask_group_deferrals_total{node_id="",storage_backend="",group="llm"} 4' in output
    assert "# TYPE neotask_group_deferrals_total counter" in output


def test_queue_depth_accepts_string_keys_and_missing_values():
    with_string_keys = MetricsExporter(
        FakeProvider({"pending": 1, "queue_depth_by_priority": {"0": 4, "2": 1}})
    ).render()
    assert "priority=\"0\"} 4" in with_string_keys
    assert "priority=\"1\"} 0" in with_string_keys
    assert "priority=\"2\"} 1" in with_string_keys

    without_depth = MetricsExporter(FakeProvider({"pending": 1})).render()
    for priority in range(4):
        assert f"priority=\"{priority}\"}} NaN" in without_depth


def test_explicit_queue_size_takes_precedence_over_priority_depth(snapshot):
    snapshot["queue_size"] = 9
    output = MetricsExporter(FakeProvider(snapshot)).render()
    assert sample_value(output, "neotask_queue_size") == "9"


def test_explicit_none_success_rate_is_not_replaced(snapshot):
    snapshot["success_rate"] = None
    output = MetricsExporter(FakeProvider(snapshot)).render()
    assert sample_value(output, "neotask_success_rate") == "NaN"


@pytest.mark.asyncio
async def test_invalid_provider_and_missing_render_methods():
    with pytest.raises(TypeError, match="get_metrics"):
        MetricsExporter(object())

    async_provider = AsyncOnlyProvider({})
    with pytest.raises(TypeError, match="get_metrics"):
        MetricsExporter(async_provider).render()

    class SyncOnlyProvider:
        def get_metrics(self):
            return {}

    with pytest.raises(TypeError, match="get_metrics_async"):
        await MetricsExporter(SyncOnlyProvider()).render_async()
