"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_web_events_router.py
@Description: 操作台持久化事件只读路由测试（查询、单条读取、SSE、错误语义）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import json

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("uvicorn")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient

from neotask.common.constants import EventType
from neotask.common.exceptions import (
    EventCursorExpiredError,
    UnsupportedFeatureError,
)
from neotask.models.event import EventRecord
from neotask.web.server import WebUIServer


def make_record(sequence=1, event_type=EventType.CREATED, task_id="t1", data=None):
    return EventRecord(
        event_id=f"evt_{sequence}",
        sequence=sequence,
        event_type=event_type,
        task_id=task_id,
        timestamp=1_700_000_000.0,
        node_id="node-1",
        data=data if data is not None else {"n": sequence},
    )


class FakeEventScheduler:
    """只提供事件查询接口的运行态适配器。"""

    def __init__(self, records=None, error=None):
        self.records = records if records is not None else [make_record()]
        self.error = error
        self.calls = []

    def _guard(self):
        if self.error is not None:
            raise self.error

    async def list_events_async(self, after_sequence=0, limit=100, event_types=None):
        self.calls.append(("list", after_sequence, limit, event_types))
        self._guard()
        return [r for r in self.records if r.sequence > after_sequence][:limit]

    async def list_task_events_async(self, task_id, after_sequence=0, limit=100,
                                     event_types=None):
        self.calls.append(("task", task_id, after_sequence, limit, event_types))
        self._guard()
        return [
            r for r in self.records
            if r.task_id == task_id and r.sequence > after_sequence
        ][:limit]

    async def get_event_async(self, event_id):
        self.calls.append(("get", event_id))
        self._guard()
        return next((r for r in self.records if r.event_id == event_id), None)

    async def latest_event_sequence_async(self):
        self._guard()
        return max((r.sequence for r in self.records), default=0)


class EmptyScheduler:
    """未接入事件存储的运行态适配器。"""


def build_client(scheduler):
    server = WebUIServer(scheduler)
    return TestClient(server._create_app())


def test_list_events_returns_records_and_latest_sequence():
    scheduler = FakeEventScheduler([
        make_record(1),
        make_record(2, EventType.STARTED),
    ])
    with build_client(scheduler) as client:
        response = client.get("/api/events", params={"after_sequence": 0, "limit": 10})

    assert response.status_code == 200
    payload = response.json()
    assert [event["event_id"] for event in payload["events"]] == ["evt_1", "evt_2"]
    assert payload["count"] == 2
    assert payload["latest_sequence"] == 2
    assert payload["events"][0]["event_class"] == "lifecycle"
    assert scheduler.calls[0] == ("list", 0, 10, None)


def test_list_events_passes_type_filter_and_cursor():
    scheduler = FakeEventScheduler([make_record(1), make_record(2, EventType.STARTED)])
    with build_client(scheduler) as client:
        response = client.get(
            "/api/events",
            params={"after_sequence": 1, "event_types": "task.started, task.created"},
        )

    assert response.status_code == 200
    assert [event["event_id"] for event in response.json()["events"]] == ["evt_2"]
    assert scheduler.calls[0] == ("list", 1, 100, ["task.started", "task.created"])


def test_list_task_events_scopes_to_task():
    scheduler = FakeEventScheduler([
        make_record(1, task_id="t1"),
        make_record(2, task_id="t2"),
    ])
    with build_client(scheduler) as client:
        response = client.get("/api/tasks/t2/events")

    assert response.status_code == 200
    payload = response.json()
    assert payload["task_id"] == "t2"
    assert [event["event_id"] for event in payload["events"]] == ["evt_2"]
    assert scheduler.calls[0] == ("task", "t2", 0, 100, None)


def test_get_event_returns_record_or_404():
    scheduler = FakeEventScheduler([make_record(1)])
    with build_client(scheduler) as client:
        found = client.get("/api/events/evt_1")
        missing = client.get("/api/events/evt_404")

    assert found.status_code == 200
    assert found.json()["event_id"] == "evt_1"
    assert missing.status_code == 404


@pytest.mark.parametrize("path", [
    "/api/events",
    "/api/events/stream",
    "/api/events/evt_1",
    "/api/tasks/t1/events",
])
def test_endpoints_report_disabled_event_store(path):
    with build_client(EmptyScheduler()) as client:
        response = client.get(path)

    assert response.status_code == 501
    assert response.json()["detail"] == "持久化事件未启用"


def test_unsupported_feature_maps_to_501():
    scheduler = FakeEventScheduler(error=UnsupportedFeatureError("durable events", "disabled"))
    with build_client(scheduler) as client:
        response = client.get("/api/events")

    assert response.status_code == 501


def test_expired_cursor_maps_to_409_without_silent_skip():
    scheduler = FakeEventScheduler(
        error=EventCursorExpiredError(0, 5, last_pruned_sequence=4, task_id="t1")
    )
    with build_client(scheduler) as client:
        response = client.get("/api/tasks/t1/events", params={"after_sequence": 0})

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail["error"] == "cursor_expired"
    assert detail["last_pruned_sequence"] == 4
    assert detail["task_id"] == "t1"


def test_unexpected_failure_maps_to_503():
    scheduler = FakeEventScheduler(error=RuntimeError("boom"))
    with build_client(scheduler) as client:
        response = client.get("/api/events")

    assert response.status_code == 503


@pytest.mark.parametrize("params", [
    {"after_sequence": -1},
    {"limit": 0},
    {"limit": 1001},
    {"event_types": ""},
    {"event_types": " , "},
])
def test_invalid_parameters_rejected(params):
    scheduler = FakeEventScheduler()
    with build_client(scheduler) as client:
        response = client.get("/api/events", params=params)

    assert response.status_code in (400, 422)
    assert scheduler.calls == []


def test_stream_delivers_events_then_stops_on_error():
    records = [make_record(1)]

    class StreamingScheduler(FakeEventScheduler):
        def __init__(self):
            super().__init__(records)
            self.calls = []

        async def list_events_async(self, after_sequence=0, limit=100, event_types=None):
            self.calls.append(after_sequence)
            if len(self.calls) == 1:
                return list(records)
            raise RuntimeError("boom")

    with build_client(StreamingScheduler()) as client:
        response = client.get("/api/events/stream", params={"interval": 0.01})

    assert response.status_code == 200
    body = response.text
    assert "event: event" in body
    assert json.loads(body.split("data: ", 1)[1].splitlines()[0])["event_id"] == "evt_1"
    assert "event: error" in body


def test_stream_reports_cursor_expiry_and_ends():
    scheduler = FakeEventScheduler(
        error=EventCursorExpiredError(0, 3, last_pruned_sequence=2)
    )
    with build_client(scheduler) as client:
        response = client.get("/api/events/stream", params={"interval": 0.01})

    assert response.status_code == 200
    assert "event: error" in response.text
    assert "cursor_expired" in response.text
