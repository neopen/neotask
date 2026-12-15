"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_web_deadletters_router.py
@Description: v1.10 操作台死信视图 API 与页面测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("uvicorn")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient

from neotask.models.event import EventDeadLetter, EventRecord
from neotask.queue.dead_letter import DeadLetterEntry, DeadLetterReason
from neotask.web.server import WebUIServer


def _event_letter(event_id, event_type, reason, consumer="worker"):
    return EventDeadLetter(
        consumer=consumer,
        event_id=event_id,
        sequence=int(event_id.rsplit("-", 1)[-1]),
        attempts=3,
        reason=reason,
        created_at=1_700_000_000.0,
        record=EventRecord(
            event_id=event_id,
            sequence=int(event_id.rsplit("-", 1)[-1]),
            event_type=event_type,
            task_id=f"task-{event_id}",
            timestamp=1_700_000_000.0,
            data={"event": event_id},
        ),
    )


def _task_letter(task_id, reason=DeadLetterReason.MAX_RETRIES):
    return DeadLetterEntry(
        task_id=task_id,
        original_task={
            "task_id": task_id,
            "status": "failed",
            "priority": 2,
            "task_type": "qa",
        },
        reason=reason,
        failure_count=4,
        last_error="boom",
        created_at=1_700_000_000.0,
    )


class FakeDeadLetterScheduler:
    def __init__(self):
        self.events = [
            _event_letter("evt-1", "task.created", "network timeout"),
            _event_letter("evt-2", "task.failed", "max retries"),
        ]
        self.tasks = [_task_letter("task-a"), _task_letter("task-b")]
        self.replay_calls = []
        self.purge_calls = []

    async def list_dead_letters_async(self, consumer=None, limit=100, offset=0):
        items = self.events
        if consumer:
            items = [item for item in items if item.consumer == consumer]
        return items[offset : offset + limit]

    async def count_dead_letters_async(self, consumer=None):
        items = self.events
        if consumer:
            items = [item for item in items if item.consumer == consumer]
        return len(items)

    async def replay_dead_letter_async(self, event_id, consumer=None):
        self.replay_calls.append((event_id, consumer))
        return event_id == "evt-1"

    async def purge_dead_letters_async(self, consumer=None):
        self.purge_calls.append(consumer)
        before = len(self.events)
        self.events = [item for item in self.events if consumer and item.consumer != consumer]
        return before - len(self.events)

    async def list_task_dead_letters_async(self, limit=100, offset=0, reason=None):
        items = self.tasks
        if reason:
            items = [item for item in items if item.reason.value == reason]
        return [
            {
                "task_id": item.task_id,
                "reason": item.reason.value,
                "failure_count": item.failure_count,
                "last_error": item.last_error,
                "created_at": item.created_at,
                "status": item.original_task.get("status"),
                "priority": item.original_task.get("priority"),
                "task_type": item.original_task.get("task_type"),
            }
            for item in items[offset : offset + limit]
        ]

    async def count_task_dead_letters_async(self, reason=None):
        items = self.tasks
        if reason:
            items = [item for item in items if item.reason.value == reason]
        return len(items)

    async def task_dead_letter_stats_async(self):
        return {
            "total": len(self.tasks),
            "by_reason": {"max_retries": len(self.tasks)},
            "scanned": len(self.tasks),
            "truncated": False,
        }


class EmptyScheduler:
    pass


def _client(scheduler):
    return TestClient(WebUIServer(scheduler)._create_app())


def test_event_dead_letters_list_filter_and_stats():
    scheduler = FakeDeadLetterScheduler()
    with _client(scheduler) as client:
        response = client.get("/api/deadletters", params={"kind": "event"})
        assert response.status_code == 200
        payload = response.json()
        assert payload["total"] == 2
        assert [item["event_id"] for item in payload["entries"]] == ["evt-1", "evt-2"]

        filtered = client.get(
            "/api/deadletters",
            params={"kind": "event", "event_type": "task.failed", "reason": "retries"},
        )
        assert filtered.status_code == 200
        filtered_payload = filtered.json()
        assert filtered_payload["total"] == 1
        assert filtered_payload["entries"][0]["event_id"] == "evt-2"

        stats = client.get("/api/deadletters/stats", params={"kind": "event"})
        assert stats.status_code == 200
        stats_payload = stats.json()
        assert stats_payload["total"] == 2
        assert stats_payload["by_reason"]["network timeout"] == 1
        assert stats_payload["by_event_type"]["task.failed"] == 1


def test_event_replay_batch_and_purge_confirmation():
    scheduler = FakeDeadLetterScheduler()
    with _client(scheduler) as client:
        replay = client.post(
            "/api/deadletters/replay",
            json={"kind": "event", "event_ids": ["evt-1", "evt-2"], "consumer": "worker"},
        )
        assert replay.status_code == 200
        assert replay.json()["succeeded"] == 1
        assert replay.json()["failed"] == 1
        assert scheduler.replay_calls == [("evt-1", "worker"), ("evt-2", "worker")]

        rejected = client.post(
            "/api/deadletters/purge",
            json={"kind": "event", "consumer": "worker"},
        )
        assert rejected.status_code == 400

        purged = client.post(
            "/api/deadletters/purge",
            json={"kind": "event", "consumer": "worker", "confirm": True},
        )
        assert purged.status_code == 200
        assert purged.json()["removed"] == 2
        assert scheduler.purge_calls == ["worker"]


def test_task_dead_letters_are_read_only():
    scheduler = FakeDeadLetterScheduler()
    with _client(scheduler) as client:
        listed = client.get("/api/deadletters", params={"kind": "task"})
        assert listed.status_code == 200
        assert listed.json()["total"] == 2
        assert listed.json()["entries"][0]["task_id"] == "task-a"

        stats = client.get("/api/deadletters/stats", params={"kind": "task"})
        assert stats.status_code == 200
        assert stats.json()["by_reason"]["max_retries"] == 2

        replay = client.post(
            "/api/deadletters/replay",
            json={"kind": "task", "event_ids": ["evt-1"]},
        )
        assert replay.status_code == 400

        purge = client.post(
            "/api/deadletters/purge",
            json={"kind": "task", "confirm": True},
        )
        assert purge.status_code == 400


def test_dead_letter_page_and_disabled_store():
    with _client(FakeDeadLetterScheduler()) as client:
        page = client.get("/deadletters")
        assert page.status_code == 200
        assert "NeoTask 死信" in page.text
        assert "__WEBUI_CONFIG__" not in page.text
        assert "--bg:" in page.text

    with _client(EmptyScheduler()) as client:
        assert client.get("/api/deadletters").status_code == 501
        assert client.get("/api/deadletters", params={"kind": "task"}).status_code == 501
