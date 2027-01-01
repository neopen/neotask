"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_web_server.py
@Description: 内嵌 Web UI 接口与服务器生命周期测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/16
"""

import json
import socket
import urllib.request

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("uvicorn")
pytest.importorskip("httpx")
from fastapi import HTTPException
from fastapi.testclient import TestClient

from neotask.web import server as web_module
from neotask.web.server import WebUIServer
from neotask.web.theme import _THEME_OPTIONS, _THEME_PALETTES


class FakeScheduler:
    def __init__(self):
        self.stats_calls = 0
        self.metrics_calls = 0
        self.list_calls = []
        self.stats_error = None
        self.list_error = None
        self.operations = []
        self.stats = {
            "queue_size": 4,
            "total": 10,
            "pending": 2,
            "running": 1,
            "waiting": 1,
            "completed": 3,
            "failed": 2,
            "cancelled": 1,
            "success_rate": 0.6,
            "node_id": "node-test",
            "active_workers": 99,
        }
        self.tasks = [
            {"task_id": f"task-{index}", "status": "success", "priority": 2,
             "data": json.dumps({"type": "needle" if index in (1, 204) else "normal"}),
             "progress": 1, "created_at": "2026-11-16T10:00:00", "duration_ms": 20}
            for index in range(205)
        ]
        self.children = {"task-0": ["task-1", "task-2"]}
        self.checkpoints = {"task-0": {"step": 2, "cursor": "abc"}}
        self.explain = None

    def get_stats(self):
        raise AssertionError("Web 层不得调用同步 get_stats")

    async def get_stats_async(self):
        self.stats_calls += 1
        if self.stats_error:
            raise self.stats_error
        return dict(self.stats)

    async def get_metrics_async(self):
        self.metrics_calls += 1
        return {"active_workers": 3, "worker_concurrency": 8, "retry_queue_size": 1,
                "storage_backend": "memory", "storage_healthy": True}

    async def list_tasks_async(self, status=None, limit=50, offset=0):
        self.list_calls.append((status, limit, offset))
        if self.list_error:
            raise self.list_error
        tasks = self.tasks if status is None else [task for task in self.tasks if task["status"] == status]
        return tasks[offset:offset + limit]

    async def get_task_async(self, task_id):
        return next((task for task in self.tasks if task["task_id"] == task_id), None)

    async def get_children_async(self, task_id):
        return list(self.children.get(task_id, []))

    async def load_checkpoint_async(self, task_id):
        return self.checkpoints.get(task_id)

    async def explain_task_async(self, task_id):
        return dict(self.explain) if self.explain else None

    async def signal_async(self, task_id, payload=None):
        self.operations.append(("signal", task_id, payload))
        task = await self.get_task_async(task_id)
        if task["status"] == "waiting":
            task["status"] = "pending"
            return True
        return False

    async def cancel_async(self, task_id):
        self.operations.append(("cancel", task_id))
        task = await self.get_task_async(task_id)
        if task["status"] in ("pending", "running", "waiting"):
            task["status"] = "cancelled"
            return True
        return False

    async def retry_async(self, task_id, delay=0):
        self.operations.append(("retry", task_id, delay))
        task = await self.get_task_async(task_id)
        if task["status"] in ("failed", "cancelled"):
            task["status"] = "pending"
            return True
        return False


@pytest.fixture
def scheduler():
    return FakeScheduler()


@pytest.fixture
def server(scheduler):
    instance = WebUIServer(scheduler)
    yield instance
    instance.stop()


@pytest.fixture
def client(server):
    with TestClient(server._create_app()) as test_client:
        yield test_client


class _RecordingRequest:
    def __init__(self, headers, chunks):
        self.headers = headers
        self._chunks = chunks
        self.body_read = False

    async def stream(self):
        for chunk in self._chunks:
            yield chunk
        self.body_read = True


@pytest.mark.parametrize(
    ("headers", "status_code"),
    [
        ({"content-type": "application/json"}, 401),
        ({"content-type": "application/json", "x-neotask-token": "wrong"}, 401),
        ({"content-type": "text/plain"}, 415),
        ({"content-type": "application/json", "origin": "https://evil.example"}, 403),
        ({"content-type": "application/json", "sec-fetch-site": "cross-site"}, 403),
    ],
)
async def test_write_validation_drains_body_before_rejection(scheduler, headers, status_code):
    server = WebUIServer(scheduler, token="secret")
    request = _RecordingRequest(headers, [b'{"payload":', b" {}}"])

    with pytest.raises(HTTPException) as exc_info:
        await server._validate_write_request(request)

    assert exc_info.value.status_code == status_code
    assert request.body_read


def test_stats_uses_async_interfaces_and_metrics_active_workers(client, scheduler):
    response = client.get("/api/stats")

    assert response.status_code == 200
    stats = response.json()
    assert stats["active_workers"] == 3
    assert stats["worker_concurrency"] == 8
    assert stats["queue_size"] == 4
    assert stats["total"] == 10
    assert stats["completed"] == 3
    assert stats["success_rate"] == 0.6
    assert stats["storage_backend"] == "memory"
    assert stats["sampled_at"]
    assert scheduler.stats_calls == 1
    assert scheduler.metrics_calls == 1


def test_stats_supports_scheduler_pool_adapter(scheduler):
    class SchedulerAdapter:
        _pool = scheduler

    adapter = SchedulerAdapter()
    adapter.get_metrics_async = scheduler.get_metrics_async
    server = WebUIServer(adapter)
    with TestClient(server._create_app()) as client:
        response = client.get("/api/stats")
    assert response.status_code == 200
    assert response.json()["active_workers"] == 3


def test_tasks_pagination_and_stats_share_snapshot(client, scheduler):
    scheduler.stats["completed"] = 205
    scheduler.stats["total"] = 205

    response = client.get("/api/tasks", params={"status": "success", "limit": 25, "offset": 50})

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 205
    assert data["limit"] == 25
    assert data["offset"] == 50
    assert [task["task_id"] for task in data["tasks"]] == [f"task-{index}" for index in range(50, 75)]
    assert data["tasks"][0]["data"] == {"type": "normal"}
    assert data["stats"]["completed"] == data["total"]
    assert data["stats"]["active_workers"] == 3
    assert scheduler.list_calls[-1] == ("success", 25, 50)


@pytest.mark.parametrize("params", [
    {"status": "unknown"},
    {"status": "SUCCESS"},
    {"status": "scheduled"},
    {"limit": "0"},
    {"limit": "201"},
    {"limit": "-1"},
    {"limit": "1.5"},
    {"limit": "abc"},
    {"offset": "-1"},
    {"offset": "1.5"},
    {"offset": "abc"},
    {"offset": "9" * 5000},
    {"search": "x" * 121},
])
def test_tasks_reject_invalid_parameters(client, scheduler, params):
    response = client.get("/api/tasks", params=params)

    assert response.status_code == 400
    assert response.json()["detail"]
    assert scheduler.list_calls == []
    assert scheduler.stats_calls == 0


def test_tasks_accept_upper_pagination_boundary(client):
    response = client.get("/api/tasks", params={"limit": 200, "offset": 0})
    assert response.status_code == 200
    assert len(response.json()["tasks"]) == 200
    assert response.json()["limit"] == 200


def test_search_scans_all_pages_and_paginates_matches(client, scheduler):
    response = client.get("/api/tasks", params={"search": "needle", "limit": 1, "offset": 1})

    assert response.status_code == 200
    data = response.json()
    assert data["total"] == 2
    assert data["tasks"][0]["task_id"] == "task-204"
    assert scheduler.list_calls == [(None, 200, 0), (None, 200, 200)]


def test_search_matches_non_ascii_data_stored_as_ascii_json(client, scheduler):
    scheduler.tasks.append({
        "task_id": "task-cn",
        "status": "success",
        "priority": 2,
        "data": json.dumps({"name": "子任务 A"}, ensure_ascii=True),
        "progress": 1,
    })

    response = client.get("/api/tasks", params={"search": "子任务"})

    assert response.status_code == 200
    data = response.json()
    assert [task["task_id"] for task in data["tasks"]] == ["task-cn"]
    assert data["tasks"][0]["data"] == {"name": "子任务 A"}


def test_tasks_service_error_is_not_an_empty_result(client, scheduler):
    scheduler.list_error = RuntimeError("storage offline")
    response = client.get("/api/tasks")

    assert response.status_code == 503
    assert "稍后重试" in response.json()["detail"]
    assert "tasks" not in response.json()


def test_tasks_internal_value_error_is_a_service_error(client, scheduler):
    scheduler.list_error = ValueError("invalid storage response")
    response = client.get("/api/tasks")
    assert response.status_code == 503


def test_stats_service_error_has_explicit_semantics(client, scheduler):
    scheduler.stats_error = RuntimeError("storage offline")
    response = client.get("/api/stats")

    assert response.status_code == 503
    assert "稍后重试" in response.json()["detail"]


def test_task_detail_returns_normalized_payload(client):
    response = client.get("/api/tasks/task-1")

    assert response.status_code == 200
    assert response.json()["data"] == {"type": "needle"}
    assert client.get("/api/tasks/missing").status_code == 404


def test_task_detail_includes_children_and_checkpoint_preview(client):
    payload = client.get("/api/tasks/task-0").json()

    assert payload["children"] == ["task-1", "task-2"]
    assert payload["checkpoint_preview"] == {
        "content": {"step": 2, "cursor": "abc"},
        "truncated": False,
    }

    other = client.get("/api/tasks/task-1").json()
    assert other["children"] == []
    assert other["checkpoint_preview"] is None


def test_task_detail_includes_explain(scheduler, client):
    scheduler.explain = {
        "schema_version": 1,
        "task_id": "task-0",
        "status": "pending",
        "priority": 2,
        "node_id": "",
        "queue": {"queued": False, "delayed": False},
        "dependency": {
            "parent_task_id": "task-parent",
            "parent_trigger": "success",
            "parent_status": "running",
            "blocked": True,
        },
        "retry": {
            "retry_count": 0,
            "max_retries": 3,
            "retry_delay": 1.0,
            "backoff": "linear",
            "max_delay": None,
            "next_delay": 1.0,
        },
        "last_error": {"code": None, "retryable": False},
        "suggestions": ["parent is still running; child will be released after parent SUCCESS"],
    }

    payload = client.get("/api/tasks/task-0").json()

    assert payload["explain"] == scheduler.explain


def test_task_detail_degrades_when_enrichment_fails(scheduler, monkeypatch):
    async def broken(*args):
        raise RuntimeError("backend unavailable")

    monkeypatch.setattr(scheduler, "get_children_async", broken)
    monkeypatch.setattr(scheduler, "load_checkpoint_async", broken)
    monkeypatch.setattr(scheduler, "explain_task_async", broken)
    server = WebUIServer(scheduler)
    with TestClient(server._create_app()) as client:
        payload = client.get("/api/tasks/task-0").json()

    assert payload["task_id"] == "task-0"
    assert payload["children"] == []
    assert payload["checkpoint_preview"] is None
    assert payload["explain"] is None


def test_tasks_accept_all_status_as_recent_list(client, scheduler):
    response = client.get("/api/tasks", params={"status": "all"})

    assert response.status_code == 200
    assert response.json()["status"] is None
    assert scheduler.list_calls[-1] == (None, 50, 0)


def test_signal_cancel_and_retry_follow_status_contract(client, scheduler):
    scheduler.tasks[1]["status"] = "waiting"
    signal = client.post("/api/tasks/task-1/signal", json={"payload": {"approved": True}})
    assert signal.status_code == 200
    assert signal.json() == {"ok": True, "action": "signal", "task_id": "task-1"}
    assert scheduler.operations[-1] == ("signal", "task-1", {"approved": True})

    scheduler.tasks[2]["status"] = "running"
    cancel = client.post("/api/tasks/task-2/cancel", json={})
    assert cancel.status_code == 200
    assert scheduler.operations[-1] == ("cancel", "task-2")
    scheduler.tasks[3]["status"] = "failed"
    retry = client.post("/api/tasks/task-3/retry", json={"delay": 2.5})
    assert retry.status_code == 200
    assert scheduler.operations[-1] == ("retry", "task-3", 2.5)


@pytest.mark.parametrize(("task_index", "status", "action"), [
    (1, "success", "signal"),
    (1, "success", "cancel"),
    (1, "running", "retry"),
])
def test_operations_reject_invalid_task_status(client, scheduler, task_index, status, action):
    scheduler.tasks[task_index]["status"] = status
    response = client.post(f"/api/tasks/task-{task_index}/{action}", json={})

    assert response.status_code == 400
    assert "不允许" in response.json()["detail"]
    assert scheduler.operations == []


@pytest.mark.parametrize(("action", "body"), [
    ("signal", {}),
    ("cancel", {}),
    ("retry", {"delay": -1}),
    ("retry", {"delay": 86401}),
    ("retry", {"delay": True}),
    ("retry", {"delay": "1"}),
])
def test_operations_validate_json_arguments(client, scheduler, action, body):
    scheduler.tasks[1]["status"] = "waiting" if action == "signal" else "failed"
    response = client.post(f"/api/tasks/task-1/{action}", json=body)

    assert response.status_code == 200 if action == "signal" else response.status_code == 400
    if action != "signal":
        assert scheduler.operations == []


def test_batch_cancel_reports_per_task_results(client, scheduler):
    scheduler.tasks[0]["status"] = "pending"
    scheduler.tasks[1]["status"] = "success"

    response = client.post(
        "/api/tasks/batch",
        json={"action": "cancel", "task_ids": ["task-0", "task-1", "missing", "task-0"]},
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["action"] == "cancel"
    assert payload["succeeded"] == 1
    assert payload["failed"] == 2
    results = {item["task_id"]: item for item in payload["results"]}
    assert results["task-0"]["ok"] is True
    assert results["task-1"]["ok"] is False
    assert "不允许" in results["task-1"]["detail"]
    assert results["missing"]["ok"] is False
    assert results["missing"]["detail"] == "任务不存在"
    assert scheduler.operations == [("cancel", "task-0")]
    assert scheduler.tasks[0]["status"] == "cancelled"


def test_batch_retry_applies_validated_delay(client, scheduler):
    scheduler.tasks[3]["status"] = "failed"

    response = client.post(
        "/api/tasks/batch",
        json={"action": "retry", "task_ids": ["task-3"], "delay": 4.5},
    )

    assert response.status_code == 200
    assert response.json()["succeeded"] == 1
    assert scheduler.operations == [("retry", "task-3", 4.5)]


@pytest.mark.parametrize("body", [
    {"action": "delete", "task_ids": ["task-0"]},
    {"action": "cancel", "task_ids": []},
    {"action": "cancel", "task_ids": ["task-0"] * 101},
    {"action": "cancel", "task_ids": [1]},
    {"action": "cancel", "task_ids": [""]},
    {"action": "retry", "task_ids": ["task-0"], "delay": -1},
    {"action": "retry", "task_ids": ["task-0"], "delay": "1"},
])
def test_batch_rejects_invalid_requests(client, scheduler, body):
    response = client.post("/api/tasks/batch", json=body)

    assert response.status_code == 400
    assert scheduler.operations == []


def test_write_endpoints_require_json_body(client, scheduler):
    response = client.post("/api/tasks/task-1/signal", data="{}")

    assert response.status_code == 415
    assert scheduler.operations == []


def test_write_endpoints_reject_cross_origin(client, scheduler):
    response = client.post(
        "/api/tasks/task-1/signal", json={}, headers={"Origin": "https://evil.example"}
    )

    assert response.status_code == 403
    assert scheduler.operations == []


def test_write_endpoints_reject_cross_site_fetch_without_origin(client, scheduler):
    response = client.post(
        "/api/tasks/task-1/signal", json={}, headers={"Sec-Fetch-Site": "cross-site"}
    )

    assert response.status_code == 403
    assert scheduler.operations == []


def test_optional_token_protects_only_write_operations(scheduler):
    server = WebUIServer(scheduler, token="secret")
    with TestClient(server._create_app()) as client:
        assert client.get("/api/tasks").status_code == 200
        assert client.post("/api/tasks/task-1/cancel", json={}).status_code == 401
        assert client.post(
            "/api/tasks/task-1/cancel", json={}, headers={"X-NeoTask-Token": "wrong"}
        ).status_code == 401
        assert client.post(
            "/api/tasks/batch",
            json={"action": "cancel", "task_ids": ["task-1"]},
        ).status_code == 401
        scheduler.tasks[1]["status"] = "running"
        response = client.post(
            "/api/tasks/task-1/cancel", json={}, headers={"X-NeoTask-Token": "secret"}
        )
        assert response.status_code == 200


class _RecordingRequest:
    def __init__(self, headers, chunks):
        self.headers = headers
        self._chunks = chunks
        self.body_read = False

    async def stream(self):
        for chunk in self._chunks:
            yield chunk
        self.body_read = True


@pytest.mark.parametrize(
    ("headers", "status_code"),
    [
        ({"content-type": "application/json"}, 401),
        ({"content-type": "application/json", "x-neotask-token": "wrong"}, 401),
        ({"content-type": "text/plain"}, 415),
        ({"content-type": "application/json", "origin": "https://evil.example"}, 403),
        ({"content-type": "application/json", "sec-fetch-site": "cross-site"}, 403),
    ],
)
async def test_write_validation_drains_body_before_rejection(scheduler, headers, status_code):
    server = WebUIServer(scheduler, token="secret")
    request = _RecordingRequest(headers, [b'{"payload":', b" {}}"])

    with pytest.raises(HTTPException) as exc_info:
        await server._validate_write_request(request)

    assert exc_info.value.status_code == status_code
    assert request.body_read


def test_operation_failure_is_structured_and_audited(client, scheduler, monkeypatch):
    scheduler.tasks[1]["status"] = "waiting"

    async def signal_returns_false(*args):
        return False

    monkeypatch.setattr(scheduler, "signal_async", signal_returns_false)
    audits = []
    monkeypatch.setattr(web_module, "warning", lambda message: audits.append(message))

    response = client.post("/api/tasks/task-1/signal", json={"payload": "private"})

    assert response.status_code == 409
    assert response.json()["detail"]
    assert len(audits) == 1
    assert '"action": "signal"' in audits[0]
    assert "private" not in audits[0]


def test_webui_metrics_endpoint_is_opt_in(scheduler):
    default_server = WebUIServer(scheduler)
    with TestClient(default_server._create_app()) as client:
        assert client.get("/metrics").status_code == 404

    enabled = WebUIServer(scheduler, enable_metrics=True, metrics_path="/prom")
    with TestClient(enabled._create_app()) as client:
        response = client.get("/prom")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")
        assert "neotask_worker_concurrency" in response.text
        assert "neotask_queue_depth{" in response.text
        assert client.get("/metrics").status_code == 404


def test_webui_rejects_invalid_metrics_path(scheduler):
    with pytest.raises(ValueError, match="metrics_path"):
        WebUIServer(scheduler, metrics_path="metrics")


def test_dashboard_has_no_delete_operation(client):
    schema = client.get("/openapi.json").json()
    assert not any("delete" in path for path in schema["paths"])
    assert client.post("/api/tasks/task-1/delete", json={}).status_code == 404


def test_dashboard_exposes_observability_and_operation_controls(client):
    response = client.get("/")

    assert response.status_code == 200
    html = response.text
    for control in ("themeSelect", "pollToggle", "interval", "refreshButton", "searchInput",
                    "pageSize", "prevPage", "nextPage", "exportButton", "errorBanner",
                    "tokenControl", "tokenInput", "tokenSave", "dialogActions", "toast",
                    "selectAll", "selectedCount", "batchCancel", "batchRetry"):
        assert f'id="{control}"' in html
    assert "if (!response.ok)" in html
    assert "此页面不会创建、修改或取消任务" not in html
    assert "写操作仅限信号 / 取消 / 重试" in html
    assert "X-NeoTask-Token" in html
    assert 'const webuiConfig = {"token_required": false};' in html
    schema = client.get("/openapi.json").json()
    post_routes = {
        path for path, operations in schema["paths"].items() if "post" in operations
    }
    assert {"/api/tasks/{task_id}/signal", "/api/tasks/{task_id}/cancel",
            "/api/tasks/{task_id}/retry", "/api/tasks/batch"} <= post_routes


def test_dashboard_announces_token_requirement_without_leaking_it(scheduler):
    server = WebUIServer(scheduler, token="secret")
    with TestClient(server._create_app()) as client:
        html = client.get("/").text

    assert 'const webuiConfig = {"token_required": true};' in html
    assert "secret" not in html


def test_dashboard_theme_selector_is_accessible_and_persistent(client):
    response = client.get("/")

    html = response.text
    assert response.status_code == 200
    assert '<label for="themeSelect">主题</label>' in html
    assert 'id="themeSelect"' in html
    for theme, label in _THEME_OPTIONS:
        assert f'<option value="{theme}">{label}</option>' in html
    assert "themeToggle" not in html
    assert "themeNames.includes(savedTheme)" in html
    assert "window.matchMedia('(prefers-color-scheme: dark)')" in html
    assert "applyTheme(document.documentElement.dataset.theme, false)" in html
    assert "document.documentElement.dataset.theme = theme" in html
    assert "$('themeSelect').addEventListener('change',event => applyTheme(event.target.value, true))" in html
    assert "localStorage.setItem('neotask-theme', theme)" in html
    assert "scrollbar-width: thin" in html
    assert "::-webkit-scrollbar-thumb" in html


@pytest.mark.parametrize("theme", [name for name, _ in _THEME_OPTIONS])
def test_dashboard_renders_each_theme_palette(client, theme):
    html = client.get("/").text
    selector = ':root, [data-theme="light"]' if theme == "light" else f'[data-theme="{theme}"]'
    start = html.index(selector)
    block = html[start:html.index("}", start)]

    for name, value in _THEME_PALETTES[theme].items():
        assert f"--{name}: {value};" in block


def _relative_luminance(color):
    channels = [int(color[index:index + 2], 16) / 255 for index in (1, 3, 5)]
    linear = [channel / 12.92 if channel <= 0.04045
              else ((channel + 0.055) / 1.055) ** 2.4 for channel in channels]
    return sum(channel * weight for channel, weight in zip(linear, (0.2126, 0.7152, 0.0722)))


def _contrast_ratio(foreground, background):
    lighter, darker = sorted((_relative_luminance(foreground), _relative_luminance(background)), reverse=True)
    return (lighter + 0.05) / (darker + 0.05)


@pytest.mark.parametrize("theme", [name for name, _ in _THEME_OPTIONS])
def test_theme_body_text_meets_wcag_aa(theme):
    palette = _THEME_PALETTES[theme]
    pairs = [(foreground, background) for foreground in ("text", "muted", "faint")
             for background in ("bg", "surface", "soft")]
    pairs.extend((("muted", "hover"), ("on-action", "action")))

    for foreground, background in pairs:
        ratio = _contrast_ratio(palette[foreground], palette[background])
        assert ratio >= 4.5, f"{theme}: --{foreground} on --{background} is {ratio:.2f}:1"


@pytest.mark.parametrize("theme", [name for name, _ in _THEME_OPTIONS])
def test_theme_links_and_status_text_meet_wcag_aa(theme):
    palette = _THEME_PALETTES[theme]
    backgrounds = {
        "primary": ("bg", "surface", "soft", "primary-soft"),
        "cyan": ("surface", "blue-soft"),
        "green": ("surface", "green-soft"),
        "amber": ("surface", "amber-soft"),
        "red": ("surface", "red-soft"),
        "violet": ("surface", "violet-soft"),
        "blue": ("surface", "blue-soft"),
    }

    for foreground, background_names in backgrounds.items():
        for background in background_names:
            ratio = _contrast_ratio(palette[foreground], palette[background])
            assert ratio >= 4.5, f"{theme}: --{foreground} on --{background} is {ratio:.2f}:1"


@pytest.mark.parametrize("theme", [name for name, _ in _THEME_OPTIONS])
def test_theme_icons_and_control_boundaries_meet_wcag_aa(theme):
    palette = _THEME_PALETTES[theme]
    pairs = (
        ("text", "bg"), ("primary", "primary-soft"), ("cyan", "blue-soft"),
        ("green", "green-soft"), ("amber", "amber-soft"), ("red", "red-soft"),
        ("violet", "violet-soft"), ("blue", "blue-soft"),
        ("primary", "border"), ("action", "surface"),
        ("border-strong", "bg"), ("border-strong", "surface"),
        ("control-border", "surface"), ("control-border", "hover"),
    )

    for foreground, background in pairs:
        ratio = _contrast_ratio(palette[foreground], palette[background])
        assert ratio >= 3.0, f"{theme}: --{foreground} on --{background} is {ratio:.2f}:1"


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_start_waits_for_uvicorn_and_stop_reaps_thread(scheduler):
    port = _free_port()
    server = WebUIServer(scheduler, port=port)
    try:
        server.start()
        assert server._running is True
        assert server._server.started is True
        assert server._thread.is_alive()
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/stats", timeout=2) as response:
            assert json.loads(response.read().decode())["active_workers"] == 3
        thread = server._thread
    finally:
        server.stop()

    assert server._running is False
    assert server._server is None
    assert server._thread is None
    assert not thread.is_alive()


def test_start_port_conflict_raises_and_resets_state(scheduler):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        occupied.listen(1)
        server = WebUIServer(scheduler, port=occupied.getsockname()[1])
        with pytest.raises(RuntimeError, match="Web UI 启动失败"):
            server.start()

        assert server._running is False
        assert server._startup_error is None
        assert server._thread is None
        assert server._server is None
        server.stop()


def test_start_exception_resets_state(scheduler, monkeypatch):
    class BrokenServer:
        started = False
        should_exit = False

        def __init__(self, config):
            self.config = config

        def run(self):
            raise OSError("bind failed")

    monkeypatch.setattr(web_module.uvicorn, "Server", BrokenServer)
    server = WebUIServer(scheduler, port=_free_port())
    with pytest.raises(RuntimeError, match="bind failed"):
        server.start()

    assert server._running is False
    assert server._startup_error is None
    assert server._thread is None
    assert server._server is None
