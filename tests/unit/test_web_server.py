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
from fastapi.testclient import TestClient

from neotask.web import server as web_module
from neotask.web.server import _THEME_OPTIONS, _THEME_PALETTES, WebUIServer


class FakeScheduler:
    def __init__(self):
        self.stats_calls = 0
        self.metrics_calls = 0
        self.list_calls = []
        self.stats_error = None
        self.list_error = None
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


def test_dashboard_exposes_readonly_controls_and_checked_fetch(client):
    response = client.get("/")

    assert response.status_code == 200
    html = response.text
    for control in ("themeSelect", "pollToggle", "interval", "refreshButton", "searchInput",
                    "pageSize", "prevPage", "nextPage", "exportButton", "errorBanner"):
        assert f'id="{control}"' in html
    assert "if (!response.ok)" in html
    assert "此页面不会创建、修改或取消任务" in html
    assert all("POST" not in getattr(route, "methods", set()) for route in client.app.routes)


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
