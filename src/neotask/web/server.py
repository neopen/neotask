"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: server.py
@Description: 内嵌只读 Web 运营台
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 18:19
"""

import inspect
import json
import re
import secrets
import threading
import time
import webbrowser
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

import uvicorn
from fastapi import FastAPI, HTTPException, Request

from neotask.common.logger import info, warning
from neotask.web.app import create_app
from neotask.web.theme import build_theme_css

_DASHBOARD_TEMPLATE_PATH = Path(__file__).with_name("static") / "index.html"
_DEADLETTERS_TEMPLATE_PATH = (
    Path(__file__).with_name("static") / "deadletters.html"
)


@lru_cache(maxsize=1)
def _load_dashboard_html() -> str:
    """读取静态页面并注入主题变量（运行时只替换前端配置）。"""
    template = _DASHBOARD_TEMPLATE_PATH.read_text(encoding="utf-8")
    return template.replace("__THEME_CSS__", build_theme_css())


@lru_cache(maxsize=1)
def _load_deadletters_html() -> str:
    """读取死信页面并注入主题变量；页面缺失时由路由返回 404。"""
    if not _DEADLETTERS_TEMPLATE_PATH.exists():
        return ""
    template = _DEADLETTERS_TEMPLATE_PATH.read_text(encoding="utf-8")
    return template.replace("__THEME_CSS__", build_theme_css())


class WebUIServer:
    """在独立线程运行只读仪表盘。"""

    def __init__(self, scheduler: Any, host: str = "127.0.0.1",
                 port: int = 8080, auto_open: bool = False,
                 token: Optional[str] = None, enable_metrics: bool = False,
                 metrics_path: str = "/metrics"):
        if not metrics_path.startswith("/"):
            raise ValueError("metrics_path 必须以 / 开头")
        self.scheduler = scheduler
        self.host = host
        self.port = port
        self.auto_open = auto_open
        self.token = token
        self.enable_metrics = enable_metrics
        self.metrics_path = metrics_path
        self._thread: Optional[threading.Thread] = None
        self._server: Optional[uvicorn.Server] = None
        self._running = False
        self._startup_error: Optional[BaseException] = None
        self._state_lock = threading.Lock()
        self._lifecycle_lock = threading.RLock()
        self._state_changed = threading.Event()

    def start(self) -> None:
        """等待 uvicorn 完成监听后再报告启动成功。"""
        with self._lifecycle_lock:
            with self._state_lock:
                if self._running:
                    return
                self._startup_error = None
            self._state_changed.clear()
            try:
                app = self._create_app()
                thread = threading.Thread(target=self._run, args=(app,), daemon=True,
                                          name="neotask-web-ui")
                with self._state_lock:
                    self._thread = thread
                thread.start()
            except BaseException as exc:
                self._reset_state()
                raise RuntimeError(f"Web UI 启动失败: {exc}") from exc

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                with self._state_lock:
                    server = self._server
                    startup_error = self._startup_error
                if startup_error is not None:
                    thread.join()
                    self._reset_state()
                    raise RuntimeError(f"Web UI 启动失败: {startup_error}") from startup_error
                if server is not None and server.started:
                    with self._state_lock:
                        self._running = True
                    info(f"Web UI started at http://{self._display_host()}:{self.port}")
                    if self.auto_open:
                        webbrowser.open(f"http://{self._display_host()}:{self.port}")
                    return
                if not thread.is_alive():
                    thread.join()
                    self._reset_state()
                    cause = startup_error or RuntimeError("uvicorn 未进入运行状态")
                    raise RuntimeError(f"Web UI 启动失败: {cause}") from cause
                self._state_changed.clear()
                self._state_changed.wait(0.05)

            with self._state_lock:
                server = self._server
            if server is not None:
                server.should_exit = True
                server.force_exit = True
            thread.join(timeout=2)
            self._reset_state()
            raise RuntimeError("Web UI 启动超时，uvicorn 未完成监听")

    def _display_host(self) -> str:
        if self.host in ("0.0.0.0", "::"):
            return "127.0.0.1"
        return f"[{self.host}]" if ":" in self.host else self.host

    def _run(self, app: FastAPI) -> None:
        """运行 uvicorn，并记录异步启动失败。"""
        try:
            config = uvicorn.Config(app, host=self.host, port=self.port, log_level="warning",
                                    access_log=False, timeout_keep_alive=2,
                                    timeout_graceful_shutdown=3)
            server = uvicorn.Server(config)
            with self._state_lock:
                self._server = server
            self._state_changed.set()
            server.run()
            if not server.started and not server.should_exit:
                raise RuntimeError("uvicorn 退出但未完成启动")
        except BaseException as exc:
            with self._state_lock:
                self._startup_error = exc
        finally:
            with self._state_lock:
                self._running = False
                self._server = None
                self._thread = None
            self._state_changed.set()

    def _reset_state(self) -> None:
        with self._state_lock:
            self._running = False
            self._startup_error = None
            self._thread = None
            self._server = None
        self._state_changed.set()

    def _stats_provider(self):
        provider = getattr(self.scheduler, "get_stats_async", None)
        if callable(provider):
            return provider
        pool = getattr(self.scheduler, "_pool", None)
        provider = getattr(pool, "get_stats_async", None)
        if callable(provider):
            return provider
        provider = getattr(self.scheduler, "get_stats", None)
        if callable(provider) and inspect.iscoroutinefunction(provider):
            return provider
        raise RuntimeError("调度器未提供异步统计接口")

    async def _collect_stats(self) -> Dict[str, Any]:
        stats = self._stats_provider()()
        if not inspect.isawaitable(stats):
            raise RuntimeError("统计接口未返回异步结果")
        stats = dict(await stats)
        metrics_provider = getattr(self.scheduler, "get_metrics_async", None)
        metrics = {}
        if callable(metrics_provider):
            snapshot = metrics_provider()
            if not inspect.isawaitable(snapshot):
                raise RuntimeError("监控接口未返回异步结果")
            metrics = dict(await snapshot)
        for key in ("active_workers", "worker_concurrency", "retry_queue_size",
                    "oldest_pending_age_seconds", "storage_backend", "storage_healthy",
                    "unenqueued_pending"):
            stats[key] = metrics.get(key)
        stats["runtime_metrics"] = metrics

        periodic = getattr(self.scheduler, "_periodic_manager", None)
        if periodic is not None and callable(getattr(periodic, "get_stats", None)):
            periodic_stats = periodic.get_stats()
            stats["periodic"] = await periodic_stats if inspect.isawaitable(periodic_stats) else periodic_stats
        elif hasattr(self.scheduler, "_periodic_tasks"):
            stats["periodic_tasks_count"] = len(self.scheduler._periodic_tasks)
        time_wheel = getattr(self.scheduler, "_time_wheel", None)
        if time_wheel is not None and callable(getattr(time_wheel, "get_stats", None)):
            stats["time_wheel"] = time_wheel.get_stats()

        for key in ("total", "pending", "running", "waiting", "completed", "failed", "cancelled"):
            stats[key] = max(0, int(stats.get(key, 0) or 0))
        if stats.get("success_rate") is None:
            finished = stats["completed"] + stats["failed"]
            stats["success_rate"] = stats["completed"] / finished if finished else 1.0
        stats["sampled_at"] = datetime.now().astimezone().isoformat()
        return stats

    @staticmethod
    def _parse_page_value(value: str, name: str, maximum: Optional[int] = None) -> int:
        if not re.fullmatch(r"[0-9]+", value):
            raise HTTPException(status_code=400, detail=f"{name} 必须为整数")
        try:
            parsed = int(value)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"{name} 必须为有效整数") from exc
        if maximum is not None and not 1 <= parsed <= maximum:
            raise HTTPException(status_code=400, detail=f"{name} 必须在 1..{maximum} 之间")
        return parsed

    @staticmethod
    def _normalize_task(task: Dict[str, Any]) -> Dict[str, Any]:
        normalized = dict(task)
        if isinstance(normalized.get("data"), str):
            try:
                normalized["data"] = json.loads(normalized["data"])
            except ValueError:
                normalized["data"] = {}
        return normalized

    @staticmethod
    def _matches_search(task: Dict[str, Any], search: str) -> bool:
        data = task.get("data")
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except ValueError:
                pass
        values = (task.get("task_id"), data, task.get("error"),
                  task.get("failure_reason"), task.get("progress_message"))
        haystack = json.dumps(values, ensure_ascii=False, default=str).casefold()
        return search.casefold() in haystack

    async def _search_tasks(self, status: Optional[str], search: str,
                            limit: int, offset: int):
        matches: List[Dict[str, Any]] = []
        batch_offset = 0
        list_tasks = self._task_provider("list_tasks_async")
        while True:
            batch = await list_tasks(status, limit=200, offset=batch_offset)
            matches.extend(task for task in batch if self._matches_search(task, search))
            if len(batch) < 200:
                break
            batch_offset += len(batch)
        return [self._normalize_task(task) for task in matches[offset:offset + limit]], len(matches)

    def _task_provider(self, method: str):
        provider = self._optional_provider(method)
        if provider is None:
            raise RuntimeError(f"调度器未提供异步任务接口: {method}")
        return provider

    def _optional_provider(self, method: str):
        provider = getattr(self.scheduler, method, None)
        if callable(provider):
            return provider
        pool = getattr(self.scheduler, "_pool", None)
        provider = getattr(pool, method, None)
        return provider if callable(provider) else None

    async def _children_of(self, task_id: str) -> List[str]:
        """读取直接子任务；后端未提供该方法时按无子任务处理。"""
        provider = self._optional_provider("get_children_async")
        if provider is None:
            return []
        try:
            children = await provider(task_id)
        except Exception as exc:
            warning("Web UI 子任务读取失败: %s", exc)
            return []
        return [str(child) for child in children]

    async def _explain_of(self, task_id: str) -> Optional[Dict[str, Any]]:
        """读取任务解释；后端未提供或读取失败时返回 None，不影响详情其余字段。"""
        provider = self._optional_provider("explain_task_async")
        if provider is None:
            return None
        try:
            return await provider(task_id)
        except Exception as exc:
            warning("Web UI 任务解释读取失败: %s", exc)
            return None

    async def _checkpoint_preview(self, task_id: str) -> Optional[Dict[str, Any]]:
        """读取最新 checkpoint 并限制预览体积，读取失败时不影响详情其余字段。"""
        provider = self._optional_provider("load_checkpoint_async")
        if provider is None:
            return None
        try:
            state = await provider(task_id)
        except Exception as exc:
            warning("Web UI checkpoint 读取失败: %s", exc)
            return None
        if state is None:
            return None
        try:
            text = json.dumps(state, ensure_ascii=False, default=str, indent=2)
        except (TypeError, ValueError):
            text = str(state)
        if len(text) > 16384:
            return {"content": text[:16384] + "\n…（已截断）", "truncated": True}
        content: Any = state if isinstance(state, dict) else text
        return {"content": content, "truncated": False}

    async def _get_task(self, task_id: str) -> Dict[str, Any]:
        task = await self._task_provider("get_task_async")(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail="任务不存在")
        normalized = self._normalize_task(task)
        normalized["children"] = await self._children_of(task_id)
        normalized["checkpoint_preview"] = await self._checkpoint_preview(task_id)
        normalized["explain"] = await self._explain_of(task_id)
        return normalized

    @staticmethod
    def _audit(action: str, task_id: str, outcome: str, reason: str = "") -> None:
        record = {
            "at": datetime.now().astimezone().isoformat(),
            "action": action,
            "task_id": task_id,
            "outcome": outcome,
        }
        if reason:
            record["reason"] = reason
        message = f"Web UI audit: {json.dumps(record, ensure_ascii=False)}"
        (info if outcome == "success" else warning)(message)

    @staticmethod
    def _audit_target(action: str, target: str, outcome: str, reason: str = "") -> None:
        record = {
            "at": datetime.now().astimezone().isoformat(),
            "action": action,
            "target": target,
            "outcome": outcome,
        }
        if reason:
            record["reason"] = reason
        message = f"Web UI audit: {json.dumps(record, ensure_ascii=False)}"
        (info if outcome == "success" else warning)(message)

    async def _validate_write_request(self, request: Request) -> Dict[str, Any]:
        content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        fetch_site = request.headers.get("sec-fetch-site", "").lower()
        origin = request.headers.get("origin")
        origin_mismatch = False
        if origin:
            parsed = urlsplit(origin)
            origin_mismatch = (
                parsed.scheme not in ("http", "https")
                or not parsed.netloc
                or parsed.netloc.casefold() != request.headers.get("host", "").casefold()
            )
        supplied_token = request.headers.get("x-neotask-token", "")
        if content_type != "application/json":
            rejection: Optional[HTTPException] = HTTPException(
                status_code=415, detail="写接口必须使用 application/json"
            )
        elif fetch_site and fetch_site not in ("same-origin", "same-site", "none"):
            rejection = HTTPException(status_code=403, detail="已拒绝跨站写请求")
        elif origin_mismatch:
            rejection = HTTPException(status_code=403, detail="Origin 与当前站点不一致")
        elif self.token and not secrets.compare_digest(supplied_token, self.token):
            rejection = HTTPException(status_code=401, detail="token 无效或缺失")
        else:
            rejection = None

        # 先读完有界请求体再拒绝，避免未读数据随连接关闭触发 TCP RST 吞掉错误响应
        chunks = []
        body_size = 0
        async for chunk in request.stream():
            body_size += len(chunk)
            if body_size > 65536:
                if rejection is not None:
                    break
                raise HTTPException(status_code=413, detail="请求体不能超过 64 KiB")
            chunks.append(chunk)
        if rejection is not None:
            raise rejection
        body = b"".join(chunks)
        try:
            payload = json.loads(body)
        except (ValueError, UnicodeDecodeError) as exc:
            raise HTTPException(status_code=400, detail="请求体必须是有效 JSON") from exc
        if not isinstance(payload, dict):
            raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")
        return payload

    def _create_app(self) -> FastAPI:
        app = create_app(
            self,
            _load_dashboard_html(),
            bool(self.token),
            deadletters_html=_load_deadletters_html(),
        )
        if self.enable_metrics:
            from neotask.contrib.prometheus import MetricsExporter

            MetricsExporter(self.scheduler).attach(app, path=self.metrics_path)
        return app

    def stop(self) -> None:
        """请求优雅停机并等待后台线程收敛。"""
        with self._lifecycle_lock:
            with self._state_lock:
                thread = self._thread
                server = self._server
            if server is not None:
                server.should_exit = True
            if thread is not None and thread.is_alive():
                thread.join(timeout=5)
                if thread.is_alive() and server is not None:
                    server.force_exit = True
                    thread.join(timeout=5)
                if thread.is_alive():
                    warning("Web UI 线程未能在超时时间内停止")
                    raise RuntimeError("Web UI 停止超时")
            self._reset_state()
            if server is not None:
                info(f"Web UI stopped at http://{self._display_host()}:{self.port}")
