"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: diagnostics.py
@Description: v1.9 诊断信息包：稳定 schema、配置白名单与脱敏
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import platform
from datetime import datetime
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit, urlunsplit

DIAGNOSTICS_VERSION = 1

_ERROR_TEXT_LIMIT = 512


def redact_url(url: Optional[str]) -> Optional[str]:
    """把连接串收敛为 scheme://host:port/path，并隐去用户名与密码。"""
    if not url:
        return url
    try:
        parts = urlsplit(url)
    except ValueError:
        return "<redacted>"
    if not parts.scheme:
        return "<redacted>"
    host = parts.hostname or ""
    netloc = host
    if parts.port is not None:
        netloc = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def _truncate(text: Any, limit: int = _ERROR_TEXT_LIMIT) -> str:
    value = "" if text is None else str(text)
    if len(value) <= limit:
        return value
    return value[:limit] + "...[truncated]"


def summarize_task_error(task: Any) -> Dict[str, Any]:
    """失败任务摘要：只保留可诊断字段，不导出业务 data。"""
    info = getattr(task, "error_info", None)
    completed_at = getattr(task, "completed_at", None)
    return {
        "task_id": getattr(task, "task_id", ""),
        "status": getattr(getattr(task, "status", None), "value", ""),
        "error_code": (info or {}).get("code") if isinstance(info, dict) else None,
        "failure_reason": getattr(task, "failure_reason", None),
        "error": _truncate(getattr(task, "error", None)),
        "completed_at": (completed_at.isoformat() if completed_at is not None else None),
    }


def build_diagnostics(
    *,
    node_id: str,
    config: Dict[str, Any],
    metrics: Optional[Dict[str, Any]] = None,
    health: Optional[Dict[str, Any]] = None,
    recent_errors: Optional[List[Dict[str, Any]]] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """组装诊断信息包；调用方负责传入已脱敏的配置。"""
    from neotask import __version__

    payload: Dict[str, Any] = {
        "diagnostics_version": DIAGNOSTICS_VERSION,
        "generated_at": datetime.now().astimezone().isoformat(),
        "version": __version__,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "node_id": node_id,
        "config": config,
        "metrics": metrics,
        "health": health,
        "recent_errors": recent_errors or [],
    }
    if extra:
        payload.update(extra)
    return payload
