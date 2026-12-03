"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: tasks_router.py
@Description: 操作台任务查询与 signal / cancel / retry 路由
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/3
"""

import asyncio
import math
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Request

from neotask.common.logger import error

#: 前端状态名 → 统计快照字段名
_STATUS_FIELDS = {
    "pending": "pending",
    "running": "running",
    "waiting": "waiting",
    "success": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
}

#: 各写操作允许的任务状态
_OPERATION_STATUSES = {
    "signal": {"waiting"},
    "cancel": {"pending", "running", "waiting"},
    "retry": {"failed", "cancelled"},
}


def build_router(ops: Any) -> APIRouter:
    """基于运行态适配器构建任务路由。"""
    router = APIRouter()

    @router.get("/api/tasks")
    async def list_tasks(status: Optional[str] = None, limit: str = "50", offset: str = "0",
                         search: Optional[str] = None):
        if status == "all":
            status = None
        if status is not None and status not in _STATUS_FIELDS:
            raise HTTPException(
                status_code=400,
                detail="无效的 status，仅支持 all/pending/running/waiting/success/failed/cancelled",
            )
        page_limit = ops._parse_page_value(limit, "limit", 200)
        page_offset = ops._parse_page_value(offset, "offset")
        query = (search or "").strip()
        if len(query) > 120:
            raise HTTPException(status_code=400, detail="search 不能超过 120 个字符")
        try:
            stats, page = await asyncio.gather(
                ops._collect_stats(),
                ops._search_tasks(status, query, page_limit, page_offset)
                if query else ops._task_provider("list_tasks_async")(
                    status, limit=page_limit, offset=page_offset
                ),
            )
        except Exception as exc:
            error("Web UI 任务读取失败: %s", exc)
            raise HTTPException(status_code=503, detail="任务服务暂时不可用，请稍后重试") from exc
        if query:
            tasks, total = page
        else:
            tasks = [ops._normalize_task(task) for task in page]
            total = stats["total"] if status is None else stats[_STATUS_FIELDS[status]]
        return {"tasks": tasks, "total": total, "limit": page_limit, "offset": page_offset,
                "status": status, "search": query, "stats": stats}

    @router.get("/api/tasks/{task_id}")
    async def get_task(task_id: str):
        try:
            return await ops._get_task(task_id)
        except HTTPException:
            raise
        except Exception as exc:
            error("Web UI 任务详情读取失败: %s", exc)
            raise HTTPException(status_code=503, detail="任务服务暂时不可用，请稍后重试") from exc

    async def operate(request: Request, task_id: str, action: str):
        try:
            payload = await ops._validate_write_request(request)
            task = await ops._get_task(task_id)
            status = str(task.get("status", ""))
            if status not in _OPERATION_STATUSES[action]:
                reason = f"status={status} 不允许执行 {action}"
                ops._audit(action, task_id, "rejected", reason)
                raise HTTPException(status_code=400, detail=reason)
            if action == "signal":
                argument = payload.get("payload")
            elif action == "retry":
                argument = payload.get("delay", 0)
                if (
                    isinstance(argument, bool)
                    or not isinstance(argument, (int, float))
                    or not math.isfinite(argument)
                    or not 0 <= argument <= 86400
                ):
                    ops._audit(action, task_id, "rejected", "invalid delay")
                    raise HTTPException(status_code=400, detail="delay 必须在 0..86400 秒之间")
            else:
                argument = None
            provider = ops._task_provider(f"{action}_async")
            changed = provider(task_id, argument) if argument is not None else provider(task_id)
            changed = await changed
            if not changed:
                reason = "任务状态已变化或操作未生效"
                ops._audit(action, task_id, "rejected", reason)
                raise HTTPException(status_code=409, detail=reason)
            ops._audit(action, task_id, "success")
            return {"ok": True, "action": action, "task_id": task_id}
        except HTTPException:
            raise
        except Exception as exc:
            ops._audit(action, task_id, "failed", type(exc).__name__)
            error("Web UI 任务操作失败: action=%s, error=%s", action, exc)
            raise HTTPException(status_code=503, detail="任务操作暂时不可用，请稍后重试") from exc

    @router.post("/api/tasks/{task_id}/signal")
    async def signal_task(request: Request, task_id: str):
        return await operate(request, task_id, "signal")

    @router.post("/api/tasks/{task_id}/cancel")
    async def cancel_task(request: Request, task_id: str):
        return await operate(request, task_id, "cancel")

    @router.post("/api/tasks/{task_id}/retry")
    async def retry_task(request: Request, task_id: str):
        return await operate(request, task_id, "retry")

    return router
