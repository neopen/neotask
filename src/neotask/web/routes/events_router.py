"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: events_router.py
@Description: 操作台持久化事件只读路由（全局/单任务查询、单条读取、SSE 订阅）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import asyncio
import json
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from neotask.common.exceptions import (
    EventCursorExpiredError,
    UnsupportedFeatureError,
)
from neotask.common.logger import error

#: 单次查询与单批 SSE 推送的事件条数上限
_MAX_LIMIT = 1000
#: SSE 轮询间隔上限（秒），避免空转时把存储打满
_MAX_STREAM_INTERVAL = 10.0


def _parse_event_types(value: Optional[str]) -> Optional[List[str]]:
    """解析逗号分隔的事件类型过滤；缺省不过滤，空白串按参数错误处理。"""
    if value is None:
        return None
    types = [item.strip() for item in value.split(",") if item.strip()]
    if not types:
        raise HTTPException(status_code=400, detail="event_types 不能为空")
    return types


def _resolve(ops: Any, method: str):
    """取运行态适配器上的异步事件接口；未提供时视为事件存储未启用。"""
    provider = getattr(ops, "_optional_provider", None)
    resolved = provider(method) if callable(provider) else None
    if resolved is None:
        raise HTTPException(status_code=501, detail="持久化事件未启用")
    return resolved


def _http_error(exc: Exception) -> HTTPException:
    """把事件存储异常映射为 HTTP 语义；游标过期不静默跳过。"""
    if isinstance(exc, UnsupportedFeatureError):
        return HTTPException(status_code=501, detail="持久化事件未启用")
    if isinstance(exc, EventCursorExpiredError):
        return HTTPException(
            status_code=409,
            detail={
                "error": "cursor_expired",
                "cursor": exc.cursor,
                "oldest_sequence": exc.oldest_sequence,
                "last_pruned_sequence": exc.last_pruned_sequence,
                "task_id": exc.task_id,
            },
        )
    error("Web UI 事件读取失败: %s", exc)
    return HTTPException(status_code=503, detail="事件服务暂时不可用，请稍后重试")


def _serialize(records: List[Any]) -> List[Dict[str, Any]]:
    return [record.to_dict() for record in records]


def _sse(event: str, payload: Any) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, default=str)}\n\n"


def build_router(ops: Any) -> APIRouter:
    """基于运行态适配器构建只读事件路由。"""
    router = APIRouter()

    @router.get("/api/events")
    async def list_events(
            after_sequence: int = Query(0, ge=0),
            limit: int = Query(100, ge=1, le=_MAX_LIMIT),
            event_types: Optional[str] = None,
    ):
        types = _parse_event_types(event_types)
        list_provider = _resolve(ops, "list_events_async")
        latest_provider = _resolve(ops, "latest_event_sequence_async")
        try:
            records = await list_provider(after_sequence, limit, types)
            latest = await latest_provider()
        except HTTPException:
            raise
        except Exception as exc:
            raise _http_error(exc) from exc
        return {
            "events": _serialize(records),
            "count": len(records),
            "latest_sequence": latest,
        }

    @router.get("/api/events/stream")
    async def stream_events(
            request: Request,
            after_sequence: int = Query(0, ge=0),
            limit: int = Query(100, ge=1, le=_MAX_LIMIT),
            interval: float = Query(1.0, gt=0, le=_MAX_STREAM_INTERVAL),
            event_types: Optional[str] = None,
    ):
        types = _parse_event_types(event_types)
        list_provider = _resolve(ops, "list_events_async")

        async def generate():
            cursor = after_sequence
            while not await request.is_disconnected():
                try:
                    records = await list_provider(cursor, limit, types)
                except EventCursorExpiredError as exc:
                    yield _sse("error", {
                        "error": "cursor_expired",
                        "cursor": exc.cursor,
                        "oldest_sequence": exc.oldest_sequence,
                        "last_pruned_sequence": exc.last_pruned_sequence,
                    })
                    return
                except Exception as exc:
                    error("Web UI 事件流读取失败: %s", exc)
                    yield _sse("error", {"error": "unavailable"})
                    return
                for record in records:
                    cursor = max(cursor, record.sequence)
                    yield _sse("event", record.to_dict())
                if len(records) < limit:
                    await asyncio.sleep(interval)

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @router.get("/api/events/{event_id}")
    async def get_event(event_id: str):
        provider = _resolve(ops, "get_event_async")
        try:
            record = await provider(event_id)
        except HTTPException:
            raise
        except Exception as exc:
            raise _http_error(exc) from exc
        if record is None:
            raise HTTPException(status_code=404, detail="事件不存在")
        return record.to_dict()

    @router.get("/api/tasks/{task_id}/events")
    async def list_task_events(
            task_id: str,
            after_sequence: int = Query(0, ge=0),
            limit: int = Query(100, ge=1, le=_MAX_LIMIT),
            event_types: Optional[str] = None,
    ):
        types = _parse_event_types(event_types)
        provider = _resolve(ops, "list_task_events_async")
        try:
            records = await provider(task_id, after_sequence, limit, types)
        except HTTPException:
            raise
        except Exception as exc:
            raise _http_error(exc) from exc
        return {
            "task_id": task_id,
            "events": _serialize(records),
            "count": len(records),
        }

    return router
