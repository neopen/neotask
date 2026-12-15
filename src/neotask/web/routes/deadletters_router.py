"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: deadletters_router.py
@Description: 操作台死信视图：事件死信查询/批量重放/清理，任务死信只读
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query, Request

from neotask.common.exceptions import UnsupportedFeatureError
from neotask.common.logger import error, warning

_MAX_LIMIT = 100
_MAX_SCAN = 5000
_MAX_REPLAY = 100


def _provider(ops: Any, method: str, detail: str):
    provider = ops._optional_provider(method)
    if provider is None:
        raise HTTPException(status_code=501, detail=detail)
    return provider


def _http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, UnsupportedFeatureError):
        return HTTPException(status_code=501, detail="死信存储未启用")
    error("Web UI 死信读取失败: %s", exc)
    return HTTPException(status_code=503, detail="死信服务暂时不可用，请稍后重试")


def _event_view(letter: Any) -> Dict[str, Any]:
    record = letter.record
    return {
        "kind": "event",
        "consumer": letter.consumer,
        "event_id": letter.event_id,
        "sequence": letter.sequence,
        "attempts": letter.attempts,
        "reason": letter.reason,
        "created_at": letter.created_at,
        "event_type": record.event_type,
        "event_class": record.event_class,
        "task_id": record.task_id,
    }


def _matches(letter: Any, event_type: Optional[str], reason: Optional[str]) -> bool:
    if event_type and letter.record.event_type != event_type:
        return False
    if reason and reason.casefold() not in (letter.reason or "").casefold():
        return False
    return True


async def _event_page(
    ops: Any,
    *,
    consumer: Optional[str],
    event_type: Optional[str],
    reason: Optional[str],
    limit: int,
    offset: int,
) -> Dict[str, Any]:
    list_provider = _provider(ops, "list_dead_letters_async", "事件死信未启用")
    count_provider = _provider(ops, "count_dead_letters_async", "事件死信未启用")

    if not event_type and not reason:
        letters = await list_provider(consumer, limit, offset)
        total = int(await count_provider(consumer))
        return {
            "entries": [_event_view(letter) for letter in letters],
            "total": total,
            "scanned": len(letters),
            "truncated": False,
        }

    filtered: List[Any] = []
    scanned = 0
    page_size = 200
    while scanned < _MAX_SCAN:
        batch = await list_provider(consumer, page_size, scanned)
        if not batch:
            break
        scanned += len(batch)
        filtered.extend(letter for letter in batch if _matches(letter, event_type, reason))
        if len(batch) < page_size:
            break

    return {
        "entries": [_event_view(letter) for letter in filtered[offset : offset + limit]],
        "total": len(filtered),
        "scanned": scanned,
        "truncated": scanned >= _MAX_SCAN,
    }


async def _event_stats(ops: Any, consumer: Optional[str]) -> Dict[str, Any]:
    list_provider = _provider(ops, "list_dead_letters_async", "事件死信未启用")
    count_provider = _provider(ops, "count_dead_letters_async", "事件死信未启用")
    total = int(await count_provider(consumer))

    by_reason: Dict[str, int] = {}
    by_event_type: Dict[str, int] = {}
    scanned = 0
    page_size = 200
    while scanned < _MAX_SCAN:
        batch = await list_provider(consumer, page_size, scanned)
        if not batch:
            break
        scanned += len(batch)
        for letter in batch:
            by_reason[letter.reason] = by_reason.get(letter.reason, 0) + 1
            event_type = letter.record.event_type
            by_event_type[event_type] = by_event_type.get(event_type, 0) + 1
        if len(batch) < page_size:
            break

    return {
        "kind": "event",
        "total": total,
        "by_reason": by_reason,
        "by_event_type": by_event_type,
        "scanned": scanned,
        "truncated": scanned >= _MAX_SCAN,
    }


def _parse_ids(payload: Dict[str, Any]) -> List[str]:
    raw_ids = payload.get("event_ids")
    if not isinstance(raw_ids, list) or not 1 <= len(raw_ids) <= _MAX_REPLAY:
        raise HTTPException(
            status_code=400,
            detail=f"event_ids 必须为 1..{_MAX_REPLAY} 个事件",
        )
    ids: List[str] = []
    for raw_id in raw_ids:
        if not isinstance(raw_id, str) or not raw_id.strip():
            raise HTTPException(status_code=400, detail="event_ids 只能包含非空字符串")
        if raw_id not in ids:
            ids.append(raw_id)
    return ids


def _audit(ops: Any, action: str, target: str, outcome: str, reason: str = "") -> None:
    audit_target = getattr(ops, "_audit_target", None)
    if callable(audit_target):
        audit_target(action, target, outcome, reason)
    else:
        ops._audit(action, target, outcome, reason)


def build_router(ops: Any) -> APIRouter:
    router = APIRouter()

    @router.get("/api/deadletters")
    async def list_dead_letters(
        kind: str = "event",
        consumer: Optional[str] = None,
        event_type: Optional[str] = None,
        reason: Optional[str] = None,
        limit: int = Query(50, ge=1, le=_MAX_LIMIT),
        offset: int = Query(0, ge=0),
    ):
        try:
            if kind == "event":
                page = await _event_page(
                    ops,
                    consumer=consumer,
                    event_type=event_type,
                    reason=reason,
                    limit=limit,
                    offset=offset,
                )
            elif kind == "task":
                list_provider = _provider(
                    ops,
                    "list_task_dead_letters_async",
                    "任务死信仅 Redis 可用",
                )
                count_provider = _provider(
                    ops,
                    "count_task_dead_letters_async",
                    "任务死信仅 Redis 可用",
                )
                entries = await list_provider(limit, offset, reason)
                page = {
                    "entries": entries,
                    "total": int(await count_provider(reason)),
                    "scanned": len(entries),
                    "truncated": False,
                }
            else:
                raise HTTPException(status_code=400, detail="kind 仅支持 event / task")
        except HTTPException:
            raise
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise _http_error(exc) from exc
        return {"kind": kind, "limit": limit, "offset": offset, **page}

    @router.get("/api/deadletters/stats")
    async def dead_letter_stats(
        kind: str = "event",
        consumer: Optional[str] = None,
    ):
        try:
            if kind == "event":
                return await _event_stats(ops, consumer)
            if kind == "task":
                stats_provider = _provider(
                    ops,
                    "task_dead_letter_stats_async",
                    "任务死信仅 Redis 可用",
                )
                return {"kind": "task", **await stats_provider()}
            raise HTTPException(status_code=400, detail="kind 仅支持 event / task")
        except HTTPException:
            raise
        except Exception as exc:
            raise _http_error(exc) from exc

    @router.post("/api/deadletters/replay")
    async def replay_dead_letters(request: Request):
        payload = await ops._validate_write_request(request)
        if payload.get("kind", "event") != "event":
            raise HTTPException(status_code=400, detail="任务死信不支持重放")
        event_ids = _parse_ids(payload)
        consumer = payload.get("consumer") or None
        provider = _provider(ops, "replay_dead_letter_async", "事件死信未启用")

        results = []
        for event_id in event_ids:
            try:
                replayed = bool(await provider(event_id, consumer))
            except Exception as exc:
                _audit(ops, "dlq_replay", event_id, "failed", type(exc).__name__)
                warning("Web UI 死信重放失败: event_id=%s error=%s", event_id, exc)
                results.append({"event_id": event_id, "ok": False, "detail": "重放失败"})
                continue
            _audit(ops, "dlq_replay", event_id, "success" if replayed else "rejected")
            results.append(
                {
                    "event_id": event_id,
                    "ok": replayed,
                    "detail": "" if replayed else "死信不存在或已变化",
                }
            )

        succeeded = sum(1 for item in results if item["ok"])
        return {
            "results": results,
            "succeeded": succeeded,
            "failed": len(results) - succeeded,
        }

    @router.post("/api/deadletters/purge")
    async def purge_dead_letters(request: Request):
        payload = await ops._validate_write_request(request)
        if payload.get("kind", "event") != "event":
            raise HTTPException(status_code=400, detail="任务死信为只读视图")
        if payload.get("confirm") is not True:
            raise HTTPException(status_code=400, detail="purge 需要 confirm=true")
        consumer = payload.get("consumer") or None
        provider = _provider(ops, "purge_dead_letters_async", "事件死信未启用")
        try:
            removed = int(await provider(consumer))
        except Exception as exc:
            _audit(ops, "dlq_purge", consumer or "*", "failed", type(exc).__name__)
            raise _http_error(exc) from exc
        _audit(ops, "dlq_purge", consumer or "*", "success")
        return {"removed": removed}

    return router
