"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: analytics.py
@Description: v1.14 只读本地质量报表 - 消费持久化事件按 task_type / session / group 聚合
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import math
from typing import Any, Dict, Mapping, Optional, Tuple

from neotask.common.constants import EventType
from neotask.core.cost import round_cost

__all__ = [
    "ANALYTICS_EVENT_TYPES",
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_MIN_SAMPLES",
    "build_quality_report",
]

DEFAULT_MIN_SAMPLES = 20
DEFAULT_BATCH_SIZE = 500

#: 质量报表消费的持久化事件类型；进度等无关事件不参与聚合
ANALYTICS_EVENT_TYPES: Tuple[str, ...] = (
    EventType.CREATED,
    EventType.COMPLETED,
    EventType.FAILED,
    EventType.CANCELLED,
    EventType.RETRY,
    EventType.COST_REPORTED,
)

_TERMINAL_STATUS = {
    EventType.COMPLETED: "completed",
    EventType.FAILED: "failed",
    EventType.CANCELLED: "cancelled",
}


def _finite_number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    number = float(value)
    return number if math.isfinite(number) else 0.0


def _cost_values(cost: Any) -> Dict[str, Any]:
    """把成本字典归一化为可累加的数值与币种；非映射返回空结果。"""
    if not isinstance(cost, Mapping):
        return {}
    currency = cost.get("currency")
    return {
        "tokens_in": int(_finite_number(cost.get("tokens_in"))),
        "tokens_out": int(_finite_number(cost.get("tokens_out"))),
        "api_calls": int(_finite_number(cost.get("api_calls"))),
        "estimated_cost": round_cost(
            _finite_number(cost.get("estimated_cost"))
        ),
        "currency": currency.strip() if isinstance(currency, str) else "",
    }


def _completed_cost(data: Any) -> Optional[Dict[str, Any]]:
    """``task.completed`` 仅在包信封 ``{result, cost}`` 时携带成本。"""
    if not isinstance(data, Mapping):
        return None
    if "result" not in data or "cost" not in data:
        return None
    values = _cost_values(data.get("cost"))
    return values or None


def _failed_cost(data: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(data, Mapping):
        return None
    values = _cost_values(data.get("cost"))
    return values or None


def _dimension_text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _task_dimensions(data: Any) -> Tuple[str, str, str]:
    """从 ``task.created`` 的任务 JSON 提取三个聚合维度。"""
    if not isinstance(data, Mapping):
        return "", "", ""
    task_type = _dimension_text(data.get("task_type"))
    session_id = _dimension_text(data.get("session_id"))
    group = data.get("task_group")
    if group is None:
        group = data.get("group")
    return task_type, session_id, _dimension_text(group)


def _new_acc() -> Dict[str, Any]:
    return {
        "task_count": 0,
        "completed_count": 0,
        "failed_count": 0,
        "cancelled_count": 0,
        "terminal_count": 0,
        "tasks_with_retry": 0,
        "retry_count": 0,
        "tokens_in": 0,
        "tokens_out": 0,
        "api_calls": 0,
        "estimated_cost": 0.0,
        "_currencies": set(),
    }


def _add_task(acc: Dict[str, Any], task: Dict[str, Any]) -> None:
    acc["task_count"] += 1
    status = task["status"]
    if status == "completed":
        acc["completed_count"] += 1
    elif status == "failed":
        acc["failed_count"] += 1
    elif status == "cancelled":
        acc["cancelled_count"] += 1
    if status in ("completed", "failed", "cancelled"):
        acc["terminal_count"] += 1
    if task["retries"] > 0:
        acc["tasks_with_retry"] += 1
        acc["retry_count"] += task["retries"]

    if task["has_cost_reported"]:
        cost = task["cost"]
        acc["tokens_in"] += int(cost["tokens_in"])
        acc["tokens_out"] += int(cost["tokens_out"])
        acc["api_calls"] += int(cost["api_calls"])
        acc["estimated_cost"] = round_cost(
            acc["estimated_cost"] + float(cost["estimated_cost"])
        )
        for currency in cost["_currencies"]:
            if currency:
                acc["_currencies"].add(currency)
    elif task["terminal_cost"]:
        cost = task["terminal_cost"]
        acc["tokens_in"] += int(cost.get("tokens_in", 0))
        acc["tokens_out"] += int(cost.get("tokens_out", 0))
        acc["api_calls"] += int(cost.get("api_calls", 0))
        acc["estimated_cost"] = round_cost(
            acc["estimated_cost"] + float(cost.get("estimated_cost", 0.0))
        )
        currency = cost.get("currency", "")
        if currency:
            acc["_currencies"].add(currency)


def _finalize(acc: Dict[str, Any], min_samples: int) -> Dict[str, Any]:
    sample_size = acc["terminal_count"]
    completed = acc["completed_count"]
    failed = acc["failed_count"]
    outcome_count = completed + failed
    cold_start = sample_size < min_samples

    currencies = {c for c in acc["_currencies"] if c}
    if not currencies:
        currency = ""
    elif len(currencies) == 1:
        currency = next(iter(currencies))
    else:
        currency = "MIXED"

    success_rate: Optional[float] = None
    retry_rate: Optional[float] = None
    if not cold_start:
        if outcome_count > 0:
            success_rate = completed / outcome_count
        if sample_size > 0:
            retry_rate = acc["tasks_with_retry"] / sample_size

    return {
        "task_count": acc["task_count"],
        "completed_count": completed,
        "failed_count": failed,
        "cancelled_count": acc["cancelled_count"],
        "terminal_count": sample_size,
        "sample_size": sample_size,
        "tasks_with_retry": acc["tasks_with_retry"],
        "retry_count": acc["retry_count"],
        "success_rate": success_rate,
        "retry_rate": retry_rate,
        "cold_start": cold_start,
        "tokens_in": acc["tokens_in"],
        "tokens_out": acc["tokens_out"],
        "total_tokens": acc["tokens_in"] + acc["tokens_out"],
        "api_calls": acc["api_calls"],
        "estimated_cost": round_cost(acc["estimated_cost"]),
        "currency": currency,
    }


def _new_task_state() -> Dict[str, Any]:
    return {
        "task_type": "",
        "session_id": "",
        "group": "",
        "status": "",
        "retries": 0,
        "has_cost_reported": False,
        "cost": {
            "tokens_in": 0,
            "tokens_out": 0,
            "api_calls": 0,
            "estimated_cost": 0.0,
            "_currencies": set(),
        },
        "terminal_cost": None,
    }


def _add_cost(state: Dict[str, Any], values: Mapping[str, Any]) -> None:
    cost = state["cost"]
    cost["tokens_in"] += int(values.get("tokens_in", 0))
    cost["tokens_out"] += int(values.get("tokens_out", 0))
    cost["api_calls"] += int(values.get("api_calls", 0))
    cost["estimated_cost"] = round_cost(
        cost["estimated_cost"] + float(values.get("estimated_cost", 0.0))
    )
    currency = values.get("currency", "")
    if currency:
        cost["_currencies"].add(currency)


def _apply_event(tasks: Dict[str, Dict[str, Any]], event: Any) -> None:
    event_type = event.event_type
    task = tasks.get(event.task_id)
    if task is None:
        task = _new_task_state()
        tasks[event.task_id] = task

    if event_type == EventType.CREATED:
        task_type, session_id, group = _task_dimensions(event.data)
        task["task_type"] = task_type
        task["session_id"] = session_id
        task["group"] = group
        return

    if event_type == EventType.RETRY:
        task["retries"] += 1
        return

    if event_type == EventType.COST_REPORTED:
        values = _cost_values(event.data)
        if values:
            task["has_cost_reported"] = True
            _add_cost(task, values)
        return

    status = _TERMINAL_STATUS.get(event_type)
    if status is None:
        return
    task["status"] = status
    if event_type == EventType.COMPLETED:
        task["terminal_cost"] = _completed_cost(event.data)
    elif event_type == EventType.FAILED:
        task["terminal_cost"] = _failed_cost(event.data)
    else:
        task["terminal_cost"] = None


def _validate_min_samples(min_samples: Any) -> int:
    if (
        isinstance(min_samples, bool)
        or not isinstance(min_samples, int)
        or min_samples < 1
    ):
        raise ValueError("min_samples must be a positive integer")
    return min_samples


def _validate_after_sequence(after_sequence: Any) -> Optional[int]:
    if after_sequence is None:
        return None
    if (
        isinstance(after_sequence, bool)
        or not isinstance(after_sequence, int)
        or after_sequence < 0
    ):
        raise ValueError("after_sequence must be a non-negative integer")
    return after_sequence


async def build_quality_report(
        repository: Any,
        *,
        min_samples: int = DEFAULT_MIN_SAMPLES,
        after_sequence: Optional[int] = None,
        batch_size: int = DEFAULT_BATCH_SIZE,
) -> Dict[str, Any]:
    """只读消费持久化事件并按 task_type / session / group 生成质量报表。

    报表覆盖当前事件存储保留区间：``after_sequence=None`` 时自动从最旧保留
    事件前一位开始扫描（历史已清理时报告 ``window.partial=True``）；显式传入
    过期游标仍抛 ``EventCursorExpiredError``。任务的最新终态事件决定其状态，
    同一任务的多次终态只计最后一次；成本优先累加 ``task.cost_reported`` 增量，
    没有该事件时回退到终态事件携带的成本。终态样本量低于 ``min_samples`` 的
    分组标记 ``cold_start=True`` 且 ``success_rate`` / ``retry_rate`` 为 None。
    """
    min_samples = _validate_min_samples(min_samples)
    after_sequence = _validate_after_sequence(after_sequence)
    if (
        isinstance(batch_size, bool)
        or not isinstance(batch_size, int)
        or batch_size < 1
    ):
        raise ValueError("batch_size must be a positive integer")

    ensure_ready = getattr(repository, "ensure_ready", None)
    if ensure_ready is not None:
        await ensure_ready()

    oldest_sequence = int(await repository.oldest_sequence())
    latest_sequence = int(await repository.latest_sequence())
    if after_sequence is None:
        cursor = max(0, oldest_sequence - 1)
    else:
        cursor = after_sequence
    start_cursor = cursor

    tasks: Dict[str, Dict[str, Any]] = {}
    events_scanned = 0
    while cursor < latest_sequence:
        records = await repository.list_after(
            cursor, batch_size, ANALYTICS_EVENT_TYPES
        )
        if not records:
            break
        batch = [record for record in records if record.sequence <= latest_sequence]
        if not batch:
            break
        for record in batch:
            _apply_event(tasks, record)
        events_scanned += len(batch)
        next_cursor = int(batch[-1].sequence)
        if next_cursor <= cursor:
            break
        cursor = next_cursor

    overall_acc = _new_acc()
    dims: Dict[str, Dict[str, Dict[str, Any]]] = {
        "task_type": {},
        "session": {},
        "group": {},
    }
    for task in tasks.values():
        _add_task(overall_acc, task)
        for dim, value in (
            ("task_type", task["task_type"]),
            ("session", task["session_id"]),
            ("group", task["group"]),
        ):
            bucket = dims[dim].get(value)
            if bucket is None:
                bucket = _new_acc()
                dims[dim][value] = bucket
            _add_task(bucket, task)

    return {
        "schema_version": 1,
        "min_samples": min_samples,
        "window": {
            "after_sequence": start_cursor,
            "oldest_sequence": oldest_sequence,
            "latest_sequence": latest_sequence,
            "events_scanned": events_scanned,
            "partial": start_cursor > 0,
        },
        "overall": _finalize(overall_acc, min_samples),
        "by_task_type": {
            key: _finalize(dims["task_type"][key], min_samples)
            for key in sorted(dims["task_type"])
        },
        "by_session": {
            key: _finalize(dims["session"][key], min_samples)
            for key in sorted(dims["session"])
        },
        "by_group": {
            key: _finalize(dims["group"][key], min_samples)
            for key in sorted(dims["group"])
        },
    }
