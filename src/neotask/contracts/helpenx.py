"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: helpenx.py
@Description: HelpenX 共享契约 ↔ NeoTask 线协议统一适配层
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/18
"""

from __future__ import annotations

import json
import math
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from importlib import metadata as importlib_metadata
from typing import TYPE_CHECKING, Any

from neotask.common.error_codes import TaskErrorCode
from neotask.common.exceptions import TaskAlreadyExistsError
from neotask.contracts.bundle import CONTRACT_VERSION
from neotask.models.task import TaskPriority, TaskStatus

if TYPE_CHECKING:
    from neotask.api.task_pool import TaskPool

#: 规范事件版本
CONTRACT_EVENT_VERSION = "1.0.0"
#: 放在 ``data`` 中的 HelpenX 元数据保留键
HELPENX_META_KEY = "__helpenx__"
#: ``data`` 中不得由业务 ``task_input`` 占用的保留键
HELPENX_RESERVED_DATA_KEYS: tuple[str, ...] = (
    HELPENX_META_KEY,
    "__checkpoint__",
    "__signal__",
    "__parent_result__",
)

_TASK_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$")
_CAPABILITY_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_.-]*$")
_RESULT_TYPE_PATTERN = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)*$")
_SEMVER_PATTERN = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$")
_ERROR_CODE_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]{1,127}$")

CONTRACT_STATUSES: tuple[str, ...] = (
    "PENDING",
    "SCHEDULED",
    "RUNNING",
    "WAITING",
    "PAUSED",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
)

_NATIVE_TO_CONTRACT_STATUS: dict[str, str] = {
    "pending": "PENDING",
    "scheduled": "SCHEDULED",
    "running": "RUNNING",
    "waiting": "WAITING",
    "paused": "PAUSED",
    "success": "SUCCEEDED",
    "succeeded": "SUCCEEDED",
    "failed": "FAILED",
    "cancelled": "CANCELLED",
}

_CONTRACT_TO_NATIVE_STATUS: dict[str, str] = {
    "PENDING": "pending",
    "SCHEDULED": "scheduled",
    "RUNNING": "running",
    "WAITING": "waiting",
    "SUCCEEDED": "success",
    "FAILED": "failed",
    "CANCELLED": "cancelled",
}

#: 命名优先级到规范 0–100 的固定映射
PRIORITY_LEVEL_VALUES: dict[str, int] = {
    "CRITICAL": 10,
    "HIGH": 35,
    "NORMAL": 50,
    "LOW": 85,
}

#: NeoTask 原生四档优先级到规范命名优先级的代表值
_NATIVE_TO_CONTRACT_PRIORITY: dict[int, int] = {
    0: PRIORITY_LEVEL_VALUES["CRITICAL"],
    1: PRIORITY_LEVEL_VALUES["HIGH"],
    2: PRIORITY_LEVEL_VALUES["NORMAL"],
    3: PRIORITY_LEVEL_VALUES["LOW"],
}


def map_status_to_contract(status: Any) -> str:
    """NeoTask 原生状态映射为共享契约 TaskState 规范状态。"""
    if isinstance(status, TaskStatus):
        raw = status.value
    else:
        raw = str(status or "").strip()
    mapped = _NATIVE_TO_CONTRACT_STATUS.get(raw.lower())
    if mapped is None:
        raise ValueError(f"unknown NeoTask status: {status!r}")
    return mapped


def map_status_from_contract(status: Any) -> str:
    """共享契约 TaskState 规范状态映射为 NeoTask 原生状态值。

    ``PAUSED`` 属于 NeoTask 2.0 能力，1.x 适配层明确拒绝而不是伪造。
    """
    raw = getattr(status, "value", status)
    text = str(raw or "").strip().upper()
    if text == "PAUSED":
        raise ValueError("PAUSED requires NeoTask 2.0; 1.x adapter cannot map it")
    mapped = _CONTRACT_TO_NATIVE_STATUS.get(text)
    if mapped is None:
        raise ValueError(f"unknown contract task status: {status!r}")
    return mapped


def normalize_contract_priority(priority: Any) -> int:
    """把规范优先级入口归一为 0–100 整数（0 最高）。"""
    if isinstance(priority, bool):
        raise ValueError("priority must be an integer between 0 and 100")
    if isinstance(priority, str):
        text = priority.strip()
        if not text:
            raise ValueError("priority must be a non-empty value")
        if text.isdigit():
            return normalize_contract_priority(int(text))
        level = PRIORITY_LEVEL_VALUES.get(text.upper())
        if level is None:
            raise ValueError(f"unknown priority level: {priority!r}")
        return level
    if isinstance(priority, (int, float)):
        value = round(priority)
        if 0 <= value <= 100:
            return int(value)
        raise ValueError("priority must be between 0 and 100")
    raise ValueError("priority must be an integer between 0 and 100")


def map_priority_to_neotask(priority: Any) -> TaskPriority:
    """共享契约 0–100 优先级按区间映射为 NeoTask 0–3 优先级。"""
    value = normalize_contract_priority(priority)
    if value <= 24:
        return TaskPriority.CRITICAL
    if value <= 49:
        return TaskPriority.HIGH
    if value <= 74:
        return TaskPriority.NORMAL
    return TaskPriority.LOW


def map_priority_to_contract(priority: Any) -> int:
    """NeoTask 原生 0–3 优先级反向映射为规范命名优先级的代表值。"""
    raw = getattr(priority, "value", priority)
    if isinstance(raw, bool) or not isinstance(raw, int) or raw not in _NATIVE_TO_CONTRACT_PRIORITY:
        raise ValueError(f"unknown NeoTask priority: {priority!r}")
    return _NATIVE_TO_CONTRACT_PRIORITY[raw]


def _to_utc_iso(value: Any) -> str | None:
    """把时间统一为 UTC ISO 8601（以 ``Z`` 结尾）。"""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        moment = datetime.fromtimestamp(float(value), tz=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"invalid ISO 8601 datetime: {value!r}") from exc
    else:
        raise ValueError(f"unsupported datetime value: {value!r}")
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _now_utc_iso() -> str:
    """当前 UTC 时间。"""
    return _to_utc_iso(datetime.now(timezone.utc)) or ""


def _parse_json_object(value: Any, field_name: str) -> dict[str, Any]:
    """解析 NeoTask 的 JSON 字符串字段或映射对象。"""
    if value is None or value == "":
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{field_name} is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError(f"{field_name} must decode to a JSON object")
        return parsed
    raise ValueError(f"{field_name} must be a JSON object or JSON string")


def _parse_json_value(value: Any, field_name: str) -> Any:
    """解析结果字段：保留原始 JSON 类型，解析失败直接报错。"""
    if value is None or value == "":
        return None
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{field_name} is not valid JSON: {exc}") from exc
    return value


def _require_identifier(name: str, value: Any) -> str:
    """校验通用标识符：非空字符串且不超过 256 字符。"""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    text = value.strip()
    if len(text) > 256:
        raise ValueError(f"{name} must be at most 256 characters")
    return text


def _validate_task_type(value: Any, field_name: str = "task_type") -> str:
    """校验点号任务类型。"""
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty string")
    if len(value) > 128 or not _TASK_TYPE_PATTERN.fullmatch(value):
        raise ValueError(f"{field_name} must match <domain>.<capability> dot notation")
    return value


def _ensure_no_reserved_keys(task_input: Mapping[str, Any]) -> None:
    """业务输入不得占用 NeoTask/HelpenX 保留键。"""
    reserved = sorted(key for key in task_input if key in HELPENX_RESERVED_DATA_KEYS)
    if reserved:
        raise ValueError(f"task_input must not contain reserved keys: {reserved}")


def _normalize_capabilities(
    capabilities: Sequence[str | Mapping[str, Any]] | None,
) -> list[dict[str, Any]]:
    """把能力要求归一为共享契约 capability-requirement 结构。"""
    normalized: list[dict[str, Any]] = []
    for item in capabilities or ():
        if isinstance(item, str):
            capability = {"capability_type": item}
        elif isinstance(item, Mapping):
            capability = dict(item)
        else:
            raise ValueError("required_capabilities items must be strings or mappings")
        capability_type = capability.get("capability_type")
        if not isinstance(capability_type, str) or not _CAPABILITY_TYPE_PATTERN.fullmatch(
            capability_type
        ):
            raise ValueError(f"invalid capability_type: {capability_type!r}")
        allowed = {
            "capability_type",
            "version_constraint",
            "required_attributes",
            "optional",
        }
        unknown = sorted(set(capability) - allowed)
        if unknown:
            raise ValueError(f"unsupported capability fields: {unknown}")
        if "optional" in capability and not isinstance(capability["optional"], bool):
            raise ValueError("capability optional must be a boolean")
        if "required_attributes" in capability and not isinstance(
            capability["required_attributes"], Mapping
        ):
            raise ValueError("capability required_attributes must be an object")
        normalized.append(capability)
    return normalized


def _validate_timeout_ms(value: Any) -> int:
    """校验超时毫秒值。"""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("timeout_ms must be a positive integer")
    return value


def _timeout_to_ttl(timeout_ms: int) -> int:
    """timeout_ms 向上取整为 NeoTask ttl 秒。"""
    return max(1, math.ceil(timeout_ms / 1000))


def _neotask_version() -> str:
    """读取 NeoTask 版本（用于事件生产者元数据）。"""
    try:
        return importlib_metadata.version("neotask")
    except importlib_metadata.PackageNotFoundError:
        return "1.11.0"


def _status_key_for_error(task: Mapping[str, Any]) -> str:
    """读取任务状态的小写值。"""
    status = task.get("status")
    if hasattr(status, "value"):
        status = status.value
    return str(status or "").strip().lower()


_ERROR_CATEGORY_BY_CODE: dict[str, tuple[str, bool]] = {
    TaskErrorCode.TASK_TIMEOUT: ("TIMEOUT", False),
    TaskErrorCode.WAITING_TIMEOUT: ("TIMEOUT", False),
    TaskErrorCode.HANDLER_ERROR: ("INTERNAL", True),
    TaskErrorCode.BUSINESS_FAILURE: ("PERMANENT", False),
    TaskErrorCode.NON_RETRYABLE_ERROR: ("PERMANENT", False),
    TaskErrorCode.BUDGET_EXCEEDED: ("PERMANENT", False),
    TaskErrorCode.EXECUTOR_ERROR: ("INTERNAL", True),
    TaskErrorCode.PARENT_FAILED: ("PERMANENT", False),
    TaskErrorCode.PARENT_CANCELLED: ("CANCELLATION", False),
    TaskErrorCode.PARENT_MISSING: ("RESOURCE", False),
    TaskErrorCode.PARENT_RESULT_INVALID: ("INTERNAL", True),
    TaskErrorCode.IDEMPOTENCY_CONFLICT: ("VALIDATION", False),
    TaskErrorCode.IDEMPOTENCY_KEY_INVALID: ("VALIDATION", False),
    TaskErrorCode.INVALID_PRIORITY: ("VALIDATION", False),
    TaskErrorCode.INVALID_TASK_FIELD: ("VALIDATION", False),
    TaskErrorCode.PARENT_NOT_FOUND: ("RESOURCE", False),
    TaskErrorCode.PARENT_NOT_SUCCESS: ("PERMANENT", False),
    TaskErrorCode.QUERY_FIELD_UNSUPPORTED: ("VALIDATION", False),
    TaskErrorCode.WAIT_ALL_TIMEOUT: ("TIMEOUT", False),
    TaskErrorCode.WAIT_ANY_TIMEOUT: ("TIMEOUT", False),
}


def map_task_error(task: Mapping[str, Any]) -> dict[str, Any]:
    """把 NeoTask 任务失败信息映射为共享契约 Error 对象。"""
    task_id = _require_identifier("task_id", task.get("task_id"))
    status = _status_key_for_error(task)
    raw_error_info = task.get("error_info")
    error_info: dict[str, Any] = dict(raw_error_info) if isinstance(raw_error_info, Mapping) else {}
    native_code = str(error_info.get("code") or "").strip()
    if not native_code:
        if status == "cancelled":
            native_code = "TASK_CANCELLED"
        elif status == "failed":
            native_code = "NEOTASK_ERROR"
        else:
            raise ValueError("task has no failure to map")
    code = re.sub(r"[^A-Z0-9_]", "_", native_code.upper())
    if not code or not code[0].isalpha():
        code = f"NEOTASK_{code}"
    if len(code) < 2:
        code = code + "_ERROR"
    code = code[:128]
    if not _ERROR_CODE_PATTERN.fullmatch(code):
        code = "NEOTASK_ERROR"
    if native_code == "TASK_CANCELLED" or status == "cancelled":
        category, retryable = ("CANCELLATION", False)
    elif native_code.upper() in _ERROR_CATEGORY_BY_CODE:
        category, retryable = _ERROR_CATEGORY_BY_CODE[native_code.upper()]
    else:
        category = "INTERNAL"
        retryable = bool(error_info.get("retryable", False))
    message = str(task.get("error") or "").strip()
    if not message:
        message = str(task.get("failure_reason") or "").strip()
    if not message:
        message = code
    message = message[:4096]
    occurred_at = _to_utc_iso(task.get("completed_at")) or _now_utc_iso()
    data = _parse_json_object(task.get("data"), "data")
    meta = _parse_helpenx_meta(data)
    context: dict[str, Any] = {
        "component": "NeoTask",
        "operation": "execute",
        "task_id": task_id,
    }
    for key in ("dispatch_id", "execution_id", "node_id", "worker_id", "worker_instance_id"):
        value = meta.get(key) or task.get(key)
        if isinstance(value, str) and value:
            context[key] = value
    details: dict[str, Any] = {"native_error_code": native_code}
    if task.get("failure_reason"):
        details["failure_reason"] = task["failure_reason"]
    if task.get("retry_count") is not None:
        details["retry_count"] = task.get("retry_count")
    result = {
        "error_code": code,
        "error_category": category,
        "message": message,
        "occurred_at": occurred_at,
        "classification": {
            "error_category": category,
            "severity": "ERROR",
            "retryable": retryable,
        },
        "context": context,
        "details": details,
    }
    return result


def _parse_helpenx_meta(data: Mapping[str, Any]) -> dict[str, Any]:
    """读取 ``data.__helpenx__`` 元数据；缺失时返回空对象。"""
    meta = data.get(HELPENX_META_KEY)
    return dict(meta) if isinstance(meta, Mapping) else {}


def _affected_priority(task: Mapping[str, Any], meta: Mapping[str, Any]) -> int:
    """优先使用元数据中保存的原始规范优先级，否则反向映射原生优先级。"""
    stored = meta.get("priority")
    if isinstance(stored, int) and not isinstance(stored, bool) and 0 <= stored <= 100:
        return stored
    raw = task.get("priority", TaskPriority.NORMAL.value)
    if hasattr(raw, "value"):
        raw = raw.value
    try:
        return map_priority_to_contract(int(raw))
    except (TypeError, ValueError):
        return PRIORITY_LEVEL_VALUES["NORMAL"]


def _cost_from_task(task: Mapping[str, Any]) -> dict[str, Any] | None:
    """从 NeoTask 成本字段映射共享契约 cost-tracking 结构。"""
    raw = task.get("cost_tracking")
    cost_tracking = _parse_json_object(raw, "cost_tracking") if raw not in (None, "") else {}
    estimated_from_task = task.get("estimated_cost")
    if not cost_tracking and not estimated_from_task:
        return None
    tokens_in = int(cost_tracking.get("tokens_in", 0) or 0)
    tokens_out = int(cost_tracking.get("tokens_out", 0) or 0)
    api_calls = int(cost_tracking.get("api_calls", 0) or 0)
    estimated_cost = float(cost_tracking.get("estimated_cost", estimated_from_task or 0.0) or 0.0)
    cost: dict[str, Any] = {
        "tokens_in": max(0, tokens_in),
        "tokens_out": max(0, tokens_out),
        "api_calls": max(0, api_calls),
        "estimated_cost": max(0.0, estimated_cost),
    }
    currency = cost_tracking.get("currency")
    if isinstance(currency, str) and re.fullmatch(r"[A-Z]{3}", currency):
        cost["currency"] = currency
    return cost


def build_task_state(
    task: Mapping[str, Any],
    *,
    contract_version: str = CONTRACT_VERSION,
    reported_at: str | None = None,
) -> dict[str, Any]:
    """把 NeoTask 原生任务字典映射为共享契约 Task State。"""
    task_id = _require_identifier("task_id", task.get("task_id"))
    data = _parse_json_object(task.get("data"), "data")
    meta = _parse_helpenx_meta(data)
    origin = meta.get("task_origin")
    if origin not in ("NEOFLOW", "EMBEDDED"):
        origin = "NEOFLOW"
    progress = float(task.get("progress") or 0.0)
    progress_percent = min(100.0, max(0.0, progress * 100.0))
    state: dict[str, Any] = {
        "task_id": task_id,
        "contract_version": contract_version,
        "task_status": map_status_to_contract(task.get("status")),
        "task_origin": origin,
        "priority": _affected_priority(task, meta),
        "progress_percent": progress_percent,
        "retry_count": int(task.get("retry_count") or 0),
        "checkpoint_version": int(task.get("checkpoint_version") or 0),
        "created_at": _to_utc_iso(task.get("created_at")) or _now_utc_iso(),
        "reported_at": reported_at or _now_utc_iso(),
    }
    progress_message = task.get("progress_message")
    if progress_message:
        state["progress_message"] = str(progress_message)[:2048]
    max_retries = task.get("max_retries")
    if max_retries is not None:
        state["max_retries"] = max(0, int(max_retries))
    failure_reason = task.get("failure_reason")
    if failure_reason:
        state["failure_reason"] = str(failure_reason)[:512]
    parent_task_id = meta.get("parent_task_id") or task.get("parent_task_id")
    if parent_task_id:
        state["parent_task_id"] = str(parent_task_id)
    execution_id = meta.get("execution_id")
    if isinstance(execution_id, str) and execution_id:
        state["execution_id"] = execution_id
    for key in ("worker_id", "worker_instance_id"):
        value = meta.get(key)
        if isinstance(value, str) and value:
            state[key] = value
    node_id = meta.get("node_id") or task.get("node_id")
    if isinstance(node_id, str) and node_id:
        state["node_id"] = node_id
    for key in ("queue_wait_ms", "duration_ms"):
        value = task.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0:
            state[key] = float(value)
    started_at = _to_utc_iso(task.get("started_at"))
    if started_at:
        state["started_at"] = started_at
    completed_at = _to_utc_iso(task.get("completed_at"))
    if completed_at:
        state["completed_at"] = completed_at
    cost = _cost_from_task(task)
    if cost is not None:
        state["cost"] = cost
    trace_context = meta.get("trace_context")
    if isinstance(trace_context, Mapping) and trace_context.get("trace_id"):
        state["trace_context"] = dict(trace_context)
    return state


def build_contract_task(
    task: Mapping[str, Any],
    *,
    contract_version: str = CONTRACT_VERSION,
) -> dict[str, Any] | None:
    """从 NeoTask 原生任务重建完整共享契约 Task；缺少平台元数据时返回 None。"""
    task_id = _require_identifier("task_id", task.get("task_id"))
    data = _parse_json_object(task.get("data"), "data")
    meta = _parse_helpenx_meta(data)
    required_meta = (
        "task_type",
        "workflow_id",
        "workflow_run_id",
        "node_id",
        "dispatch_id",
        "idempotency_key",
    )
    if any(not isinstance(meta.get(key), str) or not meta.get(key) for key in required_meta):
        return None
    origin = meta.get("task_origin")
    if origin not in ("NEOFLOW", "EMBEDDED"):
        origin = "NEOFLOW"
    task_input = {key: value for key, value in data.items() if key != HELPENX_META_KEY}
    task_obj: dict[str, Any] = {
        "task_id": task_id,
        "contract_version": meta.get("contract_version") or contract_version,
        "task_type": meta["task_type"],
        "task_origin": origin,
        "workflow_id": meta["workflow_id"],
        "workflow_run_id": meta["workflow_run_id"],
        "node_id": meta["node_id"],
        "task_input": task_input,
        "required_capabilities": list(meta.get("required_capabilities") or []),
        "priority": _affected_priority(task, meta),
        "timeout_ms": int(meta.get("timeout_ms") or task.get("ttl", 1) * 1000),
        "dispatch_id": meta["dispatch_id"],
        "idempotency_key": meta["idempotency_key"],
        "created_at": _to_utc_iso(task.get("created_at"))
        or _to_utc_iso(meta.get("created_at"))
        or _now_utc_iso(),
    }
    for key in ("workflow_version", "node_definition_version"):
        if isinstance(meta.get(key), str) and meta[key]:
            task_obj[key] = meta[key]
    parent_task_id = meta.get("parent_task_id") or task.get("parent_task_id")
    if parent_task_id:
        task_obj["parent_task_id"] = str(parent_task_id)
    task_group = meta.get("task_group") or task.get("task_group")
    if task_group:
        task_obj["task_group"] = str(task_group)
    for key in ("execution_trust", "sandbox_policy", "recovery_context", "trace_context"):
        value = meta.get(key)
        if value not in (None, "", {}):
            task_obj[key] = value
    expires_at = _to_utc_iso(meta.get("expires_at"))
    if expires_at:
        task_obj["expires_at"] = expires_at
    return task_obj


def map_event(event: Any, *, contract_version: str = CONTRACT_VERSION) -> dict[str, Any]:
    """把 NeoTask 事件（TaskEvent / EventRecord / dict）映射为共享契约 Event。"""
    if isinstance(event, Mapping):
        payload = dict(event)
    else:
        payload = {
            "event_type": getattr(event, "event_type", None),
            "task_id": getattr(event, "task_id", None),
            "data": getattr(event, "data", None),
            "timestamp": getattr(event, "timestamp", None),
            "node_id": getattr(event, "node_id", ""),
            "schema_version": getattr(event, "schema_version", 1),
            "event_id": getattr(event, "event_id", None),
            "sequence": getattr(event, "sequence", None),
        }
    event_type = str(payload.get("event_type") or "").strip()
    if not event_type:
        raise ValueError("event_type is required")
    task_id = _require_identifier("task_id", payload.get("task_id"))
    timestamp = payload.get("timestamp")
    occurred_at = _to_utc_iso(timestamp) or _now_utc_iso()
    event_id = payload.get("event_id")
    if not event_id:
        suffix = int(float(timestamp) * 1_000_000) if timestamp is not None else uuid.uuid4().int
        event_id = f"neotask-{task_id}-{abs(int(suffix))}"
    event_id = _require_identifier("event_id", event_id)
    data = payload.get("data")
    if data is None:
        event_payload: dict[str, Any] = {}
    elif isinstance(data, Mapping):
        event_payload = dict(data)
    else:
        event_payload = {"value": data}
    subject: dict[str, Any] = {
        "subject_type": "TASK",
        "subject_id": task_id,
        "task_id": task_id,
    }
    node_id = payload.get("node_id")
    if isinstance(node_id, str) and node_id:
        subject["node_id"] = node_id
    envelope: dict[str, Any] = {
        "event_id": event_id,
        "contract_version": contract_version,
        "event_type": event_type,
        "event_version": CONTRACT_EVENT_VERSION,
        "producer": {
            "producer_id": "neotask",
            "producer_type": "NEOTASK",
            "producer_name": "NeoTask",
            "producer_version": _neotask_version(),
        },
        "subject": subject,
        "occurred_at": occurred_at,
        "payload": event_payload,
    }
    sequence = payload.get("sequence")
    if isinstance(sequence, int) and not isinstance(sequence, bool) and sequence >= 1:
        envelope["sequence"] = sequence
    return envelope


def build_human_interaction(
    *,
    interaction_id: str,
    execution_id: str,
    assignment_id: str,
    prompt: str,
    interaction_type: str = "INPUT",
    checkpoint_id: str | None = None,
    deadline_at: Any | None = None,
    requested_by: Mapping[str, Any] | None = None,
    trace_context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构建共享契约 HumanInteraction 对象。"""
    valid_types = ("APPROVAL", "INPUT", "CHOICE", "CONFIRMATION", "OTHER")
    if interaction_type not in valid_types:
        raise ValueError(f"interaction_type must be one of: {', '.join(valid_types)}")
    if not isinstance(prompt, str) or not 1 <= len(prompt) <= 8192:
        raise ValueError("prompt must be 1..8192 characters")
    interaction: dict[str, Any] = {
        "interaction_id": _require_identifier("interaction_id", interaction_id),
        "execution_id": _require_identifier("execution_id", execution_id),
        "assignment_id": _require_identifier("assignment_id", assignment_id),
        "interaction_type": interaction_type,
        "prompt": prompt,
        "interaction_status": "PENDING",
        "requested_at": _now_utc_iso(),
        "requested_by": (
            dict(requested_by)
            if isinstance(requested_by, Mapping)
            else {"actor_id": "neotask", "actor_type": "SYSTEM"}
        ),
    }
    if checkpoint_id:
        interaction["checkpoint_id"] = _require_identifier("checkpoint_id", checkpoint_id)
    normalized_deadline = _to_utc_iso(deadline_at)
    if normalized_deadline:
        interaction["deadline_at"] = normalized_deadline
    if isinstance(trace_context, Mapping) and trace_context.get("trace_id"):
        interaction["trace_context"] = dict(trace_context)
    return interaction


def build_human_interaction_submission(
    *,
    interaction_id: str,
    payload: Mapping[str, Any],
    submission_type: str = "INPUT",
    submission_id: str | None = None,
    submitted_by: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构建共享契约 HumanInteractionSubmission 对象。"""
    valid_types = ("APPROVAL", "INPUT", "CHOICE", "CANCELLATION")
    if submission_type not in valid_types:
        raise ValueError(f"submission_type must be one of: {', '.join(valid_types)}")
    if not isinstance(payload, Mapping):
        raise ValueError("payload must be a mapping")
    return {
        "interaction_id": _require_identifier("interaction_id", interaction_id),
        "submission_id": _require_identifier(
            "submission_id", submission_id or f"submission-{uuid.uuid4().hex[:16]}"
        ),
        "submitted_by": (
            dict(submitted_by)
            if isinstance(submitted_by, Mapping)
            else {"actor_id": "user", "actor_type": "USER"}
        ),
        "submission_type": submission_type,
        "payload": dict(payload),
        "submitted_at": _now_utc_iso(),
    }


def expire_human_interaction(interaction: Mapping[str, Any]) -> dict[str, Any]:
    """等待超时：把 HumanInteraction 标记为 EXPIRED。"""
    expired = dict(interaction)
    expired["interaction_status"] = "EXPIRED"
    return expired


class HelpenXContractAdapter:
    """NeoTask 底座统一提供的 HelpenX 共享契约适配层。

    适配层负责 ``共享契约 ↔ NeoTask 线协议`` 映射：状态、优先级、时间、
    错误、人工介入、执行结果、智能体结果、事件以及嵌入式模式合成元数据。
    嵌入 NeoTask 的 Agent 只提交领域输入与能力要求，不自行生成平台元数据。
    """

    def __init__(
        self,
        pool: TaskPool,
        *,
        node_id: str = "embedded-node",
        contract_version: str = CONTRACT_VERSION,
    ):
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("node_id must be a non-empty string")
        self._pool = pool
        self._node_id = node_id.strip()
        self._contract_version = contract_version

    @property
    def pool(self) -> TaskPool:
        """绑定的 TaskPool。"""
        return self._pool

    @property
    def contract_version(self) -> str:
        """适配层锁定的共享契约版本。"""
        return self._contract_version

    def submit_embedded(
        self,
        task_type: str,
        task_input: Mapping[str, Any],
        *,
        required_capabilities: Sequence[str | Mapping[str, Any]] | None = None,
        priority: Any = PRIORITY_LEVEL_VALUES["NORMAL"],
        timeout_ms: int = 300_000,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        workflow_id: str | None = None,
        workflow_run_id: str | None = None,
        node_id: str | None = None,
        idempotency_key: str | None = None,
        parent_task_id: str | None = None,
        task_group: str | None = None,
        tags: Sequence[str] | None = None,
        batch_id: str | None = None,
        agent_id: str | None = None,
        agent_version: str | None = None,
        edition: str | None = None,
        trace_context: Mapping[str, Any] | None = None,
        max_retries: int | None = None,
        retry_delay: float | None = None,
        delay: float = 0.0,
        metadata: Mapping[str, Any] | None = None,
        max_cost: float | None = None,
        max_tokens: int | None = None,
    ) -> str:
        """提交嵌入式任务（同步），缺失的平台元数据由底座统一合成。"""
        task = self._build_embedded_task(
            task_type=task_type,
            task_input=task_input,
            required_capabilities=required_capabilities,
            priority=priority,
            timeout_ms=timeout_ms,
            task_id=task_id,
            dispatch_id=dispatch_id,
            workflow_id=workflow_id,
            workflow_run_id=workflow_run_id,
            node_id=node_id,
            idempotency_key=idempotency_key,
            parent_task_id=parent_task_id,
            task_group=task_group,
            agent_id=agent_id,
            agent_version=agent_version,
            edition=edition,
            trace_context=trace_context,
        )
        return self._submit_contract_task(
            task,
            tags=tags,
            batch_id=batch_id,
            max_retries=max_retries,
            retry_delay=retry_delay,
            delay=delay,
            idempotency_key=idempotency_key,
            metadata=metadata,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )

    async def submit_embedded_async(
        self,
        task_type: str,
        task_input: Mapping[str, Any],
        *,
        required_capabilities: Sequence[str | Mapping[str, Any]] | None = None,
        priority: Any = PRIORITY_LEVEL_VALUES["NORMAL"],
        timeout_ms: int = 300_000,
        task_id: str | None = None,
        dispatch_id: str | None = None,
        workflow_id: str | None = None,
        workflow_run_id: str | None = None,
        node_id: str | None = None,
        idempotency_key: str | None = None,
        parent_task_id: str | None = None,
        task_group: str | None = None,
        tags: Sequence[str] | None = None,
        batch_id: str | None = None,
        agent_id: str | None = None,
        agent_version: str | None = None,
        edition: str | None = None,
        trace_context: Mapping[str, Any] | None = None,
        max_retries: int | None = None,
        retry_delay: float | None = None,
        delay: float = 0.0,
        metadata: Mapping[str, Any] | None = None,
        max_cost: float | None = None,
        max_tokens: int | None = None,
    ) -> str:
        """提交嵌入式任务（异步）。"""
        task = self._build_embedded_task(
            task_type=task_type,
            task_input=task_input,
            required_capabilities=required_capabilities,
            priority=priority,
            timeout_ms=timeout_ms,
            task_id=task_id,
            dispatch_id=dispatch_id,
            workflow_id=workflow_id,
            workflow_run_id=workflow_run_id,
            node_id=node_id,
            idempotency_key=idempotency_key,
            parent_task_id=parent_task_id,
            task_group=task_group,
            agent_id=agent_id,
            agent_version=agent_version,
            edition=edition,
            trace_context=trace_context,
        )
        return await self._submit_contract_task_async(
            task,
            tags=tags,
            batch_id=batch_id,
            max_retries=max_retries,
            retry_delay=retry_delay,
            delay=delay,
            idempotency_key=idempotency_key,
            metadata=metadata,
            max_cost=max_cost,
            max_tokens=max_tokens,
        )

    def submit_task(self, task: Mapping[str, Any]) -> str:
        """提交完整共享契约 Task（同步，NeoFlow 调度模式）。"""
        canonical = self._validate_contract_task(task)
        return self._submit_contract_task(
            canonical,
            idempotency_key=canonical["idempotency_key"],
        )

    async def submit_task_async(self, task: Mapping[str, Any]) -> str:
        """提交完整共享契约 Task（异步，NeoFlow 调度模式）。"""
        canonical = self._validate_contract_task(task)
        return await self._submit_contract_task_async(
            canonical,
            idempotency_key=canonical["idempotency_key"],
        )

    def get_task_state(
        self, task_id: str, *, reported_at: str | None = None
    ) -> dict[str, Any] | None:
        """获取规范 Task State（同步）；任务不存在返回 None。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        return build_task_state(
            task,
            contract_version=self._contract_version,
            reported_at=reported_at,
        )

    async def get_task_state_async(
        self, task_id: str, *, reported_at: str | None = None
    ) -> dict[str, Any] | None:
        """获取规范 Task State（异步）。"""
        task = await self._pool.get_task_async(task_id)
        if task is None:
            return None
        return build_task_state(
            task,
            contract_version=self._contract_version,
            reported_at=reported_at,
        )

    def get_contract_task(self, task_id: str) -> dict[str, Any] | None:
        """获取完整规范 Task（同步）；缺少平台元数据时返回 None。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        return build_contract_task(task, contract_version=self._contract_version)

    async def get_contract_task_async(self, task_id: str) -> dict[str, Any] | None:
        """获取完整规范 Task（异步）。"""
        task = await self._pool.get_task_async(task_id)
        if task is None:
            return None
        return build_contract_task(task, contract_version=self._contract_version)

    def get_execution_result(self, task_id: str) -> dict[str, Any] | None:
        """获取规范 Execution Result（同步）；非终态或任务不存在返回 None。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        return self._build_execution_result(task)

    async def get_execution_result_async(self, task_id: str) -> dict[str, Any] | None:
        """获取规范 Execution Result（异步）。"""
        task = await self._pool.get_task_async(task_id)
        if task is None:
            return None
        return self._build_execution_result(task)

    def get_agent_result(
        self,
        task_id: str,
        *,
        agent_id: str | None = None,
        agent_version: str | None = None,
        edition: str | None = None,
        result_type: str | None = None,
    ) -> dict[str, Any] | None:
        """获取规范 Agent Result（同步）；非成功终态或任务不存在返回 None。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        return self._build_agent_result(
            task,
            agent_id=agent_id,
            agent_version=agent_version,
            edition=edition,
            result_type=result_type,
        )

    async def get_agent_result_async(
        self,
        task_id: str,
        *,
        agent_id: str | None = None,
        agent_version: str | None = None,
        edition: str | None = None,
        result_type: str | None = None,
    ) -> dict[str, Any] | None:
        """获取规范 Agent Result（异步）。"""
        task = await self._pool.get_task_async(task_id)
        if task is None:
            return None
        return self._build_agent_result(
            task,
            agent_id=agent_id,
            agent_version=agent_version,
            edition=edition,
            result_type=result_type,
        )

    def get_error(self, task_id: str) -> dict[str, Any] | None:
        """获取规范 Error（同步）；仅失败/取消任务返回错误对象。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        status = _status_key_for_error(task)
        if status not in ("failed", "cancelled"):
            return None
        return map_task_error(task)

    async def get_error_async(self, task_id: str) -> dict[str, Any] | None:
        """获取规范 Error（异步）。"""
        task = await self._pool.get_task_async(task_id)
        if task is None:
            return None
        status = _status_key_for_error(task)
        if status not in ("failed", "cancelled"):
            return None
        return map_task_error(task)

    @staticmethod
    def _task_waiting_timed_out(task: Mapping[str, Any]) -> bool:
        """判断原生任务是否因等待人工信号超时而失败。"""
        if _status_key_for_error(task) != "failed":
            return False
        if str(task.get("failure_reason") or "").strip().lower() == "waiting_timeout":
            return True
        raw_error_info = task.get("error_info")
        if isinstance(raw_error_info, str) and raw_error_info:
            try:
                raw_error_info = json.loads(raw_error_info)
            except ValueError:
                raw_error_info = {}
        if isinstance(raw_error_info, Mapping):
            code = str(raw_error_info.get("code") or "").strip().upper()
            return code == "WAITING_TIMEOUT"
        return False

    def get_human_interaction(
        self,
        task_id: str,
        *,
        prompt: str,
        interaction_type: str = "INPUT",
        interaction_id: str | None = None,
        checkpoint_id: str | None = None,
        deadline_at: Any | None = None,
        requested_by: Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """基于任务与合成元数据构建 HumanInteraction；任务不存在返回 None。"""
        task = self._pool.get_task(task_id)
        if task is None:
            return None
        data = _parse_json_object(task.get("data"), "data")
        meta = _parse_helpenx_meta(data)
        execution_id = str(meta.get("execution_id") or f"execution-{task_id}")
        assignment_id = str(meta.get("assignment_id") or execution_id)
        interaction = build_human_interaction(
            interaction_id=interaction_id or f"hi-{task_id}",
            execution_id=execution_id,
            assignment_id=assignment_id,
            prompt=prompt,
            interaction_type=interaction_type,
            checkpoint_id=checkpoint_id,
            deadline_at=deadline_at,
            requested_by=requested_by,
            trace_context=(
                meta.get("trace_context")
                if isinstance(meta.get("trace_context"), Mapping)
                else None
            ),
        )
        if self._task_waiting_timed_out(task):
            return expire_human_interaction(interaction)
        return interaction

    def _build_embedded_task(
        self,
        *,
        task_type: str,
        task_input: Mapping[str, Any],
        required_capabilities: Sequence[str | Mapping[str, Any]] | None,
        priority: Any,
        timeout_ms: int,
        task_id: str | None,
        dispatch_id: str | None,
        workflow_id: str | None,
        workflow_run_id: str | None,
        node_id: str | None,
        idempotency_key: str | None,
        parent_task_id: str | None,
        task_group: str | None,
        agent_id: str | None,
        agent_version: str | None,
        edition: str | None,
        trace_context: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        if not isinstance(task_input, Mapping):
            raise ValueError("task_input must be a mapping")
        _ensure_no_reserved_keys(task_input)
        validated_type = _validate_task_type(task_type)
        timeout_value = _validate_timeout_ms(timeout_ms)
        canonical_priority = normalize_contract_priority(priority)
        canonical_task_id = (
            _require_identifier("task_id", task_id)
            if task_id is not None
            else f"task-{uuid.uuid4().hex}"
        )
        canonical = {
            "task_id": canonical_task_id,
            "contract_version": self._contract_version,
            "task_type": validated_type,
            "task_origin": "EMBEDDED",
            "workflow_id": _require_identifier("workflow_id", workflow_id or "embedded.workflow"),
            "workflow_run_id": _require_identifier(
                "workflow_run_id", workflow_run_id or f"embedded.run-{canonical_task_id}"
            ),
            "node_id": _require_identifier("node_id", node_id or self._node_id),
            "task_input": dict(task_input),
            "required_capabilities": _normalize_capabilities(required_capabilities),
            "priority": canonical_priority,
            "timeout_ms": timeout_value,
            "dispatch_id": _require_identifier(
                "dispatch_id", dispatch_id or f"dispatch-{uuid.uuid4().hex}"
            ),
            "idempotency_key": _require_identifier(
                "idempotency_key", idempotency_key or f"embedded-{canonical_task_id}"
            ),
            "created_at": _now_utc_iso(),
            "execution_id": f"execution-{canonical_task_id}",
        }
        if parent_task_id:
            canonical["parent_task_id"] = _require_identifier("parent_task_id", parent_task_id)
        if task_group:
            canonical["task_group"] = _require_identifier("task_group", task_group)
        if trace_context is not None:
            if not isinstance(trace_context, Mapping) or not trace_context.get("trace_id"):
                raise ValueError("trace_context must contain trace_id")
            canonical["trace_context"] = dict(trace_context)
        if agent_id or agent_version or edition:
            if not agent_id or not agent_version:
                raise ValueError("agent_id and agent_version must be provided together")
            if not _SEMVER_PATTERN.fullmatch(agent_version):
                raise ValueError("agent_version must use semantic version format")
            agent: dict[str, Any] = {
                "agent_id": _require_identifier("agent_id", agent_id),
                "agent_version": agent_version,
            }
            if edition:
                if not re.fullmatch(r"[a-z][a-z0-9-]*", edition):
                    raise ValueError("edition must match ^[a-z][a-z0-9-]*$")
                agent["edition"] = edition
            canonical["agent"] = agent
        return canonical

    def _validate_contract_task(self, task: Mapping[str, Any]) -> dict[str, Any]:
        """校验并规范化完整共享契约 Task（NEOFLOW 模式）。"""
        if not isinstance(task, Mapping):
            raise ValueError("task must be a mapping")
        required = (
            "task_id",
            "task_type",
            "workflow_id",
            "workflow_run_id",
            "node_id",
            "task_input",
            "required_capabilities",
            "priority",
            "timeout_ms",
            "dispatch_id",
            "idempotency_key",
            "created_at",
        )
        missing = [key for key in required if key not in task]
        if missing:
            raise ValueError(f"task is missing required fields: {missing}")
        task_input = task["task_input"]
        if not isinstance(task_input, Mapping):
            raise ValueError("task_input must be a mapping")
        _ensure_no_reserved_keys(task_input)
        origin = task.get("task_origin", "NEOFLOW")
        if origin not in ("NEOFLOW", "EMBEDDED"):
            raise ValueError("task_origin must be NEOFLOW or EMBEDDED")
        canonical: dict[str, Any] = {
            "task_id": _require_identifier("task_id", task["task_id"]),
            "contract_version": str(task.get("contract_version") or self._contract_version),
            "task_type": _validate_task_type(task["task_type"]),
            "task_origin": origin,
            "workflow_id": _require_identifier("workflow_id", task["workflow_id"]),
            "workflow_run_id": _require_identifier("workflow_run_id", task["workflow_run_id"]),
            "node_id": _require_identifier("node_id", task["node_id"]),
            "task_input": dict(task_input),
            "required_capabilities": _normalize_capabilities(task["required_capabilities"]),
            "priority": normalize_contract_priority(task["priority"]),
            "timeout_ms": _validate_timeout_ms(task["timeout_ms"]),
            "dispatch_id": _require_identifier("dispatch_id", task["dispatch_id"]),
            "idempotency_key": _require_identifier("idempotency_key", task["idempotency_key"]),
            "created_at": _to_utc_iso(task["created_at"]) or _now_utc_iso(),
        }
        for key in (
            "workflow_version",
            "node_definition_version",
            "parent_task_id",
            "task_group",
            "execution_trust",
            "sandbox_policy",
            "recovery_context",
            "trace_context",
            "expires_at",
        ):
            if key in task and task[key] not in (None, ""):
                canonical[key] = task[key]
        if task.get("execution_id"):
            canonical["execution_id"] = _require_identifier("execution_id", task["execution_id"])
        if "agent" in task and isinstance(task["agent"], Mapping):
            canonical["agent"] = dict(task["agent"])
        return canonical

    def _contract_to_native_data(
        self, task: Mapping[str, Any]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """把规范 Task 转换为 NeoTask ``data`` 与内部元数据。"""
        meta: dict[str, Any] = {
            "contract_version": task["contract_version"],
            "task_id": task["task_id"],
            "task_type": task["task_type"],
            "task_origin": task.get("task_origin", "NEOFLOW"),
            "workflow_id": task["workflow_id"],
            "workflow_run_id": task["workflow_run_id"],
            "node_id": task["node_id"],
            "dispatch_id": task["dispatch_id"],
            "idempotency_key": task["idempotency_key"],
            "required_capabilities": list(task.get("required_capabilities") or []),
            "priority": task["priority"],
            "timeout_ms": task["timeout_ms"],
            "created_at": task["created_at"],
        }
        for key in (
            "workflow_version",
            "node_definition_version",
            "task_group",
            "execution_trust",
            "sandbox_policy",
            "recovery_context",
            "trace_context",
            "expires_at",
            "execution_id",
            "agent",
        ):
            if key in task and task[key] not in (None, ""):
                meta[key] = task[key]
        if task.get("parent_task_id"):
            meta["parent_task_id"] = task["parent_task_id"]
        data = dict(task["task_input"])
        data[HELPENX_META_KEY] = meta
        return data, meta

    @staticmethod
    def _submit_kwargs(
        task: Mapping[str, Any],
        *,
        tags: Sequence[str] | None,
        batch_id: str | None,
        max_retries: int | None,
        retry_delay: float | None,
        delay: float,
        idempotency_key: str | None,
        metadata: Mapping[str, Any] | None,
        max_cost: float | None = None,
        max_tokens: int | None = None,
    ) -> dict[str, Any]:
        """构造 TaskPool 提交参数；仅传递调用方显式提供的可选字段。"""
        kwargs: dict[str, Any] = {
            "task_id": task["task_id"],
            "priority": map_priority_to_neotask(task["priority"]),
            "ttl": _timeout_to_ttl(task["timeout_ms"]),
            "parent_task_id": task.get("parent_task_id"),
            "group": task.get("task_group"),
            "task_type": task["task_type"],
            "batch_id": batch_id,
            "tags": tags,
            "max_retries": max_retries,
            "retry_delay": retry_delay,
        }
        if delay:
            kwargs["delay"] = delay
        if idempotency_key is not None:
            kwargs["idempotency_key"] = idempotency_key
        agent = task.get("agent")
        if isinstance(agent, Mapping):
            if agent.get("agent_id"):
                kwargs["agent_id"] = str(agent["agent_id"])
            if agent.get("agent_version"):
                kwargs["agent_version"] = str(agent["agent_version"])
        if metadata is not None:
            if not isinstance(metadata, Mapping):
                raise ValueError("metadata must be a mapping")
            kwargs["metadata"] = dict(metadata)
        if max_cost is not None:
            if isinstance(max_cost, bool) or not isinstance(max_cost, (int, float)):
                raise ValueError("max_cost must be a number")
            if not math.isfinite(float(max_cost)) or float(max_cost) < 0:
                raise ValueError("max_cost must be a finite non-negative number")
            kwargs["max_cost"] = float(max_cost)
        if max_tokens is not None:
            if isinstance(max_tokens, bool) or not isinstance(max_tokens, int):
                raise ValueError("max_tokens must be an integer")
            if max_tokens < 0:
                raise ValueError("max_tokens must be non-negative")
            kwargs["max_tokens"] = max_tokens
        return kwargs

    def _submit_contract_task(
        self,
        task: Mapping[str, Any],
        *,
        tags: Sequence[str] | None = None,
        batch_id: str | None = None,
        max_retries: int | None = None,
        retry_delay: float | None = None,
        delay: float = 0.0,
        idempotency_key: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        max_cost: float | None = None,
        max_tokens: int | None = None,
    ) -> str:
        data, _ = self._contract_to_native_data(task)
        try:
            result = self._pool.submit(
                data,
                **self._submit_kwargs(
                    task,
                    tags=tags,
                    batch_id=batch_id,
                    max_retries=max_retries,
                    retry_delay=retry_delay,
                    delay=delay,
                    idempotency_key=idempotency_key,
                    metadata=metadata,
                    max_cost=max_cost,
                    max_tokens=max_tokens,
                ),
            )
        except TaskAlreadyExistsError:
            return str(task["task_id"])
        return str(result)

    async def _submit_contract_task_async(
        self,
        task: Mapping[str, Any],
        *,
        tags: Sequence[str] | None = None,
        batch_id: str | None = None,
        max_retries: int | None = None,
        retry_delay: float | None = None,
        delay: float = 0.0,
        idempotency_key: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        max_cost: float | None = None,
        max_tokens: int | None = None,
    ) -> str:
        data, _ = self._contract_to_native_data(task)
        try:
            result = await self._pool.submit_async(
                data,
                **self._submit_kwargs(
                    task,
                    tags=tags,
                    batch_id=batch_id,
                    max_retries=max_retries,
                    retry_delay=retry_delay,
                    delay=delay,
                    idempotency_key=idempotency_key,
                    metadata=metadata,
                    max_cost=max_cost,
                    max_tokens=max_tokens,
                ),
            )
        except TaskAlreadyExistsError:
            return str(task["task_id"])
        return str(result)

    def _build_execution_result(self, task: Mapping[str, Any]) -> dict[str, Any] | None:
        status = map_status_to_contract(task.get("status"))
        if status not in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return None
        task_id = _require_identifier("task_id", task.get("task_id"))
        data = _parse_json_object(task.get("data"), "data")
        meta = _parse_helpenx_meta(data)
        execution_id = str(meta.get("execution_id") or f"execution-{task_id}")
        completed_at = _to_utc_iso(task.get("completed_at"))
        result: dict[str, Any] = {
            "execution_id": execution_id,
            "task_id": task_id,
            "result_status": "SUCCEEDED" if status == "SUCCEEDED" else "FAILED",
            "reported_at": completed_at or _now_utc_iso(),
        }
        started_at = _to_utc_iso(task.get("started_at"))
        if started_at:
            result["started_at"] = started_at
        if completed_at:
            result["finished_at"] = completed_at
        if status == "SUCCEEDED":
            parsed = _parse_json_value(task.get("result"), "result")
            if parsed is None:
                result_data: dict[str, Any] = {}
            elif isinstance(parsed, Mapping):
                result_data = dict(parsed)
            else:
                result_data = {"value": parsed}
            result["result_data"] = result_data
        else:
            error = map_task_error(task)
            result["error"] = {
                "error_code": error["error_code"],
                "error_message": error["message"],
                "retryable": bool(error["classification"]["retryable"]),
            }
        return result

    def _build_agent_result(
        self,
        task: Mapping[str, Any],
        *,
        agent_id: str | None,
        agent_version: str | None,
        edition: str | None,
        result_type: str | None,
    ) -> dict[str, Any] | None:
        if map_status_to_contract(task.get("status")) != "SUCCEEDED":
            return None
        data = _parse_json_object(task.get("data"), "data")
        meta = _parse_helpenx_meta(data)
        stored_agent = meta.get("agent") if isinstance(meta.get("agent"), Mapping) else {}
        resolved_id = (
            agent_id or stored_agent.get("agent_id") or task.get("agent_id")
        )
        resolved_version = (
            agent_version
            or stored_agent.get("agent_version")
            or task.get("agent_version")
        )
        resolved_edition = edition or stored_agent.get("edition")
        if not resolved_id or not resolved_version:
            raise ValueError(
                "agent_id and agent_version are required (or stored in data.__helpenx__.agent)"
            )
        agent: dict[str, Any] = {
            "agent_id": _require_identifier("agent_id", resolved_id),
            "agent_version": str(resolved_version),
        }
        if not _SEMVER_PATTERN.fullmatch(agent["agent_version"]):
            raise ValueError("agent_version must use semantic version format")
        if resolved_edition:
            agent["edition"] = str(resolved_edition)
        resolved_result_type = result_type or meta.get("task_type") or task.get("task_type")
        if not resolved_result_type:
            raise ValueError("result_type is required")
        _validate_task_type(resolved_result_type, "result_type")
        if not _RESULT_TYPE_PATTERN.fullmatch(str(resolved_result_type)):
            raise ValueError("result_type must match dot notation")
        parsed = _parse_json_value(task.get("result"), "result")
        if parsed is None:
            result_data: dict[str, Any] = {}
        elif isinstance(parsed, Mapping):
            result_data = dict(parsed)
        else:
            result_data = {"value": parsed}
        produced_at = _to_utc_iso(task.get("completed_at")) or _now_utc_iso()
        return {
            "agent": agent,
            "result_type": resolved_result_type,
            "result_data": result_data,
            "produced_at": produced_at,
        }


__all__ = [
    "CONTRACT_EVENT_VERSION",
    "CONTRACT_STATUSES",
    "CONTRACT_VERSION",
    "HELPENX_META_KEY",
    "HELPENX_RESERVED_DATA_KEYS",
    "PRIORITY_LEVEL_VALUES",
    "HelpenXContractAdapter",
    "build_contract_task",
    "build_human_interaction",
    "build_human_interaction_submission",
    "build_task_state",
    "expire_human_interaction",
    "map_event",
    "map_priority_to_contract",
    "map_priority_to_neotask",
    "map_status_from_contract",
    "map_status_to_contract",
    "map_task_error",
    "normalize_contract_priority",
]
