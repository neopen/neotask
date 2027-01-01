"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: task_fields.py
@Description: v1.7 提交字段校验与归一化
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import json
import math
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from neotask.common.error_codes import TaskErrorCode
from neotask.common.exceptions import InvalidTaskFieldError
from neotask.models.idempotency import IDEMPOTENCY_KEY_MAX_LENGTH
from neotask.models.retry import RetryPolicy

TASK_TYPE_MAX_LENGTH = 64
BATCH_ID_MAX_LENGTH = 128
SESSION_ID_MAX_LENGTH = 128
AGENT_ID_MAX_LENGTH = 256
AGENT_VERSION_MAX_LENGTH = 128
BUDGET_SCOPE_ID_MAX_LENGTH = 128
TAG_MAX_LENGTH = 64
TAGS_MAX_COUNT = 16
METADATA_MAX_BYTES = 16 * 1024
METADATA_KEY_MAX_LENGTH = 64
EXECUTOR_OPTIONS_MAX_BYTES = 64 * 1024
#: ttl 结果保留期上限：SQLite/Redis 均以有符号 64 位整型存储
TTL_MAX = 2**63 - 1
CHECKPOINT_ROLLBACK_REASON_MAX_LENGTH = 1024


def _normalize_text(field: str, value: Optional[str], max_length: int) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise InvalidTaskFieldError(field, "must be a string")
    if len(value) > max_length:
        raise InvalidTaskFieldError(field, f"must be at most {max_length} characters")
    return value


def normalize_tags(tags: Optional[Iterable[str]]) -> List[str]:
    """去重并保留首次出现顺序；空标签被丢弃。"""
    if tags is None:
        return []
    if isinstance(tags, (str, bytes)):
        raise InvalidTaskFieldError("tags", "must be a sequence of strings")
    normalized: List[str] = []
    seen = set()
    for tag in tags:
        if not isinstance(tag, str):
            raise InvalidTaskFieldError("tags", "each tag must be a string")
        text = tag.strip()
        if not text:
            continue
        if len(text) > TAG_MAX_LENGTH:
            raise InvalidTaskFieldError(
                "tags", f"each tag must be at most {TAG_MAX_LENGTH} characters"
            )
        if text in seen:
            continue
        seen.add(text)
        normalized.append(text)
    if len(normalized) > TAGS_MAX_COUNT:
        raise InvalidTaskFieldError("tags", f"at most {TAGS_MAX_COUNT} tags are allowed")
    return normalized


def normalize_metadata(metadata: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """校验元数据可 JSON 序列化且不超过 16 KiB。"""
    if metadata is None:
        return {}
    if not isinstance(metadata, Mapping):
        raise InvalidTaskFieldError("metadata", "must be a JSON object")
    normalized: Dict[str, Any] = {}
    for key, value in metadata.items():
        if not isinstance(key, str) or not key:
            raise InvalidTaskFieldError("metadata", "keys must be non-empty strings")
        if len(key) > METADATA_KEY_MAX_LENGTH:
            raise InvalidTaskFieldError(
                "metadata",
                f"keys must be at most {METADATA_KEY_MAX_LENGTH} characters",
            )
        normalized[key] = value
    try:
        encoded = json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise InvalidTaskFieldError("metadata", f"must be JSON serializable ({exc})") from exc
    if len(encoded) > METADATA_MAX_BYTES:
        raise InvalidTaskFieldError(
            "metadata", f"serialized size exceeds {METADATA_MAX_BYTES} bytes"
        )
    return normalized


def resolve_group_alias(
    group: Optional[str],
    rate_limit_key: Optional[str],
) -> Optional[str]:
    """把 ``rate_limit_key`` 归一化为 ``group``；两者冲突时拒绝。"""
    if rate_limit_key is None:
        return group
    if not isinstance(rate_limit_key, str) or not rate_limit_key.strip():
        raise InvalidTaskFieldError(
            "rate_limit_key", "must be a non-empty string"
        )
    if group is not None and group != rate_limit_key:
        raise InvalidTaskFieldError(
            "rate_limit_key", "conflicts with group"
        )
    return rate_limit_key


PARENT_TRIGGERS = ("none", "success")


def resolve_parent_trigger(
    parent_task_id: Optional[str] = None,
    parent_trigger: Optional[str] = None,
    depends_on: Optional[str] = None,
) -> tuple:
    """归一化父依赖参数，``depends_on`` 等价于父链接 + ``parent_trigger="success"``。

    Returns:
        ``(parent_task_id, parent_trigger)``
    """
    if depends_on is not None:
        if not isinstance(depends_on, str) or not depends_on.strip():
            raise InvalidTaskFieldError(
                "depends_on", "must be a non-empty string"
            )
        depends_on = depends_on.strip()
        if parent_task_id is not None and parent_task_id != depends_on:
            raise InvalidTaskFieldError(
                "depends_on", "conflicts with parent_task_id"
            )
        if parent_trigger is not None and parent_trigger != "success":
            raise InvalidTaskFieldError(
                "depends_on", "conflicts with parent_trigger"
            )
        parent_task_id = depends_on
        parent_trigger = "success"

    trigger = parent_trigger or "none"
    if trigger not in PARENT_TRIGGERS:
        raise InvalidTaskFieldError(
            "parent_trigger", "must be one of: none, success"
        )
    if parent_task_id is not None:
        if not isinstance(parent_task_id, str) or not parent_task_id.strip():
            raise InvalidTaskFieldError(
                "parent_task_id", "must be a non-empty string"
            )
        parent_task_id = parent_task_id.strip()
    if trigger == "success" and not parent_task_id:
        raise InvalidTaskFieldError(
            "parent_task_id", "is required when parent_trigger='success'"
        )
    return parent_task_id, trigger


def normalize_retry_policy(
    max_retries: Optional[int],
    retry_delay: Optional[float],
) -> tuple:
    if max_retries is not None:
        if isinstance(max_retries, bool) or not isinstance(max_retries, int):
            raise InvalidTaskFieldError("max_retries", "must be an integer")
        if max_retries < 0:
            raise InvalidTaskFieldError("max_retries", "must be >= 0")
    if retry_delay is not None:
        if isinstance(retry_delay, bool) or not isinstance(retry_delay, (int, float)):
            raise InvalidTaskFieldError("retry_delay", "must be a number")
        if retry_delay < 0:
            raise InvalidTaskFieldError("retry_delay", "must be >= 0")
        retry_delay = float(retry_delay)
    return max_retries, retry_delay


def normalize_budget_fields(
    max_cost: Optional[float],
    max_tokens: Optional[int],
    *,
    cost_field: str = "max_cost",
    tokens_field: str = "max_tokens",
) -> Dict[str, Any]:
    """校验预算上限：非负、有限；布尔值拒绝。None 表示不限。"""
    normalized_cost: Optional[float] = max_cost
    if max_cost is not None:
        if isinstance(max_cost, bool) or not isinstance(max_cost, (int, float)):
            raise InvalidTaskFieldError(cost_field, "must be a number")
        normalized_cost = float(max_cost)
        if not math.isfinite(normalized_cost):
            raise InvalidTaskFieldError(cost_field, "must be finite")
        if normalized_cost < 0:
            raise InvalidTaskFieldError(cost_field, "must be >= 0")
    normalized_tokens: Optional[int] = max_tokens
    if max_tokens is not None:
        if isinstance(max_tokens, bool) or not isinstance(max_tokens, int):
            raise InvalidTaskFieldError(tokens_field, "must be an integer")
        if max_tokens < 0:
            raise InvalidTaskFieldError(tokens_field, "must be >= 0")
    return {"max_cost": normalized_cost, "max_tokens": normalized_tokens}


def normalize_budget_scope_fields(
    budget_scope_id: Optional[str],
    budget_scope_max_cost: Optional[float],
    budget_scope_max_tokens: Optional[int],
) -> Dict[str, Any]:
    """校验预算作用域字段；设置域上限时必须同时提供非空 ``budget_scope_id``。"""
    scope_id = _normalize_text(
        "budget_scope_id", budget_scope_id, BUDGET_SCOPE_ID_MAX_LENGTH
    )
    limits = normalize_budget_fields(
        budget_scope_max_cost,
        budget_scope_max_tokens,
        cost_field="budget_scope_max_cost",
        tokens_field="budget_scope_max_tokens",
    )
    if not scope_id and (
        limits["max_cost"] is not None or limits["max_tokens"] is not None
    ):
        raise InvalidTaskFieldError(
            "budget_scope_id",
            "is required when budget scope limits are set",
        )
    return {
        "budget_scope_id": scope_id,
        "budget_scope_max_cost": limits["max_cost"],
        "budget_scope_max_tokens": limits["max_tokens"],
    }


def _coerce_retry_policy(retry_policy: Any) -> Optional[RetryPolicy]:
    if retry_policy is None:
        return None
    if isinstance(retry_policy, RetryPolicy):
        return retry_policy
    if not isinstance(retry_policy, Mapping):
        raise InvalidTaskFieldError(
            "retry_policy", "must be a RetryPolicy or a mapping"
        )
    allowed = {"max_retries", "delay", "backoff", "max_delay"}
    unknown = sorted(set(retry_policy) - allowed)
    if unknown:
        raise InvalidTaskFieldError(
            "retry_policy", f"unsupported keys: {unknown}"
        )
    return RetryPolicy(**retry_policy)


def normalize_executor_options(
    options: Optional[Mapping[str, Any]],
) -> Optional[Dict[str, Any]]:
    """校验执行器透传选项可 JSON 序列化且不超过上限；空对象归一化为 None。"""
    if options is None:
        return None
    if not isinstance(options, Mapping):
        raise InvalidTaskFieldError("executor_options", "must be a JSON object")
    normalized = dict(options)
    if not normalized:
        return None
    try:
        encoded = json.dumps(
            normalized, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise InvalidTaskFieldError(
            "executor_options", f"must be JSON serializable ({exc})"
        ) from exc
    if len(encoded) > EXECUTOR_OPTIONS_MAX_BYTES:
        raise InvalidTaskFieldError(
            "executor_options",
            f"serialized size exceeds {EXECUTOR_OPTIONS_MAX_BYTES} bytes",
        )
    return normalized


def normalize_task_data(data: Any) -> Dict[str, Any]:
    """校验任务输入是 JSON 对象：Mapping、字符串 key 且值可 JSON 序列化。

    返回浅拷贝；非法输入统一抛 ``InvalidTaskFieldError("data")``，避免把
    序列化失败以裸 ``TypeError`` 抛给调用方，也避免整型 key 在不同后端
    （内存保留、SQLite 落盘后被改写）间产生不一致。
    """
    if not isinstance(data, Mapping):
        raise InvalidTaskFieldError("data", "must be a JSON object")
    normalized = dict(data)
    if not all(isinstance(key, str) for key in normalized):
        raise InvalidTaskFieldError("data", "keys must be strings")
    try:
        json.dumps(normalized)
    except (TypeError, ValueError) as exc:
        raise InvalidTaskFieldError(
            "data", f"must be JSON serializable ({exc})"
        ) from exc
    return normalized


def normalize_ttl(ttl: Any) -> int:
    """校验结果保留期：必须是非 bool 的正整数，且不超过 64 位整型上限。"""
    if isinstance(ttl, bool) or not isinstance(ttl, int):
        raise InvalidTaskFieldError("ttl", "must be an integer > 0")
    if ttl <= 0:
        raise InvalidTaskFieldError("ttl", "must be > 0")
    if ttl > TTL_MAX:
        raise InvalidTaskFieldError("ttl", f"must be at most {TTL_MAX}")
    return ttl


def normalize_submission_fields(
    *,
    task_type: Optional[str] = None,
    batch_id: Optional[str] = None,
    session_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    agent_version: Optional[str] = None,
    tags: Optional[Iterable[str]] = None,
    metadata: Optional[Mapping[str, Any]] = None,
    max_retries: Optional[int] = None,
    retry_delay: Optional[float] = None,
    executor_options: Optional[Mapping[str, Any]] = None,
    retry_policy: Optional[Any] = None,
    max_cost: Optional[float] = None,
    max_tokens: Optional[int] = None,
    budget_scope_id: Optional[str] = None,
    budget_scope_max_cost: Optional[float] = None,
    budget_scope_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    """一次性归一化 v1.7 / v1.8 / v1.11 / v1.13 / v1.14 提交字段；任一字段非法即抛 ``InvalidTaskFieldError``。"""
    normalized_retries, normalized_delay = normalize_retry_policy(max_retries, retry_delay)
    budget = normalize_budget_fields(max_cost, max_tokens)
    scope = normalize_budget_scope_fields(
        budget_scope_id, budget_scope_max_cost, budget_scope_max_tokens
    )
    policy = _coerce_retry_policy(retry_policy)
    retry_backoff = ""
    retry_max_delay = None
    if policy is not None:
        if (
            normalized_retries is not None
            and policy.max_retries is not None
            and normalized_retries != policy.max_retries
        ):
            raise InvalidTaskFieldError(
                "max_retries", "conflicts with retry_policy"
            )
        if (
            normalized_delay is not None
            and policy.delay is not None
            and normalized_delay != policy.delay
        ):
            raise InvalidTaskFieldError(
                "retry_delay", "conflicts with retry_policy"
            )
        if normalized_retries is None:
            normalized_retries = policy.max_retries
        if normalized_delay is None:
            normalized_delay = policy.delay
        # 线性退避是既有默认行为，落库保持空串以兼容 1.10 幂等摘要
        if policy.backoff != "linear":
            retry_backoff = policy.backoff
        retry_max_delay = policy.max_delay
    return {
        "task_type": _normalize_text("task_type", task_type, TASK_TYPE_MAX_LENGTH),
        "batch_id": _normalize_text("batch_id", batch_id, BATCH_ID_MAX_LENGTH),
        "session_id": _normalize_text("session_id", session_id, SESSION_ID_MAX_LENGTH),
        "agent_id": _normalize_text("agent_id", agent_id, AGENT_ID_MAX_LENGTH),
        "agent_version": _normalize_text(
            "agent_version", agent_version, AGENT_VERSION_MAX_LENGTH
        ),
        "tags": normalize_tags(tags),
        "metadata": normalize_metadata(metadata),
        "max_retries": normalized_retries,
        "retry_delay": normalized_delay,
        "retry_backoff": retry_backoff,
        "retry_max_delay": retry_max_delay,
        "executor_options": normalize_executor_options(executor_options),
        "max_cost": budget["max_cost"],
        "max_tokens": budget["max_tokens"],
        "budget_scope_id": scope["budget_scope_id"],
        "budget_scope_max_cost": scope["budget_scope_max_cost"],
        "budget_scope_max_tokens": scope["budget_scope_max_tokens"],
    }


BATCH_ENTRY_FIELDS = frozenset({
    "data", "priority", "ttl", "task_type", "batch_id", "session_id",
    "agent_id", "agent_version",
    "tags", "metadata",
    "max_retries", "retry_delay", "retry_policy", "executor_options",
    "max_cost", "max_tokens",
})


def split_batch_entry(
    entry: Any,
) -> Tuple[bool, Any, Optional[Dict[str, Any]]]:
    """识别批量提交中的结构化条目。

    为兼容既有「条目即 task.data」的用法，仅当条目含 ``data`` 映射且包含
    ``max_cost`` / ``max_tokens`` 时才按结构化条目解析；其余条目保持原样。
    """
    if (
            isinstance(entry, Mapping)
            and isinstance(entry.get("data"), Mapping)
            and ("max_cost" in entry or "max_tokens" in entry)
    ):
        unknown = sorted(set(entry) - BATCH_ENTRY_FIELDS)
        if unknown:
            raise InvalidTaskFieldError(
                "batch_entry", f"unsupported keys: {unknown}"
            )
        return True, dict(entry["data"]), dict(entry)
    return False, entry, None


def normalize_checkpoint_rollback_reason(reason: Optional[str]) -> str:
    """校验并归一化 checkpoint 回退原因；None 归一化为空串。"""
    if reason is None:
        return ""
    if not isinstance(reason, str):
        raise InvalidTaskFieldError("rollback_reason", "must be a string")
    if len(reason) > CHECKPOINT_ROLLBACK_REASON_MAX_LENGTH:
        raise InvalidTaskFieldError(
            "rollback_reason",
            f"must be at most {CHECKPOINT_ROLLBACK_REASON_MAX_LENGTH} characters",
        )
    return reason


def validate_idempotency_key(key: Optional[str]) -> Optional[str]:
    """校验幂等键；None 表示未启用幂等。"""
    if key is None:
        return None
    if not isinstance(key, str):
        raise InvalidTaskFieldError(
            "idempotency_key",
            "must be a string",
            code=TaskErrorCode.IDEMPOTENCY_KEY_INVALID,
        )
    if not key or len(key) > IDEMPOTENCY_KEY_MAX_LENGTH:
        raise InvalidTaskFieldError(
            "idempotency_key",
            f"must contain 1..{IDEMPOTENCY_KEY_MAX_LENGTH} characters",
            code=TaskErrorCode.IDEMPOTENCY_KEY_INVALID,
        )
    return key
