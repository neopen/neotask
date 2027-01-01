"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: idempotency.py
@Description: v1.7 幂等提交记录与参数摘要
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional

#: 幂等键最大长度（字符）
IDEMPOTENCY_KEY_MAX_LENGTH = 255

#: 摘要版本前缀；算法调整时提升为 ``v2:``，不与旧摘要静默互通
_DIGEST_VERSION = "v1"


def canonical_json(value: Any) -> str:
    """规范化 JSON：键排序、紧凑分隔符；用于摘要与索引值比较"""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


def build_request_digest(payload: Mapping[str, Any]) -> str:
    """对提交参数计算 ``v1:sha256:<hex>`` 摘要"""
    canonical = canonical_json(dict(payload))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return f"{_DIGEST_VERSION}:sha256:{digest}"


def build_submit_payload(
    *,
    data: Any,
    priority: int,
    delay: float,
    ttl: int,
    task_group: Optional[str],
    parent_task_id: Optional[str],
    task_type: Optional[str],
    batch_id: Optional[str],
    tags: Optional[Any],
    session_id: Optional[str] = None,
    agent_id: Optional[str] = None,
    agent_version: Optional[str] = None,
    metadata: Optional[Mapping[str, Any]],
    max_retries: Optional[int],
    retry_delay: Optional[float],
    resume_from_checkpoint: bool = False,
    task_id: Optional[str] = None,
    executor_options: Optional[Mapping[str, Any]] = None,
    parent_trigger: Optional[str] = None,
    retry_backoff: Optional[str] = None,
    retry_max_delay: Optional[float] = None,
    max_cost: Optional[float] = None,
    max_tokens: Optional[int] = None,
    budget_scope_id: Optional[str] = None,
    budget_scope_max_cost: Optional[float] = None,
    budget_scope_max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    """幂等摘要的规范载荷（契约第 4.1 节）。

    标签按去重排序后参与摘要（集合语义）；metadata 由规范化 JSON 排序键值；
    显式 ``task_id`` 参与摘要，自动生成的 ID 不影响摘要。
    """
    payload: Dict[str, Any] = {
        "data": data,
        "priority": int(priority),
        "delay": float(delay),
        "ttl": int(ttl),
        "task_group": task_group or "",
        "parent_task_id": parent_task_id or "",
        "task_type": task_type or "",
        "batch_id": batch_id or "",
        "tags": sorted(set(tags or ())),
        "metadata": dict(metadata or {}),
        "max_retries": max_retries,
        "retry_delay": retry_delay,
        "resume_from_checkpoint": bool(resume_from_checkpoint),
        "task_id": task_id,
        "executor_options": dict(executor_options or {}),
    }
    # 仅非默认值参与摘要：1.10 及以前提交的 none 任务摘要保持不变，
    # 升级后旧幂等记录仍可命中。
    if parent_trigger and parent_trigger != "none":
        payload["parent_trigger"] = parent_trigger
    if retry_backoff:
        payload["retry_backoff"] = retry_backoff
    if retry_max_delay is not None:
        payload["retry_max_delay"] = float(retry_max_delay)
    if max_cost is not None:
        payload["max_cost"] = float(max_cost)
    if max_tokens is not None:
        payload["max_tokens"] = int(max_tokens)
    if session_id:
        payload["session_id"] = session_id
    if agent_id:
        payload["agent_id"] = agent_id
    if agent_version:
        payload["agent_version"] = agent_version
    if budget_scope_id:
        payload["budget_scope_id"] = budget_scope_id
    if budget_scope_max_cost is not None:
        payload["budget_scope_max_cost"] = float(budget_scope_max_cost)
    if budget_scope_max_tokens is not None:
        payload["budget_scope_max_tokens"] = int(budget_scope_max_tokens)
    return payload


@dataclass(frozen=True)
class IdempotencyRecord:
    """幂等记录：与 ``task_id`` 解耦，作用域为当前 NeoTask 存储。

    内部时间使用 epoch 秒，对外 ``to_dict()`` 输出带时区的 ISO 8601。
    """

    idempotency_key: str
    task_id: str
    request_digest: str
    created_at: float
    expires_at: float

    def is_expired(self, now: Optional[float] = None) -> bool:
        current = datetime.now(timezone.utc).timestamp() if now is None else now
        return current >= self.expires_at

    def to_dict(self) -> Dict[str, Any]:
        """契约中的公开结构（ISO 8601 时间）"""
        return {
            "idempotency_key": self.idempotency_key,
            "task_id": self.task_id,
            "request_digest": self.request_digest,
            "created_at": datetime.fromtimestamp(self.created_at, timezone.utc).isoformat(),
            "expires_at": datetime.fromtimestamp(self.expires_at, timezone.utc).isoformat(),
        }

    def to_storage_dict(self) -> Dict[str, Any]:
        """存储内结构（epoch 秒，便于 Redis/SQLite 直接比较）"""
        return {
            "idempotency_key": self.idempotency_key,
            "task_id": self.task_id,
            "request_digest": self.request_digest,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
        }

    @classmethod
    def from_storage(cls, payload: Mapping[str, Any]) -> "IdempotencyRecord":
        return cls(
            idempotency_key=str(payload["idempotency_key"]),
            task_id=str(payload["task_id"]),
            request_digest=str(payload["request_digest"]),
            created_at=float(payload["created_at"]),
            expires_at=float(payload["expires_at"]),
        )


class IdempotencySubmitStatus:
    """幂等提交的存储层结果码。"""

    CREATED = "created"
    DUPLICATE = "duplicate"
    CONFLICT = "conflict"
    FULL = "full"


@dataclass(frozen=True)
class IdempotencySubmitResult:
    """原子幂等提交结果；``task_id`` 在冲突时为空串。"""

    status: str
    task_id: str = ""

    @property
    def created(self) -> bool:
        return self.status == IdempotencySubmitStatus.CREATED

    @property
    def duplicate(self) -> bool:
        return self.status == IdempotencySubmitStatus.DUPLICATE

    @property
    def conflict(self) -> bool:
        return self.status == IdempotencySubmitStatus.CONFLICT

    @property
    def queue_full(self) -> bool:
        return self.status == IdempotencySubmitStatus.FULL
