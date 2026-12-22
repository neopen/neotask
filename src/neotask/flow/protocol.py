"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: protocol.py
@Description: NeoFlow ↔ NeoTask 共享契约消息构造与授权派发解析（Shared Contracts 0.4.0）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from neotask.contracts.helpenx import (
    CONTRACT_VERSION,
    HELPENX_META_KEY,
    HELPENX_RESERVED_DATA_KEYS,
    map_priority_to_neotask,
    normalize_contract_priority,
)
from neotask.flow.errors import FlowError

# 逻辑主题与 NeoFlow internal/protocol 保持一致；物理 Stream 由传输适配器映射。
TOPIC_RUNTIME_REGISTER = "in:runtime.register"
TOPIC_RUNTIME_HEARTBEAT = "in:runtime.heartbeat"
TOPIC_RUNTIME_INVENTORY = "in:runtime.inventory"
TOPIC_HEARTBEAT_ACK_OUT = "out:heartbeat.acknowledgement"
TOPIC_EXECUTION_ASSIGN_PREFIX = "out:execution.assign."
TOPIC_EXECUTION_CONTROL_PREFIX = "out:execution.control."
TOPIC_EXECUTION_ASSIGNMENT_IN = "in:execution.assignment"
TOPIC_EXECUTION_PROGRESS_IN = "in:execution.progress"
TOPIC_EXECUTION_RESULT_IN = "in:execution.result"
TOPIC_EXECUTION_CONTROL_IN = "in:execution.control"
TOPIC_EXECUTION_LEASE_RENEWAL_IN = "in:execution.lease.renewal"
TOPIC_EXECUTION_LEASE_RENEW_PREFIX = "out:execution.lease.renew."
TOPIC_EXECUTION_CHECKPOINT_IN = "in:execution.checkpoint"
TOPIC_EXECUTION_CHECKPOINT_ACK_PREFIX = "out:execution.checkpoint.acknowledgement."
TOPIC_EXECUTION_RECOVERY_DECISION_PREFIX = "out:execution.recovery.decision."

# 消息类型（Shared Contracts catalogs/message-types.yaml 与 NeoFlow protocol）。
TYPE_RUNTIME_REGISTER = "runtime.register"
TYPE_RUNTIME_HEARTBEAT = "runtime.heartbeat"
TYPE_HEARTBEAT_ACK = "heartbeat.acknowledgement"
TYPE_EXECUTION_ASSIGN = "execution.assign"
TYPE_EXECUTION_CANCEL = "execution.cancel"
TYPE_EXECUTION_PAUSE = "execution.pause"
TYPE_EXECUTION_RESUME = "execution.resume"
TYPE_ASSIGNMENT_ACCEPTED = "execution.assignment.accepted"
TYPE_ASSIGNMENT_REJECTED = "execution.assignment.rejected"
TYPE_EXECUTION_PROGRESS = "execution.progress"
TYPE_EXECUTION_SUCCEEDED = "execution.succeeded"
TYPE_EXECUTION_FAILED = "execution.failed"
TYPE_CONTROL_ACK = "control.acknowledgement"
TYPE_CONTROL_RESULT = "control.result"
TYPE_EXECUTION_INVENTORY = "execution.inventory.reported"
TYPE_LEASE_RENEWAL = "execution.lease.renewal"
TYPE_LEASE_RENEWED = "execution.lease.renew"
TYPE_CHECKPOINT_REPORTED = "execution.checkpoint.persisted"
TYPE_CHECKPOINT_ACK = "execution.checkpoint.acknowledged"

# 任务拒绝码（task-rejection / assignment-acknowledgement）。
REJECT_INVALID_TARGET = "INVALID_TARGET"
REJECT_INVALID_TASK = "INVALID_TASK"
REJECT_TASK_EXPIRED = "TASK_EXPIRED"
REJECT_CAPABILITY_MISMATCH = "CAPABILITY_MISMATCH"
REJECT_SANDBOX_UNAVAILABLE = "SANDBOX_UNAVAILABLE"
REJECT_UNSUPPORTED_TASK_TYPE = "UNSUPPORTED_TASK_TYPE"
REJECT_WORKER_UNAVAILABLE = "WORKER_UNAVAILABLE"
REJECT_CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"
REJECT_INTERNAL_ERROR = "INTERNAL_ERROR"

_TASK_TYPE_MAX_LENGTH = 64
_PROGRESS_STAGE_MAX_LENGTH = 128
_PROGRESS_MESSAGE_MAX_LENGTH = 2048


def utc_now_iso(timestamp: float | None = None) -> str:
    """把 epoch 秒或当前时刻格式化为 UTC RFC3339（Z 结尾）。"""
    moment = (
        datetime.fromtimestamp(float(timestamp), tz=timezone.utc)
        if timestamp is not None
        else datetime.now(timezone.utc)
    )
    return moment.isoformat().replace("+00:00", "Z")


def parse_utc_epoch(value: Any) -> float:
    """解析 ISO 8601 时间字符串为 epoch 秒；非法值抛 ValueError。"""
    if not isinstance(value, str) or not value:
        raise ValueError("time value must be a non-empty ISO 8601 string")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).timestamp()


def _require_mapping(name: str, value: Any) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be an object")
    return value


def _require_text(name: str, value: Any, *, max_length: int | None = None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    text = value.strip()
    if max_length is not None and len(text) > max_length:
        raise ValueError(f"{name} must be at most {max_length} characters")
    return text


def _require_int(name: str, value: Any, *, minimum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return value


class AssignmentError(FlowError):
    """授权派发校验失败，携带写回控制面的任务拒绝码。"""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(code, message or code)

    @property
    def rejection_code(self) -> str:
        return self.code


def build_capability_advertisement(
    *,
    worker_id: str,
    worker_instance_id: str,
    agent_id: str,
    agent_version: str,
    capability_types: Sequence[str],
    advertisement_id: str | None = None,
    advertisement_version: int = 1,
    reported_at: str | None = None,
    expires_at: str | None = None,
    replay_safety: str | None = None,
    edition: str | None = None,
) -> dict[str, Any]:
    """构造 capability-advertisement 载荷。"""
    worker_id = _require_text("worker_id", worker_id)
    worker_instance_id = _require_text("worker_instance_id", worker_instance_id)
    agent_id = _require_text("agent_id", agent_id)
    agent_version = _require_text("agent_version", agent_version, max_length=64)
    capabilities = [
        {"capability_type": _require_text("capability_type", item), "capability_version": "1.0.0"}
        for item in capability_types
    ]
    if not capabilities:
        raise ValueError("capability_types must not be empty")
    document: dict[str, Any] = {
        "advertisement_id": advertisement_id or f"advertisement-{worker_instance_id}-{agent_id}",
        "worker_id": worker_id,
        "worker_instance_id": worker_instance_id,
        "agent_id": agent_id,
        "agent_version": agent_version,
        "advertisement_version": _require_int(
            "advertisement_version", advertisement_version, minimum=1
        ),
        "capabilities": capabilities,
        "reported_at": reported_at or utc_now_iso(),
    }
    if expires_at:
        document["expires_at"] = expires_at
    if replay_safety:
        document["replay_safety"] = replay_safety
    if edition:
        document["edition"] = edition
    return document


def build_runtime_registration(
    *,
    registration_id: str,
    neotask_instance_id: str,
    worker_id: str,
    worker_instance_id: str,
    runtime_version: str,
    advertisements: Sequence[Mapping[str, Any]],
    registered_at: str | None = None,
    expires_at: str | None = None,
    contract_version: str = CONTRACT_VERSION,
    sandbox_support: Mapping[str, Any] | None = None,
    metadata: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造 runtime-registration 载荷（I-01）。"""
    if not advertisements:
        raise ValueError("advertisements must not be empty")
    document: dict[str, Any] = {
        "registration_id": _require_text("registration_id", registration_id),
        "contract_version": _require_text("contract_version", contract_version),
        "neotask_instance_id": _require_text("neotask_instance_id", neotask_instance_id),
        "worker_id": _require_text("worker_id", worker_id),
        "worker_instance_id": _require_text("worker_instance_id", worker_instance_id),
        "runtime_version": _require_text("runtime_version", runtime_version, max_length=64),
        "advertisements": [dict(item) for item in advertisements],
        "registered_at": registered_at or utc_now_iso(),
    }
    if expires_at:
        document["expires_at"] = expires_at
    if sandbox_support is not None:
        document["sandbox_support"] = dict(sandbox_support)
    if metadata:
        document["metadata"] = dict(metadata)
    return document


def build_worker_heartbeat(
    *,
    heartbeat_id: str,
    worker_id: str,
    worker_instance_id: str,
    sequence: int,
    worker_status: str = "READY",
    sent_at: str | None = None,
    active_execution_count: int | None = None,
    queued_execution_count: int | None = None,
    load_summary: Mapping[str, Any] | None = None,
    runtime_summary: Mapping[str, Any] | None = None,
    worker_version: str | None = None,
) -> dict[str, Any]:
    """构造 worker-heartbeat 载荷（I-02）。"""
    document: dict[str, Any] = {
        "heartbeat_id": _require_text("heartbeat_id", heartbeat_id),
        "subject_type": "WORKER_INSTANCE",
        "subject_id": _require_text("worker_instance_id", worker_instance_id),
        "sequence": _require_int("sequence", sequence, minimum=1),
        "sent_at": sent_at or utc_now_iso(),
        "worker_id": _require_text("worker_id", worker_id),
        "worker_instance_id": _require_text("worker_instance_id", worker_instance_id),
        "worker_status": _require_text("worker_status", worker_status),
    }
    if active_execution_count is not None:
        document["active_execution_count"] = _require_int(
            "active_execution_count", active_execution_count, minimum=0
        )
    if queued_execution_count is not None:
        document["queued_execution_count"] = _require_int(
            "queued_execution_count", queued_execution_count, minimum=0
        )
    if load_summary is not None:
        document["load_summary"] = dict(load_summary)
    if runtime_summary is not None:
        document["runtime_summary"] = dict(runtime_summary)
    if worker_version:
        document["worker_version"] = _require_text("worker_version", worker_version, max_length=128)
    return document


@dataclass(frozen=True)
class AssignmentDispatch:
    """已校验的 I-04 assignment-dispatch。"""

    assignment_id: str
    execution_id: str
    task_id: str
    node_execution_id: str
    lease_id: str
    fencing_token: int
    worker_id: str
    worker_instance_id: str
    neotask_instance_id: str | None
    attempt: int
    assignment: Mapping[str, Any]
    task: Mapping[str, Any]

    def submit_kwargs(self) -> dict[str, Any]:
        """把派发映射为 ``TaskPool.submit_async`` 参数。

        ``task_input`` 成为业务 ``data``，平台字段与授权代次写入
        ``data.__helpenx__``，供结果视图与出站事件原样回传（D11）。
        """
        task = self.task
        assignment = self.assignment
        task_input = _require_mapping("task.task_input", task.get("task_input"))
        reserved = sorted(set(task_input) & set(HELPENX_RESERVED_DATA_KEYS))
        if reserved:
            raise AssignmentError(
                REJECT_INVALID_TASK,
                f"task_input uses reserved keys: {', '.join(reserved)}",
            )

        meta: dict[str, Any] = {
            "contract_version": str(task.get("contract_version") or CONTRACT_VERSION),
            "task_id": self.task_id,
            "task_type": _require_text("task.task_type", task.get("task_type")),
            "task_origin": str(task.get("task_origin") or "NEOFLOW"),
            "workflow_id": _require_text("task.workflow_id", task.get("workflow_id")),
            "workflow_run_id": _require_text("task.workflow_run_id", task.get("workflow_run_id")),
            "node_id": _require_text("task.node_id", task.get("node_id")),
            "dispatch_id": _require_text("task.dispatch_id", task.get("dispatch_id")),
            "idempotency_key": _require_text(
                "task.idempotency_key", task.get("idempotency_key"), max_length=255
            ),
            "required_capabilities": list(task.get("required_capabilities") or []),
            "priority": normalize_contract_priority(task.get("priority")),
            "timeout_ms": _require_int("task.timeout_ms", task.get("timeout_ms"), minimum=1),
            "created_at": _require_text("task.created_at", task.get("created_at")),
            "execution_id": self.execution_id,
            "assignment_id": self.assignment_id,
            "assignment_generation": self.fencing_token,
            "assignment_attempt": self.attempt,
            "lease_id": self.lease_id,
            "fencing_token": self.fencing_token,
            "agent": {
                "agent_id": assignment.get("agent_id"),
                "agent_version": assignment.get("agent_version"),
            },
        }
        lease = assignment.get("lease")
        if isinstance(lease, Mapping):
            for source_key, meta_key in (
                ("issued_at", "lease_issued_at"),
                ("expires_at", "lease_expires_at"),
            ):
                value = lease.get(source_key)
                if isinstance(value, str) and value:
                    meta[meta_key] = value
            renew_count = lease.get("renew_count")
            if isinstance(renew_count, int) and not isinstance(renew_count, bool):
                meta["lease_renew_count"] = renew_count
        for key in (
            "workflow_version",
            "node_definition_version",
            "task_group",
            "execution_trust",
            "sandbox_policy",
            "recovery_context",
            "trace_context",
            "expires_at",
        ):
            if task.get(key) not in (None, ""):
                meta[key] = task[key]

        data = dict(task_input)
        data[HELPENX_META_KEY] = meta

        kwargs: dict[str, Any] = {
            "task_id": self.task_id,
            "data": data,
            "priority": map_priority_to_neotask(task.get("priority")),
            "ttl": max(1, math.ceil(int(task["timeout_ms"]) / 1000)),
            "task_type": meta["task_type"],
            "idempotency_key": meta["idempotency_key"],
        }
        task_group = task.get("task_group")
        if isinstance(task_group, str) and task_group:
            kwargs["group"] = task_group
        return kwargs


def parse_assignment_dispatch(
    payload: Any,
    *,
    worker_id: str | None = None,
    worker_instance_id: str | None = None,
    neotask_instance_id: str | None = None,
    supported_capabilities: Sequence[str] | None = None,
    now: float | None = None,
) -> AssignmentDispatch:
    """校验 I-04 assignment-dispatch 并返回可映射的授权对象。"""
    try:
        document = _require_mapping("assignment-dispatch", payload)
        assignment = _require_mapping("assignment", document.get("assignment"))
        task = _require_mapping("task", document.get("task"))
    except ValueError as exc:
        raise AssignmentError(REJECT_INVALID_TASK, str(exc)) from exc

    try:
        assignment_id = _require_text("assignment.assignment_id", assignment.get("assignment_id"))
        execution_id = _require_text("assignment.execution_id", assignment.get("execution_id"))
        task_id = _require_text("assignment.task_id", assignment.get("task_id"))
        node_execution_id = _require_text(
            "assignment.node_execution_id", assignment.get("node_execution_id")
        )
        _require_text("assignment.agent_id", assignment.get("agent_id"))
        _require_text("assignment.agent_version", assignment.get("agent_version"), max_length=128)
        attempt = _require_int("assignment.attempt", assignment.get("attempt"), minimum=1)
        target = _require_mapping("assignment.target", assignment.get("target"))
        target_worker_id = _require_text("assignment.target.worker_id", target.get("worker_id"))
        target_worker_instance_id = _require_text(
            "assignment.target.worker_instance_id", target.get("worker_instance_id")
        )
        target_neotask_instance_id = target.get("neotask_instance_id")
        if target_neotask_instance_id is not None:
            target_neotask_instance_id = _require_text(
                "assignment.target.neotask_instance_id", target_neotask_instance_id
            )
        lease = _require_mapping("assignment.lease", assignment.get("lease"))
        lease_id = _require_text("assignment.lease.lease_id", lease.get("lease_id"))
        lease_assignment_id = _require_text(
            "assignment.lease.assignment_id", lease.get("assignment_id")
        )
        fencing_token = _require_int(
            "assignment.lease.fencing_token", lease.get("fencing_token"), minimum=1
        )
        lease_status = _require_text("assignment.lease.lease_status", lease.get("lease_status"))
        accepted_deadline = parse_utc_epoch(assignment.get("accept_deadline_at"))
        lease_expires_at = parse_utc_epoch(lease.get("expires_at"))

        task_required = (
            "task_id",
            "contract_version",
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
        task_id_value = _require_text("task.task_id", task.get("task_id"))
        for key in task_required:
            if key not in task or task.get(key) is None:
                raise ValueError(f"task.{key} is required")
        task_type = _require_text(
            "task.task_type", task.get("task_type"), max_length=_TASK_TYPE_MAX_LENGTH
        )
        _require_mapping("task.task_input", task.get("task_input"))
        capabilities = task.get("required_capabilities")
        if not isinstance(capabilities, (list, tuple)):
            raise ValueError("task.required_capabilities must be an array")
        priority = _require_int("task.priority", task.get("priority"))
        if not 0 <= priority <= 100:
            raise ValueError("task.priority must be in 0..100")
        _require_int("task.timeout_ms", task.get("timeout_ms"), minimum=1)
        _require_text("task.dispatch_id", task.get("dispatch_id"))
        _require_text("task.idempotency_key", task.get("idempotency_key"), max_length=255)
        parse_utc_epoch(task.get("created_at"))
    except AssignmentError:
        raise
    except ValueError as exc:
        raise AssignmentError(REJECT_INVALID_TASK, str(exc)) from exc

    decided_at = time.time() if now is None else float(now)

    if task_id != task_id_value:
        raise AssignmentError(REJECT_INVALID_TASK, "assignment.task_id and task.task_id disagree")
    if lease_assignment_id != assignment_id:
        raise AssignmentError(REJECT_INVALID_TASK, "lease.assignment_id disagrees with assignment")
    if worker_id is not None and target_worker_id != worker_id:
        raise AssignmentError(REJECT_INVALID_TARGET, "worker_id does not match target")
    if worker_instance_id is not None and target_worker_instance_id != worker_instance_id:
        raise AssignmentError(REJECT_INVALID_TARGET, "worker_instance_id does not match target")
    if (
        neotask_instance_id is not None
        and target_neotask_instance_id is not None
        and target_neotask_instance_id != neotask_instance_id
    ):
        raise AssignmentError(REJECT_INVALID_TARGET, "neotask_instance_id does not match target")
    owner = lease.get("owner")
    if isinstance(owner, Mapping):
        if owner.get("worker_id") not in (None, "", target_worker_id):
            raise AssignmentError(REJECT_INVALID_TARGET, "lease owner worker_id mismatch")
        if owner.get("worker_instance_id") not in (None, "", target_worker_instance_id):
            raise AssignmentError(REJECT_INVALID_TARGET, "lease owner worker_instance_id mismatch")
    if lease_status != "ACTIVE":
        raise AssignmentError(REJECT_TASK_EXPIRED, f"lease status is {lease_status}")
    if lease_expires_at <= decided_at:
        raise AssignmentError(REJECT_TASK_EXPIRED, "lease has expired")
    if accepted_deadline <= decided_at:
        raise AssignmentError(REJECT_TASK_EXPIRED, "accept deadline has passed")

    expires_at = task.get("expires_at")
    if expires_at is not None:
        try:
            if parse_utc_epoch(expires_at) <= decided_at:
                raise AssignmentError(REJECT_TASK_EXPIRED, "task has expired")
        except AssignmentError:
            raise
        except ValueError as exc:
            raise AssignmentError(REJECT_INVALID_TASK, f"task.expires_at invalid: {exc}") from exc

    trust = task.get("execution_trust")
    if trust not in (None, "TRUSTED", "UNTRUSTED"):
        raise AssignmentError(REJECT_INVALID_TASK, "task.execution_trust is invalid")
    sandbox_policy = task.get("sandbox_policy")
    if trust == "UNTRUSTED" and not isinstance(sandbox_policy, Mapping):
        raise AssignmentError(REJECT_INVALID_TASK, "UNTRUSTED task must carry sandbox_policy")
    if isinstance(sandbox_policy, Mapping):
        raise AssignmentError(
            REJECT_SANDBOX_UNAVAILABLE,
            "sandbox execution is not available in this NeoTask runtime",
        )

    if supported_capabilities is not None:
        supported = set(supported_capabilities)
        required = {
            str(item.get("capability_type"))
            for item in capabilities
            if isinstance(item, Mapping) and item.get("capability_type")
        }
        assignment_requirements = assignment.get("capability_requirements") or []
        if isinstance(assignment_requirements, (list, tuple)):
            for item in assignment_requirements:
                if (
                    isinstance(item, Mapping)
                    and item.get("capability_type")
                    and not item.get("optional")
                ):
                    required.add(str(item["capability_type"]))
        missing = sorted(required - supported)
        if missing:
            raise AssignmentError(
                REJECT_CAPABILITY_MISMATCH,
                f"unsupported capabilities: {', '.join(missing)}",
            )
        if task_type not in supported:
            raise AssignmentError(
                REJECT_UNSUPPORTED_TASK_TYPE,
                f"unsupported task_type: {task_type}",
            )

    return AssignmentDispatch(
        assignment_id=assignment_id,
        execution_id=execution_id,
        task_id=task_id,
        node_execution_id=node_execution_id,
        lease_id=lease_id,
        fencing_token=fencing_token,
        worker_id=target_worker_id,
        worker_instance_id=target_worker_instance_id,
        neotask_instance_id=target_neotask_instance_id,
        attempt=attempt,
        assignment=dict(assignment),
        task=dict(task),
    )


def build_assignment_acknowledgement(
    dispatch: AssignmentDispatch,
    *,
    status: str,
    acknowledged_at: str | None = None,
    rejection_code: str | None = None,
    rejection_message: str | None = None,
) -> dict[str, Any]:
    """构造 assignment-acknowledgement 载荷（I-05）。"""
    if status not in ("ACCEPTED", "REJECTED"):
        raise ValueError("status must be ACCEPTED or REJECTED")
    document: dict[str, Any] = {
        "assignment_id": dispatch.assignment_id,
        "acknowledged_at": acknowledged_at or utc_now_iso(),
        "status": status,
        "worker_instance_id": dispatch.worker_instance_id,
        "fencing_token": dispatch.fencing_token,
    }
    if status == "REJECTED":
        document["rejection_code"] = rejection_code or REJECT_INTERNAL_ERROR
        if rejection_message:
            document["rejection_message"] = rejection_message[:2048]
    return document


def build_execution_progress_payload(event: Any) -> dict[str, Any]:
    """把 ``task.progress`` 出站事件映射为 execution-progress 载荷（I-08）。"""
    execution_id = getattr(event, "execution_id", None)
    if not execution_id:
        raise ValueError("progress event requires execution_id metadata")
    data = getattr(event, "data", None)
    raw = data if isinstance(data, Mapping) else {}
    try:
        progress = float(raw.get("progress", 0.0) or 0.0)
    except (TypeError, ValueError):
        progress = 0.0
    payload: dict[str, Any] = {
        "execution_id": str(execution_id),
        "task_id": str(event.task_id),
        "progress_percent": min(100.0, max(0.0, progress * 100.0)),
        "updated_at": utc_now_iso(raw.get("timestamp", event.timestamp)),
        "sequence": int(event.sequence),
    }
    message = raw.get("message")
    if isinstance(message, str) and message:
        payload["progress_message"] = message[:_PROGRESS_MESSAGE_MAX_LENGTH]
    step = raw.get("step")
    total_steps = raw.get("total_steps")
    if (
        isinstance(step, int)
        and not isinstance(step, bool)
        and isinstance(total_steps, int)
        and not isinstance(total_steps, bool)
        and step >= 1
        and total_steps >= step
    ):
        payload["progress_stage"] = f"step {step}/{total_steps}"[:_PROGRESS_STAGE_MAX_LENGTH]
    return payload


def build_execution_result_payload(event: Any) -> dict[str, Any]:
    """把终态任务事件映射为 execution-result 载荷（I-09）。"""
    execution_id = getattr(event, "execution_id", None)
    if not execution_id:
        raise ValueError("result event requires execution_id metadata")
    event_type = str(getattr(event, "event_type", ""))
    event_data = getattr(event, "data", None)
    reported_at = utc_now_iso(getattr(event, "timestamp", None))
    payload: dict[str, Any] = {
        "execution_id": str(execution_id),
        "task_id": str(event.task_id),
        "result_status": "SUCCEEDED",
        "reported_at": reported_at,
        "finished_at": reported_at,
    }
    if event_type == "task.completed":
        raw = event_data
        if (
            isinstance(raw, Mapping)
            and "result" in raw
            and "cost" in raw
            and raw.get("cost") is not None
            and len(raw) == 2
        ):
            raw = raw.get("result")
        if raw is None:
            result_data: dict[str, Any] = {}
        elif isinstance(raw, Mapping):
            result_data = dict(raw)
        else:
            result_data = {"value": raw}
        payload["result_data"] = result_data
        return payload

    if event_type not in ("task.failed", "task.cancelled"):
        raise ValueError(f"unsupported result event type: {event_type}")

    data = event_data if isinstance(event_data, Mapping) else {}
    error_info = data.get("error_info")
    info = error_info if isinstance(error_info, Mapping) else {}
    cancelled = event_type == "task.cancelled"
    code = str(info.get("code") or ("TASK_CANCELLED" if cancelled else "HANDLER_ERROR"))
    message = str(
        info.get("message")
        or data.get("error")
        or data.get("reason")
        or ("task cancelled" if cancelled else "task failed")
    )
    retryable = bool(info.get("retryable", False)) if not cancelled else False
    payload["result_status"] = "FAILED"
    payload["error"] = {
        "error_code": code[:128],
        "error_message": message[:4096],
        "retryable": retryable,
    }
    return payload


def build_lease_renewal_payload(
    *,
    renewal_id: str,
    lease_id: str,
    assignment_id: str,
    fencing_token: int,
    worker_instance_id: str,
    neotask_instance_id: str | None = None,
    requested_at: str | None = None,
    requested_expires_at: str,
) -> dict[str, Any]:
    """构造 lease-renewal 载荷（I-06）。"""
    document: dict[str, Any] = {
        "renewal_id": _require_text("renewal_id", renewal_id),
        "lease_id": _require_text("lease_id", lease_id),
        "assignment_id": _require_text("assignment_id", assignment_id),
        "fencing_token": _require_int("fencing_token", fencing_token, minimum=1),
        "worker_instance_id": _require_text("worker_instance_id", worker_instance_id),
        "requested_at": requested_at or utc_now_iso(),
        "requested_expires_at": _require_text("requested_expires_at", requested_expires_at),
    }
    if neotask_instance_id:
        document["neotask_instance_id"] = _require_text(
            "neotask_instance_id", neotask_instance_id
        )
    parse_utc_epoch(document["requested_at"])
    parse_utc_epoch(document["requested_expires_at"])
    return document


def build_checkpoint_payload(
    *,
    checkpoint_id: str,
    execution_id: str,
    assignment_id: str,
    fencing_token: int,
    sequence: int,
    state_version: int,
    resource: Mapping[str, Any],
    created_at: str | None = None,
    trace_context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造 checkpoint 上报载荷（I-16）。"""
    resource_doc = _require_mapping("resource", resource)
    _require_text("resource.resource_id", resource_doc.get("resource_id"))
    _require_text("resource.resource_type", resource_doc.get("resource_type"))
    document: dict[str, Any] = {
        "checkpoint_id": _require_text("checkpoint_id", checkpoint_id),
        "execution_id": _require_text("execution_id", execution_id),
        "assignment_id": _require_text("assignment_id", assignment_id),
        "fencing_token": _require_int("fencing_token", fencing_token, minimum=1),
        "sequence": _require_int("sequence", sequence, minimum=1),
        "state_version": _require_int("state_version", state_version, minimum=0),
        "resource": dict(resource_doc),
        "created_at": created_at or utc_now_iso(),
    }
    parse_utc_epoch(document["created_at"])
    if isinstance(trace_context, Mapping):
        trace_id = trace_context.get("trace_id")
        if isinstance(trace_id, str) and trace_id:
            trace: dict[str, Any] = {"trace_id": trace_id}
            span_id = trace_context.get("span_id")
            if isinstance(span_id, str) and span_id:
                trace["span_id"] = span_id
            parent_span_id = trace_context.get("parent_span_id")
            if isinstance(parent_span_id, str) and parent_span_id:
                trace["parent_span_id"] = parent_span_id
            document["trace_context"] = trace
    return document


def build_inventory_payload(
    *,
    inventory_id: str,
    worker_instance_id: str,
    executions: Sequence[Mapping[str, Any]],
    neotask_instance_id: str | None = None,
    reported_at: str | None = None,
    trace_context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造 execution-inventory 载荷（I-20）。"""
    entries: list[dict[str, Any]] = []
    for item in executions:
        entry = _require_mapping("executions[]", item)
        normalized: dict[str, Any] = {
            "task_id": _require_text("entry.task_id", entry.get("task_id")),
            "execution_id": _require_text("entry.execution_id", entry.get("execution_id")),
            "assignment_id": _require_text("entry.assignment_id", entry.get("assignment_id")),
            "fencing_token": _require_int(
                "entry.fencing_token", entry.get("fencing_token"), minimum=1
            ),
            "state": _require_text("entry.state", entry.get("state")),
        }
        for key in ("checkpoint_id", "message", "updated_at"):
            value = entry.get(key)
            if isinstance(value, str) and value:
                normalized[key] = value
        entries.append(normalized)
    document: dict[str, Any] = {
        "inventory_id": _require_text("inventory_id", inventory_id),
        "worker_instance_id": _require_text("worker_instance_id", worker_instance_id),
        "reported_at": reported_at or utc_now_iso(),
        "executions": entries,
    }
    if neotask_instance_id:
        document["neotask_instance_id"] = _require_text(
            "neotask_instance_id", neotask_instance_id
        )
    parse_utc_epoch(document["reported_at"])
    if isinstance(trace_context, Mapping):
        trace_id = trace_context.get("trace_id")
        if isinstance(trace_id, str) and trace_id:
            document["trace_context"] = {"trace_id": trace_id}
    return document
