"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: mapping.py
@Description: 契约 §6 任务 JSON → submit_async 参数映射、入站信封校验与错误分类
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping

from neotask.common.exceptions import (
    IdempotencyConflictError,
    InvalidPriorityError,
    InvalidTaskFieldError,
    ParentTaskNotFoundError,
    ParentTaskNotSuccessError,
    QueueFullError,
    TaskAlreadyExistsError,
    UnknownGroupError,
    UnsupportedFeatureError,
)
from neotask.flow.errors import InboundErrorCode, InboundValidationError
from neotask.models.task_fields import validate_idempotency_key

SUPPORTED_SCHEMA_VERSION = 1
SUPPORTED_MESSAGE_TYPES = (
    "task.submit",
    "control.cancel",
    "control.pause",
    "control.resume",
)

_BACKOFF_MODES = ("fixed", "linear", "exponential")


@dataclass(frozen=True)
class ValidatedEnvelope:
    """通过校验的入站信封（契约 §12.2）。"""

    message_id: str
    message_type: str
    schema_version: int
    sent_at: float
    trace_id: str | None = None
    partition_key: str | None = None
    idempotency_key: str | None = None
    task: Mapping[str, Any] | None = None
    control: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class SubmitErrorDisposition:
    """提交失败时的入站处置分类（C3 消费组件按此 ack / 重试 / 死信）。"""

    ack: bool
    error_code: str | None = None
    audit: bool = False
    retryable: bool = False
    dead_letter: bool = False


def decode_message_body(body: str | bytes) -> Any:
    """解码入站原始负载；非法 UTF-8 或 JSON 抛 ``SCHEMA_INVALID``。"""
    try:
        text = body.decode("utf-8") if isinstance(body, bytes) else body
    except (UnicodeDecodeError, AttributeError) as exc:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, "message body is not valid UTF-8"
        ) from exc
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError) as exc:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, "message body is not valid JSON"
        ) from exc


def validate_envelope(document: Any) -> ValidatedEnvelope:
    """校验注入站信封字段并返回规范化结果。"""
    if not isinstance(document, Mapping):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, "envelope must be a JSON object"
        )

    message_id = document.get("message_id")
    if not isinstance(message_id, str) or not message_id:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "message_id must be a non-empty string",
        )

    message_type = document.get("message_type")
    if not isinstance(message_type, str) or not message_type:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "message_type must be a non-empty string",
        )
    if message_type not in SUPPORTED_MESSAGE_TYPES:
        raise InboundValidationError(
            InboundErrorCode.CONTROL_UNSUPPORTED,
            f"unsupported message_type: {message_type}",
        )

    schema_version = document.get("schema_version")
    if isinstance(schema_version, bool) or not isinstance(schema_version, int):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "schema_version must be an integer",
        )
    if schema_version != SUPPORTED_SCHEMA_VERSION:
        raise InboundValidationError(
            InboundErrorCode.UNSUPPORTED_VERSION,
            f"unsupported schema_version: {schema_version}",
        )

    sent_at = document.get("sent_at")
    if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "sent_at must be an epoch number",
        )

    trace_id = document.get("trace_id")
    if trace_id is not None and not isinstance(trace_id, str):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, "trace_id must be a string or null"
        )
    partition_key = document.get("partition_key")
    if partition_key is not None and not isinstance(partition_key, str):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "partition_key must be a string or null",
        )
    idempotency_key = _validate_envelope_idempotency_key(
        document.get("idempotency_key")
    )

    task: Mapping[str, Any] | None = None
    control: Mapping[str, Any] | None = None
    if message_type == "task.submit":
        raw_task = document.get("task")
        if not isinstance(raw_task, Mapping):
            raise InboundValidationError(
                InboundErrorCode.SCHEMA_INVALID,
                "task.submit requires a task object",
            )
        task = raw_task
    else:
        raw_control = document.get("control")
        if not isinstance(raw_control, Mapping):
            raise InboundValidationError(
                InboundErrorCode.SCHEMA_INVALID,
                f"{message_type} requires a control object",
            )
        if message_type == "control.cancel":
            control_task_id = raw_control.get("task_id")
            if not isinstance(control_task_id, str) or not control_task_id:
                raise InboundValidationError(
                    InboundErrorCode.SCHEMA_INVALID,
                    "control.cancel requires a non-empty task_id",
                )
        elif raw_control.get("task_id") not in (None, ""):
            control_task_id = raw_control.get("task_id")
            if not isinstance(control_task_id, str):
                raise InboundValidationError(
                    InboundErrorCode.SCHEMA_INVALID,
                    f"{message_type} task_id must be a string",
                )
        control = raw_control

    return ValidatedEnvelope(
        message_id=message_id,
        message_type=message_type,
        schema_version=schema_version,
        sent_at=float(sent_at),
        trace_id=trace_id,
        partition_key=partition_key,
        idempotency_key=idempotency_key,
        task=task,
        control=control,
    )


def _validate_envelope_idempotency_key(value: Any) -> str | None:
    try:
        return validate_idempotency_key(value)
    except InvalidTaskFieldError as exc:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, str(exc)
        ) from exc


def build_submit_kwargs(
    task_json: Mapping[str, Any],
    *,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """把契约 §6 任务 JSON 映射为 ``TaskPool.submit_async`` 参数。

    只读字段与未知字段忽略；返回的字典可直接作为
    ``await pool.submit_async(**kwargs)`` 的关键字参数。
    """
    if not isinstance(task_json, Mapping):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, "task must be a JSON object"
        )

    task_id = task_json.get("task_id")
    if not isinstance(task_id, str) or not task_id:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "task_id must be a non-empty string",
        )

    kwargs: dict[str, Any] = {
        "task_id": task_id,
        "data": _parse_task_data(task_json.get("data", "{}")),
    }

    if task_json.get("priority") is not None:
        priority = task_json["priority"]
        if (
            isinstance(priority, bool)
            or not isinstance(priority, int)
            or not 0 <= priority <= 3
        ):
            raise InboundValidationError(
                InboundErrorCode.SCHEMA_INVALID,
                "priority must be an integer in 0..3",
            )
        kwargs["priority"] = priority

    if task_json.get("ttl") is not None:
        kwargs["ttl"] = task_json["ttl"]

    task_group = task_json.get("task_group")
    if task_group not in (None, ""):
        kwargs["group"] = task_group

    for field_name in (
        "task_type",
        "batch_id",
        "tags",
        "metadata",
        "executor_options",
        "max_cost",
        "max_tokens",
    ):
        if field_name in task_json and task_json[field_name] is not None:
            kwargs[field_name] = task_json[field_name]

    if task_json.get("max_retries") is not None:
        kwargs["max_retries"] = task_json["max_retries"]
    if task_json.get("retry_delay") is not None:
        kwargs["retry_delay"] = task_json["retry_delay"]

    retry_policy = _build_retry_policy(task_json)
    if retry_policy is not None:
        kwargs["retry_policy"] = retry_policy

    parent_task_id = task_json.get("parent_task_id")
    if parent_task_id not in (None, ""):
        kwargs["parent_task_id"] = parent_task_id
    if task_json.get("parent_trigger") is not None:
        kwargs["parent_trigger"] = task_json["parent_trigger"]

    try:
        key = validate_idempotency_key(idempotency_key)
    except InvalidTaskFieldError as exc:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID, str(exc)
        ) from exc
    if key is not None:
        kwargs["idempotency_key"] = key

    return kwargs


def _parse_task_data(value: Any) -> dict[str, Any]:
    if not isinstance(value, str):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "task.data must be a JSON string",
        )
    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError) as exc:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "task.data must contain valid JSON",
        ) from exc
    if not isinstance(parsed, dict):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "task.data must decode to a JSON object",
        )
    _validate_assignment_fields(parsed)
    return parsed


def _validate_assignment_fields(data: Mapping[str, Any]) -> None:
    """校验 D11 重派代次字段：成对出现且取值合法（契约 §12.2）。"""
    meta = data.get("__helpenx__")
    if not isinstance(meta, Mapping):
        return
    has_assignment_id = "assignment_id" in meta
    has_generation = "assignment_generation" in meta
    if not has_assignment_id and not has_generation:
        return
    assignment_id = meta.get("assignment_id")
    generation = meta.get("assignment_generation")
    if not (
        isinstance(assignment_id, str)
        and 0 < len(assignment_id) <= 255
    ):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "assignment_id must be a non-empty string up to 255 characters",
        )
    if (
        isinstance(generation, bool)
        or not isinstance(generation, int)
        or generation < 1
    ):
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "assignment_generation must be an integer >= 1",
        )


def _build_retry_policy(task_json: Mapping[str, Any]) -> dict[str, Any] | None:
    raw_backoff = task_json.get("retry_backoff")
    raw_max_delay = task_json.get("retry_max_delay")
    if raw_backoff in (None, "") and raw_max_delay is None:
        return None
    backoff = "linear" if raw_backoff in (None, "") else raw_backoff
    if backoff not in _BACKOFF_MODES:
        raise InboundValidationError(
            InboundErrorCode.SCHEMA_INVALID,
            "retry_backoff must be one of: fixed, linear, exponential",
        )
    policy: dict[str, Any] = {"backoff": backoff}
    if raw_max_delay is not None:
        policy["max_delay"] = raw_max_delay
    return policy


def classify_submit_exception(exc: BaseException) -> SubmitErrorDisposition:
    """把本地提交异常映射为入站处置（ack / 重试 / 死信）。"""
    if isinstance(exc, TaskAlreadyExistsError):
        return SubmitErrorDisposition(ack=True)
    if isinstance(exc, IdempotencyConflictError):
        return SubmitErrorDisposition(
            ack=True,
            error_code=InboundErrorCode.IDEMPOTENCY_CONFLICT,
            audit=True,
        )
    if isinstance(exc, InboundValidationError):
        if exc.code == InboundErrorCode.CONTROL_UNSUPPORTED:
            return SubmitErrorDisposition(
                ack=True, error_code=exc.code, audit=True
            )
        if exc.code == InboundErrorCode.CAPACITY_REJECTED:
            return SubmitErrorDisposition(
                ack=False, error_code=exc.code, retryable=True
            )
        return SubmitErrorDisposition(
            ack=True, error_code=exc.code, dead_letter=True
        )
    if isinstance(
        exc,
        (
            InvalidTaskFieldError,
            InvalidPriorityError,
            UnknownGroupError,
            ParentTaskNotFoundError,
            ParentTaskNotSuccessError,
        ),
    ):
        return SubmitErrorDisposition(
            ack=True,
            error_code=InboundErrorCode.SCHEMA_INVALID,
            dead_letter=True,
        )
    if isinstance(exc, (QueueFullError, UnsupportedFeatureError)):
        return SubmitErrorDisposition(
            ack=False,
            error_code=InboundErrorCode.CAPACITY_REJECTED,
            retryable=True,
        )
    return SubmitErrorDisposition(
        ack=False,
        error_code=InboundErrorCode.CAPACITY_REJECTED,
        retryable=True,
    )
