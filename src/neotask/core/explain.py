"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: explain.py
@Description: v1.11 任务解释器：稳定 schema 的只读状态/依赖/重试/建议输出
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

from typing import Any, Dict, Mapping, Optional

from neotask.common.error_codes import TaskErrorCode
from neotask.core.budget import build_task_budget_snapshot
from neotask.models.retry import compute_retry_delay
from neotask.models.task import Task, TaskStatus

EXPLAIN_SCHEMA_VERSION = 1


def build_task_explanation(
    task: Task,
    *,
    queue_state: Mapping[str, bool],
    parent_status: Optional[str],
    default_max_retries: int,
    default_retry_delay: float,
) -> Dict[str, Any]:
    """构造 ``explain_task`` 的稳定输出（不包含 ``data`` / ``result``）。"""
    queued = bool(queue_state.get("queued", False))
    delayed = bool(queue_state.get("delayed", False))
    blocked = (
        task.status == TaskStatus.PENDING
        and task.parent_trigger == "success"
        and not task.restore_pending
    )

    max_retries = (
        task.max_retries
        if task.max_retries is not None
        else default_max_retries
    )
    retry_delay = (
        task.retry_delay
        if task.retry_delay is not None
        else default_retry_delay
    )
    backoff = task.retry_backoff or "linear"
    next_delay = (
        compute_retry_delay(
            retry_delay,
            task.retry_backoff,
            task.retry_count + 1,
            task.retry_max_delay,
        )
        if max_retries is not None and task.retry_count < max_retries
        else None
    )

    error_info = task.error_info if isinstance(task.error_info, dict) else {}
    last_error = {
        "code": error_info.get("code"),
        "retryable": bool(error_info.get("retryable", False)),
    }
    dependency = {
        "parent_task_id": task.parent_task_id or None,
        "parent_trigger": task.parent_trigger or "none",
        "parent_status": parent_status,
        "blocked": blocked,
    }
    retry = {
        "retry_count": task.retry_count,
        "max_retries": max_retries,
        "retry_delay": float(retry_delay) if retry_delay is not None else None,
        "backoff": backoff,
        "max_delay": task.retry_max_delay,
        "next_delay": next_delay,
    }
    queue = {"queued": queued, "delayed": delayed}
    budget = build_task_budget_snapshot(task)
    has_budget = (
        budget["max_cost"] is not None or budget["max_tokens"] is not None
    )
    suggestions = _build_suggestions(
        task, queue, dependency, retry, last_error
    )

    result = {
        "schema_version": EXPLAIN_SCHEMA_VERSION,
        "task_id": task.task_id,
        "status": task.status.value,
        "priority": task.priority.value,
        "node_id": task.node_id or "",
        "queue": queue,
        "dependency": dependency,
        "retry": retry,
        "last_error": last_error,
        "suggestions": suggestions,
    }
    if has_budget:
        result["budget"] = budget
    if task.evaluation:
        result["evaluation"] = dict(task.evaluation)
    if task.agent_id or task.agent_version:
        result["agent"] = {
            "agent_id": task.agent_id or None,
            "agent_version": task.agent_version or None,
        }
    if task.budget_scope_id:
        result["budget_scope"] = {
            "id": task.budget_scope_id,
            "max_cost": task.budget_scope_max_cost,
            "max_tokens": task.budget_scope_max_tokens,
        }
    return result


def _build_suggestions(
    task: Task,
    queue: Mapping[str, bool],
    dependency: Mapping[str, Any],
    retry: Mapping[str, Any],
    last_error: Mapping[str, Any],
) -> list:
    suggestions = []
    if dependency["blocked"]:
        parent_status = dependency["parent_status"]
        if parent_status is None:
            suggestions.append(
                "parent task is missing; child will fail with PARENT_MISSING "
                "during reconciliation"
            )
        elif parent_status == TaskStatus.SUCCESS.value:
            suggestions.append(
                "parent succeeded; child is awaiting dependency release"
            )
        elif parent_status in (
            TaskStatus.FAILED.value,
            TaskStatus.CANCELLED.value,
        ):
            suggestions.append(
                f"parent is {parent_status}; child will be propagated as failed"
            )
        else:
            suggestions.append(
                f"parent is still {parent_status}; child will be released "
                "after parent SUCCESS"
            )

    if task.status == TaskStatus.PENDING and not dependency["blocked"]:
        if queue["delayed"]:
            suggestions.append(
                "task is delayed; it will enter the ready queue when due"
            )
        elif queue["queued"]:
            suggestions.append("task is queued and waiting for a worker")
        elif not task.restore_pending:
            suggestions.append(
                "task is PENDING but not queued; call enqueue_task to release it"
            )
        else:
            suggestions.append(
                "task is PENDING but not in queue; startup recovery or "
                "reconcile may enqueue it"
            )
    elif task.status == TaskStatus.WAITING:
        suggestions.append("task is waiting for an external signal")
    elif task.status == TaskStatus.RUNNING:
        suggestions.append("task is currently running")

    code = last_error["code"]
    if code == TaskErrorCode.WAITING_TIMEOUT:
        suggestions.append("task timed out waiting for signal")
    elif code in (
        TaskErrorCode.PARENT_FAILED,
        TaskErrorCode.PARENT_CANCELLED,
        TaskErrorCode.PARENT_MISSING,
    ):
        suggestions.append(
            "dependency did not succeed; retry the parent chain or resubmit"
        )
    elif code == TaskErrorCode.PARENT_RESULT_INVALID:
        suggestions.append(
            "parent result is not JSON serializable; make the parent return "
            "JSON data"
        )
    elif code == TaskErrorCode.BUDGET_EXCEEDED:
        suggestions.append(
            "task exceeded its budget limit; raise max_cost/max_tokens or "
            "reduce usage before retrying manually"
        )
    elif code == TaskErrorCode.NON_RETRYABLE_ERROR:
        suggestions.append(
            "task failed with a non-retryable error; fix the input or cause "
            "before resubmitting"
        )

    if task.status == TaskStatus.FAILED or task.status == TaskStatus.CANCELLED:
        if last_error["retryable"] and retry["next_delay"] is None:
            suggestions.append(
                "automatic retries are exhausted; inspect the error before "
                "retrying manually"
            )
        elif (
            code
            and not last_error["retryable"]
            and code
            not in (
                TaskErrorCode.PARENT_FAILED,
                TaskErrorCode.PARENT_CANCELLED,
                TaskErrorCode.PARENT_MISSING,
                TaskErrorCode.PARENT_RESULT_INVALID,
                TaskErrorCode.WAITING_TIMEOUT,
                TaskErrorCode.BUDGET_EXCEEDED,
                TaskErrorCode.NON_RETRYABLE_ERROR,
            )
        ):
            suggestions.append(
                "last error is marked non-retryable; fix the cause before "
                "retrying manually"
            )
    return suggestions
