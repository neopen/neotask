"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: budget.py
@Description: v1.13 任务预算护栏：只读快照、超限判定与执行体内预算查询辅助
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/19
"""

import contextvars
import math
from typing import Any, Callable, Dict, Mapping, Optional

from neotask.core.cost import round_cost

#: 执行体内预算快照提供函数；由 WorkerPool 在执行任务前绑定
_current_budget_provider: "contextvars.ContextVar[Optional[Callable[[], Mapping[str, Any]]]]" = (
    contextvars.ContextVar("neotask_budget_provider", default=None)
)


def build_budget_snapshot(
    *,
    estimated_cost: float = 0.0,
    tokens_in: int = 0,
    tokens_out: int = 0,
    max_cost: Optional[float] = None,
    max_tokens: Optional[int] = None,
) -> Dict[str, Any]:
    """构造预算只读快照；预算判定采用严格大于（等于上限不算超限）。

    成本金额按 4 位小数归一化后再比较，避免 ``0.1 + 0.2 > 0.3`` 一类
    二进制浮点误差误判超限。
    """
    cost = round_cost(estimated_cost)
    used_in = int(tokens_in or 0)
    used_out = int(tokens_out or 0)
    tokens_used = used_in + used_out
    cost_exceeded = max_cost is not None and cost > float(max_cost)
    tokens_exceeded = max_tokens is not None and tokens_used > max_tokens
    return {
        "max_cost": max_cost,
        "max_tokens": max_tokens,
        "estimated_cost": cost,
        "tokens_in": used_in,
        "tokens_out": used_out,
        "tokens_used": tokens_used,
        "remaining_cost": (
            max(0.0, round_cost(float(max_cost) - cost))
            if max_cost is not None else None
        ),
        "remaining_tokens": (
            max(0, int(max_tokens) - tokens_used)
            if max_tokens is not None else None
        ),
        "cost_exceeded": cost_exceeded,
        "tokens_exceeded": tokens_exceeded,
        "exceeded": cost_exceeded or tokens_exceeded,
    }


def build_task_budget_snapshot(task: Any) -> Dict[str, Any]:
    """从任务实体构造预算快照（包含累计成本与已配置上限）。"""
    detail = getattr(task, "cost_tracking", None)
    if not isinstance(detail, Mapping):
        detail = {}
    max_cost = getattr(task, "max_cost", None)
    if (
            isinstance(max_cost, bool)
            or not isinstance(max_cost, (int, float))
            or not math.isfinite(float(max_cost))
    ):
        max_cost = None
    max_tokens = getattr(task, "max_tokens", None)
    if isinstance(max_tokens, bool) or not isinstance(max_tokens, int):
        max_tokens = None
    raw_cost = getattr(task, "estimated_cost", 0.0)
    if (
            isinstance(raw_cost, bool)
            or not isinstance(raw_cost, (int, float))
            or not math.isfinite(float(raw_cost))
    ):
        raw_cost = 0.0
    return build_budget_snapshot(
        estimated_cost=float(raw_cost or 0.0),
        tokens_in=int(detail.get("tokens_in") or 0),
        tokens_out=int(detail.get("tokens_out") or 0),
        max_cost=float(max_cost) if max_cost is not None else None,
        max_tokens=max_tokens,
    )


def budget_exceeded_message(snapshot: Mapping[str, Any]) -> str:
    """生成包含超限值与当前值的失败说明。"""
    parts = []
    if snapshot.get("cost_exceeded"):
        parts.append(
            f"estimated_cost {snapshot['estimated_cost']} > "
            f"max_cost {snapshot['max_cost']}"
        )
    if snapshot.get("tokens_exceeded"):
        parts.append(
            f"tokens {snapshot['tokens_used']} > "
            f"max_tokens {snapshot['max_tokens']}"
        )
    detail = "; ".join(parts)
    return f"Budget exceeded: {detail}" if detail else "Budget exceeded"


def budget_scope_exceeded_message(
    scope_id: str,
    snapshot: Mapping[str, Any],
) -> str:
    """生成预算作用域超限说明；保留任务级错误文本中的当前值与上限。"""
    base = budget_exceeded_message(snapshot)
    prefix = "Budget exceeded: "
    detail = base[len(prefix):] if base.startswith(prefix) else base
    return f"Budget scope {scope_id} exceeded: {detail}"


def set_budget_provider(
    provider: Callable[[], Mapping[str, Any]],
) -> contextvars.Token:
    """绑定当前执行的预算快照提供函数（内部 API，由 WorkerPool 调用）"""
    return _current_budget_provider.set(provider)


def reset_budget_provider(token: contextvars.Token) -> None:
    """恢复绑定前的预算提供函数（内部 API，由 WorkerPool 调用）"""
    _current_budget_provider.reset(token)


def remaining_budget() -> Optional[Dict[str, Any]]:
    """查询当前任务的剩余预算快照（只读）；不在带预算任务的执行上下文中返回 None。

    返回字段：``max_cost`` / ``max_tokens`` / ``estimated_cost`` /
    ``tokens_in`` / ``tokens_out`` / ``tokens_used`` / ``remaining_cost`` /
    ``remaining_tokens`` / ``cost_exceeded`` / ``tokens_exceeded`` / ``exceeded``。
    快照包含已落库的累计用量与本次执行已通过 ``report_cost`` 登记但尚未落库的用量。
    """
    provider = _current_budget_provider.get()
    if provider is None:
        return None
    snapshot = provider()
    if snapshot is None:
        return None
    return dict(snapshot)
