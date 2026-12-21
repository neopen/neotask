"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: delivery.py
@Description: v2.0 出站 Delivery State 重试、退避与错误分类纯函数
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import random
from dataclasses import dataclass

from neotask.flow.errors import (
    PERMANENT_TARGET_ERROR_CODES,
    RETRYABLE_TARGET_ERROR_CODES,
    TargetErrorCode,
)


def is_permanent_target_error(code: str | None) -> bool:
    return code in PERMANENT_TARGET_ERROR_CODES


def is_retryable_target_error(code: str | None) -> bool:
    return code is None or code in RETRYABLE_TARGET_ERROR_CODES


def compute_retry_delay(
    attempt: int,
    *,
    base_delay: float,
    max_delay: float,
    jitter: float,
    rng: random.Random | None = None,
) -> float:
    """指数退避（×2）叠加 ±jitter 抖动；attempt 从 1 开始。"""
    exponent = max(0, int(attempt) - 1)
    delay: float = min(float(max_delay), float(base_delay) * float(2**exponent))
    if jitter <= 0:
        return float(max(0.0, delay))
    factor: float = 1.0 + (rng or random).uniform(-float(jitter), float(jitter))
    return float(max(0.0, min(float(max_delay), delay * factor)))


@dataclass(frozen=True)
class DeliveryDecision:
    """单条事件投递失败后的处置结果。"""

    state: str
    code: str
    detail: str
    attempt: int
    next_retry_at: float | None = None


def decide_failure(
    code: str | None,
    *,
    attempt: int,
    now: float,
    max_attempts: int,
    base_delay: float,
    max_delay: float,
    jitter: float,
    detail: str = "",
    rng: random.Random | None = None,
) -> DeliveryDecision:
    """按目标错误码与尝试次数决定 PENDING 退避或 DEAD。"""
    normalized = code or TargetErrorCode.NETWORK_ERROR
    next_attempt = max(1, int(attempt) + 1)
    if is_permanent_target_error(normalized):
        return DeliveryDecision(
            state="dead",
            code=normalized,
            detail=detail,
            attempt=next_attempt,
        )
    if normalized not in RETRYABLE_TARGET_ERROR_CODES:
        normalized = TargetErrorCode.NETWORK_ERROR
    if next_attempt >= int(max_attempts):
        return DeliveryDecision(
            state="dead",
            code=TargetErrorCode.MAX_ATTEMPTS,
            detail=detail or f"retry exhausted after {next_attempt} attempts: {code or 'error'}",
            attempt=next_attempt,
        )
    delay = compute_retry_delay(
        next_attempt,
        base_delay=base_delay,
        max_delay=max_delay,
        jitter=jitter,
        rng=rng,
    )
    return DeliveryDecision(
        state="pending",
        code=normalized,
        detail=detail,
        attempt=next_attempt,
        next_retry_at=now + delay,
    )
