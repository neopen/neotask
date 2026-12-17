"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: retry.py
@Description: v1.11 任务重试策略（固定/线性/指数退避与上限，无 jitter）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16
"""

from dataclasses import dataclass
from typing import Optional

from neotask.common.exceptions import InvalidTaskFieldError

RETRY_BACKOFF_MODES = ("fixed", "linear", "exponential")


@dataclass(frozen=True)
class RetryPolicy:
    """单任务重试策略。

    ``delay`` 为基准延迟（秒），``backoff`` 决定第 ``attempt`` 次重试
    （从 1 开始）的延迟：``fixed`` = delay，``linear`` = delay * attempt，
    ``exponential`` = delay * 2^(attempt-1)；``max_delay`` 对所有模式封顶。
    不引入 jitter，保持时序确定性。
    """

    max_retries: Optional[int] = None
    delay: Optional[float] = None
    backoff: str = "linear"
    max_delay: Optional[float] = None

    def __post_init__(self) -> None:
        if self.max_retries is not None:
            if isinstance(self.max_retries, bool) or not isinstance(
                self.max_retries, int
            ):
                raise InvalidTaskFieldError("max_retries", "must be an integer")
            if self.max_retries < 0:
                raise InvalidTaskFieldError("max_retries", "must be >= 0")
        if self.delay is not None:
            if isinstance(self.delay, bool) or not isinstance(
                self.delay, (int, float)
            ):
                raise InvalidTaskFieldError("retry_delay", "must be a number")
            if self.delay < 0:
                raise InvalidTaskFieldError("retry_delay", "must be >= 0")
            object.__setattr__(self, "delay", float(self.delay))
        if not isinstance(self.backoff, str) or (
            self.backoff not in RETRY_BACKOFF_MODES
        ):
            raise InvalidTaskFieldError(
                "retry_backoff",
                "must be one of: fixed, linear, exponential",
            )
        if self.max_delay is not None:
            if isinstance(self.max_delay, bool) or not isinstance(
                self.max_delay, (int, float)
            ):
                raise InvalidTaskFieldError(
                    "retry_max_delay", "must be a number"
                )
            if self.max_delay < 0:
                raise InvalidTaskFieldError(
                    "retry_max_delay", "must be >= 0"
                )
            object.__setattr__(self, "max_delay", float(self.max_delay))


def compute_retry_delay(
    delay: float,
    backoff: Optional[str],
    attempt: int,
    max_delay: Optional[float] = None,
) -> float:
    """计算第 ``attempt`` 次重试（从 1 开始）的延迟；空 ``backoff`` 等价 linear。"""
    base = max(0.0, float(delay))
    mode = backoff if isinstance(backoff, str) and backoff else "linear"
    cap = (
        float(max_delay)
        if isinstance(max_delay, (int, float))
        and not isinstance(max_delay, bool)
        else None
    )
    if cap is not None and base >= cap:
        return cap
    if mode == "fixed":
        value = base
    elif mode == "exponential":
        try:
            value = base * (2 ** max(attempt - 1, 0))
        except OverflowError:
            value = float("inf")
    else:
        value = base * attempt
    if cap is not None:
        value = min(value, cap)
    return float(value)
