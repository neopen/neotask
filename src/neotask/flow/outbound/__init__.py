"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: __init__.py
@Description: v2.0 出站事件扫描、Delivery State 与 EventReporter
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from neotask.flow.outbound.delivery import (
    DeliveryDecision,
    compute_retry_delay,
    decide_failure,
    is_permanent_target_error,
    is_retryable_target_error,
)
from neotask.flow.outbound.reporter import EventReporter
from neotask.flow.outbound.source import TaskEventSource

__all__ = [
    "DeliveryDecision",
    "EventReporter",
    "TaskEventSource",
    "compute_retry_delay",
    "decide_failure",
    "is_permanent_target_error",
    "is_retryable_target_error",
]
