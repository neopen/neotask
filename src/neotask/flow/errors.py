"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: errors.py
@Description: v2.0 执行面接入稳定错误码与异常层级
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from neotask.common.exceptions import TaskSchedulerError


class InboundErrorCode:
    """入站拒绝/死信稳定错误码（契约 §12.2，不写入 ``Task.error_info``）。"""

    SCHEMA_INVALID = "SCHEMA_INVALID"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    CAPACITY_REJECTED = "CAPACITY_REJECTED"
    INBOUND_RETRY_EXHAUSTED = "INBOUND_RETRY_EXHAUSTED"
    CONTROL_UNKNOWN_TASK = "CONTROL_UNKNOWN_TASK"
    CONTROL_UNSUPPORTED = "CONTROL_UNSUPPORTED"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"


class TargetErrorCode:
    """出站目标错误分类（契约 §12.3，写入 Delivery State 的 ``last_error``）。"""

    NETWORK_ERROR = "TARGET_NETWORK_ERROR"
    TIMEOUT = "TARGET_TIMEOUT"
    RATE_LIMITED = "TARGET_RATE_LIMITED"
    SERVER_ERROR = "TARGET_SERVER_ERROR"
    AUTH_ERROR = "TARGET_AUTH_ERROR"
    CLIENT_ERROR = "TARGET_CLIENT_ERROR"
    REDIRECT_REJECTED = "TARGET_REDIRECT_REJECTED"
    TLS_ERROR = "TARGET_TLS_ERROR"
    MAX_ATTEMPTS = "DELIVERY_MAX_ATTEMPTS"


RETRYABLE_TARGET_ERROR_CODES = frozenset({
    TargetErrorCode.NETWORK_ERROR,
    TargetErrorCode.TIMEOUT,
    TargetErrorCode.RATE_LIMITED,
    TargetErrorCode.SERVER_ERROR,
})

PERMANENT_TARGET_ERROR_CODES = frozenset({
    TargetErrorCode.AUTH_ERROR,
    TargetErrorCode.CLIENT_ERROR,
    TargetErrorCode.REDIRECT_REJECTED,
    TargetErrorCode.TLS_ERROR,
    TargetErrorCode.MAX_ATTEMPTS,
})


class RegistrationErrorCode:
    """实例注册错误分类（契约 §12.4，不写入 ``Task.error_info``）。"""

    PAYLOAD_INVALID = "REGISTRATION_PAYLOAD_INVALID"
    REJECTED = "REGISTRATION_REJECTED"
    UNAVAILABLE = "REGISTRATION_UNAVAILABLE"


class FlowError(TaskSchedulerError):
    """v2.0 执行面接入异常基类。"""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(message or code)
        self.code = code
        self.detail = message


class InboundValidationError(FlowError):
    """入站信封/任务校验失败；由消费组件按 ``code`` 分类。"""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(code, message)


class AdapterError(FlowError):
    """传输适配器不可用或协议错误。"""


class DeliveryError(FlowError):
    """出站投递状态机/仓储错误。"""


class RegistryError(FlowError):
    """实例注册错误基类。"""


class RegistryRejectedError(RegistryError):
    """控制面 4xx 拒绝；停止本轮重试并告警。"""

    def __init__(self, code: str = RegistrationErrorCode.REJECTED, message: str = "") -> None:
        super().__init__(code, message)


class RegistryUnavailableError(RegistryError):
    """注册通道暂时不可用；退避重试且不影响本地执行。"""

    def __init__(self, code: str = RegistrationErrorCode.UNAVAILABLE, message: str = "") -> None:
        super().__init__(code, message)
