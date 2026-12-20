"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: error_codes.py
@Description: v1.7 稳定错误码与结构化错误构造
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import traceback as _traceback
from typing import Any, Dict, Optional

#: 默认堆栈上限（字节）；0 表示不保存堆栈
DEFAULT_TRACEBACK_MAX_BYTES = 4096

_TRACEBACK_TRUNCATED_SUFFIX = "\n...[truncated]"


class TaskErrorCode:
    """任务级稳定错误码（写入 ``Task.error_info['code']``）。

    只追加、不重命名；``error`` / ``failure_reason`` 文本可本地化，错误码不可。
    """

    TASK_TIMEOUT = "TASK_TIMEOUT"
    WAITING_TIMEOUT = "WAITING_TIMEOUT"
    HANDLER_ERROR = "HANDLER_ERROR"
    BUSINESS_FAILURE = "BUSINESS_FAILURE"
    EXECUTOR_ERROR = "EXECUTOR_ERROR"
    BUDGET_EXCEEDED = "BUDGET_EXCEEDED"
    NON_RETRYABLE_ERROR = "NON_RETRYABLE_ERROR"

    # 父依赖失败（v1.11，任务级）
    PARENT_FAILED = "PARENT_FAILED"
    PARENT_CANCELLED = "PARENT_CANCELLED"
    PARENT_MISSING = "PARENT_MISSING"
    PARENT_RESULT_INVALID = "PARENT_RESULT_INVALID"

    # API 级错误码（异常对象携带）
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    IDEMPOTENCY_KEY_INVALID = "IDEMPOTENCY_KEY_INVALID"
    INVALID_PRIORITY = "INVALID_PRIORITY"
    INVALID_TASK_FIELD = "INVALID_TASK_FIELD"
    PARENT_NOT_FOUND = "PARENT_NOT_FOUND"
    PARENT_NOT_SUCCESS = "PARENT_NOT_SUCCESS"
    QUERY_FIELD_UNSUPPORTED = "QUERY_FIELD_UNSUPPORTED"
    WAIT_ALL_TIMEOUT = "WAIT_ALL_TIMEOUT"
    WAIT_ANY_TIMEOUT = "WAIT_ANY_TIMEOUT"
    WAIT_STREAM_TIMEOUT = "WAIT_STREAM_TIMEOUT"


def truncate_traceback(text: str, max_bytes: int) -> Optional[str]:
    """按 UTF-8 字节截断堆栈文本；``max_bytes <= 0`` 返回 None"""
    if max_bytes <= 0:
        return None
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", "ignore") + _TRACEBACK_TRUNCATED_SUFFIX


def build_error_info(
    code: str,
    *,
    exception: Optional[BaseException] = None,
    retryable: bool = False,
    traceback_text: Optional[str] = None,
    max_traceback_bytes: int = DEFAULT_TRACEBACK_MAX_BYTES,
) -> Dict[str, Any]:
    """构造 ``Task.error_info``。

    Args:
        code: 稳定错误码，见 :class:`TaskErrorCode`
        exception: 触发失败的异常；用于填充 ``exception_type`` 与堆栈
        retryable: 该错误类别是否属于自动重试范围
        traceback_text: 显式堆栈文本（优先于 ``exception``）
        max_traceback_bytes: 堆栈上限；<=0 时不保存堆栈
    """
    text = traceback_text
    if text is None and exception is not None:
        text = "".join(
            _traceback.format_exception(type(exception), exception, exception.__traceback__)
        )
    return {
        "code": code,
        "exception_type": type(exception).__name__ if exception is not None else "",
        "retryable": bool(retryable),
        "traceback": truncate_traceback(text, max_traceback_bytes) if text else None,
    }
