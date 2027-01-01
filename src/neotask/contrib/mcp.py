"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: mcp.py
@Description: v1.14 P2 MCP 工具适配 - 将 MCP tool 调用包装为可调度、可重试、带进度上报的 NeoTask 任务
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import inspect
import json
import math
from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from typing import Any, Dict, Optional

from neotask.common.exceptions import NonRetryableError
from neotask.core.failure import report_failure
from neotask.core.progress import report_progress
from neotask.executor.base import TaskExecutor

__all__ = [
    "DEFAULT_MCP_TASK_TYPE",
    "MCP_DATA_KEY",
    "MCP_TOOL_ERROR_REASON",
    "McpToolExecutor",
    "McpToolPayloadError",
    "build_mcp_task_data",
    "extract_mcp_request",
    "normalize_call_tool_result",
    "submit_mcp_tool",
    "submit_mcp_tool_async",
]

#: 任务 data 中承载 MCP 调用参数的保留键（仅 contrib 适配层使用）
MCP_DATA_KEY = "__mcp__"
DEFAULT_MCP_TASK_TYPE = "mcp.tool"
MCP_TOOL_ERROR_REASON = "mcp_tool_error"
_TOOL_ERROR_DETAIL_MAX_LENGTH = 512


class McpToolPayloadError(NonRetryableError):
    """任务 data 缺少或含非法 ``__mcp__`` 载荷；直接终结，不消耗重试。"""


def build_mcp_task_data(
    tool_name: str,
    arguments: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """构造提交给 McpToolExecutor 的任务 data。

    ``arguments`` 未提供时使用空对象；非法参数立即抛 ``ValueError``，不创建任务。
    """
    if not isinstance(tool_name, str) or not tool_name.strip():
        raise ValueError("tool_name must be a non-empty string")
    if arguments is None:
        normalized: Dict[str, Any] = {}
    elif isinstance(arguments, Mapping):
        normalized = dict(arguments)
    else:
        raise ValueError("arguments must be a mapping or None")
    return {
        MCP_DATA_KEY: {
            "tool": tool_name,
            "arguments": normalized,
        }
    }


def extract_mcp_request(data: Any) -> tuple[str, Dict[str, Any]]:
    """从任务 data 解析 ``(tool_name, arguments)``；畸形载荷抛不可重试错误。"""
    if not isinstance(data, Mapping):
        raise McpToolPayloadError(
            "MCP task data must be a mapping containing __mcp__"
        )
    if MCP_DATA_KEY not in data:
        raise McpToolPayloadError("MCP task data is missing __mcp__ payload")
    payload = data[MCP_DATA_KEY]
    if not isinstance(payload, Mapping):
        raise McpToolPayloadError("__mcp__ payload must be a mapping")
    unknown = sorted(set(payload) - {"tool", "arguments"})
    if unknown:
        raise McpToolPayloadError(
            f"__mcp__ payload has unsupported keys: {unknown}"
        )
    tool_name = payload.get("tool")
    arguments = payload.get("arguments", {})
    if not isinstance(tool_name, str) or not tool_name.strip():
        raise McpToolPayloadError(
            "__mcp__ payload must contain a non-empty tool string"
        )
    if arguments is None:
        arguments = {}
    if not isinstance(arguments, Mapping):
        raise McpToolPayloadError("__mcp__.arguments must be a mapping")
    return tool_name, dict(arguments)


def _to_plain(value: Any) -> Any:
    """把 MCP SDK 的对象/模型结果转换为可 JSON 序列化的普通结构。"""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _to_plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_plain(item) for item in value]
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        try:
            return _to_plain(model_dump())
        except Exception:
            pass
    if is_dataclass(value) and not isinstance(value, type):
        try:
            return _to_plain(asdict(value))
        except Exception:
            pass
    return str(value)


def _extract_field(result: Any, *names: str) -> Any:
    if isinstance(result, Mapping):
        for name in names:
            if name in result:
                return result[name]
        return None
    for name in names:
        if hasattr(result, name):
            return getattr(result, name)
    return None


def normalize_call_tool_result(result: Any) -> Dict[str, Any]:
    """把 MCP ``CallToolResult`` 归一化为稳定字典。

    返回 ``{is_error, content, structured_content}``；``content`` 始终为列表，
    所有值已转换为 JSON 可序列化结构。
    """
    raw_content = _extract_field(result, "content")
    content = _to_plain(raw_content) if raw_content is not None else []
    if content is None:
        content = []
    elif not isinstance(content, list):
        content = [content]
    structured = _extract_field(
        result, "structuredContent", "structured_content"
    )
    is_error = bool(_extract_field(result, "isError", "is_error") or False)
    return {
        "is_error": is_error,
        "content": content,
        "structured_content": _to_plain(structured),
    }


def _tool_error_detail(normalized: Mapping[str, Any]) -> str:
    parts = []
    content = normalized.get("content")
    if isinstance(content, list):
        for block in content:
            if isinstance(block, Mapping):
                text = block.get("text")
                if isinstance(text, str) and text.strip():
                    parts.append(text.strip())
            elif isinstance(block, str) and block.strip():
                parts.append(block.strip())
    if not parts:
        structured = normalized.get("structured_content")
        if structured is not None:
            try:
                parts.append(
                    json.dumps(
                        structured,
                        ensure_ascii=False,
                        sort_keys=True,
                        default=str,
                    )
                )
            except (TypeError, ValueError):
                parts.append(str(structured))
    detail = "; ".join(parts)
    if len(detail) > _TOOL_ERROR_DETAIL_MAX_LENGTH:
        detail = detail[: _TOOL_ERROR_DETAIL_MAX_LENGTH - 3] + "..."
    return detail or "tool returned isError=true"


def _progress_ratio(progress: Any, total: Any) -> float:
    try:
        current = float(progress)
    except (TypeError, ValueError):
        return 0.0
    total_value: Optional[float] = None
    if (
        not isinstance(total, bool)
        and isinstance(total, (int, float))
    ):
        try:
            candidate = float(total)
        except (OverflowError, ValueError):
            candidate = 0.0
        if math.isfinite(candidate) and candidate > 0:
            total_value = candidate
    ratio = current / total_value if total_value is not None else current
    if not math.isfinite(ratio):
        return 0.0
    return min(1.0, max(0.0, ratio))


def _make_progress_callback():
    async def progress_callback(
        progress: Any,
        total: Any = None,
        message: Any = None,
    ) -> None:
        text = (
            message
            if isinstance(message, str)
            else ("" if message is None else str(message))
        )
        await report_progress(_progress_ratio(progress, total), text)

    return progress_callback


def _accepts_progress_callback(call_tool: Any) -> bool:
    try:
        signature = inspect.signature(call_tool)
    except (TypeError, ValueError):
        return True
    for parameter in signature.parameters.values():
        if parameter.kind is inspect.Parameter.VAR_KEYWORD:
            return True
    return "progress_callback" in signature.parameters


class McpToolExecutor(TaskExecutor):
    """把 MCP tool 调用作为 NeoTask 执行器运行。

    参数 ``session`` 只需实现异步 ``call_tool(name, arguments=None, ...)``
    （例如官方 MCP ``ClientSession``），不绑定具体 SDK 版本或 tool schema。
    普通调用异常交给 Worker 按 ``max_retries`` / 退避策略重试；
    ``CallToolResult.isError=true`` 记为业务失败 ``mcp_tool_error``：
    默认不可重试，传 ``tool_error_retryable=True`` 可复用自动重试链路。
    MCP 进度回调转换为任务 ``task.progress`` 事件（total 存在时归一化到 0..1）。
    """

    def __init__(
        self,
        session: Any,
        *,
        tool_error_retryable: bool = False,
        emit_progress: bool = True,
    ) -> None:
        call_tool = getattr(session, "call_tool", None)
        if not callable(call_tool):
            raise TypeError(
                "session must expose an async call_tool(name, arguments, ...) method"
            )
        self._session = session
        self._tool_error_retryable = bool(tool_error_retryable)
        self._emit_progress = bool(emit_progress)
        self._accepts_progress_callback = _accepts_progress_callback(call_tool)

    async def execute(self, task_data: Dict[str, Any]) -> Dict[str, Any]:
        tool_name, arguments = extract_mcp_request(task_data)
        kwargs: Dict[str, Any] = {}
        if self._emit_progress and self._accepts_progress_callback:
            kwargs["progress_callback"] = _make_progress_callback()
        raw_result = await self._session.call_tool(
            tool_name, arguments, **kwargs
        )
        result = normalize_call_tool_result(raw_result)
        if result["is_error"]:
            report_failure(
                MCP_TOOL_ERROR_REASON,
                _tool_error_detail(result),
                retryable=self._tool_error_retryable,
            )
        return result

    async def __call__(self, data: Dict[str, Any]) -> Dict[str, Any]:
        return await self.execute(data)


def _submit(
    pool: Any,
    method_name: str,
    tool_name: str,
    arguments: Optional[Mapping[str, Any]],
    task_id: Optional[str],
    task_type: Optional[str],
    submit_kwargs: Dict[str, Any],
):
    data = build_mcp_task_data(tool_name, arguments)
    options = dict(submit_kwargs)
    options["task_type"] = task_type or DEFAULT_MCP_TASK_TYPE
    return getattr(pool, method_name)(data, task_id=task_id, **options)


def submit_mcp_tool(
    pool: Any,
    tool_name: str,
    arguments: Optional[Mapping[str, Any]] = None,
    *,
    task_id: Optional[str] = None,
    task_type: Optional[str] = None,
    **submit_kwargs: Any,
) -> str:
    """向绑定了 :class:`McpToolExecutor` 的 TaskPool 提交 MCP tool 任务（同步）。

    其余关键字参数原样透传给 ``pool.submit``（如 ``priority`` / ``ttl`` /
    ``session_id`` / ``agent_id`` / ``agent_version`` / ``max_retries`` /
    ``retry_delay`` / ``max_cost`` / ``max_tokens`` / ``idempotency_key``）；
    未指定 ``task_type`` 时使用 ``mcp.tool``。
    """
    return _submit(
        pool, "submit", tool_name, arguments, task_id, task_type, submit_kwargs
    )


async def submit_mcp_tool_async(
    pool: Any,
    tool_name: str,
    arguments: Optional[Mapping[str, Any]] = None,
    *,
    task_id: Optional[str] = None,
    task_type: Optional[str] = None,
    **submit_kwargs: Any,
) -> str:
    """向绑定了 :class:`McpToolExecutor` 的 TaskPool 提交 MCP tool 任务（异步）。"""
    return await _submit(
        pool,
        "submit_async",
        tool_name,
        arguments,
        task_id,
        task_type,
        submit_kwargs,
    )
