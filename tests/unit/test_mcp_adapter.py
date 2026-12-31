"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_mcp_adapter.py
@Description: v1.14 P2 MCP 工具适配测试 - 调度包装、进度上报、错误重试与载荷校验
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import asyncio
import json
import time

import pytest

from neotask import TaskErrorCode, TaskPool, TaskPoolConfig
from neotask.contrib.mcp import (
    DEFAULT_MCP_TASK_TYPE,
    MCP_DATA_KEY,
    MCP_TOOL_ERROR_REASON,
    McpToolExecutor,
    McpToolPayloadError,
    build_mcp_task_data,
    extract_mcp_request,
    normalize_call_tool_result,
    submit_mcp_tool,
    submit_mcp_tool_async,
)


class _Block:
    def __init__(self, text):
        self.text = text

    def model_dump(self):
        return {"type": "text", "text": self.text}


class _CallResult:
    def __init__(self, is_error=False, content=None, structured=None):
        self.isError = is_error
        self.content = list(content or [])
        self.structuredContent = structured


class _FakeSession:
    def __init__(self, outcomes=None, progress=None):
        self.outcomes = list(outcomes or [])
        self.progress = list(progress or [])
        self.calls = []
        self.progress_callbacks = 0

    async def call_tool(self, name, arguments=None, progress_callback=None):
        self.calls.append((name, arguments))
        if progress_callback is not None:
            self.progress_callbacks += 1
            for item in self.progress:
                await progress_callback(*item)
        outcome = (
            self.outcomes.pop(0)
            if self.outcomes
            else _CallResult(False, [_Block("ok")], {"ok": True})
        )
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class _LegacySession:
    def __init__(self):
        self.calls = []

    async def call_tool(self, name, arguments=None):
        self.calls.append((name, arguments))
        return _CallResult(False, [_Block("legacy")], {"ok": True})


async def _wait_terminal(pool, task_id, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        task = await pool._lifecycle.get_task(task_id, refresh=True)
        if task is not None and task.status.is_terminal():
            return task
        await asyncio.sleep(0.01)
    raise AssertionError(f"task {task_id} did not reach terminal state")


class TestMcpPayloadAndResultNormalization:
    def test_build_mcp_task_data(self):
        data = build_mcp_task_data("search", {"q": "ai"})
        assert data == {MCP_DATA_KEY: {"tool": "search", "arguments": {"q": "ai"}}}
        assert build_mcp_task_data("ping") == {
            MCP_DATA_KEY: {"tool": "ping", "arguments": {}}
        }

        with pytest.raises(ValueError):
            build_mcp_task_data("", {})
        with pytest.raises(ValueError):
            build_mcp_task_data("search", ["not", "mapping"])  # type: ignore[arg-type]

    def test_extract_mcp_request_rejects_malformed_payload(self):
        assert extract_mcp_request(
            {MCP_DATA_KEY: {"tool": "search", "arguments": {"q": "x"}}}
        ) == ("search", {"q": "x"})
        assert extract_mcp_request({MCP_DATA_KEY: {"tool": "ping"}}) == (
            "ping",
            {},
        )

        for data in (
            {},
            "not-mapping",
            {MCP_DATA_KEY: "bad"},
            {MCP_DATA_KEY: {"tool": ""}},
            {MCP_DATA_KEY: {"tool": "x", "arguments": []}},
            {MCP_DATA_KEY: {"tool": "x", "extra": 1}},
        ):
            with pytest.raises(McpToolPayloadError):
                extract_mcp_request(data)

    def test_normalize_call_tool_result_accepts_objects_and_mappings(self):
        normalized = normalize_call_tool_result(
            _CallResult(
                is_error=False,
                content=[_Block("hello")],
                structured={"answer": 42},
            )
        )
        assert normalized == {
            "is_error": False,
            "content": [{"type": "text", "text": "hello"}],
            "structured_content": {"answer": 42},
        }

        from_mapping = normalize_call_tool_result(
            {
                "isError": True,
                "content": [{"type": "text", "text": "failed"}],
                "structuredContent": {"reason": "bad"},
            }
        )
        assert from_mapping == {
            "is_error": True,
            "content": [{"type": "text", "text": "failed"}],
            "structured_content": {"reason": "bad"},
        }
        assert normalize_call_tool_result(None) == {
            "is_error": False,
            "content": [],
            "structured_content": None,
        }


class TestMcpToolExecutor:
    async def test_submit_mcp_tool_runs_task_with_progress_and_fields(self):
        session = _FakeSession(
            outcomes=[
                _CallResult(
                    False,
                    [_Block("hello")],
                    {"answer": 42},
                )
            ],
            progress=[(1, 2, "半程"), (2, 2, "完成")],
        )
        config = TaskPoolConfig.memory()
        config.worker_concurrency = 2
        pool = TaskPool(executor=McpToolExecutor(session), config=config)
        progress_events = []

        async def on_progress(event):
            progress_events.append(dict(event.data))

        pool.on_progress(on_progress)
        pool.start()
        try:
            task_id = submit_mcp_tool(
                pool,
                "search",
                {"q": "ai"},
                session_id="mcp-session",
                agent_id="writer",
                agent_version="1.0.0",
                tags=["mcp"],
            )
            result = pool.wait_for_result(task_id, timeout=10)
            assert result == {
                "is_error": False,
                "content": [{"type": "text", "text": "hello"}],
                "structured_content": {"answer": 42},
            }
            task = pool.get_task(task_id)
            assert task["task_type"] == DEFAULT_MCP_TASK_TYPE
            assert task["session_id"] == "mcp-session"
            assert task["agent_id"] == "writer"
            assert task["agent_version"] == "1.0.0"
            assert task["tags"] == ["mcp"]
            data = json.loads(task["data"])
            assert data[MCP_DATA_KEY] == {
                "tool": "search",
                "arguments": {"q": "ai"},
            }
            assert session.calls == [("search", {"q": "ai"})]
            assert session.progress_callbacks == 1
            # task.progress 经 EventBus 异步队列分发，wait_for_result 返回时
            # 最后一条进度事件可能仍在队列中，轮询等待后再断言
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline and len(progress_events) < 2:
                await asyncio.sleep(0.01)
            assert [(event["progress"], event["message"]) for event in progress_events] == [
                (0.5, "半程"),
                (1.0, "完成"),
            ]

            async_id = await submit_mcp_tool_async(
                pool,
                "search",
                {"q": "async"},
                task_type="mcp.search",
                max_retries=0,
            )
            await pool.wait_for_result_async(async_id, timeout=10)
            async_task = pool.get_task(async_id)
            assert async_task["task_type"] == "mcp.search"
            assert session.calls[-1] == ("search", {"q": "async"})
        finally:
            pool.shutdown(graceful=False)

    async def test_legacy_session_without_progress_callback(self):
        session = _LegacySession()
        pool = TaskPool(
            executor=McpToolExecutor(session),
            config=TaskPoolConfig.memory(),
        )
        pool.start()
        try:
            task_id = await submit_mcp_tool_async(pool, "ping")
            result = await pool.wait_for_result_async(task_id, timeout=10)
            assert result["structured_content"] == {"ok": True}
            assert session.calls == [("ping", {})]
        finally:
            pool.shutdown(graceful=False)

    async def test_tool_is_error_fails_non_retryable_by_default(self):
        session = _FakeSession(
            outcomes=[
                _CallResult(True, [_Block("invalid arguments")], None)
            ]
        )
        config = TaskPoolConfig.memory()
        config.max_retries = 3
        config.retry_delay = 0.01
        pool = TaskPool(executor=McpToolExecutor(session), config=config)
        pool.start()
        try:
            task_id = await submit_mcp_tool_async(pool, "search", {"q": "bad"})
            task = await _wait_terminal(pool, task_id)
            assert task.status.value == "failed"
            assert task.failure_reason == MCP_TOOL_ERROR_REASON
            assert task.error == "mcp_tool_error: invalid arguments"
            assert task.retry_count == 0
            assert len(session.calls) == 1
        finally:
            pool.shutdown(graceful=False)

    async def test_tool_is_error_can_retry_and_succeed(self):
        session = _FakeSession(
            outcomes=[
                _CallResult(True, [_Block("temporary tool failure")], None),
                _CallResult(False, [_Block("ok")], {"ok": True}),
            ]
        )
        config = TaskPoolConfig.memory()
        config.max_retries = 1
        config.retry_delay = 0.01
        pool = TaskPool(
            executor=McpToolExecutor(session, tool_error_retryable=True),
            config=config,
        )
        pool.start()
        try:
            task_id = await submit_mcp_tool_async(pool, "search", {"q": "retry"})
            task = await _wait_terminal(pool, task_id)
            assert task.status.value == "success"
            assert task.retry_count == 1
            assert len(session.calls) == 2
            assert pool.get_result(task_id)["result"]["structured_content"] == {
                "ok": True
            }
        finally:
            pool.shutdown(graceful=False)

    async def test_caller_exception_uses_standard_retry_chain(self):
        session = _FakeSession(
            outcomes=[
                RuntimeError("mcp transport timeout"),
                _CallResult(False, [_Block("ok")], {"ok": True}),
            ]
        )
        config = TaskPoolConfig.memory()
        config.max_retries = 1
        config.retry_delay = 0.01
        pool = TaskPool(executor=McpToolExecutor(session), config=config)
        pool.start()
        try:
            task_id = await submit_mcp_tool_async(pool, "search", {"q": "timeout"})
            task = await _wait_terminal(pool, task_id)
            assert task.status.value == "success"
            assert task.retry_count == 1
            assert len(session.calls) == 2
        finally:
            pool.shutdown(graceful=False)

    async def test_malformed_task_data_is_non_retryable(self):
        session = _FakeSession()
        config = TaskPoolConfig.memory()
        config.max_retries = 2
        config.retry_delay = 0.01
        pool = TaskPool(executor=McpToolExecutor(session), config=config)
        pool.start()
        try:
            task_id = await pool.submit_async(
                {"not_mcp": True}, task_type=DEFAULT_MCP_TASK_TYPE
            )
            task = await _wait_terminal(pool, task_id)
            assert task.status.value == "failed"
            assert task.retry_count == 0
            assert task.error_info["code"] == TaskErrorCode.NON_RETRYABLE_ERROR
            assert session.calls == []
        finally:
            pool.shutdown(graceful=False)
