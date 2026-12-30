"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_signal.py
@Description: v1.3 人工介入测试 - WAITING 状态、信号唤醒、等待超时、
             三后端持久化与事件顺序
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/25
"""

import asyncio
import json
import os
import time

import pytest

from neotask import (
    SIGNAL_DATA_KEY,
    EventType,
    TaskPool,
    TaskPoolConfig,
    TaskStatus,
    wait_for_signal,
    wait_for_signal_sync,
)
from neotask.core.engine import EngineConfig, TaskEngine
from neotask.core.lifecycle import TaskLifecycleManager
from neotask.core.signal import (
    WAITING_PROMPT_MAX_LENGTH,
    WAITING_REASON_MAX_LENGTH,
    normalize_waiting_metadata,
)
from neotask.event.bus import EventBus


def _redis_url() -> str:
    return os.environ.get("REDIS_TEST_URL", "redis://127.0.0.1:6379/2")


async def _redis_available() -> bool:
    try:
        import redis.asyncio as aioredis

        client = aioredis.from_url(
            _redis_url(), decode_responses=True, socket_connect_timeout=2
        )
        try:
            await client.ping()
        finally:
            await client.close()
        return True
    except Exception:
        return False


async def _clean_redis_keys(*needles: str) -> None:
    import redis.asyncio as aioredis

    client = aioredis.from_url(_redis_url(), decode_responses=True)
    try:
        for needle in needles:
            keys = [key async for key in client.scan_iter(f"neotask:*{needle}*")]
            if keys:
                await client.delete(*keys)
    finally:
        await client.close()


def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


async def _await_until(awaitable_predicate, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if await awaitable_predicate():
            return True
        await asyncio.sleep(0.01)
    return False


def _status_of(pool: TaskPool, task_id: str):
    info = pool.get_task(task_id)
    return info["status"] if info else None


def _task_data(info) -> dict:
    data = info["data"]
    return json.loads(data) if isinstance(data, str) else data


async def _approval_handler(data):
    payload = await wait_for_signal("approval")
    return {"approved": payload}


# ========== 状态枚举 ==========


class TestTaskStatusEnum:
    def test_member_names_and_values(self):
        assert TaskStatus.__members__
        for name, member in TaskStatus.__members__.items():
            assert name == name.upper()
            assert member.value == member.value.lower()
        assert TaskStatus.WAITING.value == "waiting"

    def test_str_value_and_json_agree(self):
        status = TaskStatus.WAITING
        assert str(status) == "waiting"
        assert f"{status}" == "waiting"
        assert "{}".format(status) == "waiting"  # noqa: UP032 - 契约要求 format 输出一致
        assert json.dumps({"status": status}) == '{"status": "waiting"}'

    def test_from_value_accepts_all_forms(self):
        assert TaskStatus.from_value("waiting") is TaskStatus.WAITING
        assert TaskStatus.from_value("WAITING") is TaskStatus.WAITING
        assert TaskStatus.from_value(TaskStatus.WAITING) is TaskStatus.WAITING
        assert TaskStatus.from_value("  Waiting  ") is TaskStatus.WAITING
        assert TaskStatus.from_value(None) is TaskStatus.PENDING
        assert TaskStatus.from_value("unknown") is TaskStatus.PENDING
        for member in TaskStatus:
            assert TaskStatus.from_value(member.value) is member

    def test_waiting_is_not_terminal(self):
        assert not TaskStatus.WAITING.is_terminal()
        assert not TaskStatus.PENDING.is_terminal()
        assert TaskStatus.SUCCESS.is_terminal()
        assert TaskStatus.FAILED.is_terminal()
        assert TaskStatus.CANCELLED.is_terminal()


# ========== 信号 API 与上下文 ==========


class TestSignalContext:
    async def test_wait_outside_handler_raises(self):
        with pytest.raises(RuntimeError):
            await wait_for_signal("approval")

    async def test_signal_data_key_reserved(self):
        assert SIGNAL_DATA_KEY == "__signal__"

    def test_waiting_metadata_normalization(self):
        assert normalize_waiting_metadata() == {
            "waiting_reason": None,
            "prompt": None,
        }
        assert normalize_waiting_metadata("  需要人工审批  ", " 请确认退款金额 ") == {
            "waiting_reason": "需要人工审批",
            "prompt": "请确认退款金额",
        }
        assert normalize_waiting_metadata("   ", "") == {
            "waiting_reason": None,
            "prompt": None,
        }
        with pytest.raises(ValueError, match="waiting_reason"):
            normalize_waiting_metadata(123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="prompt"):
            normalize_waiting_metadata(prompt=["bad"])  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="at most 128"):
            normalize_waiting_metadata("r" * (WAITING_REASON_MAX_LENGTH + 1))
        with pytest.raises(ValueError, match="at most 1024"):
            normalize_waiting_metadata(prompt="p" * (WAITING_PROMPT_MAX_LENGTH + 1))


# ========== Memory 后端端到端 ==========


class TestSignalMemory:
    async def test_wait_then_signal_delivers_payload_and_events(self):
        events = []
        pool = TaskPool(executor=_approval_handler, config=TaskPoolConfig.memory())
        pool.event_bus.subscribe_global(
            lambda event: events.append((event.event_type, event.task_id, event.data))
        )
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")

            info = pool.get_task(task_id)
            entry = _task_data(info)[SIGNAL_DATA_KEY]
            assert entry["signal"] == "approval"
            assert entry["arrived"] is False
            assert entry["timeout_at"] is None

            stats = pool.get_stats()
            assert stats["waiting"] == 1
            assert stats["waiting_count"] == 1
            assert pool.get_metrics()["waiting"] == 1

            assert pool.signal(task_id, {"by": "alice"}) is True
            assert pool.wait_for_result(task_id, timeout=10) == {
                "approved": {"by": "alice"}
            }
            assert pool.signal(task_id, "late") is False

            info = pool.get_task(task_id)
            entry = _task_data(info)[SIGNAL_DATA_KEY]
            assert entry["consumed"] is True
            assert entry["arrived"] is False
            assert entry["payload"] is None
            assert entry["sequence"] == 1

            types = [etype for etype, tid, _ in events if tid == task_id]
            waiting_index = types.index(EventType.WAITING)
            signal_index = types.index(EventType.SIGNAL_RECEIVED)
            started_after = types.index(EventType.STARTED, signal_index)
            completed_index = types.index(EventType.COMPLETED)
            assert waiting_index < signal_index < started_after < completed_index

            signal_event = next(
                data for etype, tid, data in events
                if tid == task_id and etype == EventType.SIGNAL_RECEIVED
            )
            assert signal_event == {"signal": "approval", "payload": {"by": "alice"}}

            final_stats = pool.get_stats()
            assert final_stats["waiting"] == 0
            assert final_stats["waiting_count"] == 0
            assert final_stats["completed"] == 1
        finally:
            pool.shutdown()

    async def test_wait_metadata_recorded_on_task_and_event(self):
        async def detailed_handler(data):
            payload = await wait_for_signal(
                "approval",
                waiting_reason="  需要人工审批  ",
                prompt="请确认退款金额",
            )
            return {"approved": payload}

        events = []
        pool = TaskPool(executor=detailed_handler, config=TaskPoolConfig.memory())
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")

            info = pool.get_task(task_id)
            entry = _task_data(info)[SIGNAL_DATA_KEY]
            assert entry["waiting_reason"] == "需要人工审批"
            assert entry["prompt"] == "请确认退款金额"

            waiting_event = next(
                event for event in events
                if event.task_id == task_id
                and event.event_type == EventType.WAITING
            )
            assert waiting_event.data["waiting_reason"] == "需要人工审批"
            assert waiting_event.data["prompt"] == "请确认退款金额"

            assert pool.signal(task_id, {"ok": True}) is True
            assert pool.wait_for_result(task_id, timeout=10) == {
                "approved": {"ok": True}
            }
        finally:
            pool.shutdown()

    async def test_sync_wait_metadata_recorded_in_thread_executor(self):
        def sync_handler(data):
            payload = wait_for_signal_sync(
                "approval",
                waiting_reason="线程等待",
                prompt="请在线程执行器确认",
            )
            return {"approved": payload}

        config = TaskPoolConfig(executor_type="thread", worker_concurrency=1)
        pool = TaskPool(executor=sync_handler, config=config)
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
            entry = _task_data(pool.get_task(task_id))[SIGNAL_DATA_KEY]
            assert entry["waiting_reason"] == "线程等待"
            assert entry["prompt"] == "请在线程执行器确认"
            assert pool.signal(task_id, "ok") is True
            assert pool.wait_for_result(task_id, timeout=10) == {
                "approved": "ok"
            }
        finally:
            pool.shutdown()

    async def test_wait_without_metadata_keeps_event_shape(self):
        events = []
        pool = TaskPool(executor=_approval_handler, config=TaskPoolConfig.memory())
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
            waiting_event = next(
                event for event in events
                if event.task_id == task_id
                and event.event_type == EventType.WAITING
            )
            assert "waiting_reason" not in waiting_event.data
            assert "prompt" not in waiting_event.data
            assert pool.signal(task_id, "go") is True
            assert pool.wait_for_result(task_id, timeout=10) == {"approved": "go"}
        finally:
            pool.shutdown()

    async def test_sequential_waits_with_same_signal_name(self):
        async def two_stage(data):
            first = await wait_for_signal("approval")
            second = await wait_for_signal("approval")
            return {"first": first, "second": second}

        pool = TaskPool(executor=two_stage, config=TaskPoolConfig.memory())
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")

            assert pool.signal(task_id, "first-payload") is True
            assert _wait_until(
                lambda: (
                    _status_of(pool, task_id) == "waiting"
                    and _task_data(pool.get_task(task_id))[SIGNAL_DATA_KEY].get(
                        "sequence"
                    ) == 2
                )
            )
            assert pool.signal(task_id, "second-payload") is True
            assert pool.wait_for_result(task_id, timeout=10) == {
                "first": "first-payload",
                "second": "second-payload",
            }
            entry = _task_data(pool.get_task(task_id))[SIGNAL_DATA_KEY]
            assert [item["payload"] for item in entry["history"]] == [
                "first-payload",
                "second-payload",
            ]
        finally:
            pool.shutdown()

    async def test_signal_non_waiting_task_returns_false(self):
        async def quick(data):
            return "done"

        pool = TaskPool(executor=quick, config=TaskPoolConfig.memory())
        try:
            pool.start()
            task_id = pool.submit({})
            assert pool.wait_for_result(task_id, timeout=10) == "done"
            assert pool.signal(task_id, "payload") is False
        finally:
            pool.shutdown()

    async def test_signal_requeue_failure_reverts_counters(self):
        """signal 后入队失败：状态、计数与指标都退回 waiting"""
        pool = TaskPool(executor=_approval_handler, config=TaskPoolConfig.memory())
        events = []
        pool.event_bus.subscribe_global(
            lambda event: events.append((event.event_type, event.task_id))
        )
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
            assert _wait_until(lambda: pool.get_stats()["waiting_count"] == 1)

            async def deny_push(*args, **kwargs):
                return False

            original_push = pool._queue_scheduler.push
            pool._queue_scheduler.push = deny_push
            try:
                assert pool.signal(task_id, "go") is False
            finally:
                pool._queue_scheduler.push = original_push

            assert _status_of(pool, task_id) == "waiting"
            stats = pool.get_stats()
            assert stats["waiting_count"] == 1
            assert stats["pending_count"] == 0
            assert _wait_until(
                lambda: pool._metrics.get_summary()["waiting"] == 1
            )
            assert pool._metrics.get_summary()["pending"] == 0

            types = [etype for etype, tid in events if tid == task_id]
            signal_index = types.index(EventType.SIGNAL_RECEIVED)
            assert types.index(EventType.SIGNAL_REVERTED) > signal_index

            # 回滚后任务仍可被唤醒
            assert pool.signal(task_id, "later") is True
            assert pool.wait_for_result(task_id, timeout=10) == {"approved": "later"}
        finally:
            pool.shutdown()

    async def test_waiting_releases_worker_slot(self):
        async def work(data):
            if data.get("wait"):
                payload = await wait_for_signal("release")
                return {"released": payload}
            return {"quick": True}

        config = TaskPoolConfig.memory()
        config.worker_concurrency = 1
        pool = TaskPool(executor=work, config=config)
        try:
            pool.start()
            waiting_id = pool.submit({"wait": True})
            assert _wait_until(lambda: _status_of(pool, waiting_id) == "waiting")

            quick_id = pool.submit({"wait": False})
            assert pool.wait_for_result(quick_id, timeout=5) == {"quick": True}

            assert pool.signal(waiting_id, "go") is True
            assert pool.wait_for_result(waiting_id, timeout=10) == {"released": "go"}
        finally:
            pool.shutdown()

    async def test_cancel_waiting_then_signal_is_invalid(self):
        pool = TaskPool(executor=_approval_handler, config=TaskPoolConfig.memory())
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")

            assert pool.cancel(task_id) is True
            assert _status_of(pool, task_id) == "cancelled"
            assert pool.signal(task_id, "too late") is False
            assert pool.get_stats()["waiting"] == 0
        finally:
            pool.shutdown()

    async def test_waiting_timeout_marks_failed(self):
        config = TaskPoolConfig.memory()
        config.waiting_timeout = 0.2
        config.waiting_scan_interval = 0  # 关闭后台扫描，手动触发
        pool = TaskPool(executor=_approval_handler, config=config)
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")

            time.sleep(0.3)
            assert pool.cleanup_expired_waiting() == 1

            info = pool.get_task(task_id)
            assert info["status"] == "failed"
            assert info["failure_reason"] == "waiting_timeout"
            assert pool.signal(task_id, "late") is False
            assert pool.get_stats()["waiting"] == 0
        finally:
            pool.shutdown()

    async def test_explicit_signal_timeout_overrides_config(self):
        async def short_wait(data):
            return await wait_for_signal("approval", timeout=0.1)

        pool = TaskPool(
            executor=short_wait,
            config=TaskPoolConfig.memory(),
        )
        try:
            pool.start()
            task_id = pool.submit({})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
            entry = _task_data(pool.get_task(task_id))[SIGNAL_DATA_KEY]
            assert entry["timeout_at"] is not None

            time.sleep(0.2)
            assert pool.cleanup_expired_waiting() == 1
            assert pool.get_task(task_id)["failure_reason"] == "waiting_timeout"
        finally:
            pool.shutdown()


# ========== 状态机 ==========


class TestSignalStateMachine:
    async def test_waiting_cannot_complete_directly(self, memory_task_repo):
        bus = EventBus()
        await bus.start()
        manager = TaskLifecycleManager(memory_task_repo, bus, cache_enabled=True)
        try:
            task = await manager.create_task(data={})
            assert await manager.start_task(task.task_id, "node-1")
            assert await manager.suspend_for_signal(task.task_id, "approval")

            assert await manager.complete_task(task.task_id, "done") is False
            current = await manager.get_task(task.task_id)
            assert current.status == TaskStatus.WAITING

            # signal 后重新变为 PENDING，可由 Worker 再次执行
            assert await manager.signal_task(task.task_id, "payload") is True
            current = await manager.get_task(task.task_id)
            assert current.status == TaskStatus.PENDING
            assert await manager.signal_task(task.task_id, "again") is False
        finally:
            await bus.stop()

    async def test_duplicate_signal_at_storage_level(self, memory_task_repo):
        bus = EventBus()
        await bus.start()
        manager = TaskLifecycleManager(memory_task_repo, bus, cache_enabled=True)
        try:
            task = await manager.create_task(data={})
            await manager.start_task(task.task_id, "node-1")

            # 非 waiting 状态不可直接 signal
            assert await manager.signal_task(task.task_id, "payload") is False

            await manager.suspend_for_signal(task.task_id, "approval")
            assert await manager.signal_task(task.task_id, "payload") is True
            assert await manager.signal_task(task.task_id, "payload") is False
        finally:
            await bus.stop()


# ========== SQLite 重启恢复 ==========


class TestSignalSQLite:
    async def test_waiting_survives_restart(self, tmp_path):
        db_path = str(tmp_path / "signal.db")
        config = TaskPoolConfig.sqlite(db_path)

        pool = TaskPool(executor=_approval_handler, config=config)
        try:
            pool.start()
            task_id = pool.submit({"job": "persist"})
            assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
        finally:
            pool.shutdown()

        restarted = TaskPool(executor=_approval_handler, config=config)
        try:
            restarted.start()
            assert _status_of(restarted, task_id) == "waiting"
            assert restarted.get_stats()["waiting"] == 1

            assert restarted.signal(task_id, "resumed") is True
            assert restarted.wait_for_result(task_id, timeout=10) == {
                "approved": "resumed"
            }
        finally:
            restarted.shutdown()

    def test_signal_from_stale_node_wakes_waiting_task(self, tmp_path):
        """非执行节点的缓存仍是 PENDING 时，signal 必须先回查存储再唤醒"""
        db_path = str(tmp_path / "signal-shared.db")
        started = {"value": False}

        async def gated_handler(data):
            while not started["value"]:
                await asyncio.sleep(0.01)
            return {"approved": await wait_for_signal("approval")}

        pool_a = TaskPool(
            executor=gated_handler,
            config=TaskPoolConfig.sqlite(db_path, node_id="node-a"),
        )
        pool_b = TaskPool(
            executor=gated_handler,
            config=TaskPoolConfig.sqlite(db_path, node_id="node-b"),
        )
        try:
            pool_a.start()
            pool_b.start()
            pool_a.pause()

            task_id = pool_b.submit({"job": "shared"})
            # 在 B 挂起前先让 A 缓存一份 PENDING 副本（模拟非执行节点）
            assert _wait_until(lambda: _status_of(pool_a, task_id) == "pending")

            started["value"] = True
            assert _wait_until(lambda: _status_of(pool_b, task_id) == "waiting")

            assert pool_a.signal(task_id, "go") is True
            assert pool_b.wait_for_result(task_id, timeout=10) == {
                "approved": "go"
            }
        finally:
            started["value"] = True
            pool_a.shutdown()
            pool_b.shutdown()


# ========== Redis 重启恢复 ==========


@pytest.mark.skipif(
    not os.environ.get("REDIS_TEST_URL") and not os.environ.get("NEOTASK_RUN_REDIS"),
    reason="set REDIS_TEST_URL or NEOTASK_RUN_REDIS to run Redis tests",
)
class TestSignalRedis:
    async def test_waiting_survives_restart(self):
        if not await _redis_available():
            pytest.skip("Redis not available")

        node_id = "signal-test-node"
        config = TaskPoolConfig.redis(_redis_url(), node_id=node_id)
        task_id = None
        try:
            pool = TaskPool(executor=_approval_handler, config=config)
            try:
                pool.start()
                task_id = pool.submit({"job": "redis"})
                assert _wait_until(lambda: _status_of(pool, task_id) == "waiting")
            finally:
                pool.shutdown()

            restarted = TaskPool(executor=_approval_handler, config=config)
            try:
                restarted.start()
                assert _status_of(restarted, task_id) == "waiting"
                assert restarted.signal(task_id, "resumed") is True
                assert restarted.wait_for_result(task_id, timeout=10) == {
                    "approved": "resumed"
                }
            finally:
                restarted.shutdown()
        finally:
            needles = [node_id]
            if task_id:
                needles.append(task_id)
            await _clean_redis_keys(*needles)


# ========== TaskEngine 入口 ==========


class TestSignalEngine:
    async def test_engine_cancel_waiting_task(self):
        """等待中的任务不在队列、不在运行表，cancel 仍需按状态取消"""
        engine = TaskEngine(
            EngineConfig(executor_func=_approval_handler, waiting_scan_interval=0)
        )
        await engine.start()
        try:
            task_id = await engine.submit({"job": "cancel-waiting"})

            async def _waiting() -> bool:
                return await engine.get_status(task_id) == "waiting"

            assert await _await_until(_waiting)
            assert await engine.cancel(task_id) is True
            assert await engine.get_status(task_id) == "cancelled"
        finally:
            await engine.stop()

    async def test_engine_signal_and_waiting_stats(self):
        engine = TaskEngine(
            EngineConfig(executor_func=_approval_handler, waiting_scan_interval=0)
        )
        await engine.start()
        try:
            task_id = await engine.submit({"job": "engine"})

            async def _waiting() -> bool:
                return await engine.get_status(task_id) == "waiting"

            assert await _await_until(_waiting)

            stats = await engine.get_stats()
            assert stats["waiting"] == 1

            assert await engine.signal(task_id, {"by": "engine"}) is True
            assert await engine.wait(task_id, timeout=10) == {
                "approved": {"by": "engine"}
            }
            assert await engine.signal(task_id, "late") is False
        finally:
            await engine.stop()
