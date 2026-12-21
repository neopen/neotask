"""v2.0 C1：TaskPool 后台组件生命周期钩子测试。"""

import pytest

from neotask import TaskPool, TaskPoolConfig


def _pool_config() -> TaskPoolConfig:
    return TaskPoolConfig(
        storage_type="memory",
        enable_metrics=False,
        enable_health_check=False,
        enable_reclaimer=False,
        enable_heartbeat=False,
        maintenance_enabled=False,
    )


class _Recorder:
    def __init__(self, events, *, fail_start=False, fail_begin=False, fail_stop=False):
        self.events = events
        self.fail_start = fail_start
        self.fail_begin = fail_begin
        self.fail_stop = fail_stop

    async def on_start(self):
        self.events.append("on_start")
        if self.fail_start:
            raise RuntimeError("start failed")

    async def on_shutdown_begin(self):
        self.events.append("on_shutdown_begin")
        if self.fail_begin:
            raise RuntimeError("begin failed")

    async def on_stop(self):
        self.events.append("on_stop")
        if self.fail_stop:
            raise RuntimeError("stop failed")


class TestPoolComponentLifecycle:
    async def test_hooks_run_in_order(self):
        events = []
        pool = TaskPool(config=_pool_config())
        pool.add_pool_component(_Recorder(events))
        assert events == []

        pool.start()
        try:
            assert events == ["on_start"]
            result = pool.submit({"n": 1})
            assert pool.wait_all([result], timeout=5)[0]["status"] == "success"
        finally:
            pool.shutdown(graceful=False, timeout=1)

        assert events == ["on_start", "on_shutdown_begin", "on_stop"]

    async def test_start_failure_propagates(self):
        events = []
        pool = TaskPool(config=_pool_config())
        pool.add_pool_component(_Recorder(events, fail_start=True))

        with pytest.raises(RuntimeError, match="start failed"):
            pool.start()
        assert events == ["on_start"]

    async def test_shutdown_hook_errors_are_isolated(self):
        events = []
        pool = TaskPool(config=_pool_config())
        pool.add_pool_component(_Recorder(events, fail_begin=True))
        pool.add_pool_component(_Recorder(events, fail_stop=True))

        pool.start()
        pool.shutdown(graceful=False, timeout=1)

        assert events.count("on_shutdown_begin") == 2
        assert events.count("on_stop") == 2

    async def test_register_after_start_rejected(self):
        pool = TaskPool(config=_pool_config())
        pool.start()
        try:
            with pytest.raises(RuntimeError):
                pool.add_pool_component(_Recorder([]))
        finally:
            pool.shutdown(graceful=False, timeout=1)

    async def test_invalid_component_rejected(self):
        pool = TaskPool(config=_pool_config())
        with pytest.raises(TypeError):
            pool.add_pool_component(object())
