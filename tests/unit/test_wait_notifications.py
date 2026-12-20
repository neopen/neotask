"""v1.12 等待增强测试：wait_all 事件驱动快路径、wait_any 与跨进程回查兜底。"""

import asyncio
import threading

import pytest

from neotask import (
    EngineConfig,
    SchedulerConfig,
    TaskEngine,
    TaskErrorCode,
    TaskPool,
    TaskPoolConfig,
    TaskScheduler,
    TaskStatus,
    WaitAllTimeoutError,
    WaitAnyTimeoutError,
)
from neotask.core.future import TaskFuture
from neotask.core.wait import wait_all_tasks, wait_any_task
from neotask.models.task import Task


async def _handler(data):
    if data.get("fail"):
        raise ValueError("boom")
    delay = data.get("delay", 0)
    if delay:
        await asyncio.sleep(delay)
    return {"n": data.get("n")}


@pytest.fixture
async def pool():
    instance = TaskPool(
        _handler,
        config=TaskPoolConfig(storage_type="memory", max_retries=0),
    )
    instance.start()
    try:
        yield instance
    finally:
        instance.shutdown()


class TestWaitAllContract:
    async def test_order_duplicates_and_missing(self, pool):
        left = await pool.submit_async({"n": 1})
        right = await pool.submit_async({"n": 2})
        views = await pool.wait_all_async([right, "missing-task", left, right], timeout=10)
        assert [view["task_id"] for view in views if view] == [right, left, right]
        assert views[1] is None
        assert views[0]["result"] == {"n": 2}

    async def test_empty_list(self, pool):
        assert await pool.wait_all_async([]) == []
        assert pool.wait_all([], timeout=1) == []

    async def test_shared_deadline_timeout_partial(self, pool):
        done = await pool.submit_async({"n": 1})
        await pool.wait_all_async([done], timeout=10)

        await pool.pause_async()
        pending = await pool.submit_async({"n": 2})
        try:
            with pytest.raises(WaitAllTimeoutError) as excinfo:
                await pool.wait_all_async([done, pending, "missing"], timeout=0.15)
            assert excinfo.value.timed_out == [pending]
            assert excinfo.value.results[0]["status"] == "success"
            assert excinfo.value.results[1] is None
            assert excinfo.value.results[2] is None
            assert excinfo.value.code == "WAIT_ALL_TIMEOUT"
        finally:
            await pool.resume_async()
        views = await pool.wait_all_async([pending], timeout=10)
        assert views[0]["status"] == "success"

    async def test_failed_task_returns_view(self, pool):
        failed = await pool.submit_async({"fail": True})
        views = await pool.wait_all_async([failed], timeout=10)
        assert views[0]["status"] == "failed"


class TestWaitAllFastPath:
    async def test_local_wait_does_not_poll_storage_per_tick(self):
        gate = threading.Event()

        async def blocking(data):
            while not gate.is_set():
                await asyncio.sleep(0.01)
            return {"n": data["n"]}

        instance = TaskPool(blocking, config=TaskPoolConfig.memory())
        instance.start()
        try:
            ids = [await instance.submit_async({"n": i}) for i in range(5)]

            calls = []
            original = instance._lifecycle.get_many

            async def counting_get_many(task_ids, refresh=False):
                if refresh:
                    calls.extend(task_ids)
                return await original(task_ids, refresh=refresh)

            instance._lifecycle.get_many = counting_get_many

            waiter = asyncio.create_task(instance.wait_all_async(ids, timeout=10))
            await asyncio.sleep(0.15)
            # 仅初始刷新每任务 1 次；等待期间没有 50ms 整批轮询
            assert len(calls) == len(ids)

            gate.set()
            views = await waiter
            assert all(view["status"] == "success" for view in views)
            # 完成唤醒按任务读取结果视图，不再整批轮询
            assert len(calls) <= len(ids) * 2
        finally:
            gate.set()
            instance.shutdown()

    async def test_wait_any_local_wake_without_polling(self):
        gate = threading.Event()

        async def blocking(data):
            while not gate.is_set():
                await asyncio.sleep(0.01)
            return {"n": data["n"]}

        instance = TaskPool(blocking, config=TaskPoolConfig.memory())
        instance.start()
        try:
            first = await instance.submit_async({"n": 1})
            second = await instance.submit_async({"n": 2})

            calls = []
            original = instance._lifecycle.get_many

            async def counting_get_many(task_ids, refresh=False):
                if refresh:
                    calls.extend(task_ids)
                return await original(task_ids, refresh=refresh)

            instance._lifecycle.get_many = counting_get_many

            waiter = asyncio.create_task(instance.wait_any_async([first, second], timeout=10))
            await asyncio.sleep(0.15)
            assert len(calls) == 2

            gate.set()
            view = await waiter
            assert view is not None and view["status"] == "success"
            assert view["task_id"] in (first, second)
            other = second if view["task_id"] == first else first
            await instance.wait_all_async([other], timeout=10)
            assert len(calls) <= 6
        finally:
            gate.set()
            instance.shutdown()


class _StubLifecycle:
    """用固定 TaskFuture 模拟“无本地完成通知”的跨进程场景。"""

    def __init__(self, task_factory, future):
        self._task_factory = task_factory
        self._future = future
        self.calls = 0

    async def completion_future(self, task_id):
        return self._future

    async def get_task(self, task_id, refresh=False):
        self.calls += 1
        return self._task_factory(self.calls)


def _pending_task(task_id):
    return Task(task_id=task_id, data={}, status=TaskStatus.RUNNING)


def _success_task(task_id):
    return Task(
        task_id=task_id,
        data={},
        status=TaskStatus.SUCCESS,
        result={"ok": task_id},
    )


class TestCrossProcessFallback:
    async def test_poll_fallback_detects_remote_completion(self):
        future = TaskFuture("t1")
        stub = _StubLifecycle(
            lambda calls: _success_task("t1") if calls >= 3 else _pending_task("t1"),
            future,
        )
        views = await wait_all_tasks(stub, ["t1"], timeout=1.0, cross_process_poll_interval=0.02)
        assert views[0]["status"] == "success"
        assert views[0]["result"] == {"ok": "t1"}
        assert stub.calls >= 3

    async def test_wait_any_poll_fallback_detects_remote_completion(self):
        future = TaskFuture("t1")
        stub = _StubLifecycle(
            lambda calls: _success_task("t1") if calls >= 2 else _pending_task("t1"),
            future,
        )
        view = await wait_any_task(stub, ["t1"], timeout=1.0, cross_process_poll_interval=0.02)
        assert view is not None
        assert view["task_id"] == "t1"
        assert view["status"] == "success"

    async def test_local_mode_without_notification_hits_timeout(self):
        future = TaskFuture("t1")
        stub = _StubLifecycle(lambda calls: _pending_task("t1"), future)
        with pytest.raises(WaitAllTimeoutError) as excinfo:
            await wait_all_tasks(stub, ["t1"], timeout=0.08, cross_process_poll_interval=None)
        assert excinfo.value.timed_out == ["t1"]
        assert stub.calls == 1

    async def test_done_waiter_with_non_terminal_storage_falls_back_to_poll(self):
        future = TaskFuture("t1")
        future.set_result({"stale": True})
        stub = _StubLifecycle(
            lambda calls: _success_task("t1") if calls >= 2 else _pending_task("t1"),
            future,
        )
        views = await wait_all_tasks(stub, ["t1"], timeout=0.5, cross_process_poll_interval=None)
        assert views[0]["status"] == "success"
        assert stub.calls == 2


class TestWaitAny:
    async def test_already_terminal_picks_first_in_input_order(self, pool):
        first = await pool.submit_async({"n": 1})
        second = await pool.submit_async({"n": 2})
        await pool.wait_all_async([first, second], timeout=10)

        view = await pool.wait_any_async([second, "missing", first], timeout=10)
        assert view["task_id"] == second

    async def test_returns_first_completed(self, pool):
        slow = await pool.submit_async({"n": "slow", "delay": 0.2})
        fast = await pool.submit_async({"n": "fast"})
        view = await pool.wait_any_async([slow, fast], timeout=10)
        assert view["task_id"] == fast
        assert view["status"] == "success"
        await pool.wait_all_async([slow], timeout=10)

    async def test_failed_and_cancelled_are_terminal(self, pool):
        failed = await pool.submit_async({"fail": True})
        view = await pool.wait_any_async([failed], timeout=10)
        assert view["status"] == "failed"

        await pool.pause_async()
        pending = await pool.submit_async({"n": 9})
        await pool.cancel_async(pending)
        try:
            cancelled = await pool.wait_any_async([pending], timeout=10)
        finally:
            await pool.resume_async()
        assert cancelled["status"] == "cancelled"

    async def test_empty_and_all_missing_return_none(self, pool):
        assert await pool.wait_any_async([]) is None
        assert await pool.wait_any_async(["missing-1", "missing-2"]) is None

    async def test_duplicate_ids(self, pool):
        task_id = await pool.submit_async({"n": 1})
        view = await pool.wait_any_async([task_id, task_id], timeout=10)
        assert view["task_id"] == task_id

    async def test_timeout_raises_and_does_not_cancel(self, pool):
        await pool.pause_async()
        pending = await pool.submit_async({"n": 1})
        try:
            with pytest.raises(WaitAnyTimeoutError) as excinfo:
                await pool.wait_any_async([pending, "missing", pending], timeout=0.15)
            assert excinfo.value.timed_out == [pending]
            assert excinfo.value.timeout == 0.15
            assert excinfo.value.code == TaskErrorCode.WAIT_ANY_TIMEOUT
            assert await pool.get_status_async(pending) == "pending"
        finally:
            await pool.resume_async()
        view = await pool.wait_any_async([pending], timeout=10)
        assert view["status"] == "success"


class TestFacadeForwarding:
    def test_sync_api(self):
        with TaskPool(lambda data: {"n": data["n"]}, TaskPoolConfig.memory()) as pool:
            first = pool.submit({"n": 1})
            second = pool.submit({"n": 2})
            views = pool.wait_all([first, second], timeout=10)
            assert [view["task_id"] for view in views] == [first, second]
            view = pool.wait_any([second, first], timeout=10)
            assert view["task_id"] == second

    async def test_engine_wait_all_and_wait_any(self):
        async def work(data):
            if data.get("delay"):
                await asyncio.sleep(data["delay"])
            return {"n": data["n"]}

        engine = TaskEngine(
            EngineConfig(executor_func=work, enable_checkpoint=False, enable_metrics=False)
        )
        await engine.start()
        try:
            ids = [await engine.submit({"n": i, "delay": 0.01 * i}) for i in range(3)]
            views = await engine.wait_all(ids, timeout=10)
            assert [view["task_id"] for view in views] == ids
            assert all(view["status"] == "success" for view in views)

            fast = await engine.submit({"n": 10})
            slow = await engine.submit({"n": 11, "delay": 0.2})
            view = await engine.wait_any([slow, fast], timeout=10)
            assert view["task_id"] == fast
            await engine.wait_all([slow], timeout=10)
        finally:
            await engine.stop()

    async def test_scheduler_forwards_wait_all_and_wait_any(self):
        async def work(data):
            return {"n": data["n"]}

        scheduler = TaskScheduler(work, config=SchedulerConfig.memory())
        scheduler.start()
        try:
            first = await scheduler.submit_async({"n": 1})
            second = await scheduler.submit_async({"n": 2})
            views = await scheduler.wait_all_async([first, second], timeout=10)
            assert all(view["status"] == "success" for view in views)
            view = await scheduler.wait_any_async([second, first], timeout=10)
            assert view["task_id"] == second
        finally:
            scheduler.shutdown()
