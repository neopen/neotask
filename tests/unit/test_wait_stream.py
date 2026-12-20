"""v1.13 C1 流式结果回收测试（iter_results_async / as_completed / 超时与清理）。"""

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
    WaitStreamTimeoutError,
)
from neotask.core.future import TaskFuture
from neotask.core.wait import iter_results_async, wait_all_tasks, wait_any_task
from neotask.models.task import Task

_GATES = {}


async def _handler(data):
    gate = _GATES.get(data.get("gate_id"))
    if gate is not None:
        while not gate.is_set():
            await asyncio.sleep(0.005)
    if data.get("fail"):
        raise ValueError("boom")
    delay = data.get("delay", 0)
    if delay:
        await asyncio.sleep(delay)
    return {"n": data.get("n")}


async def _wait_until(predicate, timeout=3.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(0.01)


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


class TestIterResultsAsync:
    async def test_yields_in_completion_order_with_gates(self, pool):
        gates = [threading.Event() for _ in range(3)]
        for gate_index, gate in enumerate(gates):
            _GATES[f"gate-{gate_index}"] = gate
        ids = [
            await pool.submit_async({"n": gate_index, "gate_id": f"gate-{gate_index}"})
            for gate_index in range(3)
        ]
        collected = []

        async def consume():
            async for view in pool.iter_results_async(ids, timeout=10):
                collected.append(view["task_id"])

        consumer = asyncio.create_task(consume())
        await asyncio.sleep(0.05)
        for position, gate_index in enumerate((2, 0, 1), start=1):
            gates[gate_index].set()
            await _wait_until(lambda expected=position: len(collected) >= expected)
        await consumer
        assert collected == [ids[2], ids[0], ids[1]]

    async def test_already_terminal_first_in_input_order(self, pool):
        first = await pool.submit_async({"n": 1})
        second = await pool.submit_async({"n": 2})
        await pool.wait_all_async([first, second], timeout=10)

        await pool.pause_async()
        pending = await pool.submit_async({"n": 3})
        collected = []

        async def consume():
            async for view in pool.iter_results_async(
                    [second, pending, "missing", first],
                    timeout=10,
            ):
                collected.append(view["task_id"])

        consumer = asyncio.create_task(consume())
        try:
            await _wait_until(lambda: len(collected) == 2)
            assert collected == [second, first]
            await pool.resume_async()
            await consumer
        finally:
            await pool.resume_async()
        assert collected == [second, first, pending]

    async def test_duplicates_missing_and_empty(self, pool):
        task_id = await pool.submit_async({"n": 1})
        views = [view async for view in pool.iter_results_async(
            [task_id, "missing-1", task_id, "missing-2"],
            timeout=10,
        )]
        assert [view["task_id"] for view in views] == [task_id]
        assert [view async for view in pool.iter_results_async([], timeout=10)] == []
        assert [view async for view in pool.iter_results_async(
            ["missing-1", "missing-2"], timeout=10,
        )] == []

    async def test_streams_with_sqlite_storage(self, tmp_path):
        instance = TaskPool(
            _handler,
            config=TaskPoolConfig(
                storage_type="sqlite",
                sqlite_path=str(tmp_path / "stream.db"),
                max_retries=0,
            ),
        )
        instance.start()
        try:
            ids = [await instance.submit_async({"n": index}) for index in range(3)]
            await instance.wait_all_async(ids, timeout=10)
            collected = [
                view["task_id"]
                async for view in instance.iter_results_async(
                    [ids[1], "missing", ids[0], ids[2]], timeout=10,
                )
            ]
            assert collected == [ids[1], ids[0], ids[2]]
        finally:
            instance.shutdown()

    async def test_failed_and_cancelled_yield_views(self, pool):
        failed = await pool.submit_async({"fail": True})
        await pool.pause_async()
        pending = await pool.submit_async({"n": 2})
        try:
            await pool.cancel_async(pending)
        finally:
            await pool.resume_async()
        views = [view async for view in pool.iter_results_async(
            [failed, pending], timeout=10,
        )]
        by_id = {view["task_id"]: view for view in views}
        assert by_id[failed]["status"] == "failed"
        assert by_id[pending]["status"] == "cancelled"

    async def test_shared_timeout_reports_progress_and_keeps_tasks(self, pool):
        done = await pool.submit_async({"n": 1})
        await pool.wait_all_async([done], timeout=10)

        await pool.pause_async()
        pending = await pool.submit_async({"n": 2})
        yielded = []
        try:
            with pytest.raises(WaitStreamTimeoutError) as excinfo:
                async for view in pool.iter_results_async(
                        [done, pending, "missing"], timeout=0.15,
                ):
                    yielded.append(view)
            assert [view["task_id"] for view in yielded] == [done]
            assert excinfo.value.completed == 1
            assert excinfo.value.timed_out == [pending]
            assert excinfo.value.timeout == 0.15
            assert excinfo.value.code == TaskErrorCode.WAIT_STREAM_TIMEOUT
            assert await pool.get_status_async(pending) == "pending"
        finally:
            await pool.resume_async()
        view = await pool.wait_any_async([pending], timeout=10)
        assert view["status"] == "success"

    async def test_early_close_removes_done_listeners(self, pool):
        done = await pool.submit_async({"n": 1})
        await pool.wait_all_async([done], timeout=10)

        await pool.pause_async()
        pending = await pool.submit_async({"n": 2})
        stream = pool.iter_results_async([done, pending], timeout=10)
        try:
            first = await stream.__anext__()
            assert first["task_id"] == done
            futures = pool._lifecycle._future_manager._futures
            pending_future = futures[pending]
            assert len(pending_future._listeners) >= 1
            await stream.aclose()
            assert pending_future._listeners == []
        finally:
            await stream.aclose()
            await pool.resume_async()


class TestSyncAsCompleted:
    def test_streams_results_from_caller_thread(self):
        pool = TaskPool(
            _handler,
            config=TaskPoolConfig(storage_type="memory", max_retries=0),
        )
        pool.start()
        try:
            ids = [pool.submit({"n": index, "delay": 0.01 * (3 - index)}) for index in range(3)]
            views = list(pool.as_completed(
                [ids[2], "missing", ids[0], ids[1], ids[2]],
                timeout=10,
            ))
            assert len(views) == 3
            assert {view["task_id"] for view in views} == set(ids)
            assert all(view["status"] == "success" for view in views)
        finally:
            pool.shutdown()

    def test_breaks_and_closes_without_leaking_listeners(self):
        gate = threading.Event()

        async def blocking(data):
            if data.get("block"):
                while not gate.is_set():
                    await asyncio.sleep(0.005)
            return {"n": data.get("n")}

        pool = TaskPool(
            blocking,
            config=TaskPoolConfig(storage_type="memory", max_retries=0),
        )
        pool.start()
        try:
            done = pool.submit({"n": 1})
            pool.wait_all([done], timeout=10)
            pending = pool.submit({"n": 2, "block": True})
            stream = pool.as_completed([done, pending], timeout=10)
            try:
                first = next(stream)
                assert first["task_id"] == done
            finally:
                stream.close()
            pending_future = pool._lifecycle._future_manager._futures[pending]
            assert pending_future._listeners == []
        finally:
            gate.set()
            pool.shutdown()

    def test_timeout_error_propagates_to_caller(self):
        pool = TaskPool(
            _handler,
            config=TaskPoolConfig(storage_type="memory", max_retries=0),
        )
        pool.start()
        try:
            done = pool.submit({"n": 1})
            pool.wait_all([done], timeout=10)
            pool.pause()
            pending = pool.submit({"n": 2})
            stream = pool.as_completed([done, pending], timeout=0.1)
            try:
                first = next(stream)
                assert first["task_id"] == done
                with pytest.raises(WaitStreamTimeoutError) as excinfo:
                    next(stream)
                assert excinfo.value.completed == 1
                assert excinfo.value.timed_out == [pending]
            finally:
                stream.close()
                pool.resume()
            pool.wait_all([pending], timeout=10)
        finally:
            pool.shutdown()

    async def test_sync_as_completed_rejects_pool_loop_thread(self):
        errors = []
        holder = {}

        async def handler(data):
            try:
                holder["pool"].as_completed(["any"])
            except Exception as exc:
                errors.append(exc)
            return {"ok": True}

        instance = TaskPool(
            handler,
            config=TaskPoolConfig(storage_type="memory", max_retries=0),
        )
        holder["pool"] = instance
        instance.start()
        try:
            task_id = await instance.submit_async({})
            view = await instance.wait_any_async([task_id], timeout=10)
            assert view["status"] == "success"
            assert any(
                isinstance(exc, RuntimeError) and "iter_results_async" in str(exc)
                for exc in errors
            )
        finally:
            instance.shutdown()


class _StubLifecycle:
    def __init__(self, task_factory, future=None):
        self._task_factory = task_factory
        self._future = future
        self.calls = 0

    async def completion_future(self, task_id):
        if self._future is not None:
            return self._future
        return TaskFuture(task_id)

    async def get_task(self, task_id, refresh=False):
        self.calls += 1
        return self._task_factory(self.calls, task_id)


class _BatchStubLifecycle:
    def __init__(self, finish_after=1):
        self.finish_after = finish_after
        self.get_many_calls = []
        self.get_task_calls = 0
        self.rounds = 0

    async def completion_future(self, task_id):
        return TaskFuture(task_id)

    async def get_many(self, task_ids, refresh=False):
        self.get_many_calls.append(list(task_ids))
        self.rounds += 1
        if self.rounds <= self.finish_after:
            return [_pending_task(task_id) for task_id in task_ids]
        return [_success_task(task_id) for task_id in task_ids]

    async def get_task(self, task_id, refresh=False):
        self.get_task_calls += 1
        raise AssertionError("wait/stream should use get_many")


def _pending_task(task_id):
    return Task(task_id=task_id, data={}, status=TaskStatus.RUNNING)


def _success_task(task_id):
    return Task(
        task_id=task_id,
        data={},
        status=TaskStatus.SUCCESS,
        result={"ok": task_id},
    )


class TestStreamFallbackAndBatch:
    async def test_poll_fallback_detects_remote_completion(self):
        future = TaskFuture("t1")

        def factory(calls, task_id):
            return _success_task(task_id) if calls >= 3 else _pending_task(task_id)

        stub = _StubLifecycle(factory, future)
        views = [
            view
            async for view in iter_results_async(
                stub, ["t1"], timeout=1.0, cross_process_poll_interval=0.02,
            )
        ]
        assert len(views) == 1
        assert views[0]["status"] == "success"
        assert views[0]["result"] == {"ok": "t1"}
        assert stub.calls >= 3

    async def test_wait_all_uses_one_get_many_per_tick(self):
        stub = _BatchStubLifecycle(finish_after=1)
        views = await wait_all_tasks(
            stub,
            ["a", "b", "c"],
            timeout=1.0,
            cross_process_poll_interval=0.02,
        )
        assert [view["status"] for view in views] == ["success"] * 3
        assert len(stub.get_many_calls) == 2
        assert stub.get_many_calls == [["a", "b", "c"], ["a", "b", "c"]]
        assert stub.get_task_calls == 0

    async def test_wait_any_uses_one_get_many_per_tick(self):
        stub = _BatchStubLifecycle(finish_after=1)
        view = await wait_any_task(
            stub,
            ["a", "b"],
            timeout=1.0,
            cross_process_poll_interval=0.02,
        )
        assert view["status"] == "success"
        assert len(stub.get_many_calls) == 2
        assert stub.get_many_calls == [["a", "b"], ["a", "b"]]
        assert stub.get_task_calls == 0

    async def test_iter_results_uses_one_batch_get_many_per_tick(self):
        stub = _BatchStubLifecycle(finish_after=1)
        views = [
            view
            async for view in iter_results_async(
                stub,
                ["a", "b", "c"],
                timeout=1.0,
                cross_process_poll_interval=0.02,
            )
        ]
        assert [view["status"] for view in views] == ["success"] * 3
        assert len(stub.get_many_calls) == 2
        assert stub.get_task_calls == 0

    async def test_iter_results_2000_terminal_tasks_single_batch(self):
        class _ManyLifecycle:
            def __init__(self):
                self.get_many_calls = []

            async def completion_future(self, task_id):
                return TaskFuture(task_id)

            async def get_many(self, task_ids, refresh=False):
                self.get_many_calls.append(list(task_ids))
                return [_success_task(task_id) for task_id in task_ids]

        stub = _ManyLifecycle()
        ids = [f"many-{index}" for index in range(2000)]
        views = [
            view
            async for view in iter_results_async(stub, ids, timeout=1.0)
        ]
        assert len(views) == 2000
        assert len(stub.get_many_calls) == 1
        assert len(stub.get_many_calls[0]) == 2000


class TestFacadeForwarding:
    async def test_engine_iter_results(self):
        async def work(data):
            if data.get("delay"):
                await asyncio.sleep(data["delay"])
            return {"n": data["n"]}

        engine = TaskEngine(
            EngineConfig(executor_func=work, enable_checkpoint=False, enable_metrics=False)
        )
        await engine.start()
        try:
            ids = [
                await engine.submit({"n": index, "delay": 0.01 * index})
                for index in range(3)
            ]
            views = [
                view
                async for view in engine.iter_results_async(
                    [*ids, "missing", ids[0]], timeout=10,
                )
            ]
            assert len(views) == 3
            assert {view["task_id"] for view in views} == set(ids)
            assert all(view["status"] == "success" for view in views)
        finally:
            await engine.stop()

    async def test_scheduler_forwards_iter_results_and_as_completed(self):
        async def work(data):
            return {"n": data["n"]}

        scheduler = TaskScheduler(work, config=SchedulerConfig.memory())
        scheduler.start()
        try:
            ids = [await scheduler.submit_async({"n": index}) for index in range(2)]
            views = [
                view
                async for view in scheduler.iter_results_async(ids, timeout=10)
            ]
            assert len(views) == 2
            assert all(view["status"] == "success" for view in views)

            sync_ids = [await scheduler.submit_async({"n": index}) for index in range(2)]
            sync_views = list(scheduler.as_completed(sync_ids, timeout=10))
            assert len(sync_views) == 2
            assert {view["task_id"] for view in sync_views} == set(sync_ids)
        finally:
            scheduler.shutdown()
