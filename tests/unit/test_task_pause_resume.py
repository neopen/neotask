"""2.0 任务级暂停/恢复：状态机、执行中断、检查点续跑与入队语义。"""

import asyncio

import pytest

from neotask import TaskPool, TaskPoolConfig, TaskStatus, load_checkpoint, save_checkpoint


async def _wait_status(pool, task_id, expected, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        view = await pool.get_task_async(task_id)
        if view is not None and view["status"] == expected.value:
            return view
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"task {task_id} did not reach {expected.value}: {view}")
        await asyncio.sleep(0.01)


async def test_pause_running_task_then_resume_from_checkpoint():
    started = asyncio.Event()
    starts = []

    async def handler(data):
        starts.append(len(starts) + 1)
        if len(starts) == 1:
            await save_checkpoint({"step": 1})
            started.set()
            await asyncio.sleep(30)
            return {"first": True}
        checkpoint = await load_checkpoint()
        return {"restored": checkpoint, "injected": data.get("__checkpoint__")}

    pool = TaskPool(
        handler,
        config=TaskPoolConfig(storage_type="memory", max_retries=0),
    )
    pool.start()
    try:
        task_id = await pool.submit_async({"n": 1})
        await asyncio.wait_for(started.wait(), timeout=2)
        await _wait_status(pool, task_id, TaskStatus.RUNNING)

        assert await pool.pause_task_async(task_id) is True
        paused = await _wait_status(pool, task_id, TaskStatus.PAUSED)
        assert paused["status"] == "paused"
        assert await pool.pause_task_async(task_id) is False

        assert await pool.resume_task_async(task_id) is True
        done = await _wait_status(pool, task_id, TaskStatus.SUCCESS)
        assert len(starts) == 2
        assert '"restored": {"step": 1}' in done["result"]
        assert '"injected": {"step": 1}' in done["result"]
    finally:
        pool.shutdown(graceful=False, timeout=2)


async def test_pause_pending_task_stays_paused_when_queue_resumes():
    async def handler(data):
        return {"checkpoint": data.get("__checkpoint__")}

    pool = TaskPool(
        handler,
        config=TaskPoolConfig(storage_type="memory", max_retries=0),
    )
    pool.start()
    try:
        await pool.pause_async()
        task_id = await pool.submit_async({"queued": True})
        assert await pool.pause_task_async(task_id) is True
        await _wait_status(pool, task_id, TaskStatus.PAUSED)

        await pool.resume_async()
        await asyncio.sleep(0.05)
        still = await pool.get_task_async(task_id)
        assert still["status"] == "paused"

        assert await pool.resume_task_async(task_id) is True
        done = await _wait_status(pool, task_id, TaskStatus.SUCCESS)
        assert '"checkpoint": {}' in done["result"]
    finally:
        pool.shutdown(graceful=False, timeout=2)


async def test_cancel_paused_task():
    async def handler(data):
        await asyncio.sleep(30)

    pool = TaskPool(
        handler,
        config=TaskPoolConfig(storage_type="memory", max_retries=0),
    )
    pool.start()
    try:
        task_id = await pool.submit_async({"n": 1})
        for _ in range(200):
            view = await pool.get_task_async(task_id)
            if view is not None and view["status"] == "running":
                break
            await asyncio.sleep(0.01)
        assert await pool.pause_task_async(task_id) is True
        await _wait_status(pool, task_id, TaskStatus.PAUSED)
        assert await pool.cancel_async(task_id) is True
        await _wait_status(pool, task_id, TaskStatus.CANCELLED)
    finally:
        pool.shutdown(graceful=False, timeout=2)


async def test_pause_resume_persists_across_sqlite_storage(tmp_path):
    started = asyncio.Event()
    calls = []

    async def handler(data):
        calls.append(1)
        if len(calls) == 1:
            await save_checkpoint({"offset": 42})
            started.set()
            await asyncio.sleep(30)
            return {"first": True}
        return {"restored": data.get("__checkpoint__")}

    pool = TaskPool(
        handler,
        config=TaskPoolConfig(
            storage_type="sqlite",
            sqlite_path=str(tmp_path / "pause.db"),
            max_retries=0,
            enable_metrics=False,
            enable_health_check=False,
            enable_reclaimer=False,
            enable_heartbeat=False,
            maintenance_enabled=False,
        ),
    )
    pool.start()
    try:
        task_id = await pool.submit_async({"n": 1})
        await asyncio.wait_for(started.wait(), timeout=2)
        await _wait_status(pool, task_id, TaskStatus.RUNNING)
        assert await pool.pause_task_async(task_id) is True
        await _wait_status(pool, task_id, TaskStatus.PAUSED)

        fresh = await pool._lifecycle.get_task(task_id, refresh=True)
        assert fresh is not None and fresh.status == TaskStatus.PAUSED

        assert await pool.resume_task_async(task_id) is True
        done = await _wait_status(pool, task_id, TaskStatus.SUCCESS)
        assert '"restored": {"offset": 42}' in done["result"]
        assert len(calls) == 2
    finally:
        pool.shutdown(graceful=False, timeout=2)


@pytest.mark.parametrize("status", [TaskStatus.PENDING, TaskStatus.RUNNING, TaskStatus.PAUSED])
def test_task_status_helpers(status):
    from neotask.models.task import Task

    task = Task(task_id="t1", data={}, status=status)
    if status == TaskStatus.PAUSED:
        assert not task.is_terminal()
        task.resume_from_pause()
        assert task.status == TaskStatus.PENDING
    else:
        task.pause()
        assert task.status == TaskStatus.PAUSED
        assert not task.is_terminal()
