"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_shutdown_recovery_matrix.py
@Description: 停机与重启行为矩阵 — pending / running / waiting / 周期任务
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/1
"""

import asyncio
import logging
import time

from neotask import SchedulerConfig, TaskPool, TaskPoolConfig, TaskScheduler
from neotask.core.signal import wait_for_signal
from neotask.models.config import EventStoreConfig
from neotask.models.task import Task, TaskStatus
from neotask.storage.sqlite import SQLiteTaskRepository


def _wait_until(predicate, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def test_graceful_shutdown_finishes_queued_pending_and_running_tasks():
    """优雅停机应等待队列清空：排队中的 pending 与运行中的任务都执行完成。"""
    executed = []

    async def work(data):
        executed.append(data["i"])
        await asyncio.sleep(0.05)
        return data

    config = TaskPoolConfig.memory()
    config.worker_concurrency = 1
    pool = TaskPool(work, config=config)
    pool.start()
    try:
        for index in range(3):
            pool.submit({"i": index})
        pool.shutdown(graceful=True, timeout=10)
    finally:
        if pool._running:
            pool.shutdown(graceful=False)

    assert executed == [0, 1, 2]


def test_non_graceful_shutdown_keeps_queued_pending_for_restart(tmp_path):
    """非优雅停机不丢排队任务：重启后恢复并执行遗留的 pending 任务。"""
    db = str(tmp_path / "shutdown-pending.db")
    task_id = "TSK-crash-pending"

    # 直接落一条 PENDING 任务，模拟进程崩溃时队列里尚未开始执行的任务；
    # 绕过 pause/submit 与 worker 出队的竞态，测试只关注恢复语义。
    async def seed():
        repo = SQLiteTaskRepository(db)
        try:
            await repo.save(Task(task_id=task_id, data={"i": 1}, status=TaskStatus.PENDING))
        finally:
            await repo.close()

    asyncio.run(seed())

    recovered = TaskPool(lambda data: data, config=TaskPoolConfig.sqlite(db))
    recovered.start()
    try:
        assert recovered.wait_for_result(task_id, timeout=10) == {"i": 1}
        assert recovered.get_status(task_id) == "success"
    finally:
        recovered.shutdown()


def test_waiting_task_is_not_drained_or_cancelled_on_shutdown(tmp_path):
    """waiting 任务停机时既不被 drain 执行，也不被取消；重启后可继续 signal。"""

    async def approval(data):
        return {"approved": await wait_for_signal("approval")}

    db = str(tmp_path / "shutdown-waiting.db")
    first = TaskPool(approval, config=TaskPoolConfig.sqlite(db))
    first.start()
    try:
        task_id = first.submit({})
        assert _wait_until(lambda: first.get_status(task_id) == "waiting")
        first.shutdown(graceful=True, timeout=10)
    finally:
        if first._running:
            first.shutdown(graceful=False)

    recovered = TaskPool(approval, config=TaskPoolConfig.sqlite(db))
    recovered.start()
    try:
        assert recovered.get_status(task_id) == "waiting"
        assert recovered._run_coroutine(recovered._queue_scheduler.size()) == 0
        assert recovered.signal(task_id, "after-restart") is True
        assert recovered.wait_for_result(task_id, timeout=10) == {"approved": "after-restart"}
    finally:
        recovered.shutdown()


def test_periodic_schedule_is_not_executed_by_shutdown_and_survives_restart(tmp_path):
    """周期任务停机时只停止调度、不补跑一次；重启后定义仍然存在。"""
    calls = []

    async def work(data):
        calls.append(data)
        return data

    db = str(tmp_path / "shutdown-periodic.db")
    first = TaskScheduler(work, config=SchedulerConfig.sqlite(db))
    first.start()
    try:
        first.submit_interval(
            {"job": "report"},
            interval_seconds=3600,
            run_immediately=False,
            name="nightly",
        )
        first.shutdown(graceful=True, timeout=10)
    finally:
        if first._running:
            first.shutdown(graceful=False)

    assert calls == []

    recovered = TaskScheduler(work, config=SchedulerConfig.sqlite(db))
    recovered.start()
    try:
        restored = recovered.get_periodic_tasks()
        assert any(task["name"] == "nightly" for task in restored)
    finally:
        recovered.shutdown(graceful=False)
    assert calls == []


def test_cron_schedule_is_not_executed_by_shutdown_and_survives_restart(tmp_path):
    """Cron 任务停机时不补跑；重启后定义仍存在且不立即触发。"""
    calls = []

    async def work(data):
        calls.append(data)
        return data

    db = str(tmp_path / "shutdown-cron.db")
    first = TaskScheduler(work, config=SchedulerConfig.sqlite(db))
    first.start()
    try:
        first.submit_cron({"job": "yearly"}, "0 0 1 1 *", name="yearly")
        first.shutdown(graceful=True, timeout=10)
    finally:
        if first._running:
            first.shutdown(graceful=False)

    assert calls == []

    recovered = TaskScheduler(work, config=SchedulerConfig.sqlite(db))
    recovered.start()
    try:
        restored = recovered.get_periodic_tasks()
        assert any(task["name"] == "yearly" for task in restored)
    finally:
        recovered.shutdown(graceful=False)
    assert calls == []


def test_unenqueued_pending_is_visible_in_metrics_after_restart(tmp_path):
    """显式创建但从未入队的 pending 需在重启后计数可见且不被自动执行。"""
    db = str(tmp_path / "unenqueued-pending.db")
    first = TaskPool(lambda data: data, config=TaskPoolConfig.sqlite(db))
    first.start()
    try:
        task_id = first.create_pending_task({"x": 1})
        assert first.get_metrics()["unenqueued_pending"] == 1
    finally:
        first.shutdown(graceful=False)

    recovered = TaskPool(lambda data: data, config=TaskPoolConfig.sqlite(db))
    recovered.start()
    try:
        assert recovered.get_metrics()["unenqueued_pending"] == 1
        assert recovered.get_status(task_id) == "pending"
        assert recovered._run_coroutine(recovered._queue_scheduler.size()) == 0
    finally:
        recovered.shutdown()


def test_dependency_blocked_children_not_counted_as_unenqueued(tmp_path, caplog):
    """重启后被父依赖阻塞的子任务不算“从未入队”，执行完成后告警应消失。"""
    db = str(tmp_path / "dependency-unenqueued.db")

    async def work(data):
        return data

    first = TaskPool(work, config=TaskPoolConfig.sqlite(db, node_id="dep-1"))
    first.start()
    try:
        first.pause()
        task_ids = first.submit_chain(
            [{"data": {"step": 1}}, {"data": {"step": 2}}, {"data": {"step": 3}}]
        )
        assert [first.get_status(task_id) for task_id in task_ids] == [
            "pending",
            "pending",
            "pending",
        ]
    finally:
        first.shutdown(graceful=False)

    recovered = TaskPool(work, config=TaskPoolConfig.sqlite(db, node_id="dep-2"))
    recovered.start()
    try:
        assert _wait_until(
            lambda: all(
                recovered.get_status(task_id) == "success"
                for task_id in task_ids
            ),
            timeout=10.0,
        )
        assert recovered.get_metrics()["unenqueued_pending"] == 0
    finally:
        with caplog.at_level(logging.WARNING, logger="NeoTask"):
            recovered.shutdown()
    assert "pending task(s) were created but never enqueued" not in caplog.text


def test_unenqueued_warning_lists_task_ids_and_action(tmp_path, caplog):
    """真正的显式未入队任务需在告警中给出 task_id 与处理建议。"""
    db = str(tmp_path / "explicit-unenqueued.db")
    pool = TaskPool(lambda data: data, config=TaskPoolConfig.sqlite(db))
    pool.start()
    task_id = pool.create_pending_task({"x": 1})
    with caplog.at_level(logging.WARNING, logger="NeoTask"):
        pool.shutdown(graceful=False)
    assert "1 pending task(s) were created but never enqueued" in caplog.text
    assert task_id in caplog.text
    assert "enqueue_task() or delete()" in caplog.text


async def test_async_event_consumer_registration_uses_pool_loop(tmp_path, caplog):
    """外部循环 await 注册事件消费者时，消费任务仍归属任务池循环并干净停机。"""
    db = str(tmp_path / "async-consumer.db")
    delivered = []

    async def handler(record):
        delivered.append(record.sequence)

    config = TaskPoolConfig.sqlite(db)
    config.event_store = EventStoreConfig(
        enabled=True,
        prune_interval=0,
        delivery_poll_interval=0.01,
    )
    config.enable_reclaimer = False
    config.enable_heartbeat = False
    with caplog.at_level(logging.ERROR, logger="NeoTask"):
        async with TaskPool(lambda data: data, config=config) as pool:
            await pool.register_event_consumer_async(
                "audit", handler, start_from="earliest"
            )
            task_id = await pool.submit_async({"n": 1})
            assert await pool.wait_for_result_async(task_id, timeout=10) == {"n": 1}
            deadline = time.time() + 10
            while time.time() < deadline:
                metrics = await pool.get_metrics_async()
                lag = metrics["event_store"]["consumer_lag"]
                if len(delivered) >= 3 and lag.get("audit") == 0:
                    break
                await asyncio.sleep(0.02)
            assert len(delivered) >= 3
    assert "Failed to stop components" not in caplog.text
    assert "different loop" not in caplog.text
