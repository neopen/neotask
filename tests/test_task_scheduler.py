"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_task_scheduler.py
@Description: TaskScheduler 单元测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""
import asyncio
import time
from datetime import datetime, timedelta
from typing import Dict, Any
from unittest.mock import Mock

import pytest

from neotask import SchedulerConfig, TaskScheduler
from neotask.models.schedule import PeriodicTask
from neotask.models.task import TaskStatus


# ========== 测试辅助函数 ==========

async def echo_executor(data: Dict[str, Any]) -> Dict[str, Any]:
    """回显执行器"""
    return {"echo": data, "timestamp": time.time()}


async def counter_executor(data: Dict[str, Any]) -> Dict[str, Any]:
    """计数器执行器，记录调用次数"""
    counter = data.get("counter", 0)
    return {"counter": counter + 1, "data": data}


# ========== 测试类 ==========

class TestTaskSchedulerInit:
    """测试 TaskScheduler 初始化"""

    def test_default_init(self):
        """测试默认初始化"""
        scheduler = TaskScheduler()
        assert scheduler._config is not None
        assert scheduler._config.memory()
        assert not scheduler._running

    def test_custom_config(self):
        """测试自定义配置"""
        config = SchedulerConfig(
            storage_type="sqlite",
            sqlite_path="test_scheduler.db",
            worker_concurrency=5,
            max_retries=3,
            scan_interval=0.5
        )
        scheduler = TaskScheduler(config=config)
        assert scheduler._config.sqlite()
        assert scheduler._config.worker_concurrency == 5
        assert scheduler._config.scan_interval == 0.5

    def test_with_executor(self):
        """测试带执行器的初始化"""
        scheduler = TaskScheduler(executor=echo_executor)
        assert scheduler._pool is not None

    def test_context_manager(self):
        """测试上下文管理器"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            assert scheduler._running
            task_id = scheduler.submit({"test": "data"})
            assert task_id is not None
        assert not scheduler._running


class TestTaskSchedulerDelayed:
    """测试延时任务"""

    def test_submit_delayed_sync(self):
        """测试同步延时任务"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            start = time.time()
            task_id = scheduler.submit_delayed(
                {"test": "delayed"},
                delay_seconds=1.0
            )
            elapsed = time.time() - start

            # 提交应该是即时的
            assert elapsed < 0.1
            assert task_id is not None

            # 等待结果
            result = scheduler.wait_for_result(task_id, timeout=5)
            assert result["echo"]["test"] == "delayed"

            # 实际执行时间应该 >= 延迟时间
            assert result["timestamp"] - start >= 0.9

    @pytest.mark.asyncio
    async def test_submit_delayed_async(self):
        """测试异步延时任务"""
        scheduler = TaskScheduler(executor=echo_executor)
        scheduler.start()

        start = time.time()
        task_id = await scheduler.submit_delayed_async(
            {"test": "async_delayed"},
            delay_seconds=0.5
        )

        result = await scheduler.wait_for_result_async(task_id, timeout=5)

        assert result["echo"]["test"] == "async_delayed"
        assert result["timestamp"] - start >= 0.4

        scheduler.shutdown()

    def test_submit_at(self):
        """测试指定时间点执行"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            execute_at = datetime.now() + timedelta(seconds=1)
            start = time.time()

            task_id = scheduler.submit_at(
                {"test": "at_time"},
                execute_at=execute_at
            )

            result = scheduler.wait_for_result(task_id, timeout=5)

            assert result["echo"]["test"] == "at_time"
            assert result["timestamp"] - start >= 0.9

    def test_multiple_delayed_tasks(self):
        """测试多个延时任务"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            delays = [0.5, 1.0, 1.5]
            task_ids = []
            start = time.time()

            for delay in delays:
                task_id = scheduler.submit_delayed(
                    {"delay": delay},
                    delay_seconds=delay
                )
                task_ids.append(task_id)

            # 等待所有任务完成
            for task_id in task_ids:
                result = scheduler.wait_for_result(task_id, timeout=5)
                delay = result["echo"]["delay"]
                # 验证执行时间
                assert result["timestamp"] - start >= delay - 0.1


class TestTaskSchedulerImmediate:
    """测试即时任务"""

    def test_submit_immediate(self):
        """测试提交即时任务"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_id = scheduler.submit({"test": "immediate"})
            result = scheduler.wait_for_result(task_id, timeout=5)
            assert result["echo"]["test"] == "immediate"

    @pytest.mark.asyncio
    async def test_submit_immediate_async(self):
        """测试异步提交即时任务"""
        scheduler = TaskScheduler(executor=echo_executor)
        scheduler.start()

        task_id = await scheduler.submit_async({"test": "async_immediate"})
        result = await scheduler.wait_for_result_async(task_id, timeout=5)
        assert result["echo"]["test"] == "async_immediate"

        scheduler.shutdown()

    def test_submit_with_priority(self):
        """测试不同优先级"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            tasks = []
            priorities = [0, 1, 2, 3]  # CRITICAL, HIGH, NORMAL, LOW

            for priority in priorities:
                task_id = scheduler.submit(
                    {"priority": priority},
                    priority=priority
                )
                tasks.append(task_id)

            for task_id in tasks:
                result = scheduler.wait_for_result(task_id, timeout=5)
                assert result is not None


class TestTaskSchedulerFallback:
    """未启用 PeriodicTaskManager 时的降级调度路径"""

    @pytest.mark.asyncio
    async def test_max_runs_one_submits_first_execution_before_removal(self):
        scheduler = TaskScheduler(
            executor=echo_executor,
            config=SchedulerConfig(scan_interval=0.001),
        )
        scheduler._pool = Mock()
        scheduler._running = True
        scheduler._periodic_tasks["periodic_1"] = PeriodicTask(
            task_id="periodic_1",
            data={"value": 1},
            interval_seconds=60,
            priority=2,
            next_run=datetime.now() - timedelta(seconds=1),
            max_runs=1,
        )
        loop_task = asyncio.create_task(scheduler._scheduler_loop())
        try:
            deadline = time.monotonic() + 2
            while not scheduler._pool.submit.called and time.monotonic() < deadline:
                await asyncio.sleep(0.005)

            scheduler._pool.submit.assert_called_once()
            args = scheduler._pool.submit.call_args.args
            assert args[0] == {"value": 1}
            assert args[1].startswith("EXEC_periodic_1_1_")
            assert "periodic_1" not in scheduler._periodic_tasks
        finally:
            scheduler._running = False
            scheduler._stop_event.set()
            await loop_task


class TestTaskSchedulerStats:
    """测试统计信息"""

    def test_get_stats(self):
        """测试获取统计信息"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            # 提交一些任务
            task_ids = []
            for i in range(5):
                task_id = scheduler.submit({"id": i})
                task_ids.append(task_id)

            # 等待完成
            for task_id in task_ids:
                scheduler.wait_for_result(task_id, timeout=5)

            stats = scheduler.get_stats()

            assert "queue_size" in stats
            assert "total" in stats
            assert "completed" in stats
            assert "pending" in stats

    def test_get_queue_size(self):
        """测试获取队列大小"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            initial = scheduler.get_queue_size()
            assert initial == 0

            # 提交延迟任务（不会立即入队）
            scheduler.submit_delayed({"test": "delayed"}, delay_seconds=1)

            # 提交即时任务
            scheduler.submit({"test": "immediate"})

            size = scheduler.get_queue_size()
            assert size >= 1


class TestTaskSchedulerEvents:
    """测试事件回调"""

    def test_event_callbacks(self):
        """测试事件回调"""
        events = []

        async def on_created(event):
            events.append(("created", event.task_id))

        async def on_completed(event):
            events.append(("completed", event.task_id))

        with TaskScheduler(executor=echo_executor) as scheduler:
            scheduler.on_created(on_created)
            scheduler.on_completed(on_completed)

            task_id = scheduler.submit({"test": "events"})
            scheduler.wait_for_result(task_id, timeout=5)

            # 等待事件处理
            time.sleep(0.5)

            event_types = [e[0] for e in events]
            assert "created" in event_types
            assert "completed" in event_types


class TestTaskSchedulerEdgeCases:
    """测试边界情况"""

    def test_zero_delay(self):
        """测试零延迟"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            start = time.time()
            task_id = scheduler.submit_delayed({"test": "zero"}, delay_seconds=0)
            result = scheduler.wait_for_result(task_id, timeout=5)

            elapsed = time.time() - start
            assert elapsed < 1.0
            assert result is not None

    def test_negative_delay(self):
        """测试负延迟（应该当作0处理）"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            start = time.time()
            task_id = scheduler.submit_delayed({"test": "negative"}, delay_seconds=-1)
            result = scheduler.wait_for_result(task_id, timeout=5)

            elapsed = time.time() - start
            assert elapsed < 1.0
            assert result is not None

    def test_very_long_delay(self):
        """测试长延迟（取消任务）"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_id = scheduler.submit_delayed(
                {"test": "long"},
                delay_seconds=3600  # 1小时
            )

            # 立即取消
            cancelled = scheduler.cancel(task_id)
            assert cancelled is True

            status = scheduler.get_status(task_id)
            assert status == TaskStatus.CANCELLED.value

    def test_concurrent_schedulers(self):
        """测试多个调度器并发"""
        scheduler1 = TaskScheduler(executor=echo_executor)
        scheduler2 = TaskScheduler(executor=echo_executor)

        scheduler1.start()
        scheduler2.start()

        task1 = scheduler1.submit({"scheduler": 1})
        task2 = scheduler2.submit({"scheduler": 2})

        result1 = scheduler1.wait_for_result(task1, timeout=5)
        result2 = scheduler2.wait_for_result(task2, timeout=5)

        assert result1["echo"]["scheduler"] == 1
        assert result2["echo"]["scheduler"] == 2

        scheduler1.shutdown()
        scheduler2.shutdown()

    def test_mixed_task_types(self):
        """测试混合任务类型"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            # 即时任务
            immediate_id = scheduler.submit({"type": "immediate"})

            # 延时任务
            delayed_id = scheduler.submit_delayed({"type": "delayed"}, delay_seconds=0.5)

            # 周期任务
            periodic_id = scheduler.submit_interval({"type": "periodic"}, interval_seconds=1)

            # 等待完成
            scheduler.wait_for_result(immediate_id, timeout=5)
            scheduler.wait_for_result(delayed_id, timeout=5)

            # 清理周期任务
            scheduler.cancel_periodic(periodic_id)

            # 验证结果
            result1 = scheduler.get_result(immediate_id)
            result2 = scheduler.get_result(delayed_id)

            assert result1["result"]["echo"]["type"] == "immediate"
            assert result2["result"]["echo"]["type"] == "delayed"


class TestTaskSchedulerStress:
    """压力测试"""

    def test_many_delayed_tasks(self):
        """测试大量延时任务"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_ids = []
            start = time.time()

            # 提交 100 个延时任务
            for i in range(100):
                task_id = scheduler.submit_delayed(
                    {"id": i},
                    delay_seconds=0.1
                )
                task_ids.append(task_id)

            # 等待所有任务完成
            for task_id in task_ids:
                scheduler.wait_for_result(task_id, timeout=10)

            elapsed = time.time() - start
            assert elapsed < 5  # 应该快速完成

            # 验证所有任务都完成
            for task_id in task_ids:
                status = scheduler.get_status(task_id)
                assert status == TaskStatus.SUCCESS.value

    def test_many_periodic_tasks(self):
        """测试大量周期任务"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_ids = []

            # 创建 50 个周期任务
            for i in range(50):
                task_id = scheduler.submit_interval(
                    {"id": i},
                    interval_seconds=60,  # 长间隔，避免太多执行
                    run_immediately=False
                )
                task_ids.append(task_id)

            periodic_tasks = scheduler.get_periodic_tasks()
            assert len(periodic_tasks) == 50

            # 清理
            for task_id in task_ids:
                scheduler.cancel_periodic(task_id)

            assert len(scheduler.get_periodic_tasks()) == 0


class TestTaskSchedulerCron:
    """测试Cron任务"""

    def test_submit_cron(self):
        """测试Cron任务"""
        execution_count = 0

        async def cron_executor(data):
            nonlocal execution_count
            execution_count += 1
            return {"count": execution_count}

        with TaskScheduler(executor=cron_executor) as scheduler:
            task_id = scheduler.submit_cron(
                {"test": "cron"},
                cron_expr="*/1 * * * *"
            )

            # 等待足够时间让任务执行
            time.sleep(1.5)

            # 取消任务
            scheduler.cancel_periodic(task_id)

            # 由于 Cron 解析返回 5 秒后，所以可能还没执行
            # 这里只验证任务已注册
            assert task_id is not None

    def test_submit_cron_predefined_alias(self):
        """测试 @hourly 等预定义别名可被 submit_cron 正常注册

        回归：is_valid 只走 croniter 会放行别名，而调度器内部 parse 只认 5 字段。
        """
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_id = scheduler.submit_cron({"test": "cron"}, cron_expr="@hourly")
            detail = scheduler.get_periodic_task(task_id)

            assert detail is not None
            assert detail["cron_expr"] == "@hourly"
            assert detail["next_run"] is not None
            assert scheduler.cancel_periodic(task_id) is True


class TestTaskSchedulerQuery:
    """测试任务查询"""

    def test_get_status(self):
        """测试获取状态"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_id = scheduler.submit({"test": "status"})

            # 等待一小段时间让任务可能完成
            time.sleep(0.1)

            # 状态可能是 PENDING 或 SUCCESS
            status = scheduler.get_status(task_id)
            assert status in [TaskStatus.PENDING.value, TaskStatus.SUCCESS.value]


class TestTaskSchedulerQueueControl:
    """测试队列控制"""

    def test_pause_resume(self):
        """测试暂停/恢复"""
        execution_times = []

        async def recording_executor(data):
            execution_times.append(time.time())
            return {"time": execution_times[-1]}

        with TaskScheduler(executor=recording_executor) as scheduler:
            # 提交多个任务
            for i in range(5):
                scheduler.submit({"id": i})

            # 等待一些任务开始执行
            time.sleep(0.5)
            initial_count = len(execution_times)

            # 暂停
            scheduler.pause()

            # 记录当前执行次数
            count_before_resume = len(execution_times)

            # 等待一小段时间，不应该有新任务执行
            time.sleep(0.3)
            assert len(execution_times) == count_before_resume

            # 恢复
            scheduler.resume()

            # 等待所有任务完成
            time.sleep(2)

            # 恢复后应该执行了剩余任务
            assert len(execution_times) >= 5


class TestTaskSchedulerTaskManagement:
    """测试任务管理"""

    def test_task_exists(self):
        """测试任务存在性"""
        with TaskScheduler(executor=echo_executor) as scheduler:
            task_id = scheduler.submit({"test": "exists"})
            # 等待任务被创建
            time.sleep(0.1)
            assert scheduler.task_exists(task_id) is True
            assert scheduler.task_exists("nonexistent") is False

    async def test_task_exists_async(self):
        """测试异步存在性检查（v1.1.0 补齐 TaskScheduler 的异步形态）"""
        scheduler = TaskScheduler(executor=echo_executor)
        scheduler.start()
        try:
            task_id = await scheduler.submit_async({"test": "exists_async"})
            assert await scheduler.task_exists_async(task_id) is True
            assert await scheduler.task_exists_async("nonexistent") is False
        finally:
            scheduler.shutdown()

    def test_report_failure_delegates_to_pool(self):
        """测试显式业务失败上报（TaskScheduler 委托给内部 TaskPool）"""
        async def slow_executor(data: Dict[str, Any]) -> Dict[str, Any]:
            await asyncio.sleep(5)
            return data

        with TaskScheduler(executor=slow_executor) as scheduler:
            task_id = scheduler.submit({"n": 1})

            # 等到任务真正进入 RUNNING，显式上报只接受运行中的任务
            for _ in range(100):
                if scheduler.get_status(task_id) == "running":
                    break
                time.sleep(0.02)

            assert scheduler.report_failure(task_id, "cancelled_by_reviewer", "manual") is True

            deadline = time.time() + 5
            while scheduler.get_status(task_id) != "failed" and time.time() < deadline:
                time.sleep(0.02)

            task = scheduler.get_task(task_id)
            assert task["status"] == "failed"
            assert task["failure_reason"] == "cancelled_by_reviewer"
            assert task["error"] == "cancelled_by_reviewer: manual"


class TestTaskSchedulerIntegration:
    """集成测试"""

    def test_multiple_task_types(self):
        """测试多种任务类型混合"""
        results = {
            "delayed": False,
            "interval": 0
        }

        async def unified_executor(data):
            task_type = data.get("type", "unknown")
            if task_type == "delayed":
                results["delayed"] = True
                print(f"[executor] 延时任务执行: {data}")
            elif task_type == "interval":
                results["interval"] += 1
                print(f"[executor] 周期任务执行: count={results['interval']}")
            return {"status": task_type}

        async def run_test():
            config = SchedulerConfig.memory()
            config.scan_interval = 0.1  # 提高调度精度
            # 注意：不要设置 enable_periodic_manager = False

            scheduler = TaskScheduler(executor=unified_executor, config=config)

            # 关键修复：显式启动 scheduler，并等待启动完成
            scheduler.start()
            await asyncio.sleep(0.3)  # 等待调度器启动

            try:
                # 提交延时任务
                delayed_id = await scheduler.submit_delayed_async(
                    {"type": "delayed", "test": "delayed"},
                    delay_seconds=1.0
                )
                print(f"[test] 延时任务已提交: {delayed_id}")

                # 提交周期任务
                interval_id = scheduler.submit_interval(
                    {"type": "interval", "test": "interval"},
                    interval_seconds=0.5,
                    run_immediately=True
                )
                print(f"[test] 周期任务已提交: {interval_id}")

                # 等待执行（给足够时间让周期任务执行多次）
                await asyncio.sleep(2.5)

                # 取消周期任务
                scheduler.cancel_periodic(interval_id)
                print(f"[test] 周期任务已取消，执行次数: {results['interval']}")

                # 等待延时任务完成
                await scheduler.wait_for_result_async(delayed_id, timeout=2.0)
                print(f"[test] 延时任务已完成")

                return results

            finally:
                scheduler.shutdown()

        # 运行测试
        import asyncio
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            final_results = loop.run_until_complete(run_test())
        finally:
            loop.close()

        print(f"\n[assert] delayed={final_results['delayed']}, interval={final_results['interval']}")
        assert final_results["delayed"] is True
        assert final_results["interval"] >= 2

    def test_multiple_task_types_sync(self):
        """测试多种任务类型混合 - 同步版本"""
        results = {
            "delayed": False,
            "interval": 0
        }

        async def unified_executor(data):
            task_type = data.get("type", "unknown")
            if task_type == "delayed":
                results["delayed"] = True
                print(f"[executor] 延时任务执行")
            elif task_type == "interval":
                results["interval"] += 1
                print(f"[executor] 周期任务执行: {results['interval']}")
            return {"status": task_type}

        config = SchedulerConfig.memory()
        config.scan_interval = 0.1

        scheduler = TaskScheduler(executor=unified_executor, config=config)
        scheduler.start()
        time.sleep(0.3)  # 等待调度器启动

        try:
            # 提交延时任务（同步）
            delayed_id = scheduler.submit_delayed(
                {"type": "delayed", "test": "delayed"},
                delay_seconds=1.0
            )
            print(f"[test] 延时任务已提交")

            # 提交周期任务
            interval_id = scheduler.submit_interval(
                {"type": "interval", "test": "interval"},
                interval_seconds=0.5,
                run_immediately=True
            )
            print(f"[test] 周期任务已提交")

            # 等待执行
            time.sleep(2.5)

            # 取消周期任务
            scheduler.cancel_periodic(interval_id)
            print(f"[test] 周期任务已取消，执行次数: {results['interval']}")

            # 等待延时任务完成
            scheduler.wait_for_result(delayed_id, timeout=2.0)
            print(f"[test] 延时任务已完成")

        finally:
            scheduler.shutdown()

        print(f"\n[assert] delayed={results['delayed']}, interval={results['interval']}")
        assert results["delayed"] is True
        assert results["interval"] >= 2


# ========== 运行测试 ==========

if __name__ == "__main__":
    pytest.main([__file__, "-v", "-s"])
    # pytest.main([__file__, "-v", "--asyncio-mode=auto"])


class TestTaskSchedulerLifecycleRace:
    """start/shutdown 必须由同一把生命周期锁串行化

    已确证的回归路径是停机中的重启：``shutdown`` 会停在 ``_pool.shutdown`` 数秒，
    期间并发 ``submit`` 走进 ``start()`` 就地把 ``_stop_event`` 清空，把尚未退出的
    旧调度线程重新唤醒，得到两条同时扫描 ``_periodic_tasks`` 的循环——每次触发都
    重复提交。``start``/``shutdown`` 加锁后该路径被拒；并发首启的不变量（只允许一
    条调度线程）也一并断言。
    """

    def test_concurrent_start_creates_single_scheduler_thread(self):
        import threading as _threading

        entered = []
        release = _threading.Event()

        scheduler = TaskScheduler(
            executor=echo_executor,
            config=SchedulerConfig(
                storage_type="memory",
                worker_concurrency=1,
                enable_periodic_manager=True,
            ),
        )
        original = scheduler._start_scheduler_thread

        def spy():
            entered.append(_threading.current_thread())
            # 放大竞态窗口：原版在这里还没置 _running，第二个线程会完整重跑一遍
            release.wait(timeout=3)
            original()

        scheduler._start_scheduler_thread = spy

        threads = [
            _threading.Thread(target=scheduler.start) for _ in range(4)
        ]
        try:
            for thread in threads:
                thread.start()
            # 让首个 start() 通过窗口后再放行，其余线程必须短路返回
            release.set()
            for thread in threads:
                thread.join(timeout=20)
                assert not thread.is_alive()

            assert len(entered) == 1, f"scheduler thread started {len(entered)} times"
        finally:
            scheduler.shutdown(graceful=False, timeout=5)

    def test_ensure_running_rejects_restart_during_shutdown(self):
        scheduler = TaskScheduler(
            executor=echo_executor,
            config=SchedulerConfig(storage_type="memory", worker_concurrency=1),
        )
        scheduler.start()
        try:
            # 模拟停机进行中：_shutdown 先置 _running=False，再允许惰性重启的话
            # 就会清空 _stop_event 复活尚未退出的旧调度线程
            scheduler._running = False
            scheduler._shutting_down = True
            with pytest.raises(RuntimeError, match="shutting down"):
                scheduler._ensure_running()
        finally:
            scheduler._shutting_down = False
            scheduler.shutdown(graceful=False, timeout=5)
