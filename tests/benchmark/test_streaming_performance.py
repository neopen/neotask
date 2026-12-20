"""v1.13 C1 流式结果回收性能测试（iter_results_async / as_completed 与 wait_all 对比）。"""

import asyncio
import statistics
import time

import pytest

from neotask import TaskPool, TaskPoolConfig


async def noop_executor(data):
    return {"index": data.get("index")}


def _pool_config(concurrency: int) -> TaskPoolConfig:
    config = TaskPoolConfig.memory()
    config.worker_concurrency = concurrency
    config.max_retries = 0
    config.enable_metrics = False
    config.enable_health_check = False
    return config


async def _measure_async_mode(mode: str, tasks: int, concurrency: int) -> float:
    pool = TaskPool(noop_executor, _pool_config(concurrency))
    pool.start()
    try:
        await pool.pause_async()
        task_ids = await pool.submit_many_async(
            [{"index": index} for index in range(tasks)]
        )
        started = time.perf_counter()
        await pool.resume_async()
        if mode == "wait_all":
            views = await pool.wait_all_async(task_ids, timeout=60)
        else:
            views = [
                view
                async for view in pool.iter_results_async(task_ids, timeout=60)
            ]
        elapsed = time.perf_counter() - started
        assert len(views) == tasks
        for view in views:
            assert view is not None
            assert view["status"] == "success"
        return tasks / elapsed if elapsed > 0 else 0.0
    finally:
        pool.shutdown(graceful=True, timeout=10)


def _measure_sync_as_completed(tasks: int, concurrency: int) -> float:
    pool = TaskPool(noop_executor, _pool_config(concurrency))
    pool.start()
    try:
        pool.pause()
        task_ids = pool.submit_many(
            [{"index": index} for index in range(tasks)]
        )
        started = time.perf_counter()
        pool.resume()
        views = list(pool.as_completed(task_ids, timeout=60))
        elapsed = time.perf_counter() - started
        assert len(views) == tasks
        for view in views:
            assert view["status"] == "success"
        return tasks / elapsed if elapsed > 0 else 0.0
    finally:
        pool.shutdown(graceful=True, timeout=10)


@pytest.mark.benchmark
class TestStreamingPerformance:
    def test_wait_all_and_iter_results_throughput(self):
        tasks = 1000
        concurrency = 8
        rounds = 3
        samples = {"wait_all": [], "iter_results": []}
        for _ in range(rounds):
            samples["wait_all"].append(
                asyncio.run(_measure_async_mode("wait_all", tasks, concurrency))
            )
            samples["iter_results"].append(
                asyncio.run(
                    _measure_async_mode("iter_results", tasks, concurrency)
                )
            )

        wait_median = statistics.median(samples["wait_all"])
        stream_median = statistics.median(samples["iter_results"])
        print(
            f"\n流式等待吞吐 ({tasks} 任务 / {concurrency} workers / "
            f"{rounds} 轮中位):"
        )
        print(f"   wait_all:        {wait_median:.2f} tasks/s")
        print(f"   iter_results:    {stream_median:.2f} tasks/s")
        ratio = stream_median / wait_median if wait_median > 0 else 0.0
        print(f"   ratio:           {ratio:.3f}x")
        assert wait_median > 0
        assert stream_median > 0

    def test_as_completed_sync_throughput(self):
        tasks = 500
        concurrency = 8
        rounds = 2
        samples = [
            _measure_sync_as_completed(tasks, concurrency)
            for _ in range(rounds)
        ]
        median = statistics.median(samples)
        print(
            f"\n同步 as_completed 吞吐 ({tasks} 任务 / {concurrency} workers):"
        )
        print(f"   as_completed:    {median:.2f} tasks/s")
        sample_text = ", ".join(f"{value:.0f}" for value in samples)
        print(f"   samples:         {sample_text}")
        assert median > 0
