"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: run_wait_stream.py
@Description: v1.13 流式等待基准 - wait_all / iter_results_async / as_completed 吞吐对比
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/20
"""

import argparse
import asyncio
import json
import logging
import statistics
import time
from typing import Any, Dict, List, Optional

from neotask.api.task_pool import TaskPool
from neotask.models.config import TaskPoolConfig


async def noop_executor(data: Dict[str, Any]) -> Dict[str, Any]:
    return {"index": data.get("index")}


def _new_pool(concurrency: int, queue_size: int) -> TaskPool:
    config = TaskPoolConfig.memory()
    config.worker_concurrency = concurrency
    config.enable_prefetch = True
    config.max_retries = 0
    config.enable_metrics = False
    config.enable_health_check = False
    config.enable_reporter = False
    config.queue_max_size = queue_size
    pool = TaskPool(executor=noop_executor, config=config)
    pool.start()
    return pool


async def _measure_async_mode(
    mode: str, tasks: int, concurrency: int
) -> Dict[str, Any]:
    pool = _new_pool(concurrency=concurrency, queue_size=tasks + 64)
    try:
        await pool.pause_async()
        task_ids = await pool.submit_many_async(
            [{"index": index} for index in range(tasks)]
        )
        started = time.perf_counter()
        await pool.resume_async()
        if mode == "wait_all":
            views = await pool.wait_all_async(task_ids, timeout=120)
        else:
            views = [
                view
                async for view in pool.iter_results_async(task_ids, timeout=120)
            ]
        elapsed = time.perf_counter() - started
        if len(views) != tasks:
            raise RuntimeError(f"{mode} returned {len(views)}/{tasks} views")
        return {
            "throughput": tasks / elapsed if elapsed > 0 else 0.0,
            "elapsed_s": elapsed,
        }
    finally:
        pool.shutdown(graceful=True, timeout=10)


def _measure_as_completed(tasks: int, concurrency: int) -> Dict[str, Any]:
    pool = _new_pool(concurrency=concurrency, queue_size=tasks + 64)
    try:
        pool.pause()
        task_ids = pool.submit_many(
            [{"index": index} for index in range(tasks)]
        )
        started = time.perf_counter()
        pool.resume()
        views = list(pool.as_completed(task_ids, timeout=120))
        elapsed = time.perf_counter() - started
        if len(views) != tasks:
            raise RuntimeError(
                f"as_completed returned {len(views)}/{tasks} views"
            )
        return {
            "throughput": tasks / elapsed if elapsed > 0 else 0.0,
            "elapsed_s": elapsed,
        }
    finally:
        pool.shutdown(graceful=True, timeout=10)


async def _measure_mode(mode: str, tasks: int, concurrency: int) -> Dict[str, Any]:
    if mode == "as_completed":
        return _measure_as_completed(tasks, concurrency)
    return await _measure_async_mode(mode, tasks, concurrency)


def _parse_modes(text: str) -> List[str]:
    allowed = ("wait_all", "iter_results", "as_completed")
    modes = [part.strip() for part in text.split(",") if part.strip()]
    if not modes or any(mode not in allowed for mode in modes):
        raise argparse.ArgumentTypeError(
            "模式仅支持 wait_all / iter_results / as_completed"
        )
    return modes


async def run(
    tasks: int,
    rounds: int,
    concurrency: int,
    modes: List[str],
) -> Dict[str, Any]:
    results: Dict[str, Any] = {}
    for mode in modes:
        samples: List[float] = []
        durations: List[float] = []
        for _ in range(rounds):
            sample = await _measure_mode(mode, tasks, concurrency)
            samples.append(sample["throughput"])
            durations.append(sample["elapsed_s"])
        results[mode] = {
            "median_throughput": statistics.median(samples),
            "min_throughput": min(samples),
            "max_throughput": max(samples),
            "median_elapsed_s": statistics.median(durations),
            "samples": samples,
        }
    return {
        "environment": {
            "storage": "memory",
            "worker_concurrency": concurrency,
            "prefetch": True,
            "tasks_per_round": tasks,
            "rounds": rounds,
            "modes": modes,
        },
        "results": results,
    }


def _print_report(result: Dict[str, Any]) -> None:
    env = result["environment"]
    print(
        f"环境: 内存队列 / {env['worker_concurrency']} workers / 预取开 / "
        f"每轮 {env['tasks_per_round']} 任务 / {env['rounds']} 轮"
    )
    for mode, data in result["results"].items():
        print(
            f"  {mode:<14} 中位 {data['median_throughput']:.2f} tasks/s  "
            f"[{data['min_throughput']:.2f}, {data['max_throughput']:.2f}]  "
            f"耗时中位 {data['median_elapsed_s']:.3f}s"
        )


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="NeoTask v1.13 流式等待基准：wait_all / iter_results / as_completed"
    )
    parser.add_argument("--tasks", type=int, default=1000, help="每轮任务数")
    parser.add_argument("--rounds", type=int, default=3, help="每模式轮数")
    parser.add_argument("--concurrency", type=int, default=8, help="Worker 并发数")
    parser.add_argument(
        "--modes",
        type=_parse_modes,
        default=["wait_all", "iter_results", "as_completed"],
        help="逗号分隔：wait_all,iter_results,as_completed",
    )
    parser.add_argument("--json", action="store_true", help="以 JSON 输出")
    args = parser.parse_args(argv)

    if args.tasks <= 0 or args.rounds <= 0 or args.concurrency <= 0:
        parser.error("--tasks / --rounds / --concurrency 必须大于 0")

    logging.getLogger("NeoTask").setLevel(logging.ERROR)
    result = asyncio.run(
        run(args.tasks, args.rounds, args.concurrency, args.modes)
    )
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        _print_report(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
