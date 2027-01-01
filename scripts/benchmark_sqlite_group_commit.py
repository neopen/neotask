"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: benchmark_sqlite_group_commit.py
@Description: v1.14 C4b SQLite 组提交 A/B 基准 - 交错多轮对比吞吐、p95 延迟与批处理合并率
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import platform
import shutil
import sqlite3
import statistics
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from neotask.api.task_pool import TaskPool
from neotask.models.config import EventStoreConfig, TaskPoolConfig

logging.getLogger("NeoTask").setLevel(logging.CRITICAL)

#: 默认组提交参数（与报告中的 B=16 / 1ms 窗口对齐）
DEFAULT_MAX_BATCH = 16
DEFAULT_WINDOW_MS = 1.0


async def _noop_handler(data: dict[str, Any]) -> dict[str, Any]:
    return {"ok": data.get("i")}


def _percentile(values: list[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * ratio)))
    return ordered[index]


async def run_once(
    tasks: int,
    concurrency: int,
    *,
    group_commit: bool,
    durable_events: bool = False,
    submit_concurrency: int = 1,
    max_batch: int = DEFAULT_MAX_BATCH,
    window_ms: float = DEFAULT_WINDOW_MS,
    timeout: float = 180.0,
) -> dict[str, Any]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="neotask_gc_bench_"))
    db_path = tmp_dir / "tasks.db"
    config = TaskPoolConfig(
        storage_type="sqlite",
        sqlite_path=str(db_path),
        worker_concurrency=concurrency,
        max_retries=0,
        event_store=(EventStoreConfig(enabled=True) if durable_events else EventStoreConfig()),
    )
    config.sqlite_group_commit = group_commit
    config.sqlite_group_commit_max_batch = max_batch
    config.sqlite_group_commit_window_ms = window_ms
    if durable_events:
        config.running_persist_delay = 0.0
    pool = TaskPool(_noop_handler, config=config)
    pool.start()
    try:
        await pool._task_repo.ensure_ready()
        conn = pool._task_repo._conn
        started = datetime.now()
        wall_start = time.perf_counter()
        task_ids: list[str] = []
        submit_concurrency = max(1, submit_concurrency)

        async def _submit_range(indices: range) -> None:
            for index in indices:
                task_ids.append(await pool.submit_async({"i": index}))

        if submit_concurrency == 1:
            await _submit_range(range(tasks))
        else:
            await asyncio.gather(
                *(
                    _submit_range(range(worker, tasks, submit_concurrency))
                    for worker in range(submit_concurrency)
                )
            )
        submit_done = time.perf_counter()
        views = await pool.wait_all_async(task_ids, timeout=timeout)
        finished = time.perf_counter()
        stats = dict(conn._gc_stats)
        wall_ms = (finished - wall_start) * 1000.0
        latencies: list[float] = []
        for view in views:
            if not view or not view.get("created_at") or not view.get("completed_at"):
                continue
            created = datetime.fromisoformat(view["created_at"])
            completed = datetime.fromisoformat(view["completed_at"])
            latencies.append((completed - created).total_seconds() * 1000.0)
        return {
            "tasks": tasks,
            "concurrency": concurrency,
            "group_commit": group_commit,
            "durable_events": durable_events,
            "wall_ms": round(wall_ms, 3),
            "submit_ms": round((submit_done - wall_start) * 1000.0, 3),
            "drain_ms": round((finished - submit_done) * 1000.0, 3),
            "throughput_per_s": round(tasks / (finished - wall_start), 2),
            "latency_p50_ms": round(statistics.median(latencies), 3),
            "latency_p95_ms": round(_percentile(latencies, 0.95), 3),
            "success_rate_pct": round(
                sum(1 for view in views if view and view.get("status") == "success")
                / tasks * 100.0,
                2,
            ),
            "gc_batches": stats["batches"],
            "gc_transactions": stats["transactions"],
            "gc_rollbacks": stats["rollbacks"],
            "gc_commit_failures": stats["commit_failures"],
            "started_at": started.isoformat(timespec="seconds"),
        }
    finally:
        pool.shutdown(graceful=True, timeout=30)
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _median(results: list[dict[str, Any]]) -> dict[str, Any]:
    keys = (
        "wall_ms",
        "submit_ms",
        "drain_ms",
        "throughput_per_s",
        "latency_p50_ms",
        "latency_p95_ms",
        "success_rate_pct",
    )
    aggregated = {key: round(statistics.median([r[key] for r in results]), 3) for key in keys}

    def _sum(key: str) -> int:
        return sum(int(r[key]) for r in results)

    aggregated.update(
        {
            "rounds": len(results),
            "gc_batches": _sum("gc_batches"),
            "gc_transactions": _sum("gc_transactions"),
            "gc_rollbacks": _sum("gc_rollbacks"),
            "gc_commit_failures": _sum("gc_commit_failures"),
            "samples": results,
        }
    )
    return aggregated


async def run_ab(args: argparse.Namespace) -> dict[str, Any]:
    task_sets = [int(value) for value in args.tasks.split(",")]
    concurrencies = [int(value) for value in args.concurrency.split(",")]
    rounds = max(1, args.rounds)
    scenarios: list[dict[str, Any]] = []
    for tasks in task_sets:
        for concurrency in concurrencies:
            off_results: list[dict[str, Any]] = []
            on_results: list[dict[str, Any]] = []
            for round_index in range(rounds):
                order = (False, True) if round_index % 2 == 0 else (True, False)
                for group_commit in order:
                    result = await run_once(
                        tasks,
                        concurrency,
                        group_commit=group_commit,
                        durable_events=args.durable_events,
                        submit_concurrency=args.submit_concurrency,
                        max_batch=args.max_batch,
                        window_ms=args.window_ms,
                    )
                    if group_commit:
                        on_results.append(result)
                    else:
                        off_results.append(result)
            off = _median(off_results)
            on = _median(on_results)
            throughput_gain_pct = (
                (on["throughput_per_s"] - off["throughput_per_s"])
                / off["throughput_per_s"]
                * 100.0
                if off["throughput_per_s"]
                else 0.0
            )
            p95_delta_ms = on["latency_p95_ms"] - off["latency_p95_ms"]
            scenario = {
                "tasks": tasks,
                "concurrency": concurrency,
                "durable_events": args.durable_events,
                "group_commit": {"off": off, "on": on},
                "throughput_gain_pct": round(throughput_gain_pct, 2),
                "p95_delta_ms": round(p95_delta_ms, 3),
                "batch_coalesce_ratio": (
                    round(on["gc_transactions"] / on["gc_batches"], 3)
                    if on["gc_batches"]
                    else None
                ),
            }
            scenarios.append(scenario)
            print(
                f"tasks={tasks} c={concurrency} events={args.durable_events} "
                f"off={off['throughput_per_s']}/s p95={off['latency_p95_ms']}ms | "
                f"on={on['throughput_per_s']}/s p95={on['latency_p95_ms']}ms | "
                f"gain={throughput_gain_pct:.2f}% p95_delta={p95_delta_ms:.2f}ms "
                f"coalesce={scenario['batch_coalesce_ratio']}",
                flush=True,
            )
    return {
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "rounds": rounds,
            "max_batch": args.max_batch,
            "window_ms": args.window_ms,
        },
        "scenarios": scenarios,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NeoTask SQLite 组提交交错 A/B 基准")
    parser.add_argument("--tasks", default="300", help="任务数，逗号分隔")
    parser.add_argument("--concurrency", default="16", help="并发数，逗号分隔")
    parser.add_argument("--rounds", type=int, default=3, help="每个场景交错轮次")
    parser.add_argument("--submit-concurrency", type=int, default=8, help="并发提交协程数")
    parser.add_argument("--max-batch", type=int, default=DEFAULT_MAX_BATCH)
    parser.add_argument("--window-ms", type=float, default=DEFAULT_WINDOW_MS)
    parser.add_argument("--durable-events", action="store_true")
    parser.add_argument(
        "--output",
        default=str(Path("benchmarks") / "sqlite_group_commit_ab.json"),
    )
    args = parser.parse_args(argv)

    result = asyncio.run(run_ab(args))
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"written: {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
