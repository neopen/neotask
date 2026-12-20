"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: profile_sqlite_writes.py
@Description: v1.12 SQLite 写路径剖析与批处理决策门槛评估工具
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/18
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import platform
import shutil
import sqlite3
import statistics
import tempfile
import threading
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

from neotask.api.task_pool import TaskPool
from neotask.models.config import EventStoreConfig, TaskPoolConfig
from neotask.utils import sqlite_compat

logging.getLogger("NeoTask").setLevel(logging.CRITICAL)

#: 门槛阈值（与 docs/neotask-v1.12-plan.md 第 3.4 节一致）
GATE_WRITE_SHARE_PCT = 40.0
GATE_PROJECTED_GAIN_PCT = 20.0
GATE_MAX_LATENCY_PENALTY_MS = 5.0
#: 估算用的默认合并规模与提交窗口
DEFAULT_BATCH_SIZES = (8, 16, 32)
DEFAULT_GATE_BATCH = 16
DEFAULT_COALESCE_WINDOW_MS = 1.0


async def _noop_handler(data: dict[str, Any]) -> dict[str, Any]:
    return {"ok": data.get("i")}


def _is_readonly_sql(sql: str) -> bool:
    head = sql.lstrip()[:6].upper()
    return head == "SELECT" or sql.lstrip()[:4].upper() == "WITH"


class SqliteWriteRecorder:
    """包裹 aiosqlite 底层连接方法，统计各写/读命令的次数与执行耗时。

    所有命令都在共享专用 loop 的写串行锁内执行，因此各方法耗时之和不会互相
    重叠，可直接作为该连接占用时间的估算。跨专用 loop 的排队/派发等待不计入
    命令耗时，避免并发调用时重复计算锁等待。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stats: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"count": 0, "total_s": 0.0, "max_s": 0.0, "samples": []}
        )
        self._patched: list[tuple[Any, str]] = []

    def _record(self, category: str, duration: float) -> None:
        with self._lock:
            bucket = self._stats[category]
            bucket["count"] += 1
            bucket["total_s"] += duration
            if duration > bucket["max_s"]:
                bucket["max_s"] = duration
            bucket["samples"].append(duration)

    def _wrap_async(
        self,
        target: Any,
        attr: str,
        wrapper_factory,
    ) -> None:
        original = getattr(target, attr)

        async def wrapper(*args, **kwargs):
            started = time.perf_counter()
            try:
                return await original(*args, **kwargs)
            finally:
                duration = time.perf_counter() - started
                category = wrapper_factory(args)
                self._record(category, duration)

        setattr(target, attr, wrapper)
        self._patched.append((target, attr))

    def attach(self, proxy_conn: Any) -> None:
        write_conn = proxy_conn._write_conn
        read_conn = proxy_conn._read_conn
        if write_conn is None:
            raise RuntimeError("SQLite write connection is not initialized")

        self._wrap_async(
            write_conn,
            "execute",
            lambda args: self._execute_category(args[0] if args else ""),
        )
        self._wrap_async(write_conn, "executemany", lambda _args: "write_many")
        self._wrap_async(write_conn, "commit", lambda _args: "commit")
        self._wrap_async(write_conn, "rollback", lambda _args: "rollback")
        if read_conn is not None:
            self._wrap_async(read_conn, "execute", lambda _args: "read_stmt")

    def detach(self) -> None:
        for target, attr in reversed(self._patched):
            try:
                delattr(target, attr)
            except AttributeError:
                pass
        self._patched.clear()

    @staticmethod
    def _execute_category(sql: str) -> str:
        stripped = str(sql).strip()
        if stripped.upper().startswith("BEGIN"):
            return "begin"
        if _is_readonly_sql(stripped):
            return "read_stmt"
        return "write_stmt"

    def summary(self, wall_ms: float) -> dict[str, Any]:
        with self._lock:
            stats = {
                category: {
                    "count": bucket["count"],
                    "total_ms": bucket["total_s"] * 1000.0,
                    "avg_ms": (
                        bucket["total_s"] * 1000.0 / bucket["count"] if bucket["count"] else 0.0
                    ),
                    "p50_ms": (
                        statistics.median(bucket["samples"]) * 1000.0 if bucket["samples"] else 0.0
                    ),
                    "p95_ms": _percentile(bucket["samples"], 0.95) * 1000.0,
                    "max_ms": bucket["max_s"] * 1000.0,
                }
                for category, bucket in self._stats.items()
            }
            sampled = sum(bucket["count"] for bucket in self._stats.values())

        def total(*categories: str) -> float:
            return sum(stats.get(c, {}).get("total_ms", 0.0) for c in categories)

        def count(*categories: str) -> int:
            return sum(stats.get(c, {}).get("count", 0) for c in categories)

        write_busy_ms = total("begin", "write_stmt", "write_many", "commit", "rollback")
        row_work_ms = total("write_stmt", "write_many")
        txn_fixed_ms = total("begin", "commit", "rollback")
        transactions = count("begin")
        read_ms = total("read_stmt")
        return {
            "wall_ms": round(wall_ms, 3),
            "command_sample_count": sampled,
            "transactions": transactions,
            "write_busy_ms": round(write_busy_ms, 3),
            "write_share_pct": round((write_busy_ms / wall_ms * 100.0) if wall_ms > 0 else 0.0, 2),
            "row_work_ms": round(row_work_ms, 3),
            "txn_fixed_ms": round(txn_fixed_ms, 3),
            "txn_fixed_avg_ms": round((txn_fixed_ms / transactions) if transactions else 0.0, 4),
            "read_ms": round(read_ms, 3),
            "categories": {
                category: {
                    key: round(value, 4) if isinstance(value, float) else value
                    for key, value in data.items()
                }
                for category, data in sorted(stats.items())
            },
        }


def _percentile(samples: list[float], ratio: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(len(ordered) * ratio))
    return ordered[index]


def estimate_group_commit(
    summary: dict[str, Any],
    batch_sizes: tuple[int, ...] = DEFAULT_BATCH_SIZES,
) -> dict[str, Any]:
    """按「合并 BEGIN/COMMIT 固定开销、语句工作量不变」估算批处理收益。"""
    wall_ms = summary["wall_ms"]
    transactions = summary["transactions"]
    write_busy_ms = summary["write_busy_ms"]
    row_work_ms = summary["row_work_ms"]
    txn_fixed_ms = summary["txn_fixed_ms"]
    if transactions <= 0 or wall_ms <= 0:
        return {}

    estimates: dict[str, Any] = {}
    for batch_size in batch_sizes:
        groups = math.ceil(transactions / batch_size)
        new_fixed_ms = txn_fixed_ms * groups / transactions
        new_write_busy = row_work_ms + new_fixed_ms
        saved_ms = max(0.0, write_busy_ms - new_write_busy)
        projected_wall = max(0.0, wall_ms - saved_ms)
        gain_pct = ((wall_ms / projected_wall) - 1.0) * 100.0 if projected_wall > 0 else 0.0
        estimates[str(batch_size)] = {
            "groups": groups,
            "projected_write_busy_ms": round(new_write_busy, 3),
            "saved_ms": round(saved_ms, 3),
            "write_time_reduction_pct": round(
                (saved_ms / write_busy_ms * 100.0) if write_busy_ms > 0 else 0.0, 2
            ),
            "projected_wall_ms": round(projected_wall, 3),
            "projected_throughput_gain_pct": round(gain_pct, 2),
        }
    return estimates


async def _baseline_empty_transaction_ms(conn: Any, iterations: int = 100) -> float:
    async def _noop(_raw: Any) -> None:
        return None

    started = time.perf_counter()
    for _ in range(iterations):
        await conn.run_transaction(_noop)
    return (time.perf_counter() - started) * 1000.0 / iterations


async def microbench_batch_updates(
    rows: int = 600,
    batch_sizes: tuple[int, ...] = DEFAULT_BATCH_SIZES,
) -> dict[str, Any]:
    """在独立临时库上实测「逐事务更新」与「按批合并事务」的写耗时差异。"""
    tmp_dir = Path(tempfile.mkdtemp(prefix="neotask_profile_micro_"))
    db_path = tmp_dir / "micro.db"
    conn = sqlite_compat.create_connection(
        db_path,
        pragmas=(
            "PRAGMA journal_mode=WAL",
            "PRAGMA synchronous=NORMAL",
            "PRAGMA busy_timeout=30000",
        ),
    )
    try:
        await conn.execute("CREATE TABLE bench (id INTEGER PRIMARY KEY, v INTEGER)")
        await conn.execute("INSERT INTO bench (id, v) VALUES (1, 0)")
        await conn.executemany(
            "INSERT INTO bench (id, v) VALUES (?, 0)",
            [(i,) for i in range(2, rows + 1)],
        )
        await conn.commit()

        empty_avg_ms = await _baseline_empty_transaction_ms(conn, iterations=80)

        async def _update_one(raw: Any, row_id: int) -> None:
            cursor = await raw.execute("UPDATE bench SET v = v + 1 WHERE id = ?", (row_id,))
            await cursor.close()

        started = time.perf_counter()
        for row_id in range(1, rows + 1):
            await conn.run_transaction(lambda raw, r=row_id: _update_one(raw, r))
        sequential_ms = (time.perf_counter() - started) * 1000.0

        batch_results: dict[str, Any] = {}
        for batch_size in batch_sizes:

            async def _update_batch(raw: Any, ids: list[int]) -> None:
                await raw.executemany(
                    "UPDATE bench SET v = v + 1 WHERE id = ?",
                    [(row_id,) for row_id in ids],
                )

            started = time.perf_counter()
            for start in range(1, rows + 1, batch_size):
                ids = list(range(start, min(rows + 1, start + batch_size)))
                await conn.run_transaction(lambda raw, group=ids: _update_batch(raw, group))
            batch_ms = (time.perf_counter() - started) * 1000.0
            batch_results[str(batch_size)] = {
                "total_ms": round(batch_ms, 3),
                "speedup_vs_sequential": round(
                    sequential_ms / batch_ms if batch_ms > 0 else 0.0, 2
                ),
            }

        return {
            "rows": rows,
            "sequential_batches_ms": round(sequential_ms, 3),
            "sequential_per_row_ms": round(sequential_ms / rows, 4),
            "empty_transaction_avg_ms": round(empty_avg_ms, 4),
            "batched": batch_results,
        }
    finally:
        await conn.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def _read_pragmas(conn: Any) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for pragma in ("journal_mode", "synchronous", "busy_timeout"):
        cursor = await conn.execute(f"PRAGMA {pragma}")
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        result[pragma] = row[0] if row else None
    return result


async def run_scenario(
    tasks: int,
    concurrency: int,
    *,
    durable_events: bool = False,
    batch_submit: bool = False,
    timeout: float = 180.0,
) -> dict[str, Any]:
    tmp_dir = Path(tempfile.mkdtemp(prefix="neotask_profile_sqlite_"))
    db_path = tmp_dir / "tasks.db"
    config = TaskPoolConfig(
        storage_type="sqlite",
        sqlite_path=str(db_path),
        worker_concurrency=concurrency,
        max_retries=0,
        event_store=(EventStoreConfig(enabled=True) if durable_events else EventStoreConfig()),
    )
    pool = TaskPool(_noop_handler, config=config)
    pool.start()
    recorder = SqliteWriteRecorder()
    try:
        await pool._task_repo.ensure_ready()
        conn = pool._task_repo._conn
        pragmas = await _read_pragmas(conn)
        recorder.attach(conn)

        started = time.perf_counter()
        if batch_submit:
            task_ids = await pool.submit_many_async([{"i": index} for index in range(tasks)])
        else:
            task_ids = []
            for index in range(tasks):
                task_ids.append(await pool.submit_async({"i": index}))
        submit_done = time.perf_counter()

        views = await pool.wait_all_async(task_ids, timeout=timeout)
        finished = time.perf_counter()
        recorder.detach()

        wall_ms = (finished - started) * 1000.0
        summary = recorder.summary(wall_ms)
        summary["submit_ms"] = round((submit_done - started) * 1000.0, 3)
        summary["drain_ms"] = round((finished - submit_done) * 1000.0, 3)
        summary["throughput_per_s"] = round(
            tasks / (finished - started) if finished > started else 0.0, 2
        )

        latencies: list[float] = []
        for view in views:
            if not view or not view.get("created_at") or not view.get("completed_at"):
                continue
            created = datetime.fromisoformat(view["created_at"])
            completed = datetime.fromisoformat(view["completed_at"])
            latencies.append((completed - created).total_seconds() * 1000.0)
        summary["latency_ms"] = {
            "p50": round(statistics.median(latencies), 3) if latencies else None,
            "p95": round(_percentile(latencies, 0.95), 3) if latencies else None,
            "max": round(max(latencies), 3) if latencies else None,
        }
        summary["success_rate_pct"] = round(
            (sum(1 for v in views if v and v.get("status") == "success") / tasks * 100.0)
            if tasks
            else 0.0,
            2,
        )
        summary["estimates"] = estimate_group_commit(summary)
        summary.update(
            {
                "tasks": tasks,
                "concurrency": concurrency,
                "durable_events": durable_events,
                "batch_submit": batch_submit,
                "pragmas": pragmas,
            }
        )
        return summary
    finally:
        recorder.detach()
        pool.shutdown(graceful=True, timeout=30)
        shutil.rmtree(tmp_dir, ignore_errors=True)


def evaluate_gate(
    scenarios: list[dict[str, Any]],
    *,
    batch_size: int = DEFAULT_GATE_BATCH,
    coalesce_window_ms: float = DEFAULT_COALESCE_WINDOW_MS,
) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []
    for scenario in scenarios:
        if scenario.get("durable_events") or scenario.get("batch_submit"):
            continue
        estimate = scenario.get("estimates", {}).get(str(batch_size), {})
        checks.append(
            {
                "tasks": scenario["tasks"],
                "concurrency": scenario["concurrency"],
                "write_share_pct": scenario["write_share_pct"],
                "projected_throughput_gain_pct": estimate.get("projected_throughput_gain_pct", 0.0),
                "write_share_ok": scenario["write_share_pct"] >= GATE_WRITE_SHARE_PCT,
                "gain_ok": estimate.get("projected_throughput_gain_pct", 0.0)
                >= GATE_PROJECTED_GAIN_PCT,
                "estimated_latency_penalty_ms": coalesce_window_ms,
                "latency_ok": coalesce_window_ms <= GATE_MAX_LATENCY_PENALTY_MS,
            }
        )
    return {
        "thresholds": {
            "write_share_pct": GATE_WRITE_SHARE_PCT,
            "projected_throughput_gain_pct": GATE_PROJECTED_GAIN_PCT,
            "max_latency_penalty_ms": GATE_MAX_LATENCY_PENALTY_MS,
            "assumed_batch_size": batch_size,
            "assumed_coalesce_window_ms": coalesce_window_ms,
        },
        "checks": checks,
        "proceed_to_c4b": bool(checks)
        and all(
            check["write_share_ok"] and check["gain_ok"] and check["latency_ok"] for check in checks
        ),
    }


def _median_float(values: list[float]) -> float:
    return round(statistics.median(values), 4) if values else 0.0


def aggregate_rounds(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """对同一场景多轮结果取中位数，保留原始轮次摘要，避免单轮波动误导决策。"""
    if len(samples) == 1:
        aggregated = dict(samples[0])
        aggregated["rounds"] = [
            {
                key: samples[0][key]
                for key in (
                    "wall_ms",
                    "write_share_pct",
                    "throughput_per_s",
                    "transactions",
                    "latency_ms",
                )
            }
        ]
        return aggregated

    first = samples[0]
    aggregated: dict[str, Any] = {
        "tasks": first["tasks"],
        "concurrency": first["concurrency"],
        "durable_events": first["durable_events"],
        "batch_submit": first["batch_submit"],
        "pragmas": first["pragmas"],
    }
    for key in (
        "wall_ms",
        "write_busy_ms",
        "write_share_pct",
        "row_work_ms",
        "txn_fixed_ms",
        "txn_fixed_avg_ms",
        "read_ms",
        "submit_ms",
        "drain_ms",
        "throughput_per_s",
        "success_rate_pct",
    ):
        aggregated[key] = round(statistics.median(sample[key] for sample in samples), 3)
    aggregated["transactions"] = int(
        statistics.median(sample["transactions"] for sample in samples)
    )
    aggregated["command_sample_count"] = int(
        statistics.median(sample["command_sample_count"] for sample in samples)
    )
    aggregated["latency_ms"] = {
        key: _median_float(
            [
                sample["latency_ms"][key]
                for sample in samples
                if sample["latency_ms"][key] is not None
            ]
        )
        for key in ("p50", "p95", "max")
    }
    aggregated["categories"] = {
        category: {
            field: _median_float(
                [sample["categories"].get(category, {}).get(field, 0.0) for sample in samples]
            )
            for field in ("count", "total_ms", "avg_ms", "p50_ms", "p95_ms", "max_ms")
        }
        for category in sorted(
            {category for sample in samples for category in sample["categories"]}
        )
    }
    aggregated["estimates"] = {
        batch: {
            field: _median_float(
                [sample["estimates"].get(batch, {}).get(field, 0.0) for sample in samples]
            )
            for field in (
                "projected_write_busy_ms",
                "saved_ms",
                "write_time_reduction_pct",
                "projected_wall_ms",
                "projected_throughput_gain_pct",
            )
        }
        | {
            "groups": int(
                statistics.median(
                    sample["estimates"].get(batch, {}).get("groups", 0) for sample in samples
                )
            ),
        }
        for batch in first["estimates"]
    }
    aggregated["rounds"] = [
        {
            key: sample[key]
            for key in (
                "wall_ms",
                "write_share_pct",
                "throughput_per_s",
                "transactions",
                "latency_ms",
            )
        }
        for sample in samples
    ]
    return aggregated


async def run_all(args: argparse.Namespace) -> dict[str, Any]:
    task_counts = [int(value) for value in args.tasks.split(",")]
    concurrencies = [int(value) for value in args.concurrency.split(",")]
    rounds = max(1, args.rounds)

    scenarios: list[dict[str, Any]] = []
    for task_count in task_counts:
        for concurrency in concurrencies:
            samples = [await run_scenario(task_count, concurrency) for _ in range(rounds)]
            scenario = aggregate_rounds(samples)
            scenarios.append(scenario)
            print(
                f"[default] tasks={task_count} c={concurrency} rounds={rounds} "
                f"wall={scenario['wall_ms']}ms "
                f"write_share={scenario['write_share_pct']}% "
                f"txns={scenario['transactions']} "
                f"p95={scenario['latency_ms']['p95']}ms",
                flush=True,
            )

    variants: list[dict[str, Any]] = []
    for name, kwargs in (
        ("durable_events", {"durable_events": True}),
        ("batch_submit", {"batch_submit": True}),
    ):
        samples = [
            await run_scenario(args.variant_tasks, args.variant_concurrency, **kwargs)
            for _ in range(rounds)
        ]
        variant = aggregate_rounds(samples)
        variant["variant"] = name
        variants.append(variant)
        print(
            f"[{name}] tasks={args.variant_tasks} c={args.variant_concurrency} "
            f"rounds={rounds} wall={variant['wall_ms']}ms "
            f"write_share={variant['write_share_pct']}% "
            f"txns={variant['transactions']}",
            flush=True,
        )

    micro = await microbench_batch_updates()
    gate = evaluate_gate(scenarios)
    return {
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            "rounds": rounds,
        },
        "scenarios": scenarios,
        "variants": variants,
        "microbenchmark": micro,
        "gate": gate,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NeoTask SQLite 写路径剖析与批处理决策门槛评估")
    parser.add_argument("--tasks", default="300,1000", help="默认场景任务数，逗号分隔")
    parser.add_argument("--concurrency", default="8,16", help="默认场景并发数，逗号分隔")
    parser.add_argument("--variant-tasks", type=int, default=300)
    parser.add_argument("--variant-concurrency", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=3, help="每个场景重复轮次（取中位数）")
    parser.add_argument(
        "--output",
        default=str(Path("benchmarks") / "sqlite_write_profile.json"),
        help="结果 JSON 输出路径",
    )
    args = parser.parse_args(argv)

    result = asyncio.run(run_all(args))
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"written: {output_path}")
    print(f"gate.proceed_to_c4b = {result['gate']['proceed_to_c4b']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
