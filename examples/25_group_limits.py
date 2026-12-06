"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 25_group_limits.py
@Description: 分组并发与速率限制 — GroupLimit、准入延迟与分组指标
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

import asyncio
import time

from neotask import GroupLimit, TaskPool, TaskPoolConfig


def main() -> None:
    active = {"llm": 0}
    peak = {"llm": 0}

    async def call_llm(prompt: str) -> str:
        active["llm"] += 1
        peak["llm"] = max(peak["llm"], active["llm"])
        await asyncio.sleep(0.2)
        active["llm"] -= 1
        return f"reply to {prompt}"

    config = TaskPoolConfig(
        worker_concurrency=8,
        group_limits={
            # 同时最多 2 个、每秒最多启动 2 个（burst 默认等于 rate）
            "llm": GroupLimit(max_concurrency=2, rate=2, per_seconds=1),
        },
    )

    with TaskPool(executor=call_llm, config=config) as pool:
        print("1. 提交 6 个同组任务（并发上限 2、速率 2 次/秒）")
        started = time.monotonic()
        task_ids = [
            pool.submit(f"prompt-{i}", group="llm") for i in range(6)
        ]

        print("\n2. 运行中读取分组指标")
        while True:
            snapshot = pool.get_metrics()
            if snapshot["group_running"].get("llm", 0) > 0:
                print(
                    f"   group_running={snapshot['group_running']} "
                    f"group_deferrals_total={snapshot['group_deferrals_total']}"
                )
                break
            time.sleep(0.01)

        print("\n3. 等待全部完成并查看收敛后的指标")
        results = [pool.wait_for_result(task_id, timeout=15) for task_id in task_ids]
        elapsed = time.monotonic() - started

        snapshot = pool.get_metrics()
        print(f"   结果: {results[0]}, ... 共 {len(results)} 条")
        print(f"   观测到的最大同组并发: {peak['llm']}（上限 2）")
        print(f"   总耗时: {elapsed:.2f}s（速率 2 次/秒，6 个任务约需 2s）")
        print(
            f"   group_running={snapshot['group_running']} "
            f"group_deferrals={snapshot['group_deferrals']} "
            f"group_deferrals_total={snapshot['group_deferrals_total']}"
        )


if __name__ == "__main__":
    main()
