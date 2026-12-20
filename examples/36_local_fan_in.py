"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 36_local_fan_in.py
@Description: v1.12 轻量 fan-in 配方 — 进程内等待多个父任务成功后普通提交子任务
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/18

说明：
    多父汇合（fan-in）不是 1.x 核心依赖原语。本示例演示宿主进程内的轻量配方：
    用 wait_all 等待多个父任务进入终态，全部 success 后再以普通 submit 创建子任务；
    任一父任务失败/取消/缺失时跳过子任务并返回未成功列表。
    边界：仅在调用进程存活且事件循环运行期间有效，无重启恢复、无多进程/多实例一致性。
    需要重启可恢复的单父串联请用 submit_chain；真正的多父扇入/DAG 状态机归 2.0 / NeoFlow。
"""

import asyncio
from typing import Any, Dict, List

from neotask import TaskPool, TaskPoolConfig


async def worker(data: Dict[str, Any]) -> Dict[str, Any]:
    if data.get("fail"):
        raise RuntimeError(f"模拟上游失败: {data['source']}")
    await asyncio.sleep(0.01)
    return {
        "source": data.get("source", data.get("step")),
        "value": data.get("value"),
        "sources": data.get("sources"),
    }


def submit_when_all(
    pool: TaskPool,
    parent_ids: List[str],
    child_data: Dict[str, Any],
    timeout: float = 10,
) -> Dict[str, Any]:
    """进程内轻量 fan-in：全部父成功才普通提交子任务。"""
    views = pool.wait_all(parent_ids, timeout=timeout)
    not_success = [
        parent_id
        for parent_id, view in zip(parent_ids, views)
        if view is None or view.get("status") != "success"
    ]
    if not_success:
        return {"child_id": None, "not_success": not_success}
    child_id = pool.submit(child_data)
    return {"child_id": child_id, "not_success": []}


def main() -> None:
    print("=== 轻量 fan-in 配方示例（v1.12）===\n")

    config = TaskPoolConfig.memory()
    config.max_retries = 0

    with TaskPool(worker, config=config) as pool:
        # 1) 多个父任务全部成功 → 普通提交子任务
        parent_ids = [
            pool.submit({"source": "crm", "value": 1}),
            pool.submit({"source": "billing", "value": 2}),
            pool.submit({"source": "support", "value": 3}),
        ]
        outcome = submit_when_all(
            pool,
            parent_ids,
            {"step": "merge", "sources": ["crm", "billing", "support"]},
        )
        print("1. 全部父任务成功:")
        print(f"   子任务: {outcome['child_id']}")
        child_result = pool.wait_for_result(outcome["child_id"], timeout=10)
        print(f"   下游结果: {child_result}\n")

        # 2) 任一父任务失败 → 不提交子任务
        failed_parents = [
            pool.submit({"source": "crm", "value": 1}),
            pool.submit({"source": "billing", "fail": True}),
        ]
        outcome = submit_when_all(
            pool, failed_parents, {"step": "merge", "sources": ["crm", "billing"]}
        )
        print("2. 存在失败父任务:")
        print(f"   子任务: {outcome['child_id']}（未提交）")
        print(f"   未成功父任务: {outcome['not_success']}\n")

        print("边界：本配方仅进程内有效、无重启恢复；")
        print("      持久化单父串联用 submit_chain，多父 fan-in/DAG 归 2.0 / NeoFlow。")


if __name__ == "__main__":
    main()
