"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 31_agent_chain.py
@Description: 智能体任务链示例 — 用 wait_for_result 串联生成 → 审核 → 发布
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15

说明：
    这是 1.10 的轻量 best-effort 链式 helper。1.11 将提供单父
    parent_task_id + parent_trigger 的持久依赖原语；完整 DAG 归 2.0/NeoFlow。
"""

import asyncio

from neotask import TaskPool, TaskPoolConfig


async def pipeline_stage(data: dict) -> dict:
    """根据 stage 执行一段流水线。"""
    stage = data["stage"]
    await asyncio.sleep(0.1)

    if stage == "generate":
        return {"draft": f"初稿：{data['prompt']}"}
    if stage == "review":
        return {"approved": True, "text": f"审核通过：{data['upstream']['draft']}"}
    if stage == "publish":
        return {"url": "https://example.com/published", "text": data["upstream"]["text"]}
    raise ValueError(f"unknown stage: {stage}")


def main():
    print("=== 智能体任务链示例 ===\n")
    with TaskPool(
        executor=pipeline_stage,
        config=TaskPoolConfig(
            worker_concurrency=2,
            max_retries=0,
            enable_reclaimer=False,
            enable_heartbeat=False,
        ),
    ) as pool:
        generate_id = pool.submit({"stage": "generate", "prompt": "NeoTask 是什么"})
        draft = pool.wait_for_result(generate_id, timeout=10)
        print(f"1. 生成完成: {draft}\n")

        review_id = pool.submit({"stage": "review", "upstream": draft})
        review = pool.wait_for_result(review_id, timeout=10)
        print(f"2. 审核完成: {review}\n")

        publish_id = pool.submit({"stage": "publish", "upstream": review})
        published = pool.wait_for_result(publish_id, timeout=10)
        print(f"3. 发布完成: {published}\n")

        print(f"链路任务: {generate_id} -> {review_id} -> {publish_id}")


if __name__ == "__main__":
    main()
