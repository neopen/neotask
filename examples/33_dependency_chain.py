"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 33_dependency_chain.py
@Description: v1.11 单父依赖与链式提交 — depends_on、submit_chain 与父结果注入
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16

说明：
    父任务成功后子任务才入队（阻塞期间子任务保持 PENDING 且不在队列中）；
    链式结果通过保留键 data["__parent_result__"] 注入，业务不要占用该键。
    这是单父线性依赖，不是 DAG。
"""

import asyncio

from neotask import TaskPool, TaskPoolConfig


async def pipeline_step(data: dict) -> dict:
    """按阶段执行流水线；后续阶段从 __parent_result__ 取上一步结果。"""
    step = data["step"]
    await asyncio.sleep(0.05)
    parent_result = data.get("__parent_result__")

    if step == "fetch":
        return {"step": step, "value": 21}
    if step == "transform":
        return {"step": step, "value": parent_result["value"] * 2}
    if step == "publish":
        return {"step": step, "published_value": parent_result["value"]}
    raise ValueError(f"unknown step: {step}")


def main():
    print("=== 单父依赖与任务链示例（v1.11）===\n")
    with TaskPool(
        executor=pipeline_step,
        config=TaskPoolConfig(
            worker_concurrency=1,
            max_retries=0,
            enable_reclaimer=False,
            enable_heartbeat=False,
        ),
    ) as pool:
        # 1) 暂停出队，观察依赖阻塞状态（子任务已落库但不在队列中）
        pool.pause()
        task_ids = pool.submit_chain(
            [
                {"data": {"step": "fetch"}},
                {"data": {"step": "transform"}},
                {"data": {"step": "publish"}},
            ],
            inject_parent_result=True,
        )
        blocked = pool.explain_task(task_ids[1])
        print(f"1. 链路任务: {task_ids}")
        print(
            "   transform 阻塞状态: "
            f"blocked={blocked['dependency']['blocked']}, "
            f"parent_status={blocked['dependency']['parent_status']}, "
            f"queue={blocked['queue']}\n"
        )

        # 2) 恢复执行：按 fetch → transform → publish 依次释放
        pool.resume()
        result = pool.wait_for_result(task_ids[-1], timeout=10)
        print(f"2. 最终结果: {result}")
        print(f"   publish 优先级/状态: {pool.get_task(task_ids[-1])['status']}\n")

        # 3) 解释最终状态：依赖已解除，不再阻塞
        final = pool.explain_task(task_ids[-1])
        print(
            "3. explain_task 依赖块: "
            f"{final['dependency']}, suggestions={final['suggestions']}"
        )


if __name__ == "__main__":
    main()
