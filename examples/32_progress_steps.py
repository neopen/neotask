"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 32_progress_steps.py
@Description: 进度子步骤示例 — step/total_steps 与任务详情展示
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15
"""

import asyncio

from neotask import TaskPool, TaskPoolConfig, report_progress


async def staged_task(data: dict) -> dict:
    """模拟加载 → 推理 → 后处理三个阶段。"""
    stages = ("loading model", "inference", "post-process")
    for step, label in enumerate(stages, start=1):
        await report_progress(
            step / len(stages),
            label,
            step=step,
            total_steps=len(stages),
        )
        await asyncio.sleep(0.15)
    return {"ok": True, "stages": len(stages)}


async def on_progress(event):
    step = event.data.get("step")
    total = event.data.get("total_steps")
    stage = f"[{step}/{total}]" if step and total else ""
    print(f"  progress {event.data['progress']:.0%} {stage} {event.data.get('message', '')}")


def main():
    print("=== 进度子步骤示例 ===\n")
    with TaskPool(
        executor=staged_task,
        config=TaskPoolConfig(
            worker_concurrency=1,
            max_retries=0,
            enable_reclaimer=False,
            enable_heartbeat=False,
        ),
    ) as pool:
        pool.on_progress(on_progress)
        task_id = pool.submit({})
        result = pool.wait_for_result(task_id, timeout=10)
        task = pool.get_task(task_id)

        print(f"\n结果: {result}")
        print(
            "任务记录: "
            f"progress={task['progress']:.0%}, "
            f"stage={task.get('progress_step')}/{task.get('progress_total_steps')}, "
            f"message={task.get('progress_message')}"
        )


if __name__ == "__main__":
    main()
