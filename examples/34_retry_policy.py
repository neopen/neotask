"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 34_retry_policy.py
@Description: v1.11 RetryPolicy — 指数退避、延迟上限、冲突校验与 explain_task
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/16

说明：
    RetryPolicy(max_retries, delay, backoff, max_delay) 支持 fixed / linear /
    exponential；max_delay 对所有模式封顶；不引入 jitter，延迟确定可预期。
    attempt 从 1 开始：fixed=delay，linear=delay*attempt，
    exponential=delay*2^(attempt-1)，超过 max_delay 时按 max_delay。
"""

from neotask import RetryPolicy, TaskPool, TaskPoolConfig
from neotask.common.exceptions import InvalidTaskFieldError


def main():
    print("=== RetryPolicy 重试策略示例（v1.11）===\n")
    attempts = {"count": 0}

    async def flaky_step(data: dict) -> dict:
        attempts["count"] += 1
        print(f"  第 {attempts['count']} 次执行 step={data['step']}")
        if attempts["count"] < 3:
            raise RuntimeError(f"模拟第 {attempts['count']} 次失败")
        return {"step": data["step"], "attempts": attempts["count"]}

    policy = RetryPolicy(
        max_retries=3,
        delay=0.1,
        backoff="exponential",  # 0.1 → 0.2 → 0.25（封顶）
        max_delay=0.25,
    )

    with TaskPool(
        executor=flaky_step,
        config=TaskPoolConfig(
            worker_concurrency=1,
            max_retries=0,  # 全局关闭自动重试，使用任务级 policy
            enable_reclaimer=False,
            enable_heartbeat=False,
        ),
    ) as pool:
        # 1) 提交带策略的任务；前两次失败后第三次成功
        task_id = pool.submit({"step": "extract"}, retry_policy=policy)
        before = pool.get_task(task_id)
        print(
            "1. 提交策略: "
            f"max_retries={before['max_retries']}, "
            f"delay={before['retry_delay']}, "
            f"backoff={before['retry_backoff']}, "
            f"max_delay={before['retry_max_delay']}"
        )

        result = pool.wait_for_result(task_id, timeout=10)
        after = pool.get_task(task_id)
        print(f"   最终结果: {result}")
        print(f"   实际执行次数: {attempts['count']}, retry_count={after['retry_count']}\n")

        # 2) explain_task 给出重试配置与下一次延迟（预算耗尽为 None）
        explain = pool.explain_task(task_id)
        print(f"2. explain_task.retry: {explain['retry']}")
        print(f"   last_error: {explain['last_error']}\n")

        # 3) retry_policy 与显式 max_retries / retry_delay 冲突会报错
        try:
            pool.submit(
                {"step": "extract"},
                max_retries=1,
                retry_policy=policy,
            )
        except InvalidTaskFieldError as exc:
            print(f"3. 冲突校验: {exc}")


if __name__ == "__main__":
    main()
