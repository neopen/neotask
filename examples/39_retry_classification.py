"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 39_retry_classification.py
@Description: v1.13 C3 重试分类 — 普通异常 / NonRetryableError / 可重试业务失败对比
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/20

说明：
    - 普通异常：HANDLER_ERROR（retryable=true），按 max_retries / 退避重试，耗尽后失败；
      适合网络抖动、临时依赖不可用等程序或系统异常；
    - NonRetryableError：NON_RETRYABLE_ERROR（retryable=false），直接终结、零重试、
      不进死信、retry_count 不变；适合输入校验失败、内容策略拒绝等重试无意义的场景；
    - report_failure(reason, detail, retryable=True)：BUSINESS_FAILURE（retryable=true），
      走既有重试与死信链路并保留 failure_reason；适合上游 429/5xx 等临时性业务失败。
"""

import asyncio

from neotask import (
    NonRetryableError,
    TaskPool,
    TaskPoolConfig,
    report_failure,
)


def main() -> None:
    print("=== 智能体实践：重试分类（v1.13 C3）===\n")
    attempts = {"handler": 0, "policy": 0, "upstream": 0}

    async def classified_job(data: dict) -> dict:
        kind = data["kind"]
        attempts[kind] += 1
        await asyncio.sleep(0.01)
        if kind == "handler":
            raise RuntimeError("模拟临时网络抖动")
        if kind == "policy":
            raise NonRetryableError("content policy rejected")
        if kind == "upstream":
            report_failure("upstream_busy", "429", retryable=True)
            return {"accepted": False}
        raise ValueError(f"unknown kind: {kind}")

    config = TaskPoolConfig(
        worker_concurrency=3,
        max_retries=2,
        retry_delay=0.02,
    )

    with TaskPool(executor=classified_job, config=config) as pool:
        task_ids = {
            "handler": pool.submit({"kind": "handler"}),
            "policy": pool.submit({"kind": "policy"}),
            "upstream": pool.submit({"kind": "upstream"}),
        }
        pool.wait_all(list(task_ids.values()), timeout=10)

        results = {
            kind: pool.get_result(task_id)
            for kind, task_id in task_ids.items()
        }
        tasks = {
            kind: pool.get_task(task_id)
            for kind, task_id in task_ids.items()
        }

        # 普通异常：重试 2 次后失败，总执行 3 次
        handler = results["handler"]
        assert handler["status"] == "failed"
        assert handler["error_info"]["code"] == "HANDLER_ERROR"
        assert handler["error_info"]["retryable"] is True
        assert tasks["handler"]["retry_count"] == 2
        assert attempts["handler"] == 3

        # NonRetryableError：零重试、零死信，retry_count 保持 0
        policy = results["policy"]
        assert policy["status"] == "failed"
        assert policy["error_info"]["code"] == "NON_RETRYABLE_ERROR"
        assert policy["error_info"]["retryable"] is False
        assert policy["failure_reason"] is None
        assert tasks["policy"]["retry_count"] == 0
        assert attempts["policy"] == 1

        # 可重试业务失败：保留 BUSINESS_FAILURE / failure_reason，重试耗尽后失败
        upstream = results["upstream"]
        assert upstream["status"] == "failed"
        assert upstream["error_info"]["code"] == "BUSINESS_FAILURE"
        assert upstream["error_info"]["retryable"] is True
        assert upstream["failure_reason"] == "upstream_busy"
        assert upstream["error"] == "upstream_busy: 429"
        assert tasks["upstream"]["retry_count"] == 2
        assert attempts["upstream"] == 3

        print("1. 三类失败对比（max_retries=2，retry_delay=0.02）：")
        for kind in ("handler", "policy", "upstream"):
            result = results[kind]
            info = result["error_info"]
            print(
                f"   {kind:<8} attempts={attempts[kind]} "
                f"retry_count={tasks[kind]['retry_count']} "
                f"status={result['status']} "
                f"code={info['code']} retryable={info['retryable']} "
                f"failure_reason={result['failure_reason']}"
            )

        explain = pool.explain_task(task_ids["policy"])
        print("\n2. explain_task(policy) 建议：")
        print(f"   last_error: {explain['last_error']}")
        print(f"   suggestions: {explain['suggestions']}")
        assert explain["suggestions"] == [
            "task failed with a non-retryable error; fix the input or cause "
            "before resubmitting"
        ]

        print("\n3. 场景映射：")
        print("   - 普通异常 -> 临时系统错误，按 max_retries / 退避重试")
        print("   - NonRetryableError -> 校验失败 / 内容策略拒绝，立即失败不重试")
        print("   - report_failure(retryable=True) -> 上游 429/5xx 等可重试业务失败")

    print("\n断言通过：三类失败的重试次数、终态与错误码符合预期。")


if __name__ == "__main__":
    main()
