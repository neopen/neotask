"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 38_budget_guard.py
@Description: v1.13 C2 预算护栏 — max_cost / max_tokens 多次 report_cost 越界终结与成本保留
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/20

说明：
    - 任务级 max_cost / max_tokens 为可选上限，缺省不限；严格大于才触发；
    - 执行器内多次 report_cost 累加用量，可在调用间用 remaining_budget() 查看只读快照，
      越界后主动停止后续模型调用（护栏是协作式，不会强制中断在途调用）；
    - Worker 收尾落库成本时在 apply_cost 单点判定，越界以 FAILED + BUDGET_EXCEEDED 终结，
      retryable=false、failure_reason="budget_exceeded"，保留已累计成本，不重试、不进死信；
    - 本例使用临时 SQLite 数据库，验证任务字段与累计成本真实持久化。
"""

import asyncio
import tempfile
from pathlib import Path

from neotask import TaskPool, TaskPoolConfig, remaining_budget, report_cost


def main() -> None:
    print("=== 智能体实践：预算护栏（v1.13 C2）===\n")

    async def budgeted_llm(data: dict) -> dict:
        name = data["name"]
        calls = data["calls"]
        steps = 0
        for step in range(1, calls + 1):
            await asyncio.sleep(0.01)
            report_cost(
                tokens_in=data["tokens_in"],
                tokens_out=data["tokens_out"],
                api_calls=1,
                estimated_cost=data["cost"],
                currency="USD",
            )
            steps = step
            snapshot = remaining_budget()
            print(
                f"   [{name}] 第 {step}/{calls} 次调用后: "
                f"cost={snapshot['estimated_cost']:.2f}, "
                f"tokens={snapshot['tokens_used']}, "
                f"exceeded={snapshot['exceeded']}"
            )
            if snapshot["exceeded"]:
                print(f"   [{name}] 检测到预算越界，主动停止后续模型调用")
                return {"name": name, "steps": step, "stopped_early": True}
        return {"name": name, "steps": steps, "stopped_early": False}

    with tempfile.TemporaryDirectory(prefix="neotask-budget-") as tmpdir:
        db_path = str(Path(tmpdir) / "budget.db")
        config = TaskPoolConfig.sqlite(db_path)
        config.worker_concurrency = 3

        with TaskPool(executor=budgeted_llm, config=config) as pool:
            # 1) 成本越界：3 次调用累计 0.36 > 0.25
            over_cost_id = pool.submit(
                {
                    "name": "over-cost",
                    "calls": 3,
                    "tokens_in": 60,
                    "tokens_out": 40,
                    "cost": 0.12,
                },
                max_cost=0.25,
                max_tokens=10_000,
            )
            # 2) Token 越界：2 次调用累计 220 > 200（成本未超）
            over_tokens_id = pool.submit(
                {
                    "name": "over-tokens",
                    "calls": 2,
                    "tokens_in": 70,
                    "tokens_out": 40,
                    "cost": 0.05,
                },
                max_cost=1.0,
                max_tokens=200,
            )
            # 3) 预算内：2 次调用累计 100 tokens / 0.10 USD，正常完成
            within_id = pool.submit(
                {
                    "name": "within",
                    "calls": 2,
                    "tokens_in": 30,
                    "tokens_out": 20,
                    "cost": 0.05,
                },
                max_cost=0.5,
                max_tokens=500,
            )

            print("1. 执行任务（SQLite 持久化）：")
            pool.wait_all([over_cost_id, over_tokens_id, within_id], timeout=10)

            results = {
                "over_cost": pool.get_result(over_cost_id),
                "over_tokens": pool.get_result(over_tokens_id),
                "within": pool.get_result(within_id),
            }
            tasks = {
                "over_cost": pool.get_task(over_cost_id),
                "over_tokens": pool.get_task(over_tokens_id),
                "within": pool.get_task(within_id),
            }

            over_cost = results["over_cost"]
            over_tokens = results["over_tokens"]
            within = results["within"]
            assert over_cost["status"] == "failed"
            assert over_cost["failure_reason"] == "budget_exceeded"
            assert over_cost["error_info"]["code"] == "BUDGET_EXCEEDED"
            assert over_cost["error_info"]["retryable"] is False
            assert abs(over_cost["estimated_cost"] - 0.36) < 1e-9
            assert over_cost["cost_tracking"]["tokens_in"] == 180
            assert over_cost["cost_tracking"]["tokens_out"] == 120
            assert tasks["over_cost"]["retry_count"] == 0

            assert over_tokens["status"] == "failed"
            assert over_tokens["error_info"]["code"] == "BUDGET_EXCEEDED"
            assert "tokens 220 > max_tokens 200" in over_tokens["error"]
            assert abs(over_tokens["estimated_cost"] - 0.10) < 1e-9
            assert tasks["over_tokens"]["retry_count"] == 0

            assert within["status"] == "success"
            assert within["error_info"] is None
            assert abs(within["estimated_cost"] - 0.10) < 1e-9
            assert within["result"]["steps"] == 2

            explain = pool.explain_task(over_cost_id)
            assert explain["budget"]["exceeded"] is True
            assert explain["budget"]["remaining_cost"] == 0

            print("\n2. 结果对比：")
            for label, result in results.items():
                error_info = result["error_info"] or {}
                print(
                    f"   {label:<11} status={result['status']:<7} "
                    f"cost={result['estimated_cost']:.2f} "
                    f"code={error_info.get('code')} "
                    f"failure_reason={result['failure_reason']}"
                )

            print("\n3. 预算越界信息与建议：")
            print(f"   over-cost error: {over_cost['error']}")
            print(f"   over-tokens error: {over_tokens['error']}")
            print(f"   explain suggestions: {explain['suggestions']}")

            summary = pool.get_cost_summary()
            assert summary["task_count"] == 3
            assert summary["tasks_with_cost"] == 3
            assert summary["tokens_in"] == 380
            assert summary["tokens_out"] == 240
            assert summary["api_calls"] == 7
            assert abs(summary["estimated_cost"] - 0.56) < 1e-9
            print(f"\n4. get_cost_summary 聚合: {summary}")

    print("\n断言通过：越界终结、成本保留与预算内成功符合预期。")
    print("说明：日志中的 WARNING（Cannot complete task ... already in terminal state）")
    print("      是越界后 handler 返回完成写入被终态守卫拒绝，属于预期行为。")


if __name__ == "__main__":
    main()
