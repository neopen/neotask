"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 40_verify_reflect_recipe.py
@Description: v1.14 验证 / 反思配方 — @with_verifier 组合 submit_chain / checkpoint / 回退 / 重试分类
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27

说明：
    - 生产者任务保存 checkpoint（轮次 / 草稿 / 反馈），验证者作为 submit_chain 子任务消费父结果；
    - 验证上游临时故障用 report_failure(..., retryable=True) 走自动重试（429/5xx 语义）；
    - 质量不达标用 NonRetryableError 立即终结（零重试、零死信），由宿主反思循环处理：
      pause → rollback_checkpoint(reason=...) → 追加验证子任务 → resume；
    - 回退原因写入 data["__checkpoint_rollback__"]，生产者从 __checkpoint__ 恢复并把
      反馈写入下一轮 checkpoint；全部为公开 API 组合，不新增核心 API。
"""

import asyncio
import functools

from neotask import (
    CHECKPOINT_ROLLBACK_KEY,
    EventType,
    NonRetryableError,
    TaskPool,
    TaskPoolConfig,
    load_checkpoint,
    report_failure,
    save_checkpoint,
)


def with_verifier(pool: TaskPool, *, verifier_role: str = "verify",
                  max_rounds: int = 3, timeout: float = 10.0):
    """配方装饰器：保留 producer 作为任务 handler，并挂载宿主侧 run_job 循环。"""

    def decorator(producer):
        @functools.wraps(producer)
        async def handler(data: dict) -> dict:
            return await producer(data)

        def run_job(data: dict) -> dict:
            history = []
            chain = pool.submit_chain(
                [
                    {"data": {"role": "produce", **data}, "max_retries": 0},
                    {
                        "data": {"role": verifier_role},
                        "max_retries": 1,
                        "retry_delay": 0.01,
                    },
                ],
                inject_parent_result=True,
            )
            producer_id, verifier_id = chain

            for round_no in range(1, max_rounds + 1):
                try:
                    verdict = pool.wait_for_result(verifier_id, timeout=timeout)
                except Exception as exc:
                    view = pool.get_result(verifier_id)
                    info = view.get("error_info") or {}
                    if (
                        view["status"] != "failed"
                        or info.get("code") != "NON_RETRYABLE_ERROR"
                    ):
                        raise RuntimeError(
                            f"verifier failed unexpectedly: {view.get('error')}"
                        ) from exc
                    feedback = view["error"]
                    history.append(
                        {
                            "round": round_no,
                            "verifier_id": verifier_id,
                            "rejected": feedback,
                        }
                    )
                    if round_no >= max_rounds:
                        return {
                            "accepted": False,
                            "round": round_no,
                            "producer_id": producer_id,
                            "verifier_id": verifier_id,
                            "history": history,
                        }

                    # 反思回退：暂停出队保证回退后的验证子任务先建立依赖再执行
                    pool.pause()
                    try:
                        if not pool.rollback_checkpoint(
                            producer_id, reason=feedback
                        ):
                            raise RuntimeError("checkpoint rollback failed")
                        verifier_id = pool.submit_chain(
                            [
                                {
                                    "data": {"role": verifier_role},
                                    "max_retries": 1,
                                    "retry_delay": 0.01,
                                }
                            ],
                            parent_task_id=producer_id,
                            inject_parent_result=True,
                        )[0]
                    finally:
                        pool.resume()
                    continue

                history.append(
                    {"round": round_no, "verifier_id": verifier_id, "accepted": True}
                )
                return {
                    "accepted": True,
                    "round": round_no,
                    "candidate": pool.get_result(producer_id)["result"],
                    "verdict": verdict,
                    "producer_id": producer_id,
                    "verifier_id": verifier_id,
                    "history": history,
                }

            return {
                "accepted": False,
                "round": max_rounds,
                "producer_id": producer_id,
                "verifier_id": verifier_id,
                "history": history,
            }

        handler.run_job = run_job
        return handler

    return decorator


def main() -> None:
    print("=== 验证 / 反思配方（v1.14）===\n")
    handlers = {}
    verifier_state = {"round1_transient": False, "calls": []}
    rollback_events = []

    async def route(data: dict) -> dict:
        return await handlers[data["role"]](data)

    with TaskPool(
        executor=route,
        config=TaskPoolConfig(
            worker_concurrency=2,
            max_retries=0,
            enable_reclaimer=False,
            enable_heartbeat=False,
        ),
    ) as pool:
        pool.event_bus.subscribe(
            EventType.RETRY, lambda event: rollback_events.append(event.data)
        )

        @with_verifier(pool, max_rounds=3)
        async def produce(data: dict) -> dict:
            state = await load_checkpoint() or {}
            round_no = int(state.get("round", 0)) + 1
            rollback = data.get(CHECKPOINT_ROLLBACK_KEY) or {}
            feedback = rollback.get("reason") or state.get("feedback", "")
            await asyncio.sleep(0.01)
            draft = f"draft-v{round_no}: {data['prompt']}"
            if feedback:
                draft += f" [revised after: {feedback}]"
            checkpoint = {
                "round": round_no,
                "draft": draft,
                "feedback": feedback,
            }
            await save_checkpoint(checkpoint)
            return checkpoint

        async def verify(data: dict) -> dict:
            candidate = data.get("__parent_result__") or {}
            round_no = candidate.get("round", 0)
            verifier_state["calls"].append(round_no)
            if round_no == 1 and not verifier_state["round1_transient"]:
                verifier_state["round1_transient"] = True
                # 模拟验证服务 429：保留 BUSINESS_FAILURE / retryable=True，按步骤重试
                report_failure("verifier_unavailable", "simulated 429", retryable=True)
                return {}
            if round_no < 3:
                # 质量/规格拒绝：零重试、零死信的 NonRetryableError，交给宿主反思
                raise NonRetryableError(
                    f"rubric rejected round {round_no}: add a concrete example"
                )
            return {"accepted": True, "score": 1.0, "round": round_no}

        handlers["produce"] = produce
        handlers["verify"] = verify

        result = produce.run_job({"prompt": "介绍 NeoTask v1.14 断点回退"})
        producer_id = result["producer_id"]
        print(f"1. 最终结果: accepted={result['accepted']} round={result['round']}")
        print(f"   producer_id={producer_id}")
        print(f"   verdict={result['verdict']}")
        print(f"   history={result['history']}")
        print(f"   verifier 调用轮次={verifier_state['calls']}\n")

        assert result["accepted"] is True
        assert result["round"] == 3
        assert verifier_state["calls"] == [1, 1, 2, 3]
        first_verifier = result["history"][0]["verifier_id"]
        first_task = pool.get_task(first_verifier)
        assert first_task["retry_count"] == 1
        assert first_task["error_info"]["code"] == "NON_RETRYABLE_ERROR"
        assert "rubric rejected round 1" in first_task["error"]

        history = pool.list_checkpoints(producer_id)
        assert [item["version"] for item in history] == [1, 2, 3]
        assert pool.load_checkpoint(producer_id, 1)["round"] == 1
        assert pool.load_checkpoint(producer_id, 2)["round"] == 2
        final_state = pool.load_checkpoint(producer_id, 3)
        assert final_state["round"] == 3
        assert "revised after" in final_state["draft"]
        rollback_records = [
            event
            for event in rollback_events
            if "rollback_reason" in event
        ]
        assert len(rollback_records) == 2
        assert rollback_records[0]["checkpoint_version"] == 1
        assert "rubric rejected round 1" in rollback_records[0]["rollback_reason"]
        assert rollback_records[1]["checkpoint_version"] == 2
        assert "rubric rejected round 2" in rollback_records[1]["rollback_reason"]

        print("2. 生产者 checkpoint 历史：")
        for item in history:
            state = pool.load_checkpoint(producer_id, item["version"])
            print(
                f"   v{item['version']}: round={state['round']} "
                f"feedback={state['feedback']!r}"
            )
        print("\n3. 验证子任务：")
        print(
            f"   首轮 verifier 重试次数={first_task['retry_count']} "
            "（1 次 429 可重试业务失败后，质量拒绝 NonRetryableError）"
        )
        print(f"   回退事件={len(rollback_records)} 次，原因透传到 "
              "__checkpoint_rollback__ 与 task.retry")
        print(
            "\n   流程：submit_chain(producer → verifier) → NonRetryableError → "
            "rollback_checkpoint(reason) → 反思重写 → 通过"
        )

    print("\n断言通过：@with_verifier 组合了 submit_chain、checkpoint 回退与重试分类。")


if __name__ == "__main__":
    main()
