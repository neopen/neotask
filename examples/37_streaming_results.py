"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 37_streaming_results.py
@Description: v1.13 C1 流式结果回收 — 批量提交并用 as_completed / iter_results_async 流式消费
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/20

说明：
    - as_completed：同步迭代，适合外部线程按完成顺序消费结果视图，支持 with 自动关闭流；
    - iter_results_async：异步生成器，适合 async 宿主或 API 端点，语义与 as_completed 一致；
    - 任务完成即产出视图（乱序完成），失败/取消同样产出视图；共享截止时间超时抛
      WaitStreamTimeoutError 且不取消任务；提前退出请用 with / close 释放监听器；
    - Redis 共享队列会保留 0.05s 跨进程仓储回查，其他实例完成任务后也能及时产出。
"""

import asyncio
import threading

from neotask import TaskPool, TaskPoolConfig


def main() -> None:
    print("=== 智能体实践：流式结果回收（v1.13 C1）===\n")
    gates = {}

    async def stream_job(data: dict) -> dict:
        gate = gates.get(data.get("gate"))
        if gate is not None:
            while not gate.is_set():
                await asyncio.sleep(0.005)
        else:
            delay = data.get("delay", 0)
            if delay:
                await asyncio.sleep(delay)
        if data.get("fail"):
            raise RuntimeError("模拟任务失败")
        return {"name": data["name"]}

    tasks = [
        {"name": "slow", "gate": "slow"},
        {"name": "mid", "gate": "mid"},
        {"name": "fast"},
        {"name": "fail", "delay": 0.03, "fail": True},
    ]
    config = TaskPoolConfig(worker_concurrency=4, max_retries=0)

    with TaskPool(executor=stream_job, config=config) as pool:
        # 1) 同步 as_completed：用闸门控制完成顺序，稳定演示乱序产出与失败视图
        gates.clear()
        gates["mid"] = threading.Event()
        gates["slow"] = threading.Event()
        ids = pool.submit_many([dict(item) for item in tasks])
        sync_order = []
        sync_views = {}
        print("1. 批量提交 4 个任务，as_completed 同步流式消费：")
        with pool.as_completed(ids, timeout=10) as stream:
            for view in stream:
                sync_order.append(view["task_id"])
                sync_views[view["task_id"]] = view
                if view["status"] == "success":
                    print(f"   - {view['result']['name']}: success")
                else:
                    code = view["error_info"]["code"]
                    print(f"   - fail: {view['status']} code={code}")
                if view["task_id"] == ids[3]:
                    gates["mid"].set()
                elif view["task_id"] == ids[1]:
                    gates["slow"].set()

        assert sync_order == [ids[2], ids[3], ids[1], ids[0]], sync_order
        assert sync_views[ids[3]]["status"] == "failed"
        assert sync_views[ids[3]]["error_info"]["code"] == "HANDLER_ERROR"
        assert sync_views[ids[3]]["error_info"]["retryable"] is True
        assert sync_views[ids[0]]["result"] == {"name": "slow"}
        print("   完成顺序: fast -> fail -> mid -> slow（输入顺序的乱序）")

        # 2) 异步 iter_results_async：async 宿主 / API 端点使用；共享截止时间语义相同
        gates.clear()
        gates["mid"] = threading.Event()
        gates["slow"] = threading.Event()
        async_ids = pool.submit_many([dict(item) for item in tasks])

        async def consume_async():
            order = []
            async for view in pool.iter_results_async(async_ids, timeout=10):
                order.append(view["task_id"])
                if view["status"] == "success":
                    print(f"   - {view['result']['name']}: success")
                else:
                    code = view["error_info"]["code"]
                    print(f"   - fail: {view['status']} code={code}")
                if view["task_id"] == async_ids[3]:
                    gates["mid"].set()
                elif view["task_id"] == async_ids[1]:
                    gates["slow"].set()
            return order

        print("\n2. iter_results_async 异步流式消费：")
        async_order = asyncio.run(consume_async())
        assert async_order == [
            async_ids[2], async_ids[3], async_ids[1], async_ids[0]
        ], async_order

        # 3) 选型对照（详见 docs/agent-embedding.md 第 15 节）
        print("\n3. 选型对照：")
        print("   - 流式消费：任务完成即逐条处理，适合长批处理、进度展示与动态派发下游")
        print("   - wait_any：只关心首个终态结果；wait_all：需要与输入顺序一致的全量视图")
        print("   - Redis 共享队列保留 0.05s 跨进程回查；超时抛 WaitStreamTimeoutError 且不取消任务")

    print("\n断言通过：乱序完成、失败视图与流式语义符合预期。")


if __name__ == "__main__":
    main()
