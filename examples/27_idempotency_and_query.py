"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 27_idempotency_and_query.py
@Description: v1.7 幂等提交、结构化字段/查询、wait_all 结果视图与结构化错误
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

from neotask import (
    IdempotencyConflictError,
    TaskPool,
    TaskPoolConfig,
    TaskQuery,
)


def order_handler(data):
    if data.get("amount", 0) <= 0:
        raise ValueError("amount must be positive")
    return {"order": data["order"], "amount": data["amount"]}


def main() -> None:
    config = TaskPoolConfig.memory()
    config.max_retries = 0
    config.metadata_index_keys = ["region"]

    with TaskPool(order_handler, config=config) as pool:
        # 1) 幂等提交：同键同参数只创建一个任务
        first = pool.submit(
            {"order": "A-1", "amount": 10},
            task_type="order",
            batch_id="batch-1",
            tags=["paid", "vip"],
            metadata={"region": "cn"},
            idempotency_key="order-A-1",
        )
        duplicate = pool.submit(
            {"order": "A-1", "amount": 10},
            task_type="order",
            batch_id="batch-1",
            tags=["vip", "paid"],
            metadata={"region": "cn"},
            idempotency_key="order-A-1",
        )
        print(f"幂等提交返回同一 ID: {first == duplicate} ({first})")

        # 2) 同键不同参数 → IdempotencyConflictError
        try:
            pool.submit(
                {"order": "A-1", "amount": 99},
                idempotency_key="order-A-1",
            )
        except IdempotencyConflictError as exc:
            print(f"参数冲突被拒绝，原任务: {exc.existing_task_id}")

        # 3) 失败任务携带结构化错误
        failed = pool.submit(
            {"order": "B-2", "amount": 0},
            task_type="order",
            batch_id="batch-1",
            metadata={"region": "eu"},
        )

        # 4) wait_all：结果视图与输入顺序一致，失败不抛异常
        views = pool.wait_all([first, failed, "not-exists"])
        for view in views:
            if view is None:
                print("wait_all: 任务不存在 → None")
                continue
            print(
                f"wait_all: {view['task_id']} status={view['status']} "
                f"type={view['task_type']} tags={view['tags']}"
            )
            if view["error_info"]:
                print(
                    f"  error_info.code={view['error_info']['code']} "
                    f"(retryable={view['error_info']['retryable']})"
                )

        # 5) 结构化查询：类型/批次/标签/元数据 AND 组合
        matched = pool.query_tasks(
            TaskQuery(task_type="order", tags=["paid"], metadata={"region": "cn"})
        )
        print(f"查询命中 {len(matched)} 个任务: {[t['task_id'] for t in matched]}")
        print(f"统计批次任务数: {pool.count_tasks(TaskQuery(batch_id='batch-1'))}")

        # 6) 按查询清理：只删除终态任务
        stats = pool.purge_tasks(TaskQuery(batch_id="batch-1"))
        print(f"清理结果: {stats}")

        # 7) 运维清理幂等记录（None = 只清理已过期记录）
        print(f"清理过期幂等记录: {pool.purge_idempotency_records()}")


if __name__ == "__main__":
    main()
