"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 26_reliable_events.py
@Description: 可靠持久化事件 — 原子入队事件、进度落库、重试/死信重放与重启续读
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import asyncio
import tempfile
import time
from pathlib import Path

from neotask import (
    EventStoreConfig,
    EventType,
    TaskPool,
    TaskPoolConfig,
    report_progress,
)


def wait_until(predicate, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise TimeoutError("等待条件超时")


async def process_order(data: dict) -> dict:
    await report_progress(0.3, "准备中")
    await report_progress(0.9, "处理中")  # 与上一条间隔不足，落库时被节流
    await asyncio.sleep(0.05)
    await report_progress(1.0, "完成")  # 100% 强制落库
    return {"order": data["order"], "status": "paid"}


def build_config(db_path: Path) -> TaskPoolConfig:
    config = TaskPoolConfig.sqlite(str(db_path))
    config.event_store = EventStoreConfig(
        enabled=True,
        persist_progress=True,            # 进度事件也持久化（默认关闭）
        delivery_poll_interval=0.02,
        delivery_retry_base_seconds=0.01,
        delivery_retry_max_seconds=0.02,
        delivery_max_attempts=2,          # 连续失败 2 次进入死信
        prune_interval=0,                 # 示例中关闭周期清理，便于观察
    )
    return config


def main() -> None:
    db_path = Path(tempfile.gettempdir()) / f"neotask_events_{int(time.time())}.db"
    print("=== 可靠持久化事件示例 ===")
    print(f"数据库文件: {db_path}\n")

    billing_failures = {"count": 0}
    audit_received = []

    async def audit(record):
        audit_received.append(record.event_type)

    async def billing(record):
        # 模拟下游计费服务故障：completed 事件前两次投递都失败
        if record.event_type == EventType.COMPLETED and billing_failures["count"] < 2:
            billing_failures["count"] += 1
            raise RuntimeError("计费服务暂时不可用")

    # ---------- 实例 A：持久化事件、重试与死信 ----------
    with TaskPool(executor=process_order, config=build_config(db_path)) as pool:
        pool.register_event_consumer("audit", audit, start_from="earliest")
        pool.register_event_consumer("billing", billing, start_from="earliest")

        order_id = pool.submit({"order": 1001}, task_id="ORDER-1001")
        pool.wait_for_result(order_id, timeout=10)

        print("[1] 任务事件与状态在同一事务内写入（含节流后的进度事件）")
        for record in pool.list_task_events(order_id):
            print(f"   {record.sequence}: {record.event_type}  {record.data}")
        wait_until(lambda: len(audit_received) >= 5)

        print("\n[2] 计费消费者连续失败 2 次，completed 事件进入死信")
        wait_until(lambda: len(pool.list_dead_letters("billing")) == 1)
        letters = pool.list_dead_letters("billing")
        print(f"   死信事件: {letters[0].event_id}（{letters[0].reason}）")

        print("\n[3] 修复下游后用 replay_dead_letter 重放，事件成功投递")
        print(f"   重放结果: {pool.replay_dead_letter(letters[0].event_id, 'billing')}")
        wait_until(lambda: pool.list_dead_letters("billing") == [])
        metrics = pool.get_metrics()["event_store"]
        print(
            f"   位点={metrics['consumers']} lag={metrics['consumer_lag']} "
            f"delivery={metrics['delivery']}"
        )

    print("\n实例 A 已关闭（模拟进程退出）\n")

    # ---------- 实例 B：重启后事件与位点仍在 ----------
    with TaskPool(executor=process_order, config=build_config(db_path)) as pool:
        print("[4] 重启后直接查询历史事件（无需重放任务）")
        history = pool.list_events()
        print(f"   事件总数: {len(history)}，最新序号: {pool.latest_event_sequence()}")

        def on_restart(record):
            audit_received.append(record.event_type)

        previous = len(audit_received)
        pool.register_event_consumer("audit", on_restart, start_from="earliest")

        second = pool.submit({"order": 1002}, task_id="ORDER-1002")
        pool.wait_for_result(second, timeout=10)
        wait_until(lambda: len(audit_received) >= previous + 5)

        metrics = pool.get_metrics()["event_store"]
        print(f"   重启后消费者 lag: {metrics['consumer_lag']}（位点已持久化）")
        print("   重启后只需投递新事件，不会重复消费历史事件")

    print("\n说明: 事件与任务状态原子写入；消费者按 event_id 幂等即可获得至少一次投递。")
    print("      命令行巡检：neotask events --storage sqlite --sqlite-path", db_path)


if __name__ == "__main__":
    main()
