"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: lock_failure_drill.py
@Description: 锁故障演练 — 模拟键驱逐与持有者接管，验证看门狗恢复/丢失处理
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/10

用法
----
    # 默认使用本机 DB 13（与测试隔离库约定一致），不会 FLUSH 任何数据
    python scripts/lock_failure_drill.py

    # 指定演练 Redis（必须是可随意删键的隔离库）
    python scripts/lock_failure_drill.py --redis-url redis://127.0.0.1:6379/13

演练内容
--------
1. 键驱逐：从外部删除锁键，看门狗续期得到 ``MISSING``，自动 ``SET NX`` 重取；
2. 持有者接管：把锁值改写为其它持有者，续期得到 ``MISMATCH``，租约判定丢失，
   且绝不重取（fencing 的前提）；
3. 输出 ``LockMetrics`` 计数器，验证 ``missing`` / ``mismatch`` / ``regrab`` /
   ``lost`` 的落点符合预期。

脚本只操作自己创建的键，结束时删除；不会调用 ``FLUSHDB``。
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import uuid

from neotask.lock.redis import RedisLock
from neotask.lock.watchdog import LeaseState, WatchDog

DRILL_TTL = 4
RENEW_WAIT = DRILL_TTL  # 一个完整 TTL 足以覆盖至少一次续期


async def _wait_for(predicate, timeout: float) -> bool:
    """轮询等待条件成立。"""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.2)
    return False


async def run(redis_url: str) -> int:
    key = f"drill:{uuid.uuid4().hex[:8]}"
    lock = RedisLock(redis_url)
    client = await lock._get_client()
    failures = 0

    if not await lock.acquire(key, ttl=DRILL_TTL):
        print(f"[FAIL] 无法获取演练锁 {key}")
        return 1
    print(f"[OK]   已获取演练锁 {key} (ttl={DRILL_TTL}s)")

    watchdog = WatchDog(lock, interval_ratio=0.3)
    lease = await watchdog.start(key, ttl=DRILL_TTL, task_id="drill-task")
    try:
        # ---- 场景 1：键驱逐 -> 自动重取 ----
        full_key = lock._get_key(key)
        await client.delete(full_key)
        print("[INFO] 已模拟键驱逐，等待看门狗重取 …")
        recovered = await _wait_for(lambda: lease.regrab_count > 0, RENEW_WAIT)
        if recovered and lease.is_held:
            print(f"[OK]   键驱逐后自动重取成功（regrab={lease.regrab_count}）")
        else:
            print(f"[FAIL] 键驱逐后未恢复：state={lease.state.value}, reason={lease.reason}")
            failures += 1

        # ---- 场景 2：持有者接管 -> 判定丢失且不重取 ----
        await client.set(full_key, f"intruder:{uuid.uuid4().hex}", ex=30)
        print("[INFO] 已模拟持有者接管，等待看门狗判定 …")
        lost = await _wait_for(lambda: lease.state is not LeaseState.HELD, RENEW_WAIT)
        if lost and lease.state is LeaseState.LOST:
            print(f"[OK]   租约判定丢失（reason={lease.reason}）")
        else:
            print(f"[FAIL] 持有者接管后未判定丢失：state={lease.state.value}")
            failures += 1

        # ---- 计数器核对 ----
        snapshot = lock.metrics.snapshot()
        print(f"[INFO] 锁指标快照: {snapshot}")
        print("-" * 60)
        checks = (
            ("missing 续期失败 >= 1", snapshot["renew_fail"]["missing"] >= 1),
            ("mismatch 续期失败 >= 1", snapshot["renew_fail"]["mismatch"] >= 1),
            ("regrab_total >= 1", snapshot["regrab_total"] >= 1),
            ("lost_total == 1", snapshot["lost_total"] == 1),
            ("lost_uncertain_total == 0", snapshot["lost_uncertain_total"] == 0),
        )
        for label, ok in checks:
            print(f"[{'OK' if ok else 'FAIL'}]   {label}")
            if not ok:
                failures += 1
    finally:
        await watchdog.stop(key)
        # 只删除演练自己创建的键；不清理他人数据
        await client.delete(lock._get_key(key))
        await lock.close()

    return 0 if failures == 0 else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="NeoTask 锁故障演练")
    parser.add_argument(
        "--redis-url",
        default="redis://127.0.0.1:6379/13",
        help="演练用隔离 Redis URL（默认本机 DB 13）",
    )
    args = parser.parse_args()
    return asyncio.run(run(args.redis_url))


if __name__ == "__main__":
    sys.exit(main())
