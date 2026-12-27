"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 21_blackboard.py
@Description: 共享上下文（Blackboard）— 三后端统一 API、scope 命名空间、TTL 与 max_entries LRU 淘汰
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/12
"""

import asyncio
import tempfile
from pathlib import Path

from neotask import TaskPool, TaskPoolConfig


def main():
    holder = {}

    async def read_shared(data: dict) -> dict:
        """从共享上下文读取前置任务写入的配置"""
        await asyncio.sleep(0.05)
        return {"config": holder["pool"].context_get("job-config")}

    with TaskPool(executor=read_shared, config=TaskPoolConfig()) as pool:
        holder["pool"] = pool

        print("1. 写入共享上下文（Memory 后端，默认批量值）")
        pool.context_set("job-config", {"batch_size": 100, "retry": 2})
        print(f"  context_get -> {pool.context_get('job-config')}")

        print("\n2. 任务读取同一份上下文")
        task_id = pool.submit({})
        print(f"  任务结果: {pool.wait_for_result(task_id, timeout=10)}")

        print("\n3. scope 命名空间隔离（session / task / group）")
        pool.context_set("job-config", {"batch_size": 8}, scope="session:s1")
        pool.context_set("job-config", {"batch_size": 16}, scope="task:t1")
        print(f"  默认空间: {pool.context_get('job-config')}")
        print(f"  session:s1: {pool.context_get('job-config', scope='session:s1')}")
        print(f"  task:t1: {pool.context_get('job-config', scope='task:t1')}")

        print("\n4. 带 TTL 的键")
        pool.context_set("temporary", "5 秒后过期", ttl=5)
        print(f"  立即读取: {pool.context_get('temporary')}")

        print("\n5. 删除键")
        print(f"  context_delete -> {pool.context_delete('job-config')}")
        print(f"  删除后读取: {pool.context_get('job-config')}")

    print("\n6. SQLite 后端（同一数据库文件共享 + max_entries LRU 淘汰）")
    with tempfile.TemporaryDirectory() as tmp_dir:
        db_path = str(Path(tmp_dir) / "blackboard.db")
        config = TaskPoolConfig.sqlite(db_path)
        config.blackboard_max_entries = 2

        async def echo(data: dict) -> dict:
            return data

        with TaskPool(executor=echo, config=config) as sqlite_pool:
            sqlite_pool.context_set("a", 1)
            sqlite_pool.context_set("b", 2)
            sqlite_pool.context_set("c", 3)  # 超过上限：淘汰最久未使用的 a
            print(f"  a -> {sqlite_pool.context_get('a')}")
            print(f"  b -> {sqlite_pool.context_get('b')}")
            print(f"  c -> {sqlite_pool.context_get('c')}")

        # 重新打开同一数据库文件，数据仍在
        with TaskPool(executor=echo, config=config) as reopened:
            print(f"  重开后读取 b -> {reopened.context_get('b')}")


if __name__ == "__main__":
    main()
