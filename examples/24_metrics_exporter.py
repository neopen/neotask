"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 24_metrics_exporter.py
@Description: Prometheus 导出器 — 文本渲染、异步快照与 FastAPI 挂载
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/30
"""

import asyncio

from fastapi import FastAPI

from neotask import TaskPool, TaskPoolConfig
from neotask.contrib.prometheus import MetricsExporter


async def double(data: dict) -> int:
    """示例任务：返回输入值的两倍。"""
    return int(data["value"]) * 2


def main() -> None:
    config = TaskPoolConfig(worker_concurrency=2, node_id="example-node")
    with TaskPool(double, config=config) as pool:
        task_id = pool.submit({"value": 21})
        print(f"1. 任务结果: {pool.wait_for_result(task_id, timeout=10)}")

        exporter = MetricsExporter(pool)

        print("\n2. 同步渲染（可发送到 Pushgateway 或自行暴露）")
        print(exporter.render())

        print("3. 异步渲染（适合异步 HTTP 端点）")
        print(asyncio.run(exporter.render_async()))

        print("4. 挂载到已有 FastAPI 应用")
        app = FastAPI(title="NeoTask metrics example")
        exporter.attach(app)
        routes = [route.path for route in app.routes if route.path == "/metrics"]
        print(f"   GET /metrics 已注册: {bool(routes)}")
        print("   导出器不监听端口；实际部署时请将 app 交给现有 ASGI 服务器。")


if __name__ == "__main__":
    main()
