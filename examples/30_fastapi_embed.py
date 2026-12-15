"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: 30_fastapi_embed.py
@Description: FastAPI 嵌入示例 — async 与同步线程两种等待方式
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/15

运行：
    pip install -e ".[ui]"
    python examples/30_fastapi_embed.py
    curl -X POST http://127.0.0.1:8000/tasks -H "Content-Type: application/json" \
         -d '{"prompt":"写一段产品介绍"}'
"""

import asyncio
from contextlib import asynccontextmanager

from neotask import (
    TaskPool,
    TaskPoolConfig,
    current_task,
    report_progress,
)


async def generate(data: dict) -> dict:
    """模拟三段式生成，并上报阶段进度。"""
    context = current_task()
    for step, label in enumerate(("prepare", "generate", "finalize"), start=1):
        await report_progress(
            step / 3,
            label,
            step=step,
            total_steps=3,
        )
        await asyncio.sleep(0.2)
    return {
        "task_id": context.task_id,
        "prompt": data["prompt"],
        "text": f"generated: {data['prompt']}",
    }


def build_app():
    from fastapi import FastAPI

    @asynccontextmanager
    async def lifespan(app):
        pool = TaskPool(
            executor=generate,
            config=TaskPoolConfig(
                worker_concurrency=2,
                max_retries=0,
                enable_reclaimer=False,
                enable_heartbeat=False,
            ),
        )
        pool.start()
        app.state.pool = pool
        try:
            yield
        finally:
            pool.shutdown()

    app = FastAPI(title="NeoTask FastAPI Embed", lifespan=lifespan)

    @app.post("/tasks")
    def submit_task(body: dict):
        task_id = app.state.pool.submit(body)
        return {"task_id": task_id}

    @app.get("/tasks/{task_id}")
    def get_task(task_id: str):
        task = app.state.pool.get_task(task_id)
        if task is None:
            return {"error": "task not found"}
        return task

    @app.get("/tasks/{task_id}/wait")
    async def wait_async(task_id: str):
        # 异步端点：不要阻塞事件循环，使用 *_async 版本。
        return await app.state.pool.wait_for_result_async(task_id, timeout=30)

    @app.post("/tasks/{task_id}/wait-sync")
    def wait_sync(task_id: str):
        # FastAPI 会把同步端点放到线程池执行，可直接用线程安全的同步 API。
        return app.state.pool.wait_for_result(task_id, timeout=30)

    @app.get("/snapshot")
    def snapshot():
        return app.state.pool.snapshot()

    return app


if __name__ == "__main__":
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover
        raise SystemExit('需要安装 FastAPI 依赖：pip install -e ".[ui]"') from exc

    print("打开 http://127.0.0.1:8000/docs 查看接口")
    uvicorn.run(build_app(), host="127.0.0.1", port=8000)
