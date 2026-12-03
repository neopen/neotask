"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: stats_router.py
@Description: 操作台统计接口路由
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/3
"""

from typing import Any

from fastapi import APIRouter, HTTPException

from neotask.common.logger import error


def build_router(ops: Any) -> APIRouter:
    """基于运行态适配器构建统计路由。"""
    router = APIRouter()

    @router.get("/api/stats")
    async def get_stats():
        try:
            return await ops._collect_stats()
        except Exception as exc:
            error("Web UI 统计读取失败: %s", exc)
            raise HTTPException(status_code=503, detail="统计服务暂时不可用，请稍后重试") from exc

    return router
