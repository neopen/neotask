"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: app.py
@Description: FastAPI 应用工厂：装配静态页面与路由
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 18:19
"""

import json
from typing import Any

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from neotask.web.routes import (
    deadletters_router,
    events_router,
    stats_router,
    tasks_router,
)


def create_app(
        ops: Any,
        dashboard_html: str,
        token_required: bool,
        deadletters_html: str = "",
) -> FastAPI:
    """装配操作台应用。

    ``ops`` 提供请求处理所需的运行态能力（统计、任务查询、写操作校验与审计）；
    ``dashboard_html`` / ``deadletters_html`` 为已注入主题变量的页面模板，
    运行时只需注入前端配置。
    """
    app = FastAPI(title="NeoTask Task Dashboard")
    app.include_router(stats_router.build_router(ops))
    app.include_router(tasks_router.build_router(ops))
    app.include_router(events_router.build_router(ops))
    app.include_router(deadletters_router.build_router(ops))

    @app.get("/", response_class=HTMLResponse)
    async def root():
        config = json.dumps({"token_required": token_required})
        return HTMLResponse(dashboard_html.replace("__WEBUI_CONFIG__", config))

    @app.get("/deadletters", response_class=HTMLResponse)
    async def deadletters_page():
        if not deadletters_html:
            return HTMLResponse("<!doctype html><title>Not Found</title>", status_code=404)
        config = json.dumps({"token_required": token_required})
        return HTMLResponse(deadletters_html.replace("__WEBUI_CONFIG__", config))

    return app
