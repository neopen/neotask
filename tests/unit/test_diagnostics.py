"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_diagnostics.py
@Description: v1.9 诊断信息包与脱敏
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import asyncio
import json
import time
from datetime import datetime, timezone

from neotask import TaskPool, TaskPoolConfig
from neotask.cli.commands.diagnose import main as diagnose_main
from neotask.models.task import Task, TaskStatus
from neotask.monitor.diagnostics import (
    DIAGNOSTICS_VERSION,
    build_diagnostics,
    redact_url,
)
from neotask.storage.sqlite import SQLiteTaskRepository


def _wait_until(predicate, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


def test_redact_url_hides_credentials():
    redacted = redact_url("redis://alice:secret@example.com:6380/3")
    assert redacted == "redis://example.com:6380/3"
    assert "secret" not in redacted
    assert "alice" not in redacted
    assert redact_url(None) is None


def test_build_diagnostics_has_stable_schema():
    bundle = build_diagnostics(
        node_id="node-1",
        config={"storage_backend": "memory"},
        metrics={"pending": 0},
        health={"status": "healthy"},
        recent_errors=[],
    )
    assert bundle["diagnostics_version"] == DIAGNOSTICS_VERSION
    assert bundle["node_id"] == "node-1"
    assert bundle["version"]
    assert bundle["generated_at"]
    assert bundle["config"] == {"storage_backend": "memory"}


def test_pool_diagnostics_include_recent_error_without_task_data():
    def handler(data):
        raise RuntimeError("boom")

    config = TaskPoolConfig.memory()
    config.max_retries = 0
    config.enable_prefetch = False
    pool = TaskPool(handler, config)
    pool.start()
    try:
        task_id = pool.submit({"secret": "payload"})
        assert _wait_until(lambda: (pool.get_task(task_id) or {}).get("status") == "failed")
        # 指标由事件处理器异步更新，状态已 failed 时计数可能尚未落到快照
        assert _wait_until(lambda: int((pool.get_metrics() or {}).get("failed") or 0) >= 1)
        bundle = pool.get_diagnostics(recent_error_limit=5)
    finally:
        pool.shutdown()

    assert bundle["config"]["storage_backend"] == "memory"
    assert bundle["config"]["worker_concurrency"] >= 1
    assert bundle["metrics"]["failed"] >= 1
    assert bundle["recent_errors"]
    summary = bundle["recent_errors"][0]
    assert summary["task_id"] == task_id
    assert summary["error_code"] == "HANDLER_ERROR"
    assert "data" not in summary
    assert "payload" not in json.dumps(bundle, ensure_ascii=False)


def test_cli_diagnose_offline_reads_sqlite(tmp_path):
    db_path = str(tmp_path / "tasks.db")
    repo = SQLiteTaskRepository(db_path)

    async def seed():
        await repo.save(
            Task(
                task_id="failed-1",
                data={},
                status=TaskStatus.FAILED,
                error="boom",
                completed_at=datetime.now(timezone.utc),
            )
        )
        await repo.close()

    asyncio.run(seed())

    output = tmp_path / "bundle.json"
    assert (
        diagnose_main(
            [
                "--storage",
                "sqlite",
                "--sqlite-path",
                db_path,
                "--output",
                str(output),
                "--limit",
                "3",
            ]
        )
        == 0
    )

    bundle = json.loads(output.read_text(encoding="utf-8"))
    assert bundle["diagnostics_version"] == DIAGNOSTICS_VERSION
    assert bundle["config"]["storage_backend"] == "sqlite"
    assert bundle["metrics"]["task_counts"]["failed"] == 1
    assert bundle["recent_errors"][0]["task_id"] == "failed-1"
    assert bundle["health"]["storage"]["status"] == "healthy"
