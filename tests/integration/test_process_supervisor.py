"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_process_supervisor.py
@Description: v1.9 单机多进程真实进程集成：启动、任务执行与优雅停机
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from neotask import TaskPool, TaskPoolConfig

ROOT = Path(__file__).resolve().parents[2]


def _redis_url() -> str:
    raw = os.environ.get("REDIS_TEST_URL", "redis://127.0.0.1:6379/12")
    prefix, _, _ = raw.rpartition("/")
    return f"{prefix}/13"


def _redis_available(url: str) -> bool:
    try:
        import redis.asyncio as aioredis

        async def ping():
            client = aioredis.from_url(url, socket_connect_timeout=2)
            try:
                return await client.ping()
            finally:
                await client.close()

        return bool(asyncio.run(ping()))
    except Exception:
        return False


def _flush(url: str) -> None:
    import redis.asyncio as aioredis

    async def flush():
        client = aioredis.from_url(url)
        try:
            await client.flushdb()
        finally:
            await client.close()

    asyncio.run(flush())


def _wait(predicate, timeout: float = 60.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.2)
    return False


def _read_state(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def test_process_supervisor_real_processes(tmp_path):
    url = _redis_url()
    if not _redis_available(url):
        pytest.skip("Redis not available")

    handler = tmp_path / "supervisor_tasks.py"
    handler.write_text(
        "import asyncio\n\n"
        "async def handle(data):\n"
        "    await asyncio.sleep(0.01)\n"
        "    return {'ok': True, 'index': data.get('index')}\n",
        encoding="utf-8",
    )
    state_file = tmp_path / "cluster-state.json"
    _flush(url)

    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "neotask",
            "worker",
            "--workers",
            "2",
            "--storage",
            "redis",
            "--redis-url",
            url,
            "--executor",
            f"{handler}:handle",
            "--concurrency",
            "2",
            "--metrics-interval",
            "1",
            "--shutdown-timeout",
            "10",
            "--state-file",
            str(state_file),
        ],
        cwd=str(ROOT),
        env=env,
        creationflags=creationflags,
    )

    async def producer_noop(data):
        return None

    try:
        assert _wait(lambda: state_file.exists(), timeout=60)
        assert _wait(
            lambda: len(_read_state(state_file).get("processes", [])) >= 2,
            timeout=30,
        )

        pool = TaskPool(producer_noop, TaskPoolConfig.redis(url))
        pool.start()
        pool.pause()
        try:
            task_ids = [pool.submit({"index": i}) for i in range(20)]
            for task_id in task_ids:
                pool.wait_for_result(task_id, timeout=30)
        finally:
            pool.shutdown()

        if os.name == "nt":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=30) == 0

        final = _read_state(state_file)
        assert final["aggregate"]["completed"] >= 20
        assert all(not item["alive"] for item in final["processes"])
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(5)
            except subprocess.TimeoutExpired:
                proc.kill()
        _flush(url)
