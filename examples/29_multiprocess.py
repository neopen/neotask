"""
NeoTask v1.9 单机多进程示例

启动 1 个 control + 2 个 worker，共享同一 Redis 队列/锁/心跳；提交一批任务，
等待完成后优雅停机。建议使用独立 Redis DB：

    pip install -e .
    REDIS_URL=redis://127.0.0.1:6379/2 python examples/29_multiprocess.py

Windows 下会使用 CTRL_BREAK 触发优雅停机；POSIX 使用 SIGTERM。
"""

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


async def handle(data):
    await asyncio.sleep(0.02)
    return {"ok": True, "index": data.get("index")}


async def producer_noop(data):
    return None


def _wait_state(path: Path, timeout: float = 60.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists():
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except ValueError:
                payload = None
            if payload and len(payload.get("processes") or []) >= 3:
                return payload
        time.sleep(0.3)
    raise TimeoutError("多进程 supervisor 未在超时内就绪")


def main() -> int:
    redis_url = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/2")
    project_root = Path(__file__).resolve().parents[1]
    state_file = project_root / ".neotask" / "cluster-state.json"
    state_file.parent.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["PYTHONPATH"] = (str(project_root / "src") + os.pathsep + env.get("PYTHONPATH", "")).rstrip(
        os.pathsep
    )
    executor = f"{Path(__file__).resolve()}:handle"
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "neotask",
            "worker",
            "--workers",
            "3",
            "--storage",
            "redis",
            "--redis-url",
            redis_url,
            "--executor",
            executor,
            "--concurrency",
            "2",
            "--metrics-interval",
            "1",
            "--state-file",
            str(state_file),
        ],
        cwd=str(project_root),
        env=env,
        creationflags=creationflags,
    )

    try:
        payload = _wait_state(state_file)
        print(
            "进程:", [(item["index"], item["role"], item["pid"]) for item in payload["processes"]]
        )

        from neotask import TaskPool, TaskPoolConfig

        pool = TaskPool(producer_noop, TaskPoolConfig.redis(redis_url))
        pool.start()
        pool.pause()
        try:
            task_ids = [pool.submit({"index": i}) for i in range(20)]
            for task_id in task_ids:
                pool.wait_for_result(task_id, timeout=30)
            print(f"完成 {len(task_ids)} 个任务")
        finally:
            pool.shutdown()

        if os.name == "nt":
            process.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            process.send_signal(signal.SIGTERM)
        code = process.wait(timeout=30)
        print(f"supervisor 退出码: {code}")
        print(f"聚合指标: {state_file}")
        return code
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(5)
            except subprocess.TimeoutExpired:
                process.kill()


if __name__ == "__main__":
    raise SystemExit(main())
