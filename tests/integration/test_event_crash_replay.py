"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_event_crash_replay.py
@Description: v1.6 崩溃验收：进程被强制终止后事件可重放、消费者按位点至少一次投递
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import asyncio
import os
import re
import subprocess
import sys
import uuid

import pytest

from neotask.common.constants import EventType
from neotask.models.config import EventStoreConfig, TaskPoolConfig


def _dedicated_redis_url() -> str:
    """固定 13 号库：本用例会清空库内键，避免误伤共享测试库或业务库。"""
    base = os.environ.get(
        "TEST_REDIS_URL", "redis://127.0.0.1:6379/13"
    ).rstrip("/")
    if re.search(r"/\d+$", base):
        return re.sub(r"/\d+$", "/13", base)
    return base + "/13"


REDIS_URL = _dedicated_redis_url()

_BACKENDS = ("sqlite", "redis")

_CONFIG_SNIPPET = r"""
config = (
    TaskPoolConfig.sqlite(target) if kind == "sqlite"
    else TaskPoolConfig.redis(target)
)
"""

_POOL_CRASH_CHILD = r"""
import os
import sys

from neotask import TaskPool, TaskPoolConfig
from neotask.models.config import EventStoreConfig

kind, target, task_id = sys.argv[1], sys.argv[2], sys.argv[3]
""" + _CONFIG_SNIPPET + r"""
config.event_store = EventStoreConfig(enabled=True, prune_interval=0)
pool = TaskPool(executor=lambda data: {"ok": True}, config=config)
pool.start()
pool.submit({"n": 1}, task_id=task_id)
pool.wait_for_result(task_id, timeout=30)
os._exit(0)  # 任务已终态提交，但不做任何优雅停机
"""

_CONSUMER_CRASH_CHILD = r"""
import os
import sys
import time

from neotask import TaskPool, TaskPoolConfig
from neotask.models.config import EventStoreConfig

kind, target, journal, task_id = sys.argv[1:5]
""" + _CONFIG_SNIPPET + r"""
config.event_store = EventStoreConfig(
    enabled=True, prune_interval=0, delivery_poll_interval=0.01
)
pool = TaskPool(executor=lambda data: {"ok": True}, config=config)
pool.start()

async def handler(record):
    with open(journal, "a", encoding="utf-8") as fh:
        fh.write(record.event_id + "\n")
    os._exit(0)  # 在提交位点之前崩溃

# 先等任务终态写完全部事件，再启动消费者：否则消费者可能在
# task.created 阶段就崩溃退出，导致 completed 事件从未产生
pool.submit({"n": 1}, task_id=task_id)
pool.wait_for_result(task_id, timeout=30)
pool.register_event_consumer("audit", handler, start_from="earliest")
# handler 在首次投递时会自行 os._exit(0)；这里只负责在投递始终未发生时兜底退出
deadline = time.monotonic() + 30
while time.monotonic() < deadline:
    if os.path.exists(journal) and os.path.getsize(journal) > 0:
        break
    time.sleep(0.02)
os._exit(1)  # 消费协程本应先行崩溃退出
"""

_CONSUMER_RESUME_CHILD = r"""
import sys
import time

from neotask import TaskPool, TaskPoolConfig
from neotask.models.config import EventStoreConfig

kind, target, journal, expected = sys.argv[1:5]
""" + _CONFIG_SNIPPET + r"""
config.event_store = EventStoreConfig(
    enabled=True, prune_interval=0, delivery_poll_interval=0.01
)
pool = TaskPool(executor=lambda data: {"ok": True}, config=config)
pool.start()

async def handler(record):
    with open(journal, "a", encoding="utf-8") as fh:
        fh.write(record.event_id + "\n")

pool.register_event_consumer("audit", handler, start_from="earliest")
deadline = time.monotonic() + 15
while time.monotonic() < deadline:
    with open(journal, encoding="utf-8") as fh:
        if len(fh.read().splitlines()) >= int(expected):
            break
    time.sleep(0.02)
# 等待位点真正提交：lag=0 后再退出，避免固定 sleep 在负载下过早结束
deadline = time.monotonic() + 10
while time.monotonic() < deadline:
    lag = pool.get_metrics()["event_store"]["consumer_lag"]
    if lag.get("audit") == 0:
        break
    time.sleep(0.02)
pool.shutdown()
"""

_CONSUMER_OBSERVE_CHILD = r"""
import sys
import time

from neotask import TaskPool, TaskPoolConfig
from neotask.models.config import EventStoreConfig

kind, target, journal = sys.argv[1:4]
""" + _CONFIG_SNIPPET + r"""
config.event_store = EventStoreConfig(
    enabled=True, prune_interval=0, delivery_poll_interval=0.01
)
pool = TaskPool(executor=lambda data: {"ok": True}, config=config)
pool.start()

async def handler(record):
    with open(journal, "a", encoding="utf-8") as fh:
        fh.write(record.event_id + "\n")

pool.register_event_consumer("audit", handler, start_from="earliest")
time.sleep(1.0)  # 已提交位点后不应再有任何投递
pool.shutdown()
"""


def _run_child(code: str, *args: str) -> None:
    subprocess.run(
        [sys.executable, "-c", code, *args],
        cwd=os.getcwd(),
        check=True,
        timeout=90,
    )


async def _clean_redis() -> None:
    from neotask.storage.redis_events import RedisEventRepository

    repository = RedisEventRepository(
        REDIS_URL, config=EventStoreConfig(enabled=True)
    )
    try:
        await repository.ensure_ready()
        client = await repository._get_client()
        await client.ping()
        cursor = 0
        patterns = ("neotask:*",)  # 本用例独占 DB，清空可避免上轮残留队列/状态键干扰
        for pattern in patterns:
            cursor = 0
            while True:
                cursor, keys = await client.scan(
                    cursor=cursor, match=pattern, count=500
                )
                if keys:
                    await client.delete(*keys)
                if int(cursor) == 0:
                    break
    finally:
        await repository.close()


@pytest.fixture(params=_BACKENDS)
def backend(request, tmp_path):
    """参数化后端；Redis 使用隔离 DB 并在每个用例前清理事件键。"""
    kind = request.param
    if kind == "sqlite":
        yield kind, str(tmp_path / "crash.db")
        return
    try:
        asyncio.run(_clean_redis())
    except Exception:
        pytest.skip("Redis not available")
    yield kind, REDIS_URL


def _build_config(kind: str, target: str) -> TaskPoolConfig:
    config = (
        TaskPoolConfig.sqlite(target) if kind == "sqlite"
        else TaskPoolConfig.redis(target)
    )
    config.event_store = EventStoreConfig(enabled=True, prune_interval=0)
    return config


def test_terminal_events_survive_abrupt_exit(backend):
    from neotask import TaskPool

    kind, target = backend
    task_id = f"CRASH-{kind.upper()}-1-{uuid.uuid4().hex[:8]}"
    _run_child(_POOL_CRASH_CHILD, kind, target, task_id)

    config = _build_config(kind, target)
    with TaskPool(executor=lambda data: data, config=config) as pool:
        assert pool.get_status(task_id) == "success"
        events = pool.list_task_events(task_id)
        assert [event.event_type for event in events] == [
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
        ]
        assert pool.latest_event_sequence() >= 3


def test_consumer_crash_before_commit_redelivers(backend, tmp_path):
    from neotask import TaskPool

    kind, target = backend
    task_id = f"CRASH-{kind.upper()}-2-{uuid.uuid4().hex[:8]}"
    journal = tmp_path / "journal.txt"
    journal.write_text("", encoding="utf-8")

    _run_child(
        _CONSUMER_CRASH_CHILD, kind, target, str(journal), task_id
    )
    first_delivery = journal.read_text(encoding="utf-8").splitlines()
    assert first_delivery == ["evt_1"]  # 已处理但位点未提交

    _run_child(
        _CONSUMER_RESUME_CHILD,
        kind,
        target,
        str(journal),
        str(len(first_delivery) + 3),
    )
    deliveries = journal.read_text(encoding="utf-8").splitlines()
    # 未提交位点导致同一事件重复投递（至少一次），随后补齐剩余事件
    assert deliveries == ["evt_1", "evt_1", "evt_2", "evt_3"]

    _run_child(_CONSUMER_OBSERVE_CHILD, kind, target, str(journal))
    assert journal.read_text(encoding="utf-8").splitlines() == deliveries

    config = _build_config(kind, target)
    with TaskPool(executor=lambda data: data, config=config) as pool:
        assert pool.get_status(task_id) == "success"
