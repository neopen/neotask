"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_storage_atomic_boundaries.py
@Description: SQLite/Redis 存储原子边界回归测试 - 队列替换、容量、清空与批量去重
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/25
"""

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

import neotask.storage.redis as redis_storage
from neotask.common.constants import redis_key
from neotask.core.signal import SIGNAL_DATA_KEY
from neotask.models.task import Task, TaskStatus
from neotask.storage.redis import (
    _SIGNAL_TIMEOUT_KEY,
    RedisQueueRepository,
    RedisTaskRepository,
)
from neotask.storage.sqlite import SQLiteQueueRepository, SQLiteTaskRepository

REDIS_TEST_URL = "redis://127.0.0.1:6379/2"
REDIS_MAX_CONNECTIONS = 64


def _task(task_id: str, **kwargs) -> Task:
    kwargs.setdefault("data", {"value": task_id})
    return Task(task_id=task_id, **kwargs)


def _unique_id(prefix: str) -> str:
    return f"atomic-{prefix}-{uuid4().hex}"


def _waiting(task_id: str, timeout_at: float, **kwargs) -> Task:
    return _task(
        task_id,
        status=TaskStatus.WAITING,
        data={SIGNAL_DATA_KEY: {"signal": "go", "timeout_at": timeout_at}},
        **kwargs,
    )


async def _require_redis() -> None:
    redis = pytest.importorskip("redis.asyncio")
    client = redis.from_url(
        REDIS_TEST_URL,
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=1,
    )
    try:
        await client.ping()
    except Exception as exc:
        pytest.skip(f"Redis not available at {REDIS_TEST_URL}: {exc}")
    finally:
        await client.close()


@pytest.fixture
async def sqlite_tasks(tmp_path):
    repo = SQLiteTaskRepository(str(tmp_path / "atomic-tasks.db"))
    try:
        yield repo
    finally:
        await repo.close()


@pytest.fixture
async def redis_tasks():
    await _require_redis()
    repo = RedisTaskRepository(REDIS_TEST_URL, max_connections=REDIS_MAX_CONNECTIONS)
    task_ids = []
    try:
        yield repo, task_ids
    finally:
        try:
            client = await repo._get_client()
            pipe = client.pipeline(transaction=False)
            for task_id in task_ids:
                pipe.delete(repo._task_key(task_id))
                for status in TaskStatus:
                    pipe.srem(repo._status_key(status.value), task_id)
                # 每个任务只使用这两个派生父索引；父键名含 UUID，不会触碰其它测试。
                for suffix in ("parent-a", "parent-b"):
                    pipe.delete(repo._parent_key(f"{task_id}-{suffix}"))
                pipe.zrem(repo._expiry_key, task_id)
                pipe.zrem(_SIGNAL_TIMEOUT_KEY, task_id)
            await pipe.execute()
        finally:
            await repo.close()


def _isolated_redis_queue() -> RedisQueueRepository:
    repo = RedisQueueRepository(REDIS_TEST_URL, max_connections=REDIS_MAX_CONNECTIONS)
    # 隔离全局队列键，使 clear() 和并发测试绝不会删除使用者的任务。
    namespace = _unique_id("queue-keys")
    repo._queue_key = redis_key(f"test:{namespace}:priority")
    repo._delayed_key = redis_key(f"test:{namespace}:delayed")
    repo._delayed_priority_key = redis_key(f"test:{namespace}:delayed-priorities")
    return repo


async def _close_redis_queue(repo: RedisQueueRepository) -> None:
    try:
        client = await repo._get_client()
        await client.delete(
            repo._queue_key,
            repo._delayed_key,
            repo._delayed_priority_key,
        )
    finally:
        await repo.close()


@pytest.fixture
async def redis_queue():
    await _require_redis()
    repo = _isolated_redis_queue()
    try:
        yield repo
    finally:
        await _close_redis_queue(repo)


@pytest.fixture(params=["sqlite", "redis"])
async def queue_repo(request, tmp_path):
    if request.param == "sqlite":
        repo = SQLiteQueueRepository(str(tmp_path / "atomic-queue.db"))
        try:
            yield repo
        finally:
            await repo.close()
        return

    await _require_redis()
    repo = _isolated_redis_queue()
    try:
        yield repo
    finally:
        await _close_redis_queue(repo)


async def test_sqlite_mark_restorable_and_enqueue_is_atomic(tmp_path):
    path = str(tmp_path / "restore-enqueue.db")
    tasks = SQLiteTaskRepository(path)
    queue = SQLiteQueueRepository(path)
    task_id = _unique_id("sqlite-restore")
    try:
        await tasks.save(_task(task_id, restore_pending=False))
        assert await tasks.mark_restorable_and_enqueue(
            task_id, priority=2, max_size=0
        ) is False
        assert (await tasks.get(task_id)).restore_pending is False
        assert await queue.size() == 0

        assert await tasks.mark_restorable_and_enqueue(
            task_id, priority=2, max_size=1
        ) is True
        assert (await tasks.get(task_id)).restore_pending is True
        assert await queue.pop() == [task_id]
    finally:
        await tasks.close()
        await queue.close()


async def test_redis_mark_restorable_and_enqueue_is_atomic(
    redis_tasks, redis_queue, monkeypatch
):
    tasks, task_ids = redis_tasks
    task_id = _unique_id("redis-restore")
    task_ids.append(task_id)
    monkeypatch.setattr(redis_storage, "_QUEUE_PRIORITY_KEY", redis_queue._queue_key)
    monkeypatch.setattr(redis_storage, "_QUEUE_DELAYED_KEY", redis_queue._delayed_key)
    monkeypatch.setattr(
        redis_storage, "_QUEUE_DELAYED_PRIORITY_KEY",
        redis_queue._delayed_priority_key,
    )
    try:
        await tasks.save(_task(task_id, restore_pending=False))
        assert await tasks.mark_restorable_and_enqueue(
            task_id, priority=2, max_size=0
        ) is False
        assert (await tasks.get(task_id)).restore_pending is False
        assert await redis_queue.size() == 0

        assert await tasks.mark_restorable_and_enqueue(
            task_id, priority=2, max_size=1
        ) is True
        assert (await tasks.get(task_id)).restore_pending is True
        assert await redis_queue.pop() == [task_id]
    finally:
        await redis_queue.clear()


async def test_sqlite_create_and_batch_rejections_are_not_restorable(tmp_path):
    path = str(tmp_path / "restore-reject.db")
    tasks = SQLiteTaskRepository(path)
    queue = SQLiteQueueRepository(path)
    try:
        single = _task(_unique_id("sqlite-single-reject"), restore_pending=False)
        assert await tasks.save_if_absent_and_enqueue(single, 0) is False
        assert (await tasks.get(single.task_id)).restore_pending is False

        batch = [
            _task(_unique_id("sqlite-batch-reject"), restore_pending=False)
            for _ in range(3)
        ]
        saved, results = await tasks.save_batch_if_absent_and_enqueue(batch, 0)
        assert saved == [task.task_id for task in batch]
        assert results == [False, False, False]
        assert all(
            task.restore_pending is False
            for task in await asyncio.gather(*(
                tasks.get(task_id) for task_id in saved
            ))
        )
        assert await queue.size() == 0

        accepted = [
            _task(_unique_id("sqlite-batch-accept"), restore_pending=False)
            for _ in range(2)
        ]
        saved, results = await tasks.save_batch_if_absent_and_enqueue(accepted, 2)
        assert results == [True, True]
        assert all(
            task.restore_pending is True
            for task in await asyncio.gather(*(
                tasks.get(item.task_id) for item in accepted
            ))
        )
        assert await queue.size() == 2
    finally:
        await tasks.close()
        await queue.close()


async def test_redis_create_and_batch_rejections_are_not_restorable(
    redis_tasks, redis_queue, monkeypatch
):
    tasks, task_ids = redis_tasks
    monkeypatch.setattr(redis_storage, "_QUEUE_PRIORITY_KEY", redis_queue._queue_key)
    monkeypatch.setattr(redis_storage, "_QUEUE_DELAYED_KEY", redis_queue._delayed_key)
    monkeypatch.setattr(
        redis_storage, "_QUEUE_DELAYED_PRIORITY_KEY",
        redis_queue._delayed_priority_key,
    )
    single = _task(_unique_id("redis-single-reject"), restore_pending=False)
    task_ids.append(single.task_id)
    assert await tasks.save_if_absent_and_enqueue(single, 0) is False
    assert (await tasks.get(single.task_id)).restore_pending is False

    batch = [
        _task(_unique_id("redis-batch-reject"), restore_pending=False)
        for _ in range(3)
    ]
    task_ids.extend(task.task_id for task in batch)
    saved, results = await tasks.save_batch_if_absent_and_enqueue(batch, 0)
    assert saved == [task.task_id for task in batch]
    assert results == [False, False, False]
    assert all(
        task.restore_pending is False
        for task in await asyncio.gather(*(
            tasks.get(task_id) for task_id in saved
        ))
    )
    assert await redis_queue.size() == 0

    accepted = [
        _task(_unique_id("redis-batch-accept"), restore_pending=False)
        for _ in range(2)
    ]
    task_ids.extend(task.task_id for task in accepted)
    saved, results = await tasks.save_batch_if_absent_and_enqueue(accepted, 2)
    assert results == [True, True]
    assert all(
        task.restore_pending is True
        for task in await asyncio.gather(*(
            tasks.get(item.task_id) for item in accepted
        ))
    )
    assert await redis_queue.size() == 2


async def test_sqlite_update_status_syncs_waiting_timeout(sqlite_tasks):
    task_id = _unique_id("sqlite-waiting-update")
    await sqlite_tasks.save(_task(task_id))
    timeout_at = 1234567890.5

    assert await sqlite_tasks.update_status(
        task_id,
        TaskStatus.WAITING,
        data={SIGNAL_DATA_KEY: {"signal": "go", "timeout_at": timeout_at}},
    )
    expired = await sqlite_tasks.list_expired_waiting(now=timeout_at + 1)
    assert [task.task_id for task in expired] == [task_id]

    assert await sqlite_tasks.update_status(task_id, TaskStatus.RUNNING)
    assert await sqlite_tasks.list_expired_waiting(now=timeout_at + 1) == []


async def test_sqlite_save_batch_reports_duplicates_only_once(sqlite_tasks):
    first = _task(_unique_id("batch"), data={"winner": "first"})
    duplicate = _task(first.task_id, data={"winner": "duplicate"})
    other = _task(_unique_id("batch"))

    saved = await sqlite_tasks.save_batch([first, duplicate, other, first])

    assert saved == [first.task_id, other.task_id]
    assert (await sqlite_tasks.get(first.task_id)).data == {"winner": "first"}
    assert await sqlite_tasks.save_batch([duplicate, other]) == []


async def test_sqlite_concurrent_save_batch_has_one_winner(tmp_path):
    path = str(tmp_path / "atomic-concurrent.db")
    first_repo = SQLiteTaskRepository(path)
    second_repo = SQLiteTaskRepository(path)
    task_id = _unique_id("batch-race")
    try:
        results = await asyncio.gather(
            first_repo.save_batch([_task(task_id, data={"writer": "first"})]),
            second_repo.save_batch([_task(task_id, data={"writer": "second"})]),
        )
        assert sorted(len(result) for result in results) == [0, 1]
        assert (await first_repo.get(task_id)).data["writer"] in {"first", "second"}
    finally:
        await first_repo.close()
        await second_repo.close()


async def test_push_with_capacity_allows_replacement_but_rejects_growth(queue_repo):
    immediate = _unique_id("immediate")
    delayed = _unique_id("delayed")
    rejected = _unique_id("rejected")
    await queue_repo.push(immediate, priority=0)
    await queue_repo.push(delayed, priority=1, delay=60)

    assert await queue_repo.push_with_capacity(rejected, priority=2, delay=0, max_size=2) is False
    assert not await queue_repo.contains(rejected)
    assert await queue_repo.size() == 2

    # 已存在 ID 的即时/延迟互换不占用额外容量。
    assert await queue_repo.push_with_capacity(immediate, priority=3, delay=60, max_size=2) is True
    assert await queue_repo.delayed_size() == 2
    assert await queue_repo.pop() == []

    assert await queue_repo.push_with_capacity(delayed, priority=0, delay=0, max_size=2) is True
    assert await queue_repo.pop() == [delayed]
    assert await queue_repo.delayed_size() == 1
    assert await queue_repo.size() == 1


async def test_push_batch_with_capacity_preserves_order_and_duplicate_semantics(queue_repo):
    first = _unique_id("batch-first")
    second = _unique_id("batch-second")
    third = _unique_id("batch-third")
    fourth = _unique_id("batch-fourth")

    assert await queue_repo.push_batch_with_capacity([], max_size=2) == []
    results = await queue_repo.push_batch_with_capacity(
        [
            (first, 0, 0),
            (second, 1, 60),
            (third, 2, 0),
            (first, 3, 60),
            (fourth, 0, 0),
        ],
        max_size=2,
    )

    assert results == [True, True, False, True, False]
    assert await queue_repo.size() == 2
    assert await queue_repo.delayed_size() == 2
    assert await queue_repo.contains(first)
    assert await queue_repo.contains(second)
    assert not await queue_repo.contains(third)
    assert not await queue_repo.contains(fourth)


async def test_concurrent_capacity_pushes_never_exceed_limit(queue_repo):
    task_ids = [_unique_id(f"capacity-{index}") for index in range(24)]
    limit = 7

    results = await asyncio.gather(
        *(
            queue_repo.push_with_capacity(task_id, priority=index % 4, delay=0, max_size=limit)
            for index, task_id in enumerate(task_ids)
        )
    )

    assert sum(results) == limit
    assert await queue_repo.size() == limit
    assert sum(await asyncio.gather(*(queue_repo.contains(task_id) for task_id in task_ids))) == limit


async def test_concurrent_capacity_batches_never_exceed_limit(queue_repo):
    batches = [
        [(_unique_id(f"batch-{batch}-{index}"), index, 0) for index in range(2)]
        for batch in range(12)
    ]
    limit = 5

    results = await asyncio.gather(
        *(queue_repo.push_batch_with_capacity(batch, max_size=limit) for batch in batches)
    )

    assert sum(sum(batch_result) for batch_result in results) == limit
    assert await queue_repo.size() == limit


async def test_redis_concurrent_same_id_push_leaves_one_queue_copy(redis_queue):
    repo = redis_queue
    task_id = _unique_id("replace-race")

    await asyncio.gather(
        *(
            repo.push(task_id, priority=index % 4, delay=60 if index % 2 else 0)
            for index in range(60)
        )
    )

    client = await repo._get_client()
    copies = await client.zcard(repo._queue_key) + await client.zcard(repo._delayed_key)
    assert copies == 1
    assert await repo.size() == 1
    assert await repo.contains(task_id)
    if await client.zscore(repo._delayed_key, task_id) is not None:
        assert await client.hget(repo._delayed_priority_key, task_id) is not None
    else:
        assert await client.hget(repo._delayed_priority_key, task_id) is None


async def test_redis_clear_cannot_leave_delayed_push_between_deletes(redis_queue):
    repo = redis_queue
    immediate = _unique_id("clear-immediate")
    interleaved = _unique_id("clear-interleaved")
    await repo.push(immediate, priority=0)
    client = await repo._get_client()

    class InterleavingClient:
        """模拟旧 clear() 两次 DEL 之间恰好发生一次延迟入队。"""

        def __init__(self):
            self.delete_calls = 0
            self.injected = False

        def __getattr__(self, name):
            return getattr(client, name)

        async def delete(self, *keys):
            result = await client.delete(*keys)
            self.delete_calls += 1
            if self.delete_calls == 2 and not self.injected:
                self.injected = True
                await repo.push(interleaved, priority=1, delay=60)
            return result

    repo._client = InterleavingClient()
    await repo.clear()

    assert await repo.size() == 0
    assert await repo.delayed_size() == 0
    assert not await repo.contains(immediate)
    assert not await repo.contains(interleaved)
    assert await client.hlen(repo._delayed_priority_key) == 0


async def test_redis_save_updates_status_parent_and_expiry_indexes(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("save-indexes")
    task_ids.append(task_id)
    client = await repo._get_client()
    parent_a = f"{task_id}-parent-a"
    parent_b = f"{task_id}-parent-b"

    await repo.save(_task(task_id, parent_task_id=parent_a))
    succeeded = _task(
        task_id,
        status=TaskStatus.SUCCESS,
        parent_task_id=parent_b,
        completed_at=datetime.now(timezone.utc),
        ttl=120,
    )
    await repo.save(succeeded)

    assert not await client.sismember(repo._status_key("pending"), task_id)
    assert await client.sismember(repo._status_key("success"), task_id)
    assert not await client.sismember(repo._parent_key(parent_a), task_id)
    assert await client.sismember(repo._parent_key(parent_b), task_id)
    assert await client.zscore(repo._expiry_key, task_id) is not None

    await repo.save(_task(task_id, parent_task_id=parent_a))
    assert await client.sismember(repo._status_key("pending"), task_id)
    assert not await client.sismember(repo._status_key("success"), task_id)
    assert await client.zscore(repo._expiry_key, task_id) is None


async def test_redis_status_and_progress_updates_preserve_each_other(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("update-race")
    task_ids.append(task_id)
    await repo.save(_task(task_id))

    await asyncio.gather(
        repo.update_status(task_id, TaskStatus.RUNNING, node_id="node-a"),
        repo.update_progress(task_id, 0.9, "almost done"),
    )

    stored = await repo.get(task_id)
    assert stored.status == TaskStatus.RUNNING
    assert stored.node_id == "node-a"
    assert stored.progress == 0.9
    client = await repo._get_client()
    indexed = {
        status.value
        for status in TaskStatus
        if await client.sismember(repo._status_key(status.value), task_id)
    }
    assert indexed == {"running"}

    await asyncio.gather(
        repo.update_status(
            task_id,
            TaskStatus.SUCCESS,
            completed_at=datetime.now(timezone.utc),
        ),
        repo.update_progress(task_id, 1.0, "done"),
    )
    assert (await repo.get(task_id)).status == TaskStatus.SUCCESS


async def test_redis_parent_changes_remove_previous_index(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("parent-change")
    task_ids.append(task_id)
    parent_a = f"{task_id}-parent-a"
    parent_b = f"{task_id}-parent-b"
    await repo.save(_task(task_id, parent_task_id=parent_a))
    client = await repo._get_client()

    changed = _task(task_id, parent_task_id=parent_b)
    assert await repo.save_fields_if_status(
        changed, ("parent_task_id",), TaskStatus.PENDING
    )
    assert not await client.sismember(repo._parent_key(parent_a), task_id)
    assert await client.sismember(repo._parent_key(parent_b), task_id)

    assert await repo.update_status(task_id, TaskStatus.RUNNING, parent_task_id=parent_a)
    assert not await client.sismember(repo._parent_key(parent_b), task_id)
    assert await client.sismember(repo._parent_key(parent_a), task_id)


async def test_redis_update_status_can_clear_parent_atomically(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("parent-clear")
    task_ids.append(task_id)
    parent = f"{task_id}-parent-a"
    await repo.save(_task(task_id, parent_task_id=parent))
    client = await repo._get_client()

    assert await repo.update_status(
        task_id, TaskStatus.RUNNING, parent_task_id=None
    )
    assert not (await repo.get(task_id)).parent_task_id
    assert not await client.sismember(repo._parent_key(parent), task_id)

    await repo.update_status(task_id, TaskStatus.PENDING, parent_task_id=parent)
    assert await repo.update_status_batch(
        [(task_id, TaskStatus.RUNNING, {"parent_task_id": None})]
    ) == 1
    assert not (await repo.get(task_id)).parent_task_id
    assert not await client.sismember(repo._parent_key(parent), task_id)


async def test_redis_invalid_parent_update_does_not_partially_write(redis_tasks):
    redis_exceptions = pytest.importorskip("redis.exceptions")
    repo, task_ids = redis_tasks
    task_id = _unique_id("parent-invalid")
    task_ids.append(task_id)
    parent = f"{task_id}-parent-a"
    await repo.save(_task(task_id, parent_task_id=parent))
    client = await repo._get_client()
    task_key = repo._task_key(task_id)
    before = await client.get(task_key)

    with pytest.raises(redis_exceptions.ResponseError):
        await repo.update_status(
            task_id, TaskStatus.RUNNING, parent_task_id=123
        )

    assert await client.get(task_key) == before
    assert await client.sismember(repo._status_key("pending"), task_id)
    assert not await client.sismember(repo._status_key("running"), task_id)
    assert await client.sismember(repo._parent_key(parent), task_id)


async def test_redis_update_status_batch_keeps_indexes_consistent(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("batch-update-race")
    task_ids.append(task_id)
    await repo.save(_task(task_id, parent_task_id=f"{task_id}-parent-a"))

    updated = await repo.update_status_batch(
        [
            (task_id, TaskStatus.RUNNING, {"node_id": "node-a"}),
            (task_id, TaskStatus.SUCCESS, {"completed_at": datetime.now(timezone.utc)}),
            (task_id, TaskStatus.FAILED, {"error": "late failure"}),
        ]
    )

    assert updated == 3
    stored = await repo.get(task_id)
    client = await repo._get_client()
    indexed = {
        status.value
        for status in TaskStatus
        if await client.sismember(repo._status_key(status.value), task_id)
    }
    assert indexed == {stored.status.value}
    assert await client.zscore(repo._expiry_key, task_id) is not None


async def test_redis_concurrent_saves_keep_indexes_consistent_with_final_task(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("save-race")
    task_ids.append(task_id)
    await repo.save(_task(task_id, parent_task_id=f"{task_id}-parent-a"))

    statuses = (TaskStatus.PENDING, TaskStatus.RUNNING, TaskStatus.SUCCESS)
    await asyncio.gather(
        *(
            repo.save(
                _task(
                    task_id,
                    status=statuses[index % len(statuses)],
                    parent_task_id=f"{task_id}-parent-{'a' if index % 2 else 'b'}",
                    completed_at=datetime.now(timezone.utc) if index % 3 == 2 else None,
                )
            )
            for index in range(60)
        )
    )

    stored = await repo.get(task_id)
    client = await repo._get_client()
    indexed_statuses = {
        status.value
        for status in TaskStatus
        if await client.sismember(repo._status_key(status.value), task_id)
    }
    assert indexed_statuses == {stored.status.value}
    for suffix in ("a", "b"):
        member = await client.sismember(repo._parent_key(f"{task_id}-parent-{suffix}"), task_id)
        assert member == (stored.parent_task_id == f"{task_id}-parent-{suffix}")
    assert (await client.zscore(repo._expiry_key, task_id) is not None) == (
        stored.status == TaskStatus.SUCCESS
    )


async def test_redis_save_if_absent_indexes_waiting_timeout(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("waiting-absent")
    task_ids.append(task_id)
    parent_id = f"{task_id}-parent-a"
    timeout_at = 1234567890.5

    assert await repo.save_if_absent(_waiting(task_id, timeout_at, parent_task_id=parent_id)) is True
    assert await repo.save_if_absent(_waiting(task_id, timeout_at + 1)) is False

    client = await repo._get_client()
    assert await client.zscore(_SIGNAL_TIMEOUT_KEY, task_id) == timeout_at
    assert await client.sismember(repo._status_key("waiting"), task_id)
    assert await client.sismember(repo._parent_key(parent_id), task_id)
    assert await client.zscore(repo._expiry_key, task_id) is None


async def test_redis_waiting_index_uses_state_at_script_execution(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("waiting-stale-snapshot")
    task_ids.append(task_id)
    await repo.save(_task(task_id))
    client = await repo._get_client()
    latest_waiting = _waiting(task_id, 1234567890.0)

    task_dict = json.loads(await client.get(repo._task_key(task_id)))
    pipe = client.pipeline()
    repo._queue_field_update(client, pipe, task_id, task_dict, {"status": "waiting"})
    await repo.save(latest_waiting)
    await pipe.execute()

    assert (await repo.get(task_id)).status == TaskStatus.WAITING
    assert await client.zscore(_SIGNAL_TIMEOUT_KEY, task_id) == 1234567890.0


async def test_redis_expiry_index_uses_state_at_script_execution(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("expiry-stale-snapshot")
    task_ids.append(task_id)
    await repo.save(_task(task_id))
    client = await repo._get_client()
    stale_completed_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    latest_completed_at = datetime(2026, 1, 2, tzinfo=timezone.utc)
    latest = _task(
        task_id,
        status=TaskStatus.SUCCESS,
        completed_at=latest_completed_at,
        ttl=10,
    )

    task_dict = json.loads(await client.get(repo._task_key(task_id)))
    pipe = client.pipeline()
    repo._queue_field_update(
        client,
        pipe,
        task_id,
        task_dict,
        {"status": "success", "completed_at": stale_completed_at.isoformat()},
    )
    await repo.save(latest)
    await pipe.execute()

    stored = await repo.get(task_id)
    assert stored.completed_at == stale_completed_at
    assert stored.ttl == 10
    assert await client.zscore(repo._expiry_key, task_id) == stale_completed_at.timestamp() + 10


async def test_redis_cas_preserves_latest_parent_ttl_and_waiting_data(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("cas-stale-task")
    task_ids.append(task_id)
    latest_parent = f"{task_id}-parent-b"
    await repo.save(_waiting(task_id, 1234567890.5, ttl=120, parent_task_id=latest_parent))
    stale = _task(
        task_id,
        status=TaskStatus.SUCCESS,
        completed_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        ttl=10,
        parent_task_id=f"{task_id}-parent-a",
    )

    assert await repo.save_fields_if_status(
        stale, ("status", "completed_at"), TaskStatus.WAITING
    )

    stored = await repo.get(task_id)
    client = await repo._get_client()
    assert stored.parent_task_id == latest_parent
    assert stored.ttl == 120
    assert stored.data[SIGNAL_DATA_KEY]["timeout_at"] == 1234567890.5
    assert await client.sismember(repo._parent_key(latest_parent), task_id)
    assert not await client.sismember(repo._parent_key(f"{task_id}-parent-a"), task_id)
    assert await client.zscore(repo._expiry_key, task_id) == (
        stale.completed_at.timestamp() + 120
    )
    assert await client.zscore(_SIGNAL_TIMEOUT_KEY, task_id) is None


async def test_redis_save_batch_reports_only_actual_inserts(redis_tasks):
    repo, task_ids = redis_tasks
    existing_id = _unique_id("batch-existing")
    new_id = _unique_id("batch-new")
    other_id = _unique_id("batch-other")
    task_ids.extend([existing_id, new_id, other_id])
    await repo.save(_task(existing_id, data={"winner": "existing"}))

    saved = await repo.save_batch(
        [
            _task(existing_id, data={"winner": "replacement"}),
            _waiting(new_id, 1234567890.0, parent_task_id=f"{new_id}-parent-a"),
            _task(new_id, data={"winner": "duplicate"}),
            _task(other_id),
        ]
    )

    assert saved == [new_id, other_id]
    assert (await repo.get(existing_id)).data == {"winner": "existing"}
    assert (await repo.get(new_id)).status == TaskStatus.WAITING
    client = await repo._get_client()
    assert await client.zscore(_SIGNAL_TIMEOUT_KEY, new_id) == 1234567890.0
    assert await client.sismember(repo._parent_key(f"{new_id}-parent-a"), new_id)


async def test_redis_concurrent_save_batch_has_one_winner(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("batch-race")
    task_ids.append(task_id)

    results = await asyncio.gather(
        repo.save_batch([_task(task_id, data={"writer": "first"})]),
        repo.save_batch([_task(task_id, data={"writer": "second"})]),
    )

    assert sorted(len(result) for result in results) == [0, 1]
    assert {task_id for result in results for task_id in result} == {task_id}
    assert (await repo.get(task_id)).data["writer"] in {"first", "second"}


async def test_redis_delete_prunes_status_index_after_concurrent_cas(redis_tasks):
    """删除与状态转换并发时，索引清理必须落在实体自己的状态上。

    旧实现是 ``GET`` → ``SREM`` 多次往返：读到旧状态后一次并发 CAS 把成员搬到
    新状态集合，随后的 SREM 打到过期集合，实体已消失但新状态集合里留下永久
    僵尸成员，``count_by_status`` 从此恒偏高。修复后终态判定与索引清理在同一条
    Lua 内完成，不存在这条往返缝隙。
    """
    repo, task_ids = redis_tasks
    task_id = _unique_id("delete-race")
    task_ids.append(task_id)
    await repo.save(_task(task_id))
    client = await repo._get_client()

    class InterleavingClient:
        """把并发 CAS 精准投放在「读到旧状态之后、清理索引之前」。"""

        def __init__(self):
            self.armed = True

        def __getattr__(self, name):
            return getattr(client, name)

        async def get(self, *keys):
            result = await client.get(*keys)
            if self.armed and result:
                self.armed = False
                await repo.save(_task(task_id, status=TaskStatus.RUNNING))
            return result

    interceptor = InterleavingClient()
    repo._client = interceptor
    try:
        assert await repo.delete(task_id) is True
    finally:
        interceptor.armed = False
        repo._client = client

    assert await repo.get(task_id) is None
    for status in TaskStatus:
        assert not await client.sismember(repo._status_key(status.value), task_id)


async def test_redis_delete_prunes_parent_expiry_and_signal_indexes(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("delete-prune")
    task_ids.append(task_id)
    parent_id = f"{task_id}-parent-a"
    client = await repo._get_client()
    await repo.save(_waiting(task_id, 1234567890.0, parent_task_id=parent_id))
    await client.zadd(repo._expiry_key, {task_id: time.time() - 1})

    assert await repo.delete(task_id) is True

    assert await repo.get(task_id) is None
    assert not await client.sismember(repo._parent_key(parent_id), task_id)
    assert not await client.sismember(repo._status_key(TaskStatus.WAITING.value), task_id)
    assert await client.zscore(repo._expiry_key, task_id) is None
    assert await client.zscore(_SIGNAL_TIMEOUT_KEY, task_id) is None


async def test_redis_delete_batch_prunes_indexes_and_counts_actual_deletes(redis_tasks):
    repo, task_ids = redis_tasks
    task_id = _unique_id("batch-delete")
    task_ids.append(task_id)
    parent_id = f"{task_id}-parent-a"
    missing_id = _unique_id("batch-delete-absent")
    await repo.save(_task(task_id, parent_task_id=parent_id))
    client = await repo._get_client()

    assert await repo.delete_batch([task_id, missing_id]) == 1

    assert await repo.get(task_id) is None
    assert not await client.sismember(repo._status_key(TaskStatus.PENDING.value), task_id)
    assert not await client.sismember(repo._parent_key(parent_id), task_id)


async def test_redis_concurrent_expired_delete_leaves_no_zombie(redis_tasks):
    """过期清理与状态回写并发时，状态索引不得留下已删实体的僵尸成员。"""
    repo, task_ids = redis_tasks
    task_id = _unique_id("expire-clobber")
    task_ids.append(task_id)
    client = await repo._get_client()
    overdue = datetime.now(timezone.utc) - timedelta(seconds=120)
    original_expiry_key = repo._expiry_key
    repo._expiry_key = redis_key(f"test:{_unique_id('expire-keys')}:expiry")

    def snapshot(status: TaskStatus) -> Task:
        return _task(task_id, status=status, completed_at=overdue, ttl=1)

    try:
        await repo.save(snapshot(TaskStatus.SUCCESS))
        for index in range(30):
            status = TaskStatus.SUCCESS if index % 2 else TaskStatus.PENDING
            await asyncio.gather(repo.save(snapshot(status)), repo.delete_expired_terminal())

        stored = await repo.get(task_id)
        indexed = {
            status.value
            for status in TaskStatus
            if await client.sismember(repo._status_key(status.value), task_id)
        }
        assert indexed == ({stored.status.value} if stored is not None else set())
    finally:
        await client.delete(repo._expiry_key)
        repo._expiry_key = original_expiry_key


async def test_redis_remove_clears_both_queue_zsets(redis_queue):
    """同一 id 同时挂在两个 zset 时，remove() 不能短路只删一个。"""
    repo = redis_queue
    task_id = _unique_id("remove-both")
    client = await repo._get_client()
    await client.zadd(repo._queue_key, {task_id: 1})
    await client.zadd(repo._delayed_key, {task_id: time.time() + 600})
    await client.hset(repo._delayed_priority_key, task_id, 2)

    assert await repo.remove(task_id) is True

    assert await client.zscore(repo._queue_key, task_id) is None
    assert await client.zscore(repo._delayed_key, task_id) is None
    assert await client.hget(repo._delayed_priority_key, task_id) is None
    assert await repo.size() == 0
    assert not await repo.contains(task_id)
