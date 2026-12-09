"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_idempotent_storage.py
@Description: v1.7 三后端幂等提交与结构化索引语义测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import asyncio
import sqlite3
import time

from neotask.models.idempotency import (
    IdempotencyRecord,
    IdempotencySubmitStatus,
)
from neotask.models.query import TaskQuery
from neotask.models.task import Task, TaskPriority
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


def _task(task_id, **overrides):
    base = {
        "task_id": task_id,
        "data": {"n": 1},
        "priority": TaskPriority.NORMAL,
        "ttl": 3600,
    }
    base.update(overrides)
    return Task(**base)


class _MemoryPush:
    """可编排成功/失败的内存入队回调"""

    def __init__(self, accepts=True):
        self.accepts = accepts
        self.calls = []

    async def __call__(self, task_id, priority, delay):
        self.calls.append((task_id, priority, delay))
        return self.accepts


async def _submit(repo, task, key, digest, *, max_size=100, expires_in=60, push=None):
    return await repo.submit_with_idempotency(
        task,
        max_size,
        idempotency_key=key,
        request_digest=digest,
        expires_at=time.time() + expires_in,
        push=push,
    )


class TestMemoryIdempotency:
    async def test_created_duplicate_conflict(self):
        repo = MemoryTaskRepository()
        push = _MemoryPush()
        result = await _submit(repo, _task("m-1"), "k1", "v1:sha256:aaa", push=push)
        assert result.status == IdempotencySubmitStatus.CREATED
        assert result.task_id == "m-1"
        assert push.calls == [("m-1", TaskPriority.NORMAL.value, 0.0)]

        duplicate = await _submit(repo, _task("m-2"), "k1", "v1:sha256:aaa", push=push)
        assert duplicate.status == IdempotencySubmitStatus.DUPLICATE
        assert duplicate.task_id == "m-1"
        assert await repo.get("m-2") is None

        conflict = await _submit(repo, _task("m-3"), "k1", "v1:sha256:bbb", push=push)
        assert conflict.status == IdempotencySubmitStatus.CONFLICT
        assert await repo.get("m-3") is None

    async def test_full_leaves_nothing(self):
        repo = MemoryTaskRepository()
        push = _MemoryPush(accepts=False)
        result = await _submit(repo, _task("m-full"), "k-full", "digest", push=push)
        assert result.status == IdempotencySubmitStatus.FULL
        assert await repo.get("m-full") is None
        assert await repo.get_idempotency_record("k-full") is None

    async def test_no_push_callback_treated_as_full(self):
        repo = MemoryTaskRepository()
        result = await _submit(repo, _task("m-nopush"), "k-nopush", "digest")
        assert result.status == IdempotencySubmitStatus.FULL

    async def test_expired_record_is_replaced(self):
        repo = MemoryTaskRepository()
        push = _MemoryPush()
        await _submit(repo, _task("m-old"), "k-exp", "old", push=push)
        # 手动把记录改成已过期
        record = await repo.get_idempotency_record("k-exp")
        await repo.put_idempotency_record(
            IdempotencyRecord(
                record.idempotency_key,
                record.task_id,
                record.request_digest,
                record.created_at,
                time.time() - 1,
            )
        )

        renewed = await _submit(repo, _task("m-new"), "k-exp", "new", push=push)
        assert renewed.status == IdempotencySubmitStatus.CREATED
        current = await repo.get_idempotency_record("k-exp")
        assert current.task_id == "m-new"
        assert current.request_digest == "new"

    async def test_purge_semantics(self):
        repo = MemoryTaskRepository()
        now = time.time()
        await repo.put_idempotency_record(IdempotencyRecord("old", "t1", "d", now - 100, now + 60))
        await repo.put_idempotency_record(
            IdempotencyRecord("expired", "t2", "d", now - 10, now - 1)
        )
        await repo.put_idempotency_record(IdempotencyRecord("fresh", "t3", "d", now, now + 60))
        assert await repo.purge_idempotency_records(before=now - 50) == 1
        assert await repo.purge_idempotency_records() == 1
        assert await repo.get_idempotency_record("fresh") is not None


class TestSQLiteIdempotency:
    async def test_created_duplicate_conflict(self, sqlite_task_repo):
        repo = sqlite_task_repo
        result = await _submit(repo, _task("s-1"), "sk1", "v1:sha256:aaa")
        assert result.status == IdempotencySubmitStatus.CREATED
        assert await repo.get("s-1") is not None

        duplicate = await _submit(repo, _task("s-2"), "sk1", "v1:sha256:aaa")
        assert duplicate.status == IdempotencySubmitStatus.DUPLICATE
        assert duplicate.task_id == "s-1"
        assert await repo.get("s-2") is None

        conflict = await _submit(repo, _task("s-3"), "sk1", "v1:sha256:bbb")
        assert conflict.status == IdempotencySubmitStatus.CONFLICT

    async def test_full_leaves_nothing(self, sqlite_task_repo):
        repo = sqlite_task_repo
        result = await _submit(repo, _task("s-full"), "sk-full", "digest", max_size=0)
        assert result.status == IdempotencySubmitStatus.FULL
        assert await repo.get("s-full") is None
        assert await repo.get_idempotency_record("sk-full") is None

    async def test_concurrent_same_key_creates_single_task(self, sqlite_task_repo):
        repo = sqlite_task_repo

        async def submit(index):
            return await _submit(repo, _task(f"s-conc-{index}"), "sk-conc", "digest")

        results = await asyncio.gather(*(submit(index) for index in range(20)))
        created = [result for result in results if result.created]
        duplicates = [result for result in results if result.duplicate]
        assert len(created) == 1
        assert len(duplicates) == 19
        assert {result.task_id for result in duplicates} == {created[0].task_id}
        assert await repo.count_tasks(TaskQuery()) == 1

    async def test_expired_record_is_replaced(self, sqlite_task_repo):
        repo = sqlite_task_repo
        await _submit(repo, _task("s-old"), "sk-exp", "old", expires_in=-1)
        renewed = await _submit(repo, _task("s-new"), "sk-exp", "new")
        assert renewed.status == IdempotencySubmitStatus.CREATED
        record = await repo.get_idempotency_record("sk-exp")
        assert record.task_id == "s-new"

    async def test_metadata_tags_roundtrip_and_query(self, sqlite_task_repo):
        repo = sqlite_task_repo
        await _submit(
            repo,
            _task(
                "s-rich",
                task_type="etl",
                batch_id="b1",
                tags=["a", "b"],
                metadata={"k": "v", "n": 1},
            ),
            "sk-rich",
            "digest",
            expires_in=-1,
        )
        loaded = await repo.get("s-rich")
        assert loaded.tags == ["a", "b"]
        assert loaded.metadata == {"k": "v", "n": 1}

        assert [
            t.task_id for t in await repo.query_tasks(TaskQuery(task_type="etl", tags=["a", "b"]))
        ] == ["s-rich"]
        assert await repo.count_tasks(TaskQuery(metadata={"n": 1})) == 1
        assert await repo.query_tasks(TaskQuery(tags=["missing"])) == []

    async def test_query_pagination_stable_order(self, sqlite_task_repo):
        from datetime import datetime

        repo = sqlite_task_repo
        same_time = datetime(2026, 12, 9, 12, 0, 0)
        for suffix in ("b", "a", "d", "c"):
            task = _task(f"page-{suffix}", task_type="page")
            task.created_at = same_time
            await repo.save(task)
        first = await repo.query_tasks(TaskQuery(task_type="page"), 2, 0)
        second = await repo.query_tasks(TaskQuery(task_type="page"), 2, 2)
        assert [task.task_id for task in first] == ["page-a", "page-b"]
        assert [task.task_id for task in second] == ["page-c", "page-d"]

    async def test_index_backfill_from_existing_rows(self, sqlite_task_repo):
        repo = sqlite_task_repo
        await _submit(
            repo,
            _task("s-backfill", task_type="legacy", tags=["old"], metadata={"k": "v"}),
            "sk-backfill",
            "digest",
            expires_in=-1,
        )
        db_path = repo.db_path
        await repo.close()

        conn = sqlite3.connect(db_path)
        try:
            conn.execute("DELETE FROM task_tags")
            conn.execute("DELETE FROM task_metadata")
            conn.execute("DELETE FROM neotask_meta WHERE key = 'v17_task_index_backfill'")
            conn.commit()
        finally:
            conn.close()

        reopened = SQLiteTaskRepository(db_path)
        await reopened.ensure_ready()
        try:
            found = await reopened.query_tasks(TaskQuery(tags=["old"]))
            assert [task.task_id for task in found] == ["s-backfill"]
            found = await reopened.query_tasks(TaskQuery(metadata={"k": "v"}))
            assert [task.task_id for task in found] == ["s-backfill"]
        finally:
            await reopened.close()
