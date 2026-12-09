"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_v17_redis_storage.py
@Description: v1.7 Redis 幂等提交与结构化查询测试（隔离前缀，不清理整库）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import asyncio
import time
import uuid
from datetime import datetime, timedelta

import pytest
from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask.models.idempotency import IdempotencySubmitStatus
from neotask.models.query import TaskQuery
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.storage.redis import RedisTaskRepository


def _task(task_id, **overrides):
    base = {
        "task_id": task_id,
        "data": {"n": 1},
        "priority": TaskPriority.NORMAL,
        "ttl": 3600,
    }
    base.update(overrides)
    return Task(**base)


async def _submit(repo, task, key, digest, *, max_size=100, expires_in=60):
    return await repo.submit_with_idempotency(
        task,
        max_size,
        idempotency_key=key,
        request_digest=digest,
        expires_at=time.time() + expires_in,
    )


@pytest.fixture
async def redis_repo():
    repo = RedisTaskRepository(TEST_REDIS_URL)
    try:
        try:
            await repo.ensure_ready()
        except Exception:
            pytest.skip("Redis not available")
        yield repo
    finally:
        await repo.close()


class TestRedisIdempotency:
    @skip_if_no_redis
    async def test_created_duplicate_conflict_and_full(self, redis_repo):
        repo = redis_repo
        token = uuid.uuid4().hex
        key = f"v17test-{token}"
        first = _task(f"v17test-{token}-1")
        created = await _submit(repo, first, key, "v1:sha256:aaa")
        try:
            assert created.status == IdempotencySubmitStatus.CREATED
            assert await repo.get(first.task_id) is not None

            duplicate = await _submit(repo, _task(f"v17test-{token}-2"), key, "v1:sha256:aaa")
            assert duplicate.status == IdempotencySubmitStatus.DUPLICATE
            assert duplicate.task_id == first.task_id

            conflict = await _submit(repo, _task(f"v17test-{token}-3"), key, "v1:sha256:bbb")
            assert conflict.status == IdempotencySubmitStatus.CONFLICT

            full_task = _task(f"v17test-{token}-full")
            full = await _submit(repo, full_task, f"{key}-full", "digest", max_size=0)
            assert full.status == IdempotencySubmitStatus.FULL
            assert await repo.get(full_task.task_id) is None
            assert await repo.get_idempotency_record(f"{key}-full") is None
        finally:
            await repo.delete(first.task_id)
            await repo.purge_idempotency_records(time.time() + 5)

    @skip_if_no_redis
    async def test_concurrent_same_key_creates_single_task(self, redis_repo):
        repo = redis_repo
        token = uuid.uuid4().hex
        key = f"v17test-conc-{token}"

        async def submit(index):
            return await _submit(repo, _task(f"v17test-conc-{token}-{index}"), key, "digest")

        results = await asyncio.gather(submit(0), submit(1))
        try:
            statuses = sorted(result.status for result in results)
            assert statuses == [
                IdempotencySubmitStatus.CREATED,
                IdempotencySubmitStatus.DUPLICATE,
            ]
            created_id = next(result.task_id for result in results if result.created)
            duplicated_id = next(result.task_id for result in results if result.duplicate)
            assert created_id == duplicated_id
        finally:
            record = await repo.get_idempotency_record(key)
            if record is not None:
                await repo.delete(record.task_id)
            await repo.purge_idempotency_records(time.time() + 5)


class TestRedisStructuredQuery:
    @skip_if_no_redis
    async def test_terminal_cleanup_removes_index_members(self, redis_repo):
        repo = redis_repo
        token = uuid.uuid4().hex
        tag = f"v17cleanup-{token}"
        task = _task(
            f"v17cleanup-{token}",
            status=TaskStatus.SUCCESS,
            completed_at=datetime.now() - timedelta(seconds=30),
            ttl=1,
            tags=[tag],
        )
        await repo.save(task)
        try:
            deleted = await repo.delete_expired_terminal()
            assert task.task_id in deleted
            assert await repo.query_tasks(TaskQuery(tags=[tag])) == []
        finally:
            await repo.delete(task.task_id)

    @skip_if_no_redis
    async def test_query_pagination_stable_order(self, redis_repo):
        repo = redis_repo
        token = uuid.uuid4().hex
        task_type = f"v17page-{token}"
        same_time = datetime(2026, 12, 9, 12, 0, 0)
        tasks = []
        for suffix in ("b", "a", "d", "c"):
            task = _task(f"v17page-{token}-{suffix}", task_type=task_type)
            task.created_at = same_time
            tasks.append(task)
            await repo.save(task)
        try:
            first = await repo.query_tasks(TaskQuery(task_type=task_type), 2, 0)
            second = await repo.query_tasks(TaskQuery(task_type=task_type), 2, 2)
            assert [task.task_id for task in first] == [
                f"v17page-{token}-a", f"v17page-{token}-b",
            ]
            assert [task.task_id for task in second] == [
                f"v17page-{token}-c", f"v17page-{token}-d",
            ]
        finally:
            for task in tasks:
                await repo.delete(task.task_id)

    @skip_if_no_redis
    async def test_tags_metadata_query_and_count(self, redis_repo):
        repo = redis_repo
        token = uuid.uuid4().hex
        task_type = f"v17q-{token}"
        first = _task(
            f"v17q-{token}-1",
            task_type=task_type,
            batch_id="b1",
            tags=["a", "b"],
            metadata={"k": "v"},
        )
        second = _task(
            f"v17q-{token}-2",
            task_type=task_type,
            batch_id="b1",
            tags=["a"],
            metadata={"k": "v"},
        )
        await repo.save(first)
        await repo.save(second)
        try:
            found = await repo.query_tasks(TaskQuery(task_type=task_type, tags=["a", "b"]))
            assert [task.task_id for task in found] == [first.task_id]
            assert await repo.count_tasks(TaskQuery(task_type=task_type, metadata={"k": "v"})) == 2
            assert await repo.query_tasks(TaskQuery(task_type=task_type, tags=["missing"])) == []
        finally:
            await repo.delete(first.task_id)
            await repo.delete(second.task_id)
