"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_session.py
@Description: v1.14 Session 维度测试 - session_id 字段/校验/查询/成本聚合、三后端持久化与迁移
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import sqlite3
import uuid
from datetime import datetime, timezone

import pytest
from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler
from neotask.common.exceptions import (
    IdempotencyConflictError,
    InvalidTaskFieldError,
)
from neotask.models.idempotency import build_submit_payload
from neotask.models.query import TaskQuery
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.models.task_fields import (
    SESSION_ID_MAX_LENGTH,
    normalize_submission_fields,
)
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.redis import RedisTaskRepository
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


def _cost(index: int) -> dict:
    return {
        "tokens_in": index * 10,
        "tokens_out": index,
        "api_calls": 1,
        "currency": "USD",
    }


async def _exercise_repository_session(repo, prefix: str) -> None:
    base = datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)
    tasks = [
        _task(
            f"{prefix}-1",
            session_id="s1",
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=1),
            estimated_cost=1.0,
            cost_tracking=_cost(1),
        ),
        _task(
            f"{prefix}-2",
            session_id="s1",
            status=TaskStatus.PENDING,
            created_at=base.replace(second=2),
            estimated_cost=2.0,
            cost_tracking=_cost(2),
        ),
        _task(
            f"{prefix}-3",
            session_id="s2",
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=3),
            estimated_cost=3.0,
            cost_tracking=_cost(3),
        ),
        _task(
            f"{prefix}-4",
            created_at=base.replace(second=4),
            estimated_cost=4.0,
            cost_tracking=_cost(4),
        ),
    ]
    for task in tasks:
        await repo.save(task)
    try:
        found = await repo.query_tasks(TaskQuery(session_id="s1"))
        assert [t.task_id for t in found] == [f"{prefix}-2", f"{prefix}-1"]

        found = await repo.query_tasks(
            TaskQuery(session_id="s1", status=["success"])
        )
        assert [t.task_id for t in found] == [f"{prefix}-1"]
        assert await repo.count_tasks(TaskQuery(session_id="s1")) == 2

        legacy = await repo.query_tasks(TaskQuery(session_id=""))
        assert [t.task_id for t in legacy] == [f"{prefix}-4"]

        total = await repo.cost_summary()
        assert total["task_count"] == 4
        assert total["estimated_cost"] == pytest.approx(10.0)

        summary = await repo.cost_summary(session_id="s1")
        assert summary["task_count"] == 2
        assert summary["tasks_with_cost"] == 2
        assert summary["tokens_in"] == 30
        assert summary["tokens_out"] == 3
        assert summary["api_calls"] == 2
        assert summary["estimated_cost"] == pytest.approx(3.0)
        assert summary["currency"] == "USD"

        empty = await repo.cost_summary(session_id="missing")
        assert empty["task_count"] == 0
        assert empty["tasks_with_cost"] == 0

        subset = await repo.cost_summary(
            [f"{prefix}-1", f"{prefix}-2", f"{prefix}-3"], session_id="s1"
        )
        assert subset["task_count"] == 2
        assert subset["estimated_cost"] == pytest.approx(3.0)
    finally:
        await repo.delete_batch([task.task_id for task in tasks])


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


class TestSessionModel:
    def test_task_roundtrip_and_legacy_default(self):
        task = _task("t-session", session_id="session-1")
        payload = task.to_dict()
        assert payload["session_id"] == "session-1"

        restored = Task.from_dict(payload)
        assert restored.session_id == "session-1"
        assert task.clone().session_id == "session-1"

        legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
        assert legacy.session_id == ""
        assert _task("no-session").to_dict()["session_id"] == ""

    def test_normalize_submission_fields(self):
        fields = normalize_submission_fields()
        assert fields["session_id"] == ""
        assert normalize_submission_fields(session_id="s-1")["session_id"] == "s-1"

        value = "s" * SESSION_ID_MAX_LENGTH
        assert normalize_submission_fields(
            session_id=value
        )["session_id"] == value

        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_submission_fields(
                session_id="s" * (SESSION_ID_MAX_LENGTH + 1)
            )
        assert excinfo.value.field == "session_id"

        with pytest.raises(InvalidTaskFieldError):
            normalize_submission_fields(session_id=123)  # type: ignore[arg-type]

    def test_query_matches_and_empty(self):
        task = _task("t1", session_id="s1")
        assert not TaskQuery(session_id="s1").is_empty()
        assert TaskQuery(session_id="s1").matches(task)
        assert not TaskQuery(session_id="s2").matches(task)

        legacy = _task("t2")
        assert TaskQuery(session_id="").matches(legacy)
        assert not TaskQuery(session_id="s1").matches(legacy)

    def test_idempotency_digest_session_optional(self):
        base = {
            "data": {"a": 1},
            "priority": 2,
            "delay": 0.0,
            "ttl": 3600,
            "task_group": None,
            "parent_task_id": None,
            "task_type": "t",
            "batch_id": "b",
            "tags": [],
            "metadata": {},
            "max_retries": None,
            "retry_delay": None,
            "task_id": None,
        }
        without = build_submit_payload(**base)
        empty = build_submit_payload(session_id="", **base)
        provided = build_submit_payload(session_id="s1", **base)
        assert "session_id" not in without
        assert empty == without
        assert provided["session_id"] == "s1"
        assert provided != without


class TestSessionStorage:
    async def test_memory_repository(self):
        await _exercise_repository_session(MemoryTaskRepository(), "mem-s")

    async def test_sqlite_repository(self, tmp_path):
        db_path = str(tmp_path / "session.db")
        repo = SQLiteTaskRepository(db_path)
        try:
            await repo.ensure_ready()
            await _exercise_repository_session(repo, "sql-s")
        finally:
            await repo.close()

    @skip_if_no_redis
    async def test_redis_repository(self, redis_repo):
        token = uuid.uuid4().hex
        await _exercise_repository_session(redis_repo, f"red-{token}")

    async def test_sqlite_persists_and_backfills_legacy_rows(self, tmp_path):
        db_path = str(tmp_path / "legacy.db")
        conn = sqlite3.connect(db_path)
        try:
            conn.execute(
                "CREATE TABLE tasks ("
                "task_id TEXT PRIMARY KEY, data TEXT NOT NULL, "
                "status TEXT NOT NULL, priority INTEGER NOT NULL, "
                "node_id TEXT NOT NULL, retry_count INTEGER NOT NULL, "
                "ttl INTEGER DEFAULT 3600, created_at TEXT NOT NULL, "
                "started_at TEXT, completed_at TEXT, result TEXT, "
                "error TEXT, progress REAL DEFAULT 0.0, "
                "progress_message TEXT DEFAULT '')"
            )
            conn.execute(
                "INSERT INTO tasks (task_id, data, status, priority, node_id, "
                "retry_count, created_at, started_at, completed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "legacy-session",
                    "{}",
                    "success",
                    2,
                    "n1",
                    0,
                    "2026-12-27T12:00:00+00:00",
                    "2026-12-27T12:00:01+00:00",
                    "2026-12-27T12:00:02+00:00",
                ),
            )
            conn.commit()
        finally:
            conn.close()

        repo = SQLiteTaskRepository(db_path)
        try:
            await repo.ensure_ready()
            legacy = await repo.get("legacy-session")
            assert legacy is not None
            assert legacy.session_id == ""
            assert [
                t.task_id for t in await repo.query_tasks(TaskQuery(session_id=""))
            ] == ["legacy-session"]

            await repo.save(_task("with-session", session_id="s1"))
            assert [
                t.task_id
                for t in await repo.query_tasks(TaskQuery(session_id="s1"))
            ] == ["with-session"]
        finally:
            await repo.close()

        reopened = SQLiteTaskRepository(db_path)
        try:
            await reopened.ensure_ready()
            loaded = await reopened.get("with-session")
            assert loaded is not None
            assert loaded.session_id == "s1"
            summary = await reopened.cost_summary(session_id="s1")
            assert summary["task_count"] == 1
        finally:
            await reopened.close()


async def _wait_all_done(pool: TaskPool, task_ids) -> None:
    for task_id in task_ids:
        pool.wait_for_result(task_id, timeout=10)


class TestSessionPoolAndScheduler:
    async def test_memory_pool_submit_list_cost_and_result_view(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=4),
        )
        try:
            pool.start()
            a = pool.submit({"n": 1}, session_id="s-a")
            b = await pool.submit_async({"n": 2}, session_id="s-a")
            c = pool.submit({"n": 3}, session_id="s-b")
            d = pool.submit({"n": 4})
            await _wait_all_done(pool, [a, b, c, d])

            listed = pool.list_tasks(session_id="s-a")
            assert {item["task_id"] for item in listed} == {a, b}
            assert all(item["session_id"] == "s-a" for item in listed)

            listed_success = await pool.list_tasks_async(
                status="success", session_id="s-a"
            )
            assert {item["task_id"] for item in listed_success} == {a, b}
            assert pool.list_tasks(session_id="missing") == []
            assert pool.get_result(a)["session_id"] == "s-a"
            assert pool.get_task(d)["session_id"] == ""

            assert pool.report_cost(
                a, tokens_in=10, tokens_out=2, api_calls=1,
                estimated_cost=1.0, currency="USD",
            )
            assert pool.report_cost(
                b, tokens_in=20, tokens_out=3, api_calls=1,
                estimated_cost=2.0, currency="USD",
            )
            assert pool.report_cost(
                c, tokens_in=30, tokens_out=4, api_calls=1,
                estimated_cost=3.0, currency="USD",
            )
            summary = pool.get_cost_summary(session_id="s-a")
            assert summary["task_count"] == 2
            assert summary["tasks_with_cost"] == 2
            assert summary["tokens_in"] == 30
            assert summary["tokens_out"] == 5
            assert summary["estimated_cost"] == pytest.approx(3.0)
            assert pool.get_cost_summary()["task_count"] == 4
            assert pool.get_cost_summary(session_id="s-b")["task_count"] == 1
        finally:
            pool.shutdown(graceful=False)

    async def test_sqlite_pool_session_roundtrip(self, tmp_path):
        async def work(data):
            return data

        db_path = str(tmp_path / "pool-session.db")
        config = TaskPoolConfig.sqlite(db_path)
        config.worker_concurrency = 2
        pool = TaskPool(executor=work, config=config)
        try:
            pool.start()
            task_id = pool.submit({"n": 1}, session_id="sql-s1")
            other = pool.submit({"n": 2}, session_id="sql-s2")
            await _wait_all_done(pool, [task_id, other])
            listed = pool.list_tasks(session_id="sql-s1")
            assert [item["task_id"] for item in listed] == [task_id]
            assert listed[0]["session_id"] == "sql-s1"
            assert pool.report_cost(task_id, tokens_in=7, estimated_cost=0.5)
            summary = pool.get_cost_summary(session_id="sql-s1")
            assert summary["task_count"] == 1
            assert summary["tokens_in"] == 7
            assert summary["estimated_cost"] == pytest.approx(0.5)
        finally:
            pool.shutdown(graceful=False)

    async def test_batch_chain_many_carry_session(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=4),
        )
        try:
            pool.start()
            chain = await pool.submit_chain_async(
                [{"data": {"i": 1}}, {"data": {"i": 2}}],
                session_id="chain-s",
            )
            many = await pool.submit_many_async(
                [{"i": 1}, {"i": 2}], session_id="many-s"
            )
            batch = await pool.submit_batch_async(
                [{"i": 1}, {"i": 2}], session_id="batch-s"
            )
            await _wait_all_done(pool, [*chain, *many, *batch])

            for task_id in chain:
                assert pool.get_task(task_id)["session_id"] == "chain-s"
            assert {t["task_id"] for t in pool.list_tasks(session_id="chain-s")} == set(chain)
            assert {t["task_id"] for t in pool.list_tasks(session_id="many-s")} == set(many)
            assert {t["task_id"] for t in pool.list_tasks(session_id="batch-s")} == set(batch)
        finally:
            pool.shutdown(graceful=False)

    async def test_idempotency_and_validation(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=2),
        )
        try:
            pool.start()
            first = pool.submit(
                {"n": 1}, session_id="idem-s", idempotency_key="session-key"
            )
            second = pool.submit(
                {"n": 1}, session_id="idem-s", idempotency_key="session-key"
            )
            assert first == second
            with pytest.raises(IdempotencyConflictError):
                pool.submit(
                    {"n": 1}, session_id="other-s", idempotency_key="session-key"
                )

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await pool.submit_async(
                    {"n": 2},
                    task_id="bad-session",
                    session_id="s" * (SESSION_ID_MAX_LENGTH + 1),
                )
            assert excinfo.value.field == "session_id"
            assert await pool.get_task_async("bad-session") is None
        finally:
            pool.shutdown(graceful=False)

    async def test_scheduler_session_delegation(self):
        async def work(data):
            return data

        scheduler = TaskScheduler(
            executor=work,
            config=SchedulerConfig.memory(),
        )
        try:
            scheduler.start()
            task_id = scheduler.submit_delayed(
                {"n": 1}, 0, session_id="sched-s"
            )
            scheduler.wait_for_result(task_id, timeout=10)
            assert scheduler.get_task(task_id)["session_id"] == "sched-s"
            listed = scheduler.list_tasks(session_id="sched-s")
            assert [item["task_id"] for item in listed] == [task_id]
            assert scheduler.report_cost(
                task_id, tokens_in=3, estimated_cost=0.25
            )
            summary = scheduler.get_cost_summary(session_id="sched-s")
            assert summary["task_count"] == 1
            assert summary["tokens_in"] == 3
            assert summary["estimated_cost"] == pytest.approx(0.25)
        finally:
            scheduler.shutdown(graceful=False)
