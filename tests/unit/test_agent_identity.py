"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_agent_identity.py
@Description: v1.14 P2 智能体身份元数据测试 - agent_id/agent_version 字段、查询、存储与提交链路
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import sqlite3
import uuid
from datetime import datetime, timezone

import pytest
from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import (
    HelpenXContractAdapter,
    TaskPool,
    TaskPoolConfig,
    TaskPriority,
    TaskStatus,
)
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler
from neotask.common.exceptions import (
    IdempotencyConflictError,
    InvalidTaskFieldError,
)
from neotask.contracts import CONTRACT_VERSION
from neotask.core.explain import build_task_explanation
from neotask.models.idempotency import build_submit_payload
from neotask.models.query import TaskQuery
from neotask.models.task import Task
from neotask.models.task_fields import (
    AGENT_ID_MAX_LENGTH,
    AGENT_VERSION_MAX_LENGTH,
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


async def _exercise_repository_agent(repo, prefix: str) -> None:
    base = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
    tasks = [
        _task(
            f"{prefix}-1",
            agent_id="writer",
            agent_version="1.2.0",
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=1),
        ),
        _task(
            f"{prefix}-2",
            agent_id="writer",
            agent_version="1.3.0",
            status=TaskStatus.PENDING,
            created_at=base.replace(second=2),
        ),
        _task(
            f"{prefix}-3",
            agent_id="reviewer",
            agent_version="1.2.0",
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=3),
        ),
        _task(f"{prefix}-4", created_at=base.replace(second=4)),
    ]
    for task in tasks:
        await repo.save(task)
    try:
        found = await repo.query_tasks(TaskQuery(agent_id="writer"))
        assert [t.task_id for t in found] == [f"{prefix}-2", f"{prefix}-1"]

        found = await repo.query_tasks(
            TaskQuery(agent_id="writer", agent_version="1.2.0")
        )
        assert [t.task_id for t in found] == [f"{prefix}-1"]

        found = await repo.query_tasks(
            TaskQuery(agent_version="1.2.0", status=["success"])
        )
        assert [t.task_id for t in found] == [f"{prefix}-3", f"{prefix}-1"]

        assert await repo.count_tasks(TaskQuery(agent_id="writer")) == 2
        assert await repo.count_tasks(TaskQuery(agent_id="missing")) == 0

        legacy = await repo.query_tasks(TaskQuery(agent_id=""))
        assert [t.task_id for t in legacy] == [f"{prefix}-4"]
        legacy_version = await repo.query_tasks(TaskQuery(agent_version=""))
        assert [t.task_id for t in legacy_version] == [f"{prefix}-4"]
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


class TestAgentIdentityModel:
    def test_task_roundtrip_and_legacy_default(self):
        task = _task("t-agent", agent_id="writer", agent_version="1.2.0")
        payload = task.to_dict()
        assert payload["agent_id"] == "writer"
        assert payload["agent_version"] == "1.2.0"

        restored = Task.from_dict(payload)
        assert restored.agent_id == "writer"
        assert restored.agent_version == "1.2.0"
        clone = task.clone()
        assert clone.agent_id == "writer"
        assert clone.agent_version == "1.2.0"

        legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
        assert legacy.agent_id == ""
        assert legacy.agent_version == ""
        assert _task("no-agent").to_dict()["agent_id"] == ""
        assert _task("no-agent").to_dict()["agent_version"] == ""

    def test_normalize_submission_fields(self):
        fields = normalize_submission_fields()
        assert fields["agent_id"] == ""
        assert fields["agent_version"] == ""

        agent_id = "a" * AGENT_ID_MAX_LENGTH
        version = "1" * AGENT_VERSION_MAX_LENGTH
        normalized = normalize_submission_fields(
            agent_id=agent_id, agent_version=version
        )
        assert normalized["agent_id"] == agent_id
        assert normalized["agent_version"] == version

        # 两个字段可独立提供，供只记录 ID 或版本的上游使用
        only_id = normalize_submission_fields(agent_id="writer")
        assert only_id["agent_id"] == "writer"
        assert only_id["agent_version"] == ""
        only_version = normalize_submission_fields(agent_version="1.2.0")
        assert only_version["agent_id"] == ""
        assert only_version["agent_version"] == "1.2.0"

        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_submission_fields(
                agent_id="a" * (AGENT_ID_MAX_LENGTH + 1)
            )
        assert excinfo.value.field == "agent_id"
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_submission_fields(
                agent_version="1" * (AGENT_VERSION_MAX_LENGTH + 1)
            )
        assert excinfo.value.field == "agent_version"
        with pytest.raises(InvalidTaskFieldError):
            normalize_submission_fields(agent_id=123)  # type: ignore[arg-type]
        with pytest.raises(InvalidTaskFieldError):
            normalize_submission_fields(
                agent_version=1.2  # type: ignore[arg-type]
            )

    def test_query_matches_and_empty(self):
        task = _task("t1", agent_id="writer", agent_version="1.2.0")
        assert not TaskQuery(agent_id="writer").is_empty()
        assert not TaskQuery(agent_version="1.2.0").is_empty()
        assert TaskQuery(agent_id="writer").matches(task)
        assert TaskQuery(agent_version="1.2.0").matches(task)
        assert not TaskQuery(agent_id="reviewer").matches(task)
        assert not TaskQuery(agent_version="1.3.0").matches(task)
        assert not TaskQuery(
            agent_id="writer", agent_version="1.3.0"
        ).matches(task)

        legacy = _task("t2")
        assert TaskQuery(agent_id="").matches(legacy)
        assert TaskQuery(agent_version="").matches(legacy)
        assert not TaskQuery(agent_id="writer").matches(legacy)

    def test_idempotency_digest_agent_optional(self):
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
        empty = build_submit_payload(agent_id="", agent_version="", **base)
        provided = build_submit_payload(
            agent_id="writer", agent_version="1.2.0", **base
        )
        assert "agent_id" not in without
        assert "agent_version" not in without
        assert empty == without
        assert provided["agent_id"] == "writer"
        assert provided["agent_version"] == "1.2.0"
        assert provided != without

    def test_explain_includes_agent_when_present(self):
        kwargs = {
            "queue_state": {"queued": False, "delayed": False},
            "parent_status": None,
            "default_max_retries": 3,
            "default_retry_delay": 1.0,
        }
        assert "agent" not in build_task_explanation(_task("plain"), **kwargs)

        explain = build_task_explanation(
            _task("with-agent", agent_id="writer", agent_version="1.2.0"),
            **kwargs,
        )
        assert explain["agent"] == {
            "agent_id": "writer",
            "agent_version": "1.2.0",
        }
        assert explain["schema_version"] == 1


class TestAgentIdentityStorage:
    async def test_memory_repository(self):
        await _exercise_repository_agent(MemoryTaskRepository(), "mem-a")

    async def test_sqlite_repository(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "agent.db"))
        try:
            await repo.ensure_ready()
            await _exercise_repository_agent(repo, "sql-a")
        finally:
            await repo.close()

    @skip_if_no_redis
    async def test_redis_repository(self, redis_repo):
        token = uuid.uuid4().hex
        await _exercise_repository_agent(redis_repo, f"red-a-{token}")

    async def test_sqlite_persists_and_backfills_legacy_rows(self, tmp_path):
        db_path = str(tmp_path / "legacy-agent.db")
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
                    "legacy-agent",
                    "{}",
                    "success",
                    2,
                    "n1",
                    0,
                    "2026-12-30T12:00:00+00:00",
                    "2026-12-30T12:00:01+00:00",
                    "2026-12-30T12:00:02+00:00",
                ),
            )
            conn.commit()
        finally:
            conn.close()

        repo = SQLiteTaskRepository(db_path)
        try:
            await repo.ensure_ready()
            legacy = await repo.get("legacy-agent")
            assert legacy is not None
            assert legacy.agent_id == ""
            assert legacy.agent_version == ""
            assert [
                t.task_id
                for t in await repo.query_tasks(TaskQuery(agent_id=""))
            ] == ["legacy-agent"]

            await repo.save(
                _task("with-agent", agent_id="writer", agent_version="1.2.0")
            )
            assert [
                t.task_id
                for t in await repo.query_tasks(
                    TaskQuery(agent_id="writer", agent_version="1.2.0")
                )
            ] == ["with-agent"]
        finally:
            await repo.close()

        reopened = SQLiteTaskRepository(db_path)
        try:
            await reopened.ensure_ready()
            loaded = await reopened.get("with-agent")
            assert loaded is not None
            assert loaded.agent_id == "writer"
            assert loaded.agent_version == "1.2.0"
            assert await reopened.count_tasks(TaskQuery(agent_id="writer")) == 1
        finally:
            await reopened.close()


async def _wait_all_done(pool: TaskPool, task_ids) -> None:
    for task_id in task_ids:
        pool.wait_for_result(task_id, timeout=10)


class TestAgentIdentityPoolAndScheduler:
    async def test_pool_submit_list_result_and_explain(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=4),
        )
        try:
            pool.start()
            a = pool.submit(
                {"n": 1}, agent_id="writer", agent_version="1.2.0"
            )
            b = await pool.submit_async(
                {"n": 2}, agent_id="writer", agent_version="1.3.0"
            )
            c = pool.submit({"n": 3}, agent_id="reviewer")
            d = pool.submit({"n": 4})
            await _wait_all_done(pool, [a, b, c, d])

            listed = pool.list_tasks(agent_id="writer")
            assert {item["task_id"] for item in listed} == {a, b}
            assert all(
                item["agent_id"] == "writer" and item["agent_version"]
                for item in listed
            )
            listed_version = await pool.list_tasks_async(
                status="success", agent_id="writer", agent_version="1.2.0"
            )
            assert [item["task_id"] for item in listed_version] == [a]
            assert {
                item["task_id"] for item in pool.list_tasks(agent_version="1.3.0")
            } == {b}
            assert pool.list_tasks(agent_id="missing") == []

            assert pool.get_result(a)["agent_id"] == "writer"
            assert pool.get_result(a)["agent_version"] == "1.2.0"
            assert pool.get_task(c)["agent_id"] == "reviewer"
            assert pool.get_task(c)["agent_version"] == ""
            assert pool.get_task(d)["agent_id"] == ""

            explain = await pool.explain_task_async(a)
            assert explain["agent"] == {
                "agent_id": "writer",
                "agent_version": "1.2.0",
            }
            assert "agent" not in await pool.explain_task_async(d)
        finally:
            pool.shutdown(graceful=False)

    async def test_chain_many_batch_carry_agent_identity(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=4),
        )
        try:
            pool.start()
            chain = await pool.submit_chain_async(
                [
                    {"data": {"i": 1}},
                    {"data": {"i": 2}, "agent_version": "2.0.0"},
                ],
                agent_id="writer",
                agent_version="1.2.0",
            )
            many = await pool.submit_many_async(
                [{"i": 1}, {"i": 2}],
                agent_id="writer",
                agent_version="1.2.0",
            )
            batch = await pool.submit_batch_async(
                [{"i": 1}, {"i": 2}],
                agent_id="writer",
                agent_version="1.2.0",
            )
            await _wait_all_done(pool, [*chain, *many, *batch])

            assert pool.get_task(chain[0])["agent_version"] == "1.2.0"
            assert pool.get_task(chain[1])["agent_version"] == "2.0.0"
            for task_id in [*chain, *many, *batch]:
                task = pool.get_task(task_id)
                assert task["agent_id"] == "writer"
            assert {t["task_id"] for t in pool.list_tasks(agent_id="writer")} == {
                *chain, *many, *batch,
            }
            assert {
                t["task_id"] for t in pool.list_tasks(agent_version="1.2.0")
            } == {chain[0], *many, *batch}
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
                {"n": 1},
                agent_id="writer",
                agent_version="1.2.0",
                idempotency_key="agent-key",
            )
            second = pool.submit(
                {"n": 1},
                agent_id="writer",
                agent_version="1.2.0",
                idempotency_key="agent-key",
            )
            assert first == second
            with pytest.raises(IdempotencyConflictError):
                pool.submit(
                    {"n": 1},
                    agent_id="reviewer",
                    agent_version="1.2.0",
                    idempotency_key="agent-key",
                )

            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await pool.submit_async(
                    {"n": 2},
                    task_id="bad-agent",
                    agent_id="a" * (AGENT_ID_MAX_LENGTH + 1),
                )
            assert excinfo.value.field == "agent_id"
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                await pool.submit_async(
                    {"n": 2},
                    task_id="bad-version",
                    agent_version="v" * (AGENT_VERSION_MAX_LENGTH + 1),
                )
            assert excinfo.value.field == "agent_version"
            assert await pool.get_task_async("bad-agent") is None
            assert await pool.get_task_async("bad-version") is None
        finally:
            pool.shutdown(graceful=False)

    async def test_scheduler_agent_delegation(self):
        async def work(data):
            return data

        scheduler = TaskScheduler(
            executor=work,
            config=SchedulerConfig.memory(),
        )
        try:
            scheduler.start()
            delayed = scheduler.submit_delayed(
                {"n": 1},
                0.01,
                agent_id="writer",
                agent_version="1.2.0",
            )
            direct = scheduler.submit(
                {"n": 2}, agent_id="reviewer", agent_version="1.2.0"
            )
            await scheduler.wait_all_async([delayed, direct], timeout=10)
            assert scheduler.get_task(delayed)["agent_id"] == "writer"
            assert scheduler.get_task(delayed)["agent_version"] == "1.2.0"
            assert [
                item["task_id"]
                for item in scheduler.list_tasks(agent_id="writer")
            ] == [delayed]
            assert {
                item["task_id"]
                for item in scheduler.list_tasks(agent_version="1.2.0")
            } == {delayed, direct}
            assert scheduler.explain_task(delayed)["agent"] == {
                "agent_id": "writer",
                "agent_version": "1.2.0",
            }
        finally:
            scheduler.shutdown(graceful=False)


class TestAgentIdentityContractAdapter:
    async def test_submit_embedded_writes_task_identity_fields(self):
        async def handler(data):
            return {"ok": True}

        pool = TaskPool(executor=handler, config=TaskPoolConfig.memory())
        pool.start()
        try:
            adapter = HelpenXContractAdapter(pool)
            task_id = adapter.submit_embedded(
                "script.analysis",
                {"script": "x"},
                agent_id="penshot",
                agent_version="1.2.3",
            )
            pool.wait_for_result(task_id, timeout=10)
            task = pool.get_task(task_id)
            assert task["agent_id"] == "penshot"
            assert task["agent_version"] == "1.2.3"
            assert {
                item["task_id"]
                for item in pool.list_tasks(
                    agent_id="penshot", agent_version="1.2.3"
                )
            } == {task_id}

            result = adapter.get_agent_result(
                task_id, result_type="script.analysis"
            )
            assert result["agent"] == {
                "agent_id": "penshot",
                "agent_version": "1.2.3",
            }
        finally:
            pool.shutdown(graceful=False)

    async def test_contract_task_keeps_agent_identity(self):
        async def handler(data):
            return {"ok": True}

        pool = TaskPool(executor=handler, config=TaskPoolConfig.memory())
        pool.start()
        try:
            adapter = HelpenXContractAdapter(pool)
            contract_task = {
                "task_id": "task-agent-contract",
                "contract_version": CONTRACT_VERSION,
                "task_type": "script.analysis",
                "task_origin": "NEOFLOW",
                "workflow_id": "wf-1",
                "workflow_run_id": "run-1",
                "node_id": "node-1",
                "task_input": {"script": "x"},
                "required_capabilities": [],
                "priority": 50,
                "timeout_ms": 5000,
                "dispatch_id": "dispatch-1",
                "idempotency_key": "idem-agent-contract",
                "created_at": "2026-12-30T00:00:00Z",
                "agent": {
                    "agent_id": "penshot",
                    "agent_version": "2.0.0",
                },
            }
            task_id = await adapter.submit_task_async(contract_task)
            await pool.wait_for_result_async(task_id, timeout=10)
            task = pool.get_task(task_id)
            assert task["agent_id"] == "penshot"
            assert task["agent_version"] == "2.0.0"
        finally:
            pool.shutdown(graceful=False)
