"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_evaluation.py
@Description: v1.14 Evals 写读链路测试 - 校验/字段/三后端持久化与汇总/事件/explain/Pool/Scheduler
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import asyncio
import sqlite3
import uuid
from datetime import datetime, timezone

import pytest
from fixtures.test_redis import TEST_REDIS_URL, skip_if_no_redis

from neotask import EventType, TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import SchedulerConfig, TaskScheduler
from neotask.common.exceptions import InvalidTaskFieldError
from neotask.models.evaluation import (
    EVALUATION_EVALUATOR_MAX_LENGTH,
    EVALUATION_LABEL_MAX_COUNT,
    EVALUATION_LABEL_MAX_LENGTH,
    normalize_evaluation,
)
from neotask.models.task import Task, TaskPriority, TaskStatus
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


def _event_type(event):
    event_type = event.event_type
    return event_type.value if hasattr(event_type, "value") else event_type


async def _wait_for(predicate, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(0.01)


async def _exercise_repository_evaluation(repo, prefix: str) -> None:
    base = datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)
    s1 = f"{prefix}-s1"
    s2 = f"{prefix}-s2"
    tasks = [
        _task(
            f"{prefix}-1",
            session_id=s1,
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=1),
            evaluation={
                "score": 1.0,
                "labels": ["pass"],
                "evaluator": "judge-a",
            },
        ),
        _task(
            f"{prefix}-2",
            session_id=s1,
            status=TaskStatus.FAILED,
            created_at=base.replace(second=2),
            evaluation={
                "score": 0.5,
                "labels": ["pass", "review"],
                "evaluator": "judge-b",
            },
        ),
        _task(
            f"{prefix}-3",
            session_id=s2,
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=3),
            evaluation={"score": -1.0, "labels": [], "evaluator": ""},
        ),
        _task(
            f"{prefix}-4",
            status=TaskStatus.SUCCESS,
            created_at=base.replace(second=4),
        ),
    ]
    for task in tasks:
        await repo.save(task)
    try:
        all_ids = [task.task_id for task in tasks]
        total = await repo.evaluation_summary(all_ids)
        assert total["task_count"] == 4
        assert total["evaluated_count"] == 3
        assert total["average_score"] == pytest.approx((1.0 + 0.5 - 1.0) / 3)
        assert total["min_score"] == -1.0
        assert total["max_score"] == 1.0
        assert total["label_counts"] == {"pass": 2, "review": 1}
        assert total["evaluator_counts"] == {"judge-a": 1, "judge-b": 1}

        s1_summary = await repo.evaluation_summary(session_id=s1)
        assert s1_summary["task_count"] == 2
        assert s1_summary["evaluated_count"] == 2
        assert s1_summary["average_score"] == pytest.approx(0.75)
        assert s1_summary["min_score"] == 0.5
        assert s1_summary["max_score"] == 1.0
        assert s1_summary["label_counts"] == {"pass": 2, "review": 1}
        assert s1_summary["evaluator_counts"] == {"judge-a": 1, "judge-b": 1}

        intersection = await repo.evaluation_summary(
            [f"{prefix}-1", f"{prefix}-2", f"{prefix}-3"], session_id=s1
        )
        assert intersection["task_count"] == 2
        assert intersection["evaluated_count"] == 2

        none = await repo.evaluation_summary([f"{prefix}-4"])
        assert none == {
            "task_count": 1,
            "evaluated_count": 0,
            "average_score": None,
            "min_score": None,
            "max_score": None,
            "label_counts": {},
            "evaluator_counts": {},
        }
        missing = await repo.evaluation_summary(session_id=f"{prefix}-missing")
        assert missing["task_count"] == 0
        assert missing["evaluated_count"] == 0

        updated = await repo.get(f"{prefix}-1")
        assert updated is not None
        assert updated.evaluation == {
            "score": 1.0,
            "labels": ["pass"],
            "evaluator": "judge-a",
        }
        updated.evaluation = {
            "score": 0.9,
            "labels": ["pass", "final"],
            "evaluator": "judge-a",
        }
        assert await repo.save_fields(updated, ("evaluation",)) is True
        reloaded = await repo.get(f"{prefix}-1")
        assert reloaded is not None
        assert reloaded.evaluation == {
            "score": 0.9,
            "labels": ["pass", "final"],
            "evaluator": "judge-a",
        }
        after_update = await repo.evaluation_summary(session_id=s1)
        assert after_update["average_score"] == pytest.approx((0.9 + 0.5) / 2)
        assert after_update["label_counts"] == {
            "final": 1,
            "pass": 2,
            "review": 1,
        }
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


class TestEvaluationNormalize:
    def test_valid_payload(self):
        result = normalize_evaluation(
            0.75,
            labels=[" pass ", "review", "pass", ""],
            evaluator=" judge ",
        )
        assert result == {
            "score": 0.75,
            "labels": ["pass", "review"],
            "evaluator": "judge",
        }
        assert normalize_evaluation(3) == {
            "score": 3.0,
            "labels": [],
            "evaluator": "",
        }

    @pytest.mark.parametrize(
        "score", [True, False, "0.5", None, float("nan"), float("inf"), -float("inf")]
    )
    def test_invalid_score(self, score):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_evaluation(score)
        assert excinfo.value.field == "evaluation"

    def test_invalid_labels_and_evaluator(self):
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(1.0, labels="pass")
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(1.0, labels=[1])
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(
                1.0, labels=["x" * (EVALUATION_LABEL_MAX_LENGTH + 1)]
            )
        too_many = [f"l{i}" for i in range(EVALUATION_LABEL_MAX_COUNT + 1)]
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(1.0, labels=too_many)
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(1.0, evaluator=1)
        with pytest.raises(InvalidTaskFieldError):
            normalize_evaluation(
                1.0, evaluator="e" * (EVALUATION_EVALUATOR_MAX_LENGTH + 1)
            )


class TestEvaluationModel:
    def test_task_roundtrip_and_legacy_default(self):
        evaluation = {"score": 0.8, "labels": ["pass"], "evaluator": "judge"}
        task = _task("t-eval", evaluation=evaluation)
        payload = task.to_dict()
        assert payload["evaluation"] == evaluation

        restored = Task.from_dict(payload)
        assert restored.evaluation == evaluation
        cloned = task.clone()
        assert cloned.evaluation == evaluation
        cloned.evaluation["labels"].append("changed")
        assert task.evaluation is not None
        assert task.evaluation["labels"] == ["pass"]

        legacy = Task.from_dict({"task_id": "legacy", "data": "{}"})
        assert legacy.evaluation is None
        assert _task("no-eval").to_dict()["evaluation"] is None


class TestEvaluationStorage:
    async def test_memory_repository(self):
        await _exercise_repository_evaluation(
            MemoryTaskRepository(), "mem-eval"
        )

    async def test_sqlite_repository(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "evaluation.db"))
        try:
            await repo.ensure_ready()
            await _exercise_repository_evaluation(repo, "sql-eval")
        finally:
            await repo.close()

    @skip_if_no_redis
    async def test_redis_repository(self, redis_repo):
        await _exercise_repository_evaluation(
            redis_repo, f"red-eval-{uuid.uuid4().hex}"
        )

    async def test_sqlite_legacy_database_adds_evaluation_column(self, tmp_path):
        db_path = str(tmp_path / "legacy_eval.db")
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
                "retry_count, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "legacy-eval",
                    "{}",
                    "success",
                    2,
                    "n1",
                    0,
                    "2026-12-27T12:00:00+00:00",
                ),
            )
            conn.commit()
        finally:
            conn.close()

        repo = SQLiteTaskRepository(db_path)
        try:
            await repo.ensure_ready()
            legacy = await repo.get("legacy-eval")
            assert legacy is not None
            assert legacy.evaluation is None
            assert (await repo.evaluation_summary())["evaluated_count"] == 0

            legacy.evaluation = {
                "score": 0.25,
                "labels": ["review"],
                "evaluator": "judge",
            }
            assert await repo.save_fields(legacy, ("evaluation",)) is True
            summary = await repo.evaluation_summary()
            assert summary["task_count"] == 1
            assert summary["evaluated_count"] == 1
            assert summary["average_score"] == pytest.approx(0.25)
            assert summary["label_counts"] == {"review": 1}
            assert summary["evaluator_counts"] == {"judge": 1}
        finally:
            await repo.close()


class TestEvaluationPoolAndScheduler:
    async def test_pool_report_overwrite_events_summary_and_views(self):
        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig(worker_concurrency=2),
        )
        events = []
        pool.event_bus.subscribe_global(lambda event: events.append(event))
        pool.start()
        try:
            a = pool.submit({"i": 1}, session_id="s1")
            b = pool.submit({"i": 2}, session_id="s1")
            c = pool.submit({"i": 3}, session_id="s2")
            await pool.wait_all_async([a, b, c], timeout=10)

            first = pool.report_evaluation(
                a, 0.8, labels=[" pass ", "review", "pass"], evaluator=" judge "
            )
            assert first is True
            second = pool.report_evaluation(
                a, 0.4, labels=["fail"], evaluator="judge-2"
            )
            assert second is True
            assert await pool.report_evaluation_async(
                b, 0.6, labels=["pass"], evaluator="judge"
            ) is True
            await _wait_for(
                lambda: sum(
                    1 for e in events
                    if _event_type(e) == EventType.EVALUATION_REPORTED
                ) == 3
            )

            eval_events = [
                e for e in events
                if _event_type(e) == EventType.EVALUATION_REPORTED
            ]
            assert [e.data for e in eval_events] == [
                {"score": 0.8, "labels": ["pass", "review"], "evaluator": "judge"},
                {"score": 0.4, "labels": ["fail"], "evaluator": "judge-2"},
                {"score": 0.6, "labels": ["pass"], "evaluator": "judge"},
            ]

            assert pool.get_task(a)["evaluation"] == {
                "score": 0.4,
                "labels": ["fail"],
                "evaluator": "judge-2",
            }
            assert pool.get_result(a)["evaluation"] == {
                "score": 0.4,
                "labels": ["fail"],
                "evaluator": "judge-2",
            }
            assert pool.get_result(c)["evaluation"] is None

            summary = pool.get_evaluation_summary()
            assert summary["task_count"] == 3
            assert summary["evaluated_count"] == 2
            assert summary["average_score"] == pytest.approx(0.5)
            assert summary["min_score"] == 0.4
            assert summary["max_score"] == 0.6
            assert summary["label_counts"] == {"fail": 1, "pass": 1}
            assert summary["evaluator_counts"] == {"judge": 1, "judge-2": 1}

            assert pool.get_evaluation_summary(session_id="s1")[
                "evaluated_count"
            ] == 2
            assert pool.get_evaluation_summary(session_id="s2") == {
                "task_count": 1,
                "evaluated_count": 0,
                "average_score": None,
                "min_score": None,
                "max_score": None,
                "label_counts": {},
                "evaluator_counts": {},
            }
            subset = await pool.get_evaluation_summary_async(
                [a, c], session_id="s1"
            )
            assert subset["task_count"] == 1
            assert subset["evaluated_count"] == 1
            assert subset["average_score"] == pytest.approx(0.4)

            explain = pool.explain_task(a)
            assert explain["schema_version"] == 1
            assert explain["evaluation"] == {
                "score": 0.4,
                "labels": ["fail"],
                "evaluator": "judge-2",
            }
            assert "evaluation" not in pool.explain_task(c)

            assert pool.report_evaluation("missing", 1.0) is False
            before = len(
                [e for e in events if _event_type(e) == EventType.EVALUATION_REPORTED]
            )
            for kwargs in (
                {"score": float("nan")},
                {"score": True},
                {"score": 1.0, "labels": "pass"},
                {"score": 1.0, "evaluator": 123},
            ):
                with pytest.raises(InvalidTaskFieldError):
                    pool.report_evaluation(a, **kwargs)
            await asyncio.sleep(0.05)
            after = len(
                [e for e in events if _event_type(e) == EventType.EVALUATION_REPORTED]
            )
            assert after == before
            assert pool.get_task(a)["evaluation"]["score"] == 0.4
        finally:
            pool.shutdown(graceful=False)

    async def test_sqlite_pool_persists_evaluation(self, tmp_path):
        db_path = str(tmp_path / "pool_eval.db")

        async def work(data):
            return data

        pool = TaskPool(
            executor=work,
            config=TaskPoolConfig.sqlite(db_path),
        )
        pool.start()
        try:
            task_id = pool.submit({"i": 1}, session_id="eval-s")
            pool.wait_all([task_id], timeout=10)
            assert pool.report_evaluation(
                task_id, 0.9, labels=["pass"], evaluator="rubric"
            ) is True
            assert pool.get_task(task_id)["evaluation"]["score"] == 0.9
        finally:
            pool.shutdown(graceful=True, timeout=30)

        reopened = TaskPool(
            executor=work,
            config=TaskPoolConfig.sqlite(db_path),
        )
        reopened.start()
        try:
            task = reopened.get_task(task_id)
            assert task["evaluation"] == {
                "score": 0.9,
                "labels": ["pass"],
                "evaluator": "rubric",
            }
            summary = reopened.get_evaluation_summary(session_id="eval-s")
            assert summary["evaluated_count"] == 1
            assert summary["average_score"] == pytest.approx(0.9)
            assert summary["label_counts"] == {"pass": 1}
            assert summary["evaluator_counts"] == {"rubric": 1}
            assert reopened.explain_task(task_id)["evaluation"]["score"] == 0.9
        finally:
            reopened.shutdown(graceful=True, timeout=30)

    async def test_scheduler_forwards_evaluation_api(self):
        async def work(data):
            return data

        scheduler = TaskScheduler(
            executor=work,
            config=SchedulerConfig.memory(),
        )
        events = []
        scheduler.event_bus.subscribe_global(lambda event: events.append(event))
        scheduler.start()
        try:
            task_id = scheduler.submit({"i": 1}, session_id="sched-eval")
            scheduler.wait_for_result(task_id, timeout=10)
            assert scheduler.report_evaluation(
                task_id, 1.0, labels=["pass"], evaluator="sched-judge"
            ) is True
            await _wait_for(
                lambda: any(
                    _event_type(e) == EventType.EVALUATION_REPORTED
                    for e in events
                )
            )
            assert scheduler.get_task(task_id)["evaluation"] == {
                "score": 1.0,
                "labels": ["pass"],
                "evaluator": "sched-judge",
            }
            summary = scheduler.get_evaluation_summary(
                session_id="sched-eval"
            )
            assert summary["task_count"] == 1
            assert summary["evaluated_count"] == 1
            assert summary["average_score"] == pytest.approx(1.0)
            assert (
                await scheduler.get_evaluation_summary_async()
            )["evaluated_count"] == 1
        finally:
            scheduler.shutdown(graceful=False)
