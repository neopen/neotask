"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_analytics.py
@Description: v1.14 只读 Analytics / 本地质量报表测试（聚合、冷启动、只读与集成）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import pytest

from neotask import EventType, NonRetryableError, TaskPool, TaskPoolConfig, report_cost
from neotask.common.exceptions import EventCursorExpiredError
from neotask.contrib.analytics import build_quality_report
from neotask.models.config import EventStoreConfig, StorageConfig
from neotask.models.event import EventDraft
from neotask.storage.factory import StorageFactory
from neotask.storage.memory import MemoryEventRepository


def _created(task_type="", session_id="", group="") -> dict:
    return {
        "task_type": task_type,
        "session_id": session_id,
        "task_group": group,
        "status": "pending",
    }


def _cost(tokens_in=0, tokens_out=0, api_calls=0, estimated_cost=0.0, currency="USD") -> dict:
    return {
        "tokens_in": tokens_in,
        "tokens_out": tokens_out,
        "api_calls": api_calls,
        "estimated_cost": estimated_cost,
        "currency": currency,
    }


def _make_repo(**config_kwargs) -> MemoryEventRepository:
    return MemoryEventRepository(EventStoreConfig(enabled=True, **config_kwargs))


async def _seed(repo, drafts):
    await repo.ensure_ready()
    return await repo.append(drafts)


class TestQualityReportAggregation:
    async def test_cost_sum_rounds_to_four_decimals(self):
        repo = _make_repo()
        draft = EventDraft
        await _seed(repo, [
            draft(EventType.CREATED, "t1", _created("etl", "s1", "")),
            draft(EventType.COST_REPORTED, "t1", _cost(estimated_cost=0.1)),
            draft(EventType.COST_REPORTED, "t1", _cost(estimated_cost=0.2)),
            draft(EventType.COMPLETED, "t1", {"result": "ok"}),
        ])
        report = await build_quality_report(repo, min_samples=1)
        assert report["overall"]["estimated_cost"] == 0.3
        assert report["by_session"]["s1"]["estimated_cost"] == 0.3

    async def test_aggregates_dimensions_rates_and_costs(self):
        repo = _make_repo()
        draft = EventDraft
        await _seed(repo, [
            draft(EventType.CREATED, "t1", _created("etl", "s1", "g1")),
            draft(EventType.RETRY, "t1", {"manual": False}),
            draft(EventType.COST_REPORTED, "t1", _cost(10, 5, 1, 0.1)),
            draft(
                EventType.COMPLETED,
                "t1",
                {"result": "ok", "cost": _cost(10, 5, 1, 0.1)},
            ),
            draft(EventType.CREATED, "t2", _created("etl", "s1", "g1")),
            draft(EventType.RETRY, "t2", {"manual": False}),
            draft(EventType.RETRY, "t2", {"manual": True}),
            draft(EventType.COST_REPORTED, "t2", _cost(20, 10, 2, 0.2)),
            draft(
                EventType.FAILED,
                "t2",
                {"error": "boom", "cost": _cost(20, 10, 2, 0.2), "reason": None},
            ),
            draft(EventType.CREATED, "t3", _created("etl", "s2", "g2")),
            draft(EventType.COMPLETED, "t3", "ok"),
            draft(EventType.CREATED, "t4", _created("chat", "s1", "g1")),
            draft(EventType.CANCELLED, "t4", {"old_status": "pending"}),
            draft(EventType.CREATED, "t5", _created("", "", "")),
            draft(EventType.CREATED, "t6", _created("chat", "s2", "g2")),
            draft(
                EventType.COMPLETED,
                "t6",
                {"result": "ok", "cost": _cost(7, 3, 1, 0.05)},
            ),
            draft(EventType.CREATED, "t7", _created("chat", "s3", "g3")),
            draft(
                EventType.FAILED,
                "t7",
                {"error": "bad", "cost": _cost(4, 2, 0, 0.02, "EUR")},
            ),
        ])

        report = await build_quality_report(repo, min_samples=3)

        assert report["schema_version"] == 1
        assert report["min_samples"] == 3
        assert report["window"] == {
            "after_sequence": 0,
            "oldest_sequence": 1,
            "latest_sequence": 18,
            "events_scanned": 18,
            "partial": False,
        }

        overall = report["overall"]
        assert overall["task_count"] == 7
        assert overall["completed_count"] == 3
        assert overall["failed_count"] == 2
        assert overall["cancelled_count"] == 1
        assert overall["sample_size"] == 6
        assert overall["terminal_count"] == 6
        assert overall["tasks_with_retry"] == 2
        assert overall["retry_count"] == 3
        assert overall["success_rate"] == pytest.approx(3 / 5)
        assert overall["retry_rate"] == pytest.approx(2 / 6)
        assert overall["cold_start"] is False
        assert overall["tokens_in"] == 41
        assert overall["tokens_out"] == 20
        assert overall["total_tokens"] == 61
        assert overall["api_calls"] == 4
        assert overall["estimated_cost"] == pytest.approx(0.37)
        assert overall["currency"] == "MIXED"

        etl = report["by_task_type"]["etl"]
        assert etl["task_count"] == 3
        assert etl["success_rate"] == pytest.approx(2 / 3)
        assert etl["retry_rate"] == pytest.approx(2 / 3)
        assert etl["tokens_in"] == 30
        assert etl["estimated_cost"] == pytest.approx(0.3)
        assert etl["currency"] == "USD"

        chat = report["by_task_type"]["chat"]
        assert chat["task_count"] == 3
        assert chat["completed_count"] == 1
        assert chat["failed_count"] == 1
        assert chat["cancelled_count"] == 1
        assert chat["success_rate"] == pytest.approx(0.5)
        assert chat["estimated_cost"] == pytest.approx(0.07)
        assert chat["currency"] == "MIXED"

        untyped = report["by_task_type"][""]
        assert untyped["task_count"] == 1
        assert untyped["sample_size"] == 0
        assert untyped["cold_start"] is True
        assert untyped["success_rate"] is None
        assert untyped["retry_rate"] is None

        s1 = report["by_session"]["s1"]
        assert s1["task_count"] == 3
        assert s1["success_rate"] == pytest.approx(0.5)
        assert s1["retry_rate"] == pytest.approx(2 / 3)

        s2 = report["by_session"]["s2"]
        assert s2["task_count"] == 2
        assert s2["sample_size"] == 2
        assert s2["cold_start"] is True
        assert s2["success_rate"] is None
        assert s2["retry_rate"] is None
        assert s2["tokens_in"] == 7

        g1 = report["by_group"]["g1"]
        assert g1["task_count"] == 3
        assert g1["cold_start"] is False
        assert list(report["by_task_type"]) == ["", "chat", "etl"]
        assert list(report["by_session"]) == ["", "s1", "s2", "s3"]
        assert list(report["by_group"]) == ["", "g1", "g2", "g3"]

    async def test_latest_terminal_wins_and_cost_reported_avoids_double_count(self):
        repo = _make_repo()
        draft = EventDraft
        await _seed(repo, [
            draft(EventType.CREATED, "rerun", _created("sync")),
            draft(EventType.RETRY, "rerun", {"manual": True}),
            draft(
                EventType.COMPLETED,
                "rerun",
                {"result": "first", "cost": _cost(1, 1, 0, 1.0)},
            ),
            draft(EventType.RETRY, "rerun", {"manual": True}),
            draft(
                EventType.COMPLETED,
                "rerun",
                {"result": "second", "cost": _cost(2, 2, 0, 2.0)},
            ),
            draft(EventType.CREATED, "flip", _created("sync")),
            draft(EventType.RETRY, "flip", {"manual": True}),
            draft(EventType.COMPLETED, "flip", "ok"),
            draft(EventType.FAILED, "flip", {"error": "later"}),
            draft(EventType.CREATED, "delta", _created("sync")),
            draft(EventType.COST_REPORTED, "delta", _cost(5, 0, 1, 0.5)),
            draft(EventType.RETRY, "delta", {"manual": False}),
            draft(EventType.COST_REPORTED, "delta", _cost(7, 0, 1, 0.7)),
            draft(
                EventType.COMPLETED,
                "delta",
                {"result": "ok", "cost": _cost(7, 0, 1, 0.7)},
            ),
        ])

        report = await build_quality_report(repo, min_samples=2)
        overall = report["overall"]
        assert overall["task_count"] == 3
        assert overall["completed_count"] == 2
        assert overall["failed_count"] == 1
        assert overall["tasks_with_retry"] == 3
        assert overall["retry_count"] == 4
        assert overall["retry_rate"] == pytest.approx(1.0)
        assert overall["success_rate"] == pytest.approx(2 / 3)
        assert overall["tokens_in"] == 14
        assert overall["tokens_out"] == 2
        assert overall["api_calls"] == 2
        assert overall["estimated_cost"] == pytest.approx(3.2)
        assert overall["currency"] == "USD"

    async def test_cold_start_and_empty_store(self):
        repo = _make_repo()
        report = await build_quality_report(repo, min_samples=2)
        assert report["window"] == {
            "after_sequence": 0,
            "oldest_sequence": 0,
            "latest_sequence": 0,
            "events_scanned": 0,
            "partial": False,
        }
        assert report["overall"]["task_count"] == 0
        assert report["overall"]["cold_start"] is True
        assert report["overall"]["success_rate"] is None
        assert report["overall"]["retry_rate"] is None
        assert report["by_task_type"] == {}
        assert report["by_session"] == {}
        assert report["by_group"] == {}

        await _seed(repo, [
            EventDraft(EventType.CREATED, "t1", _created("etl")),
            EventDraft(EventType.COMPLETED, "t1", "ok"),
            EventDraft(EventType.CREATED, "t2", _created("etl")),
            EventDraft(EventType.COMPLETED, "t2", "ok"),
        ])
        cold = await build_quality_report(repo, min_samples=3)
        assert cold["overall"]["sample_size"] == 2
        assert cold["overall"]["cold_start"] is True
        assert cold["overall"]["success_rate"] is None
        assert cold["overall"]["retry_rate"] is None

        ready = await build_quality_report(repo, min_samples=2)
        assert ready["overall"]["cold_start"] is False
        assert ready["overall"]["success_rate"] == pytest.approx(1.0)
        assert ready["overall"]["retry_rate"] == pytest.approx(0.0)

    async def test_invalid_parameters_raise_value_error(self):
        repo = _make_repo()
        for kwargs in (
            {"min_samples": 0},
            {"min_samples": True},
            {"min_samples": "3"},
            {"after_sequence": -1},
            {"after_sequence": True},
            {"batch_size": 0},
            {"batch_size": False},
        ):
            with pytest.raises(ValueError):
                await build_quality_report(repo, **kwargs)


class TestQualityReportWindowAndReadOnly:
    async def test_auto_cursor_skips_pruned_history_and_explicit_expired_raises(self):
        repo = _make_repo()
        draft = EventDraft
        await _seed(repo, [
            draft(EventType.CREATED, "old", _created("etl", "s1", "g1")),
            draft(EventType.COMPLETED, "old", "ok"),
            draft(EventType.CREATED, "new", _created("etl", "s2", "g2")),
            draft(EventType.RETRY, "new", {"manual": False}),
            draft(EventType.COMPLETED, "new", "ok"),
        ])
        assert await repo.purge_task("old") == 2
        assert await repo.oldest_sequence() == 3

        report = await build_quality_report(repo, min_samples=1)
        assert report["window"] == {
            "after_sequence": 2,
            "oldest_sequence": 3,
            "latest_sequence": 5,
            "events_scanned": 3,
            "partial": True,
        }
        assert report["overall"]["task_count"] == 1
        assert report["overall"]["tasks_with_retry"] == 1
        assert list(report["by_session"]) == ["s2"]

        with pytest.raises(EventCursorExpiredError):
            await build_quality_report(repo, min_samples=1, after_sequence=0)

        partial = await build_quality_report(repo, min_samples=1, after_sequence=3)
        assert partial["window"]["after_sequence"] == 3
        assert partial["window"]["events_scanned"] == 2
        assert partial["overall"]["task_count"] == 1
        assert partial["overall"]["completed_count"] == 1

    async def test_report_is_read_only(self):
        repo = _make_repo()
        await _seed(repo, [
            EventDraft(EventType.CREATED, "t1", _created("etl", "s1", "g1")),
            EventDraft(EventType.RETRY, "t1", {"manual": False}),
            EventDraft(EventType.COMPLETED, "t1", "ok"),
        ])
        before_records = [record.to_dict() for record in await repo.list_after(0)]
        before_latest = await repo.latest_sequence()
        before_oldest = await repo.oldest_sequence()
        before_offset = await repo.get_offset("analytics")

        await build_quality_report(repo, min_samples=1)

        assert [record.to_dict() for record in await repo.list_after(0)] == before_records
        assert await repo.latest_sequence() == before_latest
        assert await repo.oldest_sequence() == before_oldest
        assert await repo.get_offset("analytics") == before_offset
        assert await repo.count_dead_letters() == 0


class TestAnalyticsIntegration:
    async def test_task_pool_durable_events_quality_report(self, tmp_path):
        db_path = str(tmp_path / "quality.db")
        attempts = {"flaky": 0}

        async def executor(data):
            report_cost(
                tokens_in=4,
                tokens_out=2,
                api_calls=1,
                estimated_cost=0.1,
                currency="USD",
            )
            if data.get("flaky") and attempts["flaky"] == 0:
                attempts["flaky"] += 1
                raise RuntimeError("retry me")
            if data.get("fail"):
                raise NonRetryableError("bad input")
            return {"ok": True}

        config = TaskPoolConfig.sqlite(db_path)
        config.event_store = EventStoreConfig(enabled=True, prune_interval=0)
        pool = TaskPool(executor=executor, config=config)
        try:
            pool.start()
            t1 = pool.submit(
                {"flaky": True},
                task_type="etl",
                session_id="s1",
                group="g1",
                max_retries=1,
                retry_delay=0.01,
            )
            assert pool.wait_for_result(t1, timeout=10) == {"ok": True}
            t2 = pool.submit(
                {"fail": True},
                task_type="etl",
                session_id="s1",
                group="g1",
                max_retries=0,
            )
            with pytest.raises(Exception, match="bad input"):
                pool.wait_for_result(t2, timeout=10)
            t3 = pool.submit(
                {"flaky": False},
                task_type="chat",
                session_id="s2",
                group="g2",
                max_retries=0,
            )
            assert pool.wait_for_result(t3, timeout=10) == {"ok": True}
        finally:
            pool.shutdown()

        event_repo = StorageFactory.create_event_repository(
            StorageConfig.sqlite(db_path), EventStoreConfig(enabled=True)
        )
        try:
            report = await build_quality_report(event_repo, min_samples=2)
        finally:
            await event_repo.close()

        overall = report["overall"]
        assert overall["task_count"] == 3
        assert overall["completed_count"] == 2
        assert overall["failed_count"] == 1
        assert overall["tasks_with_retry"] == 1
        assert overall["retry_count"] == 1
        assert overall["success_rate"] == pytest.approx(2 / 3)
        assert overall["retry_rate"] == pytest.approx(1 / 3)
        assert overall["cold_start"] is False
        assert overall["tokens_in"] == 16
        assert overall["tokens_out"] == 8
        assert overall["api_calls"] == 4
        assert overall["estimated_cost"] == pytest.approx(0.4)
        assert overall["currency"] == "USD"
        assert list(report["by_task_type"]) == ["chat", "etl"]
        assert report["by_task_type"]["etl"]["task_count"] == 2
        assert report["by_task_type"]["etl"]["sample_size"] == 2
        assert report["by_task_type"]["etl"]["cold_start"] is False
        assert report["by_task_type"]["chat"]["cold_start"] is True
        assert report["by_task_type"]["chat"]["success_rate"] is None
