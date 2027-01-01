"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cli_analytics.py
@Description: neotask analytics 只读质量报表 CLI 测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/27
"""

import asyncio
import json

import pytest

from neotask.cli.commands import analytics as analytics_command
from neotask.cli.main import main as cli_main
from neotask.common.constants import EventType
from neotask.common.exceptions import EventCursorExpiredError
from neotask.models.config import EventStoreConfig, StorageConfig
from neotask.models.event import EventDraft
from neotask.storage.factory import StorageFactory


def seed_events(path, drafts):
    async def _seed():
        repository = StorageFactory.create_event_repository(
            StorageConfig.sqlite(str(path)), EventStoreConfig(enabled=True)
        )
        await repository.ensure_ready()
        try:
            return await repository.append(drafts)
        finally:
            await repository.close()

    return asyncio.run(_seed())


def _sample_drafts():
    return [
        EventDraft(
            EventType.CREATED,
            "t1",
            {"task_type": "etl", "session_id": "s1", "task_group": "g1"},
        ),
        EventDraft(EventType.RETRY, "t1", {"manual": False}),
        EventDraft(
            EventType.COST_REPORTED,
            "t1",
            {
                "tokens_in": 10,
                "tokens_out": 5,
                "api_calls": 1,
                "estimated_cost": 0.2,
                "currency": "USD",
            },
        ),
        EventDraft(
            EventType.COMPLETED,
            "t1",
            {
                "result": "ok",
                "cost": {
                    "tokens_in": 10,
                    "tokens_out": 5,
                    "api_calls": 1,
                    "estimated_cost": 0.2,
                    "currency": "USD",
                },
            },
        ),
        EventDraft(
            EventType.CREATED,
            "t2",
            {"task_type": "chat", "session_id": "s2", "task_group": "g2"},
        ),
        EventDraft(EventType.FAILED, "t2", {"error": "boom", "cost": None}),
    ]


def test_analytics_json_output(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, _sample_drafts())

    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
        "--min-samples", "1", "--json",
    ])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema_version"] == 1
    assert payload["min_samples"] == 1
    assert payload["window"]["events_scanned"] == 6
    assert payload["overall"]["completed_count"] == 1
    assert payload["overall"]["failed_count"] == 1
    assert payload["overall"]["success_rate"] == pytest.approx(0.5)
    assert payload["overall"]["retry_rate"] == pytest.approx(0.5)
    assert payload["overall"]["tokens_in"] == 10
    assert payload["by_task_type"]["etl"]["task_count"] == 1
    assert payload["by_session"]["s2"]["failed_count"] == 1
    assert payload["by_group"]["g1"]["estimated_cost"] == pytest.approx(0.2)


def test_analytics_text_output(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, _sample_drafts())

    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
        "--min-samples", "2",
    ])

    assert code == 0
    out = capsys.readouterr().out
    assert "NeoTask quality report" in out
    assert "min_samples: 2" in out
    assert "overall:" in out
    assert "by_task_type:" in out
    assert "etl:" in out
    assert "chat:" in out
    assert "cold_start=yes" in out
    assert "success=-" in out


def test_analytics_empty_store(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [])

    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
    ])

    assert code == 0
    out = capsys.readouterr().out
    assert "events_scanned=0" in out
    assert "by_task_type:\n  (none)" in out


@pytest.mark.parametrize("argv", [
    ["--storage", "sqlite"],
    ["--storage", "redis"],
    ["--storage", "sqlite", "--sqlite-path", "x.db", "--min-samples", "0"],
    ["--storage", "sqlite", "--sqlite-path", "x.db", "--after", "-1"],
])
def test_invalid_arguments_exit_with_usage_code(argv):
    with pytest.raises(SystemExit) as excinfo:
        analytics_command.main(argv)

    assert excinfo.value.code == 2


def test_cursor_expired_returns_dedicated_exit_code(tmp_path, monkeypatch, capsys):
    async def _raise(args, config):
        raise EventCursorExpiredError(0, 5, last_pruned_sequence=4)

    monkeypatch.setattr(analytics_command, "_read_report", _raise)
    (tmp_path / "events.db").touch()

    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(tmp_path / "events.db"),
    ])

    assert code == 3
    assert "游标已过期" in capsys.readouterr().err


def test_read_failure_returns_error_code(tmp_path, monkeypatch, capsys):
    async def _raise(args, config):
        raise RuntimeError("boom")

    monkeypatch.setattr(analytics_command, "_read_report", _raise)
    (tmp_path / "events.db").touch()

    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(tmp_path / "events.db"),
    ])

    assert code == 1
    assert "质量报表生成失败" in capsys.readouterr().err


def test_cli_main_dispatches_analytics_command(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, _sample_drafts())

    code = cli_main([
        "analytics", "--storage", "sqlite", "--sqlite-path", str(path),
        "--min-samples", "1", "--json",
    ])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["overall"]["task_count"] == 2
