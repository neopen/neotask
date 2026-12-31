"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cli_events.py
@Description: neotask events 只读命令测试（sqlite 读取、过滤、参数与错误退出码）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/8
"""

import asyncio
import json

import pytest

from neotask.cli.commands import events as events_command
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


def test_reads_events_as_json(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [
        EventDraft(EventType.CREATED, "t1", {"n": 1}),
        EventDraft(EventType.STARTED, "t1", None),
        EventDraft(EventType.COMPLETED, "t2", "done"),
    ])

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path), "--json",
    ])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert [event["event_id"] for event in payload["events"]] == [
        "evt_1", "evt_2", "evt_3",
    ]
    assert payload["count"] == 3
    assert payload["latest_sequence"] == 3


def test_filters_by_task_and_cursor(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [
        EventDraft(EventType.CREATED, "t1", None),
        EventDraft(EventType.STARTED, "t1", None),
        EventDraft(EventType.CREATED, "t2", None),
    ])

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
        "--task-id", "t1", "--after", "1", "--json",
    ])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert [event["event_type"] for event in payload["events"]] == [EventType.STARTED]
    assert payload["latest_sequence"] is None


def test_filters_by_event_type(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [
        EventDraft(EventType.CREATED, "t1", None),
        EventDraft(EventType.PROGRESS, "t1", {"progress": 0.5}),
    ])

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
        "--event-type", EventType.PROGRESS, "--json",
    ])

    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert [event["event_class"] for event in payload["events"]] == ["progress"]


def test_text_output_lists_events(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [EventDraft(EventType.CREATED, "t1", {"n": 1})])

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
    ])

    assert code == 0
    out = capsys.readouterr().out
    assert "latest_sequence: 1" in out
    assert "evt_1" in out
    assert EventType.CREATED in out


def test_empty_store_prints_placeholder(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [])

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
    ])

    assert code == 0
    assert "（无事件）" in capsys.readouterr().out


@pytest.mark.parametrize("argv", [
    ["--storage", "sqlite"],
    ["--storage", "redis"],
    ["--storage", "sqlite", "--sqlite-path", "x.db", "--after", "-1"],
    ["--storage", "sqlite", "--sqlite-path", "x.db", "--limit", "0"],
])
def test_invalid_arguments_exit_with_usage_code(argv):
    with pytest.raises(SystemExit) as excinfo:
        events_command.main(argv)

    assert excinfo.value.code == 2


def test_cursor_expired_returns_dedicated_exit_code(tmp_path, monkeypatch, capsys):
    async def _raise(args, config):
        raise EventCursorExpiredError(0, 5, last_pruned_sequence=4)

    monkeypatch.setattr(events_command, "_read_events", _raise)
    (tmp_path / "events.db").touch()

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(tmp_path / "events.db"),
    ])

    assert code == 3
    assert "游标已过期" in capsys.readouterr().err


def test_read_failure_returns_error_code(tmp_path, monkeypatch, capsys):
    async def _raise(args, config):
        raise RuntimeError("boom")

    monkeypatch.setattr(events_command, "_read_events", _raise)
    (tmp_path / "events.db").touch()

    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(tmp_path / "events.db"),
    ])

    assert code == 1
    assert "事件读取失败" in capsys.readouterr().err


def test_cli_main_dispatches_events_command(tmp_path, capsys):
    path = tmp_path / "events.db"
    seed_events(path, [EventDraft(EventType.CREATED, "t1", None)])

    code = cli_main(["events", "--storage", "sqlite", "--sqlite-path", str(path), "--json"])

    assert code == 0
    assert json.loads(capsys.readouterr().out)["count"] == 1
