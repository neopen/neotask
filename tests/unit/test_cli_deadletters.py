"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cli_deadletters.py
@Description: v1.9 neotask deadletters 命令：事件死信巡检、重放与清理
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import json
import time

import pytest

from neotask.cli.commands.deadletters import main
from neotask.models.config import EventStoreConfig
from neotask.models.event import EventRecord
from neotask.storage.sqlite import SQLiteEventRepository


async def _seed_dead_letter(db_path: str, event_id: str = "evt-1") -> None:
    repo = SQLiteEventRepository(db_path, config=EventStoreConfig(enabled=True))
    await repo.ensure_ready()
    await repo.move_to_dead_letter(
        "worker",
        EventRecord(
            event_id=event_id,
            sequence=1,
            event_type="task.created",
            task_id="task-1",
            timestamp=time.time(),
            data={"hello": "world"},
        ),
        "delivery failed",
    )
    await repo.close()


def _base_args(db_path: str) -> list:
    return ["--storage", "sqlite", "--sqlite-path", db_path]


def test_count_list_status_and_replay(tmp_path, capsys):
    db_path = str(tmp_path / "events.db")
    import asyncio

    asyncio.run(_seed_dead_letter(db_path))

    assert main(["count", *_base_args(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["count"] == 1

    assert main(["list", *_base_args(db_path), "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    entry = listed["entries"][0]
    assert entry["consumer"] == "worker"
    assert entry["event_id"] == "evt-1"
    assert entry["event"]["event_type"] == "task.created"

    assert main(["status", *_base_args(db_path), "--json"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["dead_letters"] == 1
    assert "latest_sequence" in status

    assert main(["replay", "--event-id", "evt-1", *_base_args(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["replayed"] is True

    assert main(["count", *_base_args(db_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["count"] == 0


def test_replay_missing_event_returns_failure(tmp_path, capsys):
    (tmp_path / "events.db").touch()
    db_path = str(tmp_path / "events.db")
    assert main(["replay", "--event-id", "missing", *_base_args(db_path), "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["replayed"] is False


def test_purge_requires_explicit_confirmation(tmp_path):
    db_path = str(tmp_path / "events.db")
    with pytest.raises(SystemExit) as exc:
        main(["purge", *_base_args(db_path)])
    assert exc.value.code == 2


def test_purge_removes_event_dead_letters(tmp_path, capsys):
    db_path = str(tmp_path / "events.db")
    import asyncio

    asyncio.run(_seed_dead_letter(db_path))
    assert main(["purge", *_base_args(db_path), "--yes", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["removed"] == 1


def test_task_dead_letters_require_redis(tmp_path):
    db_path = str(tmp_path / "events.db")
    assert main(["count", "--kind", "task", *_base_args(db_path)]) == 2
