"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_cli_missing_sqlite.py
@Description: 只读 / 离线 CLI 遇到不存在的 SQLite 路径时必须报错且不新建空库
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/31
"""

from neotask.cli.commands import analytics as analytics_command
from neotask.cli.commands import deadletters as deadletters_command
from neotask.cli.commands import diagnose as diagnose_command
from neotask.cli.commands import events as events_command


def test_events_missing_sqlite_fails_without_creating_file(tmp_path, capsys):
    path = tmp_path / "missing-events.db"
    code = events_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path), "--json",
    ])
    assert code == 1
    assert not path.exists()
    assert "SQLite 数据库不存在" in capsys.readouterr().err


def test_analytics_missing_sqlite_fails_without_creating_file(tmp_path, capsys):
    path = tmp_path / "missing-analytics.db"
    code = analytics_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path), "--json",
    ])
    assert code == 1
    assert not path.exists()
    assert "SQLite 数据库不存在" in capsys.readouterr().err


def test_deadletters_missing_sqlite_fails_without_creating_file(tmp_path, capsys):
    path = tmp_path / "missing-deadletters.db"
    code = deadletters_command.main([
        "list", "--storage", "sqlite", "--sqlite-path", str(path), "--json",
    ])
    assert code == 1
    assert not path.exists()
    assert "SQLite 数据库不存在" in capsys.readouterr().err


def test_diagnose_missing_sqlite_fails_without_creating_file(tmp_path, capsys):
    path = tmp_path / "missing-diagnose.db"
    code = diagnose_command.main([
        "--storage", "sqlite", "--sqlite-path", str(path),
    ])
    assert code == 1
    assert not path.exists()
    assert "SQLite 数据库不存在" in capsys.readouterr().err
