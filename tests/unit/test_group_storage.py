"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_group_storage.py
@Description: task_group 在 Memory / SQLite 的持久化与老库补列测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

import asyncio
import os
import sqlite3
import tempfile

import pytest

from neotask.models.task import Task, TaskPriority
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


def _task(task_id: str, group=None) -> Task:
    return Task(
        task_id=task_id,
        data={"job": task_id},
        priority=TaskPriority.NORMAL,
        group=group,
    )


class TestMemoryGroupStorage:
    @pytest.fixture
    def repo(self):
        return MemoryTaskRepository()

    async def test_group_roundtrip_and_copy(self, repo):
        await repo.save(_task("m-group", "llm"))

        stored = await repo.get("m-group")
        stored.group = "mutated"

        refreshed = await repo.get("m-group")
        assert refreshed.group == "llm"

    async def test_save_if_absent_persists_group(self, repo):
        assert await repo.save_if_absent(_task("m-once", "crawl")) is True

        stored = await repo.get("m-once")
        assert stored.group == "crawl"
        assert await repo.save_if_absent(_task("m-once", "llm")) is False
        assert (await repo.get("m-once")).group == "crawl"


class TestSQLiteGroupStorage:
    @pytest.fixture
    async def repo_path(self):
        db_path = None
        repo = None
        try:
            with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
                db_path = f.name
            repo = SQLiteTaskRepository(db_path)
            await repo._ensure_init()
            yield repo, db_path
        finally:
            if repo:
                await repo.close()
            if db_path and os.path.exists(db_path):
                await asyncio.sleep(0.1)
                try:
                    os.unlink(db_path)
                except PermissionError:
                    pass

    async def test_group_roundtrip_and_column_value(self, repo_path):
        repo, db_path = repo_path
        await repo.save(_task("s-group", "llm"))

        assert (await repo.get("s-group")).group == "llm"

        conn = sqlite3.connect(db_path)
        try:
            row = conn.execute(
                "SELECT task_group FROM tasks WHERE task_id = ?", ("s-group",)
            ).fetchone()
        finally:
            conn.close()
        assert row[0] == "llm"

    async def test_group_survives_reopen(self, repo_path):
        repo, db_path = repo_path
        await repo.save(_task("s-reopen", "crawl"))
        await repo.close()

        reopened = SQLiteTaskRepository(db_path)
        await reopened._ensure_init()
        try:
            assert (await reopened.get("s-reopen")).group == "crawl"
        finally:
            await reopened.close()

    async def test_legacy_table_gains_group_column(self, repo_path):
        repo, db_path = repo_path
        await repo.save(_task("s-legacy", "llm"))
        await repo.close()

        conn = sqlite3.connect(db_path)
        try:
            # v1.7 起 task_group 有查询索引；模拟旧库前先摘掉索引再删列
            conn.execute("DROP INDEX IF EXISTS idx_tasks_group")
            conn.execute("ALTER TABLE tasks DROP COLUMN task_group")
            conn.commit()
        finally:
            conn.close()

        migrated = SQLiteTaskRepository(db_path)
        await migrated._ensure_init()
        try:
            conn = sqlite3.connect(db_path)
            try:
                columns = [
                    row[1]
                    for row in conn.execute("PRAGMA table_info(tasks)")
                ]
            finally:
                conn.close()
            assert "task_group" in columns
            assert (await migrated.get("s-legacy")).group is None
        finally:
            await migrated.close()
