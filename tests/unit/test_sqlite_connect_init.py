"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_sqlite_connect_init.py
@Description: SQLite 连接初始化竞态回归：PRAGMA 全部完成前不得发布连接
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/31
"""

import asyncio

import pytest

from neotask.utils import sqlite_compat
from neotask.utils.sqlite_compat import LoopBoundSQLiteConnection


class _FakeCursor:
    async def close(self) -> None:
        pass


class _FakeConn:
    def __init__(self, delay: float, fail_on: str = "") -> None:
        self.row_factory = None
        self.delay = delay
        self.fail_on = fail_on
        self.pragmas: list = []
        self.committed = False
        self.closed = False

    async def execute(self, pragma: str) -> _FakeCursor:
        await asyncio.sleep(self.delay)
        if self.fail_on and pragma == self.fail_on:
            raise RuntimeError("pragma failed")
        self.pragmas.append(pragma)
        return _FakeCursor()

    async def commit(self) -> None:
        self.committed = True

    async def close(self) -> None:
        self.closed = True


async def test_connection_not_published_before_pragmas_complete(monkeypatch):
    created = []

    async def fake_connect(database, **kwargs):
        conn = _FakeConn(0.02)
        created.append(conn)
        return conn

    monkeypatch.setattr(sqlite_compat.aiosqlite, "connect", fake_connect)
    proxy = LoopBoundSQLiteConnection(":memory:")

    pending = asyncio.create_task(proxy._ensure_connection(readonly=False))
    await asyncio.sleep(0.005)
    # 旧实现在执行 PRAGMA 前就发布连接，并发命令会拿到未初始化连接
    assert proxy._write_conn is None

    conn = await pending
    assert proxy._write_conn is conn
    assert conn.pragmas == list(proxy._pragmas)
    assert conn.committed is True


async def test_concurrent_connect_publishes_single_initialized_connection(monkeypatch):
    created = []

    async def fake_connect(database, **kwargs):
        conn = _FakeConn(0.01)
        created.append(conn)
        return conn

    monkeypatch.setattr(sqlite_compat.aiosqlite, "connect", fake_connect)
    proxy = LoopBoundSQLiteConnection(":memory:")

    results = await asyncio.gather(
        proxy._ensure_connection(readonly=False),
        proxy._ensure_connection(readonly=False),
        proxy._ensure_connection(readonly=False),
    )
    published = proxy._write_conn
    assert published is not None
    assert all(result is published for result in results)
    assert published.pragmas == list(proxy._pragmas)
    for conn in created:
        if conn is not published:
            assert conn.closed is True


async def test_pragma_failure_closes_and_does_not_publish(monkeypatch):
    created = []

    async def fake_connect(database, **kwargs):
        conn = _FakeConn(0.0, fail_on="PRAGMA synchronous=NORMAL")
        created.append(conn)
        return conn

    monkeypatch.setattr(sqlite_compat.aiosqlite, "connect", fake_connect)
    proxy = LoopBoundSQLiteConnection(":memory:")

    with pytest.raises(RuntimeError, match="pragma failed"):
        await proxy._ensure_connection(readonly=False)
    assert proxy._write_conn is None
    assert created[0].closed is True
