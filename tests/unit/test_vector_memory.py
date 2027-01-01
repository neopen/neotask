"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_vector_memory.py
@Description: v1.14 P2 向量记忆 extras 测试 - 校验、内存后端、作用域/TTL 与 PG SQL 形状
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import asyncio
import importlib.util
import json
import math
import os
import uuid

import pytest

from neotask.contrib.vector_memory import (
    VECTOR_RECORD_ID_MAX_LENGTH,
    InMemoryVectorStore,
    PgVectorMemoryStore,
    normalize_vector,
)


class _AsyncCursorContext:
    def __init__(self, connection):
        self._connection = connection

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def execute(self, sql, params=None):
        self._connection.executed.append((sql, params))

    async def fetchall(self):
        return self._connection.rows

    async def fetchone(self):
        return self._connection.one

    @property
    def rowcount(self):
        return self._connection.rowcount


class _FakeConnection:
    def __init__(self, *, rows=None, one=None, rowcount=0):
        self.executed = []
        self.rows = list(rows or [])
        self.one = one
        self.rowcount = rowcount
        self.closed = False

    def cursor(self):
        return _AsyncCursorContext(self)

    async def close(self):
        self.closed = True


class TestVectorValidation:
    def test_normalize_vector(self):
        assert normalize_vector([1, 2.5]) == (1.0, 2.5)
        assert normalize_vector(x for x in [3, 4]) == (3.0, 4.0)
        with pytest.raises(ValueError):
            normalize_vector([])
        for invalid in (
            "abc",
            b"abc",
            {"a": 1},
            None,
            [True, 1],
            ["1", 2],
            [math.nan, 1],
            [math.inf, 1],
            [0, 0],
        ):
            with pytest.raises(ValueError):
                normalize_vector(invalid)

    def test_pg_store_constructor_validation(self):
        store = PgVectorMemoryStore(
            "postgresql://localhost/db",
            dimension=3,
            table="vector_memory_1",
        )
        assert store._dimension == 3
        with pytest.raises(ValueError):
            PgVectorMemoryStore("", dimension=2)
        with pytest.raises(ValueError):
            PgVectorMemoryStore("dsn", dimension=0)
        with pytest.raises(ValueError):
            PgVectorMemoryStore("dsn", dimension=True)
        with pytest.raises(ValueError):
            PgVectorMemoryStore("dsn", dimension=2, table="bad;drop")
        with pytest.raises(ValueError):
            PgVectorMemoryStore("dsn", dimension=2, table="1bad")

    async def test_pg_missing_driver_hint(self, monkeypatch):
        store = PgVectorMemoryStore("postgresql://localhost/db", dimension=2)

        def missing_driver():
            raise RuntimeError(
                "psycopg is required for PgVectorMemoryStore; "
                'install it with: pip install "neotask[vector-pg]"'
            )

        monkeypatch.setattr(store, "_load_psycopg", missing_driver)
        with pytest.raises(RuntimeError, match=r"neotask\[vector-pg\]"):
            await store.ensure_ready()


class TestInMemoryVectorStore:
    async def test_upsert_search_order_and_min_score(self):
        store = InMemoryVectorStore()
        await store.upsert("a", [1, 0], "alpha", {"kind": "doc"})
        await store.upsert("b", [0, 1], "beta")
        await store.upsert("c", [0.9, 0.1], "gamma", {"n": 3})

        matches = await store.search([1, 0], top_k=2)
        assert [item["id"] for item in matches] == ["a", "c"]
        assert matches[0]["score"] == pytest.approx(1.0)
        assert matches[1]["score"] == pytest.approx(0.9 / math.sqrt(0.82))
        assert matches[0]["text"] == "alpha"
        assert matches[0]["metadata"] == {"kind": "doc"}

        only_a = await store.search([1, 0], top_k=5, min_score=0.999)
        assert [item["id"] for item in only_a] == ["a"]

        await store.upsert("d", [1, 0], "delta")
        tie = await store.search([1, 0], top_k=3)
        assert [item["id"] for item in tie] == ["a", "d", "c"]

    async def test_scope_isolation_delete_count_clear(self):
        store = InMemoryVectorStore()
        await store.upsert("a", [1, 0], "global")
        await store.upsert("a", [0, 1], "session", scope="session:1")
        await store.upsert("b", [0, 1], "session-b", scope="session:1")

        assert await store.count() == 1
        assert await store.count(scope="session:1") == 2
        assert [item["id"] for item in await store.search([1, 0])] == ["a"]
        assert [
            item["id"]
            for item in await store.search([0, 1], scope="session:1", top_k=5)
        ] == ["a", "b"]
        assert await store.search([0, 1], scope="missing") == []

        assert await store.delete("a", scope="wrong") is False
        assert await store.delete("a", scope="session:1") is True
        assert await store.count(scope="session:1") == 1
        assert await store.clear(scope="session:1") == 1
        assert await store.count(scope="session:1") == 0
        assert await store.count() == 1

    async def test_ttl_expiry_and_overwrite(self):
        store = InMemoryVectorStore()
        await store.upsert("temp", [1, 0], "old", metadata={"v": 1}, ttl=0.02)
        await store.upsert("keep", [1, 0], "keep")
        assert await store.count() == 2
        await asyncio.sleep(0.04)
        assert await store.count() == 1
        assert [item["id"] for item in await store.search([1, 0])] == ["keep"]
        assert await store.delete("temp") is False

        await store.upsert("keep", [0, 1], "new", metadata={"v": 2})
        assert await store.count() == 1
        matches = await store.search([0, 1])
        assert matches[0]["text"] == "new"
        assert matches[0]["metadata"] == {"v": 2}

        # 返回的 metadata 为副本，修改不影响存储
        matches[0]["metadata"]["v"] = 99
        assert (await store.search([0, 1]))[0]["metadata"] == {"v": 2}

    async def test_dimension_and_field_validation(self):
        store = InMemoryVectorStore()
        await store.upsert("a", [1, 0])
        with pytest.raises(ValueError, match="dimension mismatch"):
            await store.upsert("b", [1, 0, 0])
        with pytest.raises(ValueError, match="dimension mismatch"):
            await store.search([1, 0, 0])

        with pytest.raises(ValueError):
            await store.upsert("", [1, 0])
        with pytest.raises(ValueError):
            await store.upsert("x" * (VECTOR_RECORD_ID_MAX_LENGTH + 1), [1, 0])
        with pytest.raises(ValueError):
            await store.upsert("x", [1, 0], text=123)
        with pytest.raises(ValueError):
            await store.upsert("x", [1, 0], metadata={"bad": object()})
        with pytest.raises(ValueError):
            await store.upsert("x", [1, 0], ttl=-1)
        with pytest.raises(ValueError):
            await store.upsert("x", [1, 0], scope="")
        with pytest.raises(ValueError):
            await store.search([1, 0], top_k=0)
        with pytest.raises(ValueError):
            await store.search([1, 0], min_score=math.nan)
        with pytest.raises(ValueError):
            await store.count(scope=123)

        # 其余合法边界
        await store.upsert("ok", [2, 0], metadata=None, ttl=0)
        await asyncio.sleep(0.01)
        assert await store.count() == 1


class TestPgVectorMemoryStoreSqlShape:
    async def test_schema_upsert_and_close(self):
        store = PgVectorMemoryStore(
            "postgresql://localhost/db",
            dimension=2,
            table="vector_memory",
        )
        fake = _FakeConnection()
        store._connection = fake

        await store.ensure_ready()
        assert "CREATE EXTENSION IF NOT EXISTS vector" in fake.executed[0][0]
        assert "vector(2)" in fake.executed[1][0]
        assert "PRIMARY KEY (scope, record_id)" in fake.executed[1][0]

        await store.upsert(
            "a",
            [1, 0],
            "alpha",
            {"kind": "doc"},
            scope="s1",
            ttl=60,
        )
        sql, params = fake.executed[-1]
        assert "INSERT INTO vector_memory" in sql
        assert "ON CONFLICT (scope, record_id) DO UPDATE" in sql
        assert params[0] == "s1"
        assert params[1] == "a"
        assert params[2] == "[1.0,0.0]"
        assert params[3] == "alpha"
        assert json.loads(params[4]) == {"kind": "doc"}
        assert isinstance(params[5], float)

        await store.close()
        assert fake.closed is True
        assert store._connection is None
        assert store._ready is False

    async def test_first_operation_initializes_schema(self):
        store = PgVectorMemoryStore(
            "postgresql://localhost/db",
            dimension=2,
            table="vector_memory",
        )
        fake = _FakeConnection(rows=[])
        store._connection = fake

        await store.upsert("a", [1, 0], "alpha", scope="s1")
        assert "CREATE EXTENSION IF NOT EXISTS vector" in fake.executed[0][0]
        assert "CREATE TABLE IF NOT EXISTS vector_memory" in fake.executed[1][0]
        assert "CREATE INDEX IF NOT EXISTS vector_memory_expires_idx" in (
            fake.executed[2][0]
        )
        assert "INSERT INTO vector_memory" in fake.executed[3][0]

        await store.search([1, 0], scope="s1")
        sqls = [sql for sql, _ in fake.executed]
        assert sum(
            sql.startswith("CREATE EXTENSION") for sql in sqls
        ) == 1
        assert sqls[-1].startswith("SELECT")

    async def test_search_params_with_and_without_min_score(self):
        store = PgVectorMemoryStore(
            "postgresql://localhost/db",
            dimension=2,
            table="vector_memory",
        )
        fake = _FakeConnection(
            rows=[
                ("a", 0.9, "alpha", {"kind": "doc"}),
                ("b", 0.7, "beta", '{"kind":"json"}'),
            ]
        )
        store._connection = fake

        results = await store.search(
            [1, 0], top_k=2, scope="s1", min_score=0.5
        )
        assert results == [
            {"id": "a", "score": 0.9, "text": "alpha", "metadata": {"kind": "doc"}},
            {"id": "b", "score": 0.7, "text": "beta", "metadata": {"kind": "json"}},
        ]
        sql, params = fake.executed[-1]
        assert ">= %s" in sql
        assert "ORDER BY embedding <=> %s::vector ASC, record_id ASC LIMIT %s" in sql
        assert len(params) == 7
        assert params[0] == "[1.0,0.0]"
        assert params[1] == "s1"
        assert isinstance(params[2], float)
        assert params[3] == "[1.0,0.0]"
        assert params[4] == 0.5
        assert params[5] == "[1.0,0.0]"
        assert params[6] == 2

        fake.rows = [("a", 1.0, "alpha", None)]
        await store.search([1, 0], top_k=1)
        sql, params = fake.executed[-1]
        assert ">= %s" not in sql
        assert len(params) == 5
        assert params[1] == ""
        assert params[4] == 1

    async def test_delete_count_clear(self):
        store = PgVectorMemoryStore(
            "postgresql://localhost/db",
            dimension=2,
            table="vector_memory",
        )
        fake = _FakeConnection(rowcount=1, one=(3,))
        store._connection = fake

        assert await store.delete("a", scope="s1") is True
        sql, params = fake.executed[-1]
        assert "DELETE FROM vector_memory" in sql
        assert params[0] == "s1" and params[1] == "a"
        assert isinstance(params[2], float)

        assert await store.count(scope="s1") == 3
        sql, params = fake.executed[-1]
        assert "SELECT COUNT(*)" in sql
        assert params[0] == "s1"

        fake.rowcount = 2
        assert await store.clear(scope="s1") == 2
        sql, params = fake.executed[-1]
        assert sql.startswith("DELETE FROM vector_memory")
        assert params == ("s1",)


@pytest.mark.skipif(
    importlib.util.find_spec("psycopg") is None
    or not os.environ.get("NEOTASK_VECTOR_PG_DSN"),
    reason="requires psycopg and NEOTASK_VECTOR_PG_DSN",
)
async def test_pg_vector_store_live_roundtrip():
    dsn = os.environ["NEOTASK_VECTOR_PG_DSN"]
    store = PgVectorMemoryStore(dsn, dimension=3)
    scope = f"pytest:{uuid.uuid4().hex}"
    try:
        await store.ensure_ready()
        await store.upsert(
            "a",
            [1, 0, 0],
            "alpha",
            {"kind": "live"},
            scope=scope,
        )
        await store.upsert("b", [0, 1, 0], "beta", scope=scope)
        matches = await store.search([1, 0, 0], top_k=2, scope=scope)
        assert [item["id"] for item in matches] == ["a", "b"]
        assert matches[0]["score"] == pytest.approx(1.0)
        assert matches[0]["metadata"] == {"kind": "live"}
        assert await store.count(scope=scope) == 2
        assert await store.delete("a", scope=scope) is True
        assert await store.count(scope=scope) == 1
        assert await store.clear(scope=scope) == 1
    finally:
        await store.close()
