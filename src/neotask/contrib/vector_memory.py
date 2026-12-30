"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: vector_memory.py
@Description: v1.14 P2 向量记忆 extras - 可选向量存储端口、内存后端与 Postgres/pgvector 后端
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/30
"""

import asyncio
import json
import math
import re
import time
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from typing import Any, Dict, List, Optional, Tuple

__all__ = [
    "VECTOR_RECORD_ID_MAX_LENGTH",
    "InMemoryVectorStore",
    "PgVectorMemoryStore",
    "VectorMemoryStore",
    "normalize_vector",
]

VECTOR_RECORD_ID_MAX_LENGTH = 256
_TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _normalize_scope(scope: Optional[str]) -> str:
    if scope is None:
        return ""
    if not isinstance(scope, str) or not scope:
        raise ValueError("scope must be a non-empty string or None")
    return scope


def _validate_record_id(record_id: Any) -> str:
    if not isinstance(record_id, str) or not record_id.strip():
        raise ValueError("record_id must be a non-empty string")
    if len(record_id) > VECTOR_RECORD_ID_MAX_LENGTH:
        raise ValueError(
            f"record_id must be at most {VECTOR_RECORD_ID_MAX_LENGTH} characters"
        )
    return record_id


def _validate_text(text: Any) -> str:
    if text is None:
        return ""
    if not isinstance(text, str):
        raise ValueError("text must be a string")
    return text


def _normalize_metadata(metadata: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    if metadata is None:
        return {}
    if not isinstance(metadata, Mapping):
        raise ValueError("metadata must be a mapping or None")
    normalized = {str(key): value for key, value in metadata.items()}
    try:
        json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"metadata must be JSON serializable ({exc})") from exc
    return normalized


def normalize_vector(vector: Any) -> Tuple[float, ...]:
    """校验并归一化向量：非空有限数值、非零范数。"""
    if isinstance(vector, (str, bytes, Mapping)):
        raise ValueError("vector must be a sequence of numbers")
    try:
        items = list(vector)
    except TypeError as exc:
        raise ValueError("vector must be a sequence of numbers") from exc
    if not items:
        raise ValueError("vector must not be empty")
    normalized: List[float] = []
    for index, item in enumerate(items):
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise ValueError(f"vector[{index}] must be a number")
        value = float(item)
        if not math.isfinite(value):
            raise ValueError(f"vector[{index}] must be finite")
        normalized.append(value)
    if not any(value != 0.0 for value in normalized):
        raise ValueError("vector must have a non-zero norm")
    return tuple(normalized)


def _validate_ttl(ttl: Any) -> Optional[float]:
    if ttl is None:
        return None
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)):
        raise ValueError("ttl must be a non-negative number or None")
    value = float(ttl)
    if not math.isfinite(value) or value < 0:
        raise ValueError("ttl must be a non-negative finite number or None")
    return value


def _validate_top_k(top_k: Any) -> int:
    if isinstance(top_k, bool) or not isinstance(top_k, int) or top_k < 1:
        raise ValueError("top_k must be a positive integer")
    return top_k


def _validate_min_score(min_score: Any) -> Optional[float]:
    if min_score is None:
        return None
    if isinstance(min_score, bool) or not isinstance(min_score, (int, float)):
        raise ValueError("min_score must be a finite number or None")
    value = float(min_score)
    if not math.isfinite(value):
        raise ValueError("min_score must be a finite number or None")
    return value


def _cosine_similarity(left: Tuple[float, ...], right: Tuple[float, ...]) -> float:
    dot = sum(a * b for a, b in zip(left, right))
    norm_left = math.sqrt(sum(a * a for a in left))
    norm_right = math.sqrt(sum(b * b for b in right))
    if norm_left == 0.0 or norm_right == 0.0:
        return 0.0
    score = dot / (norm_left * norm_right)
    return max(-1.0, min(1.0, score))


class VectorMemoryStore(ABC):
    """可选向量记忆存储端口（v1.14 P2）。

    ``scope`` 默认 ``None`` 表示全局默认命名空间（内部归一化为 ``""``），
    不同 scope 之间读写、搜索、计数完全隔离；``None`` 不会跨 scope 查询。
    向量由调用方生成并传入，本层不依赖任何 embedding 模型。
    """

    async def ensure_ready(self) -> None:
        """确保存储结构就绪（默认无操作）"""
        return None

    @abstractmethod
    async def upsert(
        self,
        record_id: str,
        vector: Sequence[float],
        text: str = "",
        metadata: Optional[Mapping[str, Any]] = None,
        *,
        scope: Optional[str] = None,
        ttl: Optional[float] = None,
    ) -> None:
        """写入或覆盖一条记录；同一 store 内向量维度必须一致。"""
        pass

    @abstractmethod
    async def search(
        self,
        vector: Sequence[float],
        top_k: int = 5,
        *,
        scope: Optional[str] = None,
        min_score: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        """按余弦相似度降序返回前 ``top_k`` 条匹配。

        每项为 ``{id, score, text, metadata}``；分数相同时按 ``id`` 升序稳定排序。
        """
        pass

    @abstractmethod
    async def delete(
        self,
        record_id: str,
        *,
        scope: Optional[str] = None,
    ) -> bool:
        """删除记录，返回是否命中未过期记录。"""
        pass

    @abstractmethod
    async def count(self, *, scope: Optional[str] = None) -> int:
        """统计指定 scope 内未过期记录数。"""
        pass

    @abstractmethod
    async def clear(self, *, scope: Optional[str] = None) -> int:
        """清空指定 scope 内的记录，返回删除数量。"""
        pass

    async def close(self) -> None:
        """释放连接等资源（默认无操作）"""
        return None


class _MemoryEntry:
    __slots__ = ("expires_at", "metadata", "text", "vector")

    def __init__(
        self,
        vector: Tuple[float, ...],
        text: str,
        metadata: Dict[str, Any],
        expires_at: Optional[float],
    ) -> None:
        self.vector = vector
        self.text = text
        self.metadata = metadata
        self.expires_at = expires_at


class InMemoryVectorStore(VectorMemoryStore):
    """进程内向量存储（暴力余弦检索；适合单进程与测试）。

    不具备跨进程持久化；生产多进程/持久化场景使用
    :class:`PgVectorMemoryStore` 或注入自定义 ``VectorMemoryStore``。
    """

    def __init__(self) -> None:
        self._entries: Dict[Tuple[str, str], _MemoryEntry] = {}
        self._dimension: Optional[int] = None
        self._lock = asyncio.Lock()

    def _prune_expired(self, now: float) -> None:
        expired = [
            key
            for key, entry in self._entries.items()
            if entry.expires_at is not None and entry.expires_at <= now
        ]
        for key in expired:
            self._entries.pop(key, None)

    def _validate_dimension(self, vector: Tuple[float, ...]) -> None:
        if self._dimension is None:
            self._dimension = len(vector)
        elif len(vector) != self._dimension:
            raise ValueError(
                f"embedding dimension mismatch: expected {self._dimension}, "
                f"got {len(vector)}"
            )

    async def upsert(
        self,
        record_id: str,
        vector: Sequence[float],
        text: str = "",
        metadata: Optional[Mapping[str, Any]] = None,
        *,
        scope: Optional[str] = None,
        ttl: Optional[float] = None,
    ) -> None:
        normalized_id = _validate_record_id(record_id)
        normalized_vector = normalize_vector(vector)
        normalized_text = _validate_text(text)
        normalized_metadata = _normalize_metadata(metadata)
        normalized_scope = _normalize_scope(scope)
        ttl_value = _validate_ttl(ttl)
        async with self._lock:
            self._validate_dimension(normalized_vector)
            now = time.time()
            self._prune_expired(now)
            expires_at = now + ttl_value if ttl_value is not None else None
            self._entries[(normalized_scope, normalized_id)] = _MemoryEntry(
                normalized_vector,
                normalized_text,
                normalized_metadata,
                expires_at,
            )

    async def search(
        self,
        vector: Sequence[float],
        top_k: int = 5,
        *,
        scope: Optional[str] = None,
        min_score: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        normalized_vector = normalize_vector(vector)
        normalized_top_k = _validate_top_k(top_k)
        normalized_scope = _normalize_scope(scope)
        score_floor = _validate_min_score(min_score)
        async with self._lock:
            now = time.time()
            self._prune_expired(now)
            if self._dimension is not None:
                self._validate_dimension(normalized_vector)
            matches = []
            for (entry_scope, record_id), entry in self._entries.items():
                if entry_scope != normalized_scope:
                    continue
                score = _cosine_similarity(normalized_vector, entry.vector)
                if score_floor is not None and score < score_floor:
                    continue
                matches.append((score, record_id, entry))
        matches.sort(key=lambda item: (-item[0], item[1]))
        return [
            {
                "id": record_id,
                "score": score,
                "text": entry.text,
                "metadata": dict(entry.metadata),
            }
            for score, record_id, entry in matches[:normalized_top_k]
        ]

    async def delete(
        self,
        record_id: str,
        *,
        scope: Optional[str] = None,
    ) -> bool:
        normalized_id = _validate_record_id(record_id)
        normalized_scope = _normalize_scope(scope)
        async with self._lock:
            self._prune_expired(time.time())
            return (
                self._entries.pop((normalized_scope, normalized_id), None)
                is not None
            )

    async def count(self, *, scope: Optional[str] = None) -> int:
        normalized_scope = _normalize_scope(scope)
        async with self._lock:
            self._prune_expired(time.time())
            return sum(
                1 for entry_scope, _ in self._entries if entry_scope == normalized_scope
            )

    async def clear(self, *, scope: Optional[str] = None) -> int:
        normalized_scope = _normalize_scope(scope)
        async with self._lock:
            self._prune_expired(time.time())
            keys = [
                key for key in self._entries if key[0] == normalized_scope
            ]
            for key in keys:
                self._entries.pop(key, None)
            return len(keys)


def _vector_literal(vector: Sequence[float]) -> str:
    return "[" + ",".join(repr(float(value)) for value in vector) + "]"


def _decode_metadata(value: Any) -> Dict[str, Any]:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return dict(parsed) if isinstance(parsed, Mapping) else {}
    return {}


class PgVectorMemoryStore(VectorMemoryStore):
    """Postgres + pgvector 向量存储（extras ``neotask[vector-pg]``）。

    需要数据库已安装 pgvector 扩展与 ``psycopg`` 3；连接与建表在首次
    ``ensure_ready`` / 操作时惰性初始化。表名白名单校验，维度固定。
    ``metadata`` 以 JSONB 存储，``ttl`` 以 epoch 秒列判定过期。
    """

    def __init__(
        self,
        dsn: str,
        *,
        dimension: int,
        table: str = "neotask_vector_memory",
    ) -> None:
        if not isinstance(dsn, str) or not dsn.strip():
            raise ValueError("dsn must be a non-empty string")
        if isinstance(dimension, bool) or not isinstance(dimension, int) or dimension < 1:
            raise ValueError("dimension must be a positive integer")
        if not isinstance(table, str) or not _TABLE_NAME_PATTERN.fullmatch(table):
            raise ValueError(
                "table must start with a letter/underscore and contain only "
                "letters, digits or underscores"
            )
        self._dsn = dsn
        self._dimension = dimension
        self._table = table
        self._connection: Any = None
        self._ready = False
        self._lock = asyncio.Lock()

    def _load_psycopg(self) -> Any:
        try:
            import psycopg
        except ImportError as exc:
            raise RuntimeError(
                "psycopg is required for PgVectorMemoryStore; "
                "install it with: pip install \"neotask[vector-pg]\""
            ) from exc
        return psycopg

    def _validate_dimension(self, vector: Tuple[float, ...]) -> None:
        if len(vector) != self._dimension:
            raise ValueError(
                f"embedding dimension mismatch: expected {self._dimension}, "
                f"got {len(vector)}"
            )

    async def _get_connection(self) -> Any:
        if self._connection is None or getattr(
            self._connection, "closed", False
        ):
            psycopg = self._load_psycopg()
            self._connection = await psycopg.AsyncConnection.connect(
                self._dsn, autocommit=True
            )
            self._ready = False
        return self._connection

    async def _ensure_initialized(self) -> None:
        if (
            not self._ready
            or self._connection is None
            or getattr(self._connection, "closed", False)
        ):
            await self.ensure_ready()

    async def ensure_ready(self) -> None:
        async with self._lock:
            connection = await self._get_connection()
            if self._ready:
                return
            async with connection.cursor() as cursor:
                await cursor.execute("CREATE EXTENSION IF NOT EXISTS vector")
                await cursor.execute(
                    f"CREATE TABLE IF NOT EXISTS {self._table} ("
                    "scope TEXT NOT NULL, "
                    "record_id TEXT NOT NULL, "
                    f"embedding vector({self._dimension}) NOT NULL, "
                    "content TEXT NOT NULL DEFAULT '', "
                    "metadata JSONB NOT NULL DEFAULT '{}'::jsonb, "
                    "expires_at DOUBLE PRECISION, "
                    "PRIMARY KEY (scope, record_id))"
                )
                await cursor.execute(
                    f"CREATE INDEX IF NOT EXISTS {self._table}_expires_idx "
                    f"ON {self._table} (expires_at)"
                )
            self._ready = True

    async def upsert(
        self,
        record_id: str,
        vector: Sequence[float],
        text: str = "",
        metadata: Optional[Mapping[str, Any]] = None,
        *,
        scope: Optional[str] = None,
        ttl: Optional[float] = None,
    ) -> None:
        normalized_id = _validate_record_id(record_id)
        normalized_vector = normalize_vector(vector)
        self._validate_dimension(normalized_vector)
        normalized_text = _validate_text(text)
        normalized_metadata = _normalize_metadata(metadata)
        normalized_scope = _normalize_scope(scope)
        ttl_value = _validate_ttl(ttl)
        expires_at = time.time() + ttl_value if ttl_value is not None else None
        sql = (
            f"INSERT INTO {self._table} "
            "(scope, record_id, embedding, content, metadata, expires_at) "
            "VALUES (%s, %s, %s::vector, %s, %s::jsonb, %s) "
            "ON CONFLICT (scope, record_id) DO UPDATE SET "
            "embedding = EXCLUDED.embedding, "
            "content = EXCLUDED.content, "
            "metadata = EXCLUDED.metadata, "
            "expires_at = EXCLUDED.expires_at"
        )
        params = (
            normalized_scope,
            normalized_id,
            _vector_literal(normalized_vector),
            normalized_text,
            json.dumps(normalized_metadata, ensure_ascii=False),
            expires_at,
        )
        await self._ensure_initialized()
        async with self._lock:
            connection = await self._get_connection()
            async with connection.cursor() as cursor:
                await cursor.execute(sql, params)

    async def search(
        self,
        vector: Sequence[float],
        top_k: int = 5,
        *,
        scope: Optional[str] = None,
        min_score: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        normalized_vector = normalize_vector(vector)
        self._validate_dimension(normalized_vector)
        normalized_top_k = _validate_top_k(top_k)
        normalized_scope = _normalize_scope(scope)
        score_floor = _validate_min_score(min_score)
        literal = _vector_literal(normalized_vector)
        now = time.time()
        conditions = "scope = %s AND (expires_at IS NULL OR expires_at > %s)"
        params: List[Any] = [literal, normalized_scope, now]
        if score_floor is not None:
            conditions += " AND 1 - (embedding <=> %s::vector) >= %s"
            params.extend([literal, score_floor])
        sql = (
            "SELECT record_id, 1 - (embedding <=> %s::vector) AS score, "
            "content, metadata "
            f"FROM {self._table} WHERE {conditions} "
            "ORDER BY embedding <=> %s::vector ASC, record_id ASC LIMIT %s"
        )
        params.extend([literal, normalized_top_k])
        await self._ensure_initialized()
        async with self._lock:
            connection = await self._get_connection()
            async with connection.cursor() as cursor:
                await cursor.execute(sql, params)
                rows = await cursor.fetchall()
        results = []
        for row in rows or ():
            results.append(
                {
                    "id": row[0],
                    "score": float(row[1]),
                    "text": row[2] or "",
                    "metadata": _decode_metadata(row[3]),
                }
            )
        return results

    async def delete(
        self,
        record_id: str,
        *,
        scope: Optional[str] = None,
    ) -> bool:
        normalized_id = _validate_record_id(record_id)
        normalized_scope = _normalize_scope(scope)
        sql = (
            f"DELETE FROM {self._table} WHERE scope = %s AND record_id = %s "
            "AND (expires_at IS NULL OR expires_at > %s)"
        )
        await self._ensure_initialized()
        async with self._lock:
            connection = await self._get_connection()
            async with connection.cursor() as cursor:
                await cursor.execute(
                    sql, (normalized_scope, normalized_id, time.time())
                )
                return bool(getattr(cursor, "rowcount", 0))

    async def count(self, *, scope: Optional[str] = None) -> int:
        normalized_scope = _normalize_scope(scope)
        sql = (
            f"SELECT COUNT(*) FROM {self._table} WHERE scope = %s "
            "AND (expires_at IS NULL OR expires_at > %s)"
        )
        await self._ensure_initialized()
        async with self._lock:
            connection = await self._get_connection()
            async with connection.cursor() as cursor:
                await cursor.execute(sql, (normalized_scope, time.time()))
                row = await cursor.fetchone()
        return int(row[0]) if row else 0

    async def clear(self, *, scope: Optional[str] = None) -> int:
        normalized_scope = _normalize_scope(scope)
        sql = f"DELETE FROM {self._table} WHERE scope = %s"
        await self._ensure_initialized()
        async with self._lock:
            connection = await self._get_connection()
            async with connection.cursor() as cursor:
                await cursor.execute(sql, (normalized_scope,))
                return max(0, int(getattr(cursor, "rowcount", 0) or 0))

    async def close(self) -> None:
        async with self._lock:
            if self._connection is not None:
                close = getattr(self._connection, "close", None)
                if callable(close):
                    result = close()
                    if hasattr(result, "__await__"):
                        await result
                self._connection = None
            self._ready = False
