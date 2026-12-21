"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: sqlite.py
@Description: SQLite Delivery State 仓储（与任务同库、单写入者语义）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Sequence, cast

from neotask.flow.models import DeliveryRecord, DeliveryState
from neotask.flow.storage.base import OutboundDeliveryRepository
from neotask.utils import sqlite_compat

_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS flow_outbound_deliveries (
        target_id        TEXT    NOT NULL,
        event_id         TEXT    NOT NULL,
        task_id          TEXT    NOT NULL,
        sequence         INTEGER NOT NULL,
        state            TEXT    NOT NULL,
        attempt          INTEGER NOT NULL DEFAULT 0,
        next_retry_at    REAL,
        lease_owner      TEXT,
        lease_expires_at REAL,
        last_error       TEXT,
        created_at       REAL    NOT NULL,
        updated_at       REAL    NOT NULL,
        acked_at         REAL,
        PRIMARY KEY (target_id, event_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_flow_outbound_deliveries_due
    ON flow_outbound_deliveries (target_id, state, next_retry_at, lease_expires_at)
    """,
    """
    CREATE TABLE IF NOT EXISTS flow_outbound_cursors (
        target_id  TEXT    NOT NULL,
        source_key TEXT    NOT NULL,
        sequence   INTEGER NOT NULL,
        updated_at REAL    NOT NULL,
        PRIMARY KEY (target_id, source_key)
    )
    """,
)

_COLUMNS = (
    "target_id, event_id, task_id, sequence, state, attempt, next_retry_at, "
    "lease_owner, lease_expires_at, last_error, created_at, updated_at, acked_at"
)


def _error_json(value: dict[str, Any] | None) -> str | None:
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, default=str)


def _error_from_json(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _row_to_record(row: Sequence[Any]) -> DeliveryRecord:
    (
        target_id,
        event_id,
        task_id,
        sequence,
        state,
        attempt,
        next_retry_at,
        lease_owner,
        lease_expires_at,
        last_error,
        created_at,
        updated_at,
        acked_at,
    ) = row
    return DeliveryRecord(
        target_id=str(target_id),
        event_id=str(event_id),
        task_id=str(task_id),
        sequence=int(sequence),
        state=str(state),
        attempt=int(attempt or 0),
        next_retry_at=float(next_retry_at) if next_retry_at is not None else None,
        lease_owner=str(lease_owner) if lease_owner else None,
        lease_expires_at=(float(lease_expires_at) if lease_expires_at is not None else None),
        last_error=_error_from_json(last_error),
        created_at=float(created_at),
        updated_at=float(updated_at),
        acked_at=float(acked_at) if acked_at is not None else None,
    )


async def _fetch_all(db: Any, sql: str, params: Sequence[Any] = ()) -> list[Any]:
    cursor = await db.execute(sql, tuple(params))
    try:
        return list(await cursor.fetchall())
    finally:
        await cursor.close()


async def _fetch_one(db: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    cursor = await db.execute(sql, tuple(params))
    try:
        return await cursor.fetchone()
    finally:
        await cursor.close()


async def _execute(db: Any, sql: str, params: Sequence[Any] = ()) -> int:
    cursor = await db.execute(sql, tuple(params))
    try:
        return int(cursor.rowcount or 0)
    finally:
        await cursor.close()


class SQLiteOutboundDeliveryRepository(OutboundDeliveryRepository):
    """SQLite 持久化 Delivery State；与任务库共用同一文件但独立连接。"""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._conn: Any = None

    async def _ensure_init(self) -> Any:
        if self._conn is not None:
            return self._conn
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite_compat.create_connection(self.db_path)
        for statement in _SCHEMA:
            cursor = await conn.execute(statement)
            await cursor.close()
        self._conn = conn
        return conn

    async def ensure_ready(self) -> None:
        await self._ensure_init()

    async def close(self) -> None:
        conn = self._conn
        self._conn = None
        if conn is not None:
            await conn.close()

    async def get_cursor(self, target_id: str, source_key: str) -> int:
        conn = await self._ensure_init()

        async def _run(db: Any) -> int:
            row = await _fetch_one(
                db,
                "SELECT sequence FROM flow_outbound_cursors WHERE target_id = ? AND source_key = ?",
                (target_id, source_key),
            )
            return int(row[0]) if row else 0

        return cast(int, await conn.run_transaction(_run))

    async def set_cursor(self, target_id: str, source_key: str, sequence: int) -> None:
        conn = await self._ensure_init()

        async def _run(db: Any) -> None:
            await _execute(
                db,
                "INSERT INTO flow_outbound_cursors (target_id, source_key, sequence, updated_at) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT(target_id, source_key) DO UPDATE SET "
                "sequence = MAX(flow_outbound_cursors.sequence, excluded.sequence), "
                "updated_at = excluded.updated_at",
                (target_id, source_key, int(sequence), time.time()),
            )

        await conn.run_transaction(_run)

    async def create_if_absent(self, record: DeliveryRecord) -> bool:
        conn = await self._ensure_init()

        async def _run(db: Any) -> bool:
            affected = await _execute(
                db,
                "INSERT OR IGNORE INTO flow_outbound_deliveries ("
                + _COLUMNS
                + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    record.target_id,
                    record.event_id,
                    record.task_id,
                    int(record.sequence),
                    record.state,
                    int(record.attempt),
                    record.next_retry_at,
                    record.lease_owner,
                    record.lease_expires_at,
                    _error_json(record.last_error),
                    float(record.created_at),
                    float(record.updated_at),
                    record.acked_at,
                ),
            )
            return affected > 0

        return cast(bool, await conn.run_transaction(_run))

    async def claim_due(
        self,
        target_id: str,
        *,
        owner: str,
        now: float,
        lease_ttl: float,
        limit: int,
    ) -> list[DeliveryRecord]:
        if limit <= 0:
            return []
        conn = await self._ensure_init()

        async def _run(db: Any) -> list[DeliveryRecord]:
            rows = await _fetch_all(
                db,
                f"SELECT {_COLUMNS} FROM flow_outbound_deliveries "
                "WHERE target_id = ? AND ("
                "  (state = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= ?)) "
                "  OR (state = 'inflight' AND lease_expires_at IS NOT NULL "
                "      AND lease_expires_at <= ?)"
                ") ORDER BY sequence, event_id LIMIT ?",
                (target_id, now, now, int(limit)),
            )
            claimed: list[DeliveryRecord] = []
            for row in rows:
                record = _row_to_record(row)
                record.state = DeliveryState.INFLIGHT
                record.lease_owner = owner
                record.lease_expires_at = now + lease_ttl
                record.updated_at = now
                await _execute(
                    db,
                    "UPDATE flow_outbound_deliveries SET state = ?, lease_owner = ?, "
                    "lease_expires_at = ?, updated_at = ? "
                    "WHERE target_id = ? AND event_id = ?",
                    (
                        record.state,
                        record.lease_owner,
                        record.lease_expires_at,
                        record.updated_at,
                        record.target_id,
                        record.event_id,
                    ),
                )
                claimed.append(record)
            return claimed

        return cast(list[DeliveryRecord], await conn.run_transaction(_run))

    async def mark_acked(self, target_id: str, event_ids: Sequence[str], *, now: float) -> None:
        if not event_ids:
            return
        conn = await self._ensure_init()

        async def _run(db: Any) -> None:
            for event_id in event_ids:
                await _execute(
                    db,
                    "UPDATE flow_outbound_deliveries SET state = 'acked', acked_at = ?, "
                    "updated_at = ?, lease_owner = NULL, lease_expires_at = NULL, "
                    "last_error = NULL WHERE target_id = ? AND event_id = ?",
                    (now, now, target_id, event_id),
                )

        await conn.run_transaction(_run)

    async def mark_retryable(
        self,
        target_id: str,
        event_id: str,
        *,
        code: str,
        detail: str,
        attempt: int,
        next_retry_at: float,
        now: float,
    ) -> None:
        conn = await self._ensure_init()

        async def _run(db: Any) -> None:
            await _execute(
                db,
                "UPDATE flow_outbound_deliveries SET state = 'pending', attempt = ?, "
                "next_retry_at = ?, last_error = ?, lease_owner = NULL, "
                "lease_expires_at = NULL, updated_at = ? "
                "WHERE target_id = ? AND event_id = ?",
                (
                    int(attempt),
                    float(next_retry_at),
                    _error_json({"code": code, "detail": detail}),
                    now,
                    target_id,
                    event_id,
                ),
            )

        await conn.run_transaction(_run)

    async def mark_dead(
        self,
        target_id: str,
        event_id: str,
        *,
        code: str,
        detail: str,
        attempt: int,
        now: float,
    ) -> None:
        conn = await self._ensure_init()

        async def _run(db: Any) -> None:
            await _execute(
                db,
                "UPDATE flow_outbound_deliveries SET state = 'dead', attempt = ?, "
                "next_retry_at = NULL, last_error = ?, lease_owner = NULL, "
                "lease_expires_at = NULL, updated_at = ? "
                "WHERE target_id = ? AND event_id = ?",
                (
                    int(attempt),
                    _error_json({"code": code, "detail": detail}),
                    now,
                    target_id,
                    event_id,
                ),
            )

        await conn.run_transaction(_run)

    async def _select_records(
        self, target_id: str, state: str | None, limit: int
    ) -> list[DeliveryRecord]:
        conn = await self._ensure_init()

        async def _run(db: Any) -> list[DeliveryRecord]:
            if state is None:
                rows = await _fetch_all(
                    db,
                    f"SELECT {_COLUMNS} FROM flow_outbound_deliveries "
                    "WHERE target_id = ? ORDER BY sequence, event_id LIMIT ?",
                    (target_id, int(limit)),
                )
            else:
                rows = await _fetch_all(
                    db,
                    f"SELECT {_COLUMNS} FROM flow_outbound_deliveries "
                    "WHERE target_id = ? AND state = ? "
                    "ORDER BY sequence, event_id LIMIT ?",
                    (target_id, state, int(limit)),
                )
            return [_row_to_record(row) for row in rows]

        return cast(list[DeliveryRecord], await conn.run_transaction(_run))

    async def list_dead(self, target_id: str, *, limit: int = 100) -> list[DeliveryRecord]:
        return await self._select_records(target_id, DeliveryState.DEAD, limit)

    async def requeue_dead(self, target_id: str, event_id: str, *, now: float) -> bool:
        conn = await self._ensure_init()

        async def _run(db: Any) -> bool:
            affected = await _execute(
                db,
                "UPDATE flow_outbound_deliveries SET state = 'pending', attempt = 0, "
                "next_retry_at = NULL, last_error = NULL, lease_owner = NULL, "
                "lease_expires_at = NULL, updated_at = ? "
                "WHERE target_id = ? AND event_id = ? AND state = 'dead'",
                (now, target_id, event_id),
            )
            return affected > 0

        return cast(bool, await conn.run_transaction(_run))

    async def list_records(
        self, target_id: str, *, state: str | None = None, limit: int = 1000
    ) -> list[DeliveryRecord]:
        return await self._select_records(target_id, state, limit)

    async def counts(self, target_id: str) -> dict[str, int]:
        conn = await self._ensure_init()

        async def _run(db: Any) -> dict[str, int]:
            rows = await _fetch_all(
                db,
                "SELECT state, COUNT(*) FROM flow_outbound_deliveries "
                "WHERE target_id = ? GROUP BY state",
                (target_id,),
            )
            result = {
                DeliveryState.PENDING: 0,
                DeliveryState.INFLIGHT: 0,
                DeliveryState.ACKED: 0,
                DeliveryState.DEAD: 0,
            }
            for state, count in rows:
                result[str(state)] = int(count)
            return result

        return cast(dict[str, int], await conn.run_transaction(_run))
