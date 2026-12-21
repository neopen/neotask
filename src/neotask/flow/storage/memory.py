"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: memory.py
@Description: 内存 Delivery State 仓储（单进程与测试）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import asyncio
import copy
from typing import Sequence

from neotask.flow.models import DeliveryRecord, DeliveryState
from neotask.flow.storage.base import OutboundDeliveryRepository


class MemoryOutboundDeliveryRepository(OutboundDeliveryRepository):
    """进程内仓储；不承诺重启恢复。"""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], DeliveryRecord] = {}
        self._cursors: dict[tuple[str, str], int] = {}
        self._lock = asyncio.Lock()

    async def get_cursor(self, target_id: str, source_key: str) -> int:
        async with self._lock:
            return self._cursors.get((target_id, source_key), 0)

    async def set_cursor(self, target_id: str, source_key: str, sequence: int) -> None:
        async with self._lock:
            key = (target_id, source_key)
            current = self._cursors.get(key, 0)
            if sequence > current:
                self._cursors[key] = int(sequence)

    async def create_if_absent(self, record: DeliveryRecord) -> bool:
        async with self._lock:
            key = (record.target_id, record.event_id)
            if key in self._records:
                return False
            self._records[key] = copy.deepcopy(record)
            return True

    @staticmethod
    def _due(record: DeliveryRecord, now: float) -> bool:
        if record.state == DeliveryState.PENDING:
            return record.next_retry_at is None or record.next_retry_at <= now
        if record.state == DeliveryState.INFLIGHT:
            return record.lease_expires_at is not None and record.lease_expires_at <= now
        return False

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
        async with self._lock:
            candidates = sorted(
                (
                    record
                    for record in self._records.values()
                    if record.target_id == target_id and self._due(record, now)
                ),
                key=lambda item: (item.sequence, item.event_id),
            )[:limit]
            claimed: list[DeliveryRecord] = []
            for record in candidates:
                record.state = DeliveryState.INFLIGHT
                record.lease_owner = owner
                record.lease_expires_at = now + lease_ttl
                record.updated_at = now
                claimed.append(copy.deepcopy(record))
            return claimed

    async def mark_acked(self, target_id: str, event_ids: Sequence[str], *, now: float) -> None:
        async with self._lock:
            for event_id in event_ids:
                record = self._records.get((target_id, event_id))
                if record is None:
                    continue
                record.state = DeliveryState.ACKED
                record.acked_at = now
                record.updated_at = now
                record.lease_owner = None
                record.lease_expires_at = None
                record.last_error = None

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
        async with self._lock:
            record = self._records.get((target_id, event_id))
            if record is None:
                return
            record.state = DeliveryState.PENDING
            record.attempt = int(attempt)
            record.next_retry_at = float(next_retry_at)
            record.last_error = {"code": code, "detail": detail}
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now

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
        async with self._lock:
            record = self._records.get((target_id, event_id))
            if record is None:
                return
            record.state = DeliveryState.DEAD
            record.attempt = int(attempt)
            record.last_error = {"code": code, "detail": detail}
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now

    async def list_dead(self, target_id: str, *, limit: int = 100) -> list[DeliveryRecord]:
        return await self.list_records(target_id, state=DeliveryState.DEAD, limit=limit)

    async def requeue_dead(self, target_id: str, event_id: str, *, now: float) -> bool:
        async with self._lock:
            record = self._records.get((target_id, event_id))
            if record is None or record.state != DeliveryState.DEAD:
                return False
            record.state = DeliveryState.PENDING
            record.attempt = 0
            record.next_retry_at = None
            record.last_error = None
            record.lease_owner = None
            record.lease_expires_at = None
            record.updated_at = now
            return True

    async def list_records(
        self, target_id: str, *, state: str | None = None, limit: int = 1000
    ) -> list[DeliveryRecord]:
        async with self._lock:
            items = [
                copy.deepcopy(record)
                for record in sorted(
                    self._records.values(),
                    key=lambda item: (item.sequence, item.event_id),
                )
                if record.target_id == target_id and (state is None or record.state == state)
            ]
            return items[:limit]

    async def counts(self, target_id: str) -> dict[str, int]:
        async with self._lock:
            result = {
                DeliveryState.PENDING: 0,
                DeliveryState.INFLIGHT: 0,
                DeliveryState.ACKED: 0,
                DeliveryState.DEAD: 0,
            }
            for record in self._records.values():
                if record.target_id == target_id:
                    result[record.state] = result.get(record.state, 0) + 1
            return result
