"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: base.py
@Description: v2.0 出站 Delivery State 仓储抽象（按 target_id + event_id 隔离）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Sequence

from neotask.flow.models import DeliveryRecord


class OutboundDeliveryRepository(ABC):
    """出站投递状态与转发游标仓储；不承载任务状态机。"""

    async def ensure_ready(self) -> None:
        return None

    async def close(self) -> None:
        return None

    @abstractmethod
    async def get_cursor(self, target_id: str, source_key: str) -> int:
        """读取事件来源游标；未写入过返回 0。"""

    @abstractmethod
    async def set_cursor(self, target_id: str, source_key: str, sequence: int) -> None:
        """推进事件来源游标；仅允许单调递增。"""

    @abstractmethod
    async def create_if_absent(self, record: DeliveryRecord) -> bool:
        """幂等登记投递记录；已存在返回 False。"""

    @abstractmethod
    async def claim_due(
        self,
        target_id: str,
        *,
        owner: str,
        now: float,
        lease_ttl: float,
        limit: int,
    ) -> list[DeliveryRecord]:
        """领取到期 PENDING 或租约过期的 INFLIGHT 记录并写入转发租约。"""

    @abstractmethod
    async def mark_acked(self, target_id: str, event_ids: Sequence[str], *, now: float) -> None:
        """目标确认后标记 ACKED 并清除租约。"""

    @abstractmethod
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
        """可重试失败：回到 PENDING 并写入退避时间与最近错误。"""

    @abstractmethod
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
        """永久失败或重试耗尽：进入 DEAD，保留重放能力。"""

    @abstractmethod
    async def list_dead(self, target_id: str, *, limit: int = 100) -> list[DeliveryRecord]:
        """查询目标死信记录。"""

    @abstractmethod
    async def requeue_dead(self, target_id: str, event_id: str, *, now: float) -> bool:
        """把 DEAD 记录重放回 PENDING（保留原 event_id）。"""

    @abstractmethod
    async def list_records(
        self, target_id: str, *, state: str | None = None, limit: int = 1000
    ) -> list[DeliveryRecord]:
        """列出目标记录，用于诊断与测试。"""

    @abstractmethod
    async def counts(self, target_id: str) -> dict[str, int]:
        """按状态统计目标投递记录数。"""
