"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: watchdog.py
@Description: 看门狗 - 自动续期锁并暴露租约状态
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

import asyncio
import time
from dataclasses import dataclass
from enum import Enum
from typing import Dict, Optional

from neotask.common.constants import FailureReason
from neotask.common.logger import debug, error, warning
from neotask.lock.base import ExtendResult, TaskLock


class LeaseState(Enum):
    """租约状态：只有 HELD 允许继续执行与写入终态。"""

    HELD = "held"
    LOST = "lost"
    LOST_UNCERTAIN = "lost_uncertain"
    RELEASED = "released"


class LockLostError(Exception):
    """执行期间锁丢失；``reason`` 直接进入任务失败原因。"""

    def __init__(self, key: str, state: LeaseState):
        self.key = key
        self.state = state
        self.reason = (
            FailureReason.LOCK_LOST_UNCERTAIN
            if state is LeaseState.LOST_UNCERTAIN
            else FailureReason.LOCK_LOST
        )
        super().__init__(f"lock lease lost for {key}: {self.reason}")


@dataclass
class LockLease:
    """看门狗持有的一份租约句柄。"""

    key: str
    ttl: int
    lost_event: asyncio.Event
    task_id: Optional[str] = None
    state: LeaseState = LeaseState.HELD
    reason: Optional[str] = None
    renew_count: int = 0
    regrab_count: int = 0
    #: 续期失败次数（含瞬时异常与键缺失/持有者变化）
    renew_fail_count: int = 0

    @property
    def is_held(self) -> bool:
        """租约是否仍然有效。"""
        return self.state is LeaseState.HELD


class WatchDog:
    """看门狗

    自动为锁续期，并把续期结果折算为租约状态：

    - 续期成功：保持 ``HELD``；
    - 瞬时异常：在剩余 TTL 预算内按 0.5s / 1s / 2s 退避重试，
      预算耗尽转 ``LOST_UNCERTAIN``；
    - 键已缺失：用原持有者做一次 ``SET NX`` 安全重取，失败转 ``LOST``；
    - 持有者变化：直接 ``LOST``，绝不重取。

    使用示例：
        >>> lock = RedisLock("redis://localhost")
        >>> watchdog = WatchDog(lock)
        >>>
        >>> if await lock.acquire("my_key", ttl=30):
        ...     lease = await watchdog.start("my_key", ttl=30)
        ...     try:
        ...         await long_running_task()
        ...     finally:
        ...         await watchdog.stop("my_key")
        ...         await lock.release("my_key")
    """

    GRACE_DELAYS = (0.5, 1.0, 2.0)

    def __init__(
            self,
            lock: TaskLock,
            interval_ratio: float = 0.3,
            safety_margin_ratio: float = 0.2,
    ):
        """初始化看门狗

        Args:
            lock: 分布式锁实例
            interval_ratio: 续期间隔与 TTL 的比例（默认 0.3，即每 TTL/3 续期一次）
            safety_margin_ratio: 宽限重试预留的 TTL 比例，避免在过期边缘重试
        """
        self._lock = lock
        self._interval_ratio = interval_ratio
        self._safety_margin_ratio = safety_margin_ratio
        self._leases: Dict[str, LockLease] = {}
        self._tasks: Dict[str, asyncio.Task] = {}

    async def start(
            self, key: str, ttl: int, task_id: Optional[str] = None
    ) -> LockLease:
        """启动看门狗并返回租约句柄

        Args:
            key: 锁的键名
            ttl: 锁的生存时间（秒）
            task_id: 关联的任务 ID，仅用于日志定位

        Returns:
            可等待 ``lost_event``、读取 ``state`` 的租约句柄
        """
        task = self._tasks.get(key)
        existing = self._leases.get(key)
        if (
                existing is not None
                and task is not None
                and not task.done()
                and existing.is_held
        ):
            debug(f"Watchdog already running for key: {key}")
            return existing

        lease = LockLease(
            key=key, ttl=ttl, lost_event=asyncio.Event(), task_id=task_id
        )
        self._leases[key] = lease
        interval = max(0.5, ttl * self._interval_ratio)
        self._tasks[key] = asyncio.create_task(
            self._watchdog_loop(lease, interval)
        )
        debug(f"Watchdog started for key: {key}, ttl={ttl}, interval={interval:.2f}s")
        return lease

    async def stop(self, key: str) -> None:
        """停止看门狗

        Args:
            key: 锁的键名
        """
        debug(f"Stopping watchdog for key: {key}")
        task = self._tasks.pop(key, None)
        lease = self._leases.pop(key, None)
        if lease is not None and lease.state is LeaseState.HELD:
            lease.state = LeaseState.RELEASED

        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        debug(f"Watchdog stopped for key: {key}")

    async def stop_all(self) -> None:
        """停止所有看门狗"""
        for key in list(self._tasks.keys()):
            await self.stop(key)

    async def _watchdog_loop(self, lease: LockLease, interval: float) -> None:
        """看门狗循环"""
        debug(f"Watchdog loop started for key: {lease.key}")
        try:
            while lease.is_held:
                await asyncio.sleep(interval)
                if not lease.is_held:
                    break
                if not await self._renew_once(lease):
                    break
        except asyncio.CancelledError:
            raise
        finally:
            debug(f"Watchdog loop ended for key: {lease.key}")

    async def _renew_once(self, lease: LockLease) -> bool:
        """续期一次；返回租约是否仍然有效。"""
        try:
            status = await self._lock.extend_status(lease.key, lease.ttl)
        except Exception as exc:
            lease.renew_fail_count += 1
            self._record_renew_fail("transient")
            return await self._retry_with_grace(lease, exc)

        return await self._apply_status(lease, status)

    async def _apply_status(
            self, lease: LockLease, status: ExtendResult
    ) -> bool:
        """按续期结果推进租约状态。"""
        if status is ExtendResult.RENEWED:
            lease.renew_count += 1
            debug(
                f"Watchdog renewed lock for key: {lease.key}, "
                f"count={lease.renew_count}"
            )
            return True

        if status is ExtendResult.MISMATCH:
            lease.renew_fail_count += 1
            self._record_renew_fail("mismatch")
            self._mark_lost(lease, LeaseState.LOST, "owner-mismatch")
            return False

        # MISSING：键已过期且无人持有，允许用原 owner 安全重取
        lease.renew_fail_count += 1
        self._record_renew_fail("missing")
        try:
            regrabbed = await self._lock.regrab(lease.key, lease.ttl)
        except Exception as exc:
            self._mark_lost(lease, LeaseState.LOST_UNCERTAIN, f"regrab-error: {exc}")
            return False
        if regrabbed:
            lease.regrab_count += 1
            self._record_regrab()
            warning(
                f"Watchdog re-acquired expired lock for key: {lease.key}"
            )
            return True
        self._mark_lost(lease, LeaseState.LOST, "missing")
        return False

    async def _retry_with_grace(
            self, lease: LockLease, exc: Exception
    ) -> bool:
        """瞬时异常在剩余 TTL 预算内退避重试。"""
        await self._log_renew_failure(lease, exc)
        safety_margin = max(1.0, lease.ttl * self._safety_margin_ratio)
        budget = max(0.0, lease.ttl - safety_margin)
        started = time.monotonic()
        attempt = 0

        while lease.is_held:
            remaining = budget - (time.monotonic() - started)
            if remaining <= 0:
                break
            delay = min(
                self.GRACE_DELAYS[min(attempt, len(self.GRACE_DELAYS) - 1)],
                remaining,
            )
            await asyncio.sleep(delay)
            attempt += 1
            if not lease.is_held:
                return False
            try:
                status = await self._lock.extend_status(lease.key, lease.ttl)
            except Exception as retry_exc:
                lease.renew_fail_count += 1
                self._record_renew_fail("transient")
                debug(
                    f"Watchdog retry failed for key {lease.key}: {retry_exc}"
                )
                continue
            return await self._apply_status(lease, status)

        self._mark_lost(
            lease, LeaseState.LOST_UNCERTAIN, "renewal-budget-exhausted"
        )
        return False

    async def _log_renew_failure(
            self, lease: LockLease, exc: Exception
    ) -> None:
        """续期失败日志：首次 warning 带定位信息，后续降为 debug 避免刷屏。"""
        if lease.renew_fail_count > 1:
            debug(
                f"Watchdog renewal failed for key {lease.key}: {exc}"
            )
            return
        remaining = await self._remaining_ttl(lease)
        task_part = (
            f" task {lease.task_id}" if lease.task_id else ""
        )
        ttl_part = (
            f", remaining ttl {remaining}s" if remaining is not None else ""
        )
        warning(
            f"Watchdog renewal failed for{task_part} key {lease.key}: {exc}"
            f"{ttl_part}; retrying within ttl budget"
        )

    async def _remaining_ttl(self, lease: LockLease) -> Optional[int]:
        """查询锁键剩余 TTL；后端不支持时返回 None。"""
        getter = getattr(self._lock, "get_remaining_ttl", None)
        if getter is None:
            return None
        try:
            return await getter(lease.key)
        except Exception:
            return None

    def _record_renew_fail(self, reason: str) -> None:
        """续期失败计数；自定义锁未实现指标时静默跳过。"""
        metrics = getattr(self._lock, "metrics", None)
        if metrics is not None:
            metrics.record_renew_fail(reason)

    def _record_regrab(self) -> None:
        """安全重取计数。"""
        metrics = getattr(self._lock, "metrics", None)
        if metrics is not None:
            metrics.record_regrab()

    def _mark_lost(
            self, lease: LockLease, state: LeaseState, reason: str
    ) -> None:
        """标记租约失效并唤醒执行方的竞速等待。"""
        if not lease.is_held:
            return
        lease.state = state
        lease.reason = reason
        lease.lost_event.set()
        metrics = getattr(self._lock, "metrics", None)
        if metrics is not None:
            metrics.record_lost(state is LeaseState.LOST_UNCERTAIN)
        task_part = f" task {lease.task_id}" if lease.task_id else ""
        error(f"Watchdog lost lock for{task_part} key {lease.key}: {reason}")

    def is_running(self, key: str) -> bool:
        """检查看门狗是否在运行

        Args:
            key: 锁的键名

        Returns:
            是否在运行
        """
        task = self._tasks.get(key)
        lease = self._leases.get(key)
        return bool(
            task is not None
            and not task.done()
            and lease is not None
            and lease.is_held
        )

    def get_lease(self, key: str) -> Optional[LockLease]:
        """获取租约句柄快照。"""
        return self._leases.get(key)

    def get_renew_count(self, key: str) -> int:
        """获取续期次数

        Args:
            key: 锁的键名

        Returns:
            续期次数
        """
        lease = self._leases.get(key)
        return lease.renew_count if lease is not None else 0

    def __repr__(self) -> str:
        return f"WatchDog(active={len(self._tasks)})"
