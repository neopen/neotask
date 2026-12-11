"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: base.py
@Description: 锁抽象基类 - 扩展扫描功能
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/15
"""

import asyncio
import threading
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum
from typing import Any, AsyncGenerator, Dict, List, Optional

from neotask.lock.metrics import LockMetrics

#: 锁实例的惰性指标容器创建锁；避免子类遗漏 ``super().__init__()`` 时崩溃
_METRICS_INIT_LOCK = threading.Lock()


class ExtendResult(Enum):
    """锁续期结果：区分键缺失与持有者变化，决定能否安全重取。"""

    RENEWED = "renewed"
    MISSING = "missing"
    MISMATCH = "mismatch"


@dataclass(frozen=True)
class LockCapabilities:
    """锁能力声明，调用方据此决定是否续期与如何收尾。"""

    renewable: bool = False
    fencing: bool = False
    cross_process: bool = False


class TaskLock(ABC):
    """分布式锁抽象接口。"""

    @property
    def capabilities(self) -> LockCapabilities:
        """锁能力声明；默认按不可续期、无 fence、进程内处理。"""
        return LockCapabilities()

    @abstractmethod
    async def acquire(self, key: str, ttl: Optional[int] = 30) -> bool:
        """获取锁；``ttl=None`` 表示持有至显式释放（仅内存锁支持）。"""
        pass

    @abstractmethod
    async def release(self, key: str) -> bool:
        """释放锁。"""
        pass

    @abstractmethod
    async def extend(self, key: str, ttl: int = 30) -> bool:
        """延长锁的生存时间。"""
        pass

    async def extend_status(self, key: str, ttl: int = 30) -> ExtendResult:
        """带原因的续期，供看门狗区分缺失与接管。

        默认实现无法区分两种失败，一并按接管处理，绝不触发重取。
        """
        if await self.extend(key, ttl):
            return ExtendResult.RENEWED
        return ExtendResult.MISMATCH

    async def regrab(self, key: str, ttl: int) -> bool:
        """键意外缺失时以原持有者身份安全重取；默认不支持。"""
        return False

    def get_fence(self, key: str) -> Optional[int]:
        """当前持有的 fencing token；不支持 fencing 的锁返回 None。"""
        return None

    @property
    def metrics(self) -> LockMetrics:
        """锁可靠性计数器；同一把锁的所有执行者共享。"""
        metrics = getattr(self, "_metrics", None)
        if metrics is None:
            with _METRICS_INIT_LOCK:
                metrics = getattr(self, "_metrics", None)
                if metrics is None:
                    metrics = LockMetrics()
                    self._metrics = metrics
        return metrics

    async def get_remaining_ttl(self, key: str) -> Optional[int]:
        """锁键的剩余 TTL（秒）；不支持或不可查询时返回 None。"""
        return None

    @abstractmethod
    async def is_locked(self, key: str) -> bool:
        """检查锁是否被持有。"""
        pass

    @abstractmethod
    async def get_owner(self, key: str) -> Optional[str]:
        """获取锁的持有者。"""
        pass

    # ========== 新增：扫描和清理方法 ==========

    @abstractmethod
    async def scan_locks(self, pattern: str = "lock:*", count: int = 100) -> List[str]:
        """扫描所有锁键。

        Args:
            pattern: 键名匹配模式
            count: 每次扫描数量

        Returns:
            锁键列表
        """
        pass

    @abstractmethod
    async def get_lock_info(self, key: str, ttl_threshold: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """获取锁的详细信息。

        Args:
            key: 锁键名
            ttl_threshold: TTL 阈值（可选），用于判断锁是否陈旧

        Returns:
            锁信息字典，包含 owner, ttl, created_at 等
        """
        pass

    @abstractmethod
    async def cleanup_stale_locks(self, ttl_threshold: Optional[int] = None) -> int:
        """清理僵尸锁。

        Args:
            ttl_threshold: TTL 阈值（秒），超过此时间的锁被视为僵尸

        Returns:
            清理的锁数量
        """
        pass

    @asynccontextmanager
    async def lock(self, key: str, ttl: Optional[int] = 30, auto_extend: bool = False) -> AsyncGenerator[bool, None]:
        """上下文管理器，自动获取和释放锁。"""
        acquired = await self.acquire(key, ttl)

        watchdog_task = None
        if (
                acquired
                and auto_extend
                and ttl is not None
                and self.capabilities.renewable
        ):
            watchdog_task = asyncio.create_task(self._watchdog(key, ttl))

        try:
            yield acquired
        finally:
            if watchdog_task:
                watchdog_task.cancel()
                try:
                    await watchdog_task
                except asyncio.CancelledError:
                    pass

            if acquired:
                await self.release(key)

    async def _watchdog(self, key: str, ttl: int, interval: Optional[float] = None):
        """看门狗，定期延长锁。"""
        interval = interval or (ttl / 3)
        while True:
            await asyncio.sleep(interval)
            if not await self.extend(key, ttl):
                break
