"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_lock_hardening.py
@Description: v1.8 锁可靠性 P0：能力声明、内存锁无过期租约与看门狗状态机
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/10
"""

import asyncio

import pytest

from neotask.lock.base import ExtendResult, LockCapabilities
from neotask.lock.factory import LockManager
from neotask.lock.memory import MemoryLock
from neotask.lock.watchdog import LeaseState, LockLease, WatchDog


class _ScriptedLock:
    """按脚本返回续期结果，记录 regrab 调用。"""

    capabilities = LockCapabilities(
        renewable=True, fencing=False, cross_process=True
    )

    def __init__(self, statuses=(), regrab_ok=False):
        self.statuses = list(statuses)
        self.regrab_ok = regrab_ok
        self.extend_calls = 0
        self.regrab_calls = 0

    async def extend_status(self, key, ttl):
        self.extend_calls += 1
        result = self.statuses.pop(0) if self.statuses else ExtendResult.RENEWED
        if isinstance(result, Exception):
            raise result
        return result

    async def regrab(self, key, ttl):
        self.regrab_calls += 1
        return self.regrab_ok


def _lease(ttl: int = 30) -> LockLease:
    return LockLease(key="k", ttl=ttl, lost_event=asyncio.Event())


class TestWatchDogLeaseState:
    @pytest.mark.asyncio
    async def test_renew_keeps_lease_held(self):
        lock = _ScriptedLock([ExtendResult.RENEWED])
        lease = _lease()
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is True
        assert lease.state is LeaseState.HELD
        assert lease.renew_count == 1
        assert not lease.lost_event.is_set()

    @pytest.mark.asyncio
    async def test_owner_mismatch_loses_without_regrab(self):
        lock = _ScriptedLock([ExtendResult.MISMATCH], regrab_ok=True)
        lease = _lease()
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is False
        assert lease.state is LeaseState.LOST
        assert lease.reason == "owner-mismatch"
        assert lease.lost_event.is_set()
        assert lock.regrab_calls == 0

    @pytest.mark.asyncio
    async def test_missing_lock_is_regrabbed(self):
        lock = _ScriptedLock([ExtendResult.MISSING], regrab_ok=True)
        lease = _lease()
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is True
        assert lease.state is LeaseState.HELD
        assert lease.regrab_count == 1
        assert not lease.lost_event.is_set()

    @pytest.mark.asyncio
    async def test_missing_and_regrab_failure_loses_lock(self):
        lock = _ScriptedLock([ExtendResult.MISSING], regrab_ok=False)
        lease = _lease()
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is False
        assert lease.state is LeaseState.LOST
        assert lease.reason == "missing"
        assert lease.lost_event.is_set()

    @pytest.mark.asyncio
    async def test_transient_error_recovers_within_budget(self):
        lock = _ScriptedLock([RuntimeError("boom"), ExtendResult.RENEWED])
        lease = _lease(ttl=30)
        dog = WatchDog(lock)
        dog.GRACE_DELAYS = (0.01,)

        assert await dog._renew_once(lease) is True
        assert lease.state is LeaseState.HELD
        assert lease.renew_count == 1

    @pytest.mark.asyncio
    async def test_grace_budget_exhausted_marks_uncertain(self):
        lock = _ScriptedLock([RuntimeError("boom")])
        lease = _lease(ttl=1)  # 安全边界吃掉全部 TTL，预算为 0
        dog = WatchDog(lock)

        assert await dog._renew_once(lease) is False
        assert lease.state is LeaseState.LOST_UNCERTAIN
        assert lease.reason == "renewal-budget-exhausted"
        assert lease.lost_event.is_set()

    @pytest.mark.asyncio
    async def test_start_returns_lease_and_stop_releases(self):
        lock = _ScriptedLock()
        dog = WatchDog(lock, interval_ratio=0.01)

        lease = await dog.start("k", ttl=30)
        assert dog.is_running("k") is True
        assert dog.get_lease("k") is lease

        await dog.stop("k")
        assert lease.state is LeaseState.RELEASED
        assert dog.is_running("k") is False


class TestMemoryLockLease:
    @pytest.mark.asyncio
    async def test_capabilities_are_process_local(self):
        caps = MemoryLock().capabilities
        assert caps.renewable is False
        assert caps.fencing is False
        assert caps.cross_process is False

    @pytest.mark.asyncio
    async def test_ttl_none_holds_until_release(self):
        lock = MemoryLock()
        assert await lock.acquire("k", ttl=None) is True

        info = await lock.get_lock_info("k")
        assert info["expire_at"] is None
        assert info["ttl_remaining"] is None
        assert info["is_locked"] is True
        assert info["is_stale"] is False
        assert await lock.is_locked("k") is True
        assert await lock.extend("k", ttl=30) is True
        assert await lock.cleanup_stale_locks() == 0

        assert await lock.release("k") is True
        assert await lock.is_locked("k") is False

    @pytest.mark.asyncio
    async def test_default_ttl_still_expires(self):
        lock = MemoryLock()
        assert await lock.acquire("k") is True
        info = await lock.get_lock_info("k")
        assert info["expire_at"] is not None
        assert info["ttl_remaining"] is not None


class TestLockManagerRenewalPolicy:
    @pytest.mark.asyncio
    async def test_memory_lock_skips_watchdog(self):
        manager = LockManager(MemoryLock())

        assert await manager.acquire("k", ttl=30, auto_extend=True) is True
        assert manager._watchdog._tasks == {}

        assert await manager.release("k") is True

    @pytest.mark.asyncio
    async def test_renewable_lock_starts_watchdog(self):
        manager = LockManager(_RenewableLock())

        assert await manager.acquire("k", ttl=30, auto_extend=True) is True
        assert "k" in manager._watchdog._tasks

        assert await manager.release("k") is True
        assert manager._watchdog._tasks == {}


class _RenewableLock:
    capabilities = LockCapabilities(
        renewable=True, fencing=False, cross_process=True
    )

    def __init__(self):
        self.released = False

    async def acquire(self, key, ttl=30):
        return True

    async def release(self, key):
        self.released = True
        return True

    async def extend_status(self, key, ttl=30):
        return ExtendResult.RENEWED
