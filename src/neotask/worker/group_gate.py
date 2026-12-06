"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: group_gate.py
@Description: 进程内分组准入（并发上限 + 令牌桶）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/5
"""

import asyncio
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, Optional

from neotask.common.logger import debug
from neotask.models.config import GroupLimit

#: 默认限流按分组名动态建档；无上限时新分组名会持续占用内存
DEFAULT_MAX_DYNAMIC_GROUPS = 1024


@dataclass
class _GroupState:
    """单个分组的运行时配额状态"""

    limit: GroupLimit
    running: int = 0
    tokens: float = 0.0
    last_refill: float = 0.0
    deferrals: int = 0
    waiters: int = 0
    event: Optional[asyncio.Event] = None


class GroupGate:
    """进程内分组准入。

    所有计数与令牌判断都在同一把线程锁内完成，锁内不做 ``await``；
    ``acquire`` 仅作为「无法重新入队」时的回退路径。未配置任何限流
    的分组不建档，热路径上只多一次字典查找。

    显式配置的分组常驻；仅由 ``default`` 覆盖的分组按需建档，并在超过
    ``max_dynamic_groups`` 时按 LRU 淘汰空闲分组（无执行中任务、无等待者）。
    被淘汰分组的令牌桶与分项延迟计数会重置，全局延迟总数保留。
    """

    def __init__(
            self,
            limits: Optional[Dict[str, GroupLimit]] = None,
            default: Optional[GroupLimit] = None,
            max_dynamic_groups: int = DEFAULT_MAX_DYNAMIC_GROUPS,
    ):
        self._limits: Dict[str, GroupLimit] = dict(limits or {})
        self._default = default if default is not None and default.enabled else None
        self._states: OrderedDict[str, _GroupState] = OrderedDict()
        self._explicit_groups = {
            group for group, limit in self._limits.items() if limit.enabled
        }
        self._max_dynamic_groups = max(1, int(max_dynamic_groups))
        self._total_deferrals = 0
        self._lock = threading.Lock()

        now = time.monotonic()
        for group in self._explicit_groups:
            self._states[group] = self._new_state(self._limits[group], now)

    @staticmethod
    def _new_state(limit: GroupLimit, now: float) -> _GroupState:
        return _GroupState(
            limit=limit,
            tokens=float(limit.burst or 0),
            last_refill=now,
        )

    def has_limit(self, group: Optional[str]) -> bool:
        """该分组是否参与门控"""
        if not group:
            return False
        if group in self._limits:
            return self._limits[group].enabled
        return self._default is not None

    def _state_for(self, group: str) -> Optional[_GroupState]:
        state = self._states.get(group)
        if state is not None:
            self._states.move_to_end(group)
            return state
        if self._default is None:
            return None
        if len(self._states) >= self._max_dynamic_groups:
            self._evict_idle_dynamic()
        state = self._new_state(self._default, time.monotonic())
        self._states[group] = state
        return state

    def _evict_idle_dynamic(self) -> int:
        """淘汰最早建档的空闲动态分组，返回淘汰数量

        执行中或有等待者的分组不能淘汰，否则并发计数与唤醒事件会丢失；
        若当前所有分组都活跃，允许暂时超出上限，待 release 后再次回收。
        """
        evicted = 0
        for group in list(self._states):
            if len(self._states) < self._max_dynamic_groups:
                break
            if group in self._explicit_groups:
                continue
            state = self._states[group]
            if state.running > 0 or state.waiters > 0:
                continue
            self._states.pop(group, None)
            evicted += 1
        return evicted

    def try_acquire(self, group: str, now: Optional[float] = None) -> bool:
        """非阻塞准入：并发与速率同时满足才返回 True"""
        if not self.has_limit(group):
            return True

        with self._lock:
            state = self._state_for(group)
            if state is None:
                return True

            current = time.monotonic() if now is None else now
            limit = state.limit
            if limit.rate is not None:
                elapsed = max(0.0, current - state.last_refill)
                state.tokens = min(
                    float(limit.burst or 0),
                    state.tokens + elapsed * limit.rate / limit.per_seconds,
                )
                state.last_refill = current

            if (
                    limit.max_concurrency is not None
                    and state.running >= limit.max_concurrency
            ):
                return False
            if limit.rate is not None and state.tokens < 1.0:
                return False

            state.running += 1
            if limit.rate is not None:
                state.tokens -= 1.0
            return True

    async def acquire(self, group: str) -> None:
        """阻塞等待名额（仅队列拒绝重新入队时使用）"""
        waiting: Optional[_GroupState] = None
        try:
            while True:
                if self.try_acquire(group):
                    return

                with self._lock:
                    state = self._state_for(group)
                    if state is None:
                        return
                    if state is not waiting:
                        if waiting is not None:
                            waiting.waiters = max(0, waiting.waiters - 1)
                        state.waiters += 1
                        waiting = state
                    if state.event is None:
                        state.event = asyncio.Event()
                    event = state.event
                    limit = state.limit

                event.clear()
                # 先复查一次：release 可能发生在 try_acquire 与 clear 之间
                if self.try_acquire(group):
                    return

                if limit.rate is not None:
                    wait = limit.per_seconds / limit.rate
                else:
                    wait = 0.5
                wait = max(0.01, min(0.5, wait))
                try:
                    await asyncio.wait_for(event.wait(), timeout=wait)
                except asyncio.TimeoutError:
                    # 纯速率限制没有 release 唤醒，靠这里按令牌补充节奏复查
                    pass
        finally:
            if waiting is not None:
                with self._lock:
                    waiting.waiters = max(0, waiting.waiters - 1)

    def release(self, group: str) -> None:
        """释放并发名额；不退还令牌（令牌代表启动次数）"""
        if not group:
            return
        event = None
        with self._lock:
            state = self._states.get(group)
            if state is None:
                return
            state.running = max(0, state.running - 1)
            event = state.event
            self._evict_idle_dynamic()
        if event is not None:
            event.set()

    def record_deferral(self, group: str) -> None:
        """记录一次因准入失败而重新入队"""
        with self._lock:
            self._total_deferrals += 1
            state = self._states.get(group)
            if state is None:
                return
            state.deferrals += 1
            if state.deferrals == 1:
                debug(
                    f"Task group '{group}' reached its limit; "
                    "tasks are deferred and re-queued"
                )

    def group_running(self) -> Dict[str, int]:
        """当前各分组执行中数量"""
        with self._lock:
            return {
                group: state.running
                for group, state in self._states.items()
                if state.running > 0
            }

    def group_deferrals(self) -> Dict[str, int]:
        """各分组累计延迟入队次数"""
        with self._lock:
            return {
                group: state.deferrals
                for group, state in self._states.items()
                if state.deferrals > 0
            }

    def total_deferrals(self) -> int:
        with self._lock:
            return self._total_deferrals

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        """调试快照：running / available_tokens / deferrals"""
        with self._lock:
            return {
                group: {
                    "running": state.running,
                    "available_tokens": (
                        round(state.tokens, 3)
                        if state.limit.rate is not None else None
                    ),
                    "deferrals": state.deferrals,
                }
                for group, state in self._states.items()
            }
