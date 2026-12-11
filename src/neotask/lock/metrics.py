"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: metrics.py
@Description: 锁可靠性计数器 - 续期失败、重取、丢失与过期 fence 拒绝
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/10
"""

import threading
from typing import Any, Dict

#: 续期失败的原因分类
RENEW_FAIL_REASONS = ("transient", "missing", "mismatch")


class LockMetrics:
    """锁可靠性计数器。

    挂在锁实例上，因此同一把锁的所有执行者共享计数；锁不可续期（内存锁）时
    计数保持为零，不代表异常。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._renew_fail: Dict[str, int] = dict.fromkeys(RENEW_FAIL_REASONS, 0)
        self._regrab_total = 0
        self._lost_total = 0
        self._lost_uncertain_total = 0
        self._stale_fence_total = 0

    def record_renew_fail(self, reason: str) -> None:
        """记录一次续期失败。

        Args:
            reason: ``transient``（瞬时异常）/ ``missing``（键缺失）/
                ``mismatch``（持有者变化）
        """
        with self._lock:
            self._renew_fail[reason] = self._renew_fail.get(reason, 0) + 1

    def record_regrab(self) -> None:
        """记录一次键缺失后的安全重取。"""
        with self._lock:
            self._regrab_total += 1

    def record_lost(self, uncertain: bool) -> None:
        """记录一次锁丢失。

        Args:
            uncertain: True 表示无法确认锁是否仍被他人持有
        """
        with self._lock:
            if uncertain:
                self._lost_uncertain_total += 1
            else:
                self._lost_total += 1

    def record_stale_fence(self) -> None:
        """记录一次过期 fence 的写入拒绝。"""
        with self._lock:
            self._stale_fence_total += 1

    def snapshot(self) -> Dict[str, Any]:
        """返回当前计数快照。"""
        with self._lock:
            return {
                "renew_fail": dict(self._renew_fail),
                "regrab_total": self._regrab_total,
                "lost_total": self._lost_total,
                "lost_uncertain_total": self._lost_uncertain_total,
                "stale_fence_total": self._stale_fence_total,
            }
