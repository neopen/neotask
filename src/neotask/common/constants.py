"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: constants.py
@Description: 常量定义
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 19:03
"""

from __future__ import annotations

#: 所有 Redis 键的统一根前缀。
#: 任务数据、状态索引、队列、锁、节点注册表、周期任务、死信队列等
#: 均由该前缀派生，便于与业务方共用同一个 Redis 实例时隔离命名空间。
REDIS_KEY_PREFIX = "neotask:"

#: 进度落库的最小时间间隔（秒），避免高频上报放大 SQLite 写入
DEFAULT_PROGRESS_FLUSH_INTERVAL = 0.2

#: 进度落库的最小增量阈值（0-1），与时间间隔取“或”关系
DEFAULT_PROGRESS_FLUSH_DELTA = 0.05

#: 写回缓存的批量落库间隔（秒），多个任务的进度合并到一个事务提交
DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL = 1.0

#: 生命周期缓存默认上限；超出后优先淘汰已结束任务
DEFAULT_LIFECYCLE_CACHE_MAX_SIZE = 1000

#: RUNNING 状态延迟落库窗口（秒）。0 表示立即落库（默认）；
#: >0 时仅支持独立原子认领的后端延迟落库，其它后端保持立即 CAS。
DEFAULT_RUNNING_PERSIST_DELAY = 0.0


class EventType:
    """事件总线事件名注册表。

    取普通常量类而非 ``str``-Enum：事件名会被写进日志、Web UI 与事件字典，
    而 mixin Enum 的 ``__str__`` / ``__format__`` 语义在 Python 3.11 发生变更，
    ``f"{event_type}"`` 在部分版本得到 ``"EventType.COMPLETED"`` 而非
    ``"task.completed"``。纯字符串常量与既有裸字符串订阅方式逐字节等价，
    不需要为字典键与格式化行为赌版本差异。

    前 10 项为 1.0.x 已有事件，``CHECKPOINTED`` / ``COST_REPORTED`` 由 v1.1.0
    新增，``WAITING`` / ``SIGNAL_RECEIVED`` / ``SIGNAL_REVERTED`` 由 v1.3.0
    人工介入新增，``EVALUATION_REPORTED`` 由 v1.14.0 Evals 写读链路新增。
    """

    CREATED = "task.created"
    STARTED = "task.started"
    COMPLETED = "task.completed"
    FAILED = "task.failed"
    CANCELLED = "task.cancelled"
    RETRY = "task.retry"
    PROGRESS = "task.progress"
    STATUS_CHANGED = "task.status_changed"
    DELETED = "task.deleted"
    RECLAIMED = "task.reclaimed"
    CHECKPOINTED = "task.checkpointed"
    COST_REPORTED = "task.cost_reported"
    EVALUATION_REPORTED = "task.evaluation_reported"
    WAITING = "task.waiting"
    SIGNAL_RECEIVED = "task.signal_received"
    #: signal 已生效但重新入队失败、任务回退到 waiting 时发布
    SIGNAL_REVERTED = "task.signal_reverted"
    PAUSED = "task.paused"
    RESUMED = "task.resumed"


class SystemPriority:
    """仅系统内部使用的保留优先级带，高于全部用户优先级。

    用户优先级固定为 ``0..3``；本类不扩展 ``TaskPriority`` 枚举，避免系统
    档位成为公开可传值。数值越小越先出队，具体数值是实现细节，契约只承诺
    “高于用户带、仅内部可用”。
    """

    MIN = -8
    MAX = -1
    SIGNAL = -3      # signal 唤醒续跑（最高）
    TIMEOUT = -2     # 执行/等待超时后的重派
    RECOVERY = -1    # 启动恢复、死节点/孤儿回收
    RESUME = -4      # 暂停任务恢复执行
    ALL = frozenset(range(MIN, MAX + 1))


class RequeueSource:
    """系统内部重排队来源（用于指标区分，不写入任务记录）。"""

    SIGNAL = "signal"
    TIMEOUT = "timeout"
    RECOVERY = "recovery"
    RESUME = "resume"


class FailureReason:
    """任务失败原因标识（写入 ``Task.failure_reason``）。

    ``failure_reason`` 是可本地化的自由文本，本类只固定锁可靠性相关的取值，
    便于调用方按稳定字符串过滤。``stale_fence`` 不会写入任务记录：
    过期执行者的写入按 fencing 语义被丢弃，任务终态由当前 fence 持有者决定，
    该原因只体现在日志与指标里。
    """

    LOCK_LOST = "lock_lost"
    LOCK_LOST_UNCERTAIN = "lock_lost_uncertain"
    STALE_FENCE = "stale_fence"


def redis_key(name: str) -> str:
    """为 Redis 键拼接统一根前缀。

    已带有根前缀的名称会原样返回，避免重复叠加
    （例如周期任务存储的 ``key_prefix`` 本身就以 ``neotask:`` 开头）。

    Args:
        name: 不含根前缀的键名，如 ``task:TSK001`` 或 ``queue:priority``

    Returns:
        完整键名，如 ``neotask:task:TSK001``
    """
    if name.startswith(REDIS_KEY_PREFIX):
        return name
    return f"{REDIS_KEY_PREFIX}{name}"
