"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: config.py
@Description: 配置 - 包含所有模块的配置类
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 18:23
"""

import math
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional, Literal, Union

from neotask.common.constants import (
    DEFAULT_LIFECYCLE_CACHE_MAX_SIZE,
    DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL,
    DEFAULT_PROGRESS_FLUSH_DELTA,
    DEFAULT_PROGRESS_FLUSH_INTERVAL,
    DEFAULT_RUNNING_PERSIST_DELAY,
)
from neotask.executor import ExecutorType


class StorageType(str, Enum):
    """存储后端类型枚举

    继承 ``str`` 以兼容历史字符串配置（``"memory"`` / ``"sqlite"`` / ``"redis"``），
    各配置类的 ``__post_init__`` 会把字符串归一化为枚举成员。
    """

    MEMORY = "memory"
    SQLITE = "sqlite"
    REDIS = "redis"

    def __str__(self) -> str:
        return self.value

    @classmethod
    def coerce(cls, value: Union["StorageType", str]) -> "StorageType":
        """把字符串或枚举统一转换为 :class:`StorageType`"""
        try:
            return cls(value)
        except ValueError as exc:
            raise ValueError(f"Unknown storage type: {value}") from exc


def _validate_group_commit(max_batch: Any, window_ms: Any) -> None:
    if (
            isinstance(max_batch, bool)
            or not isinstance(max_batch, int)
            or max_batch < 1
    ):
        raise ValueError(
            "sqlite_group_commit_max_batch must be a positive integer"
        )
    if (
            isinstance(window_ms, bool)
            or not isinstance(window_ms, (int, float))
            or not math.isfinite(float(window_ms))
            or float(window_ms) < 0
    ):
        raise ValueError(
            "sqlite_group_commit_window_ms must be a non-negative finite number"
        )


@dataclass
class StorageConfig:
    """存储配置"""

    type: StorageType = StorageType.MEMORY
    redis_url: Optional[str] = None
    redis_max_connections: int = 50          # 每个仓储客户端连接池上限
    sqlite_path: Optional[str] = None

    # SQLite 高并发选项
    sqlite_wal: bool = True                 # 启用 WAL，读写并发
    sqlite_synchronous: str = "NORMAL"      # WAL 下避免每次提交 fsync
    sqlite_busy_timeout: float = 30.0       # 写锁冲突等待时间（秒）
    # SQLite 写批处理（group commit，v1.14 C4b）：默认关闭；开启后并发
    # run_transaction 合并为一次 BEGIN/COMMIT（失败时整批回滚并逐条重放）。
    sqlite_group_commit: bool = False
    sqlite_group_commit_max_batch: int = 16     # 单批最多合并事务数（>=1）
    sqlite_group_commit_window_ms: float = 1.0  # 合并窗口（毫秒，>=0；0 立即提交）
    persist_queue: bool = True              # 队列是否落盘；关闭后由任务表重建

    def __post_init__(self) -> None:
        self.type = StorageType.coerce(self.type)
        _validate_group_commit(
            self.sqlite_group_commit_max_batch,
            self.sqlite_group_commit_window_ms,
        )

    @classmethod
    def memory(cls) -> "StorageConfig":
        """创建内存存储配置"""
        return cls(type=StorageType.MEMORY)

    @classmethod
    def redis(cls, url: str, max_connections: int = 50) -> "StorageConfig":
        """创建Redis存储配置

        Args:
            url: Redis 连接地址
            max_connections: 单个仓储客户端连接池上限，需 >= worker 并发数
        """
        return cls(
            type=StorageType.REDIS,
            redis_url=url,
            redis_max_connections=max_connections,
        )

    @classmethod
    def sqlite(
            cls,
            path: str = "/data/neotask.db",
            *,
            wal: bool = True,
            synchronous: str = "NORMAL",
            busy_timeout: float = 30.0,
            persist_queue: bool = True,
            group_commit: bool = False,
            group_commit_max_batch: int = 16,
            group_commit_window_ms: float = 1.0,
    ) -> "StorageConfig":

        """创建SQLite存储配置"""
        return cls(
            type=StorageType.SQLITE,
            sqlite_path=path,
            sqlite_wal=wal,
            sqlite_synchronous=synchronous,
            sqlite_busy_timeout=busy_timeout,
            persist_queue=persist_queue,
            sqlite_group_commit=group_commit,
            sqlite_group_commit_max_batch=group_commit_max_batch,
            sqlite_group_commit_window_ms=group_commit_window_ms,
        )


@dataclass
class LockConfig:
    """分布式锁配置"""

    type: Literal["memory", "redis"] = "memory"
    redis_url: Optional[str] = None
    redis_max_connections: int = 50          # 锁客户端连接池上限
    lock_timeout: int = 30
    heartbeat_interval: int = 10
    watch_dog_enabled: bool = True

    @classmethod
    def memory(cls) -> "LockConfig":
        """创建内存锁配置"""
        return cls(type="memory")

    @classmethod
    def redis(cls, url: str, timeout: int = 30, max_connections: int = 50) -> "LockConfig":
        """创建Redis锁配置"""
        return cls(
            type="redis",
            redis_url=url,
            lock_timeout=timeout,
            redis_max_connections=max_connections,
        )


@dataclass
class WorkerConfig:
    """Worker池配置"""

    max_concurrent: int = 10
    prefetch_size: int = 20
    min_threshold: int = 5
    task_timeout: int = 300
    retry_max: int = 3
    retry_delay: float = 1.0

    @classmethod
    def default(cls) -> "WorkerConfig":
        """创建默认Worker配置"""
        return cls()

    @classmethod
    def high_performance(cls) -> "WorkerConfig":
        """创建高性能Worker配置"""
        return cls(max_concurrent=50, prefetch_size=100)



@dataclass
class HeartbeatConfig:
    """心跳配置"""
    interval: float = 5.0  # 心跳间隔（秒）
    timeout: float = 20.0  # 心跳超时（秒）
    cleanup_interval: float = 30.0  # 清理检查间隔
    max_reclaim_per_cycle: int = 100  # 每周期最大回收数量


@dataclass
class QueueConfig:
    """队列配置"""

    max_size: int = 1000
    priority_levels: int = 4
    delayed_queue_check_interval: float = 0.1

    @classmethod
    def default(cls) -> "QueueConfig":
        """创建默认队列配置"""
        return cls()


@dataclass
class WebUIConfig:
    """Web UI配置"""

    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = 8080
    auto_open: bool = False
    enable_websocket: bool = True
    token: Optional[str] = None

    @classmethod
    def disable(cls) -> "WebUIConfig":
        """创建禁用Web UI配置"""
        return cls(enabled=False)

    @classmethod
    def enable(cls, port: int = 8080, auto_open: bool = False,
               host: str = "127.0.0.1", token: Optional[str] = None) -> "WebUIConfig":
        """创建启用 Web UI 的配置；写接口可选启用 token。"""
        return cls(enabled=True, host=host, port=port, auto_open=auto_open, token=token)


@dataclass
class ExecutorConfig:
    """执行器配置

    ``type`` 既可为内置执行器（async/thread/process/class/auto），也可为
    ``neotask.executors`` 注册表中的自定义执行器名；``options`` 是执行器构造期
    的不透明参数，原样交给自定义工厂，核心不解释。
    """

    type: str = "async"  # async, thread, process, class, auto 或注册名
    max_workers: Optional[int] = None
    options: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def async_executor(cls) -> "ExecutorConfig":
        """创建异步执行器配置"""
        return cls(type="async")

    @classmethod
    def thread_executor(cls, max_workers: int = 10) -> "ExecutorConfig":
        """创建线程执行器配置"""
        return cls(type="thread", max_workers=max_workers)

    @classmethod
    def process_executor(cls, max_workers: int = None) -> "ExecutorConfig":
        """创建进程执行器配置"""
        return cls(type="process", max_workers=max_workers)

    @classmethod
    def registered(cls, name: str, options: Optional[Dict[str, Any]] = None) -> "ExecutorConfig":
        """引用 ``neotask.executors`` 注册表中的自定义执行器。"""
        return cls(type=name, options=dict(options or {}))


@dataclass
class DistributedConfig:
    """分布式配置"""
    node_id: str = ""
    redis_url: Optional[str] = None
    enable_heartbeat: bool = True
    heartbeat_interval: int = 5
    enable_election: bool = False
    shard_count: int = 1


@dataclass(frozen=True)
class GroupLimit:
    """单个任务分组的准入上限。

    ``max_concurrency`` 与 ``rate`` 可单独或同时配置；两者都为 None 时等价于
    不限流。``rate`` 统计的是「启动次数」，``burst`` 默认等于 ``rate``。
    """

    max_concurrency: Optional[int] = None
    rate: Optional[int] = None
    per_seconds: float = 1.0
    burst: Optional[int] = None

    def __post_init__(self) -> None:
        if self.max_concurrency is not None and self.max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if self.rate is not None:
            if self.rate < 1:
                raise ValueError("rate must be >= 1")
            if self.per_seconds <= 0:
                raise ValueError("per_seconds must be > 0")
            if self.burst is not None and self.burst < 1:
                raise ValueError("burst must be >= 1")
            if self.burst is None:
                object.__setattr__(self, "burst", self.rate)

    @property
    def enabled(self) -> bool:
        """是否真正限制执行（两个维度都为 None 时不参与门控）"""
        return self.max_concurrency is not None or self.rate is not None


def coerce_group_limit(value: Any) -> GroupLimit:
    """把 ``GroupLimit`` 或同名字典归一化为 ``GroupLimit``"""
    if isinstance(value, GroupLimit):
        return value
    if isinstance(value, Mapping):
        try:
            return GroupLimit(**value)
        except TypeError as exc:
            raise TypeError(f"Invalid group limit: {value!r}") from exc
    raise TypeError(f"group limit must be GroupLimit or mapping, got {type(value)!r}")


def coerce_group_limits(
        value: Optional[Mapping[str, Any]]
) -> Dict[str, GroupLimit]:
    """归一化分组上限映射，并拒绝空分组名"""
    if not value:
        return {}
    limits: Dict[str, GroupLimit] = {}
    for name, spec in value.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError("group name must be a non-empty string")
        limits[name] = coerce_group_limit(spec)
    return limits


@dataclass
class BudgetLimit:
    """Session 级预算上限（v1.14 P2）。

    配置在 ``TaskPoolConfig.session_budgets`` / ``SchedulerConfig.session_budgets`` /
    ``EngineConfig.session_budgets``，键为 ``session_id``；该会话下的任务提交时
    自动加入对应预算作用域并按会话汇总约束。至少配置一个非 None 上限。
    """

    max_cost: Optional[float] = None
    max_tokens: Optional[int] = None

    def __post_init__(self) -> None:
        if self.max_cost is None and self.max_tokens is None:
            raise ValueError("budget limit requires max_cost or max_tokens")
        if self.max_cost is not None:
            if isinstance(self.max_cost, bool) or not isinstance(
                self.max_cost, (int, float)
            ):
                raise ValueError("max_cost must be a number")
            cost = float(self.max_cost)
            if not math.isfinite(cost) or cost < 0:
                raise ValueError("max_cost must be finite and >= 0")
            object.__setattr__(self, "max_cost", cost)
        if self.max_tokens is not None:
            if isinstance(self.max_tokens, bool) or not isinstance(
                self.max_tokens, int
            ):
                raise ValueError("max_tokens must be an integer")
            if self.max_tokens < 0:
                raise ValueError("max_tokens must be >= 0")


def coerce_budget_limit(value: Any) -> BudgetLimit:
    """把 ``BudgetLimit`` 或同名字典归一化为 ``BudgetLimit``。"""
    if isinstance(value, BudgetLimit):
        return value
    if isinstance(value, Mapping):
        unknown = sorted(set(value) - {"max_cost", "max_tokens"})
        if unknown:
            raise ValueError(f"unsupported budget limit keys: {unknown}")
        try:
            return BudgetLimit(**value)
        except TypeError as exc:
            raise TypeError(f"Invalid budget limit: {value!r}") from exc
    raise TypeError(
        f"budget limit must be BudgetLimit or mapping, got {type(value)!r}"
    )


def coerce_session_budgets(
        value: Optional[Mapping[str, Any]],
) -> Dict[str, BudgetLimit]:
    """归一化会话预算映射；拒绝非映射、空/超长 session_id 与未知字段。"""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError("session_budgets must be a mapping of session_id to budget limit")
    if not value:
        return {}
    limits: Dict[str, BudgetLimit] = {}
    for session_id, spec in value.items():
        if (
            not isinstance(session_id, str)
            or not session_id.strip()
            or len(session_id) > 128
        ):
            raise ValueError(
                "session budget key must be a non-empty string of at most 128 characters"
            )
        limits[session_id] = coerce_budget_limit(spec)
    return limits


@dataclass
class EventStoreConfig:
    """持久化事件配置（v1.6，默认关闭）。

    关闭时行为与 v1.5.1 完全一致：不建事件表/键，不产生额外写入。
    保留期与 ``prune_interval`` 取 ``0`` 表示不按时间清理（仍受容量上限约束）。
    """

    enabled: bool = False
    persist_progress: bool = False

    #: 生命周期事件保留期（秒）；0 表示不按时间清理
    terminal_retention_seconds: int = 86400
    #: 进度事件保留期（秒）；0 表示不按时间清理，仅 persist_progress 时生效
    progress_retention_seconds: int = 3600
    #: 单节点事件总量上限
    max_total_events: int = 1_000_000
    #: 单任务事件条数上限
    max_events_per_task: int = 1_000
    #: 总量超限策略：reject 直接拒绝；prune_terminal 先清理最旧生命周期事件
    overflow_policy: str = "reject"
    #: 周期清理间隔（秒）；<=0 关闭周期清理
    prune_interval: float = 60.0
    prune_batch_size: int = 1_000

    delivery_poll_interval: float = 0.5
    delivery_batch_size: int = 100
    delivery_max_attempts: int = 5
    delivery_retry_base_seconds: float = 1.0
    delivery_retry_max_seconds: float = 300.0

    max_dead_letters: int = 10_000
    #: 死信保留期（秒）；0 表示不按时间清理
    dead_letter_retention_seconds: int = 604_800

    def __post_init__(self) -> None:
        if self.terminal_retention_seconds < 0:
            raise ValueError("terminal_retention_seconds must be >= 0")
        if self.progress_retention_seconds < 0:
            raise ValueError("progress_retention_seconds must be >= 0")
        if self.max_total_events < 1:
            raise ValueError("max_total_events must be >= 1")
        if self.max_events_per_task < 1:
            raise ValueError("max_events_per_task must be >= 1")
        if self.overflow_policy not in ("reject", "prune_terminal"):
            raise ValueError("overflow_policy must be 'reject' or 'prune_terminal'")
        if self.prune_interval < 0:
            raise ValueError("prune_interval must be >= 0")
        if self.prune_batch_size < 1:
            raise ValueError("prune_batch_size must be >= 1")
        if self.delivery_poll_interval <= 0:
            raise ValueError("delivery_poll_interval must be > 0")
        if self.delivery_batch_size < 1:
            raise ValueError("delivery_batch_size must be >= 1")
        if self.delivery_max_attempts < 1:
            raise ValueError("delivery_max_attempts must be >= 1")
        if self.delivery_retry_base_seconds <= 0:
            raise ValueError("delivery_retry_base_seconds must be > 0")
        if self.delivery_retry_max_seconds < self.delivery_retry_base_seconds:
            raise ValueError(
                "delivery_retry_max_seconds must be >= delivery_retry_base_seconds"
            )
        if self.max_dead_letters < 1:
            raise ValueError("max_dead_letters must be >= 1")
        if self.dead_letter_retention_seconds < 0:
            raise ValueError("dead_letter_retention_seconds must be >= 0")


def coerce_event_store(value: Any) -> EventStoreConfig:
    """把 ``EventStoreConfig``、同名字典或 None 归一化为配置对象。"""
    if value is None:
        return EventStoreConfig()
    if isinstance(value, EventStoreConfig):
        return value
    if isinstance(value, Mapping):
        try:
            return EventStoreConfig(**value)
        except TypeError as exc:
            raise TypeError(f"Invalid event store config: {value!r}") from exc
    raise TypeError(
        f"event store config must be EventStoreConfig or mapping, got {type(value)!r}"
    )


@dataclass
class TaskPoolConfig:
    """TaskPool配置 - 专注于即时任务"""

    # 存储配置
    storage_type: StorageType = StorageType.MEMORY
    sqlite_path: str = "/data/neotask.db"
    redis_url: Optional[str] = None
    redis_max_connections: int = 50  # Redis 仓储/锁客户端连接池上限
    persist_queue: bool = True  # SQLite 下是否持久化队列；关闭后重启由任务表重建
    # SQLite 组提交（v1.14 C4b）：默认关闭；开启后并发事务合并提交
    sqlite_group_commit: bool = False
    sqlite_group_commit_max_batch: int = 16
    sqlite_group_commit_window_ms: float = 1.0

    # 执行器配置
    executor_type: Union[str, ExecutorType] = ExecutorType.ASYNC
    max_workers: int = 10
    #: 执行器构造期不透明参数（交给自定义工厂）；内置执行器忽略
    executor_options: Dict[str, Any] = field(default_factory=dict)

    # Worker配置
    worker_concurrency: int = 10
    prefetch_size: int = 20
    task_timeout: Optional[float] = None  # 任务默认超时时间（秒）

    # 分组限流（进程内）：任务按 group 限制执行并发与启动速率
    group_limits: Dict[str, GroupLimit] = field(default_factory=dict)
    #: 未在 group_limits 中登记的分组使用的默认上限；None 表示不限流
    group_limit_default: Optional[GroupLimit] = None
    #: True 时提交未登记分组直接抛 UnknownGroupError；False 时告警一次后不限流
    strict_groups: bool = False
    #: 准入失败后重新入队的延迟（秒），避免饱和分组占住 worker
    rate_limit_defer_interval: float = 0.05

    # 队列配置
    queue_max_size: int = 10000
    priority_levels: int = 4

    # 事件总线背压：默认无界队列保持向后兼容；有界队列满时丢弃新事件并计数告警
    event_queue_max_size: Optional[int] = None  # 待处理事件队列上限；None 不设硬上限
    event_overflow_policy: str = "drop"  # 队列满时策略，目前仅支持 drop
    event_slow_handler_threshold: float = 1.0  # 单回调耗时告警阈值（秒）

    # 持久化事件（v1.6）：默认关闭；启用后与状态写入同事务
    event_store: EventStoreConfig = field(default_factory=EventStoreConfig)

    # 锁配置
    lock_type: str = "memory"
    lock_timeout: int = 30

    # 监控配置
    enable_metrics: bool = True
    enable_health_check: bool = True
    enable_reporter: bool = False

    # 重试配置
    max_retries: int = 3
    retry_delay: float = 1.0

    # v1.7 幂等提交：记录保留期（秒），独立于任务 ttl；0 表示不保留记录
    idempotency_ttl: int = 86400
    # v1.7 可索引的 metadata 键白名单；只有登记的键承诺索引查询
    metadata_index_keys: List[str] = field(default_factory=list)
    # v1.7 失败任务保存的堆栈上限（字节）；0 关闭
    error_traceback_max_bytes: int = 4096

    # 进度落库节流（时间间隔 或 增量阈值任一满足即写入）
    progress_flush_interval: float = DEFAULT_PROGRESS_FLUSH_INTERVAL
    progress_flush_delta: float = DEFAULT_PROGRESS_FLUSH_DELTA
    # 写回缓存：后台批量落库间隔（<=0 关闭写回，进度改为即时写入）
    progress_flush_batch_interval: float = DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL
    # RUNNING 状态延迟落库窗口（秒）：0 立即落库；>0 时在窗口内完成的任务
    # 跳过 RUNNING 写入，只写一次终态（含 started_at）。窗口内任务在存储中仍
    # 显示为 PENDING，回收器/心跳看不到它，请保持窗口远小于 reclaimer_interval。
    running_persist_delay: float = DEFAULT_RUNNING_PERSIST_DELAY
    # 生命周期缓存上限，超出后优先淘汰已结束任务
    cache_max_size: int = DEFAULT_LIFECYCLE_CACHE_MAX_SIZE

    # 断点续跑：任务内保存的状态快照，恢复时注入 task.data["__checkpoint__"]
    enable_checkpoint: bool = True
    checkpoint_keep_versions: int = 5  # 单个任务保留的历史版本数

    # 人工介入：等待外部信号的默认超时（秒）；None/0 表示不超时。
    # 单次 wait_for_signal(timeout=...) 优先于该默认值。
    waiting_timeout: Optional[float] = None
    # 等待超时扫描间隔（秒）；<=0 关闭后台扫描（仍可手动调用清理接口）
    waiting_scan_interval: float = 30.0

    # 共享上下文（Blackboard，v1.14）：全局条目上限；None 表示不限制。
    # 达到上限时按最近访问时间淘汰最久未使用的键（跨全部 scope 生效）。
    blackboard_max_entries: Optional[int] = None
    #: v1.14 P2 Session 级预算：session_id -> BudgetLimit/字典；匹配会话的任务自动
    #: 加入预算作用域并按会话汇总执行 max_cost/max_tokens 上限
    session_budgets: Dict[str, BudgetLimit] = field(default_factory=dict)

    # 预取配置
    enable_prefetch: bool = True
    prefetch_min_threshold: int = 5

    # 终态任务保留：周期清理 SUCCESS/FAILED/CANCELLED，避免内存与存储
    # （尤其 Redis 键）随任务量无限增长。默认按任务自身 ttl 清理。
    enable_terminal_cleanup: bool = True
    terminal_cleanup_interval: float = 60.0  # 扫描间隔（秒）
    terminal_retention_seconds: int = 0      # 0 = 使用任务自身 ttl

    # 停机行为：为 True 时把未到期的延迟任务立即转入优先队列并等待执行；
    # 默认 False 保持原有“未到期任务留待下次启动”的兼容行为
    drain_delayed_on_shutdown: bool = False

    # 多进程角色（v1.9）：worker 只执行任务，维护/事件消费由 control 进程承担
    maintenance_enabled: bool = True  # 终态清理、等待超时扫描、事件清理
    event_dispatcher_enabled: bool = True  # 持久化事件消费者
    startup_recovery_enabled: bool = True  # 启动时恢复 PENDING / abandoned RUNNING
    # 停机排空范围：shared 等待共享队列清空（单进程兼容）；local 只排空本进程在途
    shutdown_drain_scope: str = "shared"

    # 回收配置
    enable_reclaimer: bool = True  # 是否启用任务回收器
    reclaimer_interval: float = 30.0  # 回收器扫描间隔（秒）
    enable_heartbeat: bool = True  # 是否启用心跳
    heartbeat_interval: int = 5  # 心跳间隔（秒）
    heartbeat_timeout: int = 20  # 心跳超时（秒）
    enable_dead_letter: bool = True  # 是否启用死信队列
    dead_letter_max_size: int = 10000  # 死信队列最大容量
    dead_letter_ttl: int = 604800  # 死信保留时间（秒，默认7天）

    # 节点标识
    node_id: str = ""

    def __setattr__(self, name: str, value) -> None:
        # executor_type 同时接受内置枚举与自定义注册名：内置名归一化为枚举，
        # 其余字符串作为 ``neotask.executors`` 注册名原样保留（存在性在执行器
        # 创建时由工厂校验）。归一化让下游按枚举身份比较不失效。
        if name == "executor_type" and isinstance(value, str):
            try:
                value = ExecutorType(value.lower())
            except ValueError:
                pass
        super().__setattr__(name, value)

    def __post_init__(self):
        self.storage_type = StorageType.coerce(self.storage_type)
        self.group_limits = coerce_group_limits(self.group_limits)
        self.event_store = coerce_event_store(self.event_store)
        self.session_budgets = coerce_session_budgets(self.session_budgets)
        if self.group_limit_default is not None:
            self.group_limit_default = coerce_group_limit(self.group_limit_default)
        if self.rate_limit_defer_interval <= 0:
            raise ValueError("rate_limit_defer_interval must be > 0")
        if self.idempotency_ttl < 0:
            raise ValueError("idempotency_ttl must be >= 0")
        if self.error_traceback_max_bytes < 0:
            raise ValueError("error_traceback_max_bytes must be >= 0")
        if self.blackboard_max_entries is not None:
            if (
                isinstance(self.blackboard_max_entries, bool)
                or not isinstance(self.blackboard_max_entries, int)
                or self.blackboard_max_entries < 1
            ):
                raise ValueError(
                    "blackboard_max_entries must be a positive integer or None"
                )
        _validate_group_commit(
            self.sqlite_group_commit_max_batch,
            self.sqlite_group_commit_window_ms,
        )
        self.metadata_index_keys = [
            str(key) for key in self.metadata_index_keys if str(key).strip()
        ]
        if self.event_store.enabled and self.running_persist_delay > 0:
            raise ValueError(
                "running_persist_delay must be 0 when event_store is enabled"
            )
        if self.shutdown_drain_scope not in ("shared", "local"):
            raise ValueError("shutdown_drain_scope must be 'shared' or 'local'")
        if not self.node_id:
            import os
            import socket
            # 多进程部署时同一台机器的 hostname 相同，追加 pid 保证每个进程
            # 在 Redis 节点注册表中是独立节点，避免心跳/回收器把它们当成同一个节点
            self.node_id = f"{socket.gethostname()}-{os.getpid()}"

    @classmethod
    def memory(cls, node_id: Optional[str] = None) -> "TaskPoolConfig":
        """创建内存存储配置"""
        config = cls(storage_type=StorageType.MEMORY)
        if node_id:
            config.node_id = node_id
        return config

    @classmethod
    def sqlite(cls, path: str = "/data/neotask.db", node_id: Optional[str] = None) -> "TaskPoolConfig":
        """创建SQLite存储配置"""
        config = cls(storage_type=StorageType.SQLITE, sqlite_path=path)
        if node_id:
            config.node_id = node_id
        return config

    @classmethod
    def redis(
            cls,
            url: str,
            node_id: Optional[str] = None,
            enable_prefetch: Optional[bool] = None,
            prefetch_size: Optional[int] = None,
    ) -> "TaskPoolConfig":
        """创建Redis存储配置

        多进程共享同一 Redis 队列时，任务锁也必须使用 Redis 分布式锁，
        否则锁只在进程内生效，回收器可能把其他进程正在执行的任务判为孤儿。
        """
        config = cls(storage_type=StorageType.REDIS, redis_url=url, lock_type="redis")
        if node_id:
            config.node_id = node_id
        if enable_prefetch is not None:
            config.enable_prefetch = enable_prefetch
        if prefetch_size is not None:
            config.prefetch_size = prefetch_size

        return config

    @classmethod
    def production(
            cls,
            storage: Union[str, StorageType],
            *,
            sqlite_path: str = "/data/neotask.db",
            redis_url: Optional[str] = None,
            node_id: Optional[str] = None,
            durable_events: bool = False,
    ) -> "TaskPoolConfig":
        """创建生产预设配置（v1.12）

        仅接受持久化存储（sqlite / redis）；Redis 共享队列同步启用
        ``lock_type="redis"``，避免多进程下进程内锁被回收器误判。持久化事件
        默认关闭，需要可靠事件时显式传 ``durable_events=True``。其余字段保持
        既有默认值，定制请用 ``dataclasses.replace`` 或赋值。
        """
        storage_type = StorageType.coerce(storage)
        if storage_type == StorageType.MEMORY:
            raise ValueError("production preset requires sqlite or redis storage")

        event_store = (
            EventStoreConfig(enabled=True) if durable_events else EventStoreConfig()
        )
        common: Dict[str, Any] = {
            "event_store": event_store,
            "running_persist_delay": (
                0.0 if durable_events else DEFAULT_RUNNING_PERSIST_DELAY
            ),
        }
        if node_id:
            common["node_id"] = node_id

        if storage_type == StorageType.SQLITE:
            if not sqlite_path:
                raise ValueError("sqlite_path must not be empty")
            return cls(storage_type=storage_type, sqlite_path=sqlite_path, **common)

        if not redis_url:
            raise ValueError("redis_url is required for redis storage")
        return cls(
            storage_type=storage_type,
            redis_url=redis_url,
            lock_type="redis",
            **common,
        )


@dataclass
class SchedulerConfig:
    """调度器配置 - 专注于定时任务"""

    # 存储配置
    storage_type: StorageType = StorageType.MEMORY
    sqlite_path: str = "/data/neotask.db"
    redis_url: Optional[str] = None
    redis_max_connections: int = 50  # Redis 仓储/锁客户端连接池上限
    persist_queue: bool = True  # SQLite 下是否持久化队列；关闭后重启由任务表重建
    # SQLite 组提交（v1.14 C4b）：默认关闭；开启后并发事务合并提交
    sqlite_group_commit: bool = False
    sqlite_group_commit_max_batch: int = 16
    sqlite_group_commit_window_ms: float = 1.0

    # Worker配置
    worker_concurrency: int = 10
    maintenance_enabled: bool = True
    event_dispatcher_enabled: bool = True
    startup_recovery_enabled: bool = True
    shutdown_drain_scope: str = "shared"

    # 分组限流（进程内）：与 TaskPoolConfig 同名字段语义一致
    group_limits: Dict[str, GroupLimit] = field(default_factory=dict)
    group_limit_default: Optional[GroupLimit] = None
    strict_groups: bool = False
    rate_limit_defer_interval: float = 0.05

    # 重试配置
    max_retries: int = 3
    retry_delay: float = 1.0

    # v1.7 幂等提交：记录保留期（秒），独立于任务 ttl；0 表示不保留记录
    idempotency_ttl: int = 86400
    # v1.7 可索引的 metadata 键白名单；只有登记的键承诺索引查询
    metadata_index_keys: List[str] = field(default_factory=list)
    # v1.7 失败任务保存的堆栈上限（字节）；0 关闭
    error_traceback_max_bytes: int = 4096

    # 事件总线背压：默认无界队列保持向后兼容；有界队列满时丢弃新事件并计数告警
    event_queue_max_size: Optional[int] = None  # 待处理事件队列上限；None 不设硬上限
    event_overflow_policy: str = "drop"  # 队列满时策略，目前仅支持 drop
    event_slow_handler_threshold: float = 1.0  # 单回调耗时告警阈值（秒）

    # 持久化事件（v1.6）：默认关闭；启用后与状态写入同事务
    event_store: EventStoreConfig = field(default_factory=EventStoreConfig)

    # 进度落库节流（时间间隔 或 增量阈值任一满足即写入）
    progress_flush_interval: float = DEFAULT_PROGRESS_FLUSH_INTERVAL
    progress_flush_delta: float = DEFAULT_PROGRESS_FLUSH_DELTA
    # 写回缓存：后台批量落库间隔（<=0 关闭写回，进度改为即时写入）
    progress_flush_batch_interval: float = DEFAULT_PROGRESS_FLUSH_BATCH_INTERVAL
    # RUNNING 状态延迟落库窗口（秒）：0 立即落库；>0 时在窗口内完成的任务
    # 跳过 RUNNING 写入，只写一次终态（含 started_at）。窗口内任务在存储中仍
    # 显示为 PENDING，回收器/心跳看不到它，请保持窗口远小于 reclaimer_interval。
    running_persist_delay: float = DEFAULT_RUNNING_PERSIST_DELAY
    # 生命周期缓存上限，超出后优先淘汰已结束任务
    cache_max_size: int = DEFAULT_LIFECYCLE_CACHE_MAX_SIZE

    # 断点续跑：任务内保存的状态快照，恢复时注入 task.data["__checkpoint__"]
    enable_checkpoint: bool = True
    checkpoint_keep_versions: int = 5  # 单个任务保留的历史版本数

    # 人工介入：等待外部信号的默认超时（秒）；None/0 表示不超时
    waiting_timeout: Optional[float] = None
    # 等待超时扫描间隔（秒）；<=0 关闭后台扫描
    waiting_scan_interval: float = 30.0

    # 共享上下文（Blackboard，v1.14）：全局条目上限；None 表示不限制
    blackboard_max_entries: Optional[int] = None
    #: v1.14 P2 Session 级预算：session_id -> BudgetLimit/字典
    session_budgets: Dict[str, BudgetLimit] = field(default_factory=dict)

    # 持久化配置
    # 默认开启：sqlite/redis 下周期任务会跨重启恢复；memory 模式下仍只存在内存中，
    # 注册周期任务时会输出一次明确的降级警告。
    enable_persistence: bool = True

    # 调度配置
    scan_interval: float = 1.0  # 调度循环扫描间隔（秒）
    enable_periodic_manager: bool = True  # 是否启用周期任务管理器
    enable_time_wheel: bool = False  # 是否启用时间轮（高性能）
    time_wheel_slots: int = 60  # 时间轮槽位数
    time_wheel_tick: float = 1.0  # 时间轮滴答间隔（秒）

    # 周期任务默认配置
    default_max_runs: Optional[int] = None  # 默认最大执行次数
    default_missed_policy: str = "skip"  # 默认错过执行策略: ignore, run_once, catch_up, skip

    # 停机行为：为 True 时把未到期的延迟任务立即转入优先队列并等待执行；
    # 默认 False 保持原有“未到期任务留待下次启动”的兼容行为
    drain_delayed_on_shutdown: bool = False

    def __post_init__(self) -> None:
        self.storage_type = StorageType.coerce(self.storage_type)
        self.group_limits = coerce_group_limits(self.group_limits)
        self.event_store = coerce_event_store(self.event_store)
        self.session_budgets = coerce_session_budgets(self.session_budgets)
        if self.group_limit_default is not None:
            self.group_limit_default = coerce_group_limit(self.group_limit_default)
        if self.rate_limit_defer_interval <= 0:
            raise ValueError("rate_limit_defer_interval must be > 0")
        if self.idempotency_ttl < 0:
            raise ValueError("idempotency_ttl must be >= 0")
        if self.error_traceback_max_bytes < 0:
            raise ValueError("error_traceback_max_bytes must be >= 0")
        if self.blackboard_max_entries is not None:
            if (
                isinstance(self.blackboard_max_entries, bool)
                or not isinstance(self.blackboard_max_entries, int)
                or self.blackboard_max_entries < 1
            ):
                raise ValueError(
                    "blackboard_max_entries must be a positive integer or None"
                )
        _validate_group_commit(
            self.sqlite_group_commit_max_batch,
            self.sqlite_group_commit_window_ms,
        )
        self.metadata_index_keys = [
            str(key) for key in self.metadata_index_keys if str(key).strip()
        ]
        if self.event_store.enabled and self.running_persist_delay > 0:
            raise ValueError(
                "running_persist_delay must be 0 when event_store is enabled"
            )
        if self.shutdown_drain_scope not in ("shared", "local"):
            raise ValueError("shutdown_drain_scope must be 'shared' or 'local'")

    @classmethod
    def memory(cls) -> "SchedulerConfig":
        """创建内存存储配置"""
        return cls(storage_type=StorageType.MEMORY)

    @classmethod
    def sqlite(cls, path: str = "/data/neotask.db") -> "SchedulerConfig":
        """创建SQLite存储配置"""
        return cls(storage_type=StorageType.SQLITE, sqlite_path=path)

    @classmethod
    def redis(cls, url: str) -> "SchedulerConfig":
        """创建Redis存储配置"""
        return cls(storage_type=StorageType.REDIS, redis_url=url)

    @classmethod
    def high_performance(cls) -> "SchedulerConfig":
        """创建高性能配置（启用时间轮）"""
        return cls(
            enable_time_wheel=True,
            time_wheel_slots=360,
            time_wheel_tick=1.0,
            scan_interval=0.5
        )

    @classmethod
    def lightweight(cls) -> "SchedulerConfig":
        """创建轻量级配置（不启用周期任务管理器）"""
        return cls(
            enable_periodic_manager=False,
            enable_time_wheel=False,
            scan_interval=2.0
        )

    @classmethod
    def production(
            cls,
            storage: Union[str, StorageType],
            *,
            sqlite_path: str = "/data/neotask.db",
            redis_url: Optional[str] = None,
            durable_events: bool = False,
    ) -> "SchedulerConfig":
        """创建生产预设配置（v1.12）

        仅接受持久化存储（sqlite / redis）；Redis 共享队列的锁口径由
        ``TaskScheduler`` 在组装内部 ``TaskPoolConfig`` 时自动处理（``lock_type="redis"``）。
        持久化事件默认关闭，需要可靠事件时显式传 ``durable_events=True``。其余字段
        保持既有默认值，定制请用 ``dataclasses.replace`` 或赋值。
        """
        storage_type = StorageType.coerce(storage)
        if storage_type == StorageType.MEMORY:
            raise ValueError("production preset requires sqlite or redis storage")

        event_store = (
            EventStoreConfig(enabled=True) if durable_events else EventStoreConfig()
        )
        common: Dict[str, Any] = {
            "event_store": event_store,
            "running_persist_delay": (
                0.0 if durable_events else DEFAULT_RUNNING_PERSIST_DELAY
            ),
        }

        if storage_type == StorageType.SQLITE:
            if not sqlite_path:
                raise ValueError("sqlite_path must not be empty")
            return cls(storage_type=storage_type, sqlite_path=sqlite_path, **common)

        if not redis_url:
            raise ValueError("redis_url is required for redis storage")
        return cls(
            storage_type=storage_type,
            redis_url=redis_url,
            **common,
        )


@dataclass
class TaskConfig:
    """统一任务配置（兼容旧版 API）"""

    node_id: str = ""
    storage: StorageConfig = field(default_factory=StorageConfig.memory)
    lock: LockConfig = field(default_factory=LockConfig.memory)
    worker: WorkerConfig = field(default_factory=WorkerConfig.default)
    queue: QueueConfig = field(default_factory=QueueConfig.default)
    executor: ExecutorConfig = field(default_factory=ExecutorConfig.async_executor)
    webui: WebUIConfig = field(default_factory=WebUIConfig.disable)

    def __post_init__(self):
        """Generate node ID if not provided."""
        if not self.node_id:
            import socket
            self.node_id = socket.gethostname()

    @classmethod
    def memory(cls, node_id: Optional[str] = None) -> "TaskConfig":
        """创建内存存储配置（单节点）"""
        config = cls()
        if node_id:
            config.node_id = node_id
        return config

    @classmethod
    def redis(cls, redis_url: str, node_id: Optional[str] = None) -> "TaskConfig":
        """创建Redis存储配置（分布式）"""
        config = cls(
            storage=StorageConfig.redis(redis_url),
            lock=LockConfig.redis(redis_url),
        )
        if node_id:
            config.node_id = node_id
        return config

    @classmethod
    def sqlite(cls, path: str = "/data/neotask.db", node_id: Optional[str] = None) -> "TaskConfig":
        """创建SQLite存储配置"""
        config = cls(
            storage=StorageConfig.sqlite(path),
            lock=LockConfig.memory(),
        )
        if node_id:
            config.node_id = node_id
        return config

    @classmethod
    def with_webui(cls, port: int = 8080, auto_open: bool = False,
                   host: str = "127.0.0.1", token: Optional[str] = None,
                   **kwargs) -> "TaskConfig":
        """创建启用 Web UI 的配置。"""
        config = cls(**kwargs)
        config.webui = WebUIConfig.enable(port, auto_open, host, token)
        return config


# 预定义配置常量
DEFAULT_TASK_POOL_CONFIG = TaskPoolConfig()
DEFAULT_SCHEDULER_CONFIG = SchedulerConfig()
DEFAULT_TASK_CONFIG = TaskConfig()
