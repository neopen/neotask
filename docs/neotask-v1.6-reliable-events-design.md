# NeoTask v1.6.0 设计文档 — 单节点可靠事件与持久化 Outbox（Reliable Events）

**基线版本**：v1.5.1（已发布，2026-12-06）
**目标版本**：v1.6.0
**状态**：规划中，尚未实现
**示例**：`examples/26_reliable_events.py`（计划）
**范围来源**：[neotask-roadmap.md](./neotask-roadmap.md) 第六节
**关联文档**：[neotask-execution-contract.md](./neotask-execution-contract.md)

本文档定义单节点可靠事件：把任务生命周期事件与任务状态写入放进同一次本地存储事务，
提供可查询、可重放、可补偿的持久化事件源，并在其上提供有界重试与死信。核心结论：
**持久化事件是重放与恢复的事实来源；现有 EventBus 继续承担进程内实时通知；投递语义为
单节点、按消费者有序的至少一次，不做跨节点协调与消费者组。**

---

## 一、问题与现状

### 1.1 现状

| 能力 | 现状 |
| :--- | :--- |
| 实时事件 | `EventBus` 进程内发布订阅，慢消费或队列满时按 `drop` 策略丢弃（`src/neotask/event/bus.py`，配置见 `models/config.py:331`） |
| 事件持久化 | 无。状态落库成功后调用 `_emit_event` 发到 EventBus（`core/lifecycle.py:1988`），两步之间崩溃会丢事件 |
| 事件标识 | 无 `event_id` 与 `sequence`，无法去重、断点续读或按序重放 |
| 历史查询 | 无。只能实时订阅，错过即丢失 |
| 崩溃恢复 | 任务可恢复，事件不可恢复；业务方无法在重启后补做回调 |
| 消费者位点 | 无。没有“处理到哪”的持久化记录 |
| 终态清理 | `cleanup_terminal` 删除终态任务与索引（`core/lifecycle.py:1973`），事件没有独立生命周期 |
| 进度事件 | `update_progress` 每次上报都发事件（`core/lifecycle.py:526`），落库另有节流；高频进度与终态事件混在同一通道 |
| 死信 | `queue/dead_letter.py` 是**任务执行**死信，不是事件投递死信 |

### 1.2 用户场景

- 宿主进程在任务完成后、业务回调前崩溃：重启后仍能读到 `task.completed` 并补做投影/回调。
- 业务方需要对一段时间内的终态事件做审计、重放或补偿（如重新发送通知、修正外部记录）。
- 事件消费者短时不可用：事件不丢，恢复后从上次位点继续；持续失败进入死信而不是无限重试。
- 多个进程共享同一 SQLite / Redis 单节点部署：每个进程重启后都能按自己的消费者名恢复位点。

### 1.3 约束

- 单节点：不做跨节点位点协调、消费者组、分布式租约或远程推送。
- 不实现 NeoFlow 事件上报、Webhook、SSRF 校验或证书校验。
- 不做业务领域事件、剧本状态推进或 DAG 编排；事件类型仍由 `EventType` 注册表固定。
- 所有队列与存储有界；容量不足时显式报错或背压，不静默丢弃。

---

## 二、语义定义

### 2.1 两条通道

| 通道 | 用途 | 语义 | 生命周期 |
| :--- | :--- | :--- | :--- |
| `EventBus` | 进程内实时通知 | 尽力而为，按投递顺序；队列满可丢弃 | 进程内 |
| 持久化事件源（Outbox） | 重放、恢复、补偿 | 与状态同事务写入；至少一次投递；可查询 | SQLite / Redis 跨重启；Memory 仅进程内 |

两条通道互不替代：EventBus 不因启用持久化事件而改变丢弃语义；持久化事件也不自动转发到
EventBus。需要可靠消费的业务方注册持久化消费者，而不是订阅 EventBus。

### 2.2 可靠事件范围

按“是否代表任务状态迁移”划分：

| 事件 | v1.6 处理 | 原子写入 | 说明 |
| :--- | :--- | :--- | :--- |
| `task.created` | 持久化（P0 首批） | 是 | 与创建/原子创建入队同事务；重复提交不产生第二条事件 |
| `task.started` | 持久化（P0 首批） | 是 | 与 PENDING → RUNNING 写入同事务 |
| `task.completed` | 持久化（P0 首批） | 是 | 与终态写入同事务 |
| `task.failed` | 持久化（P0 首批） | 是 | 与终态写入同事务 |
| `task.cancelled` | 持久化（P0 首批） | 是 | 与终态写入同事务 |
| `task.retry` | 持久化（P0 首批） | 是 | 手动与自动重试均覆盖 |
| `task.status_changed` | 持久化（P0 收尾） | 是 | 通用状态更新接口 |
| `task.reclaimed` | 不持久化（v1.6） | — | 回收重排跨“状态重置 + 入队”两步，v1.6 仍走 EventBus；见 4.4 |
| `task.waiting` | 持久化（P0 收尾） | 是 | v1.3 人工介入 |
| `task.signal_received` | 持久化（P0 收尾） | 是 | v1.3 人工介入 |
| `task.signal_reverted` | 持久化（P0 收尾） | 是 | v1.3 人工介入 |
| `task.deleted` | 持久化（P0 收尾） | 是 | 与删除同事务；事件独立于任务保留 |
| `task.progress` | 可选持久化（P1） | 否 | 独立保留策略、独立容量；默认关闭 |
| `task.cost_reported` | 不持久化 | — | 非状态迁移，仍只走 EventBus |
| `task.checkpointed` | 不持久化 | — | 非状态迁移，仍只走 EventBus |

P0 首批先落地路线图要求的六个事件，完成原子写与崩溃恢复链路；P0 收尾补齐
`status_changed` / `waiting` / `signal_received` / `signal_reverted` / `deleted`
后 v1.6 才可发布。`reclaimed` 因一次回收可能先重置为 PENDING、入队失败后再转 FAILED，
跨越多个事务，v1.6 暂不持久化，避免写出与最终状态不一致的事件。P1 进度事件不阻塞 P0。

### 2.3 标识与顺序

- `sequence`：**单节点事件存储内全局单调递增**（跨任务共享一个计数器）。任务内因此自然单调，
  且可以同时作为跨任务重放与消费者位点的游标。
- `event_id`：由 `sequence` 派生，格式 `evt_{sequence}`，在同一个事件存储内唯一且稳定；
  重新投递、重放与死信恢复都复用同一 ID，消费者以它去重。
- `timestamp` / `node_id` / `schema_version`：沿用现有信封字段（执行契约 8.1），
  `schema_version` 仍为 `1`；`sequence` / `event_id` 是持久化记录的新增字段。
- 存储被清空（SQLite 删除库、Redis flush）后 `sequence` 从 1 重新开始；位点与事件必须一起清理，
  不允许保留旧位点去读新存储。

### 2.4 投递保证

- **至少一次**：消费者正常返回后才提交位点；处理中崩溃会在重启后重复收到同一事件。
- **按消费者有序**：单个消费者按 `sequence` 串行处理；前一个事件重试期间不跳过它处理后续事件
  （头阻塞是显式语义，超过重试上限后转死信并前进）。
- **去重责任在消费者**：以 `event_id` 幂等；NeoTask 不实现恰好一次。
- **位点持久化**：消费者名 → 最后成功提交的 `sequence`；重启后继续。
- **死信**：重试耗尽后保留完整事件快照，可查询、重放、清理；死信与任务执行重试无关。

### 2.5 原子性口径

- 任务状态迁移与对应事件写入必须在**同一次本地存储事务**内提交：
  SQLite 同一 `run_transaction`；Redis 同一条 Lua；Memory 同一把仓储锁。
- 事件写入失败（含容量拒绝）→ 状态迁移一起失败，不得出现“状态已变但事件不存在”。
- 事件写入成功但进程在提交后、EventBus 发布前崩溃：持久化事件已存在，重放可恢复；
  EventBus 丢失符合其尽力而为语义。
- 被原子操作拒绝的重复创建（`task_id` 已存在）不写事件。
- 持久化事件默认关闭；开启后要求 `running_persist_delay == 0`（见 2.6）。

### 2.6 默认值与兼容

- `EventStoreConfig.enabled` 默认 `False`。关闭时行为与 v1.5.1 完全一致：无新表、无新键、
  无额外写入，查询/消费者接口抛 `UnsupportedFeatureError`。
- 开启后：SQLite / Redis 跨进程重启保留；Memory 仅进程内可重放，重启丢失并在文档中明确。
- 开启后强制 `running_persist_delay == 0`：延迟 RUNNING 落库会跳过 `started` 状态写入，
  无法与 `task.started` 同事务。引擎/任务池启动时校验，冲突直接 `ValueError`。
- 保持 Python 3.8 兼容：只用 `typing`、`asyncio` 既有原语，不引入 `asyncio.to_thread` 等新 API。

---

## 三、API 设计

### 3.1 配置模型

新增 `EventStoreConfig`（`models/config.py`），以嵌套字段挂到 `TaskPoolConfig`、
`SchedulerConfig` 与 `EngineConfig`：

```python
@dataclass
class EventStoreConfig:
    enabled: bool = False
    persist_progress: bool = False

    terminal_retention_seconds: int = 86400   # 生命周期/终态事件保留期
    progress_retention_seconds: int = 3600    # 进度事件保留期（仅 persist_progress）
    max_total_events: int = 1_000_000         # 单节点事件总量上限
    max_events_per_task: int = 1_000          # 单任务事件条数上限
    overflow_policy: str = "reject"           # "reject" | "prune_terminal"
    prune_interval: float = 60.0
    prune_batch_size: int = 1_000

    delivery_poll_interval: float = 0.5
    delivery_batch_size: int = 100
    delivery_max_attempts: int = 5
    delivery_retry_base_seconds: float = 1.0
    delivery_retry_max_seconds: float = 300.0

    max_dead_letters: int = 10_000
    dead_letter_retention_seconds: int = 604_800
```

校验规则（`EventStoreConfig.__post_init__` 与引擎启动）：

- 所有保留期非负；容量与批量参数至少为 `1`；`delivery_max_attempts >= 1`。
- `overflow_policy` 只接受 `reject` / `prune_terminal`。
- `enabled=True` 且 `running_persist_delay > 0` → `ValueError`。
- `max_events_per_task` 必须大于单个任务生命周期事件的典型数量；超限显式报错，不自动裁剪该任务历史。

仓储装配沿用既有惯例：不修改 `StorageFactory.create()` 签名，新增独立工厂
`StorageFactory.create_event_repository(config, event_config, *, task_repo)`，与
`create_checkpoint_repo` 一致。事件存储核心与任务仓储共享连接/锁：

- SQLite：复用任务仓储的同一个 aiosqlite 连接与 `run_transaction`；
- Redis：复用同一连接池配置与服务端 Lua 原子性；
- Memory：共享任务仓储的锁与事件容器。

### 3.2 事件查询

`TaskEngine` / `TaskPool` / `TaskScheduler` 按既有双 API 暴露（同步与 `_async` 后缀）：

```python
list_task_events(task_id, after_sequence=0, limit=100, event_types=None) -> List[EventRecord]
list_events(after_sequence=0, limit=100, event_types=None) -> List[EventRecord]
get_event(event_id) -> Optional[EventRecord]
latest_event_sequence() -> int
purge_task_events(task_id) -> int        # 合规/隐私清理，返回删除条数
```

游标语义：

- `after_sequence` 为“只返回 `sequence > after_sequence` 的事件”，`0` 表示从可见最早事件开始。
- `after_sequence < 0` → `ValueError`；`limit <= 0` → 空列表；`limit` 上限 1000。
- 请求区间内已有事件被保留策略清理 → `EventCursorExpiredError`，附带当前最早可用
  `sequence` 或该任务已清理水位，**不静默跳回最早事件**。
- `after_sequence >= latest_event_sequence()` → 空列表，不是错误。

### 3.3 消费者

```python
register_event_consumer(name, handler, start_from="latest") -> None
unregister_event_consumer(name) -> None       # 保留位点，便于重新注册后续读
reset_event_consumer(name, sequence) -> None  # 显式回退/前跳，校验游标
```

- `handler(record: EventRecord) -> Awaitable[None]`；正常返回视为成功，抛异常视为失败。
- `start_from`：`"latest"` 从注册时刻最新位点开始；`"earliest"` 从当前可见最早事件开始；
  已存在持久位点时以位点为准。
- 消费者名在同一存储内唯一；v1.6 不支持同名消费者跨进程分摊（无消费者组），
  共享 Redis 的多进程部署必须使用不同消费者名，文档明确。
- 处理器运行在持有事件分发循环的事件循环上，禁止阻塞调用；慢处理器应自行卸载到线程/进程。
- 注销不影响已提交位点；引擎停机时停止拉取，未处理事件留在存储中。

### 3.4 死信

```python
list_event_dead_letters(consumer=None, limit=100, offset=0) -> List[EventDeadLetter]
replay_event_dead_letter(event_id, consumer=None) -> bool   # 重新进入重试队列
purge_event_dead_letters(consumer=None) -> int
```

死信条目包含消费者名、`event_id`、`sequence`、尝试次数、失败原因、创建时间与完整事件快照。
重放不改变已提交位点，可能产生重复投递，消费者必须按 `event_id` 幂等。

### 3.5 示例

```python
from neotask import TaskPool, TaskPoolConfig, EventStoreConfig

config = TaskPoolConfig.sqlite("tasks.db")
config.event_store = EventStoreConfig(enabled=True)

with TaskPool(config) as pool:
    pool.register_event_consumer(
        "billing",
        lambda record: billing.apply(record.data),
        start_from="earliest",
    )
    task_id = pool.submit(charge, order_id="A-1")
    pool.wait_result(task_id)

    for record in pool.list_task_events(task_id):
        print(record.sequence, record.event_type)
```

完整示例计划落 `examples/26_reliable_events.py`：含重启续读、失败重试、死信重放。

---

## 四、详细设计

### 4.1 事件模型

```python
@dataclass(frozen=True)
class EventDraft:
    """调用方构造、仓储在原子写入时分配 sequence/event_id。"""
    event_type: str
    task_id: str
    data: Any = None
    timestamp: float = field(default_factory=time.time)
    node_id: str = ""
    schema_version: int = 1

@dataclass(frozen=True)
class EventRecord:
    """持久化事件，查询与投递的统一返回类型。"""
    event_id: str
    sequence: int
    event_type: str
    task_id: str
    timestamp: float
    node_id: str = ""
    schema_version: int = 1
    data: Any = None

    @property
    def event_class(self) -> str:      # "lifecycle" | "progress"
        ...                            # 由 event_type 派生，不作为独立字段

@dataclass(frozen=True)
class EventDelivery:
    """一次到期重投的完整快照。"""
    record: EventRecord
    attempts: int
    last_error: str
    next_attempt_at: float

@dataclass(frozen=True)
class EventDeadLetter:
    """消费者事件死信；保留事件快照以支持重放。"""
    consumer: str
    event_id: str
    sequence: int
    attempts: int
    reason: str
    created_at: float
    record: EventRecord
```

- 持久化 JSON 字段与执行契约 8.1 对齐，额外写 `event_id`、`sequence`、`event_class`。
- `event_class` 由事件类型派生：`task.progress` → `progress`，其余 → `lifecycle`；
  读取时忽略持久化的 `event_class`，避免历史值与当前规则不一致。用于两套保留策略与索引。
- 数据序列化复用任务 JSON 的 `json.dumps(..., default=str)` 口径；读取时反序列化为 Python 对象。
- `TaskEvent`（进程内实时信封）保持不变；持久化消费者收到 `EventRecord`，两者不自动互转。

### 4.2 仓储端口

新增 `EventRepository`（`storage/base.py`）：

```python
class EventRepository(ABC):
    async def ensure_ready(self) -> None: ...
    async def append(self, drafts: Sequence[EventDraft]) -> List[EventRecord]: ...
    async def list_by_task(self, task_id, after_sequence=0, limit=100, event_types=None) -> List[EventRecord]: ...
    async def list_after(self, after_sequence=0, limit=100, event_types=None) -> List[EventRecord]: ...
    async def get(self, event_id) -> Optional[EventRecord]: ...
    async def latest_sequence(self) -> int: ...
    async def oldest_sequence(self) -> int: ...
    async def prune(self) -> int: ...
    async def purge_task(self, task_id) -> int: ...
    async def get_offset(self, consumer) -> int: ...
    async def commit_offset(self, consumer, sequence) -> None: ...
    async def record_delivery_failure(self, consumer, record, error, next_attempt_at) -> int: ...
    async def due_deliveries(self, consumer, now, limit) -> List[EventDelivery]: ...
    async def clear_delivery_failure(self, consumer, event_id) -> None: ...
    async def move_to_dead_letter(self, consumer, record, reason) -> None: ...
    async def list_dead_letters(self, consumer=None, limit=100, offset=0) -> List[EventDeadLetter]: ...
    async def replay_dead_letter(self, event_id, consumer=None) -> bool: ...
    async def purge_dead_letters(self, consumer=None) -> int: ...
    async def close(self) -> None: ...
```

`record_delivery_failure` 返回累计失败次数，供投递器判断是否耗尽；重试记录与死信
都保存事件快照，事件本体被保留策略清理后仍可继续投递/重放。

`TaskRepository` 的状态写入方法增加**仅关键字**可选参数 `events: Sequence[EventDraft] = ()`，
保持原返回类型不变：

```python
save_if_absent(task, *, events=()) -> bool
save_if_absent_and_enqueue(task, max_size, *, events=()) -> Optional[bool]
save_fields_if_status(task, fields, expected, *, events=()) -> bool
save_fields(task, fields, *, events=()) -> bool
delete(task_id, *, events=()) -> None
save_batch_if_absent_and_enqueue(tasks, max_size, all_or_nothing=True, *, events=()) -> ...
```

批量方法的 `events` 按 `task.task_id` 归属：只有实际写入成功的任务才插入其事件。
默认实现（自定义后端）在状态写入成功后调用 `EventRepository.append`，但**不承诺原子性**；
内置三后端必须覆盖为同事务实现。

### 4.3 三后端实现

#### SQLite

新增表（`ensure_ready` 中 `CREATE TABLE IF NOT EXISTS`，旧库自动补表，不改任务表）：

```sql
CREATE TABLE IF NOT EXISTS task_events (
    sequence       INTEGER PRIMARY KEY,
    event_id       TEXT    NOT NULL UNIQUE,
    task_id        TEXT    NOT NULL,
    event_type     TEXT    NOT NULL,
    event_class    TEXT    NOT NULL,
    timestamp      REAL    NOT NULL,
    node_id        TEXT    NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 1,
    data           TEXT
);
CREATE INDEX IF NOT EXISTS idx_task_events_task  ON task_events(task_id, sequence);
CREATE INDEX IF NOT EXISTS idx_task_events_time  ON task_events(event_class, timestamp);

CREATE TABLE IF NOT EXISTS event_store_meta (
    id                   INTEGER PRIMARY KEY CHECK (id = 1),
    next_sequence        INTEGER NOT NULL,
    total_count          INTEGER NOT NULL,
    last_pruned_sequence INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS task_event_meta (
    task_id              TEXT PRIMARY KEY,
    last_pruned_sequence INTEGER NOT NULL DEFAULT 0,
    event_count          INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS event_consumer_offsets (
    consumer   TEXT PRIMARY KEY,
    sequence   INTEGER NOT NULL,
    updated_at REAL    NOT NULL
);

CREATE TABLE IF NOT EXISTS event_delivery_retries (
    consumer        TEXT    NOT NULL,
    event_id        TEXT    NOT NULL,
    sequence        INTEGER NOT NULL,
    attempts        INTEGER NOT NULL,
    next_attempt_at REAL    NOT NULL,
    last_error      TEXT    NOT NULL,
    event_json      TEXT    NOT NULL,
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE IF NOT EXISTS event_dead_letters (
    consumer   TEXT    NOT NULL,
    event_id   TEXT    NOT NULL,
    sequence   INTEGER NOT NULL,
    attempts   INTEGER NOT NULL,
    reason     TEXT    NOT NULL,
    created_at REAL    NOT NULL,
    event_json TEXT    NOT NULL,
    PRIMARY KEY (consumer, event_id)
);
```

- 原子写入：在既有 `run_transaction` 内先完成状态 CAS/插入，成功后再分配 `sequence`
  （读 `event_store_meta.next_sequence`，批量加 N 后写回）、插入事件、更新
  `total_count` 与 `task_event_meta.event_count`。任一失败整体回滚。
- 容量检查在事务内、任何写入之前完成；超限返回专用失败码，事务提交空变更后抛
  `EventStoreFullError`。
- 删除任务与 `task.deleted` 事件同事务；`purge_task_events` 删除事件但保留任务。
- 清理按批事务：按 `(event_class, timestamp)` 索引选出过期行，删除并回写计数与
  每任务水位；重复直到一批为空。
- 现有单连接模型保证写事务串行，`next_sequence` 不需要额外锁。
- 首次建表时插入 `(id=1, next_sequence=0, total_count=0, last_pruned_sequence=0)`；
  `event_id` 按 `evt_{sequence}` 生成，`sequence` 从 1 开始。
- 重试/死信表保存 `event_json` 完整事件快照；`(consumer, next_attempt_at)` 索引支撑到期扫描，
  事件本体被清理后仍可继续投递/重放。
- 事件仓储与任务仓储按数据库路径共享同一条连接；任务仓储在自己的 `run_transaction`
  内调用事件仓储的 `append_in_transaction(db, drafts)`，不再二次加锁。

#### Redis

键族（统一走 `redis_key()` 前缀）：

| 键 | 类型 | 用途 |
| :--- | :--- | :--- |
| `events:sequence` | string | 全局 `INCR` 计数器 |
| `events:count` | string | 事件总量 |
| `events:pruned` | string | 全局清理水位（清理过的最大 `sequence`） |
| `events:body` | hash | `event_id` → 事件 JSON |
| `events:index` | zset | score=`sequence`，member=`event_id`（跨任务重放） |
| `events:task:{task_id}` | zset | score=`sequence`，member=`event_id`（单任务查询） |
| `events:time:lifecycle` | zset | score=`timestamp`（终态/生命周期清理） |
| `events:time:progress` | zset | score=`timestamp`（进度清理） |
| `events:lifecycle` | zset | score=`sequence`（容量裁剪按最旧生命周期事件淘汰） |
| `events:taskmeta:{task_id}` | hash | `last_pruned_sequence`；任务计数由 `ZCARD` 推导 |
| `events:offset:{consumer}` | string | 已提交位点 |
| `events:retry:{consumer}` | zset | score=`next_attempt_at`，member=`event_id` |
| `events:retry:detail:{consumer}` | hash | `event_id` → 事件快照；`event_id:attempts` / `event_id:error` |
| `events:dlq:{consumer}` | zset | score=`created_at`，member=`event_id` |
| `events:dlq:detail:{consumer}` | hash | `event_id` → 事件快照；`event_id:attempts` / `:reason` / `:created_at` |
| `events:dlq-count` | string | 死信全局计数（跨消费者共享上限；独立命名避开 `events:dlq:*` 扫描） |

- 重试与死信的事件快照和尝试/错误字段分开存放，避免用 Lua `cjson` 重编码事件负载
  导致空数组变对象等类型漂移。
- 容量裁剪在单条追加脚本内完成：按 `events:lifecycle` 取最旧事件、读取事件归属后
  动态更新对应任务索引与水位；该路径仅支持单机 Redis，不做 Cluster 跨槽保证。

- 原子写入：扩展现有 `_SUBMIT_LUA` / `_SUBMIT_BATCH_LUA` / `_CAS_FIELDS_LUA`
  / `_SAVE_IF_ABSENT_LUA` / `_MARK_RESTORABLE_AND_ENQUEUE_LUA` / 删除脚本，
  在脚本内用公共片段完成“容量检查 → `INCR` → 写 body/index/task/time → 更新计数”。
  事件写入与任务状态/队列变更在同一脚本内完成，天然原子。
- 脚本返回码：`>=0` 原有成功语义；`-2` 事件容量不足；`-3` 单任务容量不足。
  仓储层把负码转换为 `EventStoreFullError`，不产生部分写入。
- Memory 后端与 Redis 无关；SQLite 与 Redis 的事件查询/重放语义必须一致。
- 定期清理用批量 Lua：从 `events:time:*` 取过期 `event_id`，删除 body 与各索引、
  递减计数、更新任务水位；单批有界，循环到空。
- 所有多键脚本的键必须显式传入 `KEYS`；v1.6 只支持单机 Redis，不做 Cluster 跨槽保证。

#### Memory

- `OrderedDict[str, EventRecord]` 保存全局顺序 + `Dict[str, Deque[str]]` 按任务索引；
  全局计数器与每任务计数/水位。
- 重试与死信都保存事件快照，事件本体被保留策略清理后仍可继续投递/重放。
- 与 `MemoryTaskRepository` 共享同一把 `threading.Lock`，在一个锁区间内完成“任务写入 +
  事件追加”，保证进程内原子性。
- 容量与保留策略与持久化后端一致；重启即丢失，文档明确仅进程内重放。

### 4.4 生命周期接入点

| 方法 | 事件草稿 | 原子写入点 |
| :--- | :--- | :--- |
| `create_task` | `created` | `save_if_absent(..., events=...)` |
| `create_task_and_enqueue` | `created` | `save_if_absent_and_enqueue(..., events=...)` |
| `create_tasks` | `created` × N | `save_batch_if_absent_and_enqueue(..., events=...)` |
| `mark_started` | `started` | `save_fields_if_status(..., events=...)`；要求 `running_persist_delay == 0` |
| `update_status` | `status_changed` | `save_fields_if_status(..., events=...)` |
| `complete_task` | `completed` | `save_fields_if_status(..., events=...)` |
| `fail_task` | `failed` | `save_fields_if_status(..., events=...)` |
| `cancel_task` | `cancelled` | `save_fields_if_status(..., events=...)` |
| `reset_for_retry` / `prepare_retry` | `retry` | `save_fields_if_status(..., events=...)` |
| `suspend` / `wake` / `revert_signal` | `waiting` / `signal_received` / `signal_reverted` | `save_fields_if_status(..., events=...)` |
| `delete_task` | `deleted` | `delete(..., events=...)` |
| 回收器重排/终结 | `reclaimed`（仅 EventBus） | v1.6 不持久化；见下方说明 |
| `update_progress`（P1） | `progress` | `EventRepository.append`，按间隔节流，不参与状态事务 |

实现约定：

- 先构造 `EventDraft`，随状态写入一起提交；写入成功后再执行原有 `_emit_event` 发往 EventBus。
- 重复创建被拒绝时不写 `created`，与 v1.5 的 slot 去重语义叠加后仍只产生一条创建事件。
- 事件数据与当前 `_emit_event` 的 `data` 完全一致（`completed` 的 `cost` 信封、`failed` 的
  `reason`/`cost`、`retry` 的 `manual` 等），避免实时与重放看到不同负载。
- `running_persist_delay > 0` 时拒绝启用（见 2.6），不实现“延迟窗口内合并 started + completed”的
  复杂路径；该优化留作后续版本候选。
- **自动重试**：`task.retry` 必须随 `prepare_retry` 的 RUNNING → PENDING 写入同事务，
  `max_retries` 由 Worker 传入；删除 `worker/pool.py` 在重新入队成功后补发的同名事件，
  避免实时通道重复。若随后队列拒绝重排，由 `fail_task` 再写一条 `failed`，历史顺序为
  `retry` → `failed`，与“状态已重置、重排未成功”的事实一致。
- **回收器**：重排路径需要先把 RUNNING 重置为 PENDING、再入队，入队失败还要回滚为 FAILED，
  跨越多个事务且最终结果取决于队列容量；v1.6 不把 `reclaimed` 写入持久化事件，
  继续只发 EventBus。待后续提供“状态重置 + 入队”原子接口后再持久化，避免写出
  “action=requeued 但实际已失败”的错误历史。
- **当前接入状态**：Memory（共享 RLock）、SQLite（同一 `run_transaction`）与 Redis
  （同一条 Lua）均已完成生命周期原子接入。Redis 侧把事件函数库前置到任务脚本之前，
  事件键与事件参数排在任务脚本自身的 `KEYS` / `ARGV` 之后：
  - 脚本先做事件容量校验（总量、单任务、裁剪可行性），再执行任务写入，最后提交事件，
    校验失败时任务写入尚未发生，因此不会出现“状态已变但事件不存在”。
  - 判定点之后的写入才带事件：`save_if_absent` 查重命中、CAS 状态不符、`delete` 实体不存在
    时直接返回，不校验也不写事件。
  - 批量路径只为实际新增的任务写事件（`allowed` 表过滤），容量不足时整批不写入。
  - 无事件时仍走原有纯任务脚本，零额外开销。

### 4.5 查询与重放

- 单任务查询用 `(task_id, sequence)` 索引；跨任务重放用 `sequence` 索引。
- 结果按 `sequence` 升序，游标不含上界；调用方用最后一条的 `sequence` 继续翻页。
- 水位与过期：
  - 全局：维护已清理水位 `last_pruned_sequence`（清理过的最大序号）；
    `after_sequence < last_pruned_sequence` 抛 `EventCursorExpiredError`。
    `oldest_sequence` 仅表示当前仍保留的最小序号，不参与游标判定；两套保留策略
    可能造成序号空洞，以水位判断才能避免静默跳过。
  - 单任务：`task_event_meta.last_pruned_sequence` 记录该任务已清理到的序号；
    `after_sequence < last_pruned_sequence` 抛错；任务所有事件被清理后仍能返回明确错误。
- 错误对象同时携带 `cursor`、`oldest_sequence`、`last_pruned_sequence` 与可选 `task_id`，
  便于调用方决定从水位重读还是从最新开始。
- SQLite 查询先读事件、再复查水位：并发清理落在查询快照之后时宁可报
  `EventCursorExpiredError`，也不返回缺少已清理事件的“静默跳过”结果。
- 重放消费者与查询共用同一接口；消费者位点只是 `sequence` 游标。

### 4.6 投递补偿

`DurableEventDispatcher`（`core/` 或 `event/`）由引擎启动/停机管理：

1. 对每个已注册消费者读取持久位点；无位点时按 `start_from` 初始化并落库。
2. 每 `delivery_poll_interval` 拉取一批：
   - 先处理到期重试（`due_deliveries` 返回 `EventDelivery` 快照），再处理
     `sequence > offset` 的新事件；
   - 严格按 `sequence` 串行，前一条未成功不处理后续。
3. 处理器正常返回 → `commit_offset(consumer, sequence)`；抛异常：
   - `attempts = record_delivery_failure(...)`，`next_attempt_at = now + min(base * 2^(attempts-1), max)`；
   - 达到 `delivery_max_attempts` → 移入死信并提交位点越过该事件；
   - 未达到 → 保留重试记录，位点不前进（头阻塞）。
4. 死信容量满：停止该消费者推进位点并告警（背压），不丢弃事件；运维清理/重放后自动恢复。
5. 停机：停止拉取；在途处理器按优雅停机窗口等待，成功才提交位点；未完成的下次重投。
6. 重试/死信记录与事件本体分离，清理事件本体不删除死信快照。

消费者名在单存储内唯一；多进程共享 Redis 时不同进程必须使用不同消费者名，v1.6 不做同名分摊。

### 4.7 容量、保留与清理

- `lifecycle` 事件按 `terminal_retention_seconds` 清理；`progress` 按
  `progress_retention_seconds` 清理；两者独立索引、独立上限语义。保留期取 `0`
  表示不按时间清理（仍受容量上限约束）。
- 总容量按 `max_total_events`、单任务按 `max_events_per_task` 强制：
  - 写入前检查，超限抛 `EventStoreFullError`，状态迁移一起失败；
  - `overflow_policy="prune_terminal"` 时先尝试按批清理最旧生命周期事件再重试一次；
    仍不足则报错。该策略可能让滞后消费者遇到 `EventCursorExpiredError`，这是显式结果。
- 清理循环每 `prune_interval` 运行一次，单批 `prune_batch_size`，直到没有可清理项。
- 任务删除/终态清理**不删除事件**；事件按自身保留策略独立存在。
- 清理必须回写 `total_count`、每任务 `event_count` 与 `last_pruned_sequence`，保证容量与游标判断准确。
- 禁止任何“满了静默丢最旧事件”的隐式行为。

### 4.8 与现有机制的交互

- **EventBus**：状态写入提交后才发布，顺序与当前一致；启用持久化事件不改变其丢弃策略。
- **进度节流**：任务进度字段的写回节流保持不变；P1 持久化进度事件另按
  `progress_retention_seconds` 与最小间隔节流，不进入生命周期事件保留盘。
  实现上由 `TaskLifecycleManager` 在 `update_progress` 后独立追加（不进状态事务，
  间隔 `PROGRESS_EVENT_MIN_INTERVAL=1s`，100% 强制写入）；容量不足或写入失败只记
  告警，不影响进度上报本身。
- **终态清理**：任务行删除不影响事件；`purge_task_events` 是独立的显式清理。
- **恢复与回收**：恢复/回收写入走同一 `save_fields_if_status`，事件随 CAS 成功写入；
  CAS 失败不写事件。
- **slot 去重**：周期任务重复提交被存储唯一键拒绝时，不产生第二条 `created` 事件。
- **写回缓存/本地缓存**：事件写入以存储为准；缓存回填失败不影响事件事实。

### 4.9 可观测性

- 指标（沿用 `monitor/metrics.py`）：事件写入总数/失败数、当前事件总量、清理删除数、
  各消费者位点与 lag、投递成功/重试/死信数、死信总量。
  `get_metrics()` 快照新增 `event_store` 段：`latest_sequence` / `oldest_sequence` /
  `pruned_total` / `dead_letter_count` / `consumers` / `consumer_lag` /
  `delivery{delivered,retried,dead_lettered}`（事件未启用时为 `{"enabled": false}`）。
- 只读视图：`GET /api/events`、`GET /api/events/{event_id}`、`GET /api/tasks/{id}/events`、
  SSE `GET /api/events/stream`，以及 `neotask events` 命令，均复用同一查询接口；
  事件存储未启用返回 501，游标过期返回 409（不静默跳过）。
- 日志（`common/logger.py`，禁止 `print`/`getLogger`）：容量拒绝、游标过期、重试耗尽、
  死信满背压、清理批次摘要；DEBUG 级别记录单事件写入/投递。
- 健康检查可暴露 `event_store_enabled`、`event_store_lag`（可选）。

---

## 五、单节点与多进程边界

- 事件存储与投递只保证单节点语义；SQLite/Redis 可被多个进程共享，但：
  - 写入原子性由存储事务/Lua 保证，跨进程写入安全；
  - 消费者位点按消费者名隔离，同名跨进程分摊**不支持**（无消费者组、无租约）；
  - 不做跨节点事件转发、远程 Webhook 或控制面上报。
- Memory 后端仅进程内有效，重启后事件与位点全部丢失，不能用于崩溃恢复承诺。
- 事件写入不依赖任务锁；状态 CAS 与存储事务已经提供并发保护。

---

## 六、方案比较

| 决策 | 方案 A | 方案 B | 选择与理由 |
| :--- | :--- | :--- | :--- |
| Redis 事件结构 | Redis Streams（XADD + MAXLEN） | zset + hash + Lua | 选 B：不使用消费者组（Streams 的主要价值），需要按任务索引与精确保留；与现有 Lua 风格一致 |
| 写入接口 | 独立事件仓储在状态写后追加 | 状态写方法携带事件草稿同事务写入 | 选 B：满足“状态与事件同事务”，避免两步崩溃窗口 |
| 事件仓储装配 | 改 `StorageFactory.create()` 返回四元组 | 新增 `create_event_repository()` 独立工厂 | 选 B：沿用 `create_checkpoint_repo` 惯例，既有装配零改动 |
| 默认开关 | 默认开启 | 默认关闭、显式启用 | 选 B：避免对既有用户引入新表/新写入与性能回退 |
| 投递通道 | 复用 EventBus 处理器 | 独立持久化消费者与分发器 | 选 B：EventBus 是尽力而为，语义不同；独立消费者才能持久位点 |
| STARTED 与延迟 RUNNING | 延迟窗口内合并 started + completed | 启用事件时强制 `running_persist_delay=0` | 选 B：实现简单、语义明确；合并方案留作后续优化 |
| 死信与任务执行死信 | 复用 `queue/dead_letter.py` | 独立事件死信存储 | 选 B：两者对象、重试语义与生命周期都不同，混用会污染任务执行路径 |

---

## 七、崩溃与故障矩阵

| 场景 | 期望结果 |
| :--- | :--- |
| 终态提交后、EventBus 发布前进程被杀 | 重启后事件可查询/重放；EventBus 实时通知丢失（符合尽力而为） |
| 状态写入前进程被杀 | 状态与事件都不存在 |
| 事件插入失败（磁盘/容量） | 状态写入回滚，接口返回错误；无“状态已变但事件缺失” |
| SQLite 事务内事件插入失败 | 整个 `run_transaction` 回滚 |
| Redis Lua 中途失败 | 脚本原子性保证无部分写入；连接断开由客户端层重试/报错 |
| 消费者处理成功、提交位点前崩溃 | 重启后重复收到同一 `event_id` |
| 消费者提交位点后崩溃 | 不再重复投递该事件 |
| 重试期间进程重启 | 重试记录与 `next_attempt_at` 保留，继续退避 |
| 重试耗尽 | 移入死信，位点越过该事件，后续事件继续 |
| 死信容量满 | 停止推进位点并告警（背压），事件不丢 |
| 事件总量满且策略为 reject | 写入失败，状态迁移回滚，调用方收到 `EventStoreFullError` |
| 事件总量满且策略为 prune_terminal | 先清理最旧生命周期事件；滞后消费者后续读取得到 `EventCursorExpiredError` |
| 清理与读取并发 | 读取返回当时可见快照；游标落到已清理区间时抛明确错误 |
| 旧 SQLite 库升级 | 启动自动建事件表；无事件回填，启用前历史不可查 |

---

## 八、测试计划

### 单元

- 事件模型：`event_class` 派生、JSON 往返、`event_id`/`sequence` 分配。
- 三后端仓储：创建/查询/分页、单任务与全局游标、水位与过期错误、容量拒绝、
  批量写入只给实际保存的任务写事件、重复创建不写事件。
- 保留清理：两套保留期、计数与水位回写、`purge_task_events`。
- 投递：位点初始化、成功提交、失败退避公式、最大次数转死信、死信重放与清理、背压。
- 配置校验：默认关闭、`running_persist_delay` 冲突、非法策略/负数。

### 集成

- SQLite / Redis：终态提交后强制终止进程（子进程 `os._exit`），重启后完整重放；
  Redis 使用隔离 db 与独立键前缀，不触碰本机长期实例。
- 故障注入：事件写入失败时任务状态不变；CAS 失败时不写事件。
- 消费者崩溃窗口：位点前后各杀一次，验证重复/不重复语义。
- 三后端事件查询、重放、死信语义一致；Memory 仅进程内边界用例。
- 与 v1.3 等待/信号、v1.5 slot 去重、分组限流、终态清理的交互回归。
- Python 3.8/3.9/当前版本兼容（CI 覆盖）。

### 性能

- 默认关闭：空配置场景基准无可见回退。
- 启用后：启用/关闭交错多轮 A/B（避免单轮 2–3× 波动），以中位数评估；吞吐回退目标
  ≤ 15%，超出则优化为批量事件写或复用 statements。SQLite 关注事务内额外 INSERT 的写放大，
  Redis 关注 Lua 长度与网络往返（仍为一次 EVAL）。

---

## 九、验收标准

- SQLite / Redis：任务终态提交后强制终止进程，重启仍可重放完整终态事件。
- 状态写入与事件写入故障注入时保持原子，不产生缺失事件或虚假事件。
- 消费者在提交位点前崩溃，重启后重复收到同一事件；提交位点后不再重复。
- 重试耗尽进入死信；死信可查询、重放、清理；死信满时背压不丢事件。
- 事件积压/容量达到上限时有明确错误或背压，不静默丢弃。
- 三后端生命周期事件的查询与重放语义一致；Memory 的进程内边界在文档中明确。
- 默认关闭时，v1.5.1 全部行为与基准无变化；启用后全量套件通过。
- 路线图 P0 六个事件 + P0 收尾的 `status_changed` / `waiting` / `signal_*` / `deleted`
  全部与状态（或删除）同事务；`reclaimed` 的 v1.6 边界在文档中明确。
- 示例、执行契约、README、CHANGELOG 完成同步。

---

## 十、非目标

- 不做 NeoFlow 事件上报、远程 Webhook、SSRF 校验、DNS pinning 或证书校验。
- 不做集群消费者组、跨节点位点协调、分布式锁或领导者选举。
- 不实现恰好一次投递；消费者必须按 `event_id` 幂等。
- 不实现业务领域事件、用户自定义事件类型、DAG 编排或业务回调安全。
- 不实现进度事件的无限期保存；默认不持久化进度。
- 不实现“延迟 RUNNING 窗口内合并 started + completed”的优化。
- 不持久化 `reclaimed`；回收器重排的原子化留到后续版本。
- 不改变 EventBus 现有的丢弃策略与实时语义。

---

## 十一、实施拆分

1. **契约先行**：执行契约 8.1/8.3 增加持久化事件字段、游标错误、至少一次与死信语义。
2. **事件模型与端口**：`EventDraft` / `EventRecord` / `EventRepository`、`EventStoreConfig`、
   Memory 实现与单元测试。
3. **SQLite 原子链路**：事件表、计数器、容量、`create/start/complete/fail/cancel/retry`
   同事务写入，重启与故障注入用例。
4. **Redis 原子链路**：键族、Lua 扩展、返回码、重启与并发用例。
5. **查询与清理**：引擎/任务池/调度器查询 API（双 API）、游标错误、保留清理循环。
6. **生命周期收尾事件**：`waiting` / `signal_*` / `status_changed` / `deleted`
   接入同事务；同时把自动重试事件并入 `prepare_retry` 并移除 Worker 重复发事件。
7. **投递补偿**：消费者注册、位点、退避重试、死信、背压、停机语义与用例。
8. **P1**：可选进度事件持久化、REST/SSE/CLI 只读视图（复用同一查询接口）、指标。
9. **收尾**：`examples/26_reliable_events.py`、文档/README/CHANGELOG、全维度版本验收
   （暴力/性能/功能/边界/集成）。

---

## 十二、兼容性与迁移

- 默认关闭：旧配置零改动、零新表、零新键；查询接口抛 `UnsupportedFeatureError`。
- SQLite：`ensure_ready` 自动建事件与投递表，不改既有任务表；旧库可直接启用。
- Redis：键按 `redis_key()` 前缀新增，不与任务/队列键冲突；无需迁移脚本。
- 启用前历史事件不可回填；从启用时刻开始记录，文档明确。
- 关闭开关后事件表/键保持惰性，不再写入；可用 `prune` / `purge` 或存储迁移脚本清理。
- 存储整体重置（删库/flush）必须同时清理事件与位点，避免旧位点读新存储。
- 一旦启用，`running_persist_delay` 必须为 0；配置冲突在启动时失败而不是静默降级。
