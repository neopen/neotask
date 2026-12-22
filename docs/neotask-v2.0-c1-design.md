# NeoTask v2.0 C1 评审 — 端口接口、模块路径、配置入口与核心扩展点

> 状态：已确认（2026-12-21）：E1–E10 全部按推荐确认；随 C1 在 `releases/release_2.x` 分支实现
> 契约基线：[neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节（2026-12-21 冻结，含 E7 幂等键增量）
> 关联文档：[neotask-v2.0-plan.md](./neotask-v2.0-plan.md)、[neotask-v2.0-delivery-semantics-design.md](./neotask-v2.0-delivery-semantics-design.md)

## 0. 方案摘要（E1–E10 已确认）

| 项 | 推荐 |
| :--- | :--- |
| 模块路径 | 核心 wheel 内可选子包 `src/neotask/flow/`，extra `neotask[flow]`，不放进 `neotask/__init__.py` |
| 配置入口 | `FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))`；不改 `TaskPoolConfig` / `SchedulerConfig` |
| 端口 | 4 个 `Protocol`：`TaskSource`、`EventSink`、`EventSource`、`InstanceRegistry`；异步内部接口，宿主仍用 1.x sync/async API |
| 核心扩展点 | 1 个新增通用钩子（`TaskPool` 后台组件生命周期）+ D6/D11 两处小改；其余复用现有公开/内部能力 |
| 首版范围 | 仅 `TaskPool` / `TaskScheduler` 接入；`TaskEngine` 不在 2.0.0 范围 |
| 适配器依赖 | `flow` extra 仅声明 `redis`；HTTPS webhook 用标准库，不新增第三方 HTTP 依赖 |

C1 只交付端口、DTO、no-op/内存实现、配置、核心钩子与测试；Redis Stream / HTTPS webhook 适配器分别在 C3 / C2 / C5 实现。

---

## 1. 模块路径与分发

### 1.1 选项

| 方案 | 做法 | 优点 | 代价 |
| :--- | :--- | :--- | :--- |
| A（推荐） | 核心包内可选子包 `src/neotask/flow/` + extra `neotask[flow]` | 复用现有 `packages.find`、单次发布、与 `web`/`monitor` 的可选特性模式一致 | 代码在核心 wheel 内，但导入时不加载任何可选依赖 |
| B | 独立发行包 `neotask-flow`（同仓 `packages/`） | 物理隔离最干净 | 需要新增 monorepo 打包与 release-please 配置；核心需先开放更多公共钩子 |
| C | 直接并入 `neotask/` 顶层并由 `__init__.py` 导出 | 导入最直接 | 违反"未启用零开销"与 `__init__.py` 高风险文件约束 |

采用 A。`neotask/__init__.py` 不导出 `neotask.flow`；入口统一为 `from neotask.flow import FlowConfig, FlowIntegration, ...`。未导入/未 attach 时核心不产生额外对象、循环、连接或线程。

### 1.2 目录布局（C1 落地）

```text
src/neotask/flow/
├── __init__.py          # 公共导出：FlowConfig / FlowIntegration / ports / models / errors
├── config.py            # FlowConfig / InboundConfig / OutboundConfig / RegistryConfig
├── models.py            # SourceMessage / OutboundEvent / PublishResult / DeliveryRecord / RegistrationPayload
├── errors.py            # FlowError 与契约 §12 稳定错误码常量
├── ports.py             # TaskSource / EventSink / EventSource / InstanceRegistry Protocol
├── noop.py              # Noop* 与 InMemory* 实现（测试与组合）
├── integration.py       # FlowIntegration 门面：绑定 TaskPool、组装组件、注册生命周期钩子
├── inbound/
│   ├── mapping.py       # 契约 §6 任务 JSON → submit_async 参数；校验与错误分类
│   └── consumer.py      # TaskConsumer：receive → validate → persist → ack、控制消息分发
├── outbound/
│   ├── delivery.py      # Delivery State 纯状态机与重试分类
│   ├── reporter.py      # EventReporter：outbox 扫描 + 批量发布
│   └── registry.py      # RegistryReporter：能力/资源快照与心跳
├── storage/
│   ├── base.py          # OutboundDeliveryRepository ABC（含 relay 扫描水位）
│   ├── memory.py
│   ├── sqlite.py
│   └── redis.py
└── adapters/            # C2/C3/C5 填充
    ├── __init__.py
    ├── redis_stream.py  # TaskSource：消费组 + PEL + XACK + DLQ 流
    └── webhook.py       # EventSink + InstanceRegistry：HTTPS webhook
```

测试与示例路径：`tests/unit/test_flow_*.py`、`tests/integration/test_flow_*.py`；示例后续从 40 起编号。

### 1.3 pyproject 变更

```toml
[project.optional-dependencies]
# NeoFlow 执行面接入（首版：入站 Redis Stream；HTTPS webhook 用标准库）
flow = [
    "redis>=4.5.0,<8",
]

full = [
    "neotask[ui,redis,sqlite,monitor,color,metrics,flow]",
]
```

- `neotask.flow` 顶层只依赖标准库；`adapters/redis_stream.py` 导入时按现有 `HAS_REDIS` 模式懒加载，缺失时抛 `RuntimeError("redis not installed. Run: pip install neotask[flow]")`。
- 资源快照使用现有 `monitor` extra 的 `psutil`（懒加载）；未安装时按规则省略 `resources`（见 3.4）。
- `import neotask` 不导入 `neotask.flow`，1.x 导入与启动路径不变。

---

## 2. 端口接口

### 2.1 通用约定

- 4 个端口都是 `typing.Protocol`（异步方法）；宿主不直接调用端口，由 `FlowIntegration` 的组件在 TaskPool 事件循环上驱动。
- 每个端口都有 `start()` / `stop()`，由 `FlowIntegration` 的生命周期钩子统一调用；`stop()` 必须幂等且不得无限阻塞。
- 端口不感知任务状态机、重试预算、放置决策；这些分别归核心、`EventReporter`/`TaskConsumer`、NeoFlow。
- 传输实现负责连接、认证、TLS、序列化与至少一次投递；契约 §12 的校验与分类在 `flow` 组件内完成。
- 所有 DTO 放在 `flow/models.py`，不把适配器私有类型泄漏进组件接口。

### 2.2 `TaskSource` — 任务/控制消息入站适配器

```python
class TaskSource(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    async def receive(
        self, *, max_messages: int, block_seconds: float
    ) -> Sequence[SourceMessage]: ...

    async def ack(self, message: SourceMessage) -> None: ...
    async def retry(
        self, message: SourceMessage, *, delay_seconds: float = 0.0
    ) -> None: ...
    async def dead_letter(
        self, message: SourceMessage, *, error_code: str, detail: str = ""
    ) -> None: ...

    async def list_dead_letters(
        self, *, limit: int = 100, cursor: Optional[str] = None
    ) -> Sequence[InboundDeadLetter]: ...
    async def replay_dead_letter(self, dead_letter_id: str) -> bool: ...
```

- `SourceMessage`：`delivery_id: str`（传输层幂等/确认句柄，如 Redis Stream entry id；与信封 `message_id` 分离）、`body: Union[str, bytes]`（原始负载，由 `TaskConsumer` 统一解码与校验）、`redelivered: bool = False`。
- 处理语义：`TaskConsumer` 先 `persist`（`pool.submit_async`，原子创建 + 入队 + `created` 事件）再 `ack`；容量/存储暂时失败调用 `retry`，超过上限调用 `dead_letter`；`receive` 返回空表示当前无消息。
- 入站死信（E8）由适配器管理并提供 `list_dead_letters` / `replay_dead_letter`；`InboundDeadLetter` 含 `dead_letter_id, message_id, error_code, detail, redelivered_count, created_at`（可选保留原始 `body` 供重放）。
- 实例级 `control.pause` / `control.resume` 不改变端口；`TaskConsumer` 在本地设置暂停标志，暂停期间不调用 `receive`，`resume` 后继续。
  （2026-12-22 增量：携带 `task_id` 的控制消息走任务级语义，`pause` 持久化为 `PAUSED` 并保存/复用 checkpoint，`resume` 注入 checkpoint 后重新入队；见执行契约 12.2。）
- `NoopTaskSource` 恒返回空；`InMemoryTaskSource` 内部维护待确认队列、重试延迟队列与死信列表，用于 C1 单元测试与组合验证。

### 2.3 `EventSink` — 出站事件适配器

```python
class EventSink(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    async def publish(
        self, events: Sequence[OutboundEvent], *, target_id: str
    ) -> PublishResult: ...
```

```python
@dataclass(frozen=True)
class PublishResult:
    acked_event_ids: Tuple[str, ...] = ()
    retryable: Mapping[str, str] = field(default_factory=dict)   # event_id -> TARGET_* 错误码
    permanent: Mapping[str, str] = field(default_factory=dict)   # event_id -> TARGET_* 错误码
```

- 不变量：输入批次内每个 `event_id` 恰好出现在 `acked_event_ids` / `retryable` / `permanent` 之一；缺失项由 `EventReporter` 按 `TARGET_NETWORK_ERROR` 可重试处理并告警。
- 目标错误码使用契约 12.3 冻结集合（`TARGET_NETWORK_ERROR` / `TARGET_TIMEOUT` / `TARGET_RATE_LIMITED` / `TARGET_SERVER_ERROR` 可重试；`TARGET_AUTH_ERROR` / `TARGET_CLIENT_ERROR` / `TARGET_REDIRECT_REJECTED` / `TARGET_TLS_ERROR` 不可重试；重试耗尽由组件记 `DELIVERY_MAX_ATTEMPTS`）。
- 适配器不直接推进 Delivery State；状态机、租约、退避、死信在 `outbound/delivery.py` 与 `OutboundDeliveryRepository` 中实现。
- `OutboundEvent`：`event_id, sequence, event_type, task_id, data, timestamp, node_id, schema_version`，可选 `execution_id, sandbox_id, workspace_id, assignment_id, assignment_generation`；序列化后即契约 12.3 事件信封。
- `NoopEventSink` 返回全部 acked；`InMemoryEventSink` 记录每次批次并支持脚本化的可重试/永久失败，用于状态机与重试测试。

### 2.4 `EventSource` — 事件读取源（含 D5 沙箱事件）

```python
class EventSource(Protocol):
    async def list_after(
        self, after_sequence: int, limit: int
    ) -> Sequence[OutboundEvent]: ...
    async def latest_sequence(self) -> int: ...
```

- 核心事件源适配器 `TaskEventSource` 包装现有 `EventRepository.list_after` / `latest_sequence`（`src/neotask/storage/base.py:922-939`），把 `EventRecord` 转成 `OutboundEvent`；无核心改动。
- 沙箱事件源由 `neotask-sandbox` 按方案 A 实现（D5），后续通过 `FlowConfig.outbound.extra_sources` 注入；`EventReporter` 在报告层合并，不进入核心 EventStore。
- 约定：跨来源 `event_id` 必须全局唯一（由来源前缀保证），`EventReporter` 统一按 `event_id` 去重、按 `sequence` 排序；Delivery State 唯一键 `(target_id, event_id)`。
- `NoopEventSource` 恒空；`InMemoryEventSource` 可追加事件用于测试。

### 2.5 `InstanceRegistry` — 实例注册与心跳适配器

```python
class InstanceRegistry(Protocol):
    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    async def report(self, payload: RegistrationPayload) -> None: ...
```

- 每次心跳发送完整小快照（设计文档 6.1）；启动即全量注册，心跳默认 10 秒，资源快照 `ttl_seconds = 30`。
- `RegistrationPayload.to_dict()` 输出契约 12.4 冻结载荷：`instance_id, schema_version, version, started_at, heartbeat_at, status, capabilities, resources, labels`；`status` 取 `active / draining / stopped / failed`。
- 失败分类通过异常表达（无逐条结果）：`RegistryRejectedError(code)`（控制面 4xx，停止本轮重试并告警）、`RegistryUnavailableError(code)`（网络/超时/5xx，退避重试）；两者都不影响本地执行。
- `capabilities` 来源：`executors`（内置 `async/thread/process` + `ExecutorRegistry.names()`）、`task_capabilities`（`RegistryConfig.task_capabilities`）、`sandbox_support`（后续由沙箱组件经 `extra_capabilities` 提供）。`resources` 来源：`psutil` 懒采集（CPU/内存/GPU 可缺省）与 `pool._heartbeat_summary_async()` 的队列/在途统计（只读复用）。
- `NoopInstanceRegistry` 丢弃上报；`InMemoryInstanceRegistry` 记录全部载荷并支持失败注入。

### 2.6 错误类型与常量

`flow/errors.py` 定义稳定字符串常量（与契约 §12 表格一一对应，不写入 `Task.error_info`）：

- 入站：`SCHEMA_INVALID` / `UNSUPPORTED_VERSION` / `CAPACITY_REJECTED` / `INBOUND_RETRY_EXHAUSTED` / `CONTROL_UNKNOWN_TASK` / `CONTROL_UNSUPPORTED`；`IDEMPOTENCY_CONFLICT` 复用核心既有错误。
- 出站：`TARGET_*` 9 个 + `DELIVERY_MAX_ATTEMPTS`。
- 注册：`REGISTRATION_PAYLOAD_INVALID` / `REGISTRATION_REJECTED` / `REGISTRATION_UNAVAILABLE`。
- 异常层级：`FlowError` → `InboundValidationError` / `AdapterError` / `RegistryError` / `DeliveryError`；仅组件边界抛出。

---

## 3. 配置入口

### 3.1 入口形态（E2）

推荐 attach 式（E2 已确认），`TaskPoolConfig` / `SchedulerConfig` 不改：

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    FlowConfig, FlowIntegration,
    InboundConfig, OutboundConfig, RegistryConfig,
)
from neotask.flow.adapters.redis_stream import RedisStreamTaskSource
from neotask.flow.adapters.webhook import WebhookEventSink, WebhookInstanceRegistry

pool = TaskPool(
    config=TaskPoolConfig.production(
        "sqlite", sqlite_path="data/tasks.db", durable_events=True
    )
)
flow = FlowIntegration.attach(
    pool,
    FlowConfig(
        inbound=InboundConfig(
            source=RedisStreamTaskSource(
                redis_url="redis://127.0.0.1:6379/2",
                stream="neotask:tasks",
                group="neoflow-executor",
                consumer="node-a",
            ),
        ),
        outbound=OutboundConfig(
            target_id="neoflow-primary",
            sink=WebhookEventSink(url="https://flow.example/api/events"),
        ),
        registry=RegistryConfig(
            transport=WebhookInstanceRegistry(url="https://flow.example/api/instances"),
            task_capabilities=["video_generation"],
        ),
    ),
)
pool.start()      # 钩子自动启动 3 个端口组件
# ...
pool.shutdown()   # 钩子按阶段停止并刷新
```

- 不传 / 不 attach：`TaskPool` 无任何额外对象与后台任务，1.x 行为与性能零变化。
- 必须在 `pool.start()`（或 `scheduler.start()`）之前 attach；运行中 attach 抛 `RuntimeError`。
- `attach` 接受 `TaskPool` 或 `TaskScheduler`（解析内部 pool）；`TaskEngine` 不在 2.0.0 范围（E3）。
- 适配器实例由调用方显式构造并注入，端口与适配器解耦，测试可直接注入 `InMemory*` 实现。

### 3.2 配置模型与默认值

| 配置 | 字段 | 默认 | 说明 |
| :--- | :--- | :--- | :--- |
| `FlowConfig` | `inbound` / `outbound` / `registry` | `None` | 为 `None` 表示该端口未启用；全 `None` 时 `attach` 抛 `ValueError` |
| `InboundConfig` | `source` | 必填 | `TaskSource` 实例 |
|  | `batch_size` | `10` | 单次 `receive` 最大消息数 |
|  | `block_seconds` | `1.0` | `receive` 阻塞等待秒数 |
|  | `control_retry_max_attempts` | `5` | D4：早到控制消息有界重试次数 |
|  | `control_retry_window_seconds` | `60.0` | D4：早到控制消息重试总窗口 |
| `OutboundConfig` | `target_id` | `"neoflow"` | Delivery State 目标标识 |
|  | `sink` | 必填 | `EventSink` 实例 |
|  | `batch_max_events` | `50` | D10 |
|  | `batch_max_bytes` | `1_048_576` | D10（1 MiB） |
|  | `flush_interval_seconds` | `1.0` | D10；终态事件立即刷新 |
|  | `retry_base_delay` / `retry_max_delay` | `1.0` / `60.0` | D10，指数 ×2 |
|  | `retry_max_attempts` | `10` | D10；耗尽记 `DELIVERY_MAX_ATTEMPTS` 入 `DEAD` |
|  | `retry_jitter` | `0.2` | D10 ±20% |
|  | `relay_lease_ttl` | `30.0` | D7 多进程转发租约 |
|  | `poll_interval` | `0.5` | 扫描 EventStore 新事件的间隔（EventBus 唤醒为低延迟补充） |
|  | `extra_sources` | `()` | D5 沙箱等 `EventSource` |
| `RegistryConfig` | `transport` | 必填 | `InstanceRegistry` 实例 |
|  | `instance_id` | `None` | 缺省取 `pool._config.node_id`（默认 `hostname-pid`） |
|  | `heartbeat_interval_seconds` | `10.0` | 契约 12.4 默认节奏 |
|  | `resources_ttl_seconds` | `30.0` | 契约 12.4 |
|  | `task_capabilities` | `()` | 静态任务能力声明 |
|  | `labels` | `{}` | 透传标签 |
|  | `collect_resources` | `True` | `psutil` 可用时采集，不可用时省略 `resources` 并告警一次 |

所有配置在 `__post_init__` 做类型/范围校验（沿用 `EventStoreConfig` 风格，`models/config.py:343-373`），不合法在 `attach` 立即抛 `ValueError`。

### 3.3 配置校验规则

1. 入站启用：存储后端必须为 `sqlite` 或 `redis`；`memory` 抛 `ValueError`（契约 12.2、D8）。
2. 出站启用（E6）：默认要求 `pool.config.event_store.enabled` 为 `True`，否则 `attach` 抛 `ValueError` 并提示开启 `EventStoreConfig`；2.0.0 不提供未持久化事件的降级模式。
3. 注册启用：无存储后端限制；`psutil` 缺失时按 3.2 省略 `resources`。
4. `TaskScheduler` 的 `event_store` 通过其内部 pool 配置生效，校验与 `TaskPool` 一致。

### 3.4 未启用/缺失依赖行为

- 未 attach：`TaskPool` 新增的组件列表为空，无额外 `asyncio.Task`、连接或线程。
- `import neotask.flow`：只用标准库；`adapters/redis_stream.py` 在实例化时懒加载 `redis`，缺失抛带安装提示的 `RuntimeError`。
- `psutil` 缺失：注册仍运行，`resources` 键省略（非零值伪造），接收方按契约视为未知。

---

## 4. 核心扩展点清单

### 4.1 需要改动核心的点

| # | 扩展点 | 改动内容 | 落点 | 用途 | 兼容性 | 建议落点 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `TaskPool` 通用后台组件生命周期钩子（E4） | 新增组件注册（建议 `add_pool_component(component)`）与三阶段回调：`on_start()`、`on_shutdown_begin()`、`on_stop()` | `api/task_pool.py`：`__init__` 初始化空列表；`_start` 的 `start_components` 在 core 组件启动且 `ensure_ready` 之后、返回前启动；`_shutdown` 在 `queue_scheduler.disable()` 之前调用 `on_shutdown_begin`，在 `worker_pool.stop` / `queue_scheduler.stop` 之后、`event_bus.stop` 之前调用 `on_stop` | 启动/停止 `TaskConsumer`、`EventReporter`、`RegistryReporter`；入站停机即停拉取，出站等排空后刷完再停，注册先标 `draining` | 纯新增，未注册组件时无行为变化；启动阶段抛错使 `pool.start()` 失败；停机阶段异常记录日志不阻塞其余关闭 | 2.0 分支（1.x 功能冻结，见 E5） |
| 2 | D6 `task.reclaimed` 持久化 | 在 reclaimer 的 3 个状态写入分支（requeued / requeue-full failed / max-retries failed，对应 `worker/reclaimer.py:393,441,505`）带 `EventDraft(EventType.RECLAIMED, ...)`，与状态同事务写入；requeue 异常回滚分支（`:425`）不写回收事件。`TaskReclaimer` 增加 `durable_events` / `node_id` 参数，由 `TaskPool` 构造处传入 | `worker/reclaimer.py`、`api/task_pool.py` 的 reclaimer 构造（`:400-415`、`:512-520`） | 出站必投事件 `task.reclaimed` 进入 EventStore | 仅 EventStore 启用时多写入一种生命周期事件；未启用时 1.x 行为不变；消费方按未知事件忽略规则兼容 | 2.0 分支（C2 随出站一起交付） |
| 3 | D11 结果视图回传 `assignment_id` / `assignment_generation` | `build_result_view` 在 `task.data.__helpenx__` 同时含两字段时追加同名可选键；先用子串快速判断再解析 JSON，避免影响无元数据任务 | `core/wait.py:44-64`（覆盖 `get_result`、`wait_all`、`wait_any`、`iter_results_async`、`as_completed`） | 契约 12.2 要求结果视图原样回传重派代次 | 纯增量可选键；无该元数据的任务视图逐字段不变 | 2.0 分支（若希望 1.x 也能回传，可提前放 1.x 补丁） |
| 4 | 可选模块读取核心内部服务（内部约定，不改核心） | `flow/integration.py` 一处集中读取 `pool._event_repo`（可能为 `None`）、`pool._task_repo`、`pool._storage_config`、`pool._event_bus`、`pool._config`；不新增公开 API | `src/neotask/flow/integration.py` | EventStore 扫描、Delivery State 仓储选型、事件唤醒 | 同包私有约定；1.x 重构私有属性时由 2.0 测试兜底 | 文档化约定即可；若评审偏好显式接口，可改为 `TaskPool` 只读属性（保持 1.x 增量） |

### 4.2 不需要改核心的复用点

| 能力 | 现有入口 | 证据 |
| :--- | :--- | :--- |
| 入站事务性收件（创建 + 入队 + `created` 事件原子提交） | `pool.submit_async(...)` → `TaskDispatcher.dispatch`；SQLite 单事务、Redis 单 Lua；重复 `task_id` 抛 `TaskAlreadyExistsError`，同键不同参数抛 `IdempotencyConflictError` | `core/dispatcher.py:162-173`、`core/lifecycle.py:256-377`、`storage/sqlite.py:866-932`、`storage/redis.py:1214-1273` |
| 入站幂等键 | `submit` 的 `idempotency_key` 参数（1–255 字符） | `core/dispatcher.py:174-206`、契约 §4.1 |
| 出站事件读取 | `EventRepository.list_after(after_sequence, limit)` / `latest_sequence()` / `get()`；游标过期抛 `EventCursorExpiredError`，继电器必须停止并告警，不静默跳过 | `storage/base.py:922-944` |
| 出站唤醒 | `pool.event_bus.subscribe_global`（公开属性，仅作唤醒，事实来源仍是 EventStore）+ `poll_interval` 兜底 | `api/task_pool.py:3426-3429`、`event/bus.py:53-167` |
| 控制消息语义 | `pool.cancel_async` / `pause_task_async` / `resume_task_async`（任务级，`PAUSED` + checkpoint）与实例级 `pause_async` / `resume_async`；终态幂等返回 / 重复暂停幂等 `COMPLETED` | `api/task_pool.py`、`core/lifecycle.py`、`flow/inbound/consumer.py` |
| 实例标识 | `pool._config.node_id`（默认 `hostname-pid`）；版本 `neotask.__version__` | `models/config.py:543-548`、`__init__.py:13` |
| 执行器能力 | 内置 `async/thread/process` + `ExecutorRegistry.names()` | `executor/registry.py:47-95` |
| 资源与队列统计 | `psutil` 懒加载（`monitor/extra`）；`pool._heartbeat_summary_async()` 返回 workers/running/waiting/retry_queue/storage/version | `monitor/metrics.py:477-500`、`api/task_pool.py:3088-3116` |
| 三后端仓储模式 | 独立工厂函数模式（仿 `StorageFactory.create_event_repository`） | `storage/factory.py:226-271` |
| SQLite/Redis 连接 | `utils/sqlite_compat.py` 共享连接、`utils/redis_compat.py` 连接池 | `utils/sqlite_compat.py:566`、`utils/redis_compat.py:360` |

### 4.3 生命周期钩子语义（新增 #1 的详细约定）

- 注册仅允许 `pool.start()` 之前；组件按注册顺序启动，按逆序 `on_stop`。
- 启动点：`_start` 的 `start_components()` 中，在 `ensure_ready`、`event_bus.start`、`queue_scheduler.start`、`worker_pool.start`、`event_dispatcher.start` 之后，`start_components()` 返回之前（`api/task_pool.py:822-913`）。
- 停机点一：`_shutdown` 进入时立即调用 `on_shutdown_begin()`，先于 `queue_scheduler.disable()`（`api/task_pool.py:991-993`）→ `TaskConsumer` 停止拉取并处理当前在途消息，`RegistryReporter` 发送 `draining`。
- 停机点二：在 `worker_pool.stop`、`queue_scheduler.stop` 之后，`event_bus.stop`、`event_dispatcher.stop`、仓储 `close()` 之前调用 `on_stop()`（`api/task_pool.py:1046-1074`）→ `EventReporter` 冲刷终态事件、注册 `stopped`、释放 flow 仓储连接；每阶段独立超时与异常隔离。

### 4.4 入站任务 JSON → submit 映射（C1 规则）

| 任务 JSON 字段（契约 §6） | submit_async 参数 | 规则 |
| :--- | :--- | :--- |
| `task_id` | `task_id` | 必填、原样；已存在按幂等成功 ack |
| `data`（JSON 字符串） | `data`（dict） | `json.loads` 后须为对象；非法 → `SCHEMA_INVALID` |
| `priority` | `priority` | 仅接受用户 0–3；越界 → `SCHEMA_INVALID` |
| `ttl` | `ttl` | 存在时透传；缺省走核心默认 |
| `task_group` | `group` | 原样 |
| `task_type` / `batch_id` / `tags` / `metadata` | 同名 / `metadata` | 原样，核心负责字段校验 |
| `max_retries` / `retry_delay` | 同名 | 非 `null` 时透传 |
| `retry_backoff` / `retry_max_delay` | 组成 `retry_policy` 映射 | 三者任一非默认时构造 `RetryPolicy` 等价映射（`backoff` 仅取 `fixed/linear/exponential`） |
| `parent_task_id` / `parent_trigger` | 同名 | `success` 依赖由核心解析；父缺失等错误 → `SCHEMA_INVALID` 死信 |
| `max_cost` / `max_tokens` | 同名 | 核心负责校验 |
| `executor_options` | `executor_options` | 原样 |
| `idempotency_key` | `idempotency_key` | 信封顶层可选字段（E7 已确认），见契约 12.2 |
| `status` / `progress*` / `result` / `error*` / `node_id` / `retry_count` / `created_at` 等只读字段 | 忽略 | 契约 §3 未知/只读字段忽略；不参与提交 |
| `delay` | 不支持 | 12.2 入站任务为即时任务；若未来需要延迟入站需修订契约 |

错误映射：`InvalidTaskFieldError` / `InvalidPriorityError` / 值校验失败 → `SCHEMA_INVALID` 入站死信（ack）；`TaskAlreadyExistsError` → ack（重复收敛）；`IdempotencyConflictError` → ack + 审计记录；`QueueFullError` / 存储异常 → `CAPACITY_REJECTED` 重试，超限 `INBOUND_RETRY_EXHAUSTED` 死信。

---

## 5. C1 测试与验收

- 端口契约测试：`Noop*` / `InMemory*` 满足 Protocol；`InMemoryEventSink` 失败注入驱动 `PublishResult` 分类；`InMemoryTaskSource` 覆盖 ack / retry / dead_letter / replay。
- 配置：默认值、非法值、`memory` 入站拒绝、未开 EventStore 的出站拒绝、`attach` 重复/运行中拒绝、未 attach 零额外任务。
- 生命周期：伪组件验证 `on_start` → `on_shutdown_begin` → `on_stop` 顺序、启动失败传播、停机异常隔离；`TaskScheduler` attach 同样生效。
- 入站映射：契约 §6 每个可写字段往返、只读字段忽略、`SCHEMA_INVALID` 与幂等冲突分支。
- 核心改动回归：D6 启用 EventStore 时 `task.reclaimed` 与状态同事务落库、未启用时无新增；D11 结果视图仅在带 `data.__helpenx__` 代次字段时出现可选键；全量 `pytest tests/`、`ruff`、`mypy` 与未启用路径性能无回退。
- C1 不含真实 Redis Stream / HTTPS 适配器；C2/C3/C5 分别落地并补集成与故障注入测试。

---

## 6. 已确认决策（E1–E10，2026-12-21 收口）

全部按推荐确认，结论同步到契约 12.2（E7）与计划第 8 节：

| 编号 | 决策点 | 结论 | 权衡记录 |
| :--- | :--- | :--- | :--- |
| E1 | 模块路径与 extra | `src/neotask/flow/` + `neotask[flow]`（依赖 `redis`），`full` 纳入 `flow` | 独立包物理隔离更好，但新增打包/发布体系；只做 outbound 的用户会多装 `redis` |
| E2 | 配置入口 | `FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))`，不改 `TaskPoolConfig` | `TaskPoolConfig.flow` 字段更声明式，但改高风险 `models/config.py`、`api/task_scheduler.py` 复制链，且核心感知 2.0 细节 |
| E3 | 接入入口范围 | 2.0.0 仅 `TaskPool` / `TaskScheduler`；`TaskEngine` 明确不支持 | 支持 `TaskEngine` 需再改 `core/engine.py` 生命周期与配置；async 宿主可先用 `TaskPool` 异步 API |
| E4 | 生命周期钩子形态 | 三阶段 `PoolComponent`（`on_start` / `on_shutdown_begin` / `on_stop`） | 仅 `start/stop` 更简单，但无法同时满足"入站停机即停拉取"与"出站等排空后刷完" |
| E5 | 核心钩子落在哪个分支 | 2.0 分支；1.x 保持冻结 | 若把通用钩子先落 1.x minor，需打破"1.x 无新 minor"；2.0 分支改动集中在 `task_pool.py` 两小段，前向合并冲突有限 |
| E6 | 出站未启用 EventStore | 默认 fail-fast（`attach` 抛 `ValueError`）；2.0.0 不做降级尽力而为 | 降级可与契约"只能尽力而为"兼容，但增加一条无持久化投递路径与测试面 |
| E7 | 入站 `idempotency_key` 载体 | 信封新增可选顶层字段 `idempotency_key`（string 1–255），已按增量规则补记契约 12.2 | 或放 `data.__helpenx__.idempotency_key`（与 Shared Contracts 元数据一致，但依赖解析 data 且与提交参数不对齐） |
| E8 | 入站死信归属 | 适配器管理（`TaskSource.dead_letter/list/replay`；Redis Stream 用 DLQ 流） | flow 自有 `InboundDeadLetterRepository` 三后端更统一，但增加一套仓储；适配器方案更贴合传输语义 |
| E9 | HTTPS webhook 依赖 | 标准库 `urllib.request` + `asyncio.to_thread`（带超时与 SSL 上下文校验） | `httpx` 异步体验更好，但引入新三方依赖；如后续吞吐不足可作为可选增强 |
| E10 | D11 结果回传落点 | 改 `core/wait.py:build_result_view` 追加可选键（仅带代次元数据时） | 只在 2.0 出站信封回传可避免改核心，但不满足契约 12.2 的"结果视图"要求 |

E1–E10 已按推荐确认（2026-12-21）；结论已写回 `docs/neotask-v2.0-plan.md` 第 8 节与契约 12.2（E7），
C1 在 `releases/release_2.x` 分支从 `main` 开工，按端口、配置、核心钩子与测试拆分提交。
