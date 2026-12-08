# NeoTask 执行面协议契约（v1）

**状态**：冻结。1.x 内只做增量扩展；破坏性变更必须提升 `schema_version` 并保留旧版本可读一个 minor 版本。

**适用范围**：NeoTask 1.x 已交付的全部公开数据形态，以及 2.0 与 NeoFlow 控制面交互时复用的任务与事件结构。

本页只约束**线协议**，不约束存储实现与内部模块结构。2.0 的接入方式见第 12 节。

---

## 1. 平面划分

| 平面 | 归属 | 职责 |
| :--- | :--- | :--- |
| 控制面 | NeoFlow | DAG 拆解、任务下发、事件监听、状态推进、跨服务重试决策 |
| 执行面 | NeoTask | 拉取任务、执行 Handler、本地重试与断点续跑、上报事件、实例注册与心跳 |

NeoTask 不实现 DAG 拆解、状态推进与下发策略；这些逻辑固定在 NeoFlow 控制面。1.x 在不接入任何控制面的情况下可独立使用（Memory / SQLite / Redis 后端均可）。

---

## 2. 契约范围

**属于契约（稳定）**

- 任务 JSON 结构（第 6 节）：`Task.to_dict()` 与 `task.created` 事件负载
- 任务结果视图（第 7 节）：`pool.get_result()` 返回结构
- 事件信封与事件名、各事件负载（第 8 节）
- 任务状态枚举与状态机（第 5 节）
- 失败、重试、续跑语义（第 9 节）
- 任务标识与幂等规则（第 4 节）
- 人工等待与唤醒语义（第 9 节）
- Checkpoint / 信号保留键与版本语义（第 10 节）
- 成本字段与聚合结构（第 11 节）

**不属于契约（可自由调整）**

- 存储表结构、列名、索引；Redis 键布局与序列化方式
- 本地队列的传输格式（PriorityQueue / DelayedQueue 内部结构）
- Blackboard 进程内数据
- 日志文本、监控指标命名

---

## 3. 版本与兼容规则

- 事件信封 `schema_version` 当前为 `1`。
- **只增量**：新增字段必须可选，缺省时消费方要有安全行为；消费方必须忽略未知字段。
- **破坏性变更**（删除字段、修改类型或语义）必须提升 `schema_version`，并在至少一个 minor 版本内同时接受旧结构。
- 时间格式：任务 JSON 中的时间为 ISO 8601 字符串且带时区（如 `2026-11-12T09:30:00+00:00`）；事件信封 `timestamp` 为 epoch 秒（float）。
- 自 v1.3 起 `TaskStatus` 为标准 `str, Enum`：`str(status)` 输出小写值（如 `"waiting"`），与 `status.value`、JSON 及存储值一致；此前的输出为 `TaskStatus.RUNNING` 形式，属于日志/展示口径变化，`schema_version` 不变。
- 序列化形态差异是本契约最易出错的一点：
  - 任务 JSON（`get_task()` 与 `task.created` 负载）中，`data` / `result` / `cost_tracking` 是 **JSON 字符串**；
  - `get_result()` 视图与 `task.completed` / `task.failed` 负载中的 `result` / `cost_tracking`（`cost`）是 **已解析对象**。

---

## 4. 任务标识与幂等

- `task_id` 可由外部指定，NeoTask 原样使用；未指定时生成 `TSK{YYMMDDHHmmssffff}{random6}`。
- 周期任务每次执行使用确定性 ID `PRD_{periodic_task_id}_{slot}`（`slot` 为计划时刻的 `%Y%m%d%H%M%S%f`），用于单节点 slot 去重；该 ID 不应被解析。
- `pool.task_exists(task_id)` 判断 ID 是否被占用。
- 以相同 `task_id` 再次提交会抛 `TaskAlreadyExistsError`（不覆盖、不排队）。
- 控制面下发建议：用 DAG 节点的执行 ID 作为 `task_id`，先 `task_exists()` 再决定提交；捕获 `TaskAlreadyExistsError` 同样视为幂等成功。
- `pool.report_failure(task_id, reason)` 只接受 `RUNNING` 状态的任务。
- `pool.signal(task_id, payload=None)` 只接受 `WAITING` 状态的任务，先到先得；重复 signal 或任务已取消/已结束返回 `False`，不产生二次副作用。

---

## 5. 任务状态机

| 状态 | 语义 | 终态 |
| :--- | :--- | :--- |
| `pending` | 已创建，等待执行 | 否 |
| `running` | 执行中 | 否 |
| `waiting` | 等待外部信号（人工审批、人工校验、外部事件），不占 worker 槽位（v1.3） | 否 |
| `success` | 执行成功 | 是 |
| `failed` | 执行失败（系统异常、业务失败或等待超时） | 是 |
| `cancelled` | 已取消 | 是 |
| `scheduled` | 保留值，NeoTask 1.x 不会产生 | — |

允许的转换：

```
pending → running → success
pending → running → failed
pending → running → waiting → pending → running …   （v1.3 人工介入）
pending → cancelled
running → cancelled
running → pending   （自动/手动重试）
waiting → cancelled （v1.3，人工取消）
waiting → failed    （v1.3，等待超时）
failed  → pending   （手动重试）
```

`failed` 不区分系统异常与业务失败，二者都看 `failure_reason`：

- `failure_reason` 为空：系统异常，已走自动重试；
- `failure_reason` 非空（如 `qa_failed`）：执行器主动判定的业务失败，**不进入自动重试**，`retry_count` 保持原值；
- `failure_reason="waiting_timeout"`：等待超时（v1.3），不进入自动重试。

`waiting` 的额外约束：

- 进入等待即释放 worker 槽位，不参与 `ttl` 执行超时、心跳续期与故障回收，等待期间不触发自动重试；节点下线不影响等待任务，任何节点都可 `signal`。
- 唤醒后转 `pending` 重新入队，并以 `pending → running` 重新执行 Handler（见第 9 节的可重入重放约定）。
- 读方必须把 `waiting` 视为非终态：不得重新入队、回收或统计为成功/失败；不认识该状态的旧版本应跳过处理而不是终结任务。

---

## 6. 任务 JSON（`Task.to_dict()`）

`pool.get_task()` 与 `task.created` 事件负载使用同一结构。

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `task_id` | string | 任务 ID |
| `data` | string | 任务输入，JSON 字符串；空对象为 `"{}"` |
| `status` | string | 见第 5 节 |
| `priority` | int | `0` 最高 → `3` 最低；默认 `2` |
| `progress` | float | `0.0` – `1.0` |
| `progress_message` | string | 最近一次进度消息，无则 `""` |
| `node_id` | string | 执行节点标识，未分配为 `""` |
| `retry_count` | int | 已重试次数 |
| `ttl` | int | 任务超时秒数，默认 `3600` |
| `created_at` | string | ISO 8601，带时区 |
| `started_at` | string | 未开始为 `""` |
| `completed_at` | string | 未结束为 `""` |
| `result` | string | 执行结果，JSON 字符串；无结果为 `""` |
| `error` | string | 错误文本，无错误为 `""` |
| `failure_reason` | string | 业务失败原因，无则为 `""` |
| `task_group` | string | 业务分组（v1.5），未分组为 `""`；仅本进程调度使用 |
| `checkpoint_version` | int | 最近 checkpoint 版本，`0` 表示没有 |
| `parent_task_id` | string | 父任务 ID，无则为 `""` |
| `estimated_cost` | float | 成本金额，未上报为 `0.0` |
| `cost_tracking` | string | 成本明细 JSON 字符串，无则 `""` |
| `queue_wait_ms` | float \| null | 排队耗时（`started_at - created_at`） |
| `duration_ms` | float \| null | 执行耗时（`completed_at - started_at`） |

`cost_tracking` 解析后字段：`{tokens_in, tokens_out, api_calls, currency}`（`currency` 可缺省）。

---

## 7. 任务结果视图（`pool.get_result()`）

任务不存在返回 `null`；存在时返回：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `task_id` | string | 任务 ID |
| `status` | string | 见第 5 节 |
| `result` | object \| null | 已解析的执行结果 |
| `error` | string \| null | 错误文本 |
| `failure_reason` | string \| null | 业务失败原因 |
| `parent_task_id` | string \| null | 父任务 ID |
| `estimated_cost` | float | 成本金额 |
| `cost_tracking` | object | 成本明细（已解析；未上报为 `{}`） |
| `queue_wait_ms` | float \| null | 排队耗时 |
| `duration_ms` | float \| null | 执行耗时 |
| `created_at` | string \| null | ISO 8601 |
| `completed_at` | string \| null | ISO 8601 |

该视图不含 `data`、`priority`、`progress`、`retry_count`、`ttl`；需要完整信息用 `get_task()`。

---

## 8. 事件契约

### 8.1 信封

1.x 在进程内以 `TaskEvent` 对象传递；2.0 上报时按下列字段序列化为 JSON，字段名与对象属性一致：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `event_type` | string | 事件名，见 8.2 |
| `task_id` | string | 关联任务 ID；仅沙箱级事件允许为空字符串 |
| `execution_id` | string \| null | 关联执行记录 ID（v1.8） |
| `sandbox_id` | string \| null | 关联沙箱 ID（v1.8） |
| `workspace_id` | string \| null | 关联 Workspace ID（v1.8） |
| `data` | any | 事件负载，见 8.2 |
| `timestamp` | float | 事件产生时刻（epoch 秒） |
| `node_id` | string | 产生事件的实例标识；EventBus 未配置节点时保留事件自带值 |
| `schema_version` | int | 信封版本，当前为 `1` |

### 8.2 事件名与负载

| `event_type` | `data` |
| :--- | :--- |
| `task.created` | 任务 JSON（第 6 节） |
| `task.started` | `{node_id}` |
| `task.completed` | 执行结果对象；上报过成本时为 `{result, cost}` |
| `task.failed` | `{error, old_status, reason, cost}`；`reason` 为业务失败原因或 `null`，`cost` 为成本或 `null` |
| `task.cancelled` | `{old_status}` |
| `task.waiting` | `{old_status, signal, timeout_at}`；`timeout_at` 为等待到期时刻（epoch 秒）或 `null`（v1.3） |
| `task.signal_received` | `{signal, payload}`；`payload` 为 `signal` 调用传入的任意 JSON 值（v1.3） |
| `task.signal_reverted` | `{old_status: "pending"}`；唤醒后重新入队失败、任务回退到 `waiting` 时发布（v1.3） |
| `task.retry` | 自动重试：`{error, retry_count, max_retries, old_status}`；手动重试：`{retry_count, manual: true, old_status}` |
| `task.progress` | `{progress, message, timestamp}` |
| `task.status_changed` | `{old_status, new_status}` |
| `task.deleted` | `null` |
| `task.reclaimed` | 失败回收：`{reason, action: "failed"}`；重新入队：`{reason, retry_count, action: "requeued"}` |
| `task.checkpointed` | `{version}` |
| `task.cost_reported` | 本次上报的成本增量 `{tokens_in, tokens_out, api_calls, estimated_cost, currency?}` |

事件名常量统一由 `neotask.EventType` 提供，禁止裸字符串拼接。

### 8.3 投递语义

- 1.x 事件总线是**进程内尽力而为**的发布订阅：单个消费协程按投递顺序处理，跨任务不保证全局顺序。
- 同一任务的人工介入事件顺序固定为 `task.waiting` → `task.signal_received` → `task.started` → `task.completed`（或 `task.failed` / `task.cancelled`）；唤醒后入队失败时紧随 `task.signal_received` 发布 `task.signal_reverted`，任务保持 `waiting`。
- 待处理队列默认不设上限；配置 `event_queue_max_size` 后按 `drop` 策略丢弃新事件并计数告警。因此 1.x 事件**不承诺不丢**。
- 启用 v1.6 持久化事件后，可靠投递语义见 8.5；EventBus 本身仍按本节语义尽力而为。
- 2.0 上报到控制面时由上报端与控制面共同保证可靠性，建议至少一次投递 + 控制面按
  `task_id` / `sandbox_id` / `execution_id` 与状态机幂等推进（见第 12 节）。

### 8.4 沙箱与执行事件（v1.8 规划）

信封沿用 8.1，并携带可选 `sandbox_id` / `execution_id` / `workspace_id`。沙箱级事件允许
`task_id` 为空；1.x 只在本地 EventBus 发布，2.0 再上报控制面。

| `event_type` | `data` |
| :--- | :--- |
| `sandbox.created` | `{sandbox_id, status, owner, backend?}` |
| `sandbox.ready` | `{sandbox_id, backend, runtime_class, isolation}` |
| `sandbox.bound` | `{sandbox_id, execution_id, lease_id, lease_generation}` |
| `sandbox.unbound` | `{sandbox_id, execution_id, reason}` |
| `sandbox.paused` | `{sandbox_id, reason}` |
| `sandbox.resumed` | `{sandbox_id}` |
| `sandbox.destroyed` | `{sandbox_id, reason}` |
| `sandbox.failed` | `{sandbox_id, error_code, reason}` |
| `execution.created` | `{execution_id, task_id, sandbox_id?}` |
| `execution.bound` | `{execution_id, sandbox_id, lease_generation}` |
| `execution.started` | `{execution_id, sandbox_id}` |
| `execution.suspended` | `{execution_id, reason}` |
| `execution.resumed` | `{execution_id, sandbox_id, lease_generation}` |
| `execution.completed` | `{execution_id, exit_code, usage}` |
| `execution.failed` | `{execution_id, error_code, usage?}` |
| `execution.cancelled` | `{execution_id, reason?}` |

事件名由 `neotask.EventType` 提供；仅启用沙箱时派发。事件不携带容器 ID、runtime 参数、
Socket 或挂载路径。

### 8.5 持久化事件（v1.6）

v1.6 在 EventBus 之外增加可选的持久化事件存储（`EventStoreConfig.enabled`，默认关闭），
用于重放、恢复与补偿。启用后：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `event_id` | string | `evt_{sequence}`，存储内唯一 |
| `sequence` | int | 单节点全局单调递增，从 `1` 开始 |
| `event_class` | string | `lifecycle`（生命周期）或 `progress`（进度），由 `event_type` 派生 |

- 信封其余字段与 8.1 一致；`task_id` 必填，沙箱级事件不进入该存储。
- 持久化的生命周期事件为 `created` / `started` / `completed` / `failed` / `cancelled` /
  `retry` / `status_changed` / `waiting` / `signal_received` / `signal_reverted` /
  `deleted`。`reclaimed` 与 `checkpointed` / `cost_reported` 在 v1.6 仍仅走 EventBus；
  `progress` 由 `persist_progress` 显式开启。
- 生命周期事件与对应的任务状态写入在**同一存储事务**内提交；事件写入失败（含容量拒绝）
  时状态迁移一起失败。启用后要求 `running_persist_delay == 0`。
- 投递语义为**至少一次**：消费者按持久位点串行处理，成功后才提交位点；进程在提交前
  崩溃会重复投递，消费者须按 `event_id` 幂等。
- 消费者失败按指数退避重试，超过 `delivery_max_attempts` 进入事件死信；死信容量满时
  停止推进位点并背压，不静默丢弃。
- 事件按 `lifecycle` / `progress` 两套保留策略清理；总量或单任务超限抛
  `EventStoreFullError`；游标落在已清理区间抛 `EventCursorExpiredError`，不静默跳回最早事件。
- EventBus 与持久化消费者相互独立，`TaskEvent` 与 `EventRecord` 不自动互转。
- Memory 后端只保证进程内重放，重启即丢失，不构成崩溃恢复承诺。
- 查询与运维接口：`list_task_events` / `list_events` / `get_event` /
  `latest_event_sequence` / `purge_task_events`、消费者注册/注销/位点重置，以及
  `list_dead_letters` / `replay_dead_letter` / `purge_dead_letters`；三后端语义一致。
  进度事件默认不持久化，`EventStoreConfig.persist_progress=True` 时按最小间隔节流
  独立追加（100% 强制写入），容量不足只记告警、不影响进度上报。
- 只读视图复用上述查询接口：`GET /api/events`、`GET /api/events/{event_id}`、
  `GET /api/tasks/{task_id}/events`、SSE `GET /api/events/stream`，以及
  `neotask events` 命令；`get_metrics()` 快照包含 `event_store` 段。

设计细节见 [单节点可靠事件与持久化 Outbox](./neotask-v1.6-reliable-events-design.md)。

---

## 9. 失败、重试与续跑

| 场景 | 结果 |
| :--- | :--- |
| Handler 抛异常 | 状态回 `pending`，`retry_delay * retry_count` 延迟后重试；超过 `max_retries` 转 `failed` |
| `neotask.report_failure(reason)` 后正常返回 | 直接 `failed`，`failure_reason=reason`，不自动重试 |
| `pool.report_failure(task_id, reason)` | 同上，仅接受 `RUNNING` 任务 |
| 超时（`ttl`） | 结束为 `failed` |
| 人工等待（`wait_for_signal`） | `running` → `waiting`，释放 worker 槽位，不完成 future；等待期间不参与 `ttl` 与自动重试 |
| `signal` 唤醒 | `waiting` → `pending` → 重新执行 Handler；先到先得，重复 signal 无效 |
| 等待超时（`timeout` / `waiting_timeout`） | `waiting` → `failed`，`failure_reason="waiting_timeout"`，不自动重试 |
| 手动重试 | `failed` → `pending`，保留 checkpoint |

- 自动重试、手动重试与信号唤醒都会把最近 checkpoint 注入 `task.data["__checkpoint__"]`。
- 等待唤醒是**可重入重放**：Handler 从最近 checkpoint 恢复后从头执行，`wait_for_signal` 命中已到达的信号时直接返回 payload 而不再次挂起。与自动重试同一约定——Handler 必须在挂起前保存 checkpoint，并保证重复执行不产生重复副作用。
- `resume_from_checkpoint=True` 只作用于新的提交（`submit` / `create_pending_task`），与 `max_retries` 相互独立：前者决定首次执行前是否注入历史状态，后者只决定异常后的重试次数。
- 沙箱任务进入 `waiting` 时 Execution 置 `SUSPENDED` 并释放租约；signal 唤醒后恢复同一
  `execution_id`。自动/手动重试仍新建 Execution。

---

## 10. Checkpoint 数据面

- 版本号从 `1` 开始递增，每保存一次 `checkpoint_version + 1`；任务 JSON 中的 `checkpoint_version` 为 `0` 表示没有 checkpoint。
- 单任务保留最近 `checkpoint_keep_versions` 个版本（默认 `5`），更早版本自动淘汰。
- 恢复时，最新状态被注入 `task.data["__checkpoint__"]`。**`__checkpoint__` 是保留键**，业务 `data` 不得占用同名键。
- `task.checkpointed` 事件在每次写入后发布，`data.version` 为新版本号。
- 执行器内 async 用 `neotask.save_checkpoint(state)`；线程执行器用 `*_sync` 变体；进程执行器与执行器外场景用 `pool.save_checkpoint(task_id, state)`。

### 10.1 信号数据面（v1.3）

- `__signal__` 是保留键：`pool.signal()` 把唤醒 payload 写入 `task.data["__signal__"]`，结构为 `{signal, sequence, payload, arrived, consumed, timeout_at}`；`wait_for_signal` 消费后清除 `payload` 并复位 `arrived`。业务 `data` 不得占用同名键。
- 每次进入等待把该等待键的序号加一（`sequence`，随任务数据持久化），用于观测与排查；消费后 `arrived=False`、`consumed=True`，同一等待键再次挂起时不会误命中已消费的旧 payload。
- 每次进入等待自动保存一次 checkpoint（Handler 未保存时以空状态占位），唤醒后按第 9 节的可重入重放约定恢复。
- 信号 payload 必须是 JSON 可序列化的值；跨进程/跨节点传递依赖任务存储，不依赖进程内 Blackboard。

---

## 11. 成本

- 上报字段：`tokens_in`、`tokens_out`、`api_calls`、`estimated_cost`、`currency`；多次上报按字段累加。
- 每次上报发布 `task.cost_reported`，负载为本次增量。
- `task.completed` 的负载在「上报过成本」时包装为 `{"result": ..., "cost": ...}`，否则保持「负载即结果」的原契约。
- `pool.get_cost_summary(task_ids=None)` 返回：

```json
{
  "task_count": 10,
  "tasks_with_cost": 6,
  "tokens_in": 1200,
  "tokens_out": 3400,
  "api_calls": 8,
  "estimated_cost": 0.42,
  "currency": "USD"
}
```

`task_count` 为参与统计的任务数，`tasks_with_cost` 为其中上报过成本的任务数；币种混用时 `currency` 为 `"MIXED"`。

---

## 12. 2.0 执行面接入（NeoFlow）

2.0 只增加「执行面对接」，不改变 1.x 的任何公开结构。

| 能力 | 说明 | 复用/新增 |
| :--- | :--- | :--- |
| 任务拉取 | NeoTask 从控制面通道拉取任务，消息体沿用第 6 节任务 JSON（`data` 为 JSON 字符串） | 新增 TaskConsumer；候选 Redis Stream 消费者组，确认/重投语义在 2.0 定义 |
| Handler 执行 | 复用现有 Executor 与 WorkerPool，按 `data` 执行 | 复用 1.x |
| 事件上报 | 按第 8 节序列化 `task.*` 事件并上报控制面 | 新增 EventReporter；建议至少一次 + 控制面幂等 |
| 实例注册与心跳 | 复用既有 `NodeManager` / `HeartbeatManager` | 复用 1.x |
| 控制消息 | 取消、暂停等指令通道 | 1.x 已有本地 `cancel` / `pause`；跨服务通道在 2.0 定义 |
| 本地重试存储 | 执行面内重试状态不依赖控制面 | 复用 1.x 重试与 checkpoint |

**2.0 不做**：DAG 拆解、状态推进、任务下发策略、跨服务事件监听。这些是 NeoFlow 控制面的职责。

安装方式上，2.0 的能力作为可选依赖提供，未安装 2.0 的 1.x 用户使用 Memory / SQLite / Redis 本地能力不受任何影响。

### 12.1 沙箱资源与信任字段（v1.8 规划）

v1.8 起 `data.__helpenx__` 可携带以下可选字段，与 Shared Contracts 的 Task / Sandbox 结构一致：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `execution_trust` | string | `TRUSTED` / `UNTRUSTED`；由提交方声明，执行方不得推断 |
| `sandbox_policy` | object | 隔离等级、网络、文件系统、凭证、权限、资源与输出配额要求 |
| `sandbox_spec` | object | 命令模型输入：命令/脚本、输入引用与输出配额；与 `sandbox_id` 二选一 |
| `sandbox_id` | string | 绑定已有 managed 沙箱；与 `sandbox_spec` 二选一 |
| `workspace_id` | string | 关联 Workspace；销毁 Sandbox 不删除 Workspace |
| `owner` | object | `{kind, id}`；kind 为 `tenant` / `project` / `task` / `execution` / `manual` |
| `lease_ttl` | int | 独占租约秒数；缺省由实例配置决定 |

`sandbox_policy.isolation` 取值：`PROCESS` / `CONTAINER` / `CONTAINER_HARDENED` /
`MICROVM` / `WASM` / `REMOTE`。后端族由 Adapter 声明；等级比较只允许"大于等于"，
网络、文件系统、凭证、权限、输出配额每个维度必须被显式支持，不得降级。

执行结果与事件额外包含：

| 字段 | 位置 | 说明 |
| :--- | :--- | :--- |
| `execution_id` | 结果与 `execution.*` 事件 | 每个 Execution 唯一；等待恢复沿用同一 ID；v1.8 只读 |
| `sandbox_id` | 结果与事件 | 实际使用的沙箱；不暴露容器 ID |
| `sandbox_status` | `sandbox.*` 事件 | `CREATING` / `READY` / `RUNNING` / `PAUSED` / `DESTROYED` / `FAILED` |
| `lease_generation` | 结果与事件 | 本次执行持有的租约代次；旧代次写入拒绝 |
| `sandbox_usage` | 结果与证明 | 墙钟、CPU、内存峰值、磁盘、输出字节与产物数量 |
| `sandbox_attestation` | 结果 | backend、runtime class、隔离等级、各维度模式、策略与镜像摘要 |

规则：

- `UNTRUSTED` 必须携带 `sandbox_policy`；缺失或非法时拒绝任务，错误码 `SANDBOX_POLICY_INVALID`。
- 带 `sandbox_policy` 的任务必须携带 `sandbox_id` 或 `sandbox_spec`；缺失时拒绝，
  不把宿主 Handler 当作沙箱任务执行。
- 带策略任务只能走沙箱执行路径；无沙箱能力时 fail-closed，不回退普通执行器。
- 沙箱是一级资源：可独立创建、暂停、恢复、销毁；Task `WAITING` 不强制 Sandbox 状态变化，
  保持、暂停或销毁由策略决定。
- 租约独占并带 generation；旧 generation 的 Execution 写入与事件必须拒绝。
- Workspace 只以受管存储挂载，禁止宿主路径透传；跨信任与跨租户默认拒绝。
- `sandbox_spec` 只描述命令模型；v1.8 不定义"把宿主 Handler 连同依赖送入沙箱"的线协议。
- 容器 ID、runtime 参数、Adapter 句柄、Socket 与挂载路径等实现细节不进入结果、事件或证明。
- 未启用沙箱的 1.x 实例收到带策略任务时必须拒绝，不得忽略字段后执行。
- 2.0 实例在 `runtime-registration` 上报 `sandbox_support`（backend、runtime class、
  隔离等级、各维度模式与资源上限）；未声明或不支持的维度按 fail-closed 拒绝，不由提交方推断。

错误码：

| 错误码 | 含义 |
| :--- | :--- |
| `SANDBOX_UNAVAILABLE` | 无可用运行时、依赖缺失或权限不足 |
| `SANDBOX_POLICY_INVALID` | 信任级别、策略或执行规格非法 |
| `SANDBOX_BINDING_CONFLICT` | 沙箱已被占用、状态不可绑定或策略不匹配 |
| `SANDBOX_LEASE_EXPIRED` | 租约过期或 generation 不匹配 |
| `SANDBOX_LIMIT_EXCEEDED` | 资源或墙钟时间超限 |
| `SANDBOX_OUTPUT_QUOTA_EXCEEDED` | 输出字节或产物数量超限 |
| `SANDBOX_EXECUTION_ERROR` | 运行时异常终止或沙箱非正常退出 |
| `WORKSPACE_UNAVAILABLE` | Workspace 不存在、不可挂载或配额不足 |
| `WORKSPACE_TRUST_MISMATCH` | Workspace 与沙箱信任级别或归属不匹配 |

---

## 13. 实现检查清单

接入方（NeoFlow 或第三方）实现时逐项确认：

- [ ] 只通过任务 JSON、`get_result()` 与事件消费数据，不直接读写 NeoTask 的存储表或 Redis 键。
- [ ] 按 `task_id` 幂等推进状态，重复事件不产生二次副作用。
- [ ] 启用持久化事件时按 `event_id` 幂等消费，以持久位点续读；游标过期时重新对齐起点，不静默跳过。
- [ ] 事件死信满时按背压暂停消费者，不丢弃事件。
- [ ] 沙箱与执行事件按 `sandbox_id` / `execution_id` + `lease_generation` 幂等，不按 `task_id` 推断。
- [ ] 忽略不认识的字段；只在 `schema_version` 提升时调整解析。
- [ ] 区分「业务失败（`failure_reason` 非空）」与「系统异常重试中」；`waiting_timeout` 是等待超时，不是业务失败。
- [ ] 把 `waiting` 视为非终态：未识别时跳过，不重新入队、不回收、不按成功/失败统计。
- [ ] 不依赖 Blackboard 传递跨服务数据（它只在单进程内有效）。
- [ ] 恢复任务时尊重 `task.data["__checkpoint__"]` 与 `task.data["__signal__"]` 两个保留键。
- [ ] 时间解析同时兼容带时区的 ISO 8601 与 epoch 秒两种形态。
