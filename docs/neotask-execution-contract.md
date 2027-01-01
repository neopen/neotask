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
- 幂等提交记录与参数摘要语义（第 4.1 节，v1.7）
- 任务查询、批量清理与并行等待（第 7.1 / 7.2 节，v1.7）
- Session 维度：可选 `session_id`、按 session 列出任务与成本聚合（第 6 / 7 / 7.2 / 11 节，v1.14）
- 智能体身份元数据：可选 `agent_id` / `agent_version`、按身份查询（第 6 / 7 / 7.2 节，v1.14 P2）
- Evals 写读链路：可选 `evaluation` 字段、评估上报/汇总、`task.evaluation_reported` 事件与 `explain_task` 展示（第 6 / 7 / 8 / 11 节，v1.14）
- 首个完成等待 `wait_any`（第 7.5 节，v1.12）
- 流式结果回收 `iter_results_async` / `as_completed`（第 7.6 节，v1.13 C1）
- 任务级成本 / Token 预算护栏与执行体内 `remaining_budget()`（第 7.7 / 11 节，v1.13 C2）；v1.14 P2 新增链级 / 父子 / Session 预算作用域（第 2 / 7.7 节）
- 重试分类 `NonRetryableError` 与 `report_failure(..., retryable=True)`（第 9 / 13 节，v1.13 C3）
- 逐任务执行策略覆盖与结构化错误（第 9 节，v1.7）
- 智能体实践文档与示例 37–39（第 7.6 / 7.7 / 9 / 13 节的推荐用法；v1.13 C4，已交付，不新增契约字段）
- 2.0 执行面接入：三端口信封、投递语义、幂等键与错误码（第 12 节，2026-12-21 冻结）

**不属于契约（可自由调整）**

- 存储表结构、列名、索引；Redis 键布局与序列化方式
- 本地队列的传输格式（PriorityQueue / DelayedQueue 内部结构）
- Blackboard 共享上下文数据（v1.14 起 Memory / SQLite / Redis 三后端统一端口，仍不属于契约数据面）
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
- v1.7 新增字段（`task_type` / `batch_id` / `tags` / `metadata` / `error_info` 与逐任务执行策略覆盖）全部可选，缺省时旧任务行为不变；消费方忽略未知字段即可，`schema_version` 保持 `1`。其中 `tags` 为字符串数组、`metadata` 与 `error_info` 为**已解析对象**，与上一组字符串字段的差异同时存在。
- v1.14 新增可选字段 `session_id`（≤ 128 字符，缺省或旧任务为 `""`）；不传时查询/提交/成本聚合行为与旧版本一致，`schema_version` 保持 `1`。
- v1.14 新增可选字段 `evaluation`（评估结果对象，缺省或旧任务为 `null`）；未上报评估时结果视图、事件与调度行为与旧版本一致，`schema_version` 保持 `1`。
- v1.14 P2 新增可选字段 `agent_id`（≤ 256 字符）与 `agent_version`（≤ 128 字符），缺省或旧任务为 `""`；仅作身份记录与查询维度，不参与能力匹配或调度，`schema_version` 保持 `1`。

---

## 4. 任务标识与幂等

- `task_id` 可由外部指定，NeoTask 原样使用；未指定时生成 `TSK{YYMMDDHHmmssffff}{random6}`。
- 周期任务每次执行使用确定性 ID `PRD_{periodic_task_id}_{slot}`（`slot` 为计划时刻的 `%Y%m%d%H%M%S%f`），用于单节点 slot 去重；该 ID 不应被解析。
- `pool.task_exists(task_id)` 判断 ID 是否被占用。
- 以相同 `task_id` 再次提交会抛 `TaskAlreadyExistsError`（不覆盖、不排队）。
- 控制面下发建议：用 DAG 节点的执行 ID 作为 `task_id`，先 `task_exists()` 再决定提交；捕获 `TaskAlreadyExistsError` 同样视为幂等成功。
- `pool.report_failure(task_id, reason)` 只接受 `RUNNING` 状态的任务。
- `pool.signal(task_id, payload=None)` 只接受 `WAITING` 状态的任务，先到先得；重复 signal 或任务已取消/已结束返回 `False`，不产生二次副作用。

### 4.1 幂等提交（v1.7）

接受可选 `idempotency_key`（1–255 个字符，作用域为当前 NeoTask 存储，多进程共享）的
入口：`TaskPool.submit[_async]`、`TaskScheduler.submit_delayed[_async]` /
`submit_at[_async]` 与 `TaskEngine.submit`。周期任务定义、批量提交与
`create_pending_task` 不支持幂等键。

- 运维查询：`get_idempotency_record[_async](key)` 返回
  `{idempotency_key, task_id, request_digest, created_at, expires_at}`，无记录返回
  `null`；时间为带时区的 ISO 8601 字符串。
- 参数摘要 `request_digest` 形如 `v1:sha256:<hex>`，对提交参数做规范化 JSON 后计算：
  `data`（对象键排序）、`priority`（整数）、`delay`、`ttl`、`task_group`、`parent_task_id`、
  `task_type`、`batch_id`、`tags`（去重并排序）、`metadata`（键排序）、`max_retries`、
  `retry_delay`、`resume_from_checkpoint`，以及显式 `task_id`（未指定为 `null`）。
  v1.11 起 `parent_trigger` 仅在非默认值（`success`）时进入摘要；`none` 提交的摘要与
  1.10 及以前保持一致，升级后旧幂等记录仍可命中。`retry_backoff`（非空）与
  `retry_max_delay`（非 `null`）同样仅在非默认值时进入摘要，默认 linear 摘要不变。
  v1.14 起 `session_id` 仅在非空时进入摘要；未设置或为空串时摘要与旧版本一致。
  v1.14 P2 起 `agent_id` / `agent_version` 同样仅在非空时进入摘要。
  摘要带版本前缀，未来调整算法时以 `v2:` 区分，不与旧摘要静默互通。
- 同键同摘要：不创建任务、不产生事件、不重新执行，直接返回原 `task_id`。原任务可能
  已结束或已被清理，调用方用 `get_task()` 判断当前状态；原任务执行失败不影响该语义。
- 同键不同摘要：抛 `IdempotencyConflictError`，携带 `idempotency_key`、
  `existing_task_id`、`existing_digest` 与 `request_digest`；不覆盖原记录。
- 幂等记录、任务记录与首次入队在**同一存储事务**内提交：并发同键提交只产生一个原生
  任务；队列已满（`QueueFullError`）或存储失败时记录与任务都不保留，同一键可安全重试。
  提交成功后的执行失败属于任务状态，不属于提交失败。
- 记录保留期由 `TaskPoolConfig.idempotency_ttl`（默认 `86400` 秒）控制，独立于任务
  `ttl`；过期后同键提交按新请求处理。过期记录在提交路径惰性覆盖，
  `purge_idempotency_records[_async](before=None)` 提供手动清理并返回删除条数。
  v1.7 不提供后台定期清理。
- 记录过期不检查任务状态：需要覆盖长等待（`waiting`）任务时，应把 `idempotency_ttl`
  调到大于最长等待时长。
- 不支持幂等键的入口（`submit_many` / `submit_batch`、周期任务定义、
  `create_pending_task`）与不带幂等键的重复 `task_id` 沿用原语义
  （`TaskAlreadyExistsError`）；v1.7 不扩展批量幂等。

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

- 进入等待即释放 worker 槽位，不参与结果保留期、心跳续期与故障回收，等待期间不触发自动重试；节点下线不影响等待任务，任何节点都可 `signal`。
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
| `priority` | int | 用户声明优先级，`0` 最高 → `3` 最低；默认 `2`。v1.9 起系统内部重排队使用保留优先级带，但不写入该字段（任务声明值不变） |
| `progress` | float | `0.0` – `1.0` |
| `progress_message` | string | 最近一次进度消息，无则 `""` |
| `progress_step` | int \| null | 可选阶段序号（v1.10，从 1 开始）；未上报为 `null` |
| `progress_total_steps` | int \| null | 可选阶段总数（v1.10）；未上报为 `null` |
| `node_id` | string | 执行节点标识，未分配为 `""` |
| `retry_count` | int | 已重试次数 |
| `ttl` | int | 结果保留期（秒）；终态后按完成时间 + `ttl` 清理，默认 `3600` |
| `created_at` | string | ISO 8601，带时区 |
| `started_at` | string | 未开始为 `""` |
| `completed_at` | string | 未结束为 `""` |
| `result` | string | 执行结果，JSON 字符串；无结果为 `""` |
| `error` | string | 错误文本，无错误为 `""` |
| `failure_reason` | string | 业务失败原因，无则为 `""` |
| `task_group` | string | 业务分组（v1.5），未分组为 `""`；仅本进程调度使用 |
| `task_type` | string | 业务类型（v1.7），未设置或旧任务为 `""`；可索引 |
| `batch_id` | string | 批次 ID（v1.7），未设置为 `""`；可索引 |
| `session_id` | string | 会话 ID（v1.14），未设置或旧任务为 `""`；可索引。建议与 Blackboard 的 `scope=f"session:{session_id}"` 约定对齐 |
| `agent_id` | string | 智能体稳定标识（v1.14 P2），未设置或旧任务为 `""`；可索引 |
| `agent_version` | string | 智能体版本（v1.14 P2），未设置或旧任务为 `""`；可索引，与 Shared Contracts `agent.agent_version` 对齐 |
| `evaluation` | object \| null | 评估结果（v1.14），未评估或旧任务为 `null`；已解析对象 `{score, labels, evaluator}`，不参与调度 |
| `tags` | array[string] | 业务标签（v1.7），未设置为 `[]`；语义为集合，顺序不作为语义 |
| `metadata` | object | 任意 JSON 元数据（v1.7），默认 `{}`；已解析对象，非 JSON 字符串 |
| `max_retries` | int \| null | 单任务重试次数覆盖（v1.7）；`null` 表示继承全局配置 |
| `retry_delay` | float \| null | 单任务重试间隔覆盖（v1.7，秒）；`null` 表示继承全局配置 |
| `retry_backoff` | string | 重试退避方式（v1.11）：`""`（linear）/ `fixed` / `exponential` |
| `retry_max_delay` | float \| null | 重试延迟上限（v1.11，秒，适用于所有退避模式）；`null` 表示不封顶 |
| `error_info` | object \| null | 结构化错误（v1.7），无错误为 `null`；结构见第 9 节 |
| `checkpoint_version` | int | 最近 checkpoint 版本，`0` 表示没有 |
| `parent_task_id` | string | 父任务 ID，无则为 `""`；`parent_trigger="success"` 时为依赖父 |
| `parent_trigger` | string | 父触发方式（v1.11）：`none`（默认，仅关联）/ `success`（父成功后才释放执行） |
| `estimated_cost` | float | 成本金额，未上报为 `0.0` |
| `cost_tracking` | string | 成本明细 JSON 字符串，无则 `""` |
| `max_cost` | float \| null | 任务级成本上限（v1.13），非负有限值；`null` 表示不限 |
| `max_tokens` | int \| null | 任务级 Token 上限（v1.13，累计 `tokens_in + tokens_out`），非负整数；`null` 表示不限 |
| `budget_scope_id` | string | 预算作用域 ID（v1.14 P2），未加入为 `""`；同作用域任务汇总受域上限约束 |
| `budget_scope_max_cost` | float \| null | 预算作用域成本上限（v1.14 P2），非负有限值；`null` 表示不限 |
| `budget_scope_max_tokens` | int \| null | 预算作用域 Token 上限（v1.14 P2），非负整数；`null` 表示不限 |
| `queue_wait_ms` | float \| null | 排队耗时（`started_at - created_at`） |
| `duration_ms` | float \| null | 执行耗时（`completed_at - started_at`） |
| `lock_fence` | int \| null | 内部字段（v1.7.1）：本次执行的锁 fencing token；旧任务或未启用 fencing 为 `null`，调用方不应依赖其值 |
| `executor_options` | object \| null | 执行器透传选项（v1.8）：不透明 JSON，核心不解释，执行时原样交给执行器；未设置为 `null` |

`cost_tracking` 解析后字段：`{tokens_in, tokens_out, api_calls, currency}`（`currency` 可缺省）。

v1.7 字段校验（提交时执行，超限抛 `InvalidTaskFieldError`，任务不入库）：
`task_type` ≤ 64 字符，`batch_id` ≤ 128 字符，`session_id`（v1.14）≤ 128 字符，
`agent_id`（v1.14 P2）≤ 256 字符，`agent_version`（v1.14 P2）≤ 128 字符；`tags` ≤ 16 个且单个 ≤ 64 字符，
重复项去重；`metadata` 序列化后 ≤ 16 KiB，键为 ≤ 64 字符的字符串；`executor_options`
序列化后 ≤ 64 KiB。字段可缺省，缺省取上表默认值；旧 SQLite 库启动时自动补列，
旧任务按默认值读取。

v1.11 依赖字段：`parent_trigger` 只接受 `none` / `success`；`success` 要求
`parent_task_id` 非空。`depends_on=parent_id` 是 `parent_task_id=parent_id` +
`parent_trigger="success"` 的语法糖，冲突参数抛 `InvalidTaskFieldError`。父任务未终态
时子任务只落库不入队（`restore_pending=false`），父成功后再释放；父失败/取消/缺失
按第 13 节错误码处理。

v1.11 重试策略：`retry_policy` 接受 `RetryPolicy` 或映射
`{max_retries, delay, backoff, max_delay}`；`backoff` 仅接受 `fixed / linear /
exponential`（默认 `linear`），第 `attempt` 次重试（从 1 开始）延迟分别为
`delay`、`delay * attempt`、`delay * 2^(attempt-1)`，`max_delay` 对所有模式封顶；
不引入 jitter。`retry_policy` 与显式 `max_retries` / `retry_delay` 同时给出且不一致时抛
`InvalidTaskFieldError`。默认 `linear` 落库为 `retry_backoff=""` 以保持 1.10 行为与摘要
兼容。v1.11 中 `retry_policy` 接入即时提交、`create_pending_task`、`submit_chain` 段与
`TaskScheduler.submit` / `TaskEngine.submit`，延迟与周期入口不提供该参数。

v1.13 预算字段：`max_cost` 为非负有限数字（拒绝 `bool`、负数、NaN/Inf 与非数值），
`max_tokens` 为非负整数（拒绝 `bool`、负数与非整数）；非法值提交时抛
`InvalidTaskFieldError`，任务不入库。`submit` / `submit_many` / `submit_batch` 条目 /
`submit_chain` 首步与步骤 / `create_pending_task`，以及 `TaskScheduler` 的 `submit` /
`submit_delayed` / `submit_at` / `submit_many` / `submit_chain` 接受这两个字段，缺省
`null` 表示不限。
`submit_batch` 条目仅在为映射、`data` 为映射且包含 `max_cost` 或 `max_tokens` 时
按结构化条目解析，未给出的字段继承 batch 默认值，未知键抛
`InvalidTaskFieldError("batch_entry", ...)`；原始条目保持 `data` 原样并应用 batch
默认值。`submit_chain` 步骤可覆盖默认值。旧 SQLite 库启动时自动补列，旧任务按
`null` 读取；Memory / Redis 无需迁移。

v1.14 会话字段：`session_id` 为不超过 128 字符的字符串，缺省为空串 `""`（表示未归属
会话）；非法值提交时抛 `InvalidTaskFieldError`（`field="session_id"`），任务不入库。
`submit` / `submit_many` / `submit_batch` / `submit_chain` / `create_pending_task`，
以及 `TaskScheduler` 的 `submit` / `submit_delayed` / `submit_at` / `submit_many` /
`submit_chain` 接受该字段；`submit_batch` 结构化条目与 `submit_chain` 步骤可覆盖
batch / 链默认值，原始批量条目继承 batch 默认值。`TaskQuery(session_id=...)` 为等值
过滤（`""` 匹配未归属会话任务），`get_cost_summary(..., session_id=...)` 仅统计匹配
会话；未传时行为与 v1.13 一致。旧 SQLite 库启动时自动补列并建 `idx_tasks_session`
索引，旧任务按 `""` 读取；Memory / Redis 无需迁移。

v1.14 P2 智能体身份字段：`agent_id`（≤ 256 字符）与 `agent_version`（≤ 128 字符）均为
可选字符串，可独立提供；缺省为空串 `""`（表示未归属或未知），旧任务按 `""` 读取。
非法类型或超长抛 `InvalidTaskFieldError`（对应 `field`），任务不入库；核心只做类型与
长度校验，不强制语义化版本，也不据此做能力匹配或调度路由。`submit` / `submit_many` /
`submit_batch` / `submit_chain` / `create_pending_task` 与 `TaskScheduler` 对应入口均接受；
`submit_batch` 结构化条目与 `submit_chain` 步骤可覆盖默认值。`TaskQuery(agent_id=...,
agent_version=...)` 为等值过滤（`""` 匹配未设置任务），`list_tasks(agent_id=...,
agent_version=...)` 复用同一过滤；未传时行为与旧版本一致。`explain_task` 在任一字段非空时
附加可选 `agent` 段 `{agent_id, agent_version}`（缺失字段为 `null`）。Shared Contracts 适配器
会把契约 `agent` 对象写入这两个字段，并在 `agent_result` 缺少显式参数时回退读取。旧 SQLite
库启动时自动补列并建 `idx_tasks_agent` / `idx_tasks_agent_version` 索引；Redis 为
`agent` / `agent_version` 维护查询索引维度。

v1.14 P2 预算作用域字段（可选）：`budget_scope_id`（≤ 128 字符，缺省 `""`）、
`budget_scope_max_cost`（非负有限数字或 `null`）、`budget_scope_max_tokens`（非负整数或
`null`）；域上限必须与 `budget_scope_id` 同时提供，否则抛 `InvalidTaskFieldError`
（`field="budget_scope_id"`），非法上限分别以 `budget_scope_max_cost` /
`budget_scope_max_tokens` 报错。`submit_chain` / `TaskScheduler.submit_chain` 新增
`chain_max_cost` / `chain_max_tokens`，校验错误字段使用对应链级参数名；它们为整条链
生成共享的随机 `chain:<uuid>` 作用域，该自动作用域 ID 不进入幂等摘要（链级上限字段仍参与
摘要），并发同键同参数提交只创建一条链并返回相同 task_id 列表。带幂等键时，同键同参数的
幂等重试返回既有任务并复用原作用域；幂等记录过期或被清理后同键重新提交视为新请求，生成
独立作用域，不继承旧链用量。带 `max_cost` / `max_tokens` 的父任务
首次派生子任务时升级为预算锚点（`budget_scope_id = parent.task_id`，域上限复制自父任务），
后代自动继承；调用方未显式加入作用域时，提交字段中匹配
`TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` 的 `session_budgets`（键为
`session_id`，值为 `BudgetLimit` 或 `{max_cost, max_tokens}`）会自动加入
`session:<session_id>` 作用域；若 `session:<session_id>` 超过 128 字符（`session_id`
长度 121–128），使用确定性的 `session:<sha256(session_id)>` 作为作用域 ID 以保持字段上限。
解析优先级为链级显式作用域 > 父任务作用域 / 锚点 >
会话预算配置。作用域上限与任务级上限并存，任务级先判定。旧 SQLite 库启动时自动补列
`budget_scope_id` / `budget_scope_max_cost` / `budget_scope_max_tokens` 并建
`idx_tasks_budget_scope`，旧任务按空值读取；Memory / Redis 无需迁移，Redis 维护
`budget_scope` 索引。幂等摘要仅在非空 / 非 `null` 时纳入这些字段。

内部字段 `lock_fence`（v1.7.1）用于多节点锁丢失后拒绝过期执行者：`start_task` 把当前
锁的 token 写入任务，`complete_task` / `fail_task` / `prepare_retry` 的 CAS 同时校验
该值，不匹配时丢弃写入并记录 `stale_fence`。锁丢失（`lock_lost` /
`lock_lost_uncertain`）不承诺 exactly-once，业务重试需自行幂等。

锁相关失败原因（`failure_reason`）取值（v1.7.1）：

- `lock_lost`：确认锁已被他人持有，本执行者中止，执行结果被丢弃；
- `lock_lost_uncertain`：无法确认锁状态（续期预算耗尽/重取异常），同样丢弃结果；
- `stale_fence`：终态写入因 fencing token 过期被拒。该原因只出现在日志、指标与
  执行者自己的失败统计中，不写入任务记录——任务终态由当前 fence 持有者决定。

锁可靠性计数器通过 `pool.get_metrics()["lock_metrics"]` 暴露：
`renew_fail`（按 `transient|missing|mismatch`）、`regrab_total`、`lost_total`、
`lost_uncertain_total`、`stale_fence_total`；Prometheus 导出为
`neotask_lock_renew_fail_total{reason=...}` 等同名 counter。

---

## 7. 任务结果视图（`pool.get_result()`）

任务不存在返回 `null`；存在时返回：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `task_id` | string | 任务 ID |
| `status` | string | 见第 5 节 |
| `result` | object \| null | 已解析的执行结果 |
| `error` | string \| null | 错误文本 |
| `error_info` | object \| null | 结构化错误（v1.7） |
| `failure_reason` | string \| null | 业务失败原因 |
| `task_type` | string | 业务类型（v1.7），未设置为 `""` |
| `batch_id` | string | 批次 ID（v1.7），未设置为 `""` |
| `session_id` | string | 会话 ID（v1.14），未设置为 `""` |
| `agent_id` | string | 智能体稳定标识（v1.14 P2），未设置为 `""` |
| `agent_version` | string | 智能体版本（v1.14 P2），未设置为 `""` |
| `evaluation` | object \| null | 评估结果（v1.14），仅在已上报时非 `null`；`{score, labels, evaluator}` |
| `tags` | array[string] | 业务标签（v1.7），无标签为 `[]` |
| `metadata` | object | 任意 JSON 元数据（v1.7），无元数据为 `{}` |
| `parent_task_id` | string \| null | 父任务 ID |
| `estimated_cost` | float | 成本金额 |
| `cost_tracking` | object | 成本明细（已解析；未上报为 `{}`） |
| `queue_wait_ms` | float \| null | 排队耗时 |
| `duration_ms` | float \| null | 执行耗时 |
| `created_at` | string \| null | ISO 8601 |
| `completed_at` | string \| null | ISO 8601 |

该视图不含 `data`、`priority`、`progress`、`retry_count`、`ttl` 与逐任务执行策略覆盖
（`max_retries` / `retry_delay`）；需要完整信息用 `get_task()`。

### 7.1 并行等待 `wait_all`（v1.7）

`wait_all[_async](task_ids, timeout=None)` 一次等待多个任务：

- 返回结果列表，元素为第 7 节结果视图，**顺序与输入一致**；不存在的 `task_id` 对应
  元素为 `null`；重复 ID 重复出现在对应位置。
- 共享一个截止时间：`timeout` 作用于整体等待，总耗时约等于最慢任务，不随任务数量
  线性累加，不逐任务串行等待。`timeout=None` 表示不设截止时间。
- 单项失败（`failed` / `cancelled`）不取消、不影响其他任务，按结果视图正常返回。
- 到截止时间仍有任务未结束：抛 `WaitAllTimeoutError`（`TaskSchedulerError` 子类），
  携带 `results`（输入顺序，未结束为 `null`）与 `timed_out`（未结束的 ID 列表）；
  不取消任何任务。同步与异步入口语义一致；空列表立即返回 `[]`。
- 实现说明（v1.12）：本地路径由 `FutureManager` 完成通知唤醒（内存 / SQLite 不再按
  时间片整批回查）；Redis 共享队列保留 0.05s 仓储回查兜底。上述返回结构与语义不变。

### 7.2 任务查询与批量清理（v1.7）

`query_tasks[_async](query, limit=100, offset=0)`、`count_tasks[_async](query)` 与
`purge_tasks[_async](query, max_tasks=1000)` 接受同一 `TaskQuery`：

| 字段 | 类型 | 语义 |
| :--- | :--- | :--- |
| `task_type` | string \| null | 等值 |
| `batch_id` | string \| null | 等值 |
| `session_id` | string \| null | 等值（v1.14） |
| `agent_id` | string \| null | 等值（v1.14 P2） |
| `agent_version` | string \| null | 等值（v1.14 P2） |
| `tags` | array[string] \| null | 同时包含全部标签（AND；单标签即包含） |
| `status` | array[string] \| null | 状态 IN |
| `task_group` | string \| null | 等值 |
| `metadata` | object \| null | 仅限白名单键的等值匹配 |

- 所有非空条件按 AND 组合；无条件的查询等价于按稳定顺序列出任务。
- `list_tasks[_async](status=None, limit=100, offset=0, *, session_id=None, agent_id=None,
  agent_version=None)`（v1.14 起支持 `session_id`，v1.14 P2 起支持 `agent_id` / `agent_version`）
  支持可选过滤，按会话或智能体身份列出任务；排序、分页与等效 `TaskQuery` 一致，不传时行为
  与旧版本相同。
- 排序固定为 `created_at DESC, task_id ASC`（v1.4 稳定顺序契约），分页可复现。
- `limit` 取值 1–1000（默认 100），`offset` ≥ 0；`query_tasks` 返回任务 JSON 列表
  （第 6 节），`count_tasks` 忽略分页返回匹配总数。
- `metadata` 条件只接受 `TaskPoolConfig.metadata_index_keys` 中登记的键；其他键抛
  `UnsupportedQueryError`，不静默退化为全表扫描。任意 `metadata` 仍可存储与读取，
  但只有白名单键承诺避免全表扫描。
- `purge_tasks` 先按查询取 ID，再按 ID 删除；只删除终态（`success` / `failed` /
  `cancelled`）任务，`pending` / `running` / `waiting` 跳过。`max_tasks` 为单次上限
  （默认 1000），返回 `{matched, deleted, skipped_non_terminal}`；
  不提供无界条件删除。
- 三后端语义一致；旧 SQLite 库启动时自动补列并为新增索引回填，Redis 为新增索引
  提供一次性回填标记。

### 7.3 任务解释 `explain_task()`（v1.11）

`explain_task[_async](task_id)` 返回只读诊断对象（`schema_version: 1`）：任务不存在
返回 `null`；不包含任务 `data` 与执行 `result`。字段只允许 additive 扩展：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `schema_version` | int | 固定为 `1`；不兼容调整需提升版本 |
| `task_id` | string | 任务 ID |
| `status` | string | 见第 5 节 |
| `priority` | int | 用户优先级 0–3 |
| `node_id` | string | 执行节点，未分配为 `""` |
| `queue` | object | `{queued, delayed}`：分别表示位于即时队列、延迟队列；均 `false` 表示未排队（运行中/终态/阻塞/尚未入队） |
| `dependency` | object | `{parent_task_id, parent_trigger, parent_status, blocked}`；`parent_task_id` / `parent_status` 无则为 `null`；`blocked=true` 表示 `PENDING` 且等待父成功释放（`parent_trigger="success"` 且未入队） |
| `retry` | object | `{retry_count, max_retries, retry_delay, backoff, max_delay, next_delay}`；`max_retries` / `retry_delay` 为生效值（任务覆盖或池配置），`backoff` 空值输出 `linear`，`next_delay` 为下一次重试延迟（已无重试预算为 `null`，不引入 jitter） |
| `last_error` | object | `{code, retryable}`，取自 `error_info`；无结构化错误时 `code=null, retryable=false` |
| `evaluation` | object \| 可选 | v1.14：仅当任务已有评估结果时出现，内容为 `{score, labels, evaluator}`；不解释分数，不影响建议 |
| `budget` | object \| 可选 | v1.13 C2：仅当任务配置 `max_cost` 或 `max_tokens` 时出现；`{max_cost, max_tokens, estimated_cost, tokens_in, tokens_out, tokens_used, remaining_cost, remaining_tokens, cost_exceeded, tokens_exceeded, exceeded}`；`remaining_*` 下限截断为 0，未设上限的对应项为 `null`；未配置预算时不含该键 |
| `budget_scope` | object \| 可选 | v1.14 P2：仅当任务加入预算作用域（`budget_scope_id` 非空）时出现；`{id, max_cost, max_tokens}`，仅描述该任务的域配置，不给出汇总用量；未加入作用域时不含该键 |
| `suggestions` | array[string] | 确定性规则文案（依赖阻塞/父状态、延迟与排队、等待信号、运行中、错误码、重试耗尽/不可重试等），不做概率诊断 |

`budget` 为 additive 可选字段，`schema_version` 仍为 `1`；`BUDGET_EXCEEDED` 的
`suggestions` 给出确定性建议（提高 `max_cost` / `max_tokens` 或减少用量后手动重试）；
`NON_RETRYABLE_ERROR` 给出检查输入/原因后重新提交的确定性建议，且不再附加通用非重试提示。

### 7.4 优先级调整 `update_priority()`（v1.11）

`update_priority[_async](task_id, priority) -> bool`：

- 仅接受 `PENDING` 任务与用户优先级 `0–3`；非法值抛 `InvalidPriorityError`，
  任务不存在或非 `PENDING` 返回 `false`（不抢占 `RUNNING`，不设置系统保留带）。
- 先以 `save_fields_if_status`（期望 `PENDING`）CAS 更新任务 `priority` 字段，再对
  即时/延迟队列执行 `reprioritize`；队列重排失败不回滚任务字段（best-effort），
  字段已更新时仍返回 `true`。阻塞或未入队的 `PENDING` 任务仅更新字段，后续释放 /
  入队时按新优先级生效。
- 延迟任务只更新优先级记录，到期提升时按新值进入就绪队列；不新增事件。

### 7.5 首个完成等待 `wait_any`（v1.12）

`wait_any[_async](task_ids, timeout=None) -> 结果视图 | null`：

- 返回第一个进入终态（`success` / `failed` / `cancelled`）任务的结果视图（第 7 节）；
  失败与取消按结果视图正常返回，不抛异常。
- 调用时已有多个终态任务：按输入顺序取第一个；并发完成先被观察到者返回（best-effort）。
- 不存在的 `task_id` 忽略；重复 ID 去重；空输入或全部不存在时立即返回 `null`。
- 共享截止时间：到截止仍无终态任务时抛 `WaitAnyTimeoutError`（`TaskSchedulerError`
  子类，`code="WAIT_ANY_TIMEOUT"`），携带 `timed_out`（仍未结束且存在的唯一 ID，输入
  顺序）与 `timeout`；不取消任何任务。同步与异步入口语义一致。
- 实现与 7.1 一致：本地由完成通知唤醒，Redis 保留仓储回查兜底；等待期间不修改任务状态。

### 7.6 流式结果回收 `iter_results_async` / `as_completed`（v1.13 C1）

- `iter_results_async(task_ids, timeout=None)` 异步迭代结果视图：`TaskPool`、
  `TaskScheduler`、`TaskEngine` 提供（`TaskEngine` 为纯异步入口，无同步迭代版本）。
- `as_completed(task_ids, timeout=None)` 同步迭代结果视图：`TaskPool` 提供，
  `TaskScheduler` 转发；在 `TaskPool` 事件循环线程（任务执行体）内调用抛
  `RuntimeError`，提示改用 `iter_results_async`，避免死锁。
- 输入去重保序；不存在的 `task_id` 忽略（不产出、不报错）；空输入或全部不存在时直接结束。
- 调用时已终态的任务按输入顺序先产出；其余任务按完成顺序产出结果视图（第 7 节）；
  每个唯一 `task_id` 恰好产出一次；失败 / 取消同样产出视图，不抛异常。
- 共享截止时间：到期仍有未终态任务时抛 `WaitStreamTimeoutError`
  （`TaskSchedulerError` 子类，`code="WAIT_STREAM_TIMEOUT"`），携带 `completed`
  （已产出数量）、`timed_out`（仍未结束且存在的唯一 ID，输入顺序）与 `timeout`；
  已产出的视图不回滚，且不取消任何任务。
- 清理约定：关闭异步生成器（`await stream.aclose()`）或同步流（`stream.close()`，
  也支持 `with` 上下文）时移除全部完成监听器，不泄漏 future 引用；提前 `break` 时
  消费方应显式关闭流。同步与异步入口超时与结果语义一致。
- 实现与 7.1 / 7.5 一致：本地由完成通知唤醒，memory / sqlite 不整批轮询，Redis 保留
  0.05s 跨进程仓储回查兜底；等待回查内部使用 `TaskRepository.get_many` 批量读取
  （内部原语，非公开 API），不改变 `wait_all` / `wait_any` 契约。

### 7.7 预算护栏 `max_cost` / `max_tokens`（v1.13 C2）

- 任务级可选上限：`max_cost`（非负有限金额）与 `max_tokens`（非负整数，累计口径为
  `cost_tracking.tokens_in + cost_tracking.tokens_out`）；缺省 `null` 表示不限。
- 成本输入校验：上报字段 `estimated_cost` 必须为非负有限数值，`tokens_in` /
  `tokens_out` / `api_calls` 必须为非负整数（拒绝 `bool`、负数、NaN/Inf 与非整数），
  非法值抛 `InvalidTaskFieldError`（`field` 为对应字段）且不修改任务；成本金额按 4 位
  小数归一化。执行器内 `neotask.report_cost`、外部 `pool.report_cost[_async]`、
  worker 收尾落库与 `apply_cost` 均执行该校验，防止负数/非有限值抵消或绕过预算。
- 判定点唯一：`TaskLifecycleManager.apply_cost` 合并并持久化本次成本后、对非终态任务
  用**严格大于**判定——`estimated_cost > max_cost` 或 `tokens_in + tokens_out >
  max_tokens`；等于上限不触发。执行器内 `neotask.report_cost`、外部
  `pool.report_cost[_async]` 与 worker 收尾落库成本均经由此点。
- 越界后果：任务以 `FAILED` 终结，`error_info.code = "BUDGET_EXCEEDED"`、
  `retryable = false`、`failure_reason = "budget_exceeded"`；`error` 文本包含当前值与
  上限（如 `Budget exceeded: estimated_cost 0.3 > max_cost 0.25`）；已累计成本保留；
  不进入自动重试、不投递死信，不新增事件类型（沿用 `task.failed`，`reason =
  "budget_exceeded"`，`error_info` 为结构化错误）。
- 终态任务（`success` / `failed` / `cancelled`）收到成本上报时只追加成本并发布
  `task.cost_reported`，不改写状态与错误；预算越界终结后 handler 若继续返回，终态 CAS
  拒绝其完成写入，不重复计数或投递事件。
- 协作式边界：预算在成本上报或任务收尾时生效，不强制中断在途 handler / 模型调用；
  调用方可在调用间主动 `report_cost` 以尽早止损。
- 执行体内查询（可选）：`neotask.remaining_budget()` 返回只读快照（字段同 7.3 的
  `budget`，合并已落库累计与本次执行已通过 `report_cost` 登记但尚未落库的用量）；
  不在带预算任务的执行上下文中或无任何上限时返回 `None`；async / thread 执行器可见，
  process 执行器不透传 ContextVar，应改用 `pool.report_cost`；返回值为副本，修改不影响任务。
- 预算作用域（v1.14 P2）：任务可携带 `budget_scope_id` 与作用域上限
  `budget_scope_max_cost` / `budget_scope_max_tokens`（由链级参数、父任务锚点继承或
  `session_budgets` 配置自动填充，见第 2 节）。作用域汇总 = 所有 `budget_scope_id == scope_id`
  的任务加上 `task_id == scope_id` 的旧式锚点任务（全部状态、含终态任务）的累计
  `estimated_cost` 与 `tokens_in + tokens_out`；`session:` / `chain:` 为系统保留作用域前缀，
  不接受 `task_id == scope_id` 的锚点回退，自定义同名 `task_id` 不会计入。已清理终态成员的
  成本按作用域归档到后端持久台账（Memory 进程内、SQLite `budget_scope_retired` 表、Redis
  `budget_scope:retired:` 键），后续汇总继续计入，避免清理任务绕过预算；逻辑归档
  （`neotask storage backup/restore/migrate`）的 `budget_scope_retired` 字段会导出并恢复该台账。
  金额统一按 4 位小数归一化存储、汇总与比较（`round_cost`），避免 `0.1 + 0.2 > 0.3` 一类浮点误差误判。
  `apply_cost` 在任务级上限未触发时按作用域上限再做一次**严格大于**判定；超限时仅触发本次上报的任务以 `FAILED` +
  `error_info.code="BUDGET_EXCEEDED"` / `failure_reason="budget_exceeded"` /
  `retryable=false` 终结，错误文本为 `Budget scope <scope_id> exceeded: ...`（保留当前值与
  上限），已累计成本保留，不重试、不进死信；其它作用域任务不会自动失败，后续上报继续判定。
  预算是协作式、基于已持久化成本，并发上报时为尽力约束；`remaining_budget()` 仍返回任务级
  快照，`explain_task` 以可选 `budget_scope` 段暴露作用域配置。
- 兼容：结果视图（第 7 节）不新增预算键；SQLite 老库自动补列，Memory / Redis 无需迁移；
  未配置预算的任务行为与 v1.12 相同。

> v1.13 C4（已交付）：智能体实践文档与示例 37–39 仅固化推荐用法，不新增契约字段或错误码。
> 重试分类（`NON_RETRYABLE_ERROR`、可重试业务失败与 `report_failure(..., retryable=True)`）
> 见第 9 / 13 节；v1.13 C1–C4 均已生效并随 v1.13.0 发布（2026-12-20）。

---

## 8. 事件契约

### 8.1 信封

1.x 在进程内以 `TaskEvent` 对象传递；2.0 上报时按下列字段序列化为 JSON，字段名与对象属性一致：

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `event_type` | string | 事件名，见 8.2 |
| `task_id` | string | 关联任务 ID；仅沙箱级事件允许为空字符串 |
| `execution_id` | string \| null | 关联执行记录 ID（沙箱组件 1.0） |
| `sandbox_id` | string \| null | 关联沙箱 ID（沙箱组件 1.0） |
| `workspace_id` | string \| null | 关联 Workspace ID（沙箱组件 1.0） |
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
| `task.failed` | `{error, error_info, old_status, reason, cost}`；`reason` 为业务失败原因或 `null`，`cost` 为成本或 `null`，`error_info` 为结构化错误（v1.7）或 `null` |
| `task.cancelled` | `{old_status, error_info?}`；v1.11 起依赖传播取消附带 `error_info`（`PARENT_CANCELLED`），普通取消省略该键 |
| `task.waiting` | `{old_status, signal, timeout_at}`；`timeout_at` 为等待到期时刻（epoch 秒）或 `null`（v1.3）；提供等待元数据时附加可选 `waiting_reason` / `prompt` |
| `task.signal_received` | `{signal, payload}`；`payload` 为 `signal` 调用传入的任意 JSON 值（v1.3） |
| `task.signal_reverted` | `{old_status: "pending"}`；唤醒后重新入队失败、任务回退到 `waiting` 时发布（v1.3） |
| `task.retry` | 自动重试：`{error, retry_count, max_retries, old_status}`；手动重试：`{retry_count, manual: true, old_status}`；v1.14 checkpoint 回退恢复额外携带 `checkpoint_version` 与 `rollback_reason` |
| `task.progress` | `{progress, message, step, total_steps, timestamp}`；`step` / `total_steps` 为 v1.10 可选字段，未上报为 `null` |
| `task.status_changed` | `{old_status, new_status}` |
| `task.deleted` | `null` |
| `task.reclaimed` | 失败回收：`{reason, action: "failed"}`；重新入队：`{reason, retry_count, action: "requeued"}` |
| `task.checkpointed` | `{version}` |
| `task.cost_reported` | 本次上报的成本增量 `{tokens_in, tokens_out, api_calls, estimated_cost, currency?}` |
| `task.evaluation_reported` | 最新评估结果对象 `{score, labels, evaluator}`（v1.14，重复上报时负载为最新一次） |

事件名常量统一由 `neotask.EventType` 提供，禁止裸字符串拼接。

### 8.3 投递语义

- 1.x 事件总线是**进程内尽力而为**的发布订阅：单个消费协程按投递顺序处理，跨任务不保证全局顺序。
- 同一任务的人工介入事件顺序固定为 `task.waiting` → `task.signal_received` → `task.started` → `task.completed`（或 `task.failed` / `task.cancelled`）；唤醒后入队失败时紧随 `task.signal_received` 发布 `task.signal_reverted`，任务保持 `waiting`。
- 待处理队列默认不设上限；配置 `event_queue_max_size` 后按 `drop` 策略丢弃新事件并计数告警。因此 1.x 事件**不承诺不丢**。
- 启用 v1.6 持久化事件后，可靠投递语义见 8.5；EventBus 本身仍按本节语义尽力而为。
- 2.0 上报到控制面时由上报端与控制面共同保证可靠性，建议至少一次投递 + 控制面按
  `task_id` / `sandbox_id` / `execution_id` 与状态机幂等推进（见第 12 节）。

### 8.4 沙箱与执行事件（沙箱组件 1.0 规划）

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
  `deleted`，v1.14 起 `cost_reported` 也随成本字段写入同事务持久化（负载同 EventBus 增量，
  用于只读质量报表按 token 成本聚合）。`reclaimed`、`checkpointed` 与 `evaluation_reported`（v1.14）仅走 EventBus；
  `progress` 由 `persist_progress` 显式开启。2.0 起 `task.reclaimed` 纳入持久化生命周期
  集合（2.0 实现落地，只增不改；未启用 EventStore 的 1.x 行为不变，见 12.3）。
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
| Handler 抛 `NonRetryableError`（v1.13 C3） | 直接 `failed`，`error_info.code=NON_RETRYABLE_ERROR`、`retryable=false`，`failure_reason=null`；不重试、不进死信，`retry_count` 不变 |
| `neotask.report_failure(reason)` 后正常返回 | 直接 `failed`，`failure_reason=reason`，`error_info.code=BUSINESS_FAILURE`、`retryable=false`，不自动重试、不进死信 |
| `neotask.report_failure(reason, retryable=True)` 后正常返回（v1.13 C3） | 走既有自动重试链路（受 `max_retries` / 退避控制），`error_info.code=BUSINESS_FAILURE`、`retryable=true`，保留 `failure_reason=reason`；重试耗尽后转 `failed` 并进入死信；重试成功清除 `failure_reason` |
| `pool.report_failure(task_id, reason)` | 同上默认（非重试）行为，仅接受 `RUNNING` 任务；不提供 `retryable` 参数（执行体内登记才可重试） |
| 超时（`ttl`） | 按普通失败进入重试策略；重试耗尽后 `failed`。重派入队使用系统保留优先级带 |
| 人工等待（`wait_for_signal`） | `running` → `waiting`，释放 worker 槽位，不完成 future；等待期间不参与 `ttl` 与自动重试；可附带 `waiting_reason` / `prompt` 等待元数据 |
| `signal` 唤醒 | `waiting` → `pending` → 重新执行 Handler；先到先得，重复 signal 无效；重新入队使用系统保留优先级带 |
| 等待超时（`timeout` / `waiting_timeout`） | `waiting` → `failed`，`failure_reason="waiting_timeout"`，不自动重试 |
| 手动重试 | `failed` → `pending`，保留 checkpoint |
| checkpoint 回退（v1.14） | 终态任务（`failed` / `cancelled` / `success`）→ `pending`，注入指定版本并截断更高版本，回退原因写入 `task.data["__checkpoint_rollback__"]` |

- 自动重试、手动重试与信号唤醒都会把最近 checkpoint 注入 `task.data["__checkpoint__"]`；checkpoint 回退注入所选版本状态并截断更高版本。
- 等待唤醒是**可重入重放**：Handler 从最近 checkpoint 恢复后从头执行，`wait_for_signal` 命中已到达的信号时直接返回 payload 而不再次挂起。与自动重试同一约定——Handler 必须在挂起前保存 checkpoint，并保证重复执行不产生重复副作用。
- `resume_from_checkpoint=True` 只作用于新的提交（`submit` / `create_pending_task`），与 `max_retries` 相互独立：前者决定首次执行前是否注入历史状态，后者只决定异常后的重试次数。
- 单任务执行策略覆盖（v1.7）：`ttl` 原本就是逐任务字段，承担单任务结果保留期；v1.7 增加
  `max_retries` 与 `retry_delay` 的逐任务覆盖，未填写时继承全局配置。覆盖不改变等待、
  限流、checkpoint 与取消语义，也不消耗额外重试预算。自动重试延迟公式不变：
  `生效 retry_delay * retry_count`；`task.retry` 负载中的 `max_retries` 为生效值（覆盖或全局）。
  `TaskPool` / `TaskScheduler` / `TaskEngine` 使用同一套校验：`max_retries` ≥ 0，
  `retry_delay` ≥ 0，`ttl` > 0。
- 系统内部优先级（v1.9）：signal 唤醒、执行超时重派、启动恢复与死节点/孤儿回收在
  **入队时**使用仅系统可用的保留优先级带（高于全部用户优先级），只影响出队先后；
  `task.priority` 保持用户声明值，统计、查询、事件负载与重试策略不变。普通异常重试、
  手动重试、锁丢失重试与停机回灌不得升级为系统带。公开提交入口只接受 `0..3`，其他值
  抛 `InvalidPriorityError`（错误码 `INVALID_PRIORITY`）；不提供用户开关。
- 结构化错误（v1.7）：终态失败任务在保留 `error`（人类可读文本）与 `failure_reason` 的
  同时增加 `error_info`；重试中的中间异常不写入 `error_info`，仍以日志与 `task.retry`
  事件呈现。重试入队时清空 `error_info`，下次失败重新生成。

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `code` | string | 稳定错误码，见第 13 节 |
| `exception_type` | string | 异常类名；业务失败为 `""` |
| `retryable` | bool | 该错误类别是否属于自动重试范围（即使本次已耗尽次数） |
| `traceback` | string \| null | 截断堆栈；上限 `TaskPoolConfig.error_traceback_max_bytes`（默认 `4096`，`0` 关闭），超限追加 `...[truncated]` |

- 旧消费者继续只读 `error` / `failure_reason`，`error_info` 为增量扩展；本地日志仍保留
  完整堆栈。
- 沙箱任务进入 `waiting` 时 Execution 置 `SUSPENDED` 并释放租约；signal 唤醒后恢复同一
  `execution_id`。自动/手动重试仍新建 Execution。

---

## 10. Checkpoint 数据面

- 版本号从 `1` 开始递增，每保存一次 `checkpoint_version + 1`；任务 JSON 中的 `checkpoint_version` 为 `0` 表示没有 checkpoint。
- 单任务保留最近 `checkpoint_keep_versions` 个版本（默认 `5`），更早版本自动淘汰。
- 恢复时，最新状态被注入 `task.data["__checkpoint__"]`。**`__checkpoint__` 是保留键**，业务 `data` 不得占用同名键。
- `task.checkpointed` 事件在每次写入后发布，`data.version` 为新版本号。
- 执行器内 async 用 `neotask.save_checkpoint(state)`；线程执行器用 `*_sync` 变体；进程执行器与执行器外场景用 `pool.save_checkpoint(task_id, state)`。
- 读取与列出（v1.14）：`pool.load_checkpoint(task_id, version=None)` / `_async`、`neotask.load_checkpoint(version=None)`（执行器内）、`neotask.load_checkpoint_sync(timeout=..., version=...)`；`version=None` 读取最新版，版本不存在、无效或 checkpoint 未启用时返回 `None`。`pool.list_checkpoints(task_id)` / `_async` 按版本号升序返回 `[{version, created_at}]`（`created_at` 为 ISO 8601 字符串），无历史或未启用时返回 `[]`。
- 回退恢复（v1.14）：`pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` / `_async`（`TaskScheduler` 同名委托）仅接受终态任务，目标版本 `None` 表示最新版；目标无效、版本不存在、非终态或 checkpoint 未启用时返回 `False` 且不修改任务。成功时把目标状态注入 `task.data["__checkpoint__"]`，删除所有版本号大于目标的历史 checkpoint 使目标成为最新版，`task.checkpoint_version` 置为目标版本；`reason`（字符串，≤1024 字符，`None` 视为空串，非法值抛 `InvalidTaskFieldError`）与目标版本写入保留键 `task.data["__checkpoint_rollback__"] = {version, reason}`。任务按手动重试语义重置为 `pending` 并重新入队（支持 `delay`），`task.retry` 事件额外携带 `checkpoint_version` 与 `rollback_reason`；后续保存从目标版本 +1 继续分配。
- **`__checkpoint_rollback__` 是保留键**，业务 `data` 不得占用同名键；回退恢复后的自动/手动重试继续从截断后的最新版（即回退头）恢复。

### 10.1 信号数据面（v1.3）

- `__signal__` 是保留键：`pool.signal()` 把唤醒 payload 写入 `task.data["__signal__"]`，结构为 `{signal, sequence, payload, arrived, consumed, timeout_at}`；`wait_for_signal` 消费后清除 `payload` 并复位 `arrived`，同时把已消费记录 `{signal, payload}` 追加到 `history`。同一任务连续多次等待同一等待键时，按等待调用序号重放历史 payload 并在重新挂起时保留 `history`，不会丢失前序结果或误把旧 payload 当作新信号。业务 `data` 不得占用同名键。
- 等待元数据（增量可选）：`wait_for_signal(..., waiting_reason=..., prompt=...)` / `wait_for_signal_sync`（同步版本关键字参数）在进入等待时把归一化后的非空 `waiting_reason`（≤128 字符）与 `prompt`（≤1024 字符）写入 `task.data["__signal__"]`，并随 `task.waiting` 事件负载透传；空白字符串归一为省略该键，类型非法或超长抛 `ValueError` 且不挂起。不新增审批状态机，deadline 仍由 `timeout` / `waiting_timeout` 控制。
- `__inject_parent_result__` / `__parent_result__` 是 v1.11 链式依赖保留键：`submit_chain(inject_parent_result=True)` 在子任务 `data` 写入开关；父成功后释放时删除开关并写入 `__parent_result__`（父结果，可为 `null`）。父结果不可 JSON 序列化时子任务以 `PARENT_RESULT_INVALID` 失败。业务 `data` 不得占用同名键。
- 每次进入等待把该等待键的序号加一（`sequence`，随任务数据持久化），用于观测与排查；消费后 `arrived=False`、`consumed=True`，同一等待键再次挂起时不会误命中已消费的旧 payload。
- 进入等待前确保存在可恢复的 checkpoint：尚无任何历史版本时以空状态占位保存一次（Handler 已保存则不新增版本）；唤醒后按第 9 节的可重入重放约定恢复。
- 信号 payload 必须是 JSON 可序列化的值；跨进程/跨节点传递仍以任务存储与契约数据为准，不依赖 Blackboard（即使启用了 Redis / SQLite 后端）。

---

## 11. 成本

- 上报字段：`tokens_in`、`tokens_out`、`api_calls`、`estimated_cost`、`currency`；多次上报按字段累加。金额字段为非负有限数值且按 4 位小数归一化；计数为非负整数；非法值抛 `InvalidTaskFieldError` 且不落库。
- 每次上报发布 `task.cost_reported`，负载为本次增量。
- `task.completed` 的负载在「上报过成本」时包装为 `{"result": ..., "cost": ...}`，否则保持「负载即结果」的原契约。
- `pool.get_cost_summary(task_ids=None, *, session_id=None)` 返回（v1.14 起支持按 `session_id` 过滤，传入时仅统计该会话任务；与 `task_ids` 同时给出取交集）：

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

### 11.1 评估（Evals，v1.14）

- `pool.report_evaluation[_async](task_id, score, labels=None, evaluator="") -> bool`
  （`TaskScheduler` 同名转发）：`score` 为有限数字（拒绝 `bool` / `NaN` / `Inf`）；
  `labels` 为字符串序列（≤16 个、单个 ≤64 字符，去首尾空白、按首次出现顺序去重）；
  `evaluator` 为评估器标识（≤128 字符，去首尾空白，可缺省为空串）。非法值抛
  `InvalidTaskFieldError`（`field="evaluation"`，错误码 `INVALID_TASK_FIELD`）；任务不存在
  返回 `false`。
- 多次上报以**最新一次覆盖**；终态任务同样接受上报。每次成功上报把评估结果写入任务字段
  `evaluation` 并发布 `task.evaluation_reported`，负载为最新评估对象。评估结果不参与调度、
  重试、预算判定或失败分类，分数范围由调用方自行解释。
- `TaskPool` / `TaskScheduler` 的 `get_evaluation_summary(task_ids=None, *, session_id=None)`
  （含 `_async`）返回：

```json
{
  "task_count": 10,
  "evaluated_count": 4,
  "average_score": 0.75,
  "min_score": 0.5,
  "max_score": 1.0,
  "label_counts": {"pass": 3, "review": 1},
  "evaluator_counts": {"llm-judge": 4}
}
```

`task_count` 为参与统计的任务数，`evaluated_count` 为其中已上报评估的任务数；无评估任务时
`average_score` / `min_score` / `max_score` 为 `null`。`label_counts` 统计每个标签出现的
任务数，`evaluator_counts` 仅统计非空 `evaluator`；计数对象按统计值聚合，不包含未评估任务。
`session_id` 过滤与 `task_ids` 交集语义同 `get_cost_summary`。结果视图（第 7 节）与任务 JSON
（第 6 节）的 `evaluation` 为已解析对象；旧任务按 `null` 读取。

任务级预算（v1.13 C2，行为见第 7.7 节）：

- `Task.max_cost` / `Task.max_tokens` 在提交时校验并持久化于任务 JSON；累计成本
  `estimated_cost` 或 `tokens_in + tokens_out` 严格超过上限时以 `BUDGET_EXCEEDED`
  终结并保留已累计成本。
- 执行体内可用 `neotask.remaining_budget()` 查询只读预算快照（async / thread）；
  process 执行器通过 `pool.report_cost(task_id, ...)` 上报成本，同样触发预算判定。

### 11.2 只读 Analytics / 本地质量报表（v1.14）

- 入口：`neotask analytics [--storage sqlite|redis] [--sqlite-path PATH | --redis-url URL]
  [--min-samples N] [--after N] [--json]`，以及
  `neotask.contrib.analytics.build_quality_report(repository, *, min_samples=20,
  after_sequence=None, batch_size=500)`；仅消费持久化事件，不写事件、不提交消费者位点、
  不启动任务池、不改变调度（无第三方依赖，无需额外 extras）。
- 消费的事件类型：`task.created`（提取 `task_type` / `session_id` / `task_group` 维度）、
  `task.completed` / `task.failed` / `task.cancelled`（最新终态决定任务状态）、`task.retry`、
  `task.cost_reported`。同一任务出现多次终态事件时以最后一次为准。
- 成本口径：任务存在 `task.cost_reported` 事件时累加其增量（覆盖重试与终态后补报）；否则回退到
  最新终态事件携带的成本（`task.completed` 的 `{result, cost}` 信封或 `task.failed` 的 `cost`）。
- 窗口：`after_sequence=None` 自动从当前最旧保留事件前一位扫描，事件已清理时
  `window.partial=true`；显式传入早于清理水位的游标抛 `EventCursorExpiredError`。
  `window` 字段为 `{after_sequence, oldest_sequence, latest_sequence, events_scanned, partial}`。
- 报表结构（`schema_version: 1`）：`{schema_version, min_samples, window, overall,
  by_task_type, by_session, by_group}`；每个指标对象字段：
  `task_count`、`completed_count`、`failed_count`、`cancelled_count`、`terminal_count`、
  `sample_size`、`tasks_with_retry`、`retry_count`、`success_rate`、`retry_rate`、
  `cold_start`、`tokens_in`、`tokens_out`、`total_tokens`、`api_calls`、`estimated_cost`、
  `currency`。
- 口径：`sample_size = terminal_count`（`completed + failed + cancelled`）；
  `success_rate = completed / (completed + failed)`（分母为 0 时为 `null`）；
  `retry_rate = tasks_with_retry / terminal_count`（分母为 0 时为 `null`）；
  混用币种时 `currency="MIXED"`。终态样本量小于 `min_samples`（默认 `20`，必须 ≥1）的
  分组标记 `cold_start=true` 且 `success_rate` / `retry_rate` 为 `null`，其余计数与成本照常输出。

---

## 12. 2.0 执行面接入（NeoFlow）

> **状态**：冻结（2026-12-21）。本节的信封字段、投递语义、幂等键与错误码作为 v2.0 实现基线；
> 新增字段可选、只增不改，破坏性变更按 12.1 提升 `schema_version`。冻结范围不含内部模块结构、
> 配置项命名与存储 schema。1.x 不实现本节；1.x 的公开结构与本地行为不受影响。

投递状态机、失败分类、默认配置与实施拆分见
[neotask-v2.0-delivery-semantics-design.md](./neotask-v2.0-delivery-semantics-design.md)
（D1–D11 已于 2026-12-21 收口，见 [neotask-v2.0-plan.md](./neotask-v2.0-plan.md) 第 8 节）。

2.0 只增加执行面对接。跨边界通信拆成三个**单向端口**，每个端口独立定义传输、可靠性与
安全边界；允许不同端口使用不同通信方式（例如任务入站用 MQ、事件上报用 HTTPS）。

| 方向 | 端口 | 传输候选 | 可靠性 |
| :--- | :--- | :--- | :--- |
| NeoFlow → NeoTask | `TaskSource` / `TaskConsumer`（含控制消息） | MQ、Redis Stream、gRPC pull | 至少一次；事务性收件 + ack |
| NeoTask → NeoFlow | `EventSink` / `EventReporter` | HTTPS webhook、gRPC、MQ | 至少一次；控制面幂等 |
| NeoTask → NeoFlow | `InstanceRegistry` | HTTPS、gRPC、Redis/MQ | 周期心跳；快照带 TTL |

Handler 执行、本地重试、Checkpoint 与正在执行的取消/暂停语义仍复用 1.x，不属于跨边界端口。

### 12.1 通用原则

1. 契约只约束消息信封、状态语义、幂等键与每个端口的最小保证，不约束具体传输。
2. 各端口彼此独立：出站积压不阻塞本地执行，入站暂停不取消在途任务，注册失败不改变任务状态，
   执行协调主动端口（12.8）故障不影响本地执行。
3. 入站与出站端口至少一次投递；注册端口按周期快照 + TTL，不承诺每条心跳必达。
   不承诺跨系统 exactly-once 副作用，重复由接收方按稳定键幂等。
4. 跨端口只通过稳定标识关联：`task_id` / `event_id` / `execution_id` / `sandbox_id` /
   `message_id` / `instance_id`。
5. 消息带 `schema_version`；新增字段可选，接收方忽略未知字段；破坏性变更提升版本并至少
   兼容一个 minor。
6. 任何端口都不得传输容器 ID、runtime 参数、Socket、挂载路径或宿主凭证。

### 12.2 方向一：任务入站 `TaskSource` / `TaskConsumer`

- 方向：NeoFlow → NeoTask；支持消息投递或拉取，至少一次。
- 任务消息体沿用第 6 节任务 JSON；`data` 仍为 JSON 字符串。首个适配器为 Redis Stream
  （消费组 + PEL + XACK），端口接口保持传输无关，不绑定 MQ SDK。
- 入站信封（冻结）：

| 字段 | 类型 | 必填 | 说明 |
| :--- | :--- | :--- | :--- |
| `message_id` | string | 是 | 单条消息唯一；控制消息幂等键 |
| `message_type` | string | 是 | `task.submit` / `control.cancel` / `control.pause` / `control.resume` |
| `schema_version` | int | 是 | 当前为 `1`；破坏性变更提升 |
| `sent_at` | float | 是 | 发送时刻 epoch 秒 |
| `trace_id` | string \| null | 否 | 链路标识，原样透传 |
| `partition_key` | string \| null | 否 | 建议使用 `task_id`，用于同任务保序 |
| `idempotency_key` | string \| null | 否 | 可选幂等键（1–255 字符），语义同第 4.1 节；同键不同参数按 `IDEMPOTENCY_CONFLICT` 处理（2026-12-21 C1 增量） |
| `task` | object | `task.submit` 必填 | 第 6 节任务 JSON |
| `control` | object | `control.*` 必填 | 控制指令负载，见下方控制消息 |

```json
{
  "message_id": "msg_...",
  "message_type": "task.submit",
  "schema_version": 1,
  "sent_at": 1790000000.0,
  "trace_id": null,
  "partition_key": "TSK2601011200000000abcdef",
  "idempotency_key": null,
  "task": {}
}
```

- 投递语义（D1）：至少一次的事务性收件。消费者先把任务持久化接收（创建任务 + 入队，启用
  持久化事件时含 `created` 事件）到本地存储，提交成功后再 ack；消息只负责交付，不在执行期
  保持未 ack。ACK 不等于完成，完成由终态事件与控制面状态机体现。
- 入站要求 SQLite 或 Redis 持久后端；Memory 只保证进程内，不用于 2.0 入站可靠语义。
- 入站 claim 只覆盖接收事务，不覆盖执行期；长任务不需要续租消息。执行、重试、等待与恢复
  由本地队列负责。
- 跨节点执行互斥依赖共享任务锁 + fence（共享 Redis），或由控制面保证同一任务不会同时分配
  给两个节点；终态写入必须带 fence 校验，旧执行者不得提交结果。
- 崩溃语义：提交前崩溃 → 消息重投；提交后、ack 前崩溃 → 重投后查重并 ack，不重复创建；
  执行中崩溃 → 本地存储恢复，不依赖消息重投。

```text
receive → validate → persist(task + enqueue [+ created]) → ack
                          └─ local WorkerPool: execute / retry / wait / recover
```

- 重复消息按 `task_id`（及信封可选顶层字段 `idempotency_key`）收敛：已存在则 ack，不重复创建；同键
  不同参数按 `IDEMPOTENCY_CONFLICT` 处理（ack，不重试，记录审计/指标）。执行期仍由状态
  CAS + fence 拒绝旧执行者的终态写入。
- 控制面重派代次（D11）：任务可在 `data.__helpenx__` 携带 `assignment_id`（string，
  1–255 字符）与 `assignment_generation`（int，≥ 1，单调递增），两者必须成对出现。
  NeoTask 在 2.0 出站事件信封与结果视图中原样回传这两个可选字段，控制面据此拒绝旧代次
  结果与事件；本地仍以 `task_id` 为唯一键，不因代次创建第二条任务。缺省表示无代次约束。
- Handler 业务失败不是消息 nack：本地按第 9 节重试或转 `failed`；入站阶段已 ack。
- 顺序：不承诺跨任务全局顺序；同一 `task_id` 只允许一条本地任务记录，执行互斥由任务锁保证。
- 入站拒绝/死信分类（稳定错误码，只用于入站死信原因与指标，不写入任务 `error_info`）：

| 错误码 | 触发场景 | 处理 |
| :--- | :--- | :--- |
| `SCHEMA_INVALID` | 信封/任务 JSON 非法、缺少必填字段、重派代次字段非法 | 入站死信，ack，不执行 |
| `UNSUPPORTED_VERSION` | `schema_version` 不支持 | 入站死信，ack，不执行 |
| `CAPACITY_REJECTED` | 本地队列/存储容量拒绝 | 不 ack，退避重试；超限入站死信 |
| `INBOUND_RETRY_EXHAUSTED` | 存储暂时不可用等可重试失败超过上限 | 入站死信，告警 |
| `CONTROL_UNKNOWN_TASK` | 单任务控制消息有界重试后目标任务仍不存在 | 控制死信，告警 |
| `CONTROL_UNSUPPORTED` | 不支持的控制消息或超出 2.0 作用域的参数 | ack 后告警，不重投，不进死信 |
| `IDEMPOTENCY_CONFLICT` | 同幂等键、不同提交参数 | ack，记录审计，不重试 |

控制消息使用同一入站端口，`message_type` 为 `control.cancel` / `control.pause` /
`control.resume`，负载为 `control` 对象（`cancel` 必带 `task_id`；`pause` / `resume`
携带 `task_id` 时作用于单任务，省略时为实例级）：

- 按 `message_id` 幂等；对终态任务重复投递返回成功并对齐当前状态，不产生二次副作用。
- `cancel` 接受 `pending` / `running` / `waiting` / `paused`，语义与 `pool.cancel()` 一致。
- 任务级 `pause`：将任务持久化为 `paused`，确保存在可恢复 checkpoint，中断当前执行并释放 worker /
  锁；`paused` 为非终态，不可被恢复扫描或超时扫描按失败处理，仍保持活动授权与租约续期。
- 任务级 `resume`：只对 `paused` 生效；注入最近 checkpoint 后恢复为 `pending`，以内部高优先级
  重新入队。恢复执行可沿用当前仍有效的 Assignment / Lease / FencingToken；若原授权已失效，
  由控制面重新派发新 Assignment。
- 实例级 `pause` / `resume`：省略 `task_id` 时仅作用于接收端实例的本地拉取与准入，不取消在途任务，
  不需要任务存在。
- 针对单任务的控制消息（如 `cancel` / `pause` / `resume`）先于任务到达：按 `task_id` 有界退避重试
  （默认最多 5 次、窗口 60 秒，指数退避），超过上限进入控制死信并告警（`CONTROL_UNKNOWN_TASK`），
  不预写 tombstone。

### 12.3 方向二：事件与状态上报 `EventSink` / `EventReporter`

- 方向：NeoTask → NeoFlow；首个适配器为 HTTPS webhook（TLS 证书与主机名校验、防 SSRF）。
- 负载沿用第 8 节事件信封；2.0 上报时信封额外必带 `event_id` 与 `sequence`（来自 EventStore；
  未启用 EventStore 时不承诺 `event_id` 稳定性与可靠上报），并可选携带 `assignment_id` /
  `assignment_generation`（见 12.2）。可携带沙箱事件（见 12.7）。
- 必投事件：`task.created` / `started` / `completed` / `failed` / `cancelled` / `retry` /
  `status_changed` / `waiting` / `paused` / `resumed` / `signal_received` / `signal_reverted` /
  `deleted` / `reclaimed`；`reclaimed` 在 2.0 起纳入 EventStore 持久化生命周期集合（只增不改）。
  `progress` 可节流/采样；终态、重试、等待、暂停/恢复与控制相关事件不得丢弃。
- 沙箱事件（D5）：不进入核心 EventStore；由 `neotask-sandbox` 维护独立持久化事件流，经
  `EventSource` 端口并入 `EventReporter`，接收方按 `sandbox_id` / `execution_id` +
  `lease_generation` 幂等。
- 投递语义：至少一次。上报端维护独立的 **Publisher / Delivery State**，按目标记录
  `pending` / `inflight` / `acked` / `dead`；不得复用 v1.6 `EventStore` 的本地消费者位点。
- 可靠性前提：出站以本地持久化事件为源；未启用 `EventStoreConfig` 时只能尽力而为，
  不得声称 2.0 出站可靠。
- 发送源：本地事件与任务状态在同一事务提交后，由 outbox 转发器读取并发布；本地提交
  成功前不得发布：

```text
terminal commit → outbox → publish → target ack → mark acked
                            └─ retry / dead-letter
```

- 幂等与顺序：接收方按 `event_id` 去重；同时按 `task_id` + 状态机推进，重复或乱序事件
  不得回退状态。同一任务携带单调 `sequence`；只保证单任务内有序，跨任务不保证；传输无法
  保序时接收方按 `sequence` 丢弃过期事件。
- 批量与默认值（D10，可按目标配置）：`batch_max_events = 50`、`batch_max_bytes = 1 MiB`、
  `flush_interval = 1.0s`（达到任一批量或间隔即发送，终态事件可立即刷新）；2.0.0 默认不
  启用压缩，保留 `Content-Encoding: gzip` 协商能力；重试默认 `base_delay = 1.0s`、
  指数 ×2、`max_delay = 60s`、`max_attempts = 10`、±20% 抖动，耗尽或永久错误进入
  `DEAD`（可查询、可重放，终态事件不得因队列满被静默丢弃）。
- 多进程转发（D7）：按 `target_id` 分片，每片同一时刻一个租约持有者；转发租约复用 1.7.1
  锁原语（默认 `lease_ttl = 30s`，`INFLIGHT` 租约过期回 `PENDING`），目标侧仍按 `event_id`
  幂等作为最终防线。SQLite 单写入者单转发器；Memory 仅用于测试。
- 目标错误分类（写入 Delivery State 的 `last_error.code`，不写入任务 `error_info`）：

| 错误码 | 触发场景 | 处理 |
| :--- | :--- | :--- |
| `TARGET_NETWORK_ERROR` | 连接失败、DNS、连接重置 | 可重试 |
| `TARGET_TIMEOUT` | 连接/请求超时、HTTP 408 | 可重试 |
| `TARGET_RATE_LIMITED` | HTTP 429 | 可重试 |
| `TARGET_SERVER_ERROR` | HTTP 5xx | 可重试 |
| `TARGET_AUTH_ERROR` | HTTP 401 / 403 | 不可重试，直接 `DEAD` 并告警 |
| `TARGET_CLIENT_ERROR` | 其他 HTTP 4xx（含 schema 拒绝） | 不可重试，直接 `DEAD` 并告警 |
| `TARGET_REDIRECT_REJECTED` | 非预期 3xx（不自动跟随重定向） | 不可重试，直接 `DEAD` 并告警 |
| `TARGET_TLS_ERROR` | 证书/主机名校验失败 | 不可重试，直接 `DEAD` 并告警 |
| `DELIVERY_MAX_ATTEMPTS` | 可重试错误达到 `max_attempts` | 进入 `DEAD`，保留可重放 |

- 安全：HTTPS 出站必须校验证书与主机名，并受宿主出口策略约束，防止 SSRF；凭证按目标
  最小化，不进入事件负载。

### 12.4 方向三：实例注册、心跳与能力/资源上报 `InstanceRegistry`

- 方向：NeoTask → NeoFlow，周期上报。
- 注册动作即 Shared Contracts 中的 `runtime-registration`；本端口只定义传输方式，
  不改变其字段语义。
- 注册载荷（冻结）：

```json
{
  "instance_id": "node-...",
  "schema_version": 1,
  "version": "2.0.0",
  "started_at": 1790000000.0,
  "heartbeat_at": 1790000010.0,
  "status": "active",
  "capabilities": {
    "executors": ["async", "thread", "process"],
    "task_capabilities": ["video_generation"],
    "sandbox_support": {
      "backends": ["oci"],
      "runtime_classes": ["runc"],
      "isolation": ["CONTAINER"]
    }
  },
  "resources": {
    "sampled_at": 1790000010.0,
    "ttl_seconds": 30,
    "cpu": {"capacity": 8, "available": 6},
    "memory": {"total_mb": 16384, "free_mb": 8192},
    "gpu": [
      {"index": 0, "memory_total_mb": 24576, "memory_free_mb": 18342, "available": true}
    ]
  },
  "labels": {}
}
```

- `capabilities` 是**静态能力声明**：执行器类型、沙箱 backend / runtime class / 隔离等级、
  任务能力（如 `video_generation`）、模型或工具能力。缺省表示未声明，接收方不得推断。
- `resources` 是**动态资源快照**：CPU/内存/GPU/磁盘、队列深度与在途数。必须带单位、
  采样时间与有效期；过期快照不得用于放置决策，也不得视为资源预留。
- `status` 取值沿用 1.x `NodeStatus`：`active` / `draining` / `stopped` / `failed`。
- 实际消耗属于 **Usage**，随执行结果或事件上报，不混入注册快照。
- 上报职责：NeoTask 只报告能力与资源；任务分配到哪个节点由 NeoFlow 决定。
- `sandbox_support` 在本端口上报，字段见 12.7；未声明或不支持的维度按 fail-closed 处理。
- 心跳过期即视为实例离线；重连后重新注册全量快照。注册失败不停止本地执行，按退避重试。
- 默认节奏：心跳间隔 10 秒、资源快照 `ttl_seconds = 30`；能力变化时立即重新注册全量快照。
- 注册错误分类（写入本地指标/告警与上次错误，不写入任务 `error_info`）：

| 错误码 | 触发场景 | 处理 |
| :--- | :--- | :--- |
| `REGISTRATION_PAYLOAD_INVALID` | 本地能力/资源快照不符合 schema | 不发送，告警；不影响本地执行 |
| `REGISTRATION_REJECTED` | 控制面 4xx 拒绝 | 停止本轮重试并告警；配置/能力变更或下次全量注册时重试 |
| `REGISTRATION_UNAVAILABLE` | 网络、超时或 5xx | 退避重试；不影响本地执行 |

### 12.5 混合传输与关联规则

- 三个单向端口（加执行协调主动端口）可使用不同传输；契约不要求同一中间件。
- 端到端状态以 `task_id` + 状态机为准，不以消息到达顺序为准；同一任务的事件必须可排序
  （`sequence` / `event_id`）。
- 部署边界（D8）：多节点共享执行要求共享 Redis（共享队列、任务锁 + fence 与心跳）；
  SQLite 明确仅支持单节点（同一存储只对应一个执行节点，重派依赖 `assignment_generation`）；
  Memory 仅用于测试与单进程。
- 入站与控制消息共用端口时，控制消息优先处理，但不得绕过状态机校验。
- 任一端口不可用时的降级必须明确：入站不可用 → 不接收新任务，在途任务继续；出站不可用 →
  本地继续执行，事件进入持久待投递；注册不可用 → 本地继续执行，NeoFlow 按心跳过期处理。
- 每个端口独立暴露指标：入站 lag / claim 数 / ack 延迟，出站 pending / 重试 / 死信，
  注册心跳年龄与能力/资源快照陈旧度。

### 12.6 2.0 不做

- DAG 拆解、状态推进、任务下发与放置策略；这些归 NeoFlow。
- 内置特定 MQ 厂商 SDK；只提供端口与适配方式。
- 跨系统事务或 exactly-once 副作用承诺。
- 未在 12.2 定义的控制指令；远程控制仍受鉴权与传输安全约束。

安装方式上，2.0 的能力作为可选依赖提供，未安装 2.0 的 1.x 用户使用 Memory / SQLite / Redis
本地能力不受任何影响。

### 12.7 沙箱资源与信任字段（沙箱组件 1.0 规划）

沙箱组件以可选伴随包 `neotask-sandbox` 提供。1.0 起 `data.__helpenx__` 可携带以下可选字段，与 Shared Contracts 的 Task / Sandbox 结构一致：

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
| `execution_id` | 结果与 `execution.*` 事件 | 每个 Execution 唯一；等待恢复沿用同一 ID；1.0 只读 |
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
- `sandbox_spec` 只描述命令模型；1.0 不定义"把宿主 Handler 连同依赖送入沙箱"的线协议。
- 容器 ID、runtime 参数、Adapter 句柄、Socket 与挂载路径等实现细节不进入结果、事件或证明。
- 未启用沙箱的 1.x 实例收到带策略任务时必须拒绝，不得忽略字段后执行。
- 沙箱/执行事件采用方案 A（D5）：由伴随组件维护独立持久化事件流并经 `EventSource` 并入
  `EventReporter`，核心 EventStore 保持 task-only（见 12.3）。
- 2.0 实例在实例注册端口（12.4 节）上报 `sandbox_support`（backend、runtime class、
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

### 12.8 执行协调主动端口 `ExecutionChannel`（NeoTask → NeoFlow）

- 方向：NeoTask → NeoFlow 主动上报，并消费控制面定向响应；至少一次、接收方按稳定业务键幂等。
- **Lease 续期**：在租约到期前（默认有效期 2/3 处）发送 `execution.lease.renewal` 到
  `in:execution.lease.renewal`；响应主题 `out:execution.lease.renew.<worker_instance_id>`，
  消息类型 `execution.lease.renew`（载荷为续期后的 lease 或错误对象）。重试保持同一
  `renewal_id`，每轮使用新信封 `message_id`（接收方 Inbox 按 `message_id` 去重）。
- **Checkpoint 上报**：为每个新 checkpoint 版本发送 `execution.checkpoint.persisted` 到
  `in:execution.checkpoint`，信封 `message_id` 即 `report_id`；确认主题
  `out:execution.checkpoint.acknowledgement.<worker_instance_id>`，消息类型
  `execution.checkpoint.acknowledged`。未确认前以新 `message_id` 重试，确认后推进已上报版本；
  被拒绝时记录告警并推进版本，避免无限循环。
- **Inventory 上报**：启动后立即并周期发送 `execution.inventory.reported` 到
  `in:runtime.inventory`；至少包含 `PENDING` / `RUNNING` / `WAITING` / `PAUSED` 与窗口内终态任务，
  映射规范状态 `RUNNING` / `WAITING` / `PAUSED` / `SUCCEEDED` / `FAILED` / `CANCELLED`，
  携带活动 assignment 与最近 checkpoint 标识。
- 端口异常只记录告警与统计，不影响本地任务执行；本地无活动 assignment 的任务不上报 Lease/Checkpoint。

---

## 13. v1.7 错误码

任务级错误码写入 `Task.error_info.code`（仅终态失败任务）；API 级错误码以异常类型抛出。

| 错误码 | 触发场景 | 位置 |
| :--- | :--- | :--- |
| `TASK_TIMEOUT` | 执行超过 `ttl` | `error_info` |
| `WAITING_TIMEOUT` | 等待信号超时 | `error_info`；`failure_reason` 仍为 `waiting_timeout` |
| `HANDLER_ERROR` | Handler 抛异常，重试耗尽 | `error_info` |
| `BUSINESS_FAILURE` | `report_failure` 判定的业务失败（默认 `retryable=false`；`retryable=true` 时进入重试链路） | `error_info` |
| `NON_RETRYABLE_ERROR` | Handler 抛 `NonRetryableError`（v1.13 C3） | `error_info`（`retryable=false`，不重试、不进死信） |
| `BUDGET_EXCEEDED` | 任务成本或 Token 超过任务级上限（v1.13 C2）或预算作用域汇总上限（v1.14 P2） | `error_info`；`failure_reason` 为 `budget_exceeded` |
| `EXECUTOR_ERROR` | 执行器异常终止（线程/进程崩溃） | `error_info` |
| `PARENT_FAILED` | 依赖父任务失败（v1.11） | `error_info` |
| `PARENT_CANCELLED` | 依赖父任务取消（v1.11） | `error_info` |
| `PARENT_MISSING` | 依赖父任务记录缺失（v1.11） | `error_info` |
| `PARENT_RESULT_INVALID` | 链式结果注入不可序列化（v1.11） | `error_info` |
| `PARENT_NOT_FOUND` | 提交时父任务不存在（v1.11） | `ParentTaskNotFoundError` |
| `PARENT_NOT_SUCCESS` | 提交时父任务已失败/取消（v1.11） | `ParentTaskNotSuccessError` |
| `IDEMPOTENCY_CONFLICT` | 同幂等键、不同提交参数 | `IdempotencyConflictError` |
| `IDEMPOTENCY_KEY_INVALID` | 幂等键为空或超过 255 字符 | `InvalidTaskFieldError` |
| `INVALID_TASK_FIELD` | `task_type` / `batch_id` / `session_id` / `agent_id` / `agent_version` / `evaluation` / `tags` / `metadata` / `max_cost` / `max_tokens` 非法或超限 | `InvalidTaskFieldError` |
| `INVALID_PRIORITY` | 公开入口收到 `0..3` 以外的优先级（含系统保留带） | `InvalidPriorityError`（v1.9） |
| `QUERY_FIELD_UNSUPPORTED` | 查询未登记索引的 metadata 键 | `UnsupportedQueryError` |
| `WAIT_ALL_TIMEOUT` | `wait_all` 超过共享截止时间 | `WaitAllTimeoutError` |
| `WAIT_ANY_TIMEOUT` | `wait_any` 超过共享截止时间仍无终态任务（v1.12） | `WaitAnyTimeoutError` |
| `WAIT_STREAM_TIMEOUT` | `iter_results_async` / `as_completed` 超过共享截止时间仍有未终态任务（v1.13） | `WaitStreamTimeoutError` |

- `retryable` 与错误码解耦：`HANDLER_ERROR` / `EXECUTOR_ERROR` 为 `true`，
  `TASK_TIMEOUT` / `WAITING_TIMEOUT` / `BUDGET_EXCEEDED` / `NON_RETRYABLE_ERROR` 为 `false`；
  `BUSINESS_FAILURE` 默认 `false`，`report_failure(..., retryable=True)` 时为 `true`。
- 错误码是稳定枚举，新增只追加；`error` / `failure_reason` 文本可本地化，错误码不可。
- `WAIT_STREAM_TIMEOUT`、`BUDGET_EXCEEDED` 与 `NON_RETRYABLE_ERROR` 已随 v1.13 C1/C2/C3 生效；
  v1.13 C4 仅补充智能体实践文档与示例 37–39（不改核心、不新增任务错误码）。

## 14. 实现检查清单

接入方（NeoFlow 或第三方）实现时逐项确认：

- [ ] 只通过任务 JSON、`get_result()` 与事件消费数据，不直接读写 NeoTask 的存储表或 Redis 键。
- [ ] 按 `task_id` 幂等推进状态，重复事件不产生二次副作用。
- [ ] 启用持久化事件时按 `event_id` 幂等消费，以持久位点续读；游标过期时重新对齐起点，不静默跳过。
- [ ] 事件死信满时按背压暂停消费者，不丢弃事件。
- [ ] 沙箱与执行事件按 `sandbox_id` / `execution_id` + `lease_generation` 幂等，不按 `task_id` 推断。
- [ ] 忽略不认识的字段；只在 `schema_version` 提升时调整解析。
- [ ] 区分「业务失败（`failure_reason` 非空）」与「系统异常重试中」；`waiting_timeout` 是等待超时，不是业务失败。
- [ ] 把 `waiting` 视为非终态：未识别时跳过，不重新入队、不回收、不按成功/失败统计。
- [ ] 阻塞的依赖子任务仍是 `PENDING` 且不在队列中；以 `explain_task()["dependency"]["blocked"]` 或父状态判断，不要假设新增状态。
- [ ] 重试策略读取任务字段 `retry_backoff / retry_max_delay`（空退避等价 linear，无 jitter）；`update_priority` 仅针对 `PENDING` 且为 best-effort 重排。
- [ ] 不依赖 Blackboard 传递跨服务契约数据（v1.14 起可为 Memory / SQLite / Redis 后端，但它是本地 SDK 共享上下文，不是契约数据面）。
- [ ] `evaluation` 仅为可选评估结果（旧任务为 `null`）：不解释分数、不参与调度/重试/预算；消费方忽略未知键。
- [ ] 恢复任务时尊重 `task.data["__checkpoint__"]`、`task.data["__signal__"]` 与 `task.data["__parent_result__"]` 等保留键。
- [ ] 时间解析同时兼容带时区的 ISO 8601 与 epoch 秒两种形态。
- [ ] 幂等提交：同键同参数返回原 `task_id`，同键不同参数按冲突处理；`request_digest` 按版本前缀兼容。
- [ ] 查询只用承诺的索引字段；未登记索引的 metadata 键返回明确错误，不静默全表扫描。
- [ ] 批量清理先查询 ID 再按 ID 删除，只删终态任务，单次有上限。
- [ ] `wait_all` 使用共享截止时间，结果顺序与输入一致，不逐任务串行等待。
- [ ] `wait_any` 返回首个终态任务的结果视图；缺失忽略、全缺失/空返回 `null`；超时抛 `WaitAnyTimeoutError` 且不取消任务。
- [ ] `iter_results_async` / `as_completed` 按完成顺序逐条产出结果视图（已终态先按输入顺序）；缺失忽略、重复去重；超时抛 `WaitStreamTimeoutError` 且不取消任务；提前退出时关闭流释放 listener。
- [ ] 预算越界按 `error_info.code == "BUDGET_EXCEEDED"` / `failure_reason == "budget_exceeded"` 识别（严格大于触发，不重试、不进死信，已累计成本保留）；终态任务追加成本不改写终态；预算不保证中断在途调用；预算作用域超限仅终结当前上报任务（错误文本以 `Budget scope` 开头），终态成员成本仍计入汇总。
- [ ] 重试分类：`NonRetryableError` 按 `error_info.code == "NON_RETRYABLE_ERROR"` / `retryable == false` 识别（`retry_count` 不变、不进死信）；`report_failure(..., retryable=True)` 按 `error_info.code == "BUSINESS_FAILURE"` 且 `retryable == true` 识别并走既有重试/死信；`pool.report_failure[_async]` 仅支持直接失败。
- [ ] 失败分支优先读 `error_info.code`，`error` / `failure_reason` 文本仅作展示。
- [ ] 入站消费者先把任务与入队（及 `created` 事件）持久化提交后再 ack；执行由本地队列负责，
  不在执行期保持消息未 ack。
- [ ] 入站查重按 `task_id` / 幂等键收敛；执行互斥由任务锁 + fence 保证；非法消息进入入站死信。
- [ ] 控制消息按 `message_id` 幂等，并受任务状态机约束；不支持的控制消息 ack 后告警，不重投。
- [ ] 出站使用独立 Publisher / Delivery State，不复用 `EventStore` 消费位点；以本地持久化
  事件为源，按 `event_id` 去重、按 `sequence` 排序，终态事件不得丢弃。
- [ ] 实例注册区分静态 `capabilities`、动态 `resources` 与 `Usage`；资源快照带单位、采样时间与
  TTL，过期不得用于放置；NeoTask 只上报，放置决策归 NeoFlow。
- [ ] 三个端口可使用不同传输；状态以 `task_id` + 状态机为准，不以到达顺序为准；单端口
  故障不拖垮本地执行。

---

## 15. v1.9 单机多进程与运维接口

- 部署形态：单机内一个 control（`TaskScheduler`）+ N 个 worker（`TaskPool`），共享 Redis
  队列、延迟队列、锁与心跳；每个进程 `node_id = hostname-pid` 唯一。
- 角色隔离：control 负责启动恢复、维护扫描、周期任务与持久化事件消费者；worker 关闭
  这些能力，只拉取/执行、持锁与心跳。`workers > 1` 仅允许 Redis；SQLite 仍单写入者。
- 节点状态新增 `draining`：停机时先停止本地拉取并标记排空，心跳继续；`draining` 节点
  在心跳有效期内视为存活，不被同伴回收。worker 停止后再注销节点。
- 停机行为：`shutdown_drain_scope=local` 只排空本进程在途任务，不等待共享队列清空；
  未消费积压保留给其他进程或下次启动。
- 崩溃回收：进程退出后由父进程重启；旧进程 RUNNING 任务在心跳超时后由同伴回收为
  PENDING，并按系统保留档 `RECOVERY` 入队。语义仍是 at-least-once。
- 运维入口：`neotask worker` / `worker status`、`neotask deadletters`、`neotask diagnose`、
  `scripts/storage_{backup,restore,migrate}.py`。指标命名与 CLI 输出格式不属于线协议。
- 归档边界：逻辑备份覆盖任务、队列（含延迟剩余时间）、最新 checkpoint、周期任务与执行
  记录；事件存储与幂等记录显式排除。`memory` 只能通过进程内迁移函数落盘。
