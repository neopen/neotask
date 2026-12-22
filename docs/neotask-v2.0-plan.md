# NeoTask v2.0.0 实施计划（NeoFlow 执行面接入）— 骨架

> 状态：2026-12-22 进展：C1–C6 已落地；C2/C3/C4/C5 核心运行组件、NeoFlow Redis Streams 三端口适配器、执行协调主动端口（Lease 续期 / Checkpoint 上报 / Inventory 上报）、HTTPS webhook 出站/注册适配器（D3）与多目标出站、任务级暂停/恢复（`PAUSED`）、C6 可观测性/混合传输示例/混沌/性能测试与文档升级指南已实现。真实 NeoFlow 0.3 联调已覆盖成功闭环、取消控制、Lease 续期、Checkpoint/Inventory 上报与任务级 pause-resume。C1 评审 E1–E10 已确认（2026-12-21）；执行契约第 12 节已冻结（2026-12-21），D1–D11 已收口（D9 已按任务级暂停/恢复更新）；前置的 v1.12.0 / v1.13.0 均已发布（2026-12-18 / 2026-12-20）
> 版本归属：v2.0.0（major，按路线图定位为可选执行面接入）
> 前置版本：v1.13.0（已发布 2026-12-20；v1.12.0 已发布 2026-12-18）
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)（第八节）、[neotask-execution-contract.md](./neotask-execution-contract.md)（第 12 节，2026-12-21 冻结）、[neotask-v2.0-delivery-semantics-design.md](./neotask-v2.0-delivery-semantics-design.md)、[neotask-v2.0-c1-design.md](./neotask-v2.0-c1-design.md)、[neotask-v1.13-plan.md](./neotask-v1.13-plan.md)、[neotask-v1.12-plan.md](./neotask-v1.12-plan.md)
> 边界：只做执行面接入（任务入站、事件上报、实例注册三个单向端口，以及 Lease 续期 / Checkpoint 上报 / Inventory 上报执行协调主动端口）；DAG 拆解、状态推进、任务下发与放置策略归 NeoFlow；1.x 公开结构与本地行为不变，2.0 能力作为可选依赖提供

## 0. 一句话范围

在不改变 1.x 公开结构与本地使用方式的前提下，让 NeoTask 作为执行面被 NeoFlow 控制面驱动：
新增 `TaskSource/TaskConsumer` 入站端口、`EventSink/EventReporter` 出站端口、
`InstanceRegistry` 注册端口与 `ExecutionChannel/ExecutionReporter` 执行协调主动端口；
传输以适配器边界隔离，核心包不绑定具体 MQ/SDK；未启用 2.0 时运行时零额外开销。

## 1. 开工前置条件

1. v1.13.0 已发布，2.0 分支基于 `main` 创建（`dev`/`main` 继续承载 1.x）。（已满足）
2. 执行契约第 12 节已冻结（2026-12-21）：端口信封、`schema_version`、ACK 时机、投递状态机、
   错误码与沙箱字段；后续与 NeoFlow 联调如发现差异，只按契约 12.1 的增量规则修订。（已满足）
3. [投递语义设计](./neotask-v2.0-delivery-semantics-design.md) 第十四节 D1–D11 已收口，
   写入本计划第 8 节。（已满足）
4. 2.0 实现先出核心扩展点清单：能加可选钩子的先在 1.x 以向后兼容方式落盘，长期分支只做
   增量。（已满足：见 [neotask-v2.0-c1-design.md](./neotask-v2.0-c1-design.md) 第 4 节，E1–E10 已确认；核心改动落 2.0 分支，1.x 保持冻结）

## 2. 目标与非目标

### 目标（P0）

1. **入站**：`TaskSource` / `TaskConsumer` 消费任务与控制消息；事务性收件（先持久化任务 +
   入队 [+ `created` 事件]，再 ACK）；按 `task_id` / `idempotency_key` 查重；非法消息入死信。
2. **出站**：`EventSink` / `EventReporter` 以本地 EventStore 为事实来源，独立 Delivery State
   转发；至少一次、按目标隔离重试与死信；终态事件不静默丢弃。
3. **注册**：`InstanceRegistry` 周期上报实例心跳、静态能力（含 `sandbox_support`）与动态资源
   快照；快照带 TTL 与采样时间；注册失败不影响本地执行。
4. **控制消息**：经入站端口处理 `control.cancel` / `control.pause` / `control.resume` 等已定义
   指令，语义复用 1.x 本地控制，按 `message_id` 幂等。
5. **可选与隔离**：2.0 作为可选 extras 提供；三端口与执行协调主动端口可各自使用不同传输；未安装/未启用时
   1.x 全量测试与性能无回退。
6. **可观测性**：三端口独立指标（入站 lag/ack、出站 pending/retry/dead、注册心跳年龄与陈旧度）。
7. **执行协调主动上报**：`ExecutionChannel` / `ExecutionReporter` 负责 Lease 续期、Checkpoint 上报与 Inventory 上报，按契约消息与定向响应完成确认。

### 非目标

- 不做 DAG 拆解、条件分支、状态推进、任务下发与放置策略（归 NeoFlow）。
- 不做跨系统事务或 exactly-once 副作用承诺；全链路至少一次 + 接收方幂等收敛。
- 不内置特定 MQ/云厂商 SDK；只定义端口契约与适配器边界。
- 未在契约 12.2 定义的控制指令；不实现多租户治理与跨节点消费者组。
- 不改变 1.x 公开结构、默认配置与性能路径；不默认开启持久化事件。

## 3. 现状与复用边界

（骨架占位，开工前按代码复核补全，参考投递语义设计 1.1 节）

| 能力 | 当前状态（1.13 基线） | 2.0 缺口 / 处理 |
| :--- | :--- | :--- |
| 任务提交原子性 | SQLite/Redis 单事务完成创建 + 入队 | 外部消息与本地存储不能同事务，需收件箱 + ACK 时机定义 |
| 事件持久化 | 可选 EventStore（默认关闭），消费者位点与死信已有 | 缺外部 Publisher、按目标 Delivery State（不复用本地位点） |
| 实时通道 | EventBus 进程内尽力而为 | 不承担可靠上报事实来源 |
| 执行互斥 | 任务锁 + fence，终态写入带 fence 校验 | 跨节点还依赖控制面放置或共享锁；终端写入仍须 fence 校验 |
| 节点信息 | `NodeManager` / `HeartbeatManager` + 自由 metadata | 缺版本化能力/资源 schema 与传输无关注册端口 |
| 存储后端 | Memory / SQLite / Redis 三后端 | 新增出站 Delivery State 等仓储端口与三后端实现 |
| 扩展点 | `neotask.executors`、`executor_options` 等 | 2.0 端口是否需核心钩子由 C1 评审确定，优先独立包/可选模块 |

## 4. 设计（C 项骨架，对齐设计文档 S0–S5）

### C1：端口接口、配置入口与核心钩子（S0；E1–E10 已确认 2026-12-21）

详细设计见 [neotask-v2.0-c1-design.md](./neotask-v2.0-c1-design.md)：

- 模块：`src/neotask/flow/` 可选子包 + extra `neotask[flow]`（仅声明 `redis`）；不导出到
  `neotask/__init__.py`，未 attach 时零额外对象/循环/连接。
- 端口（`typing.Protocol`）：`TaskSource`、`EventSink`、`EventSource`、`InstanceRegistry`、
  `ExecutionChannel`；DTO（`SourceMessage` / `OutboundEvent` / `PublishResult` / `DeliveryRecord` /
  `RegistrationPayload`）与契约 §12 错误码；提供 `Noop*`、`InMemory*` 实现与 `InMemoryExecutionChannel`。
- 配置入口（E2）：`FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))`；不改
  `TaskPoolConfig` / `SchedulerConfig`；`TaskEngine` 不在 2.0.0 范围（E3）。
- 核心扩展点（E5：全部落 2.0 分支，1.x 保持冻结）：
  - `TaskPool.add_pool_component` 三阶段生命周期钩子（`on_start` / `on_shutdown_begin` /
    `on_stop`，E4）；
  - D6 `task.reclaimed` 与状态同事务持久化到 EventStore；
  - D11 `build_result_view` 在存在 `data.__helpenx__` 代次字段时回传
    `assignment_id` / `assignment_generation`；
  - 其余复用 `submit_async`、`cancel_async`/`pause_async`/`resume_async`、
    `EventRepository.list_after`、EventBus、`ExecutorRegistry`。
- 入站任务 JSON → `submit_async` 映射与幂等键载体（E7：信封顶层可选 `idempotency_key`，
  契约 12.2 已按增量补记）。

### C2：出站 `EventReporter` + Delivery State（S1，已交付含 HTTPS webhook 与多目标）

- 依赖 EventStore（未启用时在 `attach` 时 fail-fast，不声称可靠）。
- 独立 Delivery State 状态机（`pending` / `inflight` / `acked` / `dead`）、租约、指数退避、
  4xx/5xx 分类、按目标隔离死信与重放、多目标发布。
- 已交付：`flow/outbound/{source,delivery,reporter}.py`、`flow/storage/{memory,sqlite,redis}.py`，面向 NeoFlow 的 Redis Streams `EventSink`，以及标准库 HTTPS webhook 适配器 `flow/adapters/webhook.py`（`WebhookEventSink` / `WebhookInstanceRegistry`：TLS 证书与主机名校验、DNS 解析校验 + 固定连接防 SSRF/DNS rebinding、禁止重定向、凭证仅走请求头不入载荷、2xx/4xx/5xx 与网络/超时/TLS 错误分类）。
- 多目标：`FlowConfig.extra_outbounds` 支持追加目标，`target_id` 必须唯一；每个目标独立 `EventReporter`/Delivery State/死信，一个目标故障不阻塞其他目标与本地执行。
- `task.reclaimed` 随生命周期事件进入 EventStore；批量与重试默认值见 D10；测试覆盖 2xx/4xx/5xx/429/408/3xx/超时/连接失败/证书失败/主机名不匹配与重复事件重试。

### C3：入站 `TaskConsumer` 收件箱与 ACK（S2，已交付核心）

- 接收事务：validate → persist(task + enqueue [+ `created`]) → ACK；崩溃窗口与重投查重。
- 重复收敛：`task_id` / `idempotency_key`；同键不同参数按幂等冲突；入站拒绝与入站死信分类。
- 长任务不占用消息租约；执行期仍由本地队列、重试与恢复负责。
- 已交付：`flow/inbound/consumer.py`、`flow/adapters/redis_stream.py` 的 Redis Stream `TaskSource`；支持 NeoFlow `execution.assign` 授权派发（租约/接受截止/能力/沙箱 fail-closed）与 C1 通用 `task.submit` 信封；重复投递幂等收敛、容量退避、拒绝/死信分类。
- 死信分类与错误码已随第 12 节冻结；收件流程细节、背压上限待 C3 细化。

### C4：控制消息（S3，已交付核心，含任务级暂停/恢复）

- `control.cancel` / `control.pause` / `control.resume`：按 `message_id` 幂等；状态约束复用 1.x；
  携带 `task_id` 时作用于单任务，省略 `task_id` 时仍保留实例级队列暂停/恢复（D9 已更新）。
- 已交付：`execution.cancel` / `pause` / `resume` 在本地校验 `assignment_id + fencing_token` 后分别调用
  `cancel_async` / `pause_task_async` / `resume_task_async`，并回写 NeoFlow `control.acknowledgement` /
  `control.result`；任务级暂停持久化为 `PAUSED`（保存/复用检查点并中断执行），恢复时注入最近检查点
  并以 PENDING 重新入队；通用 C1 `control.cancel/pause/resume` 同时支持任务级与实例级。
- 控制消息先于任务到达的有界退避重试（默认 5 次 / 60 秒）与控制死信（D4）；不预写 tombstone。
- 消息类型、合法状态与错误码已随第 12 节冻结。

### C4.5：执行协调主动端口（已交付）

- `ExecutionChannel` / `ExecutionReporter`（`flow/execution.py`）：周期扫描本地任务，完成三类主动上报：
  - **Lease 续期**：在任务租约有效期的 2/3 处发送 `execution.lease.renewal`（主题
    `in:execution.lease.renewal`），接收 `out:execution.lease.renew.<worker_instance_id>` 定向响应；
    支持重试（新信封 `message_id`、同一 `renewal_id`）、成功续期与拒绝/过期处理。
  - **Checkpoint 上报**：为新检查点版本发送 `execution.checkpoint.persisted`（主题
    `in:execution.checkpoint`），接收 `out:execution.checkpoint.acknowledgement.<worker_instance_id>`；
    未确认前按新 `message_id` 重试，确认后推进已上报版本。
  - **Inventory 上报**：启动后立即并周期发送 `execution.inventory.reported`（主题
    `in:runtime.inventory`），上报 PENDING/RUNNING/WAITING/PAUSED 与窗口内终态任务。
- Redis Streams 适配器 `NeoFlowExecutionChannel` 已实现主题映射、响应消费组与死信；`FlowConfig.execution`
  配置端口与周期参数；`NoopExecutionChannel` / `InMemoryExecutionChannel` 用于测试与未启用场景。
- PAUSED 任务继续纳入 Lease 续期与 Inventory 上报，避免控制面在暂停期间将活动授权租约判为过期。

### C5：`InstanceRegistry` 能力/资源/用量与 `sandbox_support`（S4，已交付核心）

- 启动注册 + 周期心跳；静态 `capabilities`、动态 `resources`（带单位、采样时间、TTL）、
  `status` 取值沿用 1.x `NodeStatus`；`sandbox_support` 按契约 12.7 上报。
- 已交付：`flow/registry.py` 周期心跳/状态上报；`flow/adapters/redis_stream.py` 的 `NeoFlowInstanceRegistry` 按 Shared Contracts 0.4.0 构造 `runtime.register` 与 `runtime.heartbeat`（含能力声明与 `sandbox_support`）；注册失败退避重试，不影响本地执行。
- 默认心跳 10s、资源快照 TTL 30s；载荷 schema 引用与能力来源（executor/任务能力/伴随组件）待 C5 细化。

### C6：混合传输、可观测性、混沌、文档与示例（S5，已交付）

- 三端口与执行协调主动端口混合传输集成示例：`examples/40_flow_mixed_transport.py`（MQ 式入站 + Webhook 出站/注册 + 执行协调 + 指标输出）与 `examples/41_flow_port_resilience.py`（单端口故障降级）。
- 单端口故障降级矩阵：`tests/integration/test_flow_resilience.py` 参数化覆盖 inbound/outbound/registry/execution 四个端口分别故障时本地任务与其他端口保持正常。
- 指标与结构化日志：`flow/metrics.py` 提供 `LatencyMeter` 与 Prometheus 渲染；`FlowIntegration.collect_metrics()` / `render_metrics()` 汇总四端口快照（入站计数/延迟/查重/拒绝与死信原因、出站每目标状态与 lag、注册心跳/资源陈旧度/能力变更、执行协调租赁 gauge）；日志通过 `log_with_context` 携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id` 等上下文，不记录凭证与宿主路径。
- 混沌与性能：`tests/integration/test_flow_resilience.py` 覆盖提交前失败重试、提交后 ACK 前崩溃重投查重、发布后 ACK 前崩溃租约回收；`tests/integration/test_flow_performance.py` 验证未启用 2.0 时不导入 `neotask.flow`，以及 40 任务入站积压与出站批量排空。
- 文档与示例收口：README 中英、AGENTS/CLAUDE、ARCHITECTURE、agent-embedding、示例索引 40/41、[v2.0 升级指南](./neotask-v2.0-upgrade-guide.md) 与 1.x 兼容声明。

## 5. 契约与错误码变更（已冻结 2026-12-21）

- 变更入口：先改 [neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节并
  同步第 8 节/沙箱字段，再写实现；本计划与设计文档冲突以契约第 12 节为准并回写。
- 错误码：已随契约第 12 节冻结（2026-12-21）：
  - 入站拒绝/死信：`SCHEMA_INVALID` / `UNSUPPORTED_VERSION` / `CAPACITY_REJECTED` /
    `INBOUND_RETRY_EXHAUSTED` / `CONTROL_UNKNOWN_TASK` / `CONTROL_UNSUPPORTED`；
    `IDEMPOTENCY_CONFLICT` 复用既有错误码（ack，不重试，仅审计）。
  - 出站投递/目标错误：可重试 `TARGET_NETWORK_ERROR` / `TARGET_TIMEOUT` /
    `TARGET_RATE_LIMITED` / `TARGET_SERVER_ERROR`；不可重试 `TARGET_AUTH_ERROR` /
    `TARGET_CLIENT_ERROR` / `TARGET_REDIRECT_REJECTED` / `TARGET_TLS_ERROR`；重试耗尽
    `DELIVERY_MAX_ATTEMPTS`。
  - 注册与能力校验：`REGISTRATION_PAYLOAD_INVALID` / `REGISTRATION_REJECTED` /
    `REGISTRATION_UNAVAILABLE`。
  - 沙箱相关错误码沿用契约 12.7 既有列表。
  - 以上端口错误码不写入任务 `error_info`（任务失败仍用契约第 13 节任务错误码）。
- 版本兼容：新增字段可选、接收方忽略未知字段；破坏性变更提升 `schema_version` 并至少兼容一个 minor。

## 6. 配置与开关（占位）

- 2.0 入口形态（独立命名空间/可选子包/extras 名称）：TBD（C1 评审）。
- 默认关闭；未启用时零行为变化、零额外循环/连接/线程。
- 三端口配置：传输与目标地址在 C1 细化；默认值已定：心跳间隔 10s、资源快照 TTL 30s、
  出站批量 50 条 / 1 MiB / 1.0s、重试 1.0s ×2 上限 60s / 10 次、转发租约 30s、
  控制消息早到重试 5 次 / 60s（D4 / D7 / D10）。

## 7. 存储与迁移（占位）

- 新增仓储端口：`OutboundDeliveryRepository`（必需）与 `InboundReceiptRepository`（可选，视传输
  是否自带位点），三后端实现；SQLite 启动自动建表/补列，Redis 独立键族 + 原子更新。
- 保留与清理：`ACKED` 保留至去重窗口结束；`DEAD` 可查询/重放；清理不得删除 `PENDING`/`INFLIGHT`；
  所有队列与表有界，容量不足背压或拒绝。
- 无 1.x 数据迁移；2.0 新增表/键族不污染 1.x；回退 1.x 时忽略即可：TBD 验证。

## 8. 关键决策（D1–D11，已收口 2026-12-21）

结论已同步到执行契约第 12 节与投递语义设计第十四节：

| 编号 | 决策点 | 结论 |
| :--- | :--- | :--- |
| D1 | ACK 时机 | 先持久化接收（任务 + 入队 [+ `created` 事件]）再 ACK；ACK 不等于完成，执行期不占消息租约 |
| D2 | 入站首个适配器 | Redis Stream 优先（消费组 + PEL + XACK）；端口保持传输无关，不绑定 MQ SDK |
| D3 | 出站首个适配器 | HTTPS webhook 优先；TLS 证书/主机名校验、防 SSRF、凭证不入载荷 |
| D4 | 控制消息早到 | 有界退避重试（默认最多 5 次、窗口 60 秒）+ 控制死信（`CONTROL_UNKNOWN_TASK`），不预写 tombstone |
| D5 | 沙箱事件持久化 | 方案 A：`neotask-sandbox` 独立持久化事件流经 `EventSource` 并入 `EventReporter`；核心 EventStore 保持 task-only |
| D6 | `task.reclaimed` 持久化 | 纳入 2.0 C2 的 EventStore 生命周期集合（只增不改；未启用 EventStore 的 1.x 行为不变） |
| D7 | 多进程转发租约 | 按 `target_id` 分片，复用 1.7.1 Redis 锁原语 + fence，默认 `lease_ttl = 30s`；目标侧按 `event_id` 幂等兜底；SQLite 单写入者单转发器 |
| D8 | 多节点部署要求 | 多节点共享执行要求共享 Redis；SQLite 明确仅支持单节点（同一存储只对应一个执行节点，重派依赖 `assignment_generation`）；Memory 仅进程内/测试 |
| D9 | `pause` 作用域 | 支持任务级与实例级：携带 `task_id` 时任务进入 `PAUSED`（保存检查点、中断当前执行，可被 `cancel`），`resume` 从最近检查点恢复为 `PENDING` 重新入队；省略 `task_id` 时仅暂停接收端实例的本地拉取与准入，不影响在途任务 |
| D10 | 批量与压缩 | 默认 `batch_max_events = 50`、`batch_max_bytes = 1 MiB`、`flush_interval = 1.0s`；2.0.0 默认不压缩（保留 `Content-Encoding: gzip` 协商）；重试 `base_delay = 1.0s`、×2、`max_delay = 60s`、`max_attempts = 10`、±20% 抖动 |
| D11 | assignment generation | `data.__helpenx__.assignment_id`（1–255 字符）与 `assignment_generation`（int ≥ 1）成对出现；NeoTask 在 2.0 出站事件信封与结果视图原样回传，控制面拒绝旧代次；本地仍按 `task_id` 唯一 |

### 8.1 C1 决策（E1–E10，已确认 2026-12-21）

详见 [neotask-v2.0-c1-design.md](./neotask-v2.0-c1-design.md) 第 6 节：

| 编号 | 决策点 | 结论 |
| :--- | :--- | :--- |
| E1 | 模块路径与 extra | `src/neotask/flow/` + `neotask[flow]`（依赖 `redis`），`full` 纳入 `flow` |
| E2 | 配置入口 | `FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))`，不改 `TaskPoolConfig` / `SchedulerConfig` |
| E3 | 接入入口范围 | 2.0.0 仅 `TaskPool` / `TaskScheduler`；`TaskEngine` 不支持 |
| E4 | 生命周期钩子形态 | 三阶段 `PoolComponent`：`on_start` / `on_shutdown_begin` / `on_stop` |
| E5 | 核心钩子落点 | 全部落 2.0 分支；1.x 保持冻结 |
| E6 | 出站未启用 EventStore | 默认 fail-fast（`attach` 抛 `ValueError`），2.0.0 不做降级尽力而为 |
| E7 | 入站 `idempotency_key` 载体 | 信封可选顶层字段 `idempotency_key`（1–255），已补记契约 12.2 |
| E8 | 入站死信归属 | 适配器管理（`TaskSource.dead_letter` / `list_dead_letters` / `replay_dead_letter`） |
| E9 | HTTPS webhook 依赖 | 标准库 `urllib.request` + `asyncio.to_thread`，不新增三方依赖 |
| E10 | D11 结果回传落点 | 改 `core/wait.py:build_result_view`，仅带代次元数据时追加可选键 |

## 9. 测试与验收

> 2026-12-22 已交付测试：v2.0 单元测试覆盖协议/适配器/HTTPS webhook/出站与多目标/消费与查重/注册/生命周期集成、执行协调主动端口（Lease 续期、Checkpoint 上报、Inventory 上报）、任务级暂停/恢复与可观测性；集成测试覆盖混沌恢复与四端口降级矩阵、入站积压/出站批量排空与未启用零开销；示例 40/41 实跑断言；Redis 7 集成 2 例；真实 NeoFlow 联调 5 例通过，覆盖成功闭环、取消控制、Lease 续期、Checkpoint/Inventory 上报与任务级 pause-resume，运行方式见 [联调说明](./neotask-v2.0-neoflow-integration.md)。

### 单元 / 集成 / 混沌 / 性能（骨架，详见设计文档第十一节）

- 入站：收件事务、查重、幂等冲突、容量拒绝、死信分类、控制消息状态约束；Redis Stream 重复投递、
  ACK 前崩溃、长任务不占租约。
- 出站：Delivery State 状态机、租约过期、退避序列、4xx/5xx 分类、按目标隔离；HTTPS 2xx/4xx/5xx/
  超时/证书失败/重复事件。
- 注册：schema、TTL/陈旧、未知字段容忍、能力变更、快照合并；注册失败重试。
- 混合传输与降级：单端口故障不拖垮其他端口与本地执行。
- 混沌：提交前/后、发布前/后、ACK 前/后强制终止；Broker/Redis 断连与恢复。
- 性能：未启用 2.0 时 1.x 路径零额外开销；入站每任务增量、出站批量发布与积压排空；
  同机交错多轮 A/B 中位数。

### 退出条件

1. C1–C6 完成，契约第 12 节已冻结（2026-12-21）并同步实现；第 8 节 D1–D11 已收口并记录。
2. 验收标准（设计文档第十二节）逐条通过：任意崩溃窗口不丢已提交任务、重复不产生第二条任务、
   单任务最多一个终态且旧 fence 写入被拒绝、长任务不依赖消息租约、终态事件可重放上报、
   目标故障隔离、资源快照过期不用于放置、单端口故障不拖垮本地。
3. 未启用 2.0 时 1.x 全量 `pytest tests/`、`ruff check`、`ruff format --check`、`mypy` 通过，
   吞吐与等待路径无回退。
4. 文档入口齐全：契约、路线图、README 中英、AGENTS/CLAUDE、ARCHITECTURE、agent-embedding、
   示例索引、skills。

## 10. 提交拆分（待 C1 定稿后细化）

| 提交 | 范围 | FR / AC |
| :--- | :--- | :--- |
| TBD | 契约定稿与端口接口/no-op | FR：三端口抽象；AC：接口单测与 no-op 组合 |
| TBD | 出站 Delivery State + 适配器 | FR：至少一次转发与死信；AC：状态机/故障注入用例 |
| TBD | 入站收件与 ACK | FR：事务性收件 + 查重；AC：崩溃窗口与重复投递用例 |
| TBD | 控制消息 | FR：cancel/pause/resume；AC：幂等与状态约束用例 |
| TBD | 注册与能力/资源上报 | FR：心跳/能力/资源；AC：TTL/陈旧/sandbox_support 用例 |
| TBD | 文档、示例与收口 | FR：升级指南与契约同步；AC：文档入口检查清单 |

## 11. 风险与注意事项

1. **契约未冻结即开工**：NeoFlow 联调中端口语义仍可能变，先冻结再实现，避免长期返工。
2. **长期分支漂移**：2.0 分支从 `main` 拉出，1.x 修复前向合入 2.0；核心扩展点优先以向后兼容方式
   先落 1.x，2.0 只做增量模块。
3. **可靠出站依赖 EventStore**：未启用持久化事件时不能声称可靠上报；启用后的写入开销与
   Windows/SQLite 限制需在文档中提示（参考 v1.12 剖析）。
4. **重复与顺序**：至少一次下重复不可避免，按 `event_id`、`task_id` + 状态机、单调 `sequence` 收敛；
   不得假设全局有序。
5. **端口隔离**：任一端口阻塞、重试风暴或不可用不得影响本地执行；队列与表必须跨进程有界。
6. **安全边界**：HTTPS 出站校验证书与主机名、防 SSRF、凭证最小化且不入事件载荷；不得传输容器 ID、
   runtime 参数、挂载路径或宿主凭证。
7. **兼容承诺**：2.0 为可选依赖，1.x 用户不被强制升级；任何核心文件改动都要有“未启用即零开销”的
   回归验证。

## 12. 文档更新清单（开工后同步）

- `docs/neotask-execution-contract.md`：第 12 节已冻结（2026-12-21），实现期只做增量同步；第 8 节/错误码关联项。
- `docs/neotask-v2.0-c1-design.md`：C1 端口接口、模块路径、配置入口与核心扩展点（E1–E10 已确认）。
- `docs/neotask-v2.0-upgrade-guide.md`：2.0 升级步骤、混合传输/多目标/安全/可观测性、回退与已知边界。
- `docs/neotask-v2.0-delivery-semantics-design.md`：按契约定稿回写。
- `docs/neotask-roadmap.md`：版本表与 v2.0 状态、章节更新。
- `README.md` / `README_zh.md`：2.0 能力、可选安装与 1.x 兼容声明。
- `docs/agent-embedding.md`、`docs/ARCHITECTURE.md`、`AGENTS.md` / `CLAUDE.md`、
  `.agents` / `.claude` skills、`examples/readme.txt` 与新增编号示例。
