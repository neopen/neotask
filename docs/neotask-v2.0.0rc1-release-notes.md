# NeoTask 2.0.0rc1 发布说明

> 预发布版本（Release Candidate）：验证 2.0 的可选 NeoFlow 执行面接入能力。
> `pip install neotask` 默认仍解析到 1.x；安装本 RC 请使用 `pip install --pre "neotask>=2,<3"` 或 `pip install neotask==2.0.0rc1`。

- 版本对比：https://github.com/neopen/neotask/compare/v1.13.0...v2.0.0rc1
- 分支：`releases/release_2.x`
- 许可证：Apache-2.0
- Python 要求：>= 3.10（已验证 3.10–3.13）

NeoTask 2.0.0rc1 是 NeoTask 2.x 线的首个预发布版本，核心主题是**可选的 NeoFlow 执行面接入**：通过可选子包 `neotask.flow` 与 `neotask[flow]` 提供任务入站、事件出站、实例注册与执行协调主动端口。1.x 的基础 SDK 使用方式、任务/事件线协议与默认性能路径保持不变；未调用 `FlowIntegration.attach()` 时不会导入 `neotask.flow`，也不会创建额外组件、循环或连接。

## 亮点

- **可选执行面接入**：`FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))` 以显式、可忽略的方式挂接四个端口；不修改 `TaskPoolConfig` / `SchedulerConfig`，`TaskEngine` 不在 2.0.0 接入范围。
- **入站与出站可靠链路**：`TaskSource` / `TaskConsumer` 提供事务性收件、ACK 时机与幂等收敛；`EventSink` / `EventReporter` 基于 EventStore 与独立 Delivery State 实现至少一次投递、按目标隔离重试/死信与多目标出站。
- **执行协调与任务级暂停/恢复**：`ExecutionChannel` / `ExecutionReporter` 完成 Lease 续期、Checkpoint 与 Inventory 主动上报；支持任务级 `PAUSED`、暂停保存/复用检查点、恢复重新入队，并继续纳入 Lease 续期与 Inventory 上报。
- **传输与安全边界**：内置 Redis Streams 适配器（`NeoFlowAdapter` / `NeoFlowExecutionChannel`）与标准库 HTTPS Webhook 适配器（TLS 证书/主机名校验、SSRF / DNS rebinding 防护、凭证仅走请求头）；四个端口可使用不同传输。
- **契约与兼容**：固定使用 HelpenX Shared Contracts `0.4.0`，构建期从 `https://contracts.helpenx.com` 拉取校验并内嵌到 wheel/sdist；2.x 适配层支持 `PAUSED` 反向映射，1.x/2.x 跨版本兼容边界有冻结样本与回归测试。
- **可观测性**：`FlowIntegration.collect_metrics()` / `render_metrics()` 汇总四端口指标，结构化日志携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id` 等上下文，不记录凭证与宿主路径。

## 新增能力

### 1. 可选子包与端口（C1）

- 新增 `neotask.flow` 命名空间与 `neotask[flow]` extra（声明 `redis` 依赖）；不导出到 `neotask/__init__.py`。
- 端口协议：`TaskSource`、`TaskConsumer`、`EventSink`、`EventSource`、`InstanceRegistry`、`ExecutionChannel`；提供 `Noop*` 与 `InMemory*` 实现用于未启用场景与测试。
- 配置入口：`FlowIntegration.attach(pool_or_scheduler, FlowConfig(...))`，支持分别配置 `inbound` / `outbound` / `registry` / `execution` 与 `extra_outbounds`；未配置的端口不创建组件。
- 核心扩展点：`TaskPool` 组件生命周期钩子、`task.reclaimed` 持久化事件、结果视图中的 `assignment_id` / `assignment_generation` 元数据。

### 2. 入站任务与控制消息（C3 / C4）

- `TaskConsumer` 接收 `task.submit` 与 NeoFlow `execution.assign` 信封；先持久化任务与队列（必要时同事务写入事件）再 ACK。
- 按 `task_id` / `idempotency_key` 查重，同键不同参数按 `IDEMPOTENCY_CONFLICT` 审计并 ACK；非法消息进入入站死信并带明确原因。
- 控制消息 `control.cancel` / `pause` / `resume` 与 NeoFlow `execution.cancel` / `pause` / `resume` 按 `message_id` 幂等；任务级控制校验 `assignment_id` + `fencing_token`，早到控制消息有有界重试与控制死信。
- 入站需要 SQLite 或 Redis 后端；Memory 后端在 `attach` 时 fail-fast。

### 3. 出站投递与多目标（C2）

- `EventReporter` 以本地 EventStore 为事实来源，独立维护 Delivery State（`pending` / `inflight` / `acked` / `dead`）、租约、指数退避与 4xx/5xx/超时分类。
- 出站要求启用持久化事件（`EventStoreConfig(enabled=True)` 或 `TaskPoolConfig.production(..., durable_events=True)`），否则 `attach` 直接报错。
- 每个出站目标拥有独立状态、游标与死信空间；`FlowConfig.extra_outbounds` 支持追加目标且 `target_id` 必须唯一；单目标故障不阻塞其他目标与本地执行。
- HTTPS Webhook 适配器 `WebhookEventSink` / `WebhookInstanceRegistry` 默认仅允许 HTTPS，校验证书链与主机名，拒绝私网/回环/链路本地地址并固定解析地址，不自动跟随 3xx；`allow_insecure_http` / `allow_private_networks` 仅用于本地示例与测试。

### 4. 实例注册与执行协调（C4 / C4.5 / C5）

- `RegistryReporter` / `InstanceRegistry` 启动注册并周期上报心跳、静态能力（含 `sandbox_support`）、动态资源与状态；资源快照带采样时间与 TTL，注册失败退避重试且不影响本地执行。
- `ExecutionReporter` / `ExecutionChannel` 完成三类主动上报：Lease 续期、Checkpoint 持久化上报、活动任务 Inventory（含 `PENDING / RUNNING / WAITING / PAUSED` 与窗口内终态）。
- 任务级暂停/恢复：`TaskStatus.PAUSED`、`Task.pause()` / `resume_from_pause()`、`TaskPool.pause_async()` / `resume_async()`；恢复时注入最近检查点、回到 `PENDING` 并以内部高优先级重新入队。
- `PAUSED` 任务继续纳入 Lease 续期与 Inventory 上报，避免控制面在暂停期间将活动授权租约判为过期。

### 5. 可观测性与示例（C6）

- `await integration.collect_metrics()` 返回结构化快照，`await integration.render_metrics()` 输出 Prometheus 文本，覆盖入站、出站、注册与执行协调四类指标。
- 结构化日志通过 `log_with_context` 携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id` / `assignment_id` / `execution_id` 等字段，不记录凭证与宿主路径。
- 新增示例：
  - `examples/40_flow_mixed_transport.py`：混合传输、执行协调与指标输出。
  - `examples/41_flow_port_resilience.py`：单端口故障降级。

### 6. Shared Contracts 与契约适配

- Shared Contracts 文件不提交到仓库；CI 与 PyPI 构建从 `https://contracts.helpenx.com` 拉取并校验固定版本 `0.4.0` 后随 wheel/sdist 内嵌。
- 源码运行或未内嵌场景首次加载按固定版本拉取到用户缓存；`NEOTASK_CONTRACTS_DIR` 可覆盖为显式目录；加载优先级为显式目录 > 包内契约 > 版本化站点缓存/拉取。
- 2.x 适配层 `map_status_from_contract` 支持 `PAUSED` / `paused`；1.x 适配层与任务状态还原入口明确拒绝 `PAUSED`，不静默降级为 `PENDING`。
- 跨版本兼容方向：1.x 产生的任务、结果与持久化事件可被 2.x 读取；2.x 产生的非 `PAUSED`、非 `neotask.flow` 数据可被 1.x 读取。

## 问题修复

- SQLite 事务取消时回滚，避免嵌套事务状态异常。
- 修复 2.x 适配层将 `PAUSED` 反向映射抛错的问题，并补齐适配层与跨版本兼容测试。

## 兼容与升级

- **1.x 用户无需升级**：2.0 能力全部挂在可选子包 `neotask.flow` 下，默认不导入、不创建后台循环、不新增存储表、不改变 `TaskPool` / `TaskScheduler` 公开行为与性能路径。
- **只支持 `TaskPool` / `TaskScheduler` 接入 FlowIntegration**；`TaskEngine` 不在 2.0.0 接入范围。
- **两条版本线共存**：1.x 维护线固定 `neotask>=1.13,<2`；2.x 固定 `neotask>=2,<3`。RC 期间 `pip install neotask` 仍解析到 1.x。
- **回退到 1.x**：2.0 没有修改 1.x 核心表结构；新增 flow 表与 Redis 键族在 1.x 中会被忽略。回退前需排空或迁移处于 `PAUSED` 状态及 flow 执行中的任务，1.x 不会接管这类任务。
- **数据兼容**：1.x 与 2.x 共用 Shared Contracts `0.4.0` 基线；`PAUSED` 与 `neotask.flow` 属于 2.x 增量能力。

## 安装

```bash
# 安装 2.0.0rc1（RC 为预发布版本，需显式指定）
pip install "neotask==2.0.0rc1"

# 或允许预发布并约束 2.x
pip install --pre "neotask>=2,<3"

# 安装 NeoFlow 执行面接入与完整扩展
pip install "neotask[flow]==2.0.0rc1"
pip install "neotask[full]==2.0.0rc1"
```

## 已知边界

- DAG 拆解、任务下发、放置策略与状态推进属于 NeoFlow 控制面，不在 NeoTask 内置。
- 全链路采用至少一次语义，不承诺 exactly-once；重复由 `event_id` / `task_id` / 状态机幂等收敛。
- SQLite 仅支持单节点执行与单写入者；多节点共享执行需要 Redis；Redis Streams 适配器需要 Redis 7+。
- 沙箱策略当前 fail-closed，沙箱能力由可选伴随组件 `neotask-sandbox` 提供。
- Webhook `Content-Encoding: gzip` 协商在 2.0.0rc1 默认不开启。
- 入站不支持 Memory 后端；出站必须启用持久化事件。

## 本地验证

- Python 3.13 单元测试：`pytest tests/unit -q`，1638 项通过 / 24 skipped（1 个 Web UI 本机端口超时用例单独重跑通过）。
- 契约包加载/校验测试、契约适配层测试、1.x/2.x 跨版本兼容测试通过。
- 发布后仍需完成 GitHub Actions Python 3.10 / 3.13 CI 与 PyPI RC 实装验收（`pip install "neotask==2.0.0rc1"`、离线 `load_contract_bundle()`、基础任务与可选 `neotask[flow]` 导入检查）。

## 文档与示例

- 升级指南：https://github.com/neopen/neotask/blob/releases/release_2.x/docs/neotask-v2.0-upgrade-guide.md
- 执行契约第 12 节：https://github.com/neopen/neotask/blob/releases/release_2.x/docs/neotask-execution-contract.md
- NeoFlow 联调说明：https://github.com/neopen/neotask/blob/releases/release_2.x/docs/neotask-v2.0-neoflow-integration.md
- HelpenX 共享契约适配层：https://task.helpenx.com/docs/latest/helpenx-contract-adapter/
- 示例 40/41：https://github.com/neopen/neotask/tree/releases/release_2.x/examples
