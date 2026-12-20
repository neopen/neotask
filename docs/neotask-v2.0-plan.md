# NeoTask v2.0.0 实施计划（NeoFlow 执行面接入）— 骨架

> 状态：草案骨架（2026-12-19），未启动；前置的 v1.12.0 / v1.13.0 均已发布（2026-12-18 / 2026-12-20），待与 NeoFlow 联调冻结执行契约第 12 节后再评审开工
> 版本归属：v2.0.0（major，按路线图定位为可选执行面接入）
> 前置版本：v1.13.0（已发布 2026-12-20；v1.12.0 已发布 2026-12-18）
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)（第八节）、[neotask-execution-contract.md](./neotask-execution-contract.md)（第 12 节草案）、[neotask-v2.0-delivery-semantics-design.md](./neotask-v2.0-delivery-semantics-design.md)、[neotask-v1.13-plan.md](./neotask-v1.13-plan.md)、[neotask-v1.12-plan.md](./neotask-v1.12-plan.md)
> 边界：只做执行面接入（任务入站、事件上报、实例注册三个单向端口）；DAG 拆解、状态推进、任务下发与放置策略归 NeoFlow；1.x 公开结构与本地行为不变，2.0 能力作为可选依赖提供

## 0. 一句话范围

在不改变 1.x 公开结构与本地使用方式的前提下，让 NeoTask 作为执行面被 NeoFlow 控制面驱动：
新增 `TaskSource/TaskConsumer` 入站端口、`EventSink/EventReporter` 出站端口与
`InstanceRegistry` 注册端口；传输以适配器边界隔离，核心包不绑定具体 MQ/SDK；未启用 2.0 时
运行时零额外开销。

## 1. 开工前置条件

1. v1.13.0 已发布，2.0 分支基于 `main` 创建（`dev`/`main` 继续承载 1.x）。
2. 与 NeoFlow 完成联调口径对齐，冻结执行契约第 12 节（端口信封、`schema_version`、ACK 时机、
   投递状态机、错误码）；契约未定稿前不进入实现。
3. [投递语义设计](./neotask-v2.0-delivery-semantics-design.md) 第十四节待确认决策逐项收口，
   写入本计划第 8 节。
4. 2.0 实现先出核心扩展点清单：能加可选钩子的先在 1.x 以向后兼容方式落盘，长期分支只做增量。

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
5. **可选与隔离**：2.0 作为可选 extras 提供；三个端口可各自使用不同传输；未安装/未启用时
   1.x 全量测试与性能无回退。
6. **可观测性**：三端口独立指标（入站 lag/ack、出站 pending/retry/dead、注册心跳年龄与陈旧度）。

### 非目标

- 不做 DAG 拆解、条件分支、状态推进、任务下发与放置策略（归 NeoFlow）。
- 不做跨系统事务或 exactly-once 副作用承诺；全链路至少一次 + 接收方幂等收敛。
- 不内置特定 MQ/云厂商 SDK；只定义端口契约与适配器边界。
- 未在契约 12.2 定义的控制指令；不实现多租户治理与跨节点消费者组。
- 不改变 1.x 公开结构、默认配置与性能路径；不默认开启持久化事件。

## 3. 现状与复用边界

（骨架占位，开工前按代码复核补全，参考投递语义设计 1.1 节）

| 能力 | 当前状态（1.12 基线） | 2.0 缺口 / 处理 |
| :--- | :--- | :--- |
| 任务提交原子性 | SQLite/Redis 单事务完成创建 + 入队 | 外部消息与本地存储不能同事务，需收件箱 + ACK 时机定义 |
| 事件持久化 | 可选 EventStore（默认关闭），消费者位点与死信已有 | 缺外部 Publisher、按目标 Delivery State（不复用本地位点） |
| 实时通道 | EventBus 进程内尽力而为 | 不承担可靠上报事实来源 |
| 执行互斥 | 任务锁 + fence，终态写入带 fence 校验 | 跨节点还依赖控制面放置或共享锁；终端写入仍须 fence 校验 |
| 节点信息 | `NodeManager` / `HeartbeatManager` + 自由 metadata | 缺版本化能力/资源 schema 与传输无关注册端口 |
| 存储后端 | Memory / SQLite / Redis 三后端 | 新增出站 Delivery State 等仓储端口与三后端实现 |
| 扩展点 | `neotask.executors`、`executor_options` 等 | 2.0 端口是否需核心钩子由 C1 评审确定，优先独立包/可选模块 |

## 4. 设计（C 项骨架，对齐设计文档 S0–S5）

### C1：契约定稿、端口接口与 no-op 实现（S0）

- 冻结执行契约第 12 节与第 8 节相关字段；确定三端口抽象与 `schema_version` 策略。
- 端口接口草案（命名待定）：`TaskSource`/`TaskConsumer`、`EventSink`/`EventReporter`、
  `InstanceRegistry`；提供 no-op/内存实现用于测试与组合。
- 给出 2.0 配置入口草案（可选 extra、默认关闭、未启用不实例化任何组件）。
- 占位：错误码清单、信封字段表、接口签名、模块路径。

### C2：出站 `EventReporter` + Delivery State（S1）

- 依赖 EventStore（未启用时明确降级为尽力而为，不声称可靠）。
- 独立 Delivery State 状态机（`pending` / `inflight` / `acked` / `dead`）、租约、指数退避、
  4xx/5xx 分类、按目标隔离死信与重放、多目标发布。
- 首个适配器候选：HTTPS webhook（待确认，见第 8 节）；安全要求：TLS 校验、防 SSRF、凭证不入载荷。
- 占位：状态机表、存储 schema、配置项、指标名。

### C3：入站 `TaskConsumer` 收件箱与 ACK（S2）

- 接收事务：validate → persist(task + enqueue [+ `created`]) → ACK；崩溃窗口与重投查重。
- 重复收敛：`task_id` / `idempotency_key`；同键不同参数按幂等冲突；入站拒绝与入站死信分类。
- 长任务不占用消息租约；执行期仍由本地队列、重试与恢复负责。
- 首个适配器候选：Redis Stream（待确认，见第 8 节）；适配器边界只做传输与租约。
- 占位：收件流程、幂等冲突语义、死信分类、背压上限。

### C4：控制消息（S3）

- `control.cancel` / `control.pause` / `control.resume`：按 `message_id` 幂等；状态约束复用 1.x；
  `pause` 作用域（实例级/任务级）待确认。
- 控制消息先于任务到达的有界退避重试与控制死信；不预写 tombstone。
- 占位：消息类型表、合法状态、幂等与重试规则。

### C5：`InstanceRegistry` 能力/资源/用量与 `sandbox_support`（S4）

- 启动注册 + 周期心跳；静态 `capabilities`、动态 `resources`（带单位、采样时间、TTL）、
  `status` 取值沿用 1.x `NodeStatus`；`sandbox_support` 按契约 12.7 上报。
- 与 Shared Contracts `runtime-registration` 字段对齐；注册失败退避重试，不影响本地执行。
- 占位：载荷 schema 引用、采样与 TTL 配置、能力来源（executor/任务能力/伴随组件）。

### C6：混合传输、可观测性、混沌、文档与示例（S5）

- 三端口混合传输集成示例；单端口故障降级矩阵验证。
- 指标与结构化日志（带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id`）；
  不记录凭证与宿主路径。
- 文档与示例收口（见第 11 节）；2.0 升级指南与 1.x 兼容声明。

## 5. 契约与错误码变更（待定稿）

- 变更入口：先改 [neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节并
  同步第 8 节/沙箱字段，再写实现；本计划与设计文档冲突以契约定稿为准并回写。
- 错误码：契约 12.2 声明“稳定错误码在 2.0 定稿时补充”，本骨架不预造码值；C1 产出：
  - 入站拒绝 / 入站死信分类错误码：TBD
  - 出站投递/目标错误分类：TBD
  - 注册与能力校验错误码：TBD
  - 沙箱相关错误码沿用契约 12.7 既有列表
- 版本兼容：新增字段可选、接收方忽略未知字段；破坏性变更提升 `schema_version` 并至少兼容一个 minor。

## 6. 配置与开关（占位）

- 2.0 入口形态（独立命名空间/可选子包/extras 名称）：TBD（C1 评审）。
- 默认关闭；未启用时零行为变化、零额外循环/连接/线程。
- 三端口配置：传输、目标地址、重试/死信上限、心跳间隔、资源采样间隔、批大小：TBD（见第 8 节）。

## 7. 存储与迁移（占位）

- 新增仓储端口：`OutboundDeliveryRepository`（必需）与 `InboundReceiptRepository`（可选，视传输
  是否自带位点），三后端实现；SQLite 启动自动建表/补列，Redis 独立键族 + 原子更新。
- 保留与清理：`ACKED` 保留至去重窗口结束；`DEAD` 可查询/重放；清理不得删除 `PENDING`/`INFLIGHT`；
  所有队列与表有界，容量不足背压或拒绝。
- 无 1.x 数据迁移；2.0 新增表/键族不污染 1.x；回退 1.x 时忽略即可：TBD 验证。

## 8. 待评审关键决策（继承设计文档第十四节，待与 NeoFlow 联调收口）

| 编号 | 决策点 | 当前建议 | 结论 |
| :--- | :--- | :--- | :--- |
| D1 | ACK 时机 | 先持久化接收再 ACK（修正契约 12.2 草案） | 待定 |
| D2 | 入站首个适配器 | Redis Stream 优先 | 待定 |
| D3 | 出站首个适配器 | HTTPS webhook 优先 | 待定 |
| D4 | 控制消息早到 | 有界重试 + 控制死信，不预写 tombstone | 待定 |
| D5 | 沙箱事件持久化 | 伴随组件独立流 | 待定 |
| D6 | `task.reclaimed` 持久化 | 是否在 2.0 前纳入 EventStore | 待定 |
| D7 | 多进程转发租约 | 复用 1.7.1 锁 + fence，或目标侧幂等 | 待定 |
| D8 | 多节点部署要求 | 共享 Redis；SQLite 明确单节点 | 待定 |
| D9 | `pause` 作用域 | 实例级 | 待定 |
| D10 | 批量与压缩 | 出站默认批大小、刷新间隔、是否压缩 | 待定 |
| D11 | assignment generation | 字段名与语义（`assignment_id` / `assignment_generation`） | 待定 |

## 9. 测试与验收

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

1. C1–C6 完成，契约第 12 节定稿并同步实现；第 8 节决策全部有结论并记录。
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

- `docs/neotask-execution-contract.md`：第 12 节定稿、第 8 节/错误码关联项。
- `docs/neotask-v2.0-delivery-semantics-design.md`：按契约定稿回写。
- `docs/neotask-roadmap.md`：版本表与 v2.0 状态、章节更新。
- `README.md` / `README_zh.md`：2.0 能力、可选安装与 1.x 兼容声明。
- `docs/agent-embedding.md`、`docs/ARCHITECTURE.md`、`AGENTS.md` / `CLAUDE.md`、
  `.agents` / `.claude` skills、`examples/readme.txt` 与新增编号示例。
