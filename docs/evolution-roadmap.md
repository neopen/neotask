# NeoTask 演进路线：1.x 本地能力与 2.x 执行面接入

> **基线（2027-01-01）**：NeoTask `1.15.1`（`main` 与 `releases/release_1.x` 维护线）、`2.0.0rc1`（`releases/release_2.x`，core 已合并 1.15.1 基线）、HelpenX Shared Contracts `0.4.0`、NeoFlow `v0.3.1`
> **关联文档**：[版本演进规划](./neotask-roadmap.md)、[执行契约](./neotask-execution-contract.md)、[沙箱实施计划](./neotask-sandbox-plan.md)、NeoFlow 演进路线（`neoflow/docs/evolution-roadmap.md`）、数字员工能力分析（helpenx 仓库 `NeoFlow与NeoTask数字员工能力嵌入路线图.md`）
> **定位**：规划文档，不改变已发布版本号；契约字段名均为示意，跨面字段须先走 contracts 仓库评审。

---

## 0. 原则与判定标准

一个功能适合放进 **1.x 线（v1.14）**，必须同时满足：

1. **独立服务 1.x SDK 使用者**：不依赖 NeoFlow / `neotask.flow` / 2.x 专属能力（如任务级 `PAUSED`）。
2. **不扩张单节点边界**：不做 DAG / 多父 fan-in、跨节点调度、多租户治理、跨进程共享限流。
3. **不把领域语义或工具协议塞进核心**：不内置 rubric、verify 提示词、function-calling / tool schema。
4. **不改写 1.x 线协议**：`task/event` 线协议冻结，新增字段必须可选增量并走执行契约评审。
5. **2.x core 可直接继承**：同一实现要能被 2.x 复用，避免两条线分叉。

**去向判定**：跨任务/跨节点/控制面相关 → 2.x `neotask.flow` 或 NeoFlow；隔离运行时 → 伴随包 `neotask-sandbox`；可选协议适配 → extras（如 `neotask[mcp]`）。

---

## 1. 版本线与发布治理

| 线 | 定位 | 当前 | 新功能 |
|---|---|---|---|
| 1.x（`main` → `release_1.x`） | 独立本地执行 SDK | 1.15.1（`main` 与维护线） | v1.14 / v1.15 新功能 minor 已发布（2026-12-27 / 2026-12-31）；后续新功能另立 minor 计划 |
| 2.x（`releases/release_2.x`） | 1.x + 可选 `neotask[flow]` + `PAUSED` | 2.0.0rc1（core 已合并 1.15.1 基线） | flow 侧对齐 NeoFlow 窗口（§3）；core 通过合并 `releases/release_1.x` 与 1.x 保持同步 |
| `neotask-sandbox` | 可选伴随组件，独立版本线 | 1.0 规划中 | 沙箱资源核心 / 池化（§4） |
| extras | 协议/存储适配 | `redis/monitor/ui/metrics/flow`、`memory-redis/memory-sqlite`、`mcp`、`vector-pg` | `full` 不含 `mcp` / `vector-pg`（各自按需安装） |

**v1.14 / v1.15 发布治理（已完成）**：

- 1.14.0 从 `main` 发布（2026-12-27，tag `v1.14.0`）并回流 `releases/release_1.x`；1.15.0 / 1.15.1 在主分支与维护线发布（2026-12-31），`release_1.x` 维护 `always-bump-patch` 补丁线；
- [CONTRIBUTING.md](../CONTRIBUTING.md)「维护线发布（1.x）」已同步当前基线（1.15.x）与 2.x 手动发布流程；
- 1.14 / 1.15 与 2.x core 共享同一实现：2.0 core 已合并 1.15.1 基线（`PAUSED`、`neotask.flow` 为 2.x 专属），不重复造第二套。

---

## 2. v1.14 候选范围（1.x 本地数字员工底座，已交付）

> **状态（2027-01-01）**：本节 P0 / P1 / P2 已随 v1.14.0 / v1.15.0 / v1.15.1 全部交付，并随 `release_1.x` 合并进入 2.0 core；以下保留为能力基线与判定依据。

### 2.1 P0

| 功能 | 要点 | 落点 / 形态 | 验收 |
|---|---|---|---|
| **Blackboard 端口化 + 外部后端** | 1.1 Blackboard 仅 Memory 后端（SQLite/Redis 抛 `UnsupportedFeatureError`）；抽 `BlackboardPort`，打通 `TaskPool` / `TaskScheduler` 注入路径；提供 `neotask[memory-redis]`、`neotask[memory-sqlite]`（`memory-pg` 可选） | `storage` 端口 + extras；保持 `context_set/get/delete[_async]` 与 TTL 语义 | 三后端读写/TTL/并发一致；跨进程（Redis）共享可见；Memory 回退不变 |
| **Blackboard 隔离与淘汰原语** | 命名空间（task / group / session）、`max_entries` 与淘汰策略、并发写语义；1.x 无租户鉴权，以 scope 隔离 | 随 BlackboardPort 一期定义 | 不同 scope 互不可见；上限生效；文档给出容量建议 |
| **Session 维度原语** | 数字员工按会话组织任务；1.x 现只有 task / parent / group。新增可选 `session_id`，支持按 session 查询与聚合（`list_tasks`、`get_cost_summary` 等） | 任务字段 + 查询索引 + 聚合 API；线协议可选增量（先改 [执行契约](./neotask-execution-contract.md)） | 可按 session 列出任务与成本；旧任务无 session 行为不变 |
| **SQLite C4b 写批处理 / group commit** | v1.12 剖析理论吞吐提升 39–41%，已留“另立计划评审” | 核心写路径，不改变语义与线协议 | 基准达标、三后端语义回归通过 |

### 2.2 P1

| 功能 | 要点 | 落点 / 形态 |
|---|---|---|
| **Evals 写读链路** | 与 `report_cost` / `get_cost_summary` 对称：`report_evaluation(...)`（score / labels / evaluator 标识）、`get_evaluation_summary()`、可选结果字段 + 事件透传 + `explain_task` 展示；不解释分数、不参与调度 | core 可选字段 + API + 事件（增量契约评审） |
| **只读 Analytics / 本地质量报表** | 消费 Durable Events / Outbox，按 `task_type` / `session` / `group` 聚合成功率、重试率、token 成本；设冷启动样本量下限；只读、不碰调度 | extras `neotask[analytics]` 或 CLI 报表；`contrib/` 现仅 `prometheus.py` |
| **验证 / 反思配方** | `@with_verifier` 用 `submit_chain` + checkpoint + `NonRetryableError` / `report_failure(retryable=)` 组合；不新增 core API | 文档 + `examples/`（对齐 v1.13 C4 实践） |
| **Checkpoint 历史版本读取 / 回退** | 仓储已有 `load(task_id, version)`，公开 `load_checkpoint()` 只读最新版；补按版本读取 / 列出，resume 可附带回退原因，支撑 verify 回退循环 | core 公开 API；仍是任务级、不跨节点 |

### 2.3 P2（已随 v1.15.0 发布）

| 功能 | 说明 |
|---|---|
| 向量记忆后端 | `neotask[vector-pg]` extra：`contrib.vector_memory` 端口、内存后端与 Postgres/pgvector 后端；不进 core |
| HITL 等待请求元数据 | 可选 `waiting_reason` / `prompt` 随任务/事件记录，供 1.x 操作台展示；deadline 复用 `waiting_timeout`，不含审批状态机（v1.15.0 已实现） |
| Agent 身份元数据 | 可选 `agent_id` / `agent_version` 字段与查询维度，与 2.x flow 映射对齐；不做能力匹配（v1.15.0 已实现） |
| 链级 / Session 预算继承 | `submit_chain` 的 `chain_max_cost` / `chain_max_tokens`、父任务预算锚点继承、`session_budgets` 配置、三后端作用域聚合与 `explain_task` 可选 `budget_scope`（v1.15.0 已实现） |
| MCP 工具适配 | extras `neotask[mcp]`：`contrib.mcp` 执行器与提交助手、进度/错误重试映射；不进 core（规则 7：不内置 tool schema，v1.15.0 已实现） |

---

## 3. 2.x `neotask.flow` 与 NeoFlow 窗口对齐

1.x 新功能不涉及 `neotask.flow`；跨面能力统一落在 2.x（与 NeoFlow 演进路线同步）：

| 窗口 | NeoFlow（控制面） | NeoTask 2.x（`neotask.flow`） |
|---|---|---|
| 现在 | v0.3.x 已发布 | `2.0.0` 从 rc1 转正；保持“不挂 `FlowIntegration` 零开销” |
| v0.4（Phase 27） | 沙箱执行面闭环（指标 / 恢复保持 / 跨面 E2E） | 沙箱桥接：检测 `neotask[sandbox]`、注册 `sandbox_support`、接受带 `sandbox_policy` 的 Assignment、回传 `sandbox_attestation`；未安装保持 `SANDBOX_UNAVAILABLE` 拒绝（当前 [protocol.py:497](../src/neotask/flow/protocol.py) 直接拒绝） |
| v0.5 | human-interaction + `SIGNAL`、`on_failure` | flow inbound 支持 `SIGNAL`；WAITING / signal 状态出站上报 |
| v0.9 | 预算 / 配额维度 | contract `budget` 映射为任务级 `max_cost` / `max_tokens` 并上报费用 |
| v1.0 | Evals 只读投影 | `evaluation` 结果按契约上报（契约 schema 评审后） |

> 2.x core 已合并 1.15.1 基线（BlackboardPort、Session、Evals、checkpoint 历史/回退、只读 Analytics、C4b、预算作用域、HITL 元数据、Agent 身份、MCP/向量 extras）；后续 1.x 修复继续通过 `releases/release_1.x` → `releases/release_2.x` 合并同步，不重复实现。

---

## 4. 伴随组件 `neotask-sandbox`

- **1.0（对齐 NeoFlow v0.4 / Phase 27）**：Sandbox / Workspace / Execution / Lease 资源核心、OCI 与进程 Adapter、策略强制、证明与能力上报、仓储与启动对账；详见 [沙箱实施计划](./neotask-sandbox-plan.md)。
- **1.1（后续）**：池化预热、共享租约、Workspace 快照、Execution 公共 API。
- 依赖 core 1.8 执行扩展点，独立版本线，不占用 1.x / 2.x core minor；1.x 用户通过 `pip install "neotask[sandbox]"` 使用。

---

## 5. 明确不放进 NeoTask 的

- 多父 fan-in / DAG、工作流推进、跨节点调度、`PAUSED` 控制面状态 → NeoFlow / 2.x flow；
- 跨进程共享速率限制、全局配额、租户鉴权、审计 → NeoFlow v0.9；
- 沙箱运行时进 core、Handler-in-sandbox（`neotask-sandbox` 1.0 不做）→ 伴随包后续评估；
- rubric、verify 提示词、记忆摘要策略、降级文案等**领域判断** → 各自智能体；
- function-calling / tool schema 进 core → 不做。

---

## 6. v1.14 依赖与退出门槛

- **依赖**：线协议增量评审（`session_id`、`evaluation` 等可选字段）；1.x minor 发布流程调整（§1）；2.x core 同步路径确认。
- **退出门槛**：BlackboardPort 三后端（Memory/SQLite/Redis）与 TTL/scope/上限测试通过；Session 查询与聚合可用且旧任务兼容；C4b 基准达标；Evals 写读链路与事件透传通过；文档（README / 路线图 / 执行契约）同步；无 mock 实现冒充。

---

## 7. 文档维护

- 完成项回填 [版本演进规划](./neotask-roadmap.md) 版本总览与 [README](../README.md) / [README_zh](../README_zh.md) 路线图；跨面消息变更先改 [执行契约](./neotask-execution-contract.md) 再改实现。
- 版本号与发布节奏以官网 roadmap 为准；本文件只描述 1.x / 2.x 能力归属与顺序。
