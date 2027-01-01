# NeoTask 2.0.0 发布说明

> 正式版本（GA）：2.0.0 在 2.0.0rc1 的基础上合入 1.x（1.15.1）全部底层能力与修复，core 与 1.15.1 基线对齐。
> `pip install neotask` 默认解析到 2.0.0；仍使用 1.x 维护线请固定 `pip install "neotask>=1.14,<2"`。

- 版本对比：https://github.com/neopen/neotask/compare/v2.0.0rc1...v2.0.0
- 分支：`releases/release_2.x`
- 许可证：Apache-2.0
- Python 要求：>= 3.10（本地验证 3.13；CI 覆盖 3.10 / 3.13）

NeoTask 2.0.0 是 2.x 线的首个正式版本，核心主题是**可选 NeoFlow 执行面接入 + 完整继承 1.x 本地数字员工底座**：在 2.0.0rc1 的 `neotask.flow` 四端口与任务级 `PAUSED` 基础上，core 已合并 `releases/release_1.x`（1.15.1）基线，包含 v1.14 / v1.15 / v1.15.1 的全部能力与修复。未调用 `FlowIntegration.attach()` 时不会导入 `neotask.flow`，也没有额外后台循环或连接。

## 亮点

- **2.x 独有能力（延续 rc1）**：可选子包 `neotask.flow`（任务入站、事件出站、实例注册与执行协调四端口，Redis Streams / HTTPS Webhook 适配器、多目标出站与至少一次投递）与任务级 `PAUSED`（运行中/待调度/等待中任务暂停、从最近检查点恢复续跑）。
- **完整继承 1.x（1.15.1）基线**：Blackboard 端口化与三后端、Session 维度查询与成本聚合、Evals 评估上报与汇总、checkpoint 历史版本读取与带原因回退、只读 Analytics 质量报表与 `neotask analytics` CLI、SQLite 可选组提交、链级/父子/Session 预算作用域、HITL 等待元数据、Agent 身份元数据、MCP/向量记忆 extras、`TaskEngine` 异步上下文管理与持久化 `task.cost_reported` 事件。
- **安全与正确性修复**：Webhook 出站拦截 CGNAT（`100.64.0.0/10`，含云元数据 `100.100.100.200`）等非全局地址；计数器即时记账与重启校正；提交参数（data 必须为字符串键 JSON 对象、ttl 必须为正整数且 ≤ 64 位有符号整型）；`submit_chain` / `TaskEngine.submit_batch` 先整体校验再创建；`wait_for_result` 结构化异常；SQLite 事务取消回滚；WebUI 写请求先读体防连接重置；只读 CLI 不新建空库。
- **契约与兼容**：1.x 与 2.x 共用 HelpenX Shared Contracts `0.4.0`；构建期拉取校验并内嵌契约包，安装后 `load_contract_bundle()` 可离线使用；2.x 适配层支持 `PAUSED` 映射。

## 相对 2.0.0rc1 的新增能力（1.x 基线并入 2.0 core）

### 1. 共享上下文与 Session 维度

- Blackboard 端口化（`BlackboardStore`）与 Memory / SQLite / Redis 三后端（extras `neotask[memory-redis]`、`neotask[memory-sqlite]`），支持 `task:` / `group:` / `session:` 命名空间、TTL 与 `max_entries` LRU 淘汰。
- 任务可选 `session_id`（≤ 128 字符），支持 `list_tasks(session_id=...)`、`TaskQuery(session_id=...)`、`get_cost_summary(session_id=...)` 与会话预算作用域。

### 2. 评估、回退与质量报表

- Evals：`report_evaluation()` / `get_evaluation_summary()` 读写链路，结果视图与 `explain_task` 展示，`task.evaluation_reported` 事件；分数不解释、不参与调度。
- Checkpoint 历史与回退：`load_checkpoint(version=...)` / `list_checkpoints()` / `rollback_checkpoint(version, reason, delay)`，截断更高版本并注入回退原因；终态任务可回退重跑，非终态（含 `PAUSED`）拒绝回退。
- 只读 Analytics：`neotask analytics` CLI 与 `neotask.contrib.analytics.build_quality_report`，按 task_type / session / group 聚合成功率、重试率与 token 成本（含冷启动样本阈值）；`task.cost_reported` 随成本写入同事务持久化。

### 3. 预算、HITL 与智能体身份

- 预算作用域继承：`submit_chain(..., chain_max_cost=..., chain_max_tokens=...)`、父子任务预算锚点继承、`session_budgets` 配置（`TaskPoolConfig` / `SchedulerConfig` / `EngineConfig`），超限以 `BUDGET_EXCEEDED` 失败并体现在 `explain_task` 的 `budget_scope`。
- HITL：`wait_for_signal(..., waiting_reason=..., prompt=...)` 等待元数据写入 `__signal__` / `task.waiting` 事件；同名信号连续等待与历史重放。
- Agent 身份：可选 `agent_id` / `agent_version` 字段、查询过滤、`explain_task` 与契约适配器映射；不做能力匹配。

### 4. 存储、适配与扩展

- SQLite 可选组提交（`sqlite_group_commit`，默认关闭）：批次失败整批回滚并按序逐条重放。
- MCP 工具适配（`neotask[mcp]`）：`McpToolExecutor` / `submit_mcp_tool[_async]`，进度回调转为 `task.progress`，`isError` 映射为业务失败 `mcp_tool_error`。
- 向量记忆（`neotask[vector-pg]`）：`VectorMemoryStore` 端口、`InMemoryVectorStore` 与 `PgVectorMemoryStore`（惰性建表）。
- `TaskEngine` 支持异步上下文管理；契约嵌入式提交支持透传任务预算。

## 问题修复

### 2.x 专项与合并修复

- **flow:** Webhook 出站 SSRF 防护改用 `is_global` 语义，拦截 CGNAT 与云元数据等非全局地址（含 IPv4 映射、NAT64、6to4 与 DNS 多地址混合结果）。
- **task:** 修复合并 1.x 后 `TaskStatus.from_value("paused")` 被拒绝的问题，2.x 正常还原 `PAUSED`。
- **test:** 稳定 MCP 进度事件断言（轮询等待事件消费）；修复合并后 `test_submission_guard` 缩进与断言。
- **ci/docs:** `release_2.x` 移除仅 1.x 维护线使用的 `release-please-1x` 工作流；CI / PyPI 构建在契约站点不可用时回退到 GitHub Release 归档（固定 SHA-256 校验）；路线图与 CONTRIBUTING 同步 1.15.1 基线与 2.x 发布说明。

### 随 1.x 基线并入的修复（v1.14 / v1.15 / v1.15.1）

- 计数器：内部计数器在 emit 内同步记账；已取消任务删除/重试扣减 cancelled；重启后以存储口径校正（含 `paused_count`）。
- 提交校验：data 必须为字符串键 JSON 对象；ttl 必须为正整数且 ≤ 2⁶³−1；`submit_chain` 与 `TaskEngine.submit_batch` 先整体校验。
- 等待：`wait_for_result` 失败与取消抛出结构化 `TaskFailedError` / `TaskCancelledError`。
- 存储：SQLite 取消 BEGIN 已开启时回滚；建连 PRAGMA 竞态修复；SQLite 组提交。
- WebUI：写请求先读完请求体再拒绝，避免连接重置。
- CLI：只读命令拒绝不存在的 SQLite 路径且不新建空库。
- 日志与回收：关闭单机内存池无关回收告警、预算失败矛盾日志与停机摘要误导。
- 流式关闭：`NEOTASK` 流关闭改为事件循环内直接 aclose。

## 兼容与升级

- **默认安装切换**：2.0.0 为最新正式版本，`pip install neotask` 默认解析到 2.0.0；1.x 维护线固定 `pip install "neotask>=1.14,<2"`。
- **从 2.0.0rc1 升级**：`pip install -U "neotask>=2,<3"`（或 `neotask[flow]` / `neotask[full]`），无数据迁移。
- **从 1.x 升级**：core 能力向后兼容，新增能力均为可选字段/配置/API；`PAUSED` 与 `neotask.flow` 为 2.x 增量能力，FlowIntegration 仅支持 `TaskPool` / `TaskScheduler`（`TaskEngine` 不在 2.0 接入范围）。
- **回退到 1.x**：2.0 未修改 1.x 核心表结构，新增 flow 表与 Redis 键族会被 1.x 忽略；回退前需排空或迁移处于 `PAUSED` 状态及 flow 执行中的任务，1.x 不会接管这类任务。
- **契约**：1.x 与 2.x 共用 Shared Contracts `0.4.0`；2.x 可读取 1.x 任务/结果/事件，2.x 非 `PAUSED`、非 flow 数据可被 1.x 读取，1.x 仍明确拒绝读取 `PAUSED`。

## 安装

```bash
# 默认安装（解析到 2.0.0）
pip install -U neotask

# 约束 2.x 版本线
pip install "neotask>=2,<3"

# 安装 NeoFlow 执行面接入 / 完整扩展
pip install "neotask[flow]>=2,<3"
pip install "neotask[full]>=2,<3"

# 可选扩展
pip install "neotask[memory-redis]>=2,<3" "neotask[memory-sqlite]>=2,<3"
pip install "neotask[mcp]>=2,<3" "neotask[vector-pg]>=2,<3"
```

## 已知边界

- DAG 拆解、任务下发、放置策略与状态推进属于 NeoFlow 控制面，不在 NeoTask 内置。
- 全链路采用至少一次语义，不承诺 exactly-once；重复由 `event_id` / `task_id` / 状态机幂等收敛。
- SQLite 仅支持单节点执行与单写入者；多节点共享执行需要 Redis；Redis Streams 适配器需要 Redis 7+。
- 沙箱策略当前 fail-closed，沙箱能力由可选伴随组件 `neotask-sandbox` 提供。
- Webhook `Content-Encoding: gzip` 协商在 2.0.0 默认不开启。
- 入站不支持 Memory 后端；出站必须启用持久化事件。
- `neotask[full]` 不含 `mcp` 与 `vector-pg`（按需单独安装）。

## 本地验证

- Python 3.13 源码测试（合并 1.15.1 后）：`tests/unit` 1920 passed / 25 skipped；`tests/integration` 167 passed / 7 skipped；`tests/distributed` 112 passed；`tests/test_*.py` + `tests/chaos` 110 passed。
- 非 editable wheel 实装（新环境 `pip install --force-reinstall --no-deps neotask-2.0.0rc1-py3-none-any.whl` 重建后，版本号提升为 2.0.0 的发布产物另行冒烟）：
  - 2.x 新探针 60/60：版本/导出/内嵌契约包、`PAUSED` 状态机边界（运行/待调度/等待/取消/并发暂停）、SQLite+Redis 重启恢复、session 预算+Blackboard+Evals+Agent 身份+成本聚合组合、checkpoint 回退边界、Flow `task.submit` + `control.pause/resume` + 出站事件 + ACK 闭环、Webhook SSRF 11 类地址与 DNS 混合解析。
  - 1.x 基线实装套件：`integration_114` 69/69、`probe_p2` 106/106、`probe_1151` 34/34、`run_all` 51/51、`fulltest_combo` 347/347、`fulltest_ux` 100/100、`fulltest_perf` 全 8 组完成、示例 37–42 全部通过。
- 环境限制：本机隔离 Redis 为 3.2（不支持 Streams），`test_flow_redis_delivery` 中 Redis Streams 用例按环境跳过；真实 NeoFlow 0.3 联调记录沿用 2.0.0rc1（2026-12-22，5 例通过，见 [联调说明](./neotask-v2.0-neoflow-integration.md)）。
- 发布后仍需完成 GitHub Actions Python 3.10 / 3.13 CI 与 PyPI 实装验收（`pip install -U neotask` 解析到 2.0.0、离线 `load_contract_bundle()`、`neotask[flow]` 导入与基础任务提交）。

## 文档与示例

- 升级指南：https://task.helpenx.com/docs/v2.0/flow-upgrade-guide
- 端口协议与错误码：https://task.helpenx.com/docs/v2.0/flow-ports-and-errors
- NeoFlow 联调说明：https://task.helpenx.com/docs/v2.0/neoflow-integration
- HelpenX 共享契约适配层：https://task.helpenx.com/docs/v2.0/helpenx-contract-adapter/
- 示例：`examples/40_flow_mixed_transport.py`、`41_flow_port_resilience.py`、`42_verify_reflect_recipe.py`（1.x 配方同源示例为 `40_verify_reflect_recipe.py`）
