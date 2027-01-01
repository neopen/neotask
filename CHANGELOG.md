# Changelog

所有重要的项目更改都将记录在此文件中。

格式基于 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/)，
本项目遵循 [语义化版本](https://semver.org/lang/zh-CN/)。


## [2.0.0](https://github.com/neopen/neotask/compare/v2.0.0rc1...v2.0.0) (2027-01-01)

> 正式版本（GA）：2.0.0 在 2.0.0rc1 的可选 NeoFlow 执行面接入与任务级 `PAUSED` 基础上，合入 1.x 的 v1.14 / v1.15 / v1.15.1 全部底层能力与修复，core 与 1.15.1 基线对齐。`pip install neotask` 默认解析到 2.0.0；仍使用 1.x 维护线请固定 `pip install "neotask>=1.14,<2"`。

### Features (新功能)

* **2.0 core 继承 1.x（1.15.1）基线能力**：将 `releases/release_1.x` 合并进 `releases/release_2.x`，包含 Blackboard 端口化与 Memory/SQLite/Redis 三后端、Session 维度查询与成本聚合、Evals 评估上报与汇总、checkpoint 历史版本读取与带原因回退、只读 Analytics 质量报表与 `neotask analytics` CLI、SQLite 可选组提交、链级/父子/Session 预算作用域继承、HITL 等待元数据（`waiting_reason` / `prompt`）、Agent 身份元数据（`agent_id` / `agent_version`）、MCP 工具适配（`neotask[mcp]`）、向量记忆（`neotask[vector-pg]`）、`TaskEngine` 异步上下文管理、持久化 `task.cost_reported` 事件与契约预算透传
* **2.x 独有能力保持不变**：`TaskStatus.PAUSED` 与任务级暂停/恢复（`pause_task` / `resume_task`，恢复时注入最近检查点）、可选 `neotask.flow` 执行面子包（四端口、Redis Streams 与 HTTPS Webhook 适配器、多目标出站、实例注册与执行协调主动端口、可观测性与示例 40/41）
* **示例与文档编号对齐**：1.x 验证 / 反思配方示例在 2.x 为 `examples/42_verify_reflect_recipe.py`（40/41 为 2.x Flow 示例）；文档补充 2.0 core 继承 1.15.1 基线说明

### Bug Fixes (问题修复)

* **flow:** Webhook 出站拦截 CGNAT（`100.64.0.0/10`，含云元数据 `100.100.100.200`）等非全局地址，修复 SSRF 绕过
* **counter:** 内部计数器在 emit 内同步记账消除统计滞后；已取消任务的删除/重试正确扣减 cancelled 计数；重启后以存储口径校正计数器（含 `paused_count`）
* **submit:** 统一校验任务 data 为字符串键的 JSON 对象且 ttl 为正整数（上限 64 位有符号整型）；`submit_chain` 与 `TaskEngine.submit_batch` 先整体校验再创建，无半条链/半批任务
* **wait:** `wait_for_result` 失败与取消抛出结构化 `TaskFailedError` / `TaskCancelledError`
* **sqlite:** 取消 BEGIN 已开启时回滚事务，避免连接被污染
* **webui:** 拒绝写请求前读完请求体，避免缺 token / 非法 Content-Type 时连接被重置
* **cli:** 只读命令拒绝不存在的 SQLite 路径且不新建空库
* **reclaimer:** 单机内存池关闭无节点视图的 timeout/orphan 回收告警
* **task:** `TaskStatus.from_value` 在 2.x 正确解析 `paused`（合并 1.x 时保留 2.x 语义）
* **test/ci/docs:** 稳定 MCP 进度事件断言；`release_2.x` 移除仅 1.x 维护线使用的 `release-please-1x` 工作流，CI/发布工作流采用契约站点不可用时回退 GitHub Release 归档；路线图与 CONTRIBUTING 同步 1.15.1 基线

### Compatibility (兼容性)

* 1.x 与 2.x 共用 Shared Contracts `0.4.0` 基线；2.x 可读取 1.x 任务/结果/事件，2.x 非 `PAUSED`、非 flow 数据可被 1.x 读取，1.x 仍明确拒绝读取 `PAUSED`
* 安装约束：1.x 维护线固定 `neotask>=1.14,<2`，2.x 固定 `neotask>=2,<3`（2.0.0 为当前默认 `pip install neotask` 目标）
* 从 2.0.0rc1 升级：直接 `pip install -U "neotask>=2,<3"`（或 `neotask[flow]`）；无数据迁移
* 从 1.x 升级：core 能力向后兼容；`PAUSED` 与 `neotask.flow` 为 2.x 增量能力，回退到 1.x 前需排空或迁移 `PAUSED` 状态及 flow 执行中的任务

## [2.0.0rc1](https://github.com/neopen/neotask/compare/v1.13.0...v2.0.0rc1) (2026-12-26)

> 预发布版本（RC）：`pip install neotask` 默认仍解析到 1.x；验证请使用 `pip install --pre "neotask>=2,<3"` 或 `pip install neotask==2.0.0rc1`。

### Features (新功能)

* 新增可选 `neotask.flow` 执行面子包与 `neotask[flow]` extra：通过 `FlowIntegration.attach()` 接入 NeoFlow 任务入站、事件出站、实例注册与执行协调主动端口；未启用时 1.x 路径零额外开销
* 入站 `TaskSource` / `TaskConsumer`：事务性收件与 ACK、按 `task_id` / `idempotency_key` 查重、控制消息幂等与早到重试、拒绝/死信分类；支持 NeoFlow `execution.assign` 与通用 `task.submit` 信封
* 出站 `EventSink` / `EventReporter`：基于 EventStore 的独立 Delivery State、至少一次投递、指数退避、按目标隔离死信与重放、多目标 `FlowConfig.extra_outbounds`；新增标准库 HTTPS `WebhookEventSink` / `WebhookInstanceRegistry`
* 实例注册与执行协调：`InstanceRegistry` 周期上报心跳、能力、资源与 `sandbox_support`；`ExecutionChannel` / `ExecutionReporter` 完成 Lease 续期、Checkpoint 上报与 Inventory 上报
* 任务级暂停/恢复：`TaskStatus.PAUSED`、`pause()` / `resume_from_pause()`、`pause_async()` / `resume_async()`，恢复时注入最近检查点并重新入队；`PAUSED` 任务继续参与 Lease 续期与 Inventory 上报
* 可观测性：`FlowIntegration.collect_metrics()` / `render_metrics()`、四端口 Prometheus 指标与携带上下文字段的结构化日志
* Shared Contracts 0.4.0 契约包构建期内嵌与运行期缓存、`load_contract_bundle()`；2.x 适配层支持 PAUSED 反向映射，并补充 1.x/2.x 跨版本兼容测试
* 新增混合传输与端口降级示例 `examples/40_flow_mixed_transport.py`、`examples/41_flow_port_resilience.py`

### Bug Fixes (问题修复)

* SQLite 事务取消时回滚，避免嵌套事务状态残留

### Documentation (文档更新)

* 新增 v2.0 升级指南、执行协调主动端口与任务级暂停/恢复说明、NeoFlow 联调说明与 1.x/2.x 兼容边界说明
* 适配层页面与 README 文档链接迁移至官网；补充契约包分发与版本线安装约束

### Tests (测试)

* 覆盖端口协议、Redis Streams 与 HTTPS Webhook 适配器、入站/出站/注册/执行协调、任务级暂停恢复、可观测性、混沌恢复、性能与示例实跑
* 真实 NeoFlow 0.3 联调覆盖成功闭环、取消控制、Lease 续期、Checkpoint/Inventory 上报与任务级 pause-resume

### Compatibility (兼容性)

* 1.x 用户无需升级；未调用 `FlowIntegration.attach()` 时不导入 `neotask.flow`，不创建额外循环或连接
* 1.x 与 2.x 共用 Shared Contracts `0.4.0` 基线；1.x 产生的任务、结果与事件可被 2.x 读取，2.x 非 `PAUSED`、非 flow 数据可被 1.x 读取；1.x 明确拒绝读取 `PAUSED`
* 安装约束：1.x 维护线固定 `neotask>=1.13,<2`，2.x 固定 `neotask>=2,<3`

## [1.15.1](https://github.com/neopen/neotask/compare/v1.15.0...v1.15.1) (2026-12-31)


### Bug Fixes (问题修复)

* **counter:** 内部计数器在 emit 内同步记账消除统计滞后 ([be65722](https://github.com/neopen/neotask/commit/be6572280d3732010f70228e65451045f1b7427f))
* **counter:** 已取消任务的删除/重试正确扣减 cancelled 计数 ([7fdc9f0](https://github.com/neopen/neotask/commit/7fdc9f0aac79b3785a19ad92124f31f8ddd754b3))
* **counter:** 重启后以存储口径校正事件计数器 ([966c59a](https://github.com/neopen/neotask/commit/966c59a3b798e87ad277c9870144cce6bf596ab1))
* **engine:** submit_batch 先整体校验全部条目再提交 ([af4309c](https://github.com/neopen/neotask/commit/af4309c63361d7e45f76014b528f8c3f151f9078))
* **sqlite:** 取消 BEGIN 已开启时回滚事务避免连接被污染 ([350f8d8](https://github.com/neopen/neotask/commit/350f8d8b74bbc07da25249406b8f1c2d2737e3e7))
* **submit:** 链式提交先整体校验全部步骤字段再创建任务 ([b87f315](https://github.com/neopen/neotask/commit/b87f3154be407b1e0d3ea080074d0ee4ef4f7a0b))
* **task_fields:** task data 必须为字符串键的 JSON 对象 ([e497694](https://github.com/neopen/neotask/commit/e497694afb9d7716e8fbcc99d8419a557a8ec702))
* **task_fields:** ttl 上限纳入 64 位有符号整型范围 ([ece2c7f](https://github.com/neopen/neotask/commit/ece2c7fc5143c35a8f88a4088152f5839a94ac31))
* **test:** MCP 进度事件断言等待事件队列消费 ([0334d30](https://github.com/neopen/neotask/commit/0334d307c8ce42567c207e5b0751ffa92103ccab))

## [1.15.0](https://github.com/neopen/neotask/compare/v1.14.0...v1.15.0) (2026-12-31)


### Features (新功能)

* **budget:** 支持链级、父子与 Session 预算作用域继承 ([f9c3071](https://github.com/neopen/neotask/commit/f9c30713959be897ed539931cc7a8e9231856b3d))
* **contracts:** 嵌入式提交支持透传任务预算 ([5d3ca86](https://github.com/neopen/neotask/commit/5d3ca869b3edd676c70c7f365a198a9b330a4507))
* **contrib:** 新增 MCP 工具适配与向量记忆 extras ([bd56648](https://github.com/neopen/neotask/commit/bd566480f66a7239d7490f5e99b7396eb5b99bfb))
* **engine:** 支持异步上下文管理并更新 FastAPI lifespan 示例 ([28920f2](https://github.com/neopen/neotask/commit/28920f21cd27d2699a42f0dd77dad72dfe971223))
* **hitl:** 等待信号支持等待原因与处理提示 ([83e5ba9](https://github.com/neopen/neotask/commit/83e5ba9f46aa8bbecc99df8caf1ce7f568f04eee))
* **identity:** 任务支持智能体身份元数据 ([72342f0](https://github.com/neopen/neotask/commit/72342f0208bc4cc8f10a29308e86435acec9a4c5))


### Bug Fixes (问题修复)

* **budget:** 作用域成本写入与汇总原子化防并发过度击杀 ([d241bc8](https://github.com/neopen/neotask/commit/d241bc8030c1cef765910d22bd51b01445843c9b))
* **budget:** 超长 session_id 作用域使用摘要避免超限 ([72dfa88](https://github.com/neopen/neotask/commit/72dfa88b6906e303ec880bacda74cca34acd2d1b))
* **budget:** 预算作用域清理归档台账与保留前缀边界 ([a7efd95](https://github.com/neopen/neotask/commit/a7efd951e313f59aaa1af573e3099987f3e54c99))
* **budget:** 预算超限任务的完成写入降级为调试日志 ([d0d4872](https://github.com/neopen/neotask/commit/d0d487244acf6700a7b5ae259c5f0ed3fadd6922))
* **chain:** 链级预算幂等并发提交复用同一作用域 ([dd21b5a](https://github.com/neopen/neotask/commit/dd21b5a1def6d177a2815f10c3ecee1e77c7a9ff))
* **ci:** 契约站点不可用时回退到 GitHub Release 归档 ([4141b98](https://github.com/neopen/neotask/commit/4141b98a9169f21d35457d35ce76c84b3bed3ec6))
* **cli:** 只读命令拒绝不存在的 SQLite 路径且不新建空库 ([1799d40](https://github.com/neopen/neotask/commit/1799d40f590d01c9f1bc12084a69ad37d2115268))
* **config:** session_budgets 拒绝非映射配置 ([e2df837](https://github.com/neopen/neotask/commit/e2df83726e2eda65e490c1844b1a83c0be749fb0))
* **cost:** 成本金额保留 4 位小数并拒绝非法上报 ([3264f5e](https://github.com/neopen/neotask/commit/3264f5ecac077ae1d3ecb98645f4eded73998a98))
* **events:** 外部循环注册持久化事件消费者归属任务池循环 ([7d085d0](https://github.com/neopen/neotask/commit/7d085d0940fd0666972798cad5d59c756d8cc220))
* **hitl:** 支持同名信号连续等待并重放历史 ([cb886c1](https://github.com/neopen/neotask/commit/cb886c1345ca1728842481ce68800d672c165019))
* **logging:** 消除单机回收告警、预算失败矛盾日志与停机摘要误导 ([5c4a213](https://github.com/neopen/neotask/commit/5c4a2130a4d55e7e32a0e3184496621abeb6e43d))
* **periodic:** 周期统计实时刷新并去除重复停机告警 ([f81d0fc](https://github.com/neopen/neotask/commit/f81d0fc6cb77c35c7cad4b0ab880556389c35d0c))
* **shutdown:** 修正未入队 pending 误报并给出任务 ID 处理提示 ([0d3fb7b](https://github.com/neopen/neotask/commit/0d3fb7b314c3158229dc91623e7d55b2e3bb0080))
* **sqlite:** 修复建连 PRAGMA 竞态并加固专用 I/O loop ([cf389f4](https://github.com/neopen/neotask/commit/cf389f4c99ea4d6b972223351715feac70b111ba))
* **stream:** 同步流关闭改为在事件循环直接 aclose ([f544771](https://github.com/neopen/neotask/commit/f54477174af55b36569d94462b2b500623971e7c))
* **submit:** 统一校验任务 data 为 JSON 对象且 ttl 为正整数 ([c146994](https://github.com/neopen/neotask/commit/c146994f0631415aaa4bf6077846f94c3905a03f))
* **vector:** PG 向量存储首次读写惰性建表 ([9dd9ed3](https://github.com/neopen/neotask/commit/9dd9ed3bb0d19c85f6990bb701e607ff67aee2f7))
* **wait:** wait_for_result 失败与取消抛出结构化异常 ([f41e6b0](https://github.com/neopen/neotask/commit/f41e6b0f33affe8878376b25e7c2f917ed1a0f2b))
* **webui:** 拒绝写请求前读完请求体避免 401 连接重置 ([3d35854](https://github.com/neopen/neotask/commit/3d35854992988f9829ca257b8cebe1074eb7eb67))
* **worker:** 预算类业务失败映射为 BUDGET_EXCEEDED ([1f571a1](https://github.com/neopen/neotask/commit/1f571a1d536561bfcef24c4b28adae7c9791dedc))

## [1.14.0](https://github.com/neopen/neotask/compare/v1.13.0...v1.14.0) (2026-12-27)


### Features (新功能)

* **analytics:** v1.14 新增只读本地质量报表与成本事件持久化 ([3592900](https://github.com/neopen/neotask/commit/3592900161d390ea6b9c19d5bf2ffc4a02b99f17))
* **blackboard:** v1.14 端口化并支持 Memory/SQLite/Redis 三后端 ([1f8e3e9](https://github.com/neopen/neotask/commit/1f8e3e9e201b3c28eeacd5350b361b307306e726))
* **checkpoint:** v1.14 新增历史版本读取与带原因回退 ([c139b38](https://github.com/neopen/neotask/commit/c139b38800396c82c4221cb86c09fb7d1208842d))
* **contracts:** 构建期同步 Shared Contracts 包并内嵌到 PyPI 发行包 ([27b1c00](https://github.com/neopen/neotask/commit/27b1c00175115cfba1b4cf698f83e3d1950575c9))
* **evals:** v1.14 新增评估上报与汇总读写链路 ([b9344be](https://github.com/neopen/neotask/commit/b9344be02e9dbc119fa7ef5bd010cd95c46dbebb))
* **session:** v1.14 新增 session_id 维度查询与成本聚合 ([491d9b5](https://github.com/neopen/neotask/commit/491d9b52d5cc8a94aafeb7fbbc3653e938c12583))


### Bug Fixes (问题修复)

* **compat:** 1.x 明确拒绝 PAUSED 并补充跨版本兼容测试 ([05d739e](https://github.com/neopen/neotask/commit/05d739e8618eff961700a1c24aa295b38a2ef3bf))
* **examples:** 修正 wait_all 结果视图用法匹配列表契约 ([33e5fb6](https://github.com/neopen/neotask/commit/33e5fb6406b32c74d024f38aa7eb76cacd90b6f2))
* **redis:** 使用阻塞连接池避免高并发下立即报连接池耗尽 ([9f85b61](https://github.com/neopen/neotask/commit/9f85b619eecdb0c55df6a5b5ff6122bf15c07df5))


### Performance Improvements (性能优化)

* **sqlite:** v1.14 C4b 实现可选组提交写批处理 ([f65590a](https://github.com/neopen/neotask/commit/f65590a7874c2bebfd12a99018db5fd60293fddf))

## [1.13.1](https://github.com/neopen/neotask/compare/v1.13.0...v1.13.1) (2026-12-27)


### Features (新功能)

* **contracts:** 构建期同步 Shared Contracts 包并内嵌到 PyPI 发行包 ([3e2f60d](https://github.com/neopen/neotask/commit/3e2f60d4befb67fae1da43f78e252ed9dcdf2009))


### Bug Fixes (问题修复)

* **compat:** 1.x 明确拒绝 PAUSED 并补充跨版本兼容测试 ([dfaf298](https://github.com/neopen/neotask/commit/dfaf29862220e369dd1370cc23c6b4d2f14baf79))


### Documentation (文档更新)

* **contracts:** 补充契约包分发与 1.x/2.x 兼容说明 ([7e159a9](https://github.com/neopen/neotask/commit/7e159a996421bd8d1ca538f702a64ade86f6ba9f))
* **readme:** 将文档链接固定到官网 1.0 版本路径 ([05412fa](https://github.com/neopen/neotask/commit/05412fa8778ba159ebd7d8044ef8ecb1d1f41e0a))
* **readme:** 将文档链接迁移至官网与绝对地址 ([1e76a77](https://github.com/neopen/neotask/commit/1e76a77c1116e2387703a7c92e1f324ebe424097))
* 文档完善 ([#107](https://github.com/neopen/neotask/issues/107)) ([918bd8c](https://github.com/neopen/neotask/commit/918bd8cb71c17ada09fc80347602da47997f77dc))

## [1.13.0](https://github.com/neopen/neotask/compare/v1.12.0...v1.13.0) (2026-12-20)


### Features (新功能)

* v1.13 流式回收、预算护栏、重试分类与智能体实践 ([#105](https://github.com/neopen/neotask/issues/105)) ([6bd9d12](https://github.com/neopen/neotask/commit/6bd9d12c7fc453ca03cc76975dda39d170e1961a))

## [1.12.0](https://github.com/neopen/neotask/compare/v1.11.0...v1.12.0) (2026-12-18)


### Features (新功能)

* v1.12 等待增强与生产预设 ([#103](https://github.com/neopen/neotask/issues/103)) ([b4842e8](https://github.com/neopen/neotask/commit/b4842e8001fc681e1f7c8cfc82e2a7cd8a260164))

## [1.11.0](https://github.com/neopen/neotask/compare/v1.10.0...v1.11.0) (2026-12-17)


### Features (新功能)

* v1.11 单父任务依赖与执行策略 ([#101](https://github.com/neopen/neotask/issues/101)) ([3b25b86](https://github.com/neopen/neotask/commit/3b25b86332fe212a3e8604a5b515752b1df37b25))

## [1.10.0](https://github.com/neopen/neotask/compare/v1.9.0...v1.10.0) (2026-12-16)


### Features (新功能)

* v1.10 智能体嵌入与运维增强 ([#99](https://github.com/neopen/neotask/issues/99)) ([4e30ddf](https://github.com/neopen/neotask/commit/4e30ddf306bff88b44798115ab432020d2ed3a2a))

## [1.9.0](https://github.com/neopen/neotask/compare/v1.8.0...v1.9.0) (2026-12-14)


### Features (新功能)

* v1.9 生产运维、调度增强与单机多进程 ([#97](https://github.com/neopen/neotask/issues/97)) ([e93e657](https://github.com/neopen/neotask/commit/e93e6574c46265806d54e92501d2b589577e1b34))


### Documentation (文档更新)

* 标准化 ([#93](https://github.com/neopen/neotask/issues/93)) ([44f2c5c](https://github.com/neopen/neotask/commit/44f2c5c8beadceda2bbd1b8fe81ee9c764f2aae3))
* 标准化 CHANGELOG 并补全 1.8.0 说明（去图标） ([69ab95f](https://github.com/neopen/neotask/commit/69ab95fe906e06eee2506e0e6d5e3cde4dad7f11))

## [1.8.0](https://github.com/neopen/neotask/compare/v1.7.1...v1.8.0) (2026-12-13)

### Features (新功能)

- 稳定执行器协议：`TaskExecutor.execute_with_progress(task_data, progress_callback, executor_options)`，在异步 / 线程 / 进程执行器之外可接入第三方执行器，无需修改核心包。
- 注册机制：新增 `neotask.executors` entry-point 组与 `ExecutorRegistry`（register / discover / get）；`ExecutorConfig.registered(name, options)` 与 `TaskPoolConfig.executor_type` 支持注册名引用，未注册名在工厂期抛 `ExecutorNotFoundError`。
- 任务规格透传：新增任务级 `executor_options`（不透明 JSON，≤ 64 KiB），由提交 → 任务 → 三后端存储 → Worker → 执行器原样透传。
- 参考实现：`reference-process` 进程执行器与示例 `examples/28_custom_executor.py`。

### Performance Improvements (性能优化)

- 完成路径拷贝开销治理：内存仓储写时仅深拷贝本次写入的可变容器字段（不再整对象 clone），`_shadow_task` 在 `start/complete/fail/cancel` 跳过 `data` 深拷贝，隔离语义不变。
- 本机聚焦基准（6 轮中位数，对比 1.1.0）：complete_noop 2.12×、sustained 1.82×、prefetch_off 1.50×、submit 1.24×；单轮波动约 1.2×（1.1.0 约 2.4×）。

### Bug Fixes (问题修复)

- 修正 `project.entry-points."neotask.executors"` 组名引号，修复 `pip install -e` / 打包时报 `configuration error ... must be string`。

### Documentation (文档更新)

- 丰富 PyPI 描述、关键词与分类器（新增 `Typing :: Typed`、`Python :: 3 :: Only`）。
- 补充 2.0 投递语义设计、基准页「完成路径拷贝开销治理」章节，并同步路线图 v1.8 状态。
- 文档链接统一到 `latest` 入口（合并 #86 文档优化）。

## [1.7.1](https://github.com/neopen/neotask/compare/v1.7.0...v1.7.1) (2026-12-11)


### Bug Fixes (问题修复)

* v1.7.1 分布式锁可靠性加固与路线重排 ([#84](https://github.com/neopen/neotask/issues/84)) ([a5f13a9](https://github.com/neopen/neotask/commit/a5f13a9415f53dfb8c9a5831827d46bf6821bb11))

## [1.7.0](https://github.com/neopen/neotask/compare/v1.6.0...v1.7.0) (2026-12-09)


### Features (新功能)

* v1.7.0 幂等提交与结构化任务能力 ([#81](https://github.com/neopen/neotask/issues/81)) ([8be0378](https://github.com/neopen/neotask/commit/8be03787aa2f4d092d25ed6576f4d544458ab30a))

## [1.6.0](https://github.com/neopen/neotask/compare/v1.5.1...v1.6.0) (2026-12-08)


### Features (新功能)

* v1.6.0 单节点可靠持久化事件 ([#79](https://github.com/neopen/neotask/issues/79)) ([cf6a08b](https://github.com/neopen/neotask/commit/cf6a08b1837734870ef9ad903144cf8886e1ba86))
* **event:** 生命周期事件与任务状态在同一事务/脚本内原子写入（Memory 共享锁、SQLite 单事务、Redis 单条 Lua），存储失败时状态迁移一起失败，不产生缺失或虚假事件
* **redis:** 任务脚本内嵌事件写入（容量预检 → 状态写入 → 事件提交），解除“启用持久化事件即拒绝”的限制；无事件时剥离标记行，零分支开销
* **lifecycle:** 可选的持久化进度事件（`persist_progress`）：按 1s 最小间隔节流、100% 强制写入，容量不足只记告警，不影响进度上报
* **event:** 消费者位点持久化、指数退避重试、事件死信与背压；TaskPool/Engine 新增 `list_dead_letters` / `replay_dead_letter` / `purge_dead_letters`
* **web:** 持久化事件只读接口 `GET /api/events`、`/api/events/{event_id}`、`GET /api/tasks/{id}/events` 与 SSE `/api/events/stream`（未启用 501、游标过期 409，不静默跳过）
* **cli:** 新增 `neotask events` 命令，直读 SQLite/Redis 事件存储，支持任务/游标/类型过滤与 `--json` 输出
* **monitor:** `get_metrics()` 新增 `event_store` 段：序号水位、`pruned_total`、`dead_letter_count`、消费者位点与 lag、投递成功/重试/死信计数

### Bug Fixes (问题修复)

* **event:** Dispatcher 协程锁改为惰性创建，修复低版本 asyncio（Python 3.8）在无事件循环线程构造 `TaskPool(events)` 时抛 `RuntimeError` 的问题

### 兼容性变更

* 最低支持 Python 版本提升至 **3.10**（3.8/3.9 均已 EOL）；`requires-python` 与 classifiers 同步，CI 矩阵调整为 3.10 + 3.13

### Tests (测试)

* 新增 Redis 任务脚本原子事件（14 例）、事件只读路由（18 例）、`neotask events` CLI（12 例）与崩溃重启重放验收（SQLite/Redis 各 2 例）
* 三后端死信计数、Dispatcher 投递计数与 `event_store` 指标用例；崩溃重放用例改为按 `consumer_lag=0` 收敛等待，重复运行稳定

### Documentation (文档更新)

* 新增 `examples/26_reliable_events.py`：原子事件、进度节流、重试→死信→重放、重启续读
* README 中英补充可靠事件能力与用法；执行契约 8.5 更新为已交付；路线图标记 v1.6 验收通过并记录功能/混沌/分布式/性能/突发验收数据

## [1.5.1](https://github.com/neopen/neotask/compare/v1.5.0...v1.5.1) (2026-12-06)


### Bug Fixes (问题修复)

* 1.5 收尾加固（生命周期缓存竞态与分组状态上界） ([#77](https://github.com/neopen/neotask/issues/77)) ([945edd9](https://github.com/neopen/neotask/commit/945edd9af74502f20735304101e282b6925dee3f))
* **lifecycle:** 修复共享队列下 `get_task` 的慢速仓储读取在本地状态转换之后回填旧 `PENDING` 快照，导致 `complete_task` 拒绝收尾、任务卡住的竞态
* **worker:** 默认分组限流的动态状态按 LRU 限制为 1024 个空闲分组，避免高基数分组名导致内存无界增长

### Tests (测试)

* 新增队列拒绝延迟重排时的阻塞准入集成用例，以及慢读回填与动态分组状态上限的单元回归

### Documentation (文档更新)

* **group-limits:** 设计文档补充动态分组 LRU 淘汰、活跃分组保护与全局延迟计数语义

## [1.5.0](https://github.com/neopen/neotask/compare/v1.4.2...v1.5.0) (2026-12-06)


### Features (新功能)

* **v1.5:** 周期任务 slot 去重与分组限流 ([#75](https://github.com/neopen/neotask/issues/75)) ([5b7700d](https://github.com/neopen/neotask/commit/5b7700db360da748928d9ff73b2ce57c36ab66aa))

## [1.4.2](https://github.com/neopen/neotask/compare/v1.4.1...v1.4.2) (2026-12-04)


### Bug Fixes (问题修复)

* **queue:** pause 屏障修复与 v1.8 沙箱文档补全 ([#73](https://github.com/neopen/neotask/issues/73)) ([b13fbfd](https://github.com/neopen/neotask/commit/b13fbfd5f5ccad7beede874eaf2bdbcdba0977ff))

## [1.4.1](https://github.com/neopen/neotask/compare/v1.4.0...v1.4.1) (2026-12-04)


### Features (新功能)

* **webui:** v1.4 操作台收尾与可观测性完善 ([#69](https://github.com/neopen/neotask/issues/69)) ([1331a6c](https://github.com/neopen/neotask/commit/1331a6cae1571938f2f6bfe360e9854302e837db))


### Documentation (文档更新)

* **roadmap:** 标记 1.4.0 已发布并同步路线图状态 ([#67](https://github.com/neopen/neotask/issues/67)) ([f4606f3](https://github.com/neopen/neotask/commit/f4606f3a886c2392773e2df393b0a7eef910ea67))
* **roadmap:** 规划 v1.8 可选沙箱执行器与不可信内容隔离 ([#70](https://github.com/neopen/neotask/issues/70)) ([9414dce](https://github.com/neopen/neotask/commit/9414dcea4e8b1ac66f98f1e284074691de665e6b))

## [1.4.0](https://github.com/neopen/neotask/compare/v1.3.3...v1.4.0) (2026-12-03)


### Features (新功能)

* v1.4.0 单节点操作台、任务列表分页与监控导出 ([#65](https://github.com/neopen/neotask/issues/65)) ([6f66ad4](https://github.com/neopen/neotask/commit/6f66ad4af10959f7791e1e7015e16a3ed0ee2073))

## [1.3.3](https://github.com/neopen/neotask/compare/v1.3.2...v1.3.3) (2026-11-30)


### Features (新功能)

* 完善单节点任务可靠性与 Web 可观测性 ([#62](https://github.com/neopen/neotask/issues/62)) ([fc75c47](https://github.com/neopen/neotask/commit/fc75c4746e51e91f045788b132c1a70ba70f6695))

## [1.3.2](https://github.com/neopen/neotask/compare/v1.3.1...v1.3.2) (2026-11-29)


### Bug Fixes (问题修复)

* 收敛 1.3.2 生命周期与存储并发边界 ([#60](https://github.com/neopen/neotask/issues/60)) ([7aa0672](https://github.com/neopen/neotask/commit/7aa067245f9edf4bbf363a78c355f8d4c1f1a840))

## [1.3.1](https://github.com/neopen/neotask/compare/v1.3.0...v1.3.1) (2026-11-27)


### Bug Fixes (问题修复)

* v1.3.1 四项收尾修复（指标/状态校验/统计口径/执行器配置） ([#58](https://github.com/neopen/neotask/issues/58)) ([1078cea](https://github.com/neopen/neotask/commit/1078ceaecf155e4a02fbccf07e875ddf15e4b6a3))

## [1.3.0](https://github.com/neopen/neotask/compare/v1.2.1...v1.3.0) (2026-11-26)


### Features (新功能)

* **core:** v1.3 人工介入——等待状态与信号唤醒 ([#56](https://github.com/neopen/neotask/issues/56)) ([9cc8bee](https://github.com/neopen/neotask/commit/9cc8bee09f1366757c071b02be662c7961d044cf))


### Other Changes (其他变更)

* **license:** 将项目许可证从 MIT 迁移至 Apache-2.0 ([#54](https://github.com/neopen/neotask/issues/54)) ([b09cc87](https://github.com/neopen/neotask/commit/b09cc875c49c91549c5deddfd557038bf55613f2))

## [1.2.1](https://github.com/neopen/neotask/compare/v1.2.0...v1.2.1) (2026-11-22)


### Performance Improvements (性能优化)

* 全面性能分析修复（预取 / 内存队列 / 监控 / 热点日志） ([#52](https://github.com/neopen/neotask/issues/52)) ([33ae65c](https://github.com/neopen/neotask/commit/33ae65c8be43e32808df7d02ea91e016a7dab3c6))

## [1.2.0](https://github.com/neopen/neotask/compare/v1.1.2...v1.2.0) (2026-11-20)


### Features (新功能)

* **benchmarks:** 新增 1000 任务高并发执行基线 ([54ce414](https://github.com/neopen/neotask/commit/54ce414040652983836126d603d91a869aa6ba51))
* **benchmarks:** 新增 Checkpoint 写入开销基准 ([1ecc3a6](https://github.com/neopen/neotask/commit/1ecc3a628bc008a5b6d623cb36ce26869dbda994))
* **benchmarks:** 新增 v1.2 提交延迟与批量吞吐基线 ([51bde3c](https://github.com/neopen/neotask/commit/51bde3cca3f9edc705dba37615d4b23ae950f235))
* **benchmarks:** 新增监控快照成本基准并统一 µs 延迟格式 ([45bfc19](https://github.com/neopen/neotask/commit/45bfc19e437e295e55e4bcafd787254c615c48ef))
* **benchmarks:** 新增进度上报频率对吞吐的影响基准 ([d7b3d7d](https://github.com/neopen/neotask/commit/d7b3d7d98a6c235e092e8d30a8a5cf9956a42e1f))
* **benchmarks:** 进度上报基准增加订阅维度并记录优化收益 ([c3109cd](https://github.com/neopen/neotask/commit/c3109cd27f36c5d3b3d27ae780d83e54dc063a6d))
* **examples:** 新增监控示例并同步 API 文档与路线图 ([bf7d745](https://github.com/neopen/neotask/commit/bf7d7452b079227de103df550e2fa4cd51d7c876))
* **metrics:** TaskPool 轻量监控快照与周期推送 ([bf5c598](https://github.com/neopen/neotask/commit/bf5c5987238c861be77f1f7ebefccf8cb93b6177))
* **storage:** 补齐监控快照所需的仓储计数与重试计数接口 ([2729909](https://github.com/neopen/neotask/commit/2729909feb55e840262ad47bb984025b345d4186))


### Bug Fixes (问题修复)

* **benchmark:** 基准延迟改用 perf_counter 事件计时 ([ff75a7e](https://github.com/neopen/neotask/commit/ff75a7e0c50a7693797dba2a974d161f12e876a0))


### Performance Improvements (性能优化)

* **event:** 无订阅事件不再入队，内部处理器按类型订阅 ([97ad7ce](https://github.com/neopen/neotask/commit/97ad7ce8c6f51d53c6939897fb4eb41ff054b630))
* **sqlite:** 跳过自动提交模式下的空转 commit，checkpoint 超限才 prune ([8e02899](https://github.com/neopen/neotask/commit/8e02899b589265b7b0b20920d858b7b5fc8fbdfc))
* **worker:** 内存仓储定向拷贝任务，预取取任务免 wait_for ([ddb6442](https://github.com/neopen/neotask/commit/ddb64429df141135464fe1463ef872fc5e2f1567))


### Documentation (文档更新)

* **readme:** 修复 Mermaid 标签解析错误并同步架构规划 ([c50223c](https://github.com/neopen/neotask/commit/c50223c1264289c26f47c2c79dd3163c7744436b))
* **readme:** 补充 HelpenX 与星阵万象站点外链 ([4a569bb](https://github.com/neopen/neotask/commit/4a569bb41b101c6cea75aae847353b213c123245))
* **roadmap:** 重排 1.3/1.4 规划并规范状态枚举定义 ([af1fefd](https://github.com/neopen/neotask/commit/af1fefdf89bacc5e90436a29da20821835f5e539))
* 修复 README Mermaid 解析错误并同步架构规划 ([3cb9e48](https://github.com/neopen/neotask/commit/3cb9e483f7b4bebbccc4c23b24b81fdf71fe0e03))


### Other Changes (其他变更)

* **merge:** 合并 main（v1.1.2）到 dev，保留发布基线 ([066417f](https://github.com/neopen/neotask/commit/066417fbe401c8ef6a2191db2b048fa91e06d68b))
* **merge:** 合并 v1.2 性能优化与轻量监控到 main ([9dc076a](https://github.com/neopen/neotask/commit/9dc076aebe1484291a6306f51efd7157e0f69155))

## [1.1.2](https://github.com/neopen/neotask/compare/v1.1.1...v1.1.2) (2026-11-18)


### Bug Fixes (问题修复)

* v1.1.2 调度精度与执行器配置修复 ([#47](https://github.com/neopen/neotask/issues/47)) ([65bbfdb](https://github.com/neopen/neotask/commit/65bbfdb6bb0404b53d1178150045502b38042fc2))

## [1.1.1](https://github.com/neopen/neotask/compare/v1.1.0...v1.1.1) (2026-11-15)


### Bug Fixes (问题修复)

* v1.1.1 稳定性与升级体验补丁 ([#44](https://github.com/neopen/neotask/issues/44)) ([1180660](https://github.com/neopen/neotask/commit/1180660c73981a35b1d280481ef07a609d077724))

## [1.1.0](https://github.com/neopen/neotask/compare/v1.0.8...v1.1.0) (2026-11-13)


### Features (新功能)

* **api:** 定稿外部 task_id 幂等语义并补齐 TaskScheduler 异步存在性检查 ([ee0d77c](https://github.com/neopen/neotask/commit/ee0d77ce38fc6782b67a08ecc7c3385e1c0f264e))
* **checkpoint:** CheckpointRepository 三后端实现与独立工厂 ([ca4c629](https://github.com/neopen/neotask/commit/ca4c629b656e475065ec008943e314199e24fcee))
* **checkpoint:** 配置装配、双形态 API 与断点续跑恢复路径 ([cb4ae87](https://github.com/neopen/neotask/commit/cb4ae877cf5c29e1e2e53e9d6159228babfb8e53))
* **context:** 新增 Memory-only 本地 Blackboard 上下文 ([d448497](https://github.com/neopen/neotask/commit/d448497cb1ba42fae216275fff947556d86aaae8))
* **core:** 新增业务级失败上报 report_failure，定稿 FAILED 收尾语义 ([70ffe29](https://github.com/neopen/neotask/commit/70ffe299fe5a4685ef782346bf93155089353ff1))
* **cost,parent:** 成本采集、耗时字段与父子任务公开 API ([758b108](https://github.com/neopen/neotask/commit/758b10800e48f9fd1a5a51968c207a5dabd6f3ca))
* **event:** TaskEvent 信封稳定化，补齐 timestamp/node_id/schema_version ([b41ba69](https://github.com/neopen/neotask/commit/b41ba691c4f3224d7b493fa2cef58fa18cb9c3cf))
* **event:** 新增 EventType 事件名常量注册表并替换散写字符串 ([1606202](https://github.com/neopen/neotask/commit/1606202c61f3f643fe15959e0846da9d7e002cee))
* **model,storage:** Task 元数据字段与三后端新列 ([c139b08](https://github.com/neopen/neotask/commit/c139b081545efc395deddf49c880b7edcbf6f67d))
* **scripts:** migrate_task_metadata 存量回填与索引重建 ([8a9f1b2](https://github.com/neopen/neotask/commit/8a9f1b2314fc8a01ea17f4ddc5a02c82c426a811))
* **storage:** 新增 statements_transaction 多语句事务原语 ([c61fc0f](https://github.com/neopen/neotask/commit/c61fc0fc4080e82ced0baa6076bbde5c5b16423f))


### Documentation (文档更新)

* **contract:** 冻结执行面线协议并改写路线图为控制面/执行面定位 ([ae95075](https://github.com/neopen/neotask/commit/ae95075be4d3505b984b1e6c450180aa684bc2d9))
* **examples:** 批次 3 Checkpoint 与 Blackboard 示例、索引导航与文档同步 ([a0cc31e](https://github.com/neopen/neotask/commit/a0cc31ed8fabd90243af40f0737cca42f8bd7ada))
* **readme:** 双语路线图与架构图同步 v1.1 已交付与执行面定位 ([a6c865e](https://github.com/neopen/neotask/commit/a6c865e43e7b300bb1dd8511d5ef330735fae6c0))
* 批次 2 文档、示例索引与设计进度同步 ([e5fc224](https://github.com/neopen/neotask/commit/e5fc224ab42953f8a6e6579f0e6b499e7f062929))


### Other Changes (其他变更)

* **merge:** 合并 dev 的 1.1.0 本地能力组件到 main ([09b5872](https://github.com/neopen/neotask/commit/09b587212007fe8142fe75bcb7822a467fcc9554))
* **merge:** 合并 main（v1.0.8）到 dev，保留 1.0.8 版本基线 ([5ed9988](https://github.com/neopen/neotask/commit/5ed9988c57d46508fa585bd5470aa25a43449fb6))

## [1.0.8](https://github.com/neopen/neotask/compare/v1.0.7...v1.0.8) (2026-11-11)


### Bug Fixes (问题修复)

* 事件驱动调度、EventBus 背压与万级任务性能可靠性提升（v1.0.8） ([#40](https://github.com/neopen/neotask/issues/40)) ([c486c02](https://github.com/neopen/neotask/commit/c486c02981dba2074f11377ea90e3c445dc8ed41))

## [1.0.7](https://github.com/neopen/neotask/compare/v1.0.6...v1.0.7) (2026-11-10)


### Bug Fixes (问题修复)

* v1.0 本地能力与稳定性（停机/批量语义、日志统一、存储迁移与压测） ([#38](https://github.com/neopen/neotask/issues/38)) ([920dde4](https://github.com/neopen/neotask/commit/920dde41edb397fea6d46cc395d4c37c65dfe314))

## [1.0.6](https://github.com/neopen/neotask/compare/v1.0.5...v1.0.6) (2026-11-08)


### Performance Improvements (性能优化)

* 存储并发、批量提交的性能优化与提交路径优化 ([#36](https://github.com/neopen/neotask/issues/36)) ([2fa8f6b](https://github.com/neopen/neotask/commit/2fa8f6b05fe226f62eda5228e8a3fc63c9b0ba17))

## [1.0.5](https://github.com/neopen/neotask/compare/v1.0.4...v1.0.5) (2026-10-29)


### Bug Fixes (问题修复)

* 修复跨事件循环等待、手动重试、Cron 别名与优雅停机问题 ([#34](https://github.com/neopen/neotask/issues/34)) ([9d85201](https://github.com/neopen/neotask/commit/9d852015191fe1ae1803e5ad51da576fbc1c7fc6))


### Styles (代码样式)

* 格式 ([#32](https://github.com/neopen/neotask/issues/32)) ([fd3f019](https://github.com/neopen/neotask/commit/fd3f019c0844acdc1d983a7e4ee015ef741393ac))

## [1.0.4](https://github.com/neopen/neotask/compare/v1.0.3...v1.0.4) (2026-10-04)

### Styles (代码样式)

* Dev ([#26](https://github.com/neopen/neotask/issues/26)) ([cd2cd8a](https://github.com/neopen/neotask/commit/cd2cd8aeaa9b01a5c17e2db445f3673e80674dbb))

## [1.0.3](https://github.com/neopen/neotask/compare/v1.0.2...v1.0.3) (2026-10-03)


### Bug Fixes (问题修复)

* 合并Dev ([#18](https://github.com/neopen/neotask/issues/18)) ([74996d5](https://github.com/neopen/neotask/commit/74996d5a067b3e0275a54992b14efe969ab30fde))


### Documentation (文档更新)

* 修复文档 ([#17](https://github.com/neopen/neotask/issues/17)) ([f36be26](https://github.com/neopen/neotask/commit/f36be26e86f9314dabdde5e794ea3f559c3fc172))


### Styles (代码样式)

* 合并 ([#24](https://github.com/neopen/neotask/issues/24)) ([fa6654a](https://github.com/neopen/neotask/commit/fa6654ab4a5509a2c1c2c4362d130d3e000c1356))

---

## [1.0.2] - 2026-09-12

### 修复

- **分布式链路缺陷修复**：Redis 延迟队列迁移回优先级队列时丢失优先级的问题——`queue:delayed` 只存 task_id 到到期时间的映射、不带优先级字段，迁移时统一按 `TaskPriority.NORMAL` 入队
- **延时队列回调静默失败**：`DelayedQueue` 中回调异常被 `except Exception: pass` 吞掉，改为记录错误日志
- **Python 3.8 运行期阻塞点**：`core/future.py` 的 `self._futures: dict[str, TaskFuture]` 是会在运行期求值的属性注解，PEP 585 泛型在 3.8 抛 `TypeError`；改回 `typing.Dict`

### 变更

- **依赖收敛**：`pip install neotask` 的强制依赖由 4 个（aiosqlite/redis/psutil/croniter）收敛为 2 个（`aiosqlite>=0.19.0`、`croniter>=1.0.0`）；`redis`、`psutil` 移回可选 extra，源码中原有 import 守卫（`HAS_REDIS`、psutil 惰性导入）保证缺失时仍可 `import neotask`
- **最低 Python 版本统一为 ≥ 3.8**：`requires-python`、classifiers、black/mypy/ruff 的 target-version 全部对齐 3.8
- **版本号三方对齐**：`pyproject.toml` / `[tool.bumpversion]` / `neotask.__version__` 统一为 `1.0.2`（此前 1.0.0/1.0.1/1.0.2 混用）
- **CI 矩阵**：`.github/workflows/ci.yml` 改为 3.8 / 3.10 / 3.12 三版本矩阵，并新增 `import neotask` 冒烟测试作为最低版本保护线

### 文档

- 依赖与版本口径统一到 1.0.2 / Python ≥ 3.8，覆盖 `README.md`、`README_zh.md`、`docs/`、示例与系列文章
- 移除 README 中尚未实现的 `WorkflowEngine` / `engine.submit_workflow` 等 API 条目与「DAG 工作流」特性宣传，改由路线图 timeline 的 `v1.5` 段承载
- 将「零依赖部署」表述修正为「无外部服务依赖」，并如实标注 2 个基础依赖

---

## [1.0.1] - 2026-08-20

### 修复

- 状态守门、回收判据、心跳契约等行为修复

---

## [1.0.0] - 2026-05-11

### 新增

- 死信队列（`DeadLetterQueue`，Redis 模式默认启用，保留 7 天，支持 `replay`）

---

## [0.5.0] - 2026-05-10

### 变更

- 该 tag 无文件级变化（预取机制与批量操作已在此前版本落地）

---

## [0.4.1] - 2026-05-08

### 移除

- 删除 `distributed/elector`（Redis 主节点选举存活 7 天后弃用）

---

## [0.4.0] - 2026-05-01

### 新增

- `distributed` 包：`node`（节点管理与心跳）、`coordinator`、`elector`、`sharding`
- Redis 共享队列与分布式锁

---

## [0.3.0] - 2026-04-22

### 新增功能

#### 定时任务调度器 (`TaskScheduler`)
- **延时任务** (`submit_delayed`) - 支持指定延迟秒数后执行
- **定时任务** (`submit_at`) - 支持指定具体时间点执行
- **周期任务** (`submit_interval`) - 支持固定间隔重复执行
- **Cron 任务** (`submit_cron`) - 支持标准 5 字段 Cron 表达式
- 任务暂停/恢复 (`pause_periodic` / `resume_periodic`)
- 任务取消 (`cancel_periodic`)
- 周期任务列表查询 (`get_periodic_tasks`)
- 优雅关闭支持

#### 延迟队列 (`DelayedQueue`)
- 独立的时间堆实现
- 自动到期触发机制
- 任务取消支持
- 批量调度支持
- 统计信息收集

#### Cron 表达式解析器 (`CronParser`)
- 标准 5 字段 Cron 语法支持（分钟、小时、日、月、周）
- 特殊字符支持：`*`（任意）、`,`（列表）、`-`（范围）、`/`（步长）
- 预定义表达式：`@yearly`、`@monthly`、`@weekly`、`@daily`、`@hourly`
- 获取下次执行时间 (`next`)
- 获取上次执行时间 (`previous`)
- 批量获取多次执行时间 (`get_next_n`)
- 表达式验证 (`is_valid`)
- 中文描述生成 (`describe`)

#### 时间轮 (`TimeWheel`)
- 高性能定时器实现
- 多轮调度支持（大延迟任务）
- 槽位数量可配置
- 滴答间隔可配置
- 任务取消支持

#### 周期任务管理器 (`PeriodicTaskManager`)
- 周期任务完整生命周期管理
- 固定间隔和 Cron 两种调度模式
- 最大执行次数限制 (`max_runs`)
- 时间范围限制 (`start_at` / `end_at`)
- 错过执行策略 (`MissedExecutionPolicy`)
  - `IGNORE` - 忽略错过的执行
  - `RUN_ONCE` - 只执行一次（不追赶）
  - `CATCH_UP` - 追赶所有错过的执行
  - `SKIP` - 跳过错过的执行
- 任务更新 (`update_task`)
- 任务暂停/恢复 (`pause` / `resume`)
- 任务删除 (`delete_task`)
- 标签过滤和分页查询 (`list_tasks`)
- 执行历史记录 (`get_execution_history`)

#### 配置增强
- 新增 `SchedulerConfig` 配置类
  - `scan_interval` - 调度循环扫描间隔
  - `enable_periodic_manager` - 是否启用周期任务管理器
  - `enable_time_wheel` - 是否启用时间轮
  - `time_wheel_slots` - 时间轮槽位数
  - `time_wheel_tick` - 时间轮滴答间隔
  - `default_max_runs` - 默认最大执行次数
  - `default_missed_policy` - 默认错过执行策略
- 预设配置工厂方法
  - `high_performance()` - 高性能配置（启用时间轮）
  - `lightweight()` - 轻量级配置（禁用周期管理器）

### 改进
- 优化 `TaskScheduler` 与 `TaskPool` 的委托关系
- 完善事件循环处理，支持混合线程/异步场景
- 增强 Cron 表达式中月末(`L`)和星期(`#`)支持
- 改进延迟队列的调度精度
- 统一配置类命名和结构
- 完善异常处理和错误信息

### 文档
- 新增定时任务使用示例
  - `examples/05_cron_tasks.py` - Cron 任务示例
  - `examples/06_delayed_tasks.py` - 延时任务示例
  - `examples/08_periodic.py` - 周期任务示例
- 更新 README 添加 TaskScheduler API 说明
- 补充架构演进路线图
- 新增 API 参考文档

### 测试
- 新增 Cron 表达式解析器单元测试 (`test_cron_parser.py`)
- 新增延迟队列功能测试 (`test_delayed_queue.py`)
- 新增时间轮单元测试 (`test_time_wheel.py`)
- 新增周期任务管理器测试 (`test_periodic_manager.py`)
- 新增 TaskScheduler 集成测试 (`test_task_scheduler.py`)
- 测试覆盖率提升至 85%+

### 修复
- 修复事件循环嵌套导致的 `RuntimeError`
- 修复 `_periodic_tasks` 缺失问题
- 修复 `_execute_periodic_task` 参数传递错误
- 修复调度线程中事件循环处理

---

## [0.2.0] - 2026-04-15

### 新增功能
- **事件总线系统** (`EventBus`)
  - 支持任务生命周期事件监听
  - 内置事件类型：created, started, completed, failed, cancelled
  - 异步事件处理器注册
  - 全局事件订阅支持
  
- **指标收集器** (`MetricsCollector`)
  - 实时任务统计（总数、成功数、失败数、取消数）
  - 执行时间统计（平均值、P95）
  - 排队时间统计
  - Worker 池状态监控
  - 队列长度跟踪
  
- **健康检查** (`HealthChecker` / `SystemHealthChecker`)
  - 系统资源监控（CPU、内存、磁盘）
  - Worker 存活检测
  - 存储后端可用性检查
  - 队列健康状态检查
  - 健康状态聚合 (`HEALTHY` / `DEGRADED` / `UNHEALTHY`)

- **指标报告器**
  - 控制台输出 (`ConsoleReporter`)
  - 文件日志 (`FileReporter`)
  - Prometheus 导出 (`PrometheusReporter`)
  - 报告管理器 (`ReporterManager`)

- **分布式锁** (`LockFactory`)
  - 内存锁实现 (`MemoryLock`)
  - Redis 分布式锁 (`RedisLock`)
  - 看门狗自动续期机制 (`WatchDog`)
  - 锁管理器 (`LockManager`)
  - 上下文管理器支持 (`async with lock.lock()`)

### 改进
- 重构 Worker 池管理逻辑
- 优化优先级队列性能
- 增强 SQLite 存储的事务处理
- 改进日志格式和输出
- 完善类型注解覆盖

### 文档
- 新增事件回调使用示例 (`examples/04_events.py`)
- 补充监控和可观测性文档
- 更新架构图展示新组件
- 新增配置说明文档

### 修复
- 修复任务取消时的资源泄漏问题
- 修复并发场景下的竞态条件
- 修复 SQLite 连接未正确关闭的问题
- 修复指标收集器线程安全问题

---

## [0.1.0] - 2026-04-08

### 初始发布

#### 核心任务池 (`TaskPool`)
- 异步任务提交和执行
- 优先级队列支持（0: CRITICAL, 1: HIGH, 2: NORMAL, 3: LOW）
- 多 Worker 并发处理
- 任务状态追踪（PENDING, RUNNING, SUCCESS, FAILED, CANCELLED, SCHEDULED）
- 任务结果存储和查询
- 任务取消支持

#### 存储后端
- **内存存储** (`MemoryTaskRepository` / `MemoryQueueRepository`)
  - 适合开发和测试环境
  - 零配置，高性能
- **SQLite 存储** (`SQLiteTaskRepository` / `SQLiteQueueRepository`)
  - 单机持久化
  - 支持事务
  - 自动创建索引
- **Redis 存储** (`RedisTaskRepository` / `RedisQueueRepository`)
  - 分布式共享队列
  - 连接池支持
  - Lua 脚本原子操作

#### 任务执行器
- **异步执行器** (`AsyncExecutor`) - 直接执行异步函数
- **线程执行器** (`ThreadExecutor`) - 线程池执行同步函数
- **进程执行器** (`ProcessExecutor`) - 进程池执行 CPU 密集型任务
- **回调执行器** (`CallbackExecutor`) - 包装普通函数
- 执行器工厂 (`ExecutorFactory`) - 自动选择执行器类型

#### Worker 管理
- 动态 Worker 池 (`WorkerPool`)
- 任务预取机制 (`prefetch_size`)
- Worker 监督者 (`WorkerSupervisor`)
  - 健康检查
  - 自动重启故障 Worker
  - 失败率监控
- 重试机制（可配置次数和延迟）

#### 队列系统
- **优先级队列** (`PriorityQueue`) - 基于堆实现
- **延迟队列** (`DelayedQueue`) - 基于时间堆
- **队列调度器** (`QueueScheduler`) - 整合两种队列
- 暂停/恢复支持
- 队列清空等待

#### 辅助功能
- Future 异步结果等待 (`TaskFuture` / `FutureManager`)
- 任务上下文 (`TaskContext`) - 链路追踪
- 事件总线基础框架
- 异常体系 (`TaskSchedulerError` 系列)

#### Web UI（可选）
- FastAPI 后端服务
- 实时任务监控面板
- WebSocket 实时推送
- 任务控制操作（取消、重试）

#### 配置类
- `StorageConfig` - 存储配置
- `LockConfig` - 锁配置
- `WorkerConfig` - Worker 配置
- `QueueConfig` - 队列配置
- `ExecutorConfig` - 执行器配置
- `WebUIConfig` - Web UI 配置
- `TaskPoolConfig` - TaskPool 配置
- `TaskConfig` - 统一配置（兼容旧版）

### 示例代码
- `examples/00_quick_start.py` - 快速入门
- `examples/01_simple.py` - 基础用法
- `examples/02_context_manager.py` - 上下文管理器
- `examples/03_priority.py` - 优先级调度
- `examples/04_events.py` - 事件回调
- `examples/05_cron_tasks.py` - Cron 任务
- `examples/06_delayed_tasks.py` - 延时任务
- `examples/07_batch.py` - 批量任务处理
- `examples/08_periodic.py` - 周期任务
- `examples/09_retry_and_cancel.py` - 重试和取消
- `examples/10_task_query.py` - 任务查询
- `examples/99_all_features.py` - 全功能演示

---

## 版本说明

### 版本号规则
- **主版本号** (MAJOR)：不兼容的 API 修改
- **次版本号** (MINOR)：向下兼容的功能性新增
- **修订号** (PATCH)：向下兼容的问题修正

### 符号说明
- `新增` - 新功能或组件
- `改进` - 现有功能的优化
- `修复` - Bug 修复
- `变更` - 破坏性变更（会在升级指南中详细说明）
- `废弃` - 即将移除的功能
- `移除` - 已移除的功能
- `安全` - 安全相关的修复

---

## 升级指南

### 从 1.0.1 升级到 1.0.2

#### 依赖变更（唯一需要动作的地方）

`redis`、`psutil` 不再是强制依赖。如果你的项目此前依赖 `pip install neotask` 顺带装上它们，升级后需显式声明：

```bash
# 用到 Redis 存储 / 分布式锁 / 去中心化
pip install "neotask[redis]"

# 用到系统指标采集（get_stats()["metrics"]["system"]、健康检查 system 项）
pip install "neotask[monitor]"

# 或一次装全
pip install "neotask[full]"
```

#### 最低 Python 版本

`requires-python` 由 `>=3.9` 降为 `>=3.8`，对已有环境无影响；Python 3.8 用户此前会被 pip 拒绝安装，现在可用。

#### API 变更

无破坏性变更，完全向后兼容。

---

### 从 0.2.x 升级到 0.3.0

#### 新增依赖
如果使用定时任务功能，无需额外依赖。Cron 解析器为纯 Python 实现。

#### API 变更
无破坏性变更，完全向后兼容。

#### 迁移步骤

```python
# 1. 导入新的调度器
from neotask import TaskScheduler

# 2. 创建调度器实例（与 TaskPool 类似）
scheduler = TaskScheduler(executor=your_executor)

# 3. 使用新的定时任务方法
# 延时任务
scheduler.submit_delayed(data, delay_seconds=60)

# 周期任务
scheduler.submit_interval(data, interval_seconds=300)

# Cron 任务
scheduler.submit_cron(data, "0 9 * * *")

# 4. 周期任务管理
scheduler.pause_periodic(task_id)
scheduler.resume_periodic(task_id)
scheduler.cancel_periodic(task_id)

# 5. 查询周期任务
tasks = scheduler.get_periodic_tasks()
task = scheduler.get_periodic_task(task_id)
```



#### 配置迁移

```python
# 旧配置（0.2.x）- 无变化
config = TaskPoolConfig(storage_type="memory")

# 新配置（0.3.x）- 可选使用 SchedulerConfig
from neotask.models.config import SchedulerConfig

scheduler_config = SchedulerConfig(
    scan_interval=1.0,
    enable_periodic_manager=True,
    enable_time_wheel=False
)
scheduler = TaskScheduler(executor=executor, config=scheduler_config)
```



### 从 0.1.x 升级到 0.2.0

#### 新增依赖

如果使用 Redis 分布式锁，需要安装：

```bash
pip install neotask[redis]
```



#### API 变更

无破坏性变更，事件总线和监控组件为可选功能。

#### 迁移步骤

```python
# 1. 注册事件处理器（可选）
pool.on_completed(async def on_complete(event): ...)

# 2. 启用指标收集（可选）
from neotask.monitor import MetricsCollector
collector = MetricsCollector()

# 3. 使用分布式锁（可选）
from neotask.lock import LockFactory
lock = LockFactory.create_redis("redis://localhost:6379")
```



------

## 贡献者

感谢以下贡献者对项目的支持：

- **neopen** - 项目创始人和维护者
- 欢迎更多开发者参与贡献！

------

**注意**: 对于更详细的提交历史，请查看 [GitHub Releases](https://github.com/neopen/neotask/releases) 或 Git 提交记录。
