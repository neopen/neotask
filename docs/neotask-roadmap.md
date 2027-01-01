# NeoTask 版本演进规划

**项目定位**：轻量级、可嵌入的 Python 异步执行引擎（SDK）。NeoTask 只承担执行面，控制面归 NeoFlow。

| 平面 | 归属 | 职责 |
| :--- | :--- | :--- |
| 控制面 | NeoFlow | DAG 拆解、任务下发、事件监听、状态推进、跨服务重试决策 |
| 执行面 | NeoTask | 拉取任务、执行 Handler、本地重试与断点续跑、上报事件、实例注册与心跳 |

1.x 是**自成体系的基础执行 SDK**：Memory / SQLite / Redis 三种后端均可独立使用，不依赖任何控制面。2.0 才增加对 NeoFlow 执行面的接入能力，并以可选方式提供——不使用 DAG 编排的用户继续停留在 1.x 即可。

线协议（任务 JSON、事件信封与负载、状态机、幂等与失败语义）在 1.x 冻结，详见
[neotask-execution-contract.md](./neotask-execution-contract.md)。

PenShot 集成所需的可靠事件、幂等提交和结构化查询能力见
[penshot-integration-requirements.md](./penshot-integration-requirements.md)。

**修订原则**：

1. NeoTask 不实现 DAG 拆解、状态推进与任务下发策略；这些逻辑固定在 NeoFlow 控制面。
2. 1.x 的每个功能都必须能独立服务于基础 SDK 使用者，不以“为 2.0 打基础”为立项理由。
3. 控制面接入（任务拉取、事件上报）整体放在 2.0，做成可选能力，不改变 1.x 公开结构。
4. 线协议只做增量扩展；破坏性变更提升 `schema_version` 并保留旧版本可读一个 minor。
5. 轻量监控与单节点操作台属于本地能力：面板随宿主进程启停、默认只监听 `127.0.0.1`，
   不做独立部署的 Web 服务或多节点控制台。
6. 人工介入属于本地能力：等待状态落库、不依赖控制面，任何节点都可 signal 唤醒。
7. 对外集成以进程内 Python API 为唯一公开契约；不内置 function-calling / tool schema，
   面向 LLM 或编排平台的工具描述由适配层提供（2.0 控制面接入时定义）。
8. PenShot 等宿主集成能力只完善单节点任务闭环：可靠事件、幂等提交、结构化查询和
   执行策略均在当前节点内完成；不新增消费者组、分布式锁、跨节点任务认领或远程控制面。
9. PenShot 等宿主负责业务投影、工作流和回调安全；NeoTask 不实现剧本领域模型，
   也不承担 NeoFlow 的 DAG、状态推进或任务下发职责。

---

## 一、版本总览

| 版本   | 主题                             | 状态                       |
| ------ | -------------------------------- | -------------------------- |
| v1.0.x | 基础任务池、定时调度、分布式基础、可观测性基础 | 已发布          |
| v1.1.0 | 本地任务能力补全                 | 已发布                     |
| v1.1.1 | 稳定性与升级体验修复             | 已发布                     |
| v1.1.2 | 调度精度与执行器配置修复         | 已发布                     |
| v1.2.0 | 性能优化与基准测试、轻量监控     | 已发布（2026-11-20）       |
| v1.2.1 | v1.2 剩余性能候选收尾            | 已发布（2026-11-22）       |
| v1.3.0 | 人工介入（等待状态与信号唤醒）   | 已发布（2026-11-26）       |
| v1.3.1 | v1.3 收尾修复（指标/校验/口径/执行器配置） | 已发布（2026-11-27） |
| v1.4.0 | 单节点操作台、任务列表语义与监控导出 | 已发布（2026-12-03）       |
| v1.4.1 | v1.4 操作台收尾与发布验证        | 已发布（2026-12-04）       |
| v1.4.2 | pause 屏障修复（在途 pop 与恢复竞态） | 已发布（2026-12-04）   |
| v1.5.0 | 周期任务单节点去重、分组并发与限流 | 已发布（2026-12-06）       |
| v1.5.1 | v1.5 收尾加固（生命周期缓存竞态与分组状态上界） | 已发布（2026-12-06） |
| v1.6.0 | 单节点可靠事件、持久化 Outbox 与终态重放 | 已发布 |
| v1.7.0 | 幂等提交、结构化任务查询与执行策略 | 已发布（2026-12-09） |
| v1.7.1 | 分布式锁可靠性加固（续期 / 丢失 / fencing） | 已发布（2026-12-11） |
| v1.8.0 | 执行扩展点与吞吐治理             | 已发布（2026-12-13）       |
| v1.9.0 | 生产运维、调度增强与多进程部署   | 已发布（2026-12-14，见 v1.9 计划） |
| v1.10.0 | 嵌入体验与本地运维              | 已发布（2026-12-16）       |
| v1.11.0 | 单父任务依赖与执行策略          | 已发布（2026-12-16，release #102，见 v1.11 计划） |
| v1.12.0 | 生产预设、事件驱动等待与扩展配方 | 已发布（2026-12-18），见 v1.12 计划 |
| v1.13.0 | 流式回收、预算护栏、重试分类与智能体实践 | 已发布（2026-12-20），见 v1.13 计划与测试报告 |
| v1.14.0 | 1.x 本地数字员工底座（BlackboardPort / Session / Evals / C4b） | 已发布（2026-12-27），见 [evolution-roadmap.md](./evolution-roadmap.md) |
| v1.15.0 | 1.x 数字员工底座 P2（预算作用域 / HITL 元数据 / Agent 身份 / MCP / 向量 extras / engine async with / 契约预算透传） | 已发布（2026-12-31），补丁 1.15.1（2026-12-31）；2.0 core 已继承 |
| v2.0.0 | NeoFlow 执行面接入（DAG 契约消费） | 待发布：C1–C6 已实现（四端口、Redis Streams 与 HTTPS Webhook 适配器、多目标出站、任务级暂停/恢复、指标/结构化日志、混沌/性能/示例/升级指南，2026-12-22）；真实 NeoFlow 0.3 联调通过（成功/取消/Lease/Checkpoint/Inventory/pause-resume，5 例）；core 已合并 1.15.1 基线 |

> 沙箱不再占用核心 minor：作为可选伴随组件 `neotask-sandbox` 独立发布（1.0 起），
> 见第七点七 / 七点八节。

**维护策略**：`releases/release_1.x` 只维护**当前最新的 1.x minor**（补丁版，`always-bump-patch`）。
新 minor（如 1.8.0）发布后，维护线同步到该版本，上一 minor（如 1.7.x）即停止补丁支持；
hotfix 从维护线发布后需回流 `main` / `dev`。1.8 / 1.9 均属 1.x，不单独开维护分支。

> **v1.14 起**：产品决定开放 1.x 新功能 minor（v1.14）；`always-bump-patch` 补丁约束仍适用于 1.13.x 及之前的维护，1.14 的功能提交走 1.x minor 发布流程。候选与判定标准见 [evolution-roadmap.md](./evolution-roadmap.md)。

---

## 二、v1.1.0 — 本地任务能力补全

**目标**：在不引入任何控制面前提下，把本地执行能力补全到可直接支撑生产任务的程度。

> **实现依据**：本节范围已由 [neotask-v1.1.0-design.md](./neotask-v1.1.0-design.md) 定稿细化，
> 其中第 5 项 Blackboard 在 v1.1 收缩为仅 Memory 后端（v1.14 起已端口化并支持 Memory / SQLite / Redis 三后端），
> 第 7 项外部 task_id 在 1.0.x 已基本落地、本版本仅补 `task_exists()` 的重复提交校验。与本文档冲突处以设计文档为准。

### P0 功能项

#### 1. Checkpoint 断点续跑（已交付）
- `save_checkpoint(state)`：执行器写入中间状态，持久化到任务记录（Memory / SQLite / Redis）。
- `load_checkpoint()`：执行器读取上次状态。
- `pool.submit(..., resume_from_checkpoint=True)`：重试时从 checkpoint 恢复。
- `task.checkpointed` 事件纳入事件总线。
- `get_task(task_id)` 返回中体现 checkpoint 存在性。
- 三后端均已实现：SQLite 多语句事务、Redis Lua 原子更新，历史版本按 `checkpoint_keep_versions` 淘汰。
- 用法见 `examples/20_checkpoint.py`。

#### 2. 成本与耗时采集（已交付）
- 任务元数据标准化 `cost_tracking` 字段：
  `{tokens_in, tokens_out, api_calls, estimated_cost, currency}`
- `report_cost(...)`：执行器上报成本（与 `report_progress` 同风格）；执行器外使用
  `pool.report_cost(task_id, ...)`，终态任务仍可追加用量。
- 耗时拆分：`queue_wait_ms`（排队等待）+ `duration_ms`（执行耗时）。
- `pool.get_cost_summary(task_ids)`：聚合接口；币种混用标记为 `MIXED`。
- `task.completed` / `task.failed` 事件信封携带 `cost` 字段（`task.completed` 仅在
  上报过成本时包装为 `{"result": ..., "cost": ...}`，否则保持原始结果契约）。
- 用法见 `examples/18_cost_tracking.py`。

#### 3. 父子任务关联字段（已交付）
- 任务元数据增加：`parent_task_id`（未引入 `child_count` / `completed_children`）。
- 查询接口：`pool.get_children(task_id)`、`pool.get_parent(task_id)`；SQLite 建
  `idx_tasks_parent` 索引，Redis 维护父集合索引。
- **不做自动汇总触发**：父任务完成判断由调用方或控制面决定，NeoTask 不越界。
- 用法见 `examples/19_parent_child.py`。

#### 4. 自定义失败状态（已交付）
- `report_failure(reason=...)`：执行器标记业务级失败（如 `qa_failed`）。
- `task.failed` 事件携带 `reason` 字段，区别于系统异常。
- 收尾语义与持久化细节见设计文档决策 2；用法见 `examples/17_business_failure.py`。

#### 5. 共享上下文读写原语（Blackboard，已交付；v1.14 三后端化）
- `context_set(key, value, ttl=..., scope=...)` / `context_get(key, scope=...)` / `context_delete(key, scope=...)`（含 `_async` 变体）。
- v1.1 仅实现 Memory 后端；v1.14 起统一为 `BlackboardStore` 端口，Memory / SQLite / Redis 三后端可用，并支持
  `TaskPool` / `TaskScheduler` 的 `blackboard_store=` 注入。
- 命名空间通过 `scope` 隔离（如 `task:<id>` / `group:<g>` / `session:<s>`，`None` 为全局）；支持可选 TTL 与全局条目上限
  `blackboard_max_entries`（按最近访问 LRU 淘汰）。外部后端只支持 JSON 可序列化值，并发写同一键以最后一次写入为准。
- Memory 后端保持进程内 dict + 惰性 TTL 清理与同步调用兼容；SQLite / Redis 后端可跨进程共享，SQLite 随基础包提供，
  Redis 需 `neotask[memory-redis]`（`neotask[memory-sqlite]` 为别名）。
- Blackboard 仍是本地 SDK 共享上下文，**不承担跨服务契约数据传递职责**；用法见 `examples/21_blackboard.py`。

#### 6. 事件类型补全（已交付）
- 已有：`task.created` / `task.started` / `task.completed` / `task.failed` /
  `task.cancelled` / `task.retry` / `task.progress` / `task.status_changed` /
  `task.deleted` / `task.reclaimed`
- 新增：`task.checkpointed`、`task.cost_reported`
- 信封字段（`timestamp` / `node_id` / `schema_version`）已稳定，协议见契约文档第 8 节。
- 统一由 `neotask.EventType` 常量提供，禁止裸字符串。

#### 7. 外部指定 task_id（已交付）
- `pool.submit(data, task_id=..., priority=...)`：支持外部传入 ID。
- `pool.task_exists(task_id)`：幂等检查。
- 定稿：公开名沿用既有 `pool.task_exists()`（未新增 `has_task()` 别名），
  重复提交同一 ID 抛 `TaskAlreadyExistsError`；`TaskScheduler` 补齐 `task_exists_async()`。
  用法见 `examples/16_custom_task_id.py`。

### 验收标准

- Memory / SQLite / Redis 后端下所有功能可用（Blackboard 自 v1.14 起三后端统一），每项配示例与测试，
  新增模块行覆盖率 ≥80%。
- 线协议与契约文档一致，不出现文档未覆盖的公开字段。

### 发布收尾清单

- [x] 协议契约页：[neotask-execution-contract.md](./neotask-execution-contract.md)
- [x] `src/neotask/core/checkpoint.py` 覆盖率 75.6% → 100%（补齐 sync 分支与上下文读取）
- [x] `TaskEngine` 的 `checkpoint_repo` 注入路径补测试
- [x] README / README_zh 状态同步（v1.1 已交付、架构图去掉“规划”标注、链接契约页）
- [x] release-please 依据 conventional commits 生成 1.1.0 与 CHANGELOG（不手改）
- [x] 发布说明提示 1.0.x 升级：checkpoint 表启动时自动创建，历史任务耗时回填运行
      `scripts/migrate_task_metadata.py`（v1.1.2 发布说明已覆盖）
- [ ] 官网 API 文档同步（外部站点，独立跟踪）

---

## 二点一、v1.1.1 — 稳定性与升级体验修复

**目标**：不新增公开能力，只修复 1.1.0 暴露的启动期稳定性与升级可用性问题，
语义保持向后兼容。

### 修复项

- **SQLite 老库并发升级**：同一 1.0.x 库被多仓储/多进程同时打开时，重复
  `ALTER TABLE ADD COLUMN` 会抛 `duplicate column name` 导致启动失败；改为容忍
  重复列并继续，其它错误照常抛出。
- **启动期完成 schema 升级**：`TaskRepository` / `CheckpointRepository` 增加
  `ensure_ready()`，SQLite 后端建表、补列与 `task_checkpoints` 建表提前到
  `TaskPool.start()` / `TaskEngine.initialize()`，使“新列在启动时自动补齐”成为真实
  保证，升级失败在启动阶段暴露，首个任务不再承担 DDL 延迟。
- **start() 就绪语义**：`TaskPool.start()` 等组件初始化完成后再返回，启动失败
  直接抛出原始异常，不再留下“半启动”状态。
- **依赖可用性**：`neotask[redis]` 的 redis-py 上界由 `<6` 放宽到 `<8`
  （4.5–7.x 验证可用；8.x 的 RESP3 `HELLO` 与旧版 Redis/Memurai 3.2 不兼容）。
- **指标读取并发安全**：`get_summary()` / `get_full_summary()` /
  `to_prometheus_format()` 与 worker 记录共用同一把锁，避免遍历样本 deque 时
  并发 append 抛 `deque mutated during iteration`（压测下可复现）。

### 验收标准

- 1.0.8 真实库在 1.1.1 下启动即完成补列与 checkpoint 建表，历史任务可正常读取。
- 并发初始化回归用例通过，重复补列不再抛错。
- 全量测试通过；redis-py 5.x / 7.1 下 Redis 与 checkpoint 用例均通过。

---

## 二点二、v1.1.2 — 调度精度与执行器配置修复

**目标**：不新增公开能力，修复真实环境验证中暴露的调度精度、取消语义与执行器
配置失效问题，语义保持向后兼容。

### 修复项

- **时间轮延时抖动**：槽位相位改用单调时钟 `perf_counter` 并取最近滴答；执行前
  容忍半个 tick 的提前量，消除 Windows 上 `time.time()` 约 15.6ms 粒度导致的
  整槽推迟。实测 0.2–1.0s 延时任务触发开销由 +67～+159ms 降至数十毫秒。
- **时间轮取消/删除语义**：`TaskScheduler.cancel()` / `delete()` 同步把任务移出
  轮盘；停机 drain 跳过非 PENDING 终态任务，避免已取消任务被重新入队执行。
- **执行器配置生效**：显式 `executor_type="thread" / "process" / "class"` 时，
  同步函数不再被包装成协程；字符串配置在 `TaskPoolConfig` 构造时归一化为
  `ExecutorType` 枚举。默认 `ASYNC` 行为保持不变。
- **顶层导出补齐**：`TaskEngine` / `EngineConfig` 可从 `neotask` 包根导入，
  与文档示例一致。

### 验收标准

- 时间轮单测覆盖最近槽位取整、半 tick 容忍、跨回调的槽位推进；延时任务在
  真实机器上的触发开销不超过「半 tick + 调度开销」量级。
- 取消/删除轮内任务后，轮盘计数归零且停机后状态保持 `cancelled`，任务体不执行。
- thread 执行器任务运行在 `neotask-worker` 线程；process 执行器任务运行在子进程。
- 全量测试通过；23 个示例与 Redis/SQLite 真实环境验证通过。

---

## 三、v1.2.0 — 性能优化与轻量监控

**目标**：以基准测试驱动性能优化，交付 `get_metrics()` 快照与定时推送，形成性能可观测闭环。

### 已落地基线（1.0.x / 1.1 已有，不再排期）

- 批量提交：`dispatch_many` 对任务写入与入队各做一次批量操作（SQLite `executemany_transaction`、
  Redis pipeline / `push_batch`、Memory 批量入队）。
- SQLite 索引：`idx_tasks_status`、`idx_tasks_priority`、`idx_tasks_created_at`、`idx_tasks_parent`。
- Memory 任务仓储已是 `Dict[task_id, Task]` 索引查找。
- 优先队列已是 `heapq`。
- 进度上报节流：`progress_flush_interval` / `progress_flush_delta`（事件仍实时推送）。
- SQLite：WAL + `synchronous=NORMAL` + `busy_timeout`，连接经专用 loop 复用并支持跨仓储共享。

### 基准基线（2026-11-20 复测）

`benchmarks/run_baseline.py` 全量运行（Windows / Python 3.11 / 8 workers /
每轮 1000 任务、3 轮交替取中位）：

- 单任务提交调用：p50 0.14ms / p95 0.38ms / p99 0.46ms（200 次采样）
- 批量提交：逐条 2189 tasks/s，`submit_many` 7310 tasks/s，配对加速比中位 3.09x（2.49x ~ 3.34x）
- 高并发执行（1000 任务，1/4/8/16/32/64 并发，3 轮正反交替取中位）：
  吞吐 1912 → 3271 tasks/s（峰值 16 并发，1.71x）；p50 延迟 379ms → 215ms。
  本次整机比上一轮快（memory 零写基线 1311 → 2583 tasks/s），并发扩展比在历次
  运行间波动 1.1x ~ 1.7x、峰值档位也不固定，只能看量级；EventBus 在并发 >1 时
  仍会积压生命周期事件，任务完成与事件派发的串行路径仍是待查项。
- 高并发调度开销优化后（8/64 并发，1000 任务，5 次交错配对取中位）：
  c=8 吞吐 2587 → 3730 tasks/s、p50 277ms → 202ms；c=64 吞吐 2639 → 3506 tasks/s、
  p50 272ms → 209ms。配对加速比中位 c=8 1.64x（1.52/1.64/1.69）、c=64 1.45x
  （1.32/1.45/1.71）。归因：`Task.clone` 单独 1.45x / 1.71x；预取快路径在吞吐
  噪声内，但确定性省掉每任务一次 `wait_for` 调度（单次 12.7us → 0.16us）。
- 进度上报频率（1000 任务、8 并发、每任务 0/1/10/100 次；订阅方为只计数的空回调）：
  - 优化后 无订阅：3073 / 2419（0.79x）/ 1941（0.63x）/ 1035 tasks/s（0.34x），
    事件积压恒约 1.7k 条（仅生命周期事件），排空约 60ms，progress 投递 0 条。
  - 优化后 有订阅：3101 / 2538（0.82x）/ 1961（0.63x）/ 858 tasks/s（0.28x），
    积压 2.7k / 11.7k / 101.7k 条，排空 0.09s / 0.30s / 2.26s，投递 1k / 10k / 100k 条。
  - 优化前（无订阅，内部处理器全局订阅）：0.92x / 0.74x / 0.29x，
    积压 2.7k / 11.7k / 101.7k 条，排空 0.2s / 0.75s / 5.2s。
  - 结论：无订阅时 progress 事件不再入队，积压与排空开销消失；有订阅时事件仍逐条
    派发，但内部处理器不再空跑，排空从 5.2s 降到 2.3s。单次上报约 6us 的调用成本
    与订阅无关，100 次/任务仍只有 0.28x ~ 0.34x。后续候选：进度事件合并/节流、
    批量落库与队列有界化。
- Checkpoint 写入开销（1000 任务、8 并发、256B 状态、每任务 0/1/5 次写入）：
  - memory：0 写 2235 tasks/s；1 写 2010（0.90x），单次 `save_checkpoint` p50 49us，
    每写增量约 0.05ms；5 写 1290 tasks/s（0.58x），p50 50us，每写增量约 0.07ms。
  - sqlite（写入成本优化后）：0 写 623 tasks/s；1 写 399（0.64x），单次写入
    p50 6.64ms / p95 16.31ms，每写增量约 0.90ms；5 写 148 tasks/s（0.24x），
    p50 7.60ms / p95 14.61ms，增量约 1.03ms。
  - 优化前同参数：0 写 503 tasks/s；1 写 242（0.48x），p50 13.1ms；5 写 84（0.17x），
    p50 13.8ms。
  - 结论：sqlite 单次提交成本已降到约一半，高频 Checkpoint 的主要剩余成本是
    aiosqlite 逐语句往返（每次写约 0.2–0.4ms）与任务存储本身的串行写锁。
- 监控快照成本（1000 任务排队 + 队列暂停、100 次 `get_metrics_async`，memory 后端）：
  p50 295us / p95 542us / p99 801us；每次快照的 `queue_depth_by_priority` 总和与
  队列大小一致。memory 后端的按优先级计数与最早 PENDING 时间均为 O(队列长度) 扫描，
  按 1s 采样间隔可接受；SQLite 走 `GROUP BY` / `MIN(created_at)`，Redis 走 pipeline
  `ZCOUNT` / SMEMBERS + 分批 MGET（每 500 条一次往返）。

> 单轮吞吐波动可达 2–3 倍，横向对比请保持机器与参数一致，并比较配对中位数。

### P0 性能优化（已交付）

#### 1. 基准测试套件
- 新增 `benchmarks/` 目录，覆盖：
  - [x] 单任务提交延迟
  - [x] 批量提交吞吐（1000 条，验证相对逐条提交量级提升）
  - [x] 高并发执行（1000 任务）
  - [x] 进度上报频率对吞吐的影响（每任务 0/1/10/100 次，含事件积压与排空）
  - [x] Checkpoint 写入开销（memory / sqlite × 每任务 0/1/5 次写入）
  - [x] 监控快照成本（1000 排队任务 × 100 次 `get_metrics`，校验队列深度总和）
  - [x] 事件派发吞吐（异步/同步单订阅方，10 万事件 × 3 轮）
- 每次版本发布跑基准，数据记入 CHANGELOG，防止性能回退。

#### 2. 高并发调度开销（已交付）
- 批量出队现状：默认预取路径（`enable_prefetch` + `enable_batch_pop`）本来就按批出队，
  2000 任务只触发 105 次 `pop`、平均批 19 条；直接模式（关闭预取）仍逐条取，避免
  整批落到单个 worker。真正拖慢 50+ 并发的是每任务的拷贝与取任务调度，而不是出队次数。
- `Task.clone()`：只深拷贝 `data` / `result` / `cost_tracking`，时间戳、枚举、字符串
  直接共享。`copy.deepcopy` 对 `datetime` 走 reduce 协议（单次约 9us），而内存后端
  每个任务要整对象拷贝 3 次（提交、状态迁移、完成），单次 23us → 4us。
- `MemoryTaskRepository` 全部读写改用 `clone()`；`TaskPrefetcher.get` 在本地队列非空时
  走 `get_nowait`，只有为空才进 `wait_for`，省掉每任务一次 Task 创建 + 定时器。
- 定位依据：cProfile 下 `copy.deepcopy` 占 64 并发总耗时的约 40%（根调用 3 次/任务，
  递归调用 22 万次）；把 `deepcopy` 变恒等时 c=64 吞吐 2509 → 4471 tasks/s。
- 验证：同机 5 次交错配对，c=8 1.64x、c=64 1.45x；全量测试通过。
- 剩余候选：任务完成路径串行化（生命周期状态迁移 + 事件派发仍共享消费循环）。

#### 3. 事件派发优化（已交付）
- EventBus 在事件类型无订阅方且无全局订阅时直接丢弃，不再入队空跑消费循环。
- 内部计数器与指标处理器改为按生命周期事件类型订阅（不再全局订阅），
  `task.progress` 等高频事件在无人订阅时完全不进入事件总线。
- 验证：全量测试 866 passed / 12 skipped；基准复测见上，无订阅进度上报的事件
  积压与排空开销消失，有订阅时排空 5.2s → 2.3s。

#### 4. SQLite 写入成本优化（已交付）
- 自动提交模式（`isolation_level=None`）下 `commit()` 直接返回：每条语句自成事务，
  commit 没有可提交内容，原先每次单语句写入还要多付一次跨 loop 派发（约 0.2ms）。
  显式隔离级别与手动 `BEGIN`（`in_transaction` 为真）仍照常提交。
- `save_checkpoint` 仅在累计版本超过 `checkpoint_keep_versions` 时执行 prune，
  窗口内跳过每写一次的 DELETE 事务（SQLite 下约 0.65ms）。
- 定位依据：同线程 `sqlite3` 单事务仅约 0.04ms，成本几乎全在 aiosqlite 逐语句往返
  与跨 loop 派发；单任务 sqlite 路径有 12 次跨 loop 操作，其中约 5.4 次是空转 commit。
- 验证（同机交错 A/B，400 任务 × 3 轮中位，两次配对取比值）：0 写吞吐 1.36x / 1.41x；
  1 次 checkpoint 1.51x / 1.56x，单次写入 p50 13.2–13.5ms → 5.5–5.6ms；
  5 次 checkpoint 1.65x / 1.75x。全量套件 866 passed / 12 skipped。
- 收尾：任务创建 + 入队合并为单事务、提交路径的独立容量查询见第 5 节；
  剩余候选：直接模式批量出队（需兼顾 worker 间公平）。

#### 5. 事件派发与提交路径收尾（v1.2.1，已交付）
- EventBus 消费循环按批取事件（上限 256 条）后仍逐条处理，事件顺序契约不变；
  同步回调在消费循环内直接调用，异步回调单订阅方直接 `await`、多订阅方才 `gather`，
  省掉每个事件为回调创建 Task 的开销。
- `TaskPool` 移除无人读取的 `FutureManager` 及完成/失败/取消事件处理器；内部计数器与
  指标合并为一个订阅处理器（未启用指标时是同步函数），生命周期事件的内部分发从
  「每事件一个协程」降为直接调用。
- SQLite 新增 `save_if_absent_and_enqueue`：单个 `BEGIN IMMEDIATE` 事务内完成
  「写任务 → 容量校验 → 入队」，提交路径从 3 次跨 loop 往返降为 1 次，容量校验
  不再是独立的 `COUNT(*)` 往返。
- 验证（同机交错 A/B，Windows / Python 3.11）：
  - EventBus 微基准（12 万事件、6 轮交错）：单异步订阅 16.5k → 224k events/s
    （配对中位 12.8x），同步订阅 15.5k → 245k（16.3x），6/6 轮提升。
  - 进度场景（1000 任务 × 100 次上报、有订阅）：事件排空 3.8–6.7s → 0s
    （任务结束时 10 万条 progress 事件已全部消费），4/4 轮。
  - 内存并发（1000 任务，8 轮交替、每轮 3 次取中位）：c=8 吞吐 2103 → 2371 tasks/s
    （1.19x，7/8 轮），p50 339 → 299ms；c=64 在噪声内（配对中位 1.00，4/8 轮），
    与单轮波动 2–3 倍的方法学限制一致。
  - SQLite 顺序提交 300 任务：吞吐 64.6 → 92.8 tasks/s（配对中位 1.25x，补测 4 轮
    1.50x），p50 12.7 → 8.5ms，p95 36.5 → 20.1ms，7–8/8 轮一致改善。
  - 全量测试：unit 539 passed / 12 skipped，integration 87 passed / 1 skipped。

### P0 轻量监控（已交付）

#### 1. `pool.get_metrics()` / `get_metrics_async()` 快照接口
返回字段（同步调用无副作用；单项查询失败退化为 `None`/空值，不影响任务执行）：
- 各状态任务数：`pending` / `running` / `completed` / `failed`（事件驱动计数器）
- `worker_concurrency` / `active_workers`
- 按优先级队列深度 `queue_depth_by_priority`（四个档位恒存在，缺失补 0）
- `retry_queue_size`：自动重试已重新入队、仍在延迟窗口内等待执行的任务数
- `oldest_pending_age_seconds`：最早 PENDING 任务的等待秒数
- `storage_backend` / `storage_healthy`（健康检查未启用时为 `None`）
- `checkpoint_count`：全部 checkpoint 版本数；后端不支持时为 `None`
- `context_key_count`：仅 Memory 后端；其他后端为 `None`
- `timestamp` / `node_id`

#### 2. `pool.on_metrics(handler, interval=1.0)`
- 返回 `MetricsSubscription`；`cancel()` 线程安全、幂等。
- 首次推送立即执行，handler 支持普通函数与协程函数。
- 单次推送异常只记录告警，不中断订阅；停机时统一取消。
- `on_metrics_async()` 供已在事件循环内的调用方使用。

#### 3. 底层计数接口补齐
- `TaskRepository.oldest_pending_created_at()`：默认分页扫描；memory 遍历取最小，
  SQLite `MIN(created_at)`，Redis SMEMBERS + 分批 MGET（每 500 条往返一次）。
- `QueueRepository.count_by_priority()`：默认空字典；memory 堆扫描，SQLite `GROUP BY`
  （走 `idx_queue_order`），Redis pipeline `ZCOUNT`。
- `CheckpointRepository.count()`：默认 `None`；memory 聚合版本数、SQLite `COUNT(*)`、
  Redis SCAN `ckpt:*` + pipeline `HLEN`。
- `MemoryContextStore.count()`；`WorkerPool` 维护延迟重试任务集合，开始执行/取消/删除时清除。

#### 4. 监控指标纳入性能观测
- 基准测试新增快照成本场景，队列深度与真实队列大小交叉校验；
  用法见 `examples/22_metrics.py`。

### 验收标准
- 基准测试显示批量提交吞吐提升、查询延迟下降，无性能回退（优化前后数据记入 CHANGELOG）。
- `get_metrics()` 字段完整、示例可运行；`on_metrics` 推送可取消且异常隔离。
- memory / SQLite / Redis 三种后端的新增计数接口均有测试覆盖。

---

## 四、v1.3.0 — 人工介入（Human-in-the-loop）

**目标**：任务可以持久停在“等待外部信号”的状态（人工审批、人工校验、外部事件），信号到达后自动恢复执行；不依赖控制面，Memory / SQLite / Redis 语义一致。

**为什么单独一个 minor**：v1.3 改的是公开状态机与事件契约，v1.4 改的是导出与恢复边界；两套语义分开验证，避免状态机变更与恢复/停机语义同时落地。

**原则**：

- 等待是执行面能力：进入等待立即释放 worker 槽位，不占并发、不参与执行超时。
- 状态必须落库：进程重启、节点崩溃、换节点后仍可查询、可唤醒。
- 恢复复用 checkpoint 语义，不引入第二套持久化。
- 线协议只做增量扩展：新增一个状态值与两个事件，事件信封 `schema_version` 保持 `1`。

### 1. 状态与事件契约

- 新增 `TaskStatus.WAITING = "waiting"`，非终态。
- 状态定义规范：`TaskStatus` 统一定义为标准 `str, Enum`，成员名大写、值保持小写
  （`PENDING = "pending"`、`WAITING = "waiting"`）；显式 `__str__ = str.__str__`，
  保证 Python 3.8–3.12 下 `str(status)`、`status.value` 与 JSON 序列化一致输出小写值。
- 事件定义规范：`EventType` 保持大写常量类 + 小写线上名（`WAITING = "task.waiting"`），
  不改成 Enum——避免 3.11 `str`-Enum 格式化差异，订阅方式与裸字符串逐字节等价。
- 兼容约束：SQLite 落库值、Redis `status:*` 键名、事件 payload 的
  `old_status` / `new_status` 均保持小写；新增 `TaskStatus.from_value()` 供反序列化。
- 允许的转换：

  ```
  running → waiting      （Handler 主动挂起）
  waiting → pending      （signal 唤醒，重新入队）
  waiting → cancelled    （人工取消）
  waiting → failed       （等待超时）
  ```

- 新增事件（注册进 `EventType`，同步契约文档 8.2）：
  - `task.waiting`：`{old_status, signal, timeout_at?}`，每次进入等待发布一次。
  - `task.signal_received`：`{signal, payload}`，唤醒时发布；随后走常规 `pending → running` 与 `task.started`。
- `signal` 是业务等待键（如 `"approval"`），同一任务多次等待靠它区分。

### 2. 挂起与唤醒 API

- Handler 内：`payload = await neotask.wait_for_signal("approval", timeout=None)`
  - 首次执行：保存等待键与可选超时，状态转 `waiting`；Worker 捕获内部挂起信号后出队、释放槽位、不完成 future。
  - 唤醒后：任务以 `pending` 重新入队并重新执行 Handler；`wait_for_signal` 命中已到达的等待键时直接返回 `payload`。
  - 语义是“可重入重放”：与自动重试同一约定，Handler 从最近 checkpoint 恢复，避免重复副作用。
- Handler 外：`pool.signal(task_id, payload=None)` / `signal_async`
  - 只接受 `waiting`，先到先得；重复 signal 返回 `False`，不产生二次副作用。
  - 成功：写入 payload → 状态置 `pending` → 重新入队 → 发布 `task.signal_received`。
  - 任务已取消/已结束返回 `False`。
- 查询与取消：`list_by_status(WAITING)` 三后端通用；`cancel()` / `delete()` 接受 `waiting`，删除后迟到的 signal 返回 `False`。

### 3. 等待语义

- 进入等待前确保存在可恢复 checkpoint（执行器未保存且无历史版本时以空状态占位保存一次）；signal payload 通过保留键 `task.data["__signal__"]` 注入，业务不得占用该键。
- payload 被 `wait_for_signal` 消费后清除，并记录等待序号，避免同一任务用同一等待键二次挂起时误命中旧信号。
- 默认不超时（等人没有系统超时）；显式传 `timeout` 或配置 `waiting_timeout` 时，到期转 `failed` 且 `failure_reason="waiting_timeout"`，由调度线程扫描触发。
- 等待任务不参与 RUNNING 超时回收、心跳续期与故障回收；节点下线不影响等待任务，任何节点都可 signal。
- 等待期间不触发自动重试；自动/手动重试与等待互斥。

### 4. 执行与可观测

- WorkerPool 进入等待时释放并发槽位：`running - 1`、`waiting + 1`，唤醒后反向。
- `get_stats()` / `get_metrics()` 增加 `waiting`；内置 `WebUIServer` 页面展示等待计数与 `waiting` 任务列表（`/api/tasks?status=waiting`），并提供 `list_tasks(status, limit, offset)` 查询接口。
- 并发回归：单 worker 下等待任务不阻塞其他任务。

### 5. 兼容与迁移

- 无 schema 迁移：SQLite `status` 是文本列，Redis `status:*` 集合按状态名自动索引。
- `TaskStatus` 改为 `str, Enum` 后，`str(status)` 从 `TaskStatus.PENDING` 变为 `pending`；
  这是日志/展示口径变化，`.value`、JSON 与存储值均不变，需在 CHANGELOG 注明。
- 旧版本读到 `waiting` 必须视为非终态，不得重新入队或回收；契约文档补充该约束。
- 2.0 上报自动携带新事件，控制面按 `task_id` 幂等推进。

### 验收标准

- 三后端：进入等待 → 重启进程 → signal → 任务完成；SQLite / Redis 验证跨实例唤醒。
- 状态机拒绝非法转换（signal 非 waiting、waiting 直接 success、重复 signal）。
- 等待期间不占 worker 槽位；取消/删除等待任务后 signal 无效。
- 事件顺序：`task.waiting` → `task.signal_received` → `task.started` → `task.completed`。
- 等待超时转 `failed` 且 `failure_reason="waiting_timeout"`。
- 枚举规范：成员名全部大写、值全部小写；`str()` / `.value` / JSON 三种输出一致，
  `from_value()` 能还原全部成员；旧库中的小写状态值反序列化结果不变，3.8–3.12 CI 通过。
- 契约文档（状态表、转换图、事件表、保留键）先于实现更新，ARCHITECTURE 的 `TaskStatus` 枚举表同步 `WAITING` 与 `str, Enum` 规范；新增示例 `examples/23_human_in_the_loop.py`；全量套件通过。

---

## 五、v1.4.0 — 单节点操作台、任务列表语义与监控导出

**目标**：把 v1.3 的等待语义落到可操作的本地运维面——提供嵌入式单节点操作台（查看与 signal / cancel / retry），修正任务列表的排序与分页语义，并补齐 Prometheus 导出与可靠性边界。

**为什么单独一个 minor**：新增公开 HTTP 端点与三后端创建时间索引，属于公开行为面扩展；仍以可选依赖提供，不改变核心 API 与线协议。

**原则**：

- 操作台只服务当前节点，不做多节点聚合、任务下发等控制面职责。
- 默认只监听 `127.0.0.1`；写接口强制 JSON body + 同源校验，可选 `token`。
- 不提供删除操作（不可逆）；操作集合限定为 signal / cancel / retry。
- 面板随宿主进程生命周期启停，不做独立部署的 Web 服务。

### P1 任务列表排序与分页语义

#### 1. 三后端 `list_by_status` 统一排序
- 排序键：`created_at DESC, task_id`，结果稳定、分页可复现。
- SQLite `ORDER BY created_at DESC, task_id`；memory 在锁内按 `created_at` 倒序后截断。
- Redis 新增 `neotask:tasks:created` ZSET（score = 创建时间戳）与升级回填标记，
  用 `ZREVRANGE + MGET` 读取；创建、删除与终态清理路径同步维护索引。

#### 2. `list_tasks(status=None)` 语义
- 不再“每个状态各取 `limit // 5` 拼接”；新增 `TaskRepository.list_recent(limit, offset)`：
  - memory 排序后切片；SQLite 走 `created_at` 索引；Redis 走创建时间 ZSET。
  - base 默认实现按各状态取 `offset + limit` 后合并排序，供自定义后端沿用。
- `TaskPool` / `TaskScheduler` 的 `list_tasks` 返回稳定顺序；Web `/api/tasks` 增加 `total`，支持 offset 分页。

### P1 单节点操作台

#### 1. 只读视图
- `GET /api/tasks`：状态筛选 + 分页 + `total`；`status=all` 走 `list_recent`。
- `GET /api/tasks/{task_id}`：payload、失败原因、重试次数、checkpoint 版本、父子关系。
- 页面：状态计数 chips、任务表、详情抽屉；具备空状态、结果数与轮询暂停。

#### 2. 操作端点
- `POST /api/tasks/{task_id}/signal`：仅 `waiting` 生效，body 为 payload。
- `POST /api/tasks/{task_id}/cancel`：`pending` / `running` / `waiting`。
- `POST /api/tasks/{task_id}/retry`：`failed` / `cancelled`，可选 `delay`。
- 端点复用 `pool.signal/cancel/retry` 语义并返回结构化结果；失败返回原因，操作写审计日志。
- 前端二次确认；`WebUIConfig.token` 可选，开启后写接口校验 `X-NeoTask-Token`；**不提供删除**。

### P1 监控导出器

#### 1. Prometheus 导出器（可选 extra）
- `pip install neotask[metrics]`。
- `MetricsExporter`：
  - 用户已有 HTTP 服务：`exporter.attach(app, path="/metrics")`
  - 无 HTTP 服务：`exporter.render()` 返回文本（供 Pushgateway 或自行暴露）
- 不做独立 Web UI，不做默认监听端口（除用户显式挂载）。

### P1 可靠性补强

#### 1. 崩溃恢复边界明确化（Checkpoint 交互已补测试）
- `create_pending_task()` 未入队记录重启后不自动执行，需在文档与 `get_metrics()` 中体现
  “未入队 pending”计数。
- Checkpoint 恢复与重启交互已有用例：
  `tests/unit/test_checkpoint.py::TestCheckpointResume::test_resume_across_restart_sqlite`。
- v1.3 的 `waiting` 任务重启后保持 `waiting`，不自动执行、不回收；signal 后按 `pending` 恢复。

#### 2. 优雅停机（配置已存在，补文档与边界用例）
- `drain_delayed_on_shutdown`（默认 `False`）已提供：停机时是否立即执行未到期延时任务。
- 周期任务、Cron 与 `waiting` 任务在停机期间的行为矩阵已由
  `tests/integration/test_shutdown_recovery_matrix.py` 覆盖：等待任务不会被 drain、
  不会被取消，Cron 定义跨重启保留且不补跑。

#### 3. 重试语义（已定稿）
- 自动重试、手动重试、Checkpoint 续跑三者交互见契约文档第 9 节：
  两种重试都保留并注入最近 checkpoint；`resume_from_checkpoint=True` 仅作用于新提交，
  与 `max_retries` 相互独立。
- 等待中的任务不进入自动重试；取消后迟到 signal 无效。

#### 4. 原子提交与恢复契约（v1.4.0 已发布）
- 即时任务在 SQLite / Redis 中原子完成创建与入队；Memory 在入队锁内校验容量。
- `TaskPool.submit_batch()` 默认整批全有或全无，不再出现“回滚前已执行”的窗口。
- `restore_pending` 区分曾成功入队与显式创建但从未入队的 PENDING 任务。
- 持久队列启动时恢复可执行 PENDING；容量拒绝、禁用队列和手动重试失败不会留下
  可被重启自动执行的任务。

### 验收标准

- 三后端分页顺序一致且可复现；`list_recent` 与 `list_tasks(None)` 有排序与分页用例。
- 操作台：signal / cancel / retry 在 waiting / running / failed 任务上的行为与核心 API 一致，无删除入口。
- 写接口默认仅本机可达；开启 token 后未携带返回 401，非法状态返回 400。
- Prometheus 导出器可挂载到 FastAPI 示例。
- 停机行为矩阵覆盖 `pending` / `running` / `waiting` / 周期任务，崩溃恢复边界在文档中有明确说明。

### 非目标

- 不做删除、多节点视图、远程控制台与完整鉴权/用户体系。
- 不做独立部署的 Web 服务，不默认监听公网地址。

---

## 五点一、v1.5.0 — 周期任务单节点去重与分组限流

> 状态：✅ 已发布（v1.5.0 / v1.5.1，2026-12-06）。示例：`examples/25_group_limits.py`；
> 设计：[周期 slot 认领](./neotask-v1.5-periodic-slot-claim-design.md)、
> [分组限流](./neotask-v1.5-group-limits-design.md)。

**目标**：保证单节点内重启、补跑和重复扫描时周期任务同一 slot 最多提交一次；补上
分组的并发上限与速率限制，让 API / LLM / 爬虫类任务可以独立节流。

**为什么单独一个 minor**：两项都改变公开行为面——周期执行 task_id 格式变更、`Task`
新增可选字段与配置项——但都不改线协议状态机与事件类型，保持 1.x 兼容。

**设计依据**（实现细节以设计文档为准）：

| 主题 | 设计文档 | 核心决策 |
| :--- | :--- | :--- |
| 周期任务单节点 slot 去重 | [neotask-v1.5-periodic-slot-claim-design.md](./neotask-v1.5-periodic-slot-claim-design.md) | slot 确定性 task_id（`PRD_{periodic_id}_{slot}`）复用三后端原子唯一写入；不新增 Redis 键族；跨实例认领后移 |
| 分组并发与限流 | [neotask-v1.5-group-limits-design.md](./neotask-v1.5-group-limits-design.md) | `Task.group` + `GroupLimit(max_concurrency, rate, per_seconds, burst)`；执行前非阻塞准入，未准入短延迟重新入队 |

### P0 周期任务 slot 去重

- 同一节点内同一 `(periodic_id, next_run)` 在重启、补跑和重复扫描时最多提交一次。
- 使用确定性 slot task_id 与存储层唯一键收敛重复提交，不新增分布式 claim 协议。
- 提交成功后、周期状态保存前崩溃，重启重放同一 slot 不产生第二条任务。
- 重复提交不记失败、不叠加 `run_count`、不写重复执行记录。
- 兼容约束：周期执行 task_id 改为确定性格式，禁止解析 ID；CHANGELOG 需注明格式变化。

### P0 分组并发与限流

- `submit` / `submit_many` / `submit_delayed` / `submit_interval` / `submit_cron` /
  `engine.submit` 增加 `group=`。
- 并发与速率双维度，任一不满足即不启动；限流等待不计入任务超时、不消耗重试预算、
  不改变任务状态。
- 挂起释放并发名额、唤醒重新准入；取消不泄漏名额；无法重新入队时回退为阻塞等待。
- 本版本只保证单进程内限制，不提供跨节点合计配额。

### 实施顺序

1. 执行契约补 `task_group` 可选字段（先文档后实现）。
2. slot helper + `_submit_once` 重复提交处理 + 单节点状态收敛。
3. `Task` 字段与三后端持久化（memory / SQLite / Redis）。
4. `GroupLimit` / `GroupGate` + worker 准入 + 回退路径。
5. API 透传、指标与日志、示例（`examples/25_group_limits.py`）、文档与 CHANGELOG。

### 验收标准

- 同进程并发扫描与重启重放同一 slot 只提交一次；崩溃窗口内重启无重复执行。
- 单进程内并发与速率严格不超限；未配置 `group` 的现有用法零行为变化。
- 三后端 `task_group` 往返一致，旧 SQLite 库启动自动补列；挂起 / 取消 / 重试 / 超时 /
  周期任务的交互用例齐全。
- 全量套件通过，空配置场景基准无可见回退。

### 非目标

- 不做跨实例周期任务认领、领导者选举或共享存储多进程协调。
- 不做周期任务不重叠执行（`no_overlap`）、跨时区 Cron。
- 不做跨进程配额、分组级暂停、运行中动态修改限流参数、分组内抢占。

---

## 六、v1.6.0 — 单节点可靠事件与持久化 Outbox

> 状态：已发布（2026-12-08）。设计：[单节点可靠事件与持久化 Outbox](./neotask-v1.6-reliable-events-design.md)；
> 实现细节与本文档冲突处以设计文档为准。

**目标**：让任务事件在进程重启后仍可查询、重放和补偿，可靠触发宿主回调；只服务当前
节点，不实现 NeoFlow 事件上报、远程 Webhook、消费者组或跨节点事件分发。

**为什么单独一个 minor**：事件持久化、消费者位点、重试和死信都会扩展公开事件契约，
并新增三后端存储结构，应与任务提交和查询能力分开验证。

**原则**：

- 任务状态变更与对应事件记录必须在同一次本地存储事务中提交，不能先提交状态再补写事件。
- 现有 EventBus 继续承担进程内实时通知；持久化事件是重放与恢复的事实来源。
- 只提供单节点消费者位点与投递状态，不提供集群消费者组、分布式租约或远程推送。
- 终态事件与进度事件分开制定保留策略；所有队列和存储必须有界，不能静默丢弃。
- Memory 后端只保证进程内可重放；SQLite / Redis 保证进程重启后可恢复。

### P0 可靠事件

#### 1. 持久化事件模型

- 新增稳定 `event_id`、任务内单调递增的 `sequence`，保留现有信封字段。
- 至少覆盖 `created`、`started`、`completed`、`failed`、`cancelled` 和 `retry`。
- 事件负载沿用执行契约，只做增量扩展，不引入剧本、FilmPlan 或阶段权重等业务字段。
- SQLite 使用事件表与索引；Redis 使用独立事件键族；Memory 使用进程内有界结构。

#### 2. 原子事件写入

- 终态状态迁移与事件写入由同一存储事务或 Lua 脚本完成。
- 创建、开始、取消和重试等关键事件遵循相同约束，避免崩溃窗口丢失。
- 存储失败时任务状态迁移必须一起失败，不得出现“状态已变但事件不存在”。

#### 3. 查询与重放

- 支持按 `task_id` 查询事件，并按 `sequence` 或 `event_id` 设置游标。
- 任务完成后仍可订阅或重放终态事件，重复投递由消费者按 `event_id` 去重。
- 游标非法、事件已清理等返回明确错误，不静默跳回最早事件。

#### 4. 单节点投递补偿

- 消费者位点、重试次数、下一次重试时间和死信原因持久化。
- 至少一次投递；消费者处理成功后才提交位点，异常进入有界重试。
- 超过重试上限进入死信，可查询、重放和清理；死信不参与任务执行重试。
- 投递队列满时提供背压或转入持久化待投递状态，不丢弃事件。

### P1 进度事件

- 进度历史独立存储、独立 TTL 和容量上限，避免高频进度挤占终态事件。
- 支持按游标增量读取；默认不承诺无限期保存所有进度快照。
- REST、SSE、CLI 等本地视图复用同一查询接口，不各自维护事件格式。

### 验收标准

- SQLite / Redis：任务终态提交后强制终止进程，重启仍可重放完整终态事件。
- 状态写入与事件写入故障注入时保持原子，不产生缺失事件或虚假事件。
- 消费者在提交位点前崩溃，重启后重复收到同一事件；提交位点后不再重复。
- 重试耗尽进入死信，事件积压达到上限时有明确背压或待投递状态。
- 三后端事件查询与重放语义一致；Memory 的进程内边界写入文档。

### 非目标

- 不做 NeoFlow 事件上报、远程 Webhook、SSRF 校验、DNS pinning 或证书校验。
- 不做集群消费者组、跨节点位点协调、分布式锁或领导者选举。
- 不实现剧本领域状态推进、DAG 编排或业务回调安全。

### 验收记录（2026-12-08）

- 功能/边界/集成：`tests/unit + tests/integration` 1149 passed / 21 skipped；
  崩溃验收 `test_event_crash_replay.py` 4/4（SQLite/Redis 各 2：强制终止后终态事件
  完整可重放；消费者未提交位点时重复投递、提交后不重复）。
- 混沌/分布式/legacy：chaos 20 passed；distributed 112 passed；tests/v.x 34 passed。
- 性能（300 任务 × 3 轮交错 A/B，事件开/关中位数）：memory 0.13s → 0.17s（1.28x）、
  SQLite 1.14s → 2.14s（1.87x）、Redis 0.74s → 0.84s（1.14x）；Redis 受益于 Lua 内嵌
  事件写入，SQLite 的开销来自每任务多 3 条事件及其索引，属显式开启后的预期成本。
- 突发完整性：SQLite 事件开启下单轮 1500 任务 / 4500 事件，消费者按序号 1..4500
  连续消费无缺漏，lag=0、无死信；容量拒绝保持原子（任务不落库）。

---

## 七、v1.7.0 — 幂等提交、结构化任务查询与执行策略

**目标**：补全单节点任务提交、发现和执行的可控性，使宿主能够幂等提交任务、按业务
元数据恢复任务关系，并为不同任务设置独立执行策略；不实现控制面或跨节点一致性协议。

**为什么单独一个 minor**：新增幂等记录、任务字段、查询接口和逐任务执行覆盖，均属于
公开 API 与存储契约扩展，与 v1.6 的事件投递语义相互独立。

**契约**：增量字段、摘要语义、错误码与 `wait_all` / 查询口径已写入
[执行面协议契约第 4.1 / 6 / 7 / 9 / 13 节](./neotask-execution-contract.md)（2026-12-09）；
实现以该契约为准，字段名与错误码不再随意调整。

### P0 幂等提交

#### 1. 业务幂等键

- 新增与 `task_id` 解耦的 `idempotency_key`，作用域限定为当前 NeoTask 存储。
- 原子保存幂等记录、原始提交参数摘要、`task_id` 和过期时间。
- 同键同参数返回原 `task_id`；同键不同参数返回明确的幂等冲突错误。
- 并发重复提交只产生一个原生任务；队列已满、存储失败和执行失败可明确区分。
- 幂等记录保留期限独立于任务 TTL，并提供清理策略与文档。

#### 2. 与宿主投影的边界

- NeoTask 只保证当前存储内的提交幂等，不参与 PenShot 业务投影事务。
- 宿主仍需按“业务意图 → 提交任务 → 更新投影”的顺序做补偿，不引入跨系统事务。

### P0 结构化任务元数据与查询

#### 1. 任务字段

- 新增 `task_type`、`batch_id`、`tags` 和任意 JSON `metadata`。
- 字段均为可选；旧任务与未填写字段的现有行为保持不变。
- 三后端持久化一致，SQLite 老库启动时自动补列。

#### 2. 查询语义

- 支持 `task_type`、`batch_id`、标签的等值查询，以及有限 AND 组合条件。
- 支持条件计数、稳定排序和分页；排序复用 v1.4 的稳定顺序契约。
- 为常用字段建立索引；任意 JSON 仅保证存储与读取，不承诺任意路径都可索引。
- 可索引的 metadata key 使用明确白名单或归一化索引，避免全表扫描承诺。
- 批量清理采用“查询 ID 后按 ID 删除”，不提供无界条件删除。

### P1 执行策略与结果契约

#### 1. 单任务超时与重试覆盖

- 单任务可覆盖 `max_retries` 和退避参数，未填写时继承全局配置；超时沿用既有逐任务
  `ttl` 字段（v1.7 不新增单独的超时字段），语义见契约第 12 节。
- 逐任务覆盖不改变等待、限流、检查点和取消语义，不消耗额外重试预算。
- `TaskPool`、`TaskScheduler`、`TaskEngine` 使用同一套参数与校验。

#### 2. 结构化错误

- 在保留现有字符串错误的前提下，增加错误码、异常类型、`retryable` 和堆栈引用。
- 业务失败与系统异常使用稳定错误码区分，宿主无需解析本地化文本。
- 旧消费者继续可读，新字段为增量扩展。

#### 3. 并行 `wait_all`

- 一次等待多个任务，共享截止时间并保留输入顺序。
- 单项失败不取消其他任务；结果元素为结果视图，不存在或未结束为 `null`。
- 同步与异步入口行为一致，避免逐任务串行等待放大总耗时。返回结构由 1.x 的
  `task_id → 结果` 字典改为输入顺序一致的结果列表（v1.7 明确的不兼容项，
  迁移方式见契约第 7.1 节）。

### 验收标准

- 同键并发 100 次提交只产生一个任务；重复请求返回稳定 `task_id` 和原参数摘要。
- 同键不同参数返回幂等冲突；过期后重新提交按新请求处理。
- 三后端元数据往返一致，常用查询走索引，计数与分页结果稳定。
- 单任务超时、重试和退避覆盖生效，未配置任务保持原全局语义。
- `wait_all` 的总等待时间不随任务数量线性累加，结果顺序与输入一致。

### 验收记录（2026-12-09）

- 功能/边界/集成：`tests/unit + tests/integration` **1240 passed / 21 skipped**
  （新增 v1.7 测试覆盖字段校验、摘要、查询模型、三后端幂等与结构化索引、
  Redis 终态清理摘除索引、端到端集成）。
- 并发幂等：Memory 端到端 100 并发同键只产生 1 个任务；SQLite 20 并发、
  Redis 并发直连均为 1 created + N duplicate；`full` 路径任务与记录均无
  残留，容量恢复后同键可安全重试；过期记录惰性覆盖；
  `purge_idempotency_records` 覆盖 `before` 与「仅过期」两种口径。
- 结构化查询：tags / metadata 往返一致，未登记 metadata 键抛
  `UnsupportedQueryError`；同 `created_at` 下按 `task_id` 升序稳定分页；
  SQLite 旧库按回填标记从任务行重建标签/元数据索引。
- 结构化错误：`HANDLER_ERROR`（retryable=true，堆栈按配置截断）、
  `BUSINESS_FAILURE`、`TASK_TIMEOUT`（retryable=false）与
  `WAITING_TIMEOUT` 均写入 `error_info`，重试前清空；`task.failed` 事件
  携带 `error_info`。
- 重试覆盖：任务级 `max_retries` / `retry_delay` 覆盖全局配置；失败一次后
  成功重试的任务 `error_info` 为空。
- `wait_all`：输入顺序、缺失 `null`、重复 ID、单项失败不取消、共享截止
  超时携带 `results` / `timed_out`；旧字典语义的测试已按契约迁移。
- 混沌/legacy/分布式：chaos + `tests/v.x` 54 passed；distributed 112
  passed；持久化事件开启时幂等重复提交只写入 1 条 `task.created`。
- 性能：`tests/benchmark/test_performance.py` 12 passed（吞吐/延迟/并发/队列/
  压力套件，含成功率与队列吞吐断言）；与 HEAD（ac1dbbc）交错 3 轮 A/B，
  300 次 submit 中位数 memory 0.250s vs 0.230s（+8.7%，逐任务字段校验成本）、
  SQLite 5.44s vs 5.55s（−2%），无回归性变化；3000 任务突发预取与 100 并发
  幂等提交用例通过。
- 示例：`examples/27_idempotency_and_query.py` 演示幂等、冲突、结构化
  查询、`wait_all` 视图与清理。

### 非目标

- 不做跨节点幂等协调、分布式锁、revision 或 fencing token。
- 不实现 NeoFlow 的 DAG、任务下发、状态推进或跨服务重试决策。
- 不承诺任意 JSON 查询都能走索引，不提供跨系统事务。

---

## 七点五、v1.8.0 — 执行扩展点与吞吐治理

**目标**：补齐"能跑什么"与"跑得多快、多稳"两块能力：对外提供稳定的执行器扩展点，
对内收口 1.3 以来的完成吞吐回退，并为可选沙箱组件提供接入面。

**状态**：执行扩展点与吞吐治理均已落地（代码 + 测试 + 剖析 + A/B 基线）；文档同步完成。

### P0 执行扩展点（已完成）

- 稳定 `Executor` 协议：`TaskExecutor.execute_with_progress(task_data, progress_callback, executor_options)`
  在现有异步 / 线程 / 进程执行器之外，第三方执行器可按协议注册，不修改核心包。
- 注册机制：`neotask.executors` entry-point 组 + `ExecutorRegistry`（register / discover / get）；
  `ExecutorConfig.registered(name, options)` 与 `TaskPoolConfig.executor_type` 支持注册名引用；
  未注册名在工厂期抛 `ExecutorNotFoundError`，未配置时行为与 1.7 完全一致。
- 任务规格透传：`executor_options`（不透明 JSON，≤ 64 KiB）由 submit → Task → 三后端存储 →
  worker → `execute_with_progress` 原样交给执行器，核心不解释沙箱或宿主协议。
- 参考实现：`reference-process` 进程执行器（entry-point 注册）与 `examples/28_custom_executor.py`，
  集成测试覆盖发现、加载、执行与透传，文档说明扩展边界与错误处理。

### P0 吞吐治理（已完成）

- 采样剖析：完成路径（出队 → 生命周期 → 事件 → 存储）在 noop 任务、内存后端下，
  主要纯 CPU 开销是**防御性任务拷贝**——每任务约 5–7 次 `Task.clone()`（每次深拷贝
  3–6 个容器字段，累计约 40+ 次 `copy.deepcopy`）+ 2 次 `_shadow_task` 的数据深拷贝。
  事件、上下文变量绑定、`datetime.now()` 为次要开销；1.3 起引入的信号/成本/进度等
  上下文与「影子对象 + 写时克隆」范式累积了这一回退。
- 修复一（内存仓储写时克隆消除）：`save_fields` / `save_fields_if_status` 不再对整对象
  `stored.clone()`，改为**仅对本次写入且为可变容器**的字段（`data`/`result`/
  `cost_tracking`/`metadata`/`tags`/`error_info`/`executor_options`）深拷贝一次，其余
  不可变字段直接共享引用；隔离语义不变。
- 修复二（状态流转数据深拷贝跳过）：`_shadow_task` 增加 `deepcopy_data` 开关，
  `start_task` / `complete_task` / `fail_task` / `cancel_task` 不触碰 `data`，跳过这次
  深拷贝；挂起/信号/重试等真正改写 `data` 的路径仍保留深拷贝。
- 可复现基线：同机、同 Python、交错 8 轮、每轮独立子进程、取中位数；noop 任务
  2000–3000 条、并发 10、内存后端、开启预取。修复一单测隔离 A/B 中位数 **2758/s vs
  2500/s（+10%）**；单轮波动区间约 1.5×（1900–3200），印证「单轮绝对值不可比，须
  看中位数与区间」。
- 回归：全量单元 1078 通过 / 91 跳过（6 例为本地无 Redis 的环境性失败，与改动无关）；
  存储/生命周期/信号/锁聚焦等 211 例单通过。
- 非目标达成：默认三后端行为不变（仅内存后端的内部拷贝策略收紧，SQLite/Redis 本就
  序列化隔离）；未引入任何跨节点、控制面或新的可配置开关。

### 非目标

- 不引入跨节点调度、控制面或远程执行器。
- 不改变默认执行语义；扩展点只对显式配置生效。
- 不把沙箱资源模型并入核心。

## 七点六、v1.9.0 — 生产运维、调度增强与多进程部署

> 实施计划：[neotask-v1.9-plan.md](./neotask-v1.9-plan.md)

**目标**：补齐单节点生产运行所需的调度、可观测与部署能力；仍不引入跨节点控制面。

**状态**：已发布 v1.9.0（2026-12-14；tag、PyPI 与 GitHub Release 已核实）。

### P0 系统内部优先级

- 在用户可指定优先级（CRITICAL / HIGH / NORMAL / LOW）之上，新增**仅系统内部可用**的
  保留优先级带，高于全部用户优先级。
- 典型来源：人工介入（signal 唤醒后的续跑）、执行超时后的终结与重派、回收与恢复等
  内部调度动作；API / CLI / Web / 批量入口一律拒绝用户指定该优先级。
- 语义：任务的"声明优先级"保持用户原值（统计与展示不变）；内部调度使用"有效优先级"
  覆盖，只影响队列先后，不改变任务归属与重试策略；用户任务重试不得被升级为系统优先级。
- 监控：系统内部动作与用户任务可区分，指标与事件不伪装成用户优先级。
- 验收：任何公开入口都无法提交系统优先级；内部动作可观测、可追踪；三后端队列语义一致。

### P0 可观测性与运维收尾

- 事件消费滞后、死信巡检与重放状态；锁指标面板（1.7.1 已提供基础指标）。
- 诊断信息包：版本、配置、队列深度、存储健康与近期错误一键导出。
- 迁移 / 备份脚本规范化（沿用 `scripts/` 目录），覆盖三后端。

### P0 多进程部署

- 单机多进程 worker 的受管启动与回收：每进程唯一 `node_id`，共享 Redis 队列、锁与心跳。
- 优雅停机：停止拉取、在途任务排空或交还、租约释放；崩溃后的回收语义。
- 进程级指标汇总与日志标识；部署文档与最小示例。
- 边界：仅单机多进程；SQLite 仍单写入者；不做跨节点认领、分布式租约或控制面。

### 非目标

- 不做跨节点协调、远程控制或租户配额。
- 不改变默认单进程运行方式。

## 七点六之一、v1.10.0 — 嵌入体验与本地运维

> 实施计划：[neotask-v1.10-plan.md](./neotask-v1.10-plan.md)
> 测试报告：[neotask-v1.10-test-report-2026-12-15.md](./neotask-v1.10-test-report-2026-12-15.md)

**状态**：已发布（2026-12-16；tag `v1.10.0`、PyPI wheel/sdist 与 GitHub Release 已核实）；不回流 1.9。

**目标**：在不引入跨节点控制面的前提下，补齐智能体嵌入体验与本地运维可见性。NeoTask 保持嵌入 SDK 定位，不发布官方 Docker/Compose/Helm。

### P0 只读全局视图

- 新增 `neotask cluster status`：读取 Redis 节点心跳与进程摘要，输出文本表格 / JSON。
- 复用 `neotask:node:*` / `neotask:nodes`，不新增 Redis 键族；心跳 hash 增加进程摘要字段。
- 只读诊断，不做跨节点操作、清理或重放；与 2.0 跨节点 UI 明确区分。

### P0 本地运维与嵌入

- 事件死信 UI：列表、筛选、批量 replay/purge；任务死信只读，不支持 replay。
- 进度子步骤：`report_progress(..., step, total_steps)`；`progress` 仍是唯一权威值。
- `purge_completed(before=...)`、`ttl` 语义收口、SQLite compact。
- `neotask.current_task()`、`snapshot()`、`rate_limit_key` 别名、FastAPI/LangGraph 示例。

### 非目标

- 不做跨节点聚合 UI、分布式令牌桶、完整 DAG 或任务死信 replay。
- 不发布官方 Docker 镜像、Compose 或 Helm Chart；宿主应用自行容器化，最多提供文档配方。
- 不做多节点调度、HA 或全局租户配额。
- 不新增 `wait_for_result_sync`；不新增第三套结果保留期配置。

## 七点六之二、v1.11.0 — 单父任务依赖与执行策略

> 实施计划：[neotask-v1.11-plan.md](./neotask-v1.11-plan.md)

**状态**：已发布（2026-12-16，v1.11.0；C1–C8 已交付）。用户明确 1.x 用户不应被要求升级 2.0/NeoFlow。

**目标**：在 core 内提供**单父、同节点、线性**的任务依赖原语，并补齐执行策略。

- 复用 `parent_task_id` 作为唯一父链接（已有提交参数、`get_children/get_parent`、SQLite/Redis 父索引与操作台父子视图），新增 `parent_trigger: none | success`；`depends_on` 仅作 API 糖，不新增第二套单父字段。
- `parent_trigger=success` 时子任务先创建不入队，父任务 `SUCCESS` 后幂等释放；父失败/取消/缺失有稳定错误码；启动补偿；SQLite 事务 / Redis Lua；不承诺跨节点。
- `submit_chain`：同一机制的链式糖；结果显式注入；每段自己的 retry；不做整链重跑。
- `retry_policy`、`explain_task()`、PENDING 限定的 `update_priority`。
- 命名统一为 **Task Dependency**，不叫 DAG；多父扇入、条件边、动态路由、跨节点依赖仍归 2.0 / 伴随包。

## 七点六之三、v1.12.0 — 生产配置预设、事件驱动等待与扩展配方

> 实施计划：[neotask-v1.12-plan.md](./neotask-v1.12-plan.md)

**状态**：已发布（2026-12-18，v1.12.0；C1–C6 已交付）。

**目标**：在不扩展单节点执行面边界的前提下补齐生产嵌入体验与等待能力：

- **生产预设**：`TaskPoolConfig.production` / `SchedulerConfig.production` 仅接受 sqlite / redis；
  Redis 预设自动设置 `lock_type="redis"`；`durable_events` 可选开启持久化事件（默认关闭）；
  其余字段保持既有默认，定制用 `dataclasses.replace`。
- **等待增强**：`wait_all` 本地由 `FutureManager` 完成通知唤醒（memory / sqlite 不再整批轮询，
  Redis 保留 0.05s 跨进程回查，契约语义不变）；新增 `wait_any[_async]` 与
  `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`）；`TaskScheduler` 转发 `wait_all` / `wait_any`。
- **扩展配方（不进核心）**：执行器路由示例（`neotask.executors` 注册表 + `TaskExecutor`，按逐任务
  `executor_options` 选择 inline/thread）；进程内轻量 fan-in 示例（`wait_all` 后普通提交，
  明确非持久化、非多进程边界）。
- **SQLite 写批处理先剖析后决策**：[neotask-v1.12-sqlite-write-profile.md](./neotask-v1.12-sqlite-write-profile.md)
  显示默认场景写路径占比 50.02%–51.54%、B=16 预计吞吐提升 39.23%–40.70%，门槛通过；
  v1.12 不改写路径，另立 C4b 实施计划评审。
- **边界**：核心依赖仍单父；不做通用事件聚合引擎、核心多父 fan-in、核心逐任务执行器字段；
  默认不启用持久化事件；不发布 Docker / Compose / Helm。

## 七点六之四、v1.13.0 — 流式回收、预算护栏、重试分类与智能体实践（已发布 2026-12-20）

> 实施计划：[neotask-v1.13-plan.md](./neotask-v1.13-plan.md)

**状态**：已发布（2026-12-20，tag `v1.13.0` / PyPI / GitHub Release 已核实）；C1 流式结果回收与仓储批量读取、C2 预算护栏、C3 重试分类、
C4 智能体实践文档与示例均已交付并同步文档；全维度验收见 [neotask-v1.13-test-report-2026-12-20.md](./neotask-v1.13-test-report-2026-12-20.md)。

**目标**：在不扩展单节点边界与不引入控制面的前提下，补齐面向智能体执行闭环的三项轻量原语，
其余以文档与示例收口：

- **流式结果回收（C1 已实现）**：`iter_results_async`（`TaskPool` / `TaskScheduler` / `TaskEngine`）
  与 `as_completed`（`TaskPool` / `TaskScheduler` 同步迭代）按完成顺序逐条产出结果视图，
  复用本地完成通知快路径并在 Redis 保留 0.05s 跨进程回查；超时抛 `WaitStreamTimeoutError`
  （`WAIT_STREAM_TIMEOUT`）。仓储新增内部原语 `get_many`（默认回退 / memory 直查 /
  SQLite 分块 `IN` / Redis 分块 `MGET`，每批 500），接入 `wait_all` / `wait_any` /
  `iter_results_async` 回查；`wait_all` / `wait_any` 契约不变。
- **预算护栏（opt-in，C2 已实现）**：任务级可选 `max_cost` / `max_tokens`，提交时校验并
  持久化（SQLite 老库自动补列）；在 `TaskLifecycleManager.apply_cost` 单点判定（严格大于），
  越界以 `FAILED` + `BUDGET_EXCEEDED`（`retryable=false`、`failure_reason="budget_exceeded"`）
  非重试终结，保留已累计成本、不进死信；worker 成功/失败/重试/取消与进程执行器
  `pool.report_cost` 均生效；终态任务追加成本不改写状态/错误。D3 执行体内
  `remaining_budget()` 提供只读快照，D4 `explain_task` 在配置预算时附加可选 `budget` 段
  （`schema_version` 保持 1）；协作式，不强制中断在途调用。
- **重试分类（C3 已实现）**：新增 `NonRetryableError`（`NON_RETRYABLE_ERROR`，`retryable=false`，
  Worker 直接终结：不重试、不进死信、不消耗 `retry_count`）与 `report_failure(reason, detail="", *,
  retryable=False)`（默认行为不变；`retryable=True` 走既有自动重试/死信链路并保留
  `BUSINESS_FAILURE` 错误码与 `failure_reason`）；按 D5 仅执行体内支持可重试业务失败，
  `TaskPool.report_failure[_async]` 不开放 `retryable` 参数；`explain_task` 对
  `NON_RETRYABLE_ERROR` 给出确定性建议，HelpenX 契约映射为 `PERMANENT / retryable=false`。
- **智能体实践（C4 已实现）**：`docs/agent-embedding.md` 第 15 节补充流式消费、预算护栏、
  重试分类、产物引用、取消边界与追踪透传六类实践，并新增 `examples/37`–`39`
  （`tests/unit/test_agent_practice_examples.py` 自动实跑）；不改核心，不新增契约字段/错误码。
- **延后项**：跨进程共享速率限制（单节点边界之外，归 2.0 / 伴随包评估）、SQLite C4b 写批处理
  （另立计划）、多父 fan-in / DAG（2.0 / NeoFlow）；强制中断、产物存储与 LLM 网关不在 v1.13 范围。

## 七点六之五、v1.14.0 — 1.x 本地数字员工底座（已发布 2026-12-27，2.0 core 已继承）

> 完整规划与判定标准见 [evolution-roadmap.md](./evolution-roadmap.md)。
> 定位：在 1.x 独立 SDK 范围内补本地数字员工能力；不依赖 NeoFlow / `neotask.flow` / `PAUSED`，不扩张单节点边界，线协议只做可选增量。

**P0**

- **Blackboard 端口化 + 外部后端**：抽 `BlackboardPort` 并打通 `TaskPool` / `TaskScheduler` 注入路径；extras 提供 `neotask[memory-redis]`、`neotask[memory-sqlite]`（`memory-pg` 可选）；命名空间（task / group / session）、`max_entries` 与淘汰策略、并发写语义。（端口与三后端已实现，随 v1.14.0 发布）
- **Session 维度**：可选 `session_id`，支持按 session 查询与聚合（`list_tasks` / `get_cost_summary`）；与 Blackboard 的 session 命名空间联动。（已实现三后端与迁移，随 v1.14.0 发布）
- **SQLite C4b 写批处理 / group commit**：按 v1.12 剖析结论实现。（已实现：`StorageConfig` / `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` 可选 `sqlite_group_commit`，默认关闭；批次失败整批回滚并按序逐条重放；交错 A/B 基准 300 任务/16 workers/8 并发提交/1ms 窗口吞吐 +41.0%、p95 -80.8ms，单测 22 项通过，详见 [sqlite-group-commit 报告](./neotask-v1.14-sqlite-group-commit.md)，随 v1.14.0 发布）

**P1**

- **Evals 写读链路**：`report_evaluation()` / `get_evaluation_summary()`、可选 evaluation 字段与事件透传、`explain_task` 展示；不解释分数、不参与调度。（已实现：Task/结果视图/explain 可选 `evaluation`、`task.evaluation_reported` 事件、Pool/Scheduler 上报与汇总 API、Memory/SQLite/Redis 持久化与旧 SQLite 补列；单测 17 项通过，随 v1.14.0 发布）
- **只读 Analytics**：消费 Durable Events / Outbox，按 task_type / session / group 聚合成功率、重试率、token 成本。（已实现：`neotask.contrib.analytics.build_quality_report` + `neotask analytics` CLI（无新增依赖），只读消费持久化事件，按 task_type/session/group 输出成功率、重试率、token 成本与 `cold_start` 冷启动标记（默认 20 样本）；`task.cost_reported` 自 v1.14 起随成本写入同事务持久化；新增 17 项单测通过，随 v1.14.0 发布）
- **验证 / 反思配方**：`@with_verifier` 以 `submit_chain` + checkpoint + 重试分类组合，文档 + 示例，不改 core。（已实现：`docs/agent-embedding.md` 验证 / 反思配方一节 + `examples/42_verify_reflect_recipe.py`（2.x 编号；1.x 为 40），组合 `submit_chain`、checkpoint 历史与 `rollback_checkpoint(reason=...)`、`NonRetryableError` 质量拒绝与 `report_failure(retryable=True)` 验证临时故障；示例断言纳入 `test_agent_practice_examples.py`，随 v1.14.0 发布）
- **Checkpoint 历史版本读取 / 回退**：暴露按版本读取 / 列出，resume 可附带回退原因。（已实现：`load_checkpoint(version=...)`（Pool/Scheduler/执行器上下文）、`list_checkpoints()` 升序摘要、`rollback_checkpoint(version, reason, delay)` 截断高版本并带原因回退重跑，`task.retry` 可选携带回退字段；三后端 `list_records` / `truncate` 与 SQLite 重启持久化覆盖；新增 11 项单测通过，随 v1.14.0 发布）

**P2（已随 v1.15.0 发布，2.0 core 已继承）**：链级 / Session 预算继承（`submit_chain` 的 `chain_max_cost` / `chain_max_tokens`、parent-child 父任务预算锚点继承、`session_budgets` 配置、Memory / SQLite / Redis 作用域聚合与 `explain_task` 可选 `budget_scope`）、HITL 等待元数据（`waiting_reason` / `prompt`，含 `__signal__` / 事件 / 操作台展示）、agent 身份元数据（`agent_id` / `agent_version`，字段 / 三后端查询与迁移 / `list_tasks` / `explain_task` / 契约适配器映射）、MCP 工具适配（`neotask[mcp]`，`contrib.mcp` 执行器 / 进度 / 重试映射）、向量记忆 extras（`neotask[vector-pg]`，`contrib.vector_memory` 端口 / 内存后端 / PG 后端）。

**非目标**：DAG / 多父 fan-in、跨进程共享限流、全局配额、任务级 `PAUSED`、`neotask.flow` 跨面能力、沙箱运行时进 core、领域 rubric / verify 规则。

## 七点七、伴随组件 neotask-sandbox 1.0 — 沙箱资源核心（可选）

**目标**：让宿主在处理模型生成代码或命令、第三方文件、外部工具输出等不可信内容时，
可以把任务放进受控环境执行，同时让沙箱作为可独立创建、暂停、复用和销毁的资源存在。

**定位**：Sandbox 与 Task 平级。Task 表示业务任务，Execution 表示一次具体执行过程，
Sandbox 表示执行环境，Workspace 表示持久化数据。四者分别管理，Sandbox 生命周期不依附
单个 Task；具体隔离技术与存储技术通过可插拔 Adapter 接入，核心包不绑定 Docker、
gVisor、Firecracker 或云端沙箱 SDK。

**为什么独立分发**：沙箱是可选执行环境，同时服务内部产品与普通用户；作为伴随组件
独立版本发布，不占用核心 minor，核心只提供执行扩展点与契约接缝。首版直接以 1.0
发布，1.0 起承诺公开 API 兼容。

- 安装与文档：同仓、同文档站、同一 issue 入口；`pip install "neotask[sandbox]"` 一条命令装齐。
- 依赖：核心 1.8 的执行扩展点；与 NeoFlow 2.0 共用 Shared Contracts（policy / attestation）。
- 启动条件：首个真实使用方出现即启动，不阻塞核心 1.8 / 1.9 / 2.0 的排期。
- 版本线：1.0 为资源核心（本文 P0 / P1 与验收标准）；1.1 为池化、快照与公共 Execution API。

> 模型、状态机、租约、Workspace 与验收矩阵见 [neotask-sandbox-plan.md](./neotask-sandbox-plan.md)。
> 可靠性子项（锁续期失败、丢失处理、fencing token）已作为 v1.7.1 独立发布，不属沙箱范围，
> 见 [neotask-v1.7.1-lock-hardening-plan.md](./neotask-v1.7.1-lock-hardening-plan.md)。

### P0 沙箱资源核心

#### 1. 一级资源与生命周期

- Sandbox 是独立资源：`create_sandbox` / `get_sandbox` / `list_sandboxes` /
  `pause_sandbox` / `resume_sandbox` / `destroy_sandbox`，保持 sync/async 双入口。
- 两种归属：任务提交携带 `SandboxSpec` 创建 ephemeral 沙箱，任务结束销毁；
  公共 API 创建 managed 沙箱，任务结束后解绑但保留。
- 状态：`CREATING → READY → RUNNING → PAUSED → DESTROYED`，异常进入 `FAILED`；
  Task `WAITING` 不强制 Sandbox 状态变化，保持、暂停或销毁由策略决定。
- 任务可用 `sandbox_id` 绑定已有沙箱；销毁 Sandbox 不删除 Workspace。

#### 2. 租约与绑定

- 1.0 只支持独占租约：`lease_id`、`ttl`、`expires_at`、`generation`；执行期间按 `ttl/3` 续租。
- 租约过期默认解绑 → `PAUSED`，超过 `paused_ttl` 后销毁。
- 旧 generation 的 Execution 写入与事件必须拒绝；绑定冲突返回 `SANDBOX_BINDING_CONFLICT`，
  不排队、不抢占。
- Binding 保留执行与沙箱的绑定历史，供审计。

#### 3. Workspace

- Workspace 是受管存储，不是任意宿主路径；销毁 Sandbox 不影响 Workspace。
- 模式：`EPHEMERAL` / `PERSISTENT`；挂载：`READ_ONLY` / `READ_WRITE`；
  重置策略：`KEEP` / `RESET` / `SCRATCH`。
- 可插拔 `WorkspaceBackend` 端口；1.0 交付受管本地目录/卷后端，
  对象存储与宿主路径后端在 1.1。
- 信任与归属校验：高信任 Workspace 默认禁止挂进低信任 Sandbox，跨租户拒绝。

#### 4. Execution 内部记录

- 每次重试新建 Execution，暴露 `execution_id`，记录 `sandbox_id`、`lease_generation`、状态与用量。
- 等待唤醒恢复同一 Execution；自动/手动重试新建 Execution；取消与超时正确收尾；
  Checkpoint 仍按 `task_id` 存取。
- 1.0 只提供只读 `get_execution`，公共创建/取消接口在 1.1。

#### 5. 运行时 Adapter

- `SandboxRuntime` 端口 + 注册表 + `probe()` 能力探测；按隔离等级与维度能力选择，不降级。
- 1.0 支持 OCI 容器（docker / podman / nerdctl + runc / runsc / kata）与 Linux 进程沙箱
  （bubblewrap / nsjail）；microVM、WASM 与远程服务后续接入，策略命中时明确拒绝。
- OCI 与进程 Adapter 只调用宿主 CLI，不新增 Python 依赖；核心包保持零额外运行时依赖。
- 无可用运行时（CLI 缺失、内核/容器不可用、权限不足）时 fail-closed。

#### 6. 策略强制

- 文件系统：受管临时目录与 Workspace；输入只读，禁止宿主路径透传。
- 网络：`DENY_ALL` 或 `ALLOWLIST`；不得默认继承宿主网络。
- 凭证：`NONE` 剥离全部环境凭证；`TASK_SCOPED` 只注入任务引用且为本执行签发的最小作用域凭证。
- 权限：非 root、capability 裁剪、no-new-privileges 与默认 seccomp。
- 资源：CPU、内存、磁盘、进程数与墙钟时间上限；输出字节与产物数量配额。

#### 7. 执行模型（命令模型）

- 1.0 只支持命令模型：声明命令/脚本、输入与输出配额，返回退出码、截断后的输出与产物。
- 带 `sandbox_policy` 的任务必须携带 `sandbox_id` 或 `SandboxSpec`，否则以
  `SANDBOX_POLICY_INVALID` 拒绝，不回落到宿主 Handler。
- Handler-in-sandbox（把宿主可调用对象连同依赖送入沙箱）不在本版本范围，
  避免把沙箱扩成第二个运行时。

#### 8. 存储与对账

- Sandbox / Workspace / Execution / Lease 四类记录在 Memory / SQLite / Redis 三后端持久化。
- SQLite 启动自动建表与补列；Redis 维护索引；启动时按租约与标签对账，回收孤儿沙箱。

### P1 事件、证明与上报

- 发布 `sandbox.*` 与 `execution.*` 事件；1.x 仅本地 EventBus，2.0 上报控制面。
- 结果与证明包含 `sandbox_usage` 与 `sandbox_attestation`（backend、runtime class、
  隔离等级、各维度模式、策略与镜像摘要）。
- 对 Shared Contracts 只暴露创建配置、标识与状态、执行结果、绑定/租约、生命周期事件、
  资源限制与用量、能力与错误；容器 ID、runtime 参数、Socket 与挂载路径留在内部。
- 2.0 在 `runtime-registration` 上报 `sandbox_support`；未接入控制面时以实例元数据暴露同一能力集合。
- 沙箱初始化失败、租约过期、策略校验失败与运行时异常终止必须产生明确事件与错误码。

### P1 运行体验

- 镜像/模板拉取与本地缓存，避免每次创建重复下载。
- 允许名单代理或出口网关的接入点，不在 NeoTask 内实现 DNS pinning 或证书校验。
- 超时与取消语义复用 1.x 任务取消、等待与 Checkpoint 边界；Task `WAITING` 将 Execution
  置为 `SUSPENDED` 并释放租约，Sandbox 按策略保持、暂停或销毁，唤醒后同一 Execution 恢复。

### 验收标准

- Sandbox 可独立创建、绑定、解绑、暂停、恢复、销毁；销毁 Sandbox 不删除 Workspace。
- 一沙箱同时只有一个独占租约；旧 generation 无法写入。
- 不可信代码无法读取宿主文件、访问未授权网络、读取宿主凭证或逃逸到宿主进程。
- 未启用沙箱或运行时不可用时，带策略任务被拒绝且不产生普通执行。
- `UNTRUSTED` 缺少策略、策略非法、带策略缺规格、资源超限与输出超配额均返回稳定错误。
- 证明、用量与实际措施一致；`sandbox.*` / `execution.*` 事件不含实现细节。
- 每次 Execution 都有 `execution_id`；重试新建、等待恢复同一；三后端重启后状态与租约可恢复。
- Memory / SQLite / Redis 三后端在无策略任务上的行为与性能不回退。
- Linux 容器与进程隔离后端至少各有一组端到端用例；平台不支持时有明确文档与拒绝行为。

### 非目标

- 不做池化、预热、自动分配、共享租约与 Workspace 快照：1.1。
- 不做 Execution 公共创建/取消 API：1.1。
- 不做 DAG 编排、控制面调度、跨节点配额、租户鉴权或多租户治理。
- 不替宿主决定信任级别，不根据任务内容自动推断“是否危险”。
- 不内置 Kubernetes、云厂商沙箱或特定商业运行时；只保留运行时端口与适配方式。
- 1.0 不实现 microVM、WASM 与远程沙箱服务。
- 不把宿主 Handler 连同依赖送进沙箱（Handler-in-sandbox）；1.0 只支持命令模型。

## 七点八、neotask-sandbox 1.1 — 池化、复用与 Workspace 持久化

**目标**：在 1.0 资源核心之上降低沙箱创建成本并支持跨执行复用，仍限定单节点。

### P0 沙箱池与复用

- 预创建/预热、池水位、自动分配与回收；按 backend、runtime class 与 policy 分组。
- 共享租约：只读 Workspace 可共享；读写默认仍独占。
- 复用前按策略执行 `KEEP` / `RESET` / `SCRATCH` 重置，防止跨任务状态污染。

### P0 Workspace 持久化

- 对象存储后端、宿主路径白名单后端、快照与回滚。
- Workspace 配额、过期与清理策略。

### P1 Execution 公共 API 与可观测

- `create_execution` / `cancel_execution` / `list_executions` 与详情查询。
- 沙箱池、租约与 Workspace 用量指标，以及本地操作台视图。

### 非目标

- 不做跨节点池化、分布式租约、租户配额或多租户治理。

---

## 八、v2.0.0 — NeoFlow 执行面接入（DAG）

**状态**：开发中（2026-12-22）：C1–C6 已实现 —— C1 端口/配置/核心钩子；C2 出站 `EventReporter` + Delivery State
（Memory/SQLite/Redis）、多目标 `extra_outbounds` 与标准库 HTTPS Webhook（TLS/SSRF/凭证保护）；C3 `TaskConsumer` +
Redis Stream 入站；C4 取消/暂停/恢复控制（任务级 `PAUSED` 与检查点续跑）；C5 `RegistryReporter` 与
Shared Contracts 0.4.0 注册/心跳；C4.5 执行协调主动端口（Lease 续期 / Checkpoint / Inventory）；C6 指标/Prometheus
渲染/结构化日志、混合传输与降级示例、混沌/性能测试、文档与升级指南。已在真实 NeoFlow 0.3
（Postgres + Redis Streams + SQLite 执行面）上验证注册 → 心跳 → 派发 → 确认 → 执行 → 结果闭环、
`execution.cancel` → 本地取消 → ACK/COMPLETED 回执、Checkpoint/Inventory 上报被消费确认、Lease 续期往返，
以及任务级 pause → `PAUSED` → resume 从检查点续跑成功（5 例通过），详见
[联调说明](./neotask-v2.0-neoflow-integration.md)。升级与安全说明见
[v2.0 升级指南](./neotask-v2.0-upgrade-guide.md)。

**目标**：让 NeoTask 作为执行面被 NeoFlow 驱动，同时不改变 1.x 公开结构与使用方式。

2.0 的跨边界通信按契约第 12 节（2026-12-21 冻结）拆成三个单向端口，允许不同端口使用不同传输：

| 方向 | 端口 | 说明 |
| :--- | :--- | :--- |
| NeoFlow → NeoTask | `TaskSource` / `TaskConsumer` | 拉取/消费任务与控制消息；消息体沿用契约第 6 节任务 JSON；至少一次，先持久化接收再 ack，执行期不占消息租约 |
| NeoTask → NeoFlow | `EventSink` / `EventReporter` | 按契约第 8 节上报 `task.*` 与可选沙箱事件；独立 Publisher / Delivery State，至少一次 + 控制面幂等 |
| NeoTask → NeoFlow | `InstanceRegistry` | 周期注册、心跳、静态能力与动态资源快照；`sandbox_support` 在此上报 |
| 执行面内部 | Executor / WorkerPool / 本地重试 | 复用 1.x；执行、重试与 Checkpoint 不依赖控制面 |
| 协议文档 | [neotask-execution-contract.md](./neotask-execution-contract.md) | 第 12 节为 2.0 冻结契约；跨语言实现同步维护 |

三个端口不要求同一中间件：任务入站可用 MQ / Redis Stream / gRPC pull，事件上报可用
HTTPS webhook / gRPC / MQ，实例注册可用 HTTPS / gRPC / Redis。端到端状态以
`task_id` + 状态机为准，不以消息到达顺序为准。

投递状态机、ACK 时机与故障矩阵见
[neotask-v2.0-delivery-semantics-design.md](./neotask-v2.0-delivery-semantics-design.md)。

**2.0 不做**（归 NeoFlow 控制面）：

- DAG 拆解、条件分支、并行执行
- 任务下发策略、动态路由
- 状态推进、跨服务事件监听
- 业务编排插件系统、独立 Web UI、多租户隔离
- 内置特定 MQ 厂商 SDK、跨系统事务或 exactly-once 副作用承诺

2.0 能力以可选依赖提供；不需要 DAG 编排的用户继续使用 1.x 即可。沙箱能力由可选伴随
组件 `neotask-sandbox` 提供，2.0 只上报 `sandbox_support` 与 attestation 字段，不内置运行时。

---

## 九、文档同步要求

- 线协议变更先改 [neotask-execution-contract.md](./neotask-execution-contract.md)，再改实现。
- 版本状态变化时同步 README / README_zh 的路线图区块（当前 v1.14.0 已发布（2026-12-27）；
  v1.12 为生产预设、事件驱动等待与扩展配方，已发布（2026-12-18）；v1.13 为流式回收（C1）/
  预算护栏（C2）/重试分类（C3）/智能体实践（C4），已发布（2026-12-20）；v1.14 为 Blackboard 三后端 /
  Session / Evals / Analytics / Checkpoint 回退 / SQLite 组提交；v2.0 为
  NeoFlow 执行面接入；沙箱为可选伴随组件 `neotask-sandbox`，独立版本）。
- 每个发布版本同步 `examples/readme.txt` 索引与 CHANGELOG（由 release-please 生成）。

---

## 十、下一步行动

**v1.1 发布收尾（已完成）**：

- `TaskEngine` 注入测试已补齐；1.1.0 / 1.1.1 / 1.1.2 已由 release-please 发布。
- 基准与性能用例的低精度计时已改为 `perf_counter`，Windows 毫秒级任务不再被量成 0。

**v1.2 收尾（v1.2.0 已发布 2026-11-20；v1.2.1 已发布 2026-11-22）**：

- 基准套件、高并发调度/事件派发/SQLite 写入优化、`get_metrics()` 与 `on_metrics()` 已全部落地。
- v1.2.0 发布后补完事件批量派发/同步回调内联与 SQLite 原子创建入队（第 5 节），
  已随 v1.2.1 发布。
- 发布流程：推送 dev → CI 通过 → 合并 main → release-please 自动升版并发布 PyPI。

**v1.3 人工介入（v1.3.0 已发布 2026-11-26；v1.3.1 已发布 2026-11-27）**：

- 执行契约先于实现更新，`waiting` 状态与 `task.waiting` / `task.signal_received` 事件已落地；
  `TaskStatus` 统一为标准 `str, Enum`，事件保持 `EventType` 大写常量 + `task.*` 线上名。
- 1.3.1 收尾修复：信号唤醒不再重复计入排队时间、`list_tasks` 非法状态严格报错、
  `TaskEngine.get_stats().running` 统一为任务数、`executor_type` 后置赋值同样归一化。

**v1.4 单节点操作台、列表语义与导出/可靠性（v1.4.0 已发布 2026-12-03）**：

- 已随 v1.4.0 发布到 PyPI，下列排期项全部落地。
- 落地顺序为：三后端列表排序与分页（含 Redis 创建时间索引 `neotask:tasks:created`
  与升级回填）→ `list_recent(limit, offset)` 与 `list_tasks(None)` 语义统一 → 操作台
  （只读视图 + signal / cancel / retry）→ Prometheus 导出器 → 停机/崩溃恢复矩阵。
- 操作台不提供删除；默认仅 `127.0.0.1`，写接口 JSON + 同源校验，可选 token，操作写审计日志。
- 监控导出器与操作台均以可选依赖提供，不改变核心 API、线协议与三后端一致性。
- 嵌入式集成口径：对外契约就是进程内 Python API（提交、查询、signal/cancel/retry、
  事件订阅、配置对象），不内置 function-calling / tool schema；面向 LLM 的工具描述与
  MCP 封装放到 2.0 的 NeoFlow 适配层，避免核心 SDK 绑定宿主协议。

**v1.5 周期去重与分组限流（已实现 2026-12-05）**：

- 范围按计划收敛为单节点：确定性 slot task_id 去重 + 进程内分组并发/速率限制。
- 周期执行 task_id 改为 `PRD_{periodic_id}_{slot}`，重复认领只计数不记失败；
  `examples/25_group_limits.py` 演示并发上限、速率限制与分组指标。
- `GroupLimit` / `GroupGate` 已覆盖 pool / scheduler / engine / batch / 周期任务；
  挂起释放名额、取消不泄漏、队列拒绝时回退阻塞等待。
- 执行契约已补 `task_group`；三后端持久化与旧 SQLite 自动补列已补齐测试。

**v1.6 单节点可靠事件（已实现 2026-12-08，全维度验收通过）**：

- 三后端事件与状态同事务写入；独立水位/游标语义，清理不静默跳过。
- 消费者位点、退避重试、死信重放与背压已落地；`examples/26_reliable_events.py`
  演示重试、死信重放与重启续读。
- P1：可选的节流进度事件、`/api/events` + SSE + `neotask events` 只读视图、
  `get_metrics()` 的 `event_store` 段。
- 不新增远程 Webhook、集群消费者组或 NeoFlow 上报通道。

**v1.7 幂等提交与结构化任务能力（已实现 2026-12-09，验收记录见第七节）**：

- 幂等键、结构化字段/查询、逐任务重试覆盖、结构化错误与并行 `wait_all`
  已按执行契约第 4.1 / 6 / 7 / 9 / 13 节落地。
- 任意 JSON 可存储，但只有常用字段和白名单 metadata key 承诺索引查询。
- 不引入跨节点一致性协议、fencing token 或跨系统事务。

**v1.7.1 分布式锁可靠性加固（已发布 2026-12-11）**：

- fencing token、续期宽限、锁丢失中止、内存锁免看门狗与锁指标已落地；
  推送后由 CI 3.10 / 3.13 与 Redis 故障演练收尾。

**v1.8 执行扩展点与吞吐治理（规划中）**：

- 先稳定 `Executor` 协议与 `neotask.executors` 注册入口，再对完成路径做剖析；
  吞吐目标为尽可能高且稳定，不绑定历史版本基线，结论需可复现。
- 为可选沙箱组件提供接入面，核心不引入沙箱资源模型。

**v1.9 生产运维、调度增强与多进程部署（规划中）**：

- 系统内部优先级（保留、不对用户开放）、可观测性与运维收尾、单机多进程部署；
  三者分别验收，仍限定单节点边界。

**v1.12 生产预设、事件驱动等待与扩展配方（已发布 2026-12-18）**：

- C1–C6 已实现并验证；C4 剖析门槛通过，SQLite group commit 另立 C4b 实施计划评审。

**v1.13 流式回收、预算护栏、重试分类与智能体实践（已发布 2026-12-20）**：

- C1 已完成：`TaskRepository.get_many` 批量读取、`iter_results_async` / `as_completed`
  流式回收与 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`），契约 7.6 与文档入口已同步。
- C2 已完成：任务级 `max_cost` / `max_tokens`、`apply_cost` 单点强制执行与 `BUDGET_EXCEEDED`、
  `remaining_budget()` 只读快照、`explain_task` 可选 `budget` 段、SQLite 老库自动补列，
  契约 7.7 / 错误码表与文档入口已同步。
- C3 已完成：`NonRetryableError`（`NON_RETRYABLE_ERROR`，直接终结不重试/不进死信）、
  `report_failure(..., retryable=True)` 复用既有重试/死信链路并保留 `BUSINESS_FAILURE` 与
  `failure_reason`、`BusinessFailure.retryable`、`explain_task` 建议与 HelpenX 映射；
  `pool.report_failure[_async]` 按 D5 不开放 `retryable` 参数；契约错误码表与文档入口已同步。
- C4 已完成：`docs/agent-embedding.md` 第 15 节六类智能体实践与 `examples/37_streaming_results.py`、
  `38_budget_guard.py`、`39_retry_classification.py` 已落地并实跑断言通过（3 个单测固定输出），
  文档入口同步；不改核心，详见 [neotask-v1.13-plan.md](./neotask-v1.13-plan.md)。

**可选伴随组件 neotask-sandbox（按需启动）**：

- 首个真实使用方出现即启动，1.0 交付资源核心，1.1 交付池化与公共 Execution API；
  不占用核心 minor，不阻塞 1.8 / 1.9 / 2.0。

**中期**：

- NeoFlow 控制面就绪后再评估 2.0 执行面接入的启动时机。
