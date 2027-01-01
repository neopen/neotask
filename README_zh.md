<p align="center">
  <h1 align="center">⚡ NeoTask 分布式任务调度系统</h1>
  <p align="center">
    <strong>轻量级 Python 异步任务队列管理器 · 无需外部服务 · 开箱即用，支持分布式多节点任务</strong>
  </p>
  <p align="center">
    <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.10+-3776AB.svg?style=flat-square&logo=python&logoColor=white" alt="Python"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg?style=flat-square" alt="License"></a>
  </p>
  <p align="center">
    <a href="https://pypi.org/project/neotask/" target="_blank"><img src="https://img.shields.io/pypi/v/neotask.svg?style=flat-square&logo=pypi&logoColor=white" alt="PyPI"></a>
    <a href="https://pepy.tech/project/neotask" target="_blank"><img src="https://img.shields.io/pepy/dt/neotask?style=flat-square&color=blue" alt="PyPI Downloads"></a>
    <a href="https://github.com/neopen/neotask" target="_blank"><img src="https://img.shields.io/github/stars/neopen/neotask?style=flat-square&logo=github" alt="GitHub Stars"></a>
  </p>
  <p align="center">
    <a href="https://github.com/neopen/neotask/blob/main/README.md" target="_blank">English</a> •
    <a href="https://task.helpenx.com" target="_blank">官网</a> •
<a href="https://task.helpenx.com/docs/v2.0/" target="_blank">文档</a> •
    <a href="https://github.com/neopen/neotask/discussions" target="_blank">社区</a> •
    <a href="https://github.com/neopen/neotask/issues/" target="_blank">反馈</a>
  </p>
</p>


> - 🚀 **轻量异步**：纯 Python 实现的异步任务队列，专为 AI 生成、视频处理、数据爬取等高耗时任务设计  
> - 📦 **无外部服务依赖**：单节点无需配置 Redis、PostgreSQL 等外部服务，分布式多节点环境需要 Redis 支持  
> - ⏰ **全场景调度**：原生支持定时任务、周期任务（Cron-like）与延迟任务，开箱即用、自动重试与异常恢复  
> - ⚡ 5 分钟上手：`pip install neotask`  3行代码集成，即可使用内部接口



## 特性

- **无外部服务依赖** - 纯 Python 实现，无需 Redis/PostgreSQL
- **即时任务** - 支持优先级调度，高优先级优先执行
- **定时任务** - 支持延时执行、固定间隔、Cron 表达式
- **异步并发** - 基于 asyncio，多 Worker 并发处理
- **自动重试** - 失败任务自动重试，可配置次数
- **持久化** - 内存/SQLite/Redis 多种存储后端
- **分布式** - Redis 共享队列、分布式锁、节点心跳与故障任务回收
- **高性能** - 预取机制、批量操作
- **高可用** - 看门狗、超时检测、任务回收、死信队列
- **事件回调** - 支持任务生命周期事件监听
- **进度上报** - executor 内可发布进度，订阅者收到 `task.progress` 事件
- **自定义失败原因** *(v1.1)* - 业务级失败原因，与系统异常区分
- **成本采集** *(v1.1)* - 按任务或批次汇总 token、调用次数与预估费用
- **父子关联** *(v1.1)* - 任务可关联父任务并查询父子关系
- **断点续跑** *(v1.1)* - 保存中间状态，重试或恢复时从最近检查点继续
- **Checkpoint 历史版本与回退** *(v1.14)* - 支持按版本读取 / 列出历史 checkpoint（`load_checkpoint(version=...)` / `list_checkpoints`），并可带原因将终态任务回退到指定版本（`rollback_checkpoint`）：截断更高版本，使后续重试从回退头继续
- **共享上下文（Blackboard）** *(v1.1；v1.14 起三后端)* - 支持 Memory / SQLite / Redis 后端、scope 命名空间（task / group / session）、可选 TTL 与 `max_entries` LRU 淘汰
- **Session 维度** *(v1.14)* - 任务可选 `session_id`（≤128 字符），支持按会话查询（`TaskQuery` / `list_tasks(session_id=...)`）与成本聚合（`get_cost_summary(session_id=...)`），可与 Blackboard `scope="session:<id>"` 联动
- **智能体身份元数据** *(v1.14 P2)* - 任务可选 `agent_id`（≤256 字符）/ `agent_version`（≤128 字符），支持按身份查询（`TaskQuery` / `list_tasks(agent_id=..., agent_version=...)`），与 Shared Contracts `agent` 字段对齐；不做能力匹配
- **MCP 工具适配** *(v1.14 P2，可选 `neotask[mcp]`)* - `neotask.contrib.mcp.McpToolExecutor` 把 MCP tool 包装为可调度、可重试、带进度上报的任务；`isError` 默认记业务失败 `mcp_tool_error`（可配置为可重试），不内置 tool schema
- **向量记忆** *(v1.14 P2，可选 `neotask[vector-pg]`)* - `neotask.contrib.vector_memory` 提供 `VectorMemoryStore` 端口、进程内 `InMemoryVectorStore` 与 Postgres/pgvector `PgVectorMemoryStore`；余弦检索、scope 隔离、TTL 与维度校验，不依赖 embedding 模型
- **链级 / Session 预算继承** *(v1.14 P2)* - `submit_chain` 支持 `chain_max_cost` / `chain_max_tokens` 链级汇总上限；父任务预算锚定并继承给子任务；`TaskPoolConfig` / `SchedulerConfig` / `EngineConfig.session_budgets` 配置会话预算；作用域汇总严格超限时上报任务以 `BUDGET_EXCEEDED` 失败
- **Evals 写读链路** *(v1.14)* - `report_evaluation` 在任务上写入最新 `{score, labels, evaluator}`（终态可写），发布 `task.evaluation_reported`，并透传任务 JSON / 结果视图 / `explain_task`；`get_evaluation_summary` 聚合评估结果，不解释分数、不参与调度
- **只读 Analytics / 本地质量报表** *(v1.14)* - `neotask analytics`（及 `neotask.contrib.analytics.build_quality_report`）只读消费持久化事件，按 `task_type` / `session` / `group` 聚合成功率、重试率与 token 成本，`--min-samples` 控制冷启动样本量下限；`task.cost_reported` 自 v1.14 起随持久化事件写入，保证重试与补报成本完整累计
- **SQLite 组提交** *(v1.14，可选，默认关闭)* - 并发 SQLite 事务合并为更少的 BEGIN/COMMIT 提交（`sqlite_group_commit`）；批内失败时整批回滚并按序逐条重放
- **人工介入** *(v1.3)* - 任务可等待外部信号唤醒，并释放 worker 槽位
- **分组限流** *(v1.5)* - 按业务分组限制进程内并发与启动速率
- **周期去重** *(v1.5)* - 多实例周期执行按确定性 slot ID 去重，避免重复执行
- **可靠持久化事件** *(v1.6，默认关闭)* - 生命周期事件与状态变更同事务写入（Memory/SQLite/Redis）；至少一次投递、消费者位点、退避重试、死信、容量守卫与背压
- **持久化进度事件** *(v1.6，默认关闭)* - 按节流间隔落库 `task.progress`，使用独立保留期
- **事件巡检** *(v1.6)* - 只读事件接口（`/api/events`、SSE 流）、`neotask events` 命令，以及 `get_metrics()` 的 `event_store` 段
- **智能体嵌入** *(v1.10)* - `current_task()` 执行上下文、`snapshot()` 展示快照、进度子步骤、`rate_limit_key` 别名、事件死信 UI 与只读 `cluster status`
- **任务依赖与执行策略** *(v1.11)* - 单父 `depends_on` / `submit_chain`、确定性释放与失败传播、`RetryPolicy` 退避、`explain_task()` 与 PENDING 优先级调整
- **NeoFlow 执行面接入** *(v2.0，可选 `neotask[flow]`)* - 任务入站、EventStore 驱动出站、实例注册与执行协调主动端口（Lease 续期 / Checkpoint / Inventory）、任务级暂停恢复、HTTPS Webhook（证书/主机名校验与防 SSRF）、多目标隔离、Prometheus 指标与结构化日志；未启用时 1.x 零额外开销

------

## 应用场景

| 场景                   | 说明                         | 推荐配置                | 使用入口       |
| :--------------------- | :--------------------------- | :---------------------- | :------------- |
| **AI 文生图/视频生成** | 耗时任务排队，避免阻塞主流程 | `worker_concurrency=3`  | TaskPool       |
| **批量文件处理**       | 转码、压缩、上传等批量操作   | `worker_concurrency=10` | TaskPool       |
| **网页爬虫调度**       | 分布式爬取，防止被封         | `storage_type="redis"`  | TaskPool       |
| **定时报表发送**       | 每天9点发送日报              | `cron="0 9 * * *"`      | TaskScheduler  |
| **延迟通知**           | 用户操作后5分钟发送提醒      | `delay_seconds=300`     | TaskScheduler  |
| **心跳检测**           | 每30秒检测服务健康状态       | `interval_seconds=30`   | TaskScheduler  |
| **后台数据分析**       | 夜间执行数据聚合任务         | `cron="0 2 * * *"`      | TaskScheduler  |

---

## 架构&演进

```mermaid
flowchart TB
    subgraph ACCESS["接入层与公共 API"]
        direction LR
        APP(["智能体 / 业务应用<br/>sync / async 调用"])
        API["HTTP / CLI / Web 操作台<br/>提交 · 查询 · 运维"]
        POOL[["TaskPool<br/>即时 · 批量 · 等待"]]
        TS[["TaskScheduler<br/>延时 · 周期 · Cron"]]
        ENGINE[["TaskEngine<br/>纯异步入口"]]
    end

    subgraph CORE["核心执行"]
        direction LR
        DISPATCH["TaskDispatcher<br/>字段归一化 · 幂等 · 入队"]
        LIFE["LifecycleManager<br/>状态机 · 缓存 · 结果视图 · TTL"]
        QUEUE["QueueScheduler<br/>优先队列 + 延迟队列"]
        WORKER["WorkerPool<br/>并发 · 分组准入 · 重试"]
        PREFETCH["TaskPrefetcher<br/>批量预取 · 背压退避"]
        EXEC["执行器<br/>async / thread / process / custom"]
    end

    subgraph CTX["执行上下文"]
        direction LR
        TASKCTX["TaskContext<br/>current_task · metadata · trace"]
        PROGRESS["ProgressReporter<br/>progress · message · step/total_steps"]
        STATE["Checkpoint · Cost · Signal<br/>断点 · 成本 · 人工介入"]
    end

    subgraph REL["可靠性与事件"]
        direction LR
        BUS["EventBus<br/>生命周期 + 进度事件"]
        DURABLE["DurableDispatcher<br/>sequence · offsets · at-least-once"]
        DLQ["重试与死信<br/>retry · dead letters · replay"]
        LOCK["LockManager<br/>Memory/Redis · fencing · WatchDog"]
        HEART["Heartbeat & Reclaimer<br/>节点心跳 · 孤儿回收"]
    end

    subgraph OPS["可观测与运维"]
        direction LR
        METRICS["metrics<br/>计数 · 队列 · 健康"]
        SNAPSHOT["snapshot<br/>展示契约 · worker 利用率"]
        CONSOLE["Web 操作台<br/>任务 · /deadletters"]
        CLI["CLI<br/>cluster status · diagnose · compact"]
    end

    subgraph DATA["存储层"]
        direction LR
        MEM[("Memory<br/>进程内")]
        SQL[("SQLite<br/>单机持久化")]
        REDIS[("Redis<br/>共享队列 / 锁 / 心跳")]
    end

    NEOFLOW["NeoFlow 2.0<br/>DAG 拆解 · 下发 · 状态推进"]:::external

    APP --> POOL
    API --> POOL
    TS --> POOL
    ENGINE --> DISPATCH
    POOL --> DISPATCH
    DISPATCH --> LIFE
    DISPATCH --> QUEUE
    QUEUE --> WORKER
    PREFETCH --> WORKER
    WORKER --> EXEC
    EXEC --> TASKCTX
    TASKCTX --> PROGRESS
    TASKCTX --> STATE
    LIFE --> BUS
    LIFE --> DURABLE
    DURABLE --> DLQ
    WORKER --> LOCK
    WORKER --> HEART
    LIFE --> DATA
    QUEUE --> DATA
    DURABLE --> DATA
    POOL --> METRICS
    POOL --> SNAPSHOT
    POOL --> CONSOLE
    POOL --> CLI
    POOL -. "执行面接入" .-> NEOFLOW

    classDef entry fill:#EEF2FF,stroke:#6366F1,color:#1E1B4B,stroke-width:1.4px
    classDef api fill:#E0F2FE,stroke:#0284C7,color:#0C4A6E,stroke-width:1.4px
    classDef core fill:#ECFDF5,stroke:#059669,color:#064E3B,stroke-width:1.4px
    classDef context fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px
    classDef reliability fill:#FEF2F2,stroke:#DC2626,color:#7F1D1D,stroke-width:1.4px
    classDef ops fill:#F5F3FF,stroke:#7C3AED,color:#4C1D95,stroke-width:1.4px
    classDef storage fill:#F8FAFC,stroke:#475569,color:#0F172A,stroke-width:1.4px
    classDef external fill:#FFFFFF,stroke:#94A3B8,color:#475569,stroke-dasharray:5 3

    class APP,API entry
    class POOL,TS,ENGINE api
    class DISPATCH,LIFE,QUEUE,WORKER,PREFETCH,EXEC core
    class TASKCTX,PROGRESS,STATE context
    class BUS,DURABLE,DLQ,LOCK,HEART reliability
    class METRICS,SNAPSHOT,CONSOLE,CLI ops
    class MEM,SQL,REDIS storage

    style ACCESS fill:#F8FAFF,stroke:#C7D2FE,stroke-width:1px
    style CORE fill:#F0FDF4,stroke:#A7F3D0,stroke-width:1px
    style CTX fill:#FFFBF5,stroke:#FED7AA,stroke-width:1px
    style REL fill:#FFF7F7,stroke:#FECACA,stroke-width:1px
    style OPS fill:#FAF8FF,stroke:#DDD6FE,stroke-width:1px
    style DATA fill:#F8FAFC,stroke:#CBD5E1,stroke-width:1px
```

> 实线表示进程内/必需路径，虚线表示可选、委托或外部边界。存储层统一承载任务、队列、持久化事件与 checkpoint；`snapshot()` 与本地运维入口只是同一运行态的只读视图。
>

**发展路线图**

**图注**：NeoTask 是可独立自足的本地执行 SDK —— DAG 拆解、任务下发与状态推进属于上层**控制面**（NeoFlow），NeoTask 仅作为**执行面**与其对接（拉取任务 → 执行 Handler → 上报事件）。若需要 DAG 支持，请升级 2.0 版本，并配合 NeoFlow。

> 唯一的界面是可选的**单节点操作台**（`neotask[ui]`），面向当前节点提供任务详情、signal / cancel / retry 与持久化事件只读视图，写操作记入审计日志并可选用 token 保护；不做跨节点视图，也不提供删除操作。安装后用 `neotask webui --executor 模块:函数` 直接启动，或把 `WebUIServer` 嵌入已有进程。任务与事件的线协议在 1.x 内冻结，详见 [API 参考](https://task.helpenx.com/docs/v2.0/api-reference/)。

```mermaid
timeline
    title NeoTask 架构演进路线图

    section v0.1
        基础任务池 : 本地内存队列
                   : 异步执行引擎
                   : 内存/SQLite存储

    section v0.2
        可观测性 : 事件总线
                 : 指标收集
                 : 健康检查

    section v0.3
        定时调度 : 延时队列/时间轮
                 : 周期任务
                 : Cron表达式

    section v0.4
        分布式基础 : Redis共享队列
                   : 分布式锁

    section v0.5
        性能优化 : 预取机制
                 : 批量操作
                 : 连接池优化

    section v1.0
        高可用保障 : 看门狗续期
                   : 超时检测
                   : 故障自动恢复

    section v1.1
        本地能力补全 : Checkpoint断点续跑
                               : 成本与耗时采集
                               : 父子任务关联
                               : 本地上下文存储
                               : 自定义失败状态

    section v1.2
        性能与监控 : 批量写入优化
                   : 查询索引
                   : 进度上报节流
                   : 事件批量派发
                   : 指标快照接口
                   : 基准测试套件

    section v1.3
        人工介入 : 等待状态（waiting）
                 : 挂起/唤醒事件
                 : 基于 Checkpoint 的恢复

    section v1.4
        单节点操作台 : 任务列表排序与分页
                   : Signal / Cancel / Retry 操作
                   : Prometheus导出器
                   : 崩溃恢复与停机矩阵

    section v1.5
        单节点去重与分组限流 : Slot 确定性任务 ID
                         : 重启 / 重放去重
                         : 分组并发上限
                         : 令牌桶速率限制

    section v1.6
        单节点可靠事件 : 持久化事件 Outbox
                      : 事件原子落库
                      : 终态事件重放
                      : 本地重试与死信

    section v1.7
        幂等与结构化任务 : 业务幂等键
                         : 元数据查询与批次 ID
                         : 单任务重试与超时
                         : 结构化错误与并行等待

    section v1.8
        执行扩展点与吞吐治理 : 稳定执行器协议与注册入口
                         : 完成路径剖析与回退修复
                         : 可复现基线与波动区间

    section v1.9
        生产运维与调度增强 : 系统内部优先级，保留且不对用户开放
                           : 可观测性、诊断与死信运维
                           : 单机多进程部署

    section v1.10
        智能体嵌入与本地运维 : current_task()、snapshot() 与进度子步骤
                             : 死信 UI 与只读 cluster status
                             : purge、TTL 语义收口与 SQLite compact

    section v1.11
        任务依赖与执行策略 : 单父 depends_on / submit_chain
                           : RetryPolicy 与 explain_task()
                           : PENDING 限定 update_priority()

    section v1.12
        生产预设与事件驱动等待 : production 预设（sqlite / redis）
                               : wait_any 与完成通知快路径
                               : 执行器路由与 fan-in 配方

    section v1.13
        流式回收、预算与重试分类 : iter_results_async / as_completed
                                 : max_cost / max_tokens 预算护栏
                                 : NonRetryableError 与可重试业务失败
                                 : 智能体嵌入实践

    section v1.14（已发布）
        1.x 本地数字员工底座 : Blackboard 端口与 Redis / SQLite 后端
                             : Session 维度与聚合
                             : Evals 上报与汇总
                             : 只读 Analytics、Checkpoint 历史与回退
                             : SQLite 写批处理（C4b）

    section v2.0
        NeoFlow执行面接入 : 任务入站（TaskSource / TaskConsumer）
                                 : 事件上报（EventSink / EventReporter + Delivery State）
                                 : HTTPS Webhook 出站/注册与多目标隔离
                                 : 实例注册与能力/资源上报（InstanceRegistry）
                                 : 执行协调主动端口（Lease / Checkpoint / Inventory）
                                 : 任务级暂停恢复与控制消息
                                 : Prometheus 指标与结构化日志


    section sandbox 1.0
        可选伴随组件 : Sandbox / Execution / Workspace / Lease
                     : 进程与 OCI Adapter
                     : 执行证明与能力上报

    section sandbox 1.1
        池化与复用 : 预热与共享租约
                   : Workspace 快照
                   : Execution 公共 API
```

> 可选伴随组件 `neotask-sandbox` 使用独立版本线，按需启动，不占用核心 minor。
>
> 1.x / 2.x 能力归属与当前版本状态详见 [版本路线图](https://task.helpenx.com/docs/v2.0/roadmap/)；1.14 新增能力见 [共享上下文 Blackboard](https://task.helpenx.com/docs/v2.0/blackboard/)、[Session 维度](https://task.helpenx.com/docs/v2.0/session/)、[评估上报 Evals](https://task.helpenx.com/docs/v2.0/evaluations/)、[只读质量报表](https://task.helpenx.com/docs/v2.0/analytics/)、[Checkpoint 历史与回退](https://task.helpenx.com/docs/v2.0/checkpoint/#checkpoint-history-rollback) 与 [SQLite 组提交](https://task.helpenx.com/docs/v2.0/sqlite-group-commit/)。
>

------

## 快速上手

详细使用方式 请参阅 [文档](https://task.helpenx.com/docs/v2.0/quickstart/)

### 安装

**环境要求**：Python ≥ 3.10。基础包依赖 `aiosqlite`（SQLite 存储）与 `croniter`（Cron 表达式）两个库；Redis（`neotask[redis]`）、psutil（`neotask[monitor]`）、单节点操作台（`neotask[ui]`）、Prometheus 导出器（`neotask[metrics]`）与 NeoFlow 执行面接入（`neotask[flow]`，声明 Redis 适配器依赖；Webhook 仅用标准库）等为可选扩展，按需安装。

```sh
# 基础安装
pip install neotask

# 带 Redis 分布式支持
pip install neotask[redis]

# NeoFlow 执行面接入（v2.0 可选子包）
pip install "neotask[flow]"

# 完整安装
pip install neotask[full]
```

PyPI 发布包已内嵌固定版本的 HelpenX Shared Contracts `v0.4.0` 契约包（发布构建时从 `https://contracts.helpenx.com` 拉取并校验），安装后 `load_contract_bundle()` 可离线使用。源码运行时若未生成契约包，会在首次加载时从站点拉取固定版本到本地缓存；设置 `NEOTASK_CONTRACTS_DIR` 可覆盖为外部目录。详见 [HelpenX 契约适配层](https://task.helpenx.com/docs/v2.0/helpenx-contract-adapter/#contract-bundle)。

版本线约束：长期维护的 1.x 建议固定 `pip install "neotask>=1.14,<2"`，2.x 固定 `pip install "neotask>=2,<3"`（当前为 2.0.0，`pip install neotask` 默认即解析到 2.x）。两条版本线共用同一固定版本的 Shared Contracts 基线（`0.4.0`）；2.0 core 已继承 1.x（1.15.1）基线能力，`PAUSED` 与 `neotask.flow` 属于 2.x 独立能力，详见 [1.x / 2.x 跨版本兼容](https://task.helpenx.com/docs/v2.0/helpenx-contract-adapter/#version-compatibility)。



### 即时任务（TaskPool）

```python
from neotask import TaskPool

async def process(data):
    return {"result": "done", "data": data}

# 创建任务池
pool = TaskPool(executor=process)

# 提交任务
task_id = pool.submit({"id": 123})

# 等待结果
result = pool.wait_for_result(task_id)

pool.shutdown()
```

### 定时任务（TaskScheduler）

```python
from neotask import TaskScheduler

scheduler = TaskScheduler(executor=process)

# 延时 60 秒执行
scheduler.submit_delayed({"id": 123}, delay_seconds=60)

# 每 5 分钟执行一次
scheduler.submit_interval({"id": 123}, interval_seconds=300)

# 每天 9 点执行
scheduler.submit_cron({"id": 123}, "0 9 * * *")

scheduler.shutdown()
```

### 使用上下文管理器

```python
with TaskPool(executor=process) as pool:
    task_id = pool.submit({"id": 123})
    result = pool.wait_for_result(task_id)
```

异步宿主可将启停提升到应用 lifespan：`async with TaskPool(...) as pool`；纯异步入口也支持 `async with TaskEngine(...) as engine`，避免在每次请求中重复创建/销毁任务池。

### 使用事件回调

```python
from neotask import TaskPool

async def on_task_created(event):
    print(f"任务创建: {event.task_id}")

async def on_task_completed(event):
    print(f"任务完成: {event.task_id}, 结果: {event.data}")

async def on_task_failed(event):
    print(f"任务失败: {event.task_id}, 错误: {event.data}")

pool = TaskPool(executor=my_executor)
pool.start()

# 注册事件回调
pool.on_created(on_task_created)
pool.on_completed(on_task_completed)
pool.on_failed(on_task_failed)

task_id = pool.submit({"test": "event"})
result = pool.wait_for_result(task_id)
```

### 任务进度上报

在异步 executor 中调用 `report_progress()`（线程 executor 中用 `report_progress_sync()`）
即可发布进度；通过 `pool.on_progress()` 订阅：

```python
from neotask import TaskPool, report_progress

async def transcode(data):
    await report_progress(0.2, "探测中")
    # ... 执行具体工作 ...
    await report_progress(0.8, "转码中")
    return {"ok": True}

async def on_progress(event):
    print(f"{event.task_id}: {event.data['progress']:.0%} {event.data['message']}")

pool = TaskPool(executor=transcode)
pool.on_progress(on_progress)
pool.start()
task_id = pool.submit({})
pool.wait_for_result(task_id)
```

进度会同时写回任务记录（`get_task(task_id)["progress"]`），任务成功时自动收敛为
`1.0`。在任务执行上下文之外调用是安全的空操作（返回 `False`）。

### 智能体嵌入（v1.10）

handler 内可直接读取任务上下文、上报阶段进度；宿主侧可用 `snapshot()` 获取稳定展示数据：

```python
from neotask import TaskPool, TaskPoolConfig, current_task, report_progress

async def handler(data):
    task = current_task()
    await report_progress(0.5, "inference", step=2, total_steps=3)
    return {"task_id": task.task_id, "text": data["prompt"]}

async def main():
    with TaskPool(handler, TaskPoolConfig.memory()) as pool:
        task_id = pool.submit({"prompt": "hello"}, rate_limit_key="user:42")
        result = await pool.wait_for_result_async(task_id, timeout=30)
        print(result, pool.snapshot())
```

- `rate_limit_key` 是 `group` 的别名，仍是**进程内**限流，不是 Redis 全局配额；
- 异步端点用 `*_async`，普通线程用同步 `wait_for_result`；不要池内事件循环里调同步 API；
- process 执行器不跨进程传播 ContextVar，`current_task()` 返回 `None`。

FastAPI / LangGraph 适配、同步等待、TTL/purge、死信 UI 与容器化配方见[智能体嵌入指南](https://task.helpenx.com/docs/v2.0/agent-embedding/)；可运行示例见
`examples/30_fastapi_embed.py`、`31_agent_chain.py`、`32_progress_steps.py`。

运维入口：

```bash
neotask cluster status --redis-url redis://127.0.0.1:6379/2
neotask storage compact --sqlite-path data/tasks.db --vacuum
```

### 任务依赖与执行策略（v1.11）

单父、同存储的轻量依赖原语：`depends_on=parent_id` 让子任务在父成功后才入队执行；父失败/取消/缺失会确定传播错误码，启动时自动补偿崩溃窗口：

```python
from neotask import RetryPolicy, TaskPool, TaskPoolConfig

async def step(data):
    return {"step": data["step"], "parent": data.get("__parent_result__")}

with TaskPool(step, TaskPoolConfig.memory()) as pool:
    task_ids = pool.submit_chain(
        [
            {"data": {"step": "fetch"}},
            {
                "data": {"step": "transform"},
                "retry_policy": RetryPolicy(
                    max_retries=3, delay=0.5, backoff="exponential", max_delay=5.0
                ),
            },
        ],
        inject_parent_result=True,
    )
    print(pool.explain_task(task_ids[1]))
```

- `explain_task(task_id)` 返回稳定 schema v1（只读，不含 `data/result`）：队列位置、依赖阻塞、生效重试参数与 `next_delay`、最后错误码与确定性建议；Web 详情同步展示。
- `update_priority(task_id, priority)` 仅对 `PENDING` 任务生效（用户优先级 `0–3`），先 CAS 更新字段再尽力重排队列；不抢占 `RUNNING`。
- **边界**：单父、线性、同存储；单机多进程（Redis）可用，不保证跨主机；Memory 仅进程内，SQLite 单写入者。不是 DAG，多父扇入与动态路由归 2.0 / NeoFlow。子任务阻塞期间仍是 `PENDING`（通过 `explain_task()` 的 `blocked` 判断）；延迟/周期入口不接受依赖与 `retry_policy`；`RetryPolicy` 不含 jitter；周期任务实例不作为依赖父。

可运行示例见 `examples/33_dependency_chain.py`、`34_retry_policy.py`。完整设计与契约见 [v1.11 计划](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.11-plan.md) 与 [执行契约](https://github.com/neopen/neotask/blob/main/docs/neotask-execution-contract.md)。

### 生产预设、事件驱动等待与扩展配方（v1.12）

`TaskPoolConfig.production` / `SchedulerConfig.production` 提供显式的生产起点配置：

```python
from neotask import TaskPool, TaskPoolConfig

config = TaskPoolConfig.production("sqlite", sqlite_path="tasks.db")
# Redis 共享队列会自动设置 lock_type="redis"
# redis_config = TaskPoolConfig.production("redis", redis_url="redis://127.0.0.1:6379/0")
# 持久化事件默认关闭，需要时显式 durable_events=True

with TaskPool(handler, config) as pool:
    ids = [pool.submit({"job": i}) for i in range(3)]
    first = pool.wait_any(ids, timeout=30)   # 首个终态任务的结果视图
    views = pool.wait_all(ids, timeout=30)   # 与 v1.7 相同的契约与返回结构
```

- 预设仅接受 `sqlite` / `redis`（拒绝 memory）；`durable_events=True` 开启 `EventStoreConfig(enabled=True)` 并固定 `running_persist_delay=0`；其余字段保持既有默认（`worker_concurrency=10`、`max_retries=3`、`idempotency_ttl=86400`、默认 `sqlite_path` 等），可用 `dataclasses.replace` 定制——它是起点配置，不自动降低并发或调整重试/TTL。`durable_events=True` 有明显写入开销（剖析报告中 SQLite 吞吐约减半），按需开启。
- `wait_all` 本地由完成通知唤醒（memory / sqlite 不再整批轮询，Redis 保留 0.05s 跨进程回查兜底）；返回顺序、缺失 `null`、共享截止与超时语义不变。它本身就是批量聚合 API（结果视图列表）；需要“每完成一条即处理”时使用下文的流式 `iter_results_async` / `as_completed`。Redis 下 0.05s 兜底会回查全部未结束任务，数千任务批量等待时建议分组或结合事件订阅。
- `wait_any[_async]` 返回首个终态任务的结果视图（失败/取消同样视为终态并正常返回视图），缺失 ID 忽略，空输入或全部缺失返回 `None`，超时抛 `WaitAnyTimeoutError`（`WAIT_ANY_TIMEOUT`）且不取消任务；`TaskScheduler` 转发 `wait_all` / `wait_any`。
- **配方而非核心**：执行器路由通过 `neotask.executors` 注册表与逐任务 `executor_options`（`examples/35_executor_routing.py`），核心不解释 `executor_options`，路由键与稳定性由宿主注册的工厂决定；CPU 密集型任务可直接设 `executor_type="process"` 使用内置 `ProcessExecutor`（不传 ContextVar，处理器与参数需可序列化），无需路由配方；进程内轻量 fan-in 用 `wait_all` 后普通提交（`examples/36_local_fan_in.py`）。核心依赖仍为单父：不做通用事件聚合引擎，1.x 不做多父 fan-in。
- SQLite 写路径剖析（[v1.12 报告](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.12-sqlite-write-profile.md)）：写路径约占墙钟 50%，B=16 合并事务模型预计提升 39%–41%；**v1.12 不实现** group commit，另立 C4b 实施计划评审。生产预设不会降低并发，高并发写需自行调低 `worker_concurrency` 或切换 Redis；`submit_many` 可减少事务数（900→601），但报告中 p95 延迟由 49ms 升至 2570ms，延迟敏感场景慎用。

可运行示例见 `examples/35_executor_routing.py`、`36_local_fan_in.py`。完整设计与决策见 [v1.12 计划](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.12-plan.md)。

### 流式结果回收、预算护栏、重试分类与智能体实践（v1.13.0）

> 流式结果回收（`iter_results_async` / `as_completed`）、预算护栏（`max_cost` / `max_tokens`）、重试分类（`NonRetryableError` / `report_failure(..., retryable=True)`）与智能体实践（[智能体嵌入指南](https://task.helpenx.com/docs/v2.0/agent-embedding/) + 示例 37–39）已随 v1.13.0 发布（2026-12-20，C1–C4）；详见 [v1.13 计划](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.13-plan.md) 与 [测试报告](https://github.com/neopen/neotask/blob/main/docs/neotask-v1.13-test-report-2026-12-20.md)。

```python
for view in pool.as_completed(ids, timeout=30):        # 同步迭代（外部线程调用）
    handle(view)                                       # 按完成顺序逐条产出
async for view in pool.iter_results_async(ids, timeout=30):  # 异步生成器
    handle(view)
```

- **流式结果回收**：`iter_results_async(task_ids, timeout=None)`（异步生成器，`TaskPool` / `TaskScheduler` / `TaskEngine`）与 `as_completed(task_ids, timeout=None)`（同步迭代，`TaskPool` / `TaskScheduler`；在 pool 事件循环线程内调用抛 `RuntimeError`）。输入去重保序，缺失 ID 忽略，空/全缺失立即结束；调用时已终态任务先按输入顺序产出，其余按完成顺序产出，失败/取消同样产出视图。共享截止时间超时抛 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`，携带 `completed` / `timed_out` / `timeout`）且不取消任务；提前退出时关闭流可释放全部完成监听器。复用 v1.12 完成通知快路径，Redis 保留 0.05s 跨进程回查，并由内部 `get_many` 仓储批量读取支撑（memory 直查、SQLite 分块 `IN`、Redis 分块 `MGET`，每批 500；非公开 API）；`wait_all` / `wait_any` 契约不变。
- **预算护栏（可选开启，C2 已实现）**：任务级 `max_cost` / `max_tokens`，提交时校验并持久化（拒绝 bool、负数、NaN/Inf 与错误类型，非法抛 `InvalidTaskFieldError`；SQLite 老库自动补列）；在 `TaskLifecycleManager.apply_cost` 单点判定（严格大于，等于上限不触发），越界以 `FAILED` + `BUDGET_EXCEEDED`（`retryable=false`、`failure_reason="budget_exceeded"`）终结，保留已累计成本、不自动重试、不进死信；终态任务追加成本不改写状态/错误；协作式，在成本上报/任务收尾时生效，不强制中断在途模型调用。
- **预算辅助（C2 已实现）**：执行体内 `neotask.remaining_budget()` 返回只读快照（async / thread 可见，无预算或上下文外为 `None`；process 执行器改用 `pool.report_cost` 上报，同样触发预算判定）；`explain_task` 仅在配置预算时附加可选 `budget` 段，`schema_version` 保持 1；结果视图不新增预算字段。
- **重试分类（C3 已实现）**：执行体抛 `NonRetryableError` 时直接 `FAILED`（`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=false`、`failure_reason=null`），不重试、不进死信、`retry_count` 不变；`neotask.report_failure(reason, detail="", *, retryable=False)` 默认行为不变，`retryable=True` 时走既有自动重试/退避链路并保留 `error_info.code="BUSINESS_FAILURE"` / `retryable=true` 与 `failure_reason`，重试耗尽后进入既有死信，重试成功清除 `failure_reason`。`pool.report_failure[_async]` 仅支持直接失败（不提供 `retryable` 参数，父进程无法保证执行器状态与锁语义）；`explain_task` 对 `NON_RETRYABLE_ERROR` 给出确定性建议，HelpenX 契约映射为 `PERMANENT / retryable=false`。
- **智能体实践（C4 已实现）**：[智能体嵌入指南](https://task.helpenx.com/docs/v2.0/agent-embedding/) 覆盖流式消费、预算护栏、重试分类、产物引用、取消边界与追踪透传；可运行示例 `examples/37_streaming_results.py`、`38_budget_guard.py`、`39_retry_classification.py`（断言由单元测试自动实跑）；不新增核心 API 或契约字段。v1.14 的评估、Session、Blackboard、Checkpoint 回退与质量报表见 [Evals](https://task.helpenx.com/docs/v2.0/evaluations/)、[Session](https://task.helpenx.com/docs/v2.0/session/)、[Blackboard](https://task.helpenx.com/docs/v2.0/blackboard/)、[断点续跑](https://task.helpenx.com/docs/v2.0/checkpoint/#checkpoint-history-rollback) 与 [Analytics](https://task.helpenx.com/docs/v2.0/analytics/)。
- **验证 / 反思配方（v1.14，文档 + 示例）**：[验证 / 反思配方](https://task.helpenx.com/docs/v2.0/verify-reflect-recipe/) 给出宿主侧 `@with_verifier` 装饰器，以 `submit_chain` + checkpoint + `rollback_checkpoint(reason=...)` 组合 `NonRetryableError`（质量拒绝）与 `report_failure(..., retryable=True)`（验证临时故障）；可运行示例 `examples/42_verify_reflect_recipe.py`，仍不新增核心 API。
- 不在本版：跨进程共享速率限制、SQLite C4b 写批处理、多父 fan-in / DAG、强制中断、产物存储与 LLM 网关。

### NeoFlow 执行面接入（v2.0，可选）

v2.0 通过可选子包 `neotask.flow` 把 NeoTask 接入 NeoFlow 控制面：入站 `TaskSource/TaskConsumer`、出站 `EventSink/EventReporter`（EventStore + Delivery State）、实例注册 `InstanceRegistry`、执行协调 `ExecutionChannel/ExecutionReporter`（Lease 续期、Checkpoint/Inventory 上报）与任务级 `PAUSED` 暂停/恢复。四个端口可以使用不同传输：Redis Streams（`NeoFlowAdapter`）、标准库 HTTPS Webhook（`WebhookEventSink` / `WebhookInstanceRegistry`，TLS 证书与主机名校验、防 SSRF、凭证不入载荷）或自定义端口实现；出站支持 `FlowConfig.extra_outbounds` 多目标独立投递与死信。

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.flow import FlowConfig, FlowIntegration, OutboundConfig, InboundConfig
from neotask.flow.adapters import WebhookEventSink

pool = TaskPool(
    executor=handler,
    config=TaskPoolConfig.production("sqlite", sqlite_path="data/tasks.db", durable_events=True),
)
FlowIntegration.attach(
    pool,
    FlowConfig(
        inbound=InboundConfig(source=my_task_source),
        outbound=OutboundConfig(
            sink=WebhookEventSink(url="https://events.example.com/neotask"),
            target_id="webhook-primary",
        ),
    ),
)
pool.start()
```

- 通过 `await integration.collect_metrics()` / `await integration.render_metrics()` 获取分端口指标与 Prometheus 文本；结构化日志携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id`。
- 单端口故障不影响本地执行与其他端口；混传示例见 `examples/40_flow_mixed_transport.py`，降级示例见 `examples/41_flow_port_resilience.py`。
- 1.x 用户无需升级：未 `FlowIntegration.attach` 时既不导入 `neotask.flow`，也不创建额外组件、循环或连接。升级、混合传输、安全边界与回退说明见 [v2.0 升级指南](https://task.helpenx.com/docs/v2.0/flow-upgrade-guide)，联调与契约见 [NeoFlow 联调说明](https://task.helpenx.com/docs/v2.0/neoflow-integration) 与 [端口协议与错误码](https://task.helpenx.com/docs/v2.0/flow-ports-and-errors)。

### 可靠持久化事件（v1.6，默认关闭）

开启事件存储后，生命周期事件与任务状态变更在同一事务内写入；消费者按持久化位点续读，投递失败按指数退避重试，最终进入消费者死信而不是被丢弃：

```python
from neotask import EventStoreConfig, TaskPool, TaskPoolConfig

config = TaskPoolConfig.sqlite("tasks.db")
config.event_store = EventStoreConfig(
    enabled=True,
    persist_progress=False,   # 开启后按节流间隔持久化 task.progress 事件
    delivery_max_attempts=5,
)

async def audit(record):      # 至少一次投递：按 record.event_id 去重
    print(record.sequence, record.event_type, record.task_id)

with TaskPool(executor=my_executor, config=config) as pool:
    pool.register_event_consumer("audit", audit, start_from="earliest")
    task_id = pool.submit({"job": 1})
    pool.wait_for_result(task_id)

    records = pool.list_task_events(task_id)   # created -> started -> completed
    pool.get_metrics()["event_store"]          # 序号水位、lag、投递计数
```

无需启动任务池即可巡检事件，也可通过操作台只读接口（`/api/events`、`/api/tasks/{id}/events`、SSE `/api/events/stream`）查看：

```bash
neotask events --storage sqlite --sqlite-path tasks.db --task-id TSK... --json
```

基于同一份持久化事件生成只读本地质量报表（按 `task_type` / `session` / `group` 聚合成功率、重试率与 token 成本；终态样本量低于 `--min-samples` 的分组标记 `cold_start` 且不给出比率）：

```bash
neotask analytics --storage sqlite --sqlite-path tasks.db --min-samples 20
neotask analytics --storage sqlite --sqlite-path tasks.db --json
```

事件独立于任务行保留，并按自身保留策略清理；容量超限抛 `EventStoreFullError`而不是静默丢事件；死信可用 `pool.replay_dead_letter(event_id, consumer)` 重放。详见 [可靠持久化事件](https://task.helpenx.com/docs/v2.0/event-store/)。

v1.9 新增系统内部保留优先级、事件/锁/死信运维入口、诊断信息包、逻辑备份/迁移（`neotask backup|restore|migrate`）与
单机多进程部署。参见 [版本路线图](https://task.helpenx.com/docs/v2.0/roadmap/) 与 [单机多进程部署](https://task.helpenx.com/docs/v2.0/deployment/)。

### 轻量性能自测

官方基准只代表某台机器、某组参数。判断“性能是否符合我的场景”，最快的方法是用自己的 executor 在本机跑一轮：

```bash
# 先确认环境：内置 5ms 演示执行器
python -m neotask.benchmark --tasks 200 --concurrency 8 --warmup 10

# 换成真实执行器：模块:函数 或 文件.py:函数（支持 Windows 绝对路径）
python -m neotask.benchmark --executor my_tasks:handle --tasks 500 --concurrency 16

# 机器可读输出，便于脚本/CI 横向对比
python -m neotask.benchmark --executor my_tasks:handle --json
```

也可以用统一 CLI 入口 `neotask --benchmark`（安装后可用，参数与上面完全一致），或 `python -m neotask --benchmark`。报告中会列出本次使用的任务数、并发度、预热、超时、预取、存储、执行器方式与任务数据模板。

代码中也可以直接调用（异步用 `run_benchmark_async`，同步脚本用 `run_benchmark`）：

```python
from neotask.benchmark import run_benchmark_async

result = await run_benchmark_async(my_executor, tasks=300, concurrency=8)
print(result.format())        # result.to_dict() 可直接 json.dumps
```

口径说明：

- 延迟为 `created_at -> completed_at` 的端到端耗时（含排队），只统计成功任务，p50/p95/p99 用于观察长尾。
- 吞吐 =（成功 + 失败）/ 总耗时；失败单独计数，默认 `max_retries=0`，避免重试放大。
- 固定使用 memory 存储，并关闭健康检查/指标/Reporter，只测任务执行主链路。
- 同步执行器会自动放到线程池运行（报告中显示 `thread`），避免阻塞 Worker 事件循环。
- 结果只反映当前机器与当前参数；横向对比请保持 `--tasks` / `--concurrency` / `--payload` 一致，并加 `--warmup` 预热掉首次空闲退避。



## API 参考

| 方法                                                         | 说明                                                         |
| :----------------------------------------------------------- | :----------------------------------------------------------- |
| `pool.submit(data, priority=2, delay=0)`                     | 提交任务                                                     |
| `pool.submit_batch(tasks, priority=2, partial_on_error=False)` | 批量提交任务（默认全有或全无；传 `partial_on_error=True` 可容忍部分失败，详见[批量提交语义](#批量提交语义)） |
| `pool.wait_for_result(task_id, timeout=300)`                 | 等待任务结果                                                 |
| `pool.get_status(task_id)`                                   | 获取任务状态                                                 |
| `pool.cancel(task_id)`                                       | 取消任务                                                     |
| `pool.task_exists(task_id)`                                  | 判断任务 ID 是否已存在（幂等重提交）                          |
| `pool.report_failure(task_id, reason, detail="")`            | 按业务原因终结运行中的任务（不进入自动重试；不提供 `retryable` 参数） |
| `neotask.report_failure(reason, detail="", *, retryable=False)` / `neotask.NonRetryableError` | v1.13 C3 执行体内失败分类：默认直接失败不重试；`retryable=True` 进入既有重试/死信；抛 `NonRetryableError` 零重试零死信（`NON_RETRYABLE_ERROR`） |
| `pool.submit(data, parent_task_id=parent_id)`                | 提交关联父任务的子任务                                       |
| `pool.get_children(task_id)` / `pool.get_parent(task_id)`    | 查询父子关系                                                 |
| `pool.report_cost(task_id, tokens_in=0, tokens_out=0, api_calls=0, estimated_cost=None, currency=None)` | 累加任务成本并发布 `task.cost_reported` |
| `pool.get_cost_summary(task_ids=None, *, session_id=None)`   | 按指定任务或全部任务聚合成本；`session_id` 仅统计该会话（与 `task_ids` 取交集，v1.14） |
| `pool.report_evaluation(task_id, score, labels=None, evaluator="")` | v1.14 写入最新评估 `{score, labels, evaluator}`（有限数字分数；标签 ≤16 个且单个 ≤64 字符；evaluator ≤128 字符；终态任务同样接受）并发布 `task.evaluation_reported`；提供 `_async` 版本 |
| `pool.get_evaluation_summary(task_ids=None, *, session_id=None)` | v1.14 聚合评估结果：`{task_count, evaluated_count, average_score, min_score, max_score, label_counts, evaluator_counts}`；无评估时分数为 `null`；支持 `session_id` 过滤并与 `task_ids` 取交集 |
| `pool.save_checkpoint(task_id, state) / pool.load_checkpoint(task_id, version=None)` / `pool.list_checkpoints(task_id)` | 显式写入 checkpoint / 读取最新或指定版本 / 按版本升序列出 `{version, created_at}` 历史（v1.14 新增按版本与列表；均有 `_async` 版本；进程执行器可用） |
| `pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` | v1.14 将终态任务回退到指定 checkpoint 版本（默认最新），截断更高版本、注入状态、把 `{version, reason}` 写入 `data["__checkpoint_rollback__"]` 并重新入队；提供 `_async` 版本 |
| `pool.submit(..., task_id=..., resume_from_checkpoint=True)` | 用外部 task_id 重提交并注入最近 checkpoint |
| `pool.context_set(key, value, ttl=None, *, scope=None) / context_get(key, *, scope=None) / context_delete(key, *, scope=None)` | 共享上下文 Blackboard（Memory / SQLite / Redis；异步版本加 `_async`；`blackboard_max_entries` 控制全局 LRU 上限） |
| `await neotask.wait_for_signal(signal, timeout=None, *, waiting_reason=None, prompt=None)` | 在 Handler 内挂起为 `waiting`，信号到达后返回 payload；可选等待原因（≤128 字符）/处理提示（≤1024 字符）写入 `__signal__` 与 `task.waiting` 事件供操作台展示 |
| `pool.signal(task_id, payload=None)`                         | 唤醒 `waiting` 任务并重新入队（先到先得） |
| `pool.list_tasks(status=None, limit=100, offset=0, *, session_id=None, agent_id=None, agent_version=None)` | 按状态与/或 `session_id` / 智能体身份列出任务（如 `"waiting"`；非法状态名抛 `ValueError`；v1.14 支持会话过滤，v1.14 P2 支持 `agent_id` / `agent_version`） |
| `pool.submit(..., task_type="etl", batch_id="b1", session_id="chat-7", agent_id="penshot", agent_version="1.2.0", tags=["a"], metadata={"region": "cn"}, idempotency_key="order-42")` | v1.7 结构化字段与幂等提交：`session_id` 为 v1.14 新增（≤128 字符），`agent_id`（≤256）/ `agent_version`（≤128）为 v1.14 P2 新增；同键同参数返回原 task_id，同键不同参数抛 `IdempotencyConflictError` |
| `neotask.contrib.mcp.McpToolExecutor(session)` / `submit_mcp_tool(pool, "tool", {"q": "..."})` | v1.14 P2 可选 MCP 适配：MCP tool 调用作为任务执行（另有 `submit_mcp_tool_async`；进度回调转为 `task.progress`；`isError` 记 `mcp_tool_error`，默认不可重试，`tool_error_retryable=True` 走自动重试） |
| `neotask.contrib.vector_memory.InMemoryVectorStore()` / `PgVectorMemoryStore(dsn, dimension=1536)` | v1.14 P2 可选向量记忆：`upsert` / `search`（余弦相似度，返回 `{id, score, text, metadata}`）/ `delete` / `count` / `clear`；scope 隔离、TTL、同 store 固定维度；PG 后端惰性连接并需 pgvector 扩展 |
| `pool.submit(..., max_retries=1, retry_delay=0)`             | 单任务重试覆盖（缺省继承全局配置）                            |
| `pool.submit(..., retry_policy=RetryPolicy(max_retries=3, delay=1, backoff="exponential", max_delay=30))` | v1.11 重试策略（与显式 `max_retries`/`retry_delay` 冲突报错） |
| `pool.submit(..., depends_on=parent_id)` / `pool.submit_chain(steps, inject_parent_result=False)` | v1.11 单父依赖与顺序链：父成功后释放子任务，可注入 `data["__parent_result__"]` |
| `pool.submit(..., max_cost=0.25, max_tokens=10_000)`          | 任务级成本 / Token 预算上限（v1.13 C2；`submit_many` / `submit_batch` 条目 / `submit_chain` / `create_pending_task` 同样支持；越界以 `BUDGET_EXCEEDED` 非重试终结） |
| `pool.submit_chain(steps, chain_max_cost=1.0, chain_max_tokens=50_000)` | v1.14 P2 链级汇总预算上限（`submit_chain_async` / 调度器同样支持），全部步骤共享同一作用域；步骤级 `max_cost` / `max_tokens` 仍独立生效 |
| `TaskPoolConfig(session_budgets={"chat-7": {"max_cost": 1.0, "max_tokens": 50_000}})` | v1.14 P2 Session 预算：匹配 `session_id` 的任务自动加入 `session:<session_id>` 作用域并按会话汇总约束；`SchedulerConfig` / `EngineConfig` 同样支持（可用 `BudgetLimit`） |
| `neotask.remaining_budget()`                                 | 执行体内预算只读快照（v1.13 C2；async / thread 可见，无预算或上下文外返回 `None`） |
| `pool.explain_task(task_id)`                                 | v1.11 任务解释（schema v1：队列/依赖阻塞/重试/错误/建议，不含 `data/result`；配置预算时含可选 `budget` 段，v1.13；配置预算作用域时含可选 `budget_scope` 段，v1.14 P2；已评估时含可选 `evaluation` 段，v1.14；有智能体身份时含可选 `agent` 段，v1.14 P2） |
| `pool.update_priority(task_id, priority)`                    | v1.11 修改 PENDING 任务优先级（用户 0–3；best-effort 重排） |
| `pool.query_tasks(TaskQuery(...), limit=100, offset=0)` / `pool.count_tasks(TaskQuery(...))` | 按类型 / 批次 / 会话（v1.14） / 智能体身份（v1.14 P2） / 标签 / 状态 / 分组 / 白名单 metadata 做 AND 组合查询，稳定按 `created_at DESC, task_id ASC` 排序 |
| `pool.purge_tasks(TaskQuery(...), max_tasks=1000)`           | 仅删除终态匹配任务，返回 `{matched, deleted, skipped_non_terminal}` |
| `pool.wait_all(task_ids, timeout=None)`                      | 共享截止时间并行等待；结果按输入顺序返回（缺失为 `None`），超时抛 `WaitAllTimeoutError` |
| `pool.iter_results_async(task_ids, timeout=None)`            | 异步生成器，按完成顺序逐条产出结果视图；超时抛 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`）且不取消任务（v1.13） |
| `pool.as_completed(task_ids, timeout=None)`                  | 同步迭代结果视图（完成顺序；外部线程调用，pool 事件循环线程内抛 `RuntimeError`）；提前退出请关闭流（v1.13） |
| `pool.get_idempotency_record(key)` / `pool.purge_idempotency_records(before=None)` | 查询或清理幂等记录 |
| `pool.on_progress(handler)`                                  | 订阅进度事件                                                 |
| `scheduler.submit_delayed(data, delay_seconds)`              | 提交延时任务                                                 |
| `scheduler.submit_interval(data, interval_seconds)`          | 提交周期任务                                                 |
| `scheduler.submit_cron(data, cron_expr)`                     | 提交 Cron 任务                                               |

详细 API 文档见[这里](https://task.helpenx.com/docs/v2.0/api-reference/)

### 批量提交语义

`submit_batch` 默认是**全有或全无**语义：任意一条任务在序列化、持久化或入队时失败，整批回滚，并抛出 `BatchSubmitError`，其中包含失败索引与根因。

传入 `partial_on_error=True` 可容忍部分失败：

```python
result = pool.submit_batch(tasks, partial_on_error=True)
print(result.succeeded)  # 实际提交成功的 task_id 列表
print(result.failed)     # [{"index": 3, "data": {...}, "error": "queue is full"}]
```



## 使用须知

以下几处行为容易被误解，特此说明：

- **`get_result` 与 `wait_for_result` 的区别**：`wait_for_result(task_id)` 直接返回 executor 的原始结果；`get_result(task_id)` 返回元数据包装字典`{task_id, status, result, error, error_info, failure_reason, task_type, batch_id, session_id, agent_id, agent_version, evaluation, tags, metadata, parent_task_id, estimated_cost, cost_tracking, queue_wait_ms,
  duration_ms, created_at, completed_at}`，真实结果在 `result` 字段。
  `error_info` 为 v1.7 结构化错误（`{code, exception_type, retryable, traceback}`）。
- **`wait_for_result` 异常**：等待 `failed` 任务抛 `TaskFailedError`（消息为 `task.error or "Task failed"`，属性 `task_id`、`error_info`、`failure_reason`）；等待 `cancelled` 任务抛 `TaskCancelledError`（消息 `"Task was cancelled"`，属性 `task_id`）；任务不存在抛 `TaskNotFoundError`；超时抛 `neotask.TimeoutError`。均继承自 `TaskSchedulerError`。
- **`wait_all` 返回类型（v1.7）**：返回与输入顺序一致的结果视图列表（缺失为 `None`，重复 ID 重复输出），替换旧的 `task_id → 结果` 字典；共享截止时间超时抛 `WaitAllTimeoutError`，携带部分 `results` 与 `timed_out`。
- **评估上报（v1.14 Evals）**：调用 `pool.report_evaluation(task_id, score, labels=["pass"], evaluator="rubric")`（执行器内用 `_async` 版本）写入最新评估；重复上报以最新一次覆盖，终态任务同样接受。`score` 必须为有限数字（不解释范围、不裁剪）；`labels` 去首尾空白并按首次出现顺序去重（≤16 个、单个 ≤64 字符）；`evaluator` 去首尾空白（≤128 字符，可为空串）。非法值抛 `InvalidTaskFieldError` 且不写入。成功后发布 `task.evaluation_reported`，并体现在任务 JSON、结果视图与 `explain_task`；`get_evaluation_summary` 聚合 `evaluated_count`、平均/最小/最大分数、标签计数与非空 evaluator 计数，不影响调度、重试或预算。
- **成本上报**：在执行器内调用 `neotask.report_cost(tokens_in=..., tokens_out=..., api_calls=..., estimated_cost=..., currency="USD")`；进程执行器或任务结束后才拿到的用量改用 `pool.report_cost(task_id, ...)`。多次上报按字段累加。任务上报过成本时，`task.completed` 事件的 `data` 变为 `{"result": ..., "cost": {...}}`；未上报时保持原始结果不变。开启持久化事件后，v1.14 起 `task.cost_reported` 会随成本字段同事务持久化，供只读质量报表累计成本。
- **预算护栏（v1.13 C2）**：任务设置 `max_cost` / `max_tokens` 后，成本或 Token 严格超过上限会以 `FAILED` + `error_info.code="BUDGET_EXCEEDED"` / `failure_reason="budget_exceeded"` 终结，保留已累计成本、不重试、不进死信；终态任务追加成本不改变终态。成本金额按 4 位小数归一化，负数、NaN/Inf、非数值金额或负数/非整数计数会抛 `InvalidTaskFieldError` 且不落库。预算是协作式，不强制中断在途调用；执行体内可用 `neotask.remaining_budget()` 查询只读快照（async / thread；process 通过 `pool.report_cost` 上报）。
- **链级 / Session 预算继承（v1.14 P2）**：`submit_chain(..., chain_max_cost=..., chain_max_tokens=...)` 为整条链创建共享的随机 `chain:<uuid>` 作用域（自动作用域 ID 不进入幂等摘要，并发同键提交只创建一条链；同键幂等重试命中既有链复用原作用域；幂等记录过期/清理后同键重新提交获得独立作用域）；带 `max_cost` / `max_tokens` 的父任务在首次派生子任务时升级为预算锚点，父任务与全部后代汇总受同一上限约束；匹配 `session_id` 的任务自动加入 `session_budgets` 配置的 `session:<session_id>` 作用域（`BudgetLimit` 或字典，超长 session_id 使用确定性 `session:<sha256>` 保持在 128 字符内）。作用域内全部任务（含终态任务与锚点，以及清理终态任务后归档到存储后端的用量）汇总严格超过上限时，上报成本的任务以 `FAILED` + `BUDGET_EXCEEDED` / `failure_reason="budget_exceeded"` 失败，错误文本为 `Budget scope <id> exceeded: ...`；金额按 4 位小数归一化后比较，`session:` / `chain:` 保留前缀不计入同名 `task_id` 锚点，任务级上限仍优先判定。作用域归档台账会随 `neotask storage backup/restore/migrate` 一起导出和恢复。同一作用域内「写入成本」与「汇总作用域」串行化（memory 锁 / SQLite 写事务 / Redis 作用域互斥），并发上报不会都看到对方已落库成本而全部误判超限。`explain_task` 在有作用域时附加可选 `budget_scope` 段；`remaining_budget()` 仍为任务级快照。
- **业务失败与异常失败**：审核不通过、风控拒绝这类"业务判失败"应在执行器内调用`neotask.report_failure("qa_failed", "score=10")` 后正常返回——NeoTask 会把任务定稿为`FAILED`、记录 `failure_reason="qa_failed"`、`retry_count` 保持 0，并在 `task.failed`事件里带上 `reason`；抛异常仍走原有的自动重试与死信投递。执行器之外用`pool.report_failure(task_id, reason)`，它只接受 RUNNING 状态的任务。
- **重试分类（v1.13 C3）**：三种失败档次——普通异常走自动重试直到耗尽进死信；`raise NonRetryableError("...")` 直接 `FAILED`（`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=false`，不重试、不进死信、`retry_count` 不变），适合校验失败/内容策略拒绝；`neotask.report_failure(reason, detail="", retryable=True)` 进入既有重试/死信链路（`error_info.code="BUSINESS_FAILURE"`、`retryable=true`，保留 `failure_reason`），适合上游 429/5xx 等临时性业务失败。重试成功会清除 `failure_reason`；`pool.report_failure[_async]` 不提供 `retryable` 参数。
- **事件类型串**：生命周期事件名是带命名空间的 `task.created` / `task.started` / `task.completed` / `task.failed` / `task.cancelled` / `task.retry`（而非裸 `created`），建议直接使用 `pool.on_completed(...)` 等便捷方法，或用 `EventType` 常量（`from neotask import EventType`）订阅。
- **断点续跑**：异步执行器内用 `await neotask.save_checkpoint(state)` / `await neotask.load_checkpoint()`；线程执行器用 `_sync` 版本；进程执行器必须用`pool.save_checkpoint(task_id, state)` / `pool.load_checkpoint(task_id)`。自动重试与
  手动重试会把最近 checkpoint 注入 `task.data["__checkpoint__"]`；
  `submit` / `create_pending_task` 传入 `resume_from_checkpoint=True`（需显式`task_id`）也会恢复。历史版本按 `checkpoint_keep_versions`（默认 5）淘汰，`get_task()["checkpoint_version"]` 体现存在性，每次写入发布 `task.checkpointed`。
  v1.14 新增历史读取与回退：`pool.load_checkpoint(task_id, version=...)`、执行器内 `neotask.load_checkpoint(version=...)` / `load_checkpoint_sync(version=...)` 可读取指定版本（`version=None` 为最新）；`pool.list_checkpoints(task_id)` 按版本升序返回 `[{version, created_at}]`。`pool.rollback_checkpoint(task_id, version=None, reason=None, delay=0)` 仅接受终态任务（`failed` / `cancelled` / `success`）：截断版本号大于目标的 checkpoint 使目标成为最新版，注入目标状态，把 `{version, reason}` 写入保留键 `task.data["__checkpoint_rollback__"]`，按手动重试语义重置为 `pending` 并重新入队（`task.retry` 事件额外带 `checkpoint_version` 与 `rollback_reason`），后续保存从目标版本 +1 继续。目标不存在/无效、非终态或未启用 checkpoint 时返回 `False` 且不修改任务；`reason` 为字符串且不超过 1024 字符（非法值抛 `InvalidTaskFieldError`）。
- **人工介入**：Handler 内用 `await neotask.wait_for_signal("approval")`（线程执行器用 `wait_for_signal_sync`，进程执行器不支持）。任务落库为 `waiting`、释放 worker槽位，不占 `ttl`、不自动重试；外部用 `pool.signal(task_id, payload)` 唤醒，只有第一次 signal 生效，Handler 从最近 checkpoint 重放并直接拿到 payload。等待任务在 Memory / SQLite / Redis 上均可跨重启保留；设置 `waiting_timeout`（或传 `timeout=`）后超时转 `failed`，`failure_reason="waiting_timeout"`。可传 `waiting_reason`（≤128 字符）/ `prompt`（≤1024 字符）作为等待元数据，写入 `__signal__` 与 `task.waiting` 事件，供操作台展示；空白归一为省略，非法类型或超长抛 `ValueError`。`task.data["__signal__"]`为保留键，业务不得占用。
- **共享上下文（Blackboard）**：`context_set` / `context_get` / `context_delete`（及 `_async`）在 Memory / SQLite / Redis 后端均可用，通过 `scope`（如 `task:<id>` / `group:<g>` / `session:<s>`，`None` 为全局命名空间）隔离；支持 `ttl` 与全局上限 `blackboard_max_entries`（按最近访问 LRU 淘汰）。Memory 保留任意可深拷贝值与任务内同步调用；SQLite / Redis 要求 JSON 可序列化值；外部后端的同步 API 会自动启动任务池，但在任务执行线程内请使用 `_async` 版本。并发写同一键以最后一次写入为准。SQLite 后端随基础包提供，Redis 后端需 `neotask[memory-redis]`（另有 `neotask[memory-sqlite]` 别名）；也可能通过 `TaskPool(..., blackboard_store=...)` / `TaskScheduler(..., blackboard_store=...)` 注入自定义 `BlackboardStore`。容量建议：单实例先设 `blackboard_max_entries=1000~10000`（按平均值大小评估，单值建议控制在 10KB 内），短期数据优先用 `ttl`；Redis 后端的该上限为跨进程共享。详见 [共享上下文 Blackboard](https://task.helpenx.com/docs/v1.0/blackboard/)。
- **Session 维度（v1.14）**：`submit[_async]` / `submit_many` / `submit_batch` / `submit_chain` 及调度器入口均可传可选 `session_id`（≤128 字符）；任务 JSON 与结果视图包含 `session_id`，旧任务或未设置时为 `""`。`list_tasks(session_id=...)` 与 `TaskQuery(session_id=...)` 按会话过滤（排序与分页不变），`get_cost_summary(session_id=...)` 仅统计该会话（与 `task_ids` 同时给出取交集）。SQLite 老库启动时自动补列；不传 `session_id` 时幂等摘要与旧 API 行为保持不变。与 Blackboard 联动时建议使用 `scope=f"session:{session_id}"`。
- **智能体身份元数据（v1.14 P2）**：`submit[_async]` / `submit_many` / `submit_batch` / `submit_chain` / `create_pending_task` 及调度器入口均可传可选 `agent_id`（≤256 字符）/ `agent_version`（≤128 字符），两者可独立提供，缺省与旧任务为 `""`；非法类型或超长抛 `InvalidTaskFieldError` 且不入库。任务 JSON 与结果视图包含这两个字段，`list_tasks(agent_id=..., agent_version=...)` 与 `TaskQuery(agent_id=..., agent_version=...)` 按等值过滤（`""` 匹配未设置任务），`explain_task` 在有值时附加 `agent` 段。SQLite 老库自动补列并建索引，Redis 维护 `agent` / `agent_version` 查询索引；未设置时幂等摘要不变，设置后进入摘要。Shared Contracts 适配器会把契约 `agent` 对象写入任务字段；核心不做版本语义校验、能力匹配或调度路由。
- **MCP 工具适配（v1.14 P2，可选）**：`pip install "neotask[mcp]"` 后可用官方 MCP `ClientSession`；`McpToolExecutor(session)` 可作为 TaskPool 执行器（只要求 `async call_tool(name, arguments=None, ...)`，不绑定 SDK 版本与 tool schema），`submit_mcp_tool[_async](pool, tool_name, arguments)` 提交任务并默认 `task_type="mcp.tool"`，其余提交参数（`session_id` / `agent_id` / `max_retries` / `max_cost` / `idempotency_key` 等）原样透传。MCP progress 回调转为 `task.progress`（`total` 存在时归一化到 0..1）；`CallToolResult.isError=true` 记为业务失败 `mcp_tool_error`，默认不重试，`tool_error_retryable=True` 时进入自动重试链路；调用异常按 `max_retries` / 退避策略重试，畸形 `__mcp__` 载荷按 `NON_RETRYABLE_ERROR` 直接失败。不发现工具、不注册 MCP Server；`__mcp__` 是适配层 data 保留键。
- **向量记忆（v1.14 P2，可选）**：`neotask.contrib.vector_memory` 不进入核心任务协议，调用方提供 embedding 向量；`InMemoryVectorStore` 无额外依赖（适合单进程/测试），`PgVectorMemoryStore(dsn, dimension=N)` 需 `pip install "neotask[vector-pg]"` 与目标库 pgvector 扩展（惰性建表/建扩展）。`upsert(record_id, vector, text="", metadata=None, *, scope=None, ttl=None)` 同 key 覆盖；`search(vector, top_k=5, *, scope=None, min_score=None)` 按余弦相似度降序返回 `{id, score, text, metadata}`（同分按 id 升序）；另有 `delete` / `count` / `clear` / `close`。`scope=None` 表示默认命名空间 `""`，不同 scope 完全隔离；同一 store 维度固定，非法/空/零范数向量与非法 metadata 抛 `ValueError`；TTL 过期记录在读写/计数时惰性过滤。Pg 表名按白名单校验，`metadata` 存 JSONB，默认表 `neotask_vector_memory`。
- **SQLite 组提交（v1.14，可选，默认关闭）**：在 `StorageConfig.sqlite(...)`、`TaskPoolConfig`、`SchedulerConfig` 或 `EngineConfig` 设置 `sqlite_group_commit=True` 后，同一 SQLite 库上并发的 `run_transaction` 会合并为一次提交；`sqlite_group_commit_max_batch`（默认 16）与 `sqlite_group_commit_window_ms`（默认 1.0）控制单批规模与合并窗口。批内任一事务失败时整批回滚，再按原顺序逐条重放（成功项各自提交、失败项各自回滚），保持逐事务提交与失败隔离语义；因此事务体内应只做可重放的数据库操作。适合并发生产者或较高 worker 并发；单提交协程串行提交且窗口非 0 时，每个批次都要等待窗口，可能反而降低吞吐（可调小窗口或填 0）。交错 A/B 基准（300 任务、16 workers、8 个并发提交协程、1ms 窗口）：吞吐 215.7 → 304.2 任务/秒（+41.0%），p95 完成延迟 232.5 → 151.7 ms，平均每批合并 13.4 个事务（脚本 `scripts/benchmark_sqlite_group_commit.py`，数据 `benchmarks/sqlite_group_commit_ab.json`）。详见 [SQLite 组提交](https://task.helpenx.com/docs/v1.0/sqlite-group-commit/)。
- **优雅关闭的范围**：`shutdown(graceful=True)` 只会把已入队的任务（pending + running）排空后返回。未到期的延时任务、周期/Cron 调度在关闭期间**不会**被触发——请先`cancel_periodic` 取消周期调度，或用 `graceful=False` 立即返回。停机时会输出摘要，明确告知未触发的延时任务数与未入队的 pending 记录数；若希望停机前立即执行未到期的延时任务，可设置 `drain_delayed_on_shutdown=True`（默认 `False`，保持兼容）。
- **崩溃/重启恢复**：自动恢复只针对曾**成功入队**的任务，包括崩溃时已被预取器从队列弹出、但仍为 `PENDING` 的记录。仅通过 `create_pending_task()` 落库、从未调用`enqueue_task()` 入队的记录不属于队列，重启后**不会**自动执行——需显式入队。
  SQLite 老库的历史 `PENDING` 记录默认按可恢复处理；确需保留未入队语义时，请在升级前通过迁移脚本补列并将对应记录的 `restore_pending` 标记为 `0`。
- **升级 1.0.x 的 SQLite 库**：新列与 `task_checkpoints` 表在 `start()` 阶段自动补齐/创建（多实例并发启动安全），启动失败会直接抛出而不是留到首个任务。
  若要回填历史任务的`queue_wait_ms` / `duration_ms` 并建立父子索引，请先停机再执行
  `python scripts/migrate_task_metadata.py --db <路径> --apply`（不加 `--apply` 为预演）。
- **周期任务持久化**：`enable_persistence` **默认开启**。`storage_type="sqlite"` 或`"redis"` 时，interval / cron 周期任务会持久化并在重启后自动恢复，停机期间错过的槽位按各任务的 `missed_policy` 处理。`storage_type="memory"` 或显式
  `enable_persistence=False` 时无法跨重启；在这种情况下注册周期任务会输出一次明确的降级告警，而不是重启后静默丢失。
- **周期任务最小间隔**：周期任务由扫描循环驱动，粒度取决于 `SchedulerConfig.scan_interval`（默认 `1.0s`）。`submit_interval` 的间隔小于 `scan_interval` 时可能漏跑；如需更高精度，请调小 `scan_interval` 或启用时间轮（`enable_time_wheel=True`）。
- **操作台与指标导出**：`neotask webui --executor 模块:函数` 启动单节点操作台——状态筛选、搜索、分页与每页条数同步到 URL，列表支持批量取消/重试，详情抽屉展示事件时间线、checkpoint 预览与父子任务跳转。持久化事件另外提供只读接口
  `/api/events`、`/api/tasks/{id}/events` 与 SSE 流 `/api/events/stream`，`neotask events` 可直接从事件存储巡检。加 `--metrics` 会在 `/metrics` 暴露 Prometheus 文本（`--metrics-path` 可改路径）；嵌入式使用可传 `WebUIServer(..., enable_metrics=True)`，或把 `MetricsExporter` 挂到自己的 FastAPI 应用。


## 配置示例

```python
from neotask import TaskPool, TaskPoolConfig

config = TaskPoolConfig(
    worker_concurrency=10,      # 并发 Worker 数
    max_retries=3,              # 重试次数
    storage_type="sqlite",      # 存储类型
    idempotency_ttl=86400,      # 幂等记录保留期（v1.7）
    metadata_index_keys=["region"],  # 可索引 metadata 键白名单（v1.7）
    error_traceback_max_bytes=4096,  # 失败堆栈上限（v1.7）
)

pool = TaskPool(executor=process, config=config)
```

详细使用示例请参阅 [文档](https://task.helpenx.com/docs/v2.0/configuration/)



## 贡献指南

### 开发环境设置

```python
# 克隆仓库
git clone https://github.com/neopen/neotask.git
cd neotask

# 创建虚拟环境
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 安装开发依赖
pip install -e ".[dev]"

# 运行测试
pytest tests/

# 查看测试覆盖率
pytest --cov=src/neotask tests/

# 运行特定模块测试
pytest tests/test_task_pool.py -v
pytest tests/test_task_scheduler.py -v
```

### 项目结构

```
neotask/
├── api/           # TaskPool, TaskScheduler
├── core/          # 生命周期、调度器、Future
├── queue/         # 优先级队列、延迟队列
├── worker/        # Worker 池、监督者、预取
├── scheduler/     # 定时任务、Cron 解析
├── executor/      # 异步/线程/进程执行器
├── storage/       # 内存/SQLite/Redis
├── lock/          # 内存/Redis 分布式锁
├── event/         # 事件总线
├── monitor/       # 指标、健康检查、上报
├── distributed/   # 节点管理、协调器、分片
├── web/           # 可选：单节点操作台
├── utils/         # 专用事件循环、Redis/SQLite 代理
├── models/        # 任务与配置模型
└── common/        # 日志、异常
```



### 贡献流程

欢迎提交 Issue 和 Pull Request

1. Fork 项目
2. 创建特性分支 (`git checkout -b feature/amazing`)
3. 提交更改 (`git commit -m 'Add amazing feature'`)
4. 推送分支 (`git push origin feature/amazing`)
5. 提交 Pull Request

### 代码规范

- 遵循 [PEP 8](https://peps.python.org/pep-0008/) 代码风格
- 添加适当的 [类型注解](https://peps.python.org/pep-0484/)
- 编写单元测试覆盖新功能（覆盖率 ≥ 80%）
- 更新相关文档和示例代码
- 提交信息遵循 [Conventional Commits](https://www.conventionalcommits.org/)

### 测试要求

```sh
# 运行所有测试
pytest tests/

# 运行特定模块测试
pytest tests/test_task_pool.py -v
pytest tests/test_task_scheduler.py -v

# 运行手动测试
python examples/01_simple.py
python examples/05_cron_tasks.py
```

## 问题反馈

- **提交 Issue**：https://github.com/neopen/neotask/issues
- **功能建议**：使用 Enhancement 标签
- **Bug 报告**：使用 Bug 标签并提供复现步骤
- **安全漏洞**：请直接发送邮件至作者邮箱

------

## 许可证

Apache License 2.0 © 2026 neopen（余一叶知秋尽）

------

## 致谢

感谢所有贡献者和开源社区的支持。

------

## 联系方式

- 项目：https://github.com/neopen/neotask
- 官网：https://task.helpenx.com/
- 文档：https://task.helpenx.com/docs/v2.0/
- 邮箱：neopen.dev@gmail.com
- 博客: https://pengline.cn/
- 星阵万象: https://helpenx.com/
