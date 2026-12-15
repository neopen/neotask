# NeoTask v1.10.0 实施计划（嵌入体验、本地运维与单副本部署）

> 状态：C1 已实施（2026-12-15），其余待实施
> 版本归属：v1.10.0（minor）
> 范围来源：用户 2026-12-14 确认；1.11 归属见本文第 8 节
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)、[neotask-execution-contract.md](./neotask-execution-contract.md)、[neotask-multiprocess-deployment.md](./neotask-multiprocess-deployment.md)、[AGENTS.md](../AGENTS.md)
> 前置版本：v1.9.0 已发布（2026-12-14；tag、PyPI 与 GitHub Release 已核实）；新增能力不回流 1.9。

## 实施进度（2026-12-15）

- C1 已落地：`HeartbeatManager` 支持 `summary_provider`，心跳 hash 增补 `hostname/pid/summary/summary_updated_at`；摘要生成失败/超时不影响心跳。`TaskPool` 提供本地轻量摘要（workers/running/waiting/failed/retry/prefetched/storage/version）。
- 新增只读 `neotask cluster status`：支持 `--stale-after`、`--json`、`--strict`、`--full`；复用 `neotask:node:*` / `neotask:nodes`，全局队列只读一次、不按节点求和。
- 验证：完整 unit 套件（隔离 Redis）`1181 passed / 36 skipped`；C1 定向 integration + heartbeat `23 passed`；真实 Redis 手工验证心跳摘要写入与 CLI JSON 输出。

## 0. 一句话范围

在**不引入跨节点控制面**的前提下，补齐智能体嵌入体验、本地运维可见性与单节点部署入口；跨节点聚合 UI、分布式令牌桶和完整 DAG 仍归 2.0 或伴随包。

## 1. 目标与非目标

### 目标（P0）

1. **只读全局视图**：新增 `neotask cluster status`，通过 Redis 节点心跳与进程摘要输出文本表格 / JSON。
2. **部署入口**：Dockerfile + Compose + `experimental` 单副本 Helm Chart，覆盖单节点生产部署的常用路径。
3. **本地运维**：事件死信 UI（列表、筛选、批量重放/清理）、进度子步骤、TTL 清理收口。
4. **嵌入体验**：`neotask.current_task()`、`snapshot()`、`rate_limit_key` 别名、FastAPI / LangGraph 示例与同步等待文档。

### 非目标

- 不做跨节点聚合 UI、跨节点任务操作或控制面。
- 不做 Redis 分布式令牌桶；1.x 的 `GroupLimit` 仍是进程内语义。
- 不实现完整 DAG、扇入扇出、条件边、动态路由或整链状态机。
- 不做 HA Helm、多节点调度、全局租户配额。
- 不支持任务死信 replay；仅提供只读视图与 purge。
- 不新增 Redis 键族；不破坏 1.x 任务/事件线协议。
- 不新增 `wait_for_result_sync`；同步等待已存在，只补文档与示例。

## 2. 现状与复用边界

| 能力 | 当前状态 | 1.10 处理 |
| :--- | :--- | :--- |
| 同步等待 | `TaskPool.wait_for_result()` 已是同步线程安全版，`wait_for_result_async()` 为异步版 | 只补文档/示例，不新增 API |
| 终态清理 | 默认开启周期清理，按任务 `ttl` 保留；可手动 `cleanup_terminal_tasks()` | 补 `purge_completed(before=...)`、统一语义、SQLite compact |
| 分组限流 | `GroupLimit(rate, per_seconds, burst)` + 进程内令牌桶 | 增加 `rate_limit_key` 别名与文档，不实现分布式 |
| 死信 | 事件死信 CLI 支持 list/replay/purge；任务死信仅 list/count/status/purge；UI 只有死信数量 | 事件死信 UI + 批量操作；任务死信只读 |
| 父子关联 | `parent_task_id` 已有提交参数、`get_children/get_parent`、SQLite/Redis 父索引与操作台父子视图；但只是弱关联，不触发执行 | 1.11 复用为唯一父链接，新增 `parent_trigger`；`depends_on` 仅作 API 糖 |
| 节点心跳 | `neotask:node:*` / `neotask:nodes` 已有 node_id/status/last_heartbeat；NodeManager 额外写 hostname/pid | 心跳 hash 增加进程摘要；新增只读 CLI |
| 任务上下文 | `TaskContext` / ContextVar 已存在但未注入、未导出 | 接入执行链路并导出 `current_task()` |
| 快照 | `get_metrics()` 已包含计数、队列深度、worker 等 | 增加稳定展示子集 `snapshot()` |
| 进度 | 只有 `progress + progress_message` | 增加可选 `step / total_steps` |
| 部署 | 无 Dockerfile / Compose / Helm | 新增 `deploy/` 下的三种入口 |

## 3. 设计

### 3.1 C1：心跳摘要与 `neotask cluster status`

#### 3.1.1 数据源

复用现有节点注册表，不新增 Redis 键族：

- `SMEMBERS neotask:nodes` 获取节点 ID；
- `HGETALL neotask:node:<node_id>` 获取节点信息；
- 节点 ID 当前为 `hostname-pid`，单机多进程会显示 control + 各 worker 进程，这是预期行为；
- 不使用 `KEYS *`；节点规模小，`SMEMBERS + pipeline HGETALL` 足够。

#### 3.1.2 心跳摘要字段

`HeartbeatManager` 增加可选的 `summary_provider`，在每次心跳时生成并写入：

```text
summary              JSON string
summary_updated_at   时间戳
```

`summary` 建议结构：

```json
{
  "workers": 3,
  "worker_concurrency": 3,
  "running": 7,
  "waiting": 1,
  "failed": 1,
  "retry_queue": 0,
  "prefetched": 0,
  "storage": "redis",
  "version": "1.10.0"
}
```

约束：

- 摘要只取本地轻量计数，不查询事件存储；
- `summary_provider` 异常或超时只跳过本次摘要写入，**不得影响 `last_heartbeat` 更新**；
- `HeartbeatManager` 在缺少 `hostname/pid` 时补写，方便没有 NodeManager 的场景；
- 旧节点没有摘要字段时，CLI 显示 `-`，保持兼容；
- 共享队列深度是全局数据，**不能按节点求和**；表尾单独读取一次。

#### 3.1.3 CLI 形态

```bash
neotask cluster status --redis-url redis://127.0.0.1:6379/2
neotask cluster status --redis-url ... --stale-after 30 --strict
neotask cluster status --redis-url ... --json
```

建议参数：

| 参数 | 说明 |
| :--- | :--- |
| `--redis-url` | 必填，或读取 `NEOTASK_REDIS_URL` |
| `--stale-after` | 心跳超过多少秒视为 `stale`，默认 30 |
| `--json` | 输出机器可读 JSON |
| `--strict` | 存在 stale/stopped/missing 节点时返回非零退出码 |
| `--full` | 额外读取全局任务状态计数；默认只读队列深度 |

输出示例：

```text
NODE                 HOST     STATUS   AGE   WORKERS  RUNNING  FAILED  SUMMARY_AGE
host-a-1234          host-a   active   2s    3        7        1       2s
host-a-1235          host-a   active   3s    3        5        0       3s
host-b-5678          host-b   stale    41s   3        -        -       41s

GLOBAL  queue(p0/p1/p2/p3)=0/2/10/4  pending=12  running=12  waiting=1
```

`FAILED` 是进程内计数，可能随重试/清理变化，不是全局失败数。

#### 3.1.4 语义

- 状态：`active / draining / stopped / reclaimed / stale / missing`。
- `stale`：hash 存在但心跳超过 `--stale-after`。
- `missing`：节点 ID 在 `neotask:nodes` 集合中但 hash 缺失。
- 只读：不清理节点、不重放、不取消、不展示任务明细。
- `neotask:nodes` 中可能残留过期 ID；CLI 只展示，不负责删除。
- 只支持 Redis；SQLite/memory 单进程继续使用 `neotask worker status --state-file`。
- 这不是跨节点 UI，也不是控制面；仅用于“看全局”的只读诊断。

#### 3.1.5 验收

- 两个进程的心跳都能显示，停止进程后按阈值进入 `stale`；
- 旧节点（无 `summary`）显示 `-` 且不报错；
- `--json` 字段稳定；`--strict` 退出码正确；
- 摘要生成失败不影响心跳；
- 不产生任何 Redis 写操作（CLI 侧）。

### 3.2 C2：Docker 与 Compose

#### 3.2.1 文件布局

```text
deploy/
  docker/
    Dockerfile
    docker-compose.yml
    app/tasks.py          # 可运行的最小 executor 示例
    README.md
```

#### 3.2.2 镜像

- 多阶段构建：builder 安装 `neotask[redis,monitor]`，runtime 只保留运行产物；
- 使用非 root 用户；
- `ENTRYPOINT ["neotask"]`，默认不内置业务 executor；
- 业务方通过派生镜像或挂载代码提供 `module:func`；
- 不把 Redis URL、token 等敏感信息写入镜像。

#### 3.2.3 Compose

- Redis 服务 + 一个 `neotask worker` 服务；
- 示例命令：

```bash
neotask worker \
  --workers 3 \
  --storage redis \
  --redis-url redis://redis:6379/0 \
  --executor app.tasks:handle \
  --state-file /var/lib/neotask/state.json
```

- 使用 healthcheck 调用 `neotask worker status --state-file ...`；
- 仅用于本地/单机演示，不宣称 HA。

#### 3.2.4 验收

- `docker build` 成功；
- `docker compose up` 后任务可提交并执行；
- 容器以非 root 运行；
- healthcheck 正常；停止服务时 supervisor 能优雅退出。

### 3.3 C3：Helm `experimental` 单副本

#### 3.3.1 文件布局

```text
deploy/helm/neotask/
  Chart.yaml
  values.yaml
  values.schema.json
  README.md
  templates/
    _helpers.tpl
    deployment.yaml
    serviceaccount.yaml
    pvc.yaml
    NOTES.txt
```

- Chart 版本独立，建议从 `0.1.0` 起步，`appVersion` 跟随 NeoTask；
- Chart 明确标注 `experimental`，不承诺 HA、多节点或跨节点能力。

#### 3.3.2 硬约束

| 约束 | 做法 |
| :--- | :--- |
| 单副本 | `replicaCount` 固定为 `1`；模板中 `fail` 掉 `>1` |
| 避免升级重叠 | `strategy: Recreate`，不用 RollingUpdate |
| 不扩缩容 | 不提供 HPA/PDB；README 明确不要 scale |
| SQLite | `storage=sqlite` 时强制 `workers=1` 并启用 PVC |
| Redis | 推荐外部 Redis；通过 `existingSecret` 注入 URL |
| Executor | 用户代码必须在镜像内；Chart 只传 `--executor` |
| Web UI | 第一版不启用，避免同 Pod 双 TaskPool |

#### 3.3.3 建议 values

```yaml
image:
  repository: your-registry/neotask-app
  tag: "1.10.0"

executor: "app.tasks:handle"
workers: 3
concurrency: 10

storage: redis
redis:
  existingSecret: neotask-redis
  urlKey: url

stateFile: /var/lib/neotask/worker-state.json
persistence:
  enabled: false
  size: 5Gi

resources: {}
nodeSelector: {}
tolerations: []
affinity: {}
```

#### 3.3.4 探针与生命周期

- 容器命令：`neotask worker --workers N --storage redis ... --state-file ...`
- liveness/readiness 使用 exec probe：
  `neotask worker status --state-file /var/lib/neotask/worker-state.json`
- `terminationGracePeriodSeconds` 大于 `--shutdown-timeout`；
- 日志输出到 stdout；状态文件放 `emptyDir` 或 PVC。

#### 3.3.5 验收

- `helm lint`、`helm template` 通过；
- `replicaCount>1` 时模板直接失败；
- `storage=sqlite + workers>1` 时模板直接失败；
- `helm install --dry-run` 可渲染；
- README 明确“experimental、单副本、无 HA、不跨节点”。

### 3.4 C4：事件死信 UI

#### 3.4.1 后端接口

新增只读/受控写接口：

- `GET /api/deadletters?kind=event&limit=&offset=&consumer=&event_type=`
- `GET /api/deadletters/stats?kind=event`：按 event type / consumer / reason 聚合；
- `POST /api/deadletters/replay`：批量事件死信重放，返回逐条结果；
- `POST /api/deadletters/purge`：批量清理，必须显式确认；
- `GET /api/deadletters?kind=task`：任务死信只读列表；
- `POST /api/deadletters/purge` 支持 `kind=task`，但不提供 replay。

#### 3.4.2 UI

- 新增“死信”视图：总数、按原因分布、按 event type/consumer 筛选；
- 表格支持多选、批量 replay/purge；
- 空状态、加载状态、错误状态、筛选计数可见；
- 小视口无横向溢出；操作按钮在不可用时明确 disabled；
- 任务死信视图明确标注“只读；不支持重放”。

#### 3.4.3 安全与审计

- 写操作复用现有 UI token（如启用）与审计日志；
- purge 必须二次确认；
- 不提供跨节点操作；只作用于当前节点可见的存储；
- 任务死信 replay 不进入本版本。

#### 3.4.4 验收

- 事件死信列表/筛选/批量重放/批量 purge 可用；
- 任务死信只读，不出现 replay 按钮；
- 计数与实际存储一致；
- 浏览器无 console error，窄视口可用。

### 3.5 C5：进度子步骤

#### 3.5.1 API

```python
await report_progress(0.5, "inference", step=2, total_steps=3)
report_progress_sync(0.5, "inference", step=2, total_steps=3)
```

- `step` 从 1 开始；`total_steps >= 1`；`step <= total_steps`；
- `progress` 仍是 0–1 的唯一权威值；
- `step/total_steps` 是展示元数据，不参与调度或完成判定；
- 非法 step/total_steps 抛 `InvalidTaskFieldError`，不静默截断。

#### 3.5.2 数据与事件

- `Task` 增加可选字段：`progress_step`、`progress_total_steps`；
- SQLite 通过 `_NEW_TASK_COLUMNS` 增列；Redis JSON 直接兼容；Memory 克隆字段；
- `task.progress` 事件负载增加可选 `step`、`total_steps`；
- 旧任务/旧消费者缺字段时按 0/None 处理；
- 契约文档补充字段说明，保持 additive。

#### 3.5.3 UI

- 有阶段信息时显示 `2/3 · inference`；
- 无阶段信息时保持现有“百分比 + message”；
- 进度条仍按 `progress` 展示。

#### 3.5.4 验收

- async / sync / thread 执行器都能上报；
- 三后端读写一致；
- 旧库启动自动补列；
- 进度事件默认节流行为不变。

### 3.6 C6：TTL、`purge_completed` 与 SQLite compact

#### 3.6.1 API

```python
pool.purge_completed(before=None, statuses=(SUCCESS, FAILED, CANCELLED))
await pool.purge_completed_async(...)
```

语义：

- `before=None`：等同现有终态保留策略（任务自身 `ttl` 或全局保留期）；
- `before` 提供时：删除 `completed_at`（缺失时用 `created_at`）早于该时间的终态任务；
- 只处理终态；PENDING/RUNNING/WAITING 一律不动；
- 同步清理缓存、checkpoint、Future；
- 返回删除数量。

#### 3.6.2 `ttl` 语义收口

- 当前 docstring 写“任务超时”，实现只用于终态保留；
- 1.10 统一文档：`ttl` = 结果保留期；`terminal_retention_seconds` = 全局覆盖；
- 不新增第三套 `result_ttl` 配置，避免语义分裂。

#### 3.6.3 SQLite

- 优先增加终态过期索引；若 per-task `ttl` 无法走范围查询，增加 `terminal_expires_at` 列并在终态写入时计算；
- `delete_expired_terminal` 改为 SQL 范围删除，避免每次扫描全部终态行；
- 新增 `neotask storage compact --sqlite-path ... [--vacuum]`：
  - 先 `PRAGMA optimize`；
  - `VACUUM` 需独占锁，文档说明可能阻塞；
  - 不自动执行，不做后台 VACUUM。

#### 3.6.4 Redis / Memory

- Redis 继续使用终态过期 ZSET；
- `purge_completed(before=...)` 作为管理操作，允许按状态扫描，文档标注成本；
- Memory 直接过滤删除。

#### 3.6.5 验收

- `before` 过滤、状态过滤、缓存/checkpoint 清理正确；
- 运行中任务不受影响；
- SQLite 老库自动补列/索引；
- compact 不丢数据，锁冲突有明确错误提示。

### 3.7 C7：`neotask.current_task()`

#### 3.7.1 上下文内容

扩展 `TaskContext`：

- `task_id`
- `parent_task_id`
- `task_type`
- `group`
- `metadata`
- `retry_count`
- 现有 `trace_id / span_id / parent_span_id / created_at`

#### 3.7.2 注入方式

- 在 `_execute_with_progress` 中与 progress/failure/cost 一起 `set/reset`；
- 任务结束、异常、取消都在 `finally` 中 reset；
- 导出 `neotask.current_task()` 与 `TaskContext`。

#### 3.7.3 执行器支持矩阵

| 执行器 | 支持 |
| :--- | :--- |
| async | 直接支持 |
| thread | 使用 `copy_context().run` 传递 |
| process | ContextVar 不跨进程；文档要求显式传参，`current_task()` 返回 None |
| 自定义 executor | 由实现决定；核心提供统一 set/reset 的位置 |

#### 3.7.4 验收

- handler 内可读取 task_id/parent/metadata；
- 任务结束后上下文不泄漏；
- 嵌套提交/等待不会污染父任务上下文；
- thread 执行器可读取；process 执行器行为在文档中明确。

### 3.8 C8：`snapshot()` 与 `rate_limit_key`

#### 3.8.1 `snapshot()`

```python
pool.snapshot() -> dict
await pool.snapshot_async() -> dict
```

稳定展示 schema（`schema_version: 1`）：

- `node_id / generated_at / storage`
- `pending / running / waiting / failed`
- `queue.by_priority`
- `workers.active / workers.total / workers.utilization`
- `health.storage`

只读 `get_metrics()`，不加载任务实体；不替代监控指标。

#### 3.8.2 `rate_limit_key`

- 作为 `group` 的别名：`submit(..., rate_limit_key="user:123")` 等价于 `group="user:123"`；
- 同时传 `group` 与不同的 `rate_limit_key` 抛 `InvalidTaskFieldError`；
- 文档明确：`GroupLimit` 是**进程内**语义，不是全局配额；
- 不新增任务字段；存储仍落到 `group`。

#### 3.8.3 验收

- snapshot 字段稳定、不包含任务实体；
- alias 与 group 等价；冲突报错；
- 未知 group 的 strict/default 行为不变；
- 文档明确非分布式语义。

### 3.9 C9：示例与文档

- `examples/30_fastapi_embed.py`：FastAPI 同步线程 + async endpoint 两种等待方式；
- `examples/31_agent_chain.py`：用现有 `wait_for_result` 串 A→B，作为 1.10 的临时方案；
- `examples/32_progress_steps.py`：进度子步骤；
- `docs/agent-embedding.md`：FastAPI/LangGraph recipe、同步/异步边界、process 执行器限制；
- 更新 `examples/readme.txt`、README 中英、AGENTS、ARCHITECTURE、skills/CLAUDE、执行契约。

LangGraph 只给 recipe/snippet，不新增依赖；FastAPI 示例使用现有 `neotask[ui]` 可选依赖。

## 4. 契约与兼容

- 任务字段：新增 `progress_step / progress_total_steps`，均为可选；旧数据缺省 0/None。
- 事件：`task.progress` 负载新增可选 `step / total_steps`；旧消费者忽略未知字段。
- 心跳：节点 hash 新增 `summary / summary_updated_at / hostname / pid`，均为 additive。
- CLI：新增 `neotask cluster status`、`neotask storage compact`；不改变现有命令参数。
- 1.10 不实现依赖触发；1.11 复用现有 `parent_task_id` 并新增 `parent_trigger`，`depends_on` 仅作 API 糖，避免第二套单父字段。
- `rate_limit_key` 只是别名，不改变任务线协议。
- `ttl` 只改文档语义，默认行为不变。
- 不新增 Redis 键族；不改变 1.x 任务/事件线协议。

## 5. 测试与验收

### 单元

- heartbeat summary 成功/失败隔离；
- cluster status 格式化、stale/missing、JSON、strict；
- progress 字段校验与三后端读写；
- purge_completed 过滤、缓存/checkpoint/Future 清理；
- current_task async/thread/reset/嵌套；
- snapshot schema、rate_limit_key alias/冲突；
- SQLite 老库补列/索引、compact。

### 集成

- Redis 两进程心跳 + cluster status；
- 事件死信 UI API：列表、筛选、批量 replay/purge；
- Docker 构建与 Compose 烟测；
- Helm `lint` / `template` / `--set replicaCount=2` 失败 / SQLite+workers>1 失败；
- Web UI 真实浏览器验证（窄视口、空状态、批量操作、无 console error）。

### 兼容与性能

- 旧 SQLite 库启动补列；
- 旧 Redis 节点无 summary；
- 进度事件节流与吞吐无明显回退；
- purge 不阻塞正常任务；compact 的锁冲突有明确提示。

## 6. 提交拆分

| 提交 | 范围 | FR / AC |
| :--- | :--- | :--- |
| `feat(ops): 增加心跳摘要与只读 cluster status` | heartbeat summary、CLI、测试 | FR：只读聚合 Redis 节点与进程摘要；AC：active/draining/stale/missing 正确，JSON/strict 可用，不写 Redis |
| `feat(deploy): 增加 Docker 镜像与单机 Compose 示例` | `deploy/docker/**`、文档 | FR：单机多进程可容器化启动；AC：非 root、healthcheck、示例任务可执行 |
| `feat(deploy): 增加 experimental 单副本 Helm Chart` | `deploy/helm/neotask/**` | FR：单副本 K8s 部署；AC：replica>1 失败、Recreate、Probe、Redis/SQLite 约束生效 |
| `feat(web): 增加事件死信视图与批量重放` | web routes/static、测试 | FR：事件死信列表/筛选/批量 replay/purge；AC：任务死信只读、无 console error、审计/token |
| `feat(task): 支持进度子步骤` | progress/task/storage/event/web | FR：step/total_steps 可选上报；AC：三后端一致、旧数据兼容、UI 展示阶段 |
| `feat(storage): 增加 purge_completed 与 SQLite compact` | lifecycle/storage/CLI、测试 | FR：按 before/status 清理终态；AC：不动运行中任务、清理缓存/checkpoint、compact 不丢数据 |
| `feat(core): 增加 current_task 执行上下文` | context/worker/executors/`__init__` | FR：handler 内读取当前任务；AC：async/thread 可用、任务结束 reset、process 边界文档化 |
| `feat(api): 增加 snapshot 与 rate_limit_key 别名` | task_pool/task_scheduler/task_fields | FR：稳定展示快照与 group 别名；AC：schema 稳定、冲突报错、文档写明进程内语义 |
| `docs(agent): 增加嵌入示例与文档` | examples/docs/README/AGENTS/ARCHITECTURE/skills | FR：FastAPI/LangGraph/同步等待/进度示例；AC：示例可运行，文档入口齐全 |

建议顺序：C1 → C2 → C3 → C4 → C5 → C6 → C7 → C8 → C9。每个提交独立通过对应测试；最后跑 unit / integration / distributed / v.x / benchmark 分层门禁。

## 7. 风险与开放问题

1. **心跳摘要开销**：只取本地轻量计数；provider 失败或超时不得影响心跳。
2. **`cluster status` 的节点视图**：默认按进程显示；是否增加 `--group-by host` 留到实现评审。
3. **Helm 单副本**：必须 `Recreate`；文档不得暗示 HA 或直接扩副本。
4. **任务死信 replay**：本版本不做；UI 不要出现“重放”按钮，避免误导。
5. **进度字段契约**：事件字段是 additive，但需同步执行契约和旧消费者说明。
6. **SQLite compact**：`VACUUM` 需要独占锁；只做显式 CLI，不做后台任务。
7. **`current_task` process 执行器**：ContextVar 不跨进程；只承诺 async/thread，process 需显式传参。
8. **`rate_limit_key` 语义**：只是 group 别名；单机多进程仍是每进程桶，不是全局配额。

## 8. 后续 v1.11.0 预留

1.10 不实现以下内容，但保留扩展位置：

- 复用现有 `parent_task_id` 作为唯一父链接：它已有提交参数、`get_children/get_parent`、SQLite/Redis 父索引与操作台父子视图，但当前只是弱关联，不触发执行。
- 新增 `parent_trigger: none | success`，默认 `none` 保持现有行为；`success` 时父任务必须已存在，父任务成功才释放子任务。
- `depends_on=parent_id` 只作为 API 糖：内部写 `parent_task_id=parent_id` + `parent_trigger="success"`，不新增第二套单父字段。
- 依赖释放、失败/取消传播、启动补偿、终态清理保护都挂在 `parent_trigger="success"` 上；复用现有父索引与 UI。
- `submit_chain`：`parent_trigger="success"` 的链式糖；显式结果注入 key；每段自己的 retry；不做整链重跑。
- `retry_policy`：指数退避/上限/jitter；不做按 `task_type` 的全局注册表。
- `explain_task()`：确定性错误码/异常类型建议，不做概率式诊断。
- `update_priority`：仅 PENDING、用户 0–3、best-effort；不抢占 RUNNING；系统内部优先级不可见。
- 命名统一为 **Task Dependency**，不叫 DAG；多父扇入、条件边、动态路由、跨节点依赖仍归 2.0 / 伴随包。

## 9. 文档更新清单

- `docs/neotask-roadmap.md`：版本表与 1.10/1.11 入口；
- `docs/neotask-execution-contract.md`：进度可选字段、`ttl` 语义、后续 `parent_task_id` + `parent_trigger` 预留；
- `README.md` / `README_zh.md`：`cluster status`、Docker/Compose/Helm、同步等待说明；
- `AGENTS.md`：新增 CLI 命令与部署目录；
- `docs/ARCHITECTURE.md`：心跳摘要与 cluster status 数据流；
- `.claude` / `.agents` skills 与 `CLAUDE.md`：命令与边界同步；
- `deploy/docker/README.md`、`deploy/helm/neotask/README.md`：部署与限制；
- `examples/readme.txt`：新增示例编号。