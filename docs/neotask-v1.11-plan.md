# NeoTask v1.11.0 实施计划（单父任务依赖与执行策略）

> 状态：已发布（v1.11.0，2026-12-16；C1–C8 已交付）
> 版本归属：v1.11.0（minor）
> 前置版本：v1.10.0 已发布（2026-12-16；tag、PyPI wheel/sdist 与 GitHub Release 已核实）
> 范围来源：用户 2026-12-16 确认“先细化计划再开发”；1.11 范围沿用 roadmap 七点六之二
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)、[neotask-execution-contract.md](./neotask-execution-contract.md)、[neotask-v1.10-plan.md](./neotask-v1.10-plan.md)、[AGENTS.md](../AGENTS.md)
> 命名：统一为 **Task Dependency**，不叫 DAG；多父扇入、条件边、动态路由、跨节点依赖归 2.0 / 伴随包

## 0. 一句话范围

在 core 内提供**单父、同存储、线性**的任务依赖原语：`parent_trigger=success` 时子任务先创建不入队，父任务成功后幂等释放，父失败/取消/缺失确定传播；配套 `submit_chain`、`retry_policy`、`explain_task()` 与 PENDING 限定的 `update_priority`。

## 实施进度

- C1 已落地并提交（2026-12-16）：`parent_trigger` / `retry_backoff` / `retry_max_delay`
  字段与序列化；`depends_on` 糖；提交期父状态四分支；阻塞创建（`restore_pending=false`）；
  `PARENT_NOT_FOUND` / `PARENT_NOT_SUCCESS`；SQLite 自动补列与 INSERT 列清单收敛；
  延迟/周期/批量入口拒绝依赖；已提交 `f8cfa69`。
- C2 已落地（2026-12-16）：`DependencyManager` 成功释放（先标记可恢复、再入队）、
  启动 `reconcile()`、手动 `enqueue/retry` 不绕过依赖；阻塞 + 幂等放开，三后端
  `submit_with_idempotency(enqueue=False)` 原子落库+记录（Redis Lua 增加入队开关）；
  覆盖重复释放、取消跳过、崩溃标记后恢复、三后端端到端与 Redis 事件版脚本回归。
- C3 已落地（2026-12-16）：父失败/取消传播（`PARENT_FAILED` / `PARENT_CANCELLED`，
  含 `error_info` 且不重试）、父记录缺失 `PARENT_MISSING`；`reconcile` 处理终态/缺失
  父；终态清理前先 reconcile，仍有未收口阻塞子任务时跳过本轮清理；级联传播沿父子
  关系逐级进行；`task.cancelled` 仅在系统传播取消时附带可选 `error_info`（additive）。
  覆盖级联、幂等、成功父不被取消、清理保护与清理前传播用例。
- C4 已落地（2026-12-16）：`submit_chain`（首段可选外部父、后续段依赖前一段、
  每段独立重试）；`inject_parent_result` 通过 `data["__inject_parent_result__"]`
  开关在释放时注入 `__parent_result__`，与 `restore_pending` 同一次 CAS 写入；
  不可序列化结果以 `PARENT_RESULT_INVALID` 终结子任务。幂等键只作用于首段，
  命中时沿父索引恢复整链 task_id；并发同键为 best-effort。TaskScheduler 同步转发。
- C5 已落地（2026-12-16）：`RetryPolicy(max_retries, delay, backoff, max_delay)`
  与 `compute_retry_delay`（fixed / linear / exponential，封顶适用于所有模式，无 jitter）；
  `submit / submit_async / create_pending_task / submit_chain 段 / TaskScheduler.submit /
  Engine.submit` 接入 `retry_policy`（映射或对象）；与显式 `max_retries` / `retry_delay`
  冲突报错；`retry_backoff` / `retry_max_delay` 仅非默认值进入幂等摘要；worker 与
  reclaimer 重试统一走退避计算。延迟/周期入口暂不接入 `retry_policy`。
- C6 已落地（2026-12-16）：`explain_task[_async]` 稳定 schema v1（只读、不含
  `data/result`，不存在返回 None）；`QueueScheduler.queue_state` 与三后端
  `QueueRepository.is_delayed` 区分即时/延迟队列；依赖阻塞、有效重试参数与
  `next_delay`、最后错误码及确定性 suggestions；TaskScheduler 同步转发；Web 任务
  详情附加 `explain` 并展示依赖与诊断区块，读取失败降级为 None。契约见第 7.3 节。
- C7 已落地（2026-12-16）：`update_priority[_async]` 仅 PENDING、用户 0–3（非法值
  抛 `InvalidPriorityError`）；生命周期 CAS 更新字段后调用
  `QueueRepository.reprioritize`：Memory 重排堆、SQLite 单语句 UPDATE queue、
  Redis Lua 即时队列 ZADD / 延迟队列 HSET 优先级哈希；延迟队列（含 Memory 内部
  延迟队列）同步更新提升优先级；队列失败不回滚字段；阻塞/未入队仅更新字段；
  TaskScheduler 同步转发。契约见第 7.4 节。
- C8 已完成（2026-12-16）：新增示例 `examples/33_dependency_chain.py`、
  `examples/34_retry_policy.py` 与索引；README 中英文补充 v1.11 能力/示例/单节点边界；
  AGENTS/CLAUDE/ARCHITECTURE/agent-embedding/skills 同步依赖数据流、重试策略、解释与
  优先级说明；执行契约检查清单与路线图状态更新。

## 1. 目标与非目标

### 目标（P0）

1. **依赖触发**：复用 `parent_task_id` 为唯一父链接，新增 `parent_trigger: none | success`；`depends_on` 仅作 API 糖。
2. **确定性释放/传播**：父 `SUCCESS` 幂等释放子任务；父 `FAILED` / `CANCELLED` / 缺失写入稳定错误码；启动补偿兜底崩溃窗口。
3. **链式糖**：`submit_chain` 用同一机制串联，可选显式父结果注入；每段独立重试；不做整链重跑。
4. **执行策略**：`RetryPolicy`（fixed / linear / exponential + 上限）、`explain_task()`、PENDING 限定的 `update_priority`。

### 非目标

- 不做多父扇入、条件边、动态路由、整链重跑或 DAG 状态机（2.0 / 伴随包）。
- 不承诺跨主机一致性；同存储（单机多进程共享 Redis / 单进程 SQLite / memory）内可用。
- 不新增任务状态；阻塞子任务保持 `PENDING`，以 `parent_trigger` + 未入队表达。
- 不新增 Redis 键族；复用现有父索引 `neotask:parent:<parent_id>`。
- 不做分布式租约、跨节点认领或依赖图可视化。
- 不引入 jitter 随机退避（会破坏时序测试确定性；留待 1.12 评估）。
- 不提供任务死信 replay、不改变 1.10 的运维边界。

## 2. 现状与复用边界（代码核查，2026-12-16）

| 能力 | 当前状态 | 1.11 处理 |
| :--- | :--- | :--- |
| 父链接 | `Task.parent_task_id` 已落库（`models/task.py`）；SQLite `idx_tasks_parent`、Redis 父索引 set、Memory 字典均已存在 | 直接复用，不新增父字段 |
| 父查询 | `TaskPool/TaskScheduler.get_children[_async] / get_parent[_async]` 已提供；`list_by_parent` 三后端已覆盖 | 作为释放/传播的读取入口 |
| 父语义 | 仅弱关联，父终态不触发任何行为 | 新增 `parent_trigger`，默认 `none` 保持现有行为 |
| 未入队创建 | `create_task(restore_pending=False)` 已支持；`restore_pending_tasks` 明确跳过此类任务 | 阻塞子任务复用该语义，天然避开启动恢复误入队 |
| 终态写入 | `complete_task / fail_task / cancel_task` 均走 `save_fields_if_status` CAS，三后端一致 | 在 CAS 成功后挂依赖释放/传播钩子 |
| 启动恢复 | `restore_pending_tasks` / `restore_abandoned_running_tasks` 已在 engine 启动时执行 | 在之后追加 `reconcile()` 补偿依赖 |
| 重试 | `Task.max_retries / retry_delay` + `worker/pool.py` 线性 `delay * count` | 增加 `retry_backoff / retry_max_delay` 字段，默认 linear 不变 |
| 错误码 | `common/error_codes.py` `TaskErrorCode` 只追加不重命名 | 追加父依赖错误码 |
| 队列 | `QueueRepository` 有 push/pop/remove/size/contains，无重排 | 新增 `reprioritize` 三后端实现 |
| 延迟提升 | Redis promote 从 `delayed_priority` hash 读优先级；SQLite `queue.priority`；Memory 堆 | `update_priority` 同步任务字段与队列优先级 |
| 解释/诊断 | `neotask diagnose` 导出信息包，无单任务解释 | 新增 `explain_task()`，Web 任务详情展示依赖/重试说明 |

## 3. 设计

### 3.1 C1：字段、提交契约与错误码

#### 3.1.1 任务字段（additive）

| 字段 | 类型 | 默认 | 说明 |
| :--- | :--- | :--- | :--- |
| `parent_trigger` | `str` | `"none"` | `none` = 既有弱关联；`success` = 父成功才释放 |
| `retry_backoff` | `str` | `""` | 空串等价 `linear`；可选 `fixed / exponential` |
| `retry_max_delay` | `float \| null` | `null` | 指数退避上限（秒）；`null` 不封顶 |

- SQLite 通过 `_NEW_TASK_COLUMNS` 自动补列；Redis JSON / Memory 直接兼容。
- `parent_trigger` 只接受 `none / success`，其他值抛 `InvalidTaskFieldError`。
- `parent_trigger="success"` 时 `parent_task_id` 必填，否则 `InvalidTaskFieldError`。

#### 3.1.2 `depends_on` API 糖

```python
pool.submit(data, depends_on="TSK...")
# 等价于
pool.submit(data, parent_task_id="TSK...", parent_trigger="success")
```

- 同时传 `depends_on` 与不同的 `parent_task_id` / `parent_trigger` → `InvalidTaskFieldError`。
- 不新增第二套单父字段；存储仍落 `parent_task_id`。
- 支持入口：`submit / submit_async / create_pending_task`；批量入口（`submit_many / submit_batch`）暂不接收逐条依赖，链式批量走 C4 的 `submit_chain`。
- 延迟与周期入口（`submit_delayed / submit_interval / submit_cron`）传 `depends_on` 或 `parent_trigger="success"` 时抛 `InvalidTaskFieldError`：延迟队列到点提升时不检查依赖，会让“等父成功”失效；周期任务每次触发即独立任务，不建立跨周期依赖（边界见 3.9）。
- 父任务未终态时，阻塞创建暂不接受 `idempotency_key`（C1 抛 `InvalidTaskFieldError`）；C2 补上「阻塞创建 + 幂等记录」的存储原子原语后放开。

#### 3.1.3 提交期父校验

按父任务当前状态确定行为：

| 父状态 | 行为 |
| :--- | :--- |
| 不存在 | 抛 `ParentTaskNotFoundError`（`PARENT_NOT_FOUND`） |
| 非终态（PENDING / RUNNING / WAITING / SCHEDULED） | 阻塞创建：`restore_pending=False`，不入队，emit `task.created` |
| `SUCCESS` | 直接正常入队（依赖已满足），保留 `parent_trigger` 供审计 |
| `FAILED` / `CANCELLED` | 抛 `ParentTaskNotSuccessError`（`PARENT_NOT_SUCCESS`） |

- 校验与写入之间存在竞态；父完成/失败后的释放与传播路径必须幂等，竞态由 C2/C3 的 CAS 兜底。
- 幂等提交摘要 `build_submit_payload` 增加 `parent_trigger / retry_backoff / retry_max_delay`，避免不同依赖语义被同一幂等键吞掉。

#### 3.1.4 错误码

`TaskErrorCode` 追加（只追加）：

- API 级：`PARENT_NOT_FOUND`、`PARENT_NOT_SUCCESS`
- 任务级（`error_info.code`）：`PARENT_FAILED`、`PARENT_CANCELLED`、`PARENT_MISSING`、`PARENT_RESULT_INVALID`

异常类：`ParentTaskNotFoundError`、`ParentTaskNotSuccessError`，均继承 `TaskSchedulerError`。

### 3.2 C2：阻塞创建与成功释放

#### 3.2.1 阻塞创建

- 提交走 `create_task(..., restore_pending=False)`，不 push。
- 任务状态保持 `PENDING`；不新增 `BLOCKED` 状态，避免三后端状态集合、统计、过期索引与 Web 过滤全面扩散。
- `restore_pending=False` 使 `restore_pending_tasks` 跳过该任务；依赖状态由 `parent_trigger=success` + 父当前状态解释。
- `cancel_task` 允许取消阻塞子任务；取消后释放路径 CAS 失败即跳过。

#### 3.2.2 成功释放

在 `complete_task` 的终态 CAS 成功、事件发出前后调用 `DependencyManager.on_parent_terminal(parent_id, status, result)`：

1. `list_by_parent(parent_id)` 读取子任务（父索引为空时一次查询即返回）。
2. 过滤 `parent_trigger="success"` 且 `status=PENDING` 且 `restore_pending=False` 的子任务。
3. 对每个子任务执行 CAS：`save_fields_if_status` 将 `restore_pending` 置 `True`（若注入父结果，同一字段集合写入 `data`），从 `PENDING` 期望状态出发。
4. CAS 成功后 `push(task_id, priority)`；push 失败只告警，任务已标记可恢复，由启动补偿补入队。
5. CAS 失败（已被取消/其它实例释放）→ 跳过，幂等。

顺序固定为「先标记可恢复，再入队」：崩溃在标记后、入队前时，`restore_pending_tasks` 会补入队；反向顺序会丢任务。

#### 3.2.3 原子快路径

- SQLite：子行更新与 `queue` 插入在同一事务内完成，消除窗口。
- Redis：Lua 同时 HSET 子任务 hash 与 ZADD 队列；同 member 覆盖，天然幂等。
- Memory：进程内锁 + 墓碑机制，语义与上面一致；`list_by_parent` 改为维护
  `parent_task_id -> 子任务 ID` 索引，避免完成路径全表扫描。
- 三后端均保留「CAS + push + 启动补偿」兜底路径，保证至少一次且幂等。
- 性能：依赖未使用时，每次完成多一次父索引查询；Memory 交错 6 轮中位数约 +9%
  （24.4s → 26.6s / 2 万任务），处于单轮波动范围内，判定无显著回退。

#### 3.2.4 父结果注入（链专用）

- 默认不注入，避免大对象与隐私扩散。
- `submit_chain(..., inject_parent_result=True)` 时，释放前把父 `result` 写入子 `data["__parent_result__"]`（保留键，与 `__signal__` / `__checkpoint__` 同级）。
- 结果必须可 JSON 序列化；不可序列化时子任务以 `PARENT_RESULT_INVALID` 失败，不重试。
- 注入发生在释放 CAS 内，与 `restore_pending` 同一次写入。

### 3.3 C3：失败/取消传播、启动补偿与清理保护

#### 3.3.1 传播

`fail_task` / `cancel_task` CAS 成功后调用同一 `on_parent_terminal`：

| 父终态 | 子任务结果 |
| :--- | :--- |
| `FAILED` | 子任务 `FAILED`，`error_info.code=PARENT_FAILED`，`retryable=False` |
| `CANCELLED` | 子任务 `CANCELLED`，`error_info.code=PARENT_CANCELLED` |
| 记录缺失（被清理） | 子任务 `FAILED`，`error_info.code=PARENT_MISSING` |

- 传播只处理 `PENDING` 且 `parent_trigger="success"` 的子任务；已在执行或已终态的子任务不动。
- 不递归整链：链式传播由每段父任务自己的终态事件自然触发；某段失败后，其直接子任务失败，孙任务继续沿链传播，但均为单级处理。
- 父 `WAITING`（等待信号）不算终态，子任务继续阻塞。

#### 3.3.2 启动补偿 `reconcile()`

在 engine 启动恢复序列末尾执行一次（不常驻轮询）：

1. 扫描 `PENDING` 且 `parent_trigger="success"` 的任务。
2. 读取父当前状态：
   - 父 `SUCCESS` → 走释放（幂等）。
   - 父 `FAILED / CANCELLED` → 走传播。
   - 父缺失 → `PARENT_MISSING`。
   - 父非终态 → 保持阻塞。
3. 批量上限与单轮耗时日志；失败不阻塞启动。

扫描成本：SQLite 可用 `parent_trigger` 索引；Redis 在 `PENDING` 状态集合上过滤；Memory 直接遍历。只在启动时执行，不进入热路径。

#### 3.3.3 终态清理保护

- `purge_completed` / 周期 TTL 清理删除父任务前，先执行一次幂等 `reconcile()`；
  仍存在「父已终态/缺失但子仍阻塞」的残留时跳过本轮清理并告警。
- 父 `SUCCESS` 且子已释放 → 允许删除；父结果不再需要（结果注入已在释放时完成）。
- 父 `FAILED/CANCELLED` 且传播完成 → 允许删除。
- 避免「父被清理 → 补偿把子任务误判 `PARENT_MISSING`」。

### 3.4 C4：`submit_chain`

```python
pool.submit_chain([
    {"data": {"step": "fetch"}},
    {"data": {"step": "transform"}, "retry_policy": {"max_retries": 5, "backoff": "exponential", "max_delay": 30}},
    {"data": {"step": "load"}},
], parent_task_id=None, inject_parent_result=True, idempotency_key=None)
```

- 每段元素与 `submit` 参数同名（`data / priority / ttl / max_retries / retry_delay / retry_policy / tags / metadata`）。
- 首段无 `parent_task_id` 时立即入队；给定父时按 `parent_trigger=success` 依赖创建。
- 后续段全部 `parent_task_id=上一段`、`parent_trigger=success`、阻塞创建。
- 返回按顺序的 `List[str]`。
- 每段独立重试；某段失败只影响其后继段（`PARENT_FAILED`），不整链重跑。
- 幂等：`idempotency_key` 只用于首段提交；命中已记录的首段后直接返回整链 task_id 列表，后续段不重复创建。未提供时不做链级幂等，只保留各段的普通语义。

### 3.5 C5：`RetryPolicy`

```python
RetryPolicy(max_retries=5, delay=2.0, backoff="exponential", max_delay=30.0)
```

- 提交参数 `retry_policy` 与 `max_retries` / `retry_delay` 同时给出且不一致 → `InvalidTaskFieldError`。
- `backoff`：`fixed` = `delay`；`linear` = `delay * attempt`（现有行为）；`exponential` = `delay * 2^(attempt-1)`，封顶 `max_delay`。
- `attempt` 从 1 开始（与现有 `retry_count` 语义对齐）。
- 任务字段只新增 `retry_backoff / retry_max_delay`；`max_retries / retry_delay` 复用现有字段。
- 默认 `backoff=""`（等价 linear），1.10 及以前行为不变。
- 不引入 jitter；文档写明这是有意的确定性取舍。
- `retry_policy` 接入即时 `submit / submit_async`、`create_pending_task`、
  `submit_chain` 段与 `TaskScheduler.submit` / `TaskEngine.submit`；延迟、周期入口
  v1.11 暂不提供 `retry_policy` 参数。

### 3.6 C6：`explain_task()`

```python
pool.explain_task(task_id) -> dict
await pool.explain_task_async(task_id) -> dict
```

稳定 schema（`schema_version: 1`，只读、不加载 `data/result`）：

```json
{
  "schema_version": 1,
  "task_id": "TSK...",
  "status": "pending",
  "priority": 2,
  "node_id": "",
  "queue": {"queued": false, "delayed": false},
  "dependency": {
    "parent_task_id": "TSK...",
    "parent_trigger": "success",
    "parent_status": "running",
    "blocked": true
  },
  "retry": {
    "retry_count": 0,
    "max_retries": 3,
    "retry_delay": 1.0,
    "backoff": "linear",
    "max_delay": null,
    "next_delay": 1.0
  },
  "last_error": {"code": null, "retryable": false},
  "suggestions": ["parent is still running; child will be released after parent SUCCESS"]
}
```

- `suggestions` 为确定性规则（依赖阻塞、父失败、等待信号、已入队、重试耗尽等），不做概率诊断。
- 任务不存在返回 `None`。
- Web 任务详情展示依赖区块与阻塞原因；CLI 扩展列为 P1（`neotask diagnose --task-id`）。

### 3.7 C7：`update_priority`

```python
pool.update_priority(task_id, priority) -> bool
await pool.update_priority_async(task_id, priority) -> bool
```

- 仅 `PENDING`；用户优先级 `0–3`；系统内部优先级不可见、不可设置。
- 任务字段更新走 `save_fields_if_status` CAS（期望 `PENDING`）。
- 队列重排新增 `QueueRepository.reprioritize(task_id, priority) -> bool`：
  - Redis：即时队列 `ZADD` 覆盖同 member 分数（原子）；延迟队列 `HSET delayed_priority`；不在队列则返回 False。
  - SQLite：单语句 `UPDATE queue SET priority=? WHERE task_id=?`。
  - Memory：墓碑 + 按新优先级重新 push。
- 顺序：先 CAS 更新任务字段，再 reprioritize；reprioritize 失败不回滚任务字段（best-effort，文档写明）。
- 不抢占 `RUNNING`；不把重试任务升级为系统优先级。
- 与延迟任务兼容：延迟中任务只更新优先级记录，提升时按新值入队。

### 3.8 单节点/多进程边界

- 依赖释放与传播都通过共享存储完成，单机多进程（Redis）下自然生效。
- 不保证跨主机一致；父任务与子任务必须能看到同一存储。
- SQLite 仍是单写入者；Memory 仅进程内。

### 3.9 周期任务边界

- `submit_interval / submit_cron` 的每次触发都是独立任务；延迟与周期入口（含 `submit_delayed`）都不接受 `depends_on` / `parent_trigger="success"`，传了直接报错。
- 周期任务实例（由调度器创建的 `PRD_...` 任务）在存储中带父链接时仍按普通任务处理；但核心不在周期入口建立依赖，避免“每一轮都等同一个父”的歧义。
- 需要在周期任务之后再串一次性任务时，用 `submit_chain` 从最近一次周期实例出发，或由业务 handler 自行提交。
- 文档明确：周期调度与任务依赖是两个独立原语，1.11 不组合。

## 4. 契约与兼容

- 任务字段：新增 `parent_trigger / retry_backoff / retry_max_delay`，全部 additive；旧数据缺省 `none / "" / null`。
- 幂等摘要：`build_submit_payload` 加入上述字段；摘要版本仍为 `v1`（新字段在旧版本不存在，旧幂等记录不回填）。
- 事件：不新增事件类型；依赖阻塞以 `task.created` 可见，释放表现为后续 `task.started`；`explain_task` 提供确定性解释。是否新增 `task.dependency_released` 留待实现评审（P1，additive）。
- CLI/Web：Web 任务详情增加依赖/重试说明；`cluster status`、死信视图不变。
- 错误码：只追加，不重命名。
- 不新增 Redis 键族；`delayed_priority` hash 已存在，仅补充写路径。
- 1.x 用户不需要升级 2.0 / NeoFlow 即可获得依赖原语。

## 5. 测试与验收

### 单元（三后端矩阵）

- `parent_trigger` 校验、`depends_on` 糖、冲突报错、幂等摘要变化。
- 提交期父不存在/非终态/成功/失败四分支。
- 阻塞创建不入队、不被 `restore_pending_tasks` 恢复、可取消。
- 释放幂等（重复调用、多实例并发）、结果注入、注入失败 `PARENT_RESULT_INVALID`。
- 传播：`PARENT_FAILED / PARENT_CANCELLED / PARENT_MISSING`，已执行子任务不受影响。
- `submit_chain` 顺序、每段独立重试、失败只影响后继。
- `RetryPolicy` 三种退避与封顶计算；默认 linear 与 1.10 一致。
- `explain_task` schema、阻塞原因、retry 下次延迟、任务不存在。
- `update_priority`：PENDING 限定、值域、三后端重排、延迟任务、非 PENDING 返回 False。
- SQLite 老库补列；Redis/Memory 旧数据缺省值。

### 集成与并发

- 父完成与取消竞态：CAS 一方生效，子任务不重复入队。
- 崩溃点注入：标记可恢复后未 push → 重启补入队；父终态未释放 → `reconcile` 补处理。
- 终态清理保护：存在阻塞子任务时父不被删除。
- Redis 单机多进程重复回调（两个实例同时释放）幂等。
- 启动补偿在空库/大量阻塞子任务下的耗时与日志。

### 兼容与性能

- 未使用依赖时（`parent_trigger=none`）完成路径只多一次父索引查询；与 1.10 HEAD 交错多轮 A/B，确认无显著回退。
- 旧 SQLite 库启动自动补列；旧 Redis 任务缺省字段可读。
- 进度、事件、死信、cluster status 行为不回退。

### 实装验收

- wheel 安装到 `E:\neotask-demo` 1.11 独立 venv；新增 `integration_111.py` 覆盖依赖/链/重试/优先级/解释。
- 既有 demo 套件与多进程套件回归。

## 6. 提交拆分

| 提交 | 范围 | FR / AC |
| :--- | :--- | :--- |
| `feat(task): 增加依赖触发字段与提交契约` | task/task_fields/dispatcher/api/error_codes/sqlite 补列 | FR：`parent_trigger`、`depends_on` 糖、父状态校验；AC：字段默认 none、非法值报错、幂等摘要含新字段、旧库可升级 |
| `feat(core): 实现成功释放与阻塞创建` | lifecycle/dispatcher/dependency/storage 三后端 | FR：父成功幂等释放；AC：先标记后可恢复再入队、SQLite 事务/Redis Lua、重复释放幂等、崩溃后恢复补入队 |
| `feat(core): 实现失败传播与启动补偿` | lifecycle/dependency/engine/purge | FR：PARENT_FAILED/CANCELLED/MISSING、reconcile、清理保护；AC：竞态一方生效、父不被误删、补偿不误判 |
| `feat(api): 增加 submit_chain 与父结果注入` | task_pool/task_scheduler/dispatcher | FR：链式糖、显式注入；AC：顺序正确、每段独立重试、失败只影响后继、注入失败有错误码 |
| `feat(task): 增加 RetryPolicy 执行策略` | models/task/worker/task_fields | FR：fixed/linear/exponential + 上限；AC：默认行为不变、封顶正确、非法组合报错 |
| `feat(api): 增加 explain_task 与 Web 依赖说明` | task_pool/task_scheduler/web | FR：稳定解释 schema；AC：阻塞/重试/错误原因准确、不泄露 data/result、任务不存在返回 None |
| `feat(queue): 支持 PENDING 任务重排优先级` | queue_scheduler/storage 三后端/lifecycle/api | FR：仅 PENDING、用户 0–3、best-effort；AC：三后端重排一致、延迟任务、非 PENDING 拒绝 |
| `docs(deps): 补充依赖示例、契约与文档入口` | examples/docs/README/AGENTS/ARCHITECTURE/skills | FR：示例与契约；AC：示例可运行、文档入口齐全、单节点边界写清 |

建议顺序：C1 → C2 → C3 → C4 → C5 → C6 → C7 → C8。C2/C3 是核心，先保证三后端与崩溃点测试；C7 可独立并行但最后合入。

## 7. 风险与开放问题

1. **阻塞任务的可见性**：不新增状态意味着 PENDING 计数包含阻塞子任务；`explain_task` 与 Web 详情必须明确标注 `blocked`，避免运维误判。
2. **SQLite 单写入者**：释放事务与常规写入竞争；保持短事务，避免长扫描进入写锁。
3. **Redis 原子脚本复杂度**：释放脚本需同时更新子 hash 与队列 zset；只允许确定性操作，失败回退到 CAS + push + 补偿。
4. **父索引规模**：单父子任务数量过大时释放是顺序处理；文档建议单父子任务控制在合理量级（如 ≤1000），不做分页释放（P1：分批）。
5. **`submit_chain` 与幂等**：整链幂等语义需要明确「记录首段」还是「记录每段」；本计划取首段，后续段省略。
6. **周期任务依赖**：明确周期实例不可作为父；如需“完成后触发下一周期”属于 2.0 调度语义。
7. **`update_priority` 的竞态**：任务被 pop 与重排并发时以存储为准；best-effort 且不回滚字段，文档写明。
8. **jitter**：有意不做；若后续启用，需同步时序测试口径（固定随机源或关闭开关）。
9. **事件可观测性**：若实现评审决定新增 `task.dependency_released`，必须 additive 并更新执行契约与旧消费者说明。

## 8. 文档更新清单

- `docs/neotask-roadmap.md`：版本表状态、1.11 入口与实施计划链接。
- `docs/neotask-execution-contract.md`：`parent_trigger / retry_backoff / retry_max_delay` 字段、错误码、幂等摘要字段。
- `README.md` / `README_zh.md`：1.11 能力条目（依赖、链、重试策略、解释、优先级调整）与单节点边界。
- `AGENTS.md`：Task Dependency 架构说明、提交拆分、边界。
- `docs/ARCHITECTURE.md`：依赖释放/传播数据流与启动补偿。
- `.claude` / `.agents` skills 与 `CLAUDE.md`：能力与边界同步。
- `examples/`：新增 `33_dependency_chain.py`（依赖 + 链 + 结果注入）与 `34_retry_policy.py`；更新示例索引。
- `docs/agent-embedding.md`：补充 Agent 链式编排的依赖原语用法。

## 9. 退出条件

1. C1–C8 全部落地，三后端单元与集成用例通过。
2. 崩溃点与竞态用例通过：重复释放幂等、父终态未释放可补偿、清理保护生效。
3. 旧 SQLite 库升级、旧 Redis 任务读取正常；默认 `parent_trigger=none` 行为与 1.10 完全一致。
4. 全量测试与分层套件（unit / integration / distributed / benchmark）通过；依赖未使用时吞吐无显著回退。
5. `explain_task` schema 稳定，Web 依赖说明可读，示例可运行。
6. wheel 实装验收（`E:\neotask-demo` 独立 venv）与既有 demo/多进程回归通过。
7. 文档入口齐全（roadmap / 契约 / README 中英 / AGENTS / ARCHITECTURE / skills / 示例索引）。