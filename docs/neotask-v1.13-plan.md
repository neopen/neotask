# NeoTask v1.13.0 实施计划（流式回收、预算护栏、重试分类与智能体实践）

> 状态：已发布（v1.13.0，2026-12-20；C1–C4 全部交付）
> 版本归属：v1.13.0（minor）
> 前置版本：v1.12.0（已发布；dev 基线 `e4ce4f4` 及其后合并）
> 范围来源：用户 2026-12-19 要求评估“完善 1.12 或新增 1.13，为智能体、NeoFlow 等应用提供轻量、便捷且全面的 AI 场景基础服务”，并确认“根据建议执行”
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)、[neotask-execution-contract.md](./neotask-execution-contract.md)、[agent-embedding.md](./agent-embedding.md)、[neotask-v1.13-test-report-2026-12-20.md](./neotask-v1.13-test-report-2026-12-20.md)、[neotask-v1.12-plan.md](./neotask-v1.12-plan.md)、[neotask-v2.0-plan.md](./neotask-v2.0-plan.md)、[AGENTS.md](../AGENTS.md)
> 边界：维持单节点/SDK 嵌入定位；不新增控制面、跨节点分布式原语或多父依赖；不做模型网关、产物存储或 LLM SDK

## 0. 一句话范围

在 v1.12 冻结/发布之后，补三项面向智能体执行闭环的轻量原语：流式结果回收
（`as_completed` / `iter_results`，并与 `wait_all` / `wait_any` 共享本地通知快路径）、
可选成本/Token 预算护栏（触发稳定错误码 `BUDGET_EXCEEDED`）、重试分类
（`NonRetryableError` 与可重试业务失败）；其余以 `agent-embedding.md` 与 3 个编号示例收口
智能体实践。跨进程共享速率限制、SQLite 写批处理（C4b）与多父 DAG 明确延后。

## 实施进度

- C1 已完成（2026-12-19）：`TaskRepository.get_many` 三后端与默认回退、`TaskLifecycleManager.get_many` 接入等待回查；`iter_results_async` / `as_completed`、`WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`）；D1/D2/D6 按推荐落地；测试 `test_storage_get_many.py`、`test_wait_stream.py`；契约 7.6 与文档入口已同步
- C2 已完成（2026-12-19）：任务级 `max_cost` / `max_tokens` 字段与校验、Memory/SQLite/Redis 持久化与 SQLite 老库自动补列；`TaskLifecycleManager.apply_cost` 单点强制执行（严格大于，越界 `FAILED` / `BUDGET_EXCEEDED` / `failure_reason="budget_exceeded"` / `retryable=False`，不重试、不进死信，保留成本，终态仅追加）；Worker 成功/失败/重试/取消统一经 `_persist_cost` 落库，进程执行器 `pool.report_cost` 同样生效；D3 `remaining_budget()` 只读快照、D4 `explain_task` 可选 `budget` 段（`schema_version` 保持 1）；契约 7.7、错误码表与文档入口已同步；测试 `tests/unit/test_budget_guard.py`（45 passed / 1 Redis skipped）
- C3 已完成（2026-12-19）：新增 `NonRetryableError`（`NON_RETRYABLE_ERROR`，`retryable=False`）Worker 直接终结分支；`report_failure(reason, detail="", *, retryable=False)` 与 `BusinessFailure.retryable`，`retryable=True` 走既有 `_handle_task_failure` 重试/死信链路并保留 `BUSINESS_FAILURE` 错误码与 `failure_reason`；按 D5 仅执行体内支持重试（`TaskPool.report_failure[_async]` 不开放 `retryable` 参数）；`explain_task` 对 `NON_RETRYABLE_ERROR` 给出确定性建议，HelpenX 契约映射为 `PERMANENT / retryable=False`；测试 `tests/unit/test_retry_classification.py`（14 passed，含关联回归 129 passed / 2 skipped）；契约、错误码表与文档入口已同步
- C4 已完成（2026-12-20）：`docs/agent-embedding.md` 第 15 节补齐六类智能体实践（流式消费、预算护栏、重试分类、产物引用、取消边界、追踪透传）；新增 `examples/37_streaming_results.py`、`examples/38_budget_guard.py`（SQLite）、`examples/39_retry_classification.py` 并更新 `examples/readme.txt` 索引；示例内置断言并通过 `tests/unit/test_agent_practice_examples.py`（3 passed）自动实跑；文档入口全部收口至 C1–C4 已实施并随 v1.13.0 发布
- 发布（2026-12-20）：v1.13.0 已发布（tag `v1.13.0` / commit `fa99c0f`，PR #105 / #106；PyPI wheel+sdist 与 GitHub Release 已核实）；全维度验收、性能 A/B 与 wheel 实装结果见 [neotask-v1.13-test-report-2026-12-20.md](./neotask-v1.13-test-report-2026-12-20.md)

## 1. 目标与非目标

### 目标（P0）

1. **流式结果回收**：新增异步流式 `iter_results_async` 与同步迭代 `as_completed`（TaskEngine 仅异步），
   任务完成即产出结果视图，复用 `core/wait.py` 的 `_ReadyNotifier` +
   `FutureManager` 完成通知，本地路径不整批回查存储；Redis 跨进程保留 0.05s 回查兜底。
2. **仓储批量读取（内部可选原语）**：`TaskRepository.get_many(ids)` 默认逐条回退，
   memory / SQLite（`IN (...)` 分块）/ Redis（`MGET` 流水线）提供批量实现，供等待类 API
   与 Redis 跨进程回查复用，降低 O(N)/tick 往返次数（不改变 call 次数语义）。
3. **预算护栏（opt-in）**：任务级可选 `max_cost` / `max_tokens`；累计成本越过上限时以
   `BUDGET_EXCEEDED`（非重试）终结任务，不自动重试、不进死信；终态任务追加成本不改写终态。
4. **重试分类**：新增 `NonRetryableError` 与 `report_failure(..., retryable=True)`，
   让宿主按错误类别决定是否进入既有重试链路，不再只有“全部重试”与“业务失败全不重试”两档
   （按 D5，重试业务失败仅支持执行体内登记，`pool.report_failure[_async]` 不开放 `retryable` 参数）。
5. **智能体实践收口**：`agent-embedding.md` 补充流式消费、预算、重试分类、产物引用、
   取消边界、追踪透传六类实践；新增 `examples/37_streaming_results.py`、
   `examples/38_budget_guard.py`、`examples/39_retry_classification.py` 并更新示例索引。
6. **契约与文档同步**：执行契约 7.6（流式等待）、错误码表、结果视图/任务字段说明、
   README 中英、路线图、ARCHITECTURE、AGENTS/CLAUDE、skills。

### 非目标

- 不做跨进程/多实例共享速率限制或分布式令牌桶（与单节点边界冲突，归 2.0 / 伴随包评估）。
- 不做强制中断执行中的处理器或 LLM HTTP 流；预算护栏是协作式（在成本上报或任务收尾时生效）。
- 不做多父依赖 / DAG / 条件边（维持 2.0 / NeoFlow 边界）；不恢复多父 fan-in 配方变更。
- 不做 Redis pub/sub 或跨进程事件推送流式等待；不减少 Redis 0.05s 跨进程回查语义。
- 不做产物/大结果存储、引用解析、模型代理、LLM SDK、MCP Server。
- 不做 SQLite 写批处理 C4b（另立计划评审）、不引入 jitter、不做熔断器。
- 不改变 `wait_all` / `wait_any` 现有返回结构、超时契约与错误码。
- 不默认开启预算限制；不改变成本上报对终态任务追加的既有行为。

## 2. 现状与复用边界（代码核查，2026-12-19）

| 能力 | 当前状态 | 1.13 处理 |
| :--- | :--- | :--- |
| 多任务等待 | `core/wait.py:128` `wait_all_tasks`、`:257` `wait_any_task` 共享 `_ReadyNotifier`；本地通知快路径，Redis 传 `cross_process_poll_interval=0.05` 对全部 pending 回查 | 抽出流式 `iter_results_async` 复用同一 notifier / `completion_future` / `_refresh` 思路；新增 `iter_results` / `as_completed` API |
| 仓储读取 | `TaskRepository.get(task_id)` 单条（`storage/base.py:379`）；无批量读取原语 | 新增可选 `get_many(ids)`，默认 `gather(get)`；SQLite 分块 `IN`，Redis `MGET`；等待回查优先使用 |
| 成本追踪 | `TaskPool.report_cost`（`api/task_pool.py:2322`）→ `lifecycle.apply_cost`（`core/lifecycle.py:1542`）累加 `estimated_cost` / `cost_tracking` 并持久化，终态任务接受追加；`CostRecorder` 执行体内上报；`get_cost_summary` 聚合 | 在 `apply_cost` 落库后评估任务级上限；越界走非重试失败；新增字段持久化与查询/explain 展示 |
| 失败与重试 | `BusinessFailure` + `report_failure`（`core/failure.py:84`）：业务失败跳过重试、不进死信（`worker/pool.py:1073` `_handle_task_failure`、`:862` `_fail_business`）；普通异常一律 `HANDLER_ERROR, retryable=True` 直到 `max_retries` | 新增 `NonRetryableError` 捕获分支；`report_failure` 增加 `retryable` 参数，True 时走既有重试链路并保留 `BUSINESS_FAILURE` 错误码 |
| 错误码 | `common/error_codes.py` `TaskErrorCode` 只追加；`BUSINESS_FAILURE` / `TASK_TIMEOUT` 等；等待类 `WAIT_ALL_TIMEOUT` / `WAIT_ANY_TIMEOUT` | 追加 `NON_RETRYABLE_ERROR`、`BUDGET_EXCEEDED`；流式超时沿用 `WAIT_ALL_TIMEOUT` 或新码见 D1 |
| SQLite schema | `storage/sqlite.py:63` 列清单 + `_:95` 迁移列，老库逐列 `ALTER TABLE ADD COLUMN` | 新任务字段追加到列清单与迁移列；无需数据迁移脚本 |
| 结果视图 | `build_result_view`（`core/wait.py:38`）契约第 7 节字段，不含 `data` / 成本上限等内部字段 | 视图结构不变；预算配置与越界详情进 `explain_task`（schema v1 追加可选字段见 D4） |
| 智能体文档 | `agent-embedding.md` 已覆盖 v1.12 等待/预设/路由/fan-in 配方；`examples/35`、`36` 已存在 | 追加实践章节与 37–39 示例；示例索引同步 |

## 3. 设计

### 3.1 C1：流式结果回收与批量读取

#### 3.1.1 公共 API

```python
# TaskPool 同步 + 异步；TaskScheduler 转发；TaskEngine 仅异步（无同步 API）
async def iter_results_async(
    task_ids: Sequence[str],
    timeout: Optional[float] = None,
) -> AsyncIterator[Dict[str, Any]]: ...

def as_completed(
    task_ids: Sequence[str],
    timeout: Optional[float] = None,
) -> Iterator[Dict[str, Any]]: ...
```

语义（契约 7.6，已实施；D1/D2 按推荐落地）：

- 输入去重保序；不存在的任务 ID 忽略（不产出、不报错）；空输入或全部不存在直接结束。
- 调用时已终态的任务按输入顺序先产出，之后按完成顺序产出其余任务的结果视图；
  每个唯一 `task_id` 恰好产出一次。
- 失败/取消同样视为终态并产出，不抛异常（与 `wait_all` 一致）。
- `timeout` 为整次迭代共享截止时间；到期仍有未终态任务时抛超时异常，
  已产出的视图不回滚、不取消任务；异常携带已完成数量/未结束 ID 见 D1。
- 消费者提前 `break` / 关闭异步生成器时清理所有 done listener，不泄漏 future 引用；
  异步侧建议配合 `try/finally: await stream.aclose()`（或直接关闭生成器），同步侧在
  `finally` 调用 `stream.close()`（也支持 `with` 上下文）。

同步 `as_completed` 通过 `_run_coroutine` 驱动？同步迭代跨线程收集需避免事件循环内阻塞：
实现为后台在 pool loop 上运行异步生成器并线程安全队列回传，或以 `TaskPool` 自带的
同步等待分发；提交拆分时给出基准验证，不允许在 pool 事件循环线程内调用（与现有
同步 API 一样由外部线程调用）。

#### 3.1.2 共享等待核心

在 `core/wait.py` 增加 `iter_results_async(lifecycle, task_ids, timeout, *,
cross_process_poll_interval)`：

- 复用 `_ReadyNotifier`、`completion_future`、`add_done_listener`、`_drop_waiter`；
  仅维护 `pending` 集合，每个通知批次只刷新就绪 ID（本地快路径零轮询）。
- Redis 路径与 `wait_all` 相同，按 0.05s 窗口轮询 pending；回查时若仓储支持
  `get_many` 则一次批量读取，减少往返但保持轮询频率不变。
- `wait_all_tasks` / `wait_any_task` 的 `_refresh` 同步改用 `get_many`（存在批量实现时），
  语义与返回值不变；测试用打桩确认 Redis 下每 tick `get_many` 调用 1 次而非 N 次 `get`。

#### 3.1.3 仓储批量读取（内部原语）

`TaskRepository.get_many(task_ids: Sequence[str]) -> List[Optional[Task]]`：

- 默认实现按输入顺序 `gather` 单条 `get`（子类无需强制实现，兼容自定义仓储）；
- `MemoryTaskRepository`：缓存/字典直接查；
- `SQLiteTaskRepository`：`SELECT * FROM tasks WHERE task_id IN (...)` 每批 ≤ 500
  （低于 SQLite 参数上限），保持现有关闭游标约束，回填为与输入等长列表；
- `RedisTaskRepository`：`MGET` 分块取回（与 SQLite 共用 `get_many_chunk_size=500`），反序列化；缺失键返回 `None`；
- 重复 ID 按位置重复返回；不触碰缓存（由 lifecycle 刷新逻辑决定回填）。

### 3.2 C2：预算护栏（opt-in，已实施 2026-12-19）

#### 3.2.1 字段与提交参数

- `Task.max_cost: Optional[float]`（≥ 0，非负有限值）
- `Task.max_tokens: Optional[int]`（≥ 0；累计口径 `tokens_in + tokens_out`）
- `submit` / `submit_async` / `submit_many` / `submit_batch` 条目 / `submit_chain` 首步与
  步骤字典接受 `max_cost` / `max_tokens`（`Step` 字段同名）；不传为 `None` 表示不限。
- 校验复用 `InvalidTaskFieldError`；布尔、负数、NaN/Inf 拒绝；`to_dict` / `from_dict`
  与 `clone` 同步；`explain_task` 追加 `budget` 段（见 D4）。

#### 3.2.2 强制执行点

在 `TaskLifecycleManager.apply_cost` 合并成本并持久化后评估（任务未终态时）：

- 成本口径：`task.estimated_cost > max_cost` 或
  `cost_tracking.tokens_in + cost_tracking.tokens_out > max_tokens`（**严格大于**，等于上限不触发）。
- 越界时以 `BUDGET_EXCEEDED` 终结：`retryable=False`、`failure_reason="budget_exceeded"`、
  `error` 文本包含超限值与当前值；不进入自动重试、不投递死信（与业务失败一致），并保留
  已经累加的成本字段；若任务已终态只累加成本，不改写状态/错误。
- 并发安全：终结走既有 `fail_task` CAS（无 lock fence 的 API 路径与 worker 路径都成立）；
  若 handler 之后仍返回，worker `complete_task` CAS 被拒并走 `_note_rejected_write`，
  不重复计数/写事件。若在 `_handle_task_failure` 落库成本阶段被预算终结，随后
  `prepare_retry` CAS 失败即停止重试。
- Worker 内 `CostRecorder` 在成功/失败/取消分支统一调用 `apply_cost`，预算判定只需在
  lifecycle 单点实现；进程执行器通过 `pool.report_cost` 同样生效。
- 协作式边界写入文档：不能打断进行中的模型调用；若调用方希望在单次调用间尽早止损，
  可在调用间主动 `report_cost` 或在执行体内查询 `remaining_budget`（D3，已实现）。
- 实施补充（2026-12-19）：
  - `submit_batch` 条目仅在为映射、`data` 为映射且包含 `max_cost` 或 `max_tokens` 时
    按结构化条目解析，未给出的字段继承 batch 默认值；结构化条目出现未知键抛
    `InvalidTaskFieldError("batch_entry", ...)`；原始条目保持 `data` 原样并应用 batch 默认值。
  - `remaining_budget()` 通过 ContextVar provider 绑定，返回包含 `max_cost` / `max_tokens` /
    `estimated_cost` / `tokens_in` / `tokens_out` / `tokens_used` / `remaining_cost` /
    `remaining_tokens` / `cost_exceeded` / `tokens_exceeded` / `exceeded` 的只读副本；
    不在带预算任务的执行上下文中或无预算上限时返回 `None`；async/thread 执行器可见，
    process 执行器不透传 ContextVar，应改用 `pool.report_cost`。
  - `explain_task` 仅在任务配置任一预算上限时附加 `budget` 段；未配置时保持原顶层键集合，
    `schema_version` 仍为 `1`。
  - 持久化事件沿用既有 `task.failed` 事件（`reason="budget_exceeded"`），不新增事件类型。

### 3.3 C3：重试分类（已实施 2026-12-19）

- 新增 `NonRetryableError(Exception)`（`common/exceptions.py`，`code="NON_RETRYABLE_ERROR"`）；
  Worker 在 `except Exception` 之前捕获，写入
  `build_error_info(TaskErrorCode.NON_RETRYABLE_ERROR, exception=e, retryable=False)`，
  直接 `fail_task`（不重试、不进死信、不计入 `retry_count` 消耗）。
- 扩展 `report_failure(reason, detail="", *, retryable: bool = False)`：
  - 默认 `retryable=False`，行为与 v1.12 完全一致（`_fail_business`）；
  - `retryable=True` 时登记 `error_info=BUSINESS_FAILURE, retryable=True`，Worker 走既有
    `_handle_task_failure` 重试链路（受 `max_retries`/退避控制），`failure_reason` 保留；
    重试耗尽后进入既有死信流程。
- `TaskPool.report_failure[_async](..., retryable=False)` 对进程执行器父进程路径提供同样
  能力（当前实现直接 `fail_task`，`retryable=True` 时按任务重试策略重新入队？——见 D5，
  建议仅支持 `retryable=False` 直终态，`True` 需经 worker 语义，暂不开放参数或提示替代）。
- `explain_task` 建议：当前 `last_error.retryable=True` 且重试耗尽已有提示；
  `NON_RETRYABLE_ERROR` 与 `BUDGET_EXCEEDED` 追加明确建议（检查输入/放宽预算后重新提交）。
- 取消/超时/锁丢失等既有 `retryable` 口径不变；`NonRetryableError` 不改变 `BaseException`
  折算逻辑。
- 实施补充（2026-12-19）：
  - `NonRetryableError` 为 `Exception` 子类，类属性 `code="NON_RETRYABLE_ERROR"`，已从
    `neotask` 顶层导出；Worker 在 `_fail_non_retryable` 中先经 `_persist_cost` 落库成本，
    再直接 `fail_task`（`error_info.code="NON_RETRYABLE_ERROR"`、`retryable=False`、
    `failure_reason=None`、`retry_count` 不变、不投递死信，沿用 `task.failed` 事件）。
  - `BusinessFailure.record(..., retryable=...)` 首次登记生效且保留 `retryable`；Worker 在
    `recorder.retryable=True` 时调用 `_handle_task_failure`（`error_info=BUSINESS_FAILURE`、
    `retryable=True`、`failure_reason=recorder.reason`），重试耗尽进入既有死信；
    重试成功时 `complete_task` 清除 `failure_reason`。
  - D5 按推荐落地：`TaskPool.report_failure[_async]` / `TaskScheduler.report_failure[_async]`
    签名保持不开放 `retryable` 参数，父进程/编排层仍只能直接终态；执行体内
    `report_failure(retryable=True)` 支持重试（async / thread 可见）。
  - `explain_task` 对 `NON_RETRYABLE_ERROR` 输出
    `task failed with a non-retryable error; fix the input or cause before resubmitting`，
    不再附加通用非重试提示；可重试业务失败耗尽沿用既有重试耗尽建议。
  - HelpenX 契约将 `NON_RETRYABLE_ERROR` 映射为 `PERMANENT / retryable=False`。

### 3.4 C4：智能体实践（文档 + 示例，不改核心，已实施 2026-12-20）

`docs/agent-embedding.md` 新增“智能体实践”章节：

- **流式消费**：`iter_results` / `as_completed` 配合 `wait_any` 的选型对照；
  Redis 跨进程轮询与分组等待建议。
- **预算护栏**：`max_cost` / `max_tokens` 配置方式、严格大于触发、协作式边界
  （不中断在途调用）、与 `report_cost` / `get_cost_summary` 的组合。
- **重试分类**：普通异常（重试）、`NonRetryableError`（不重试）、
  `report_failure(retryable=...)` 三档如何对应 LLM 429/5xx、内容策略拒绝、校验失败。
- **产物引用**：大结果不入 `data`/`result`，写外部存储后在 `result`/`metadata` 放引用
  （uri + hash + 摘要），避免序列化体积与 Redis 值膨胀。
- **取消边界**：async/thread 靠协作取消与返回；process 执行器为进程级终止且不透传
  ContextVar；取消不退款，已上报成本保留。
- **追踪透传**：在 `metadata` 放置 `trace_id` / `run_id` / `parent_task_id`，通过事件与
  结果视图关联；核心不内置追踪 SDK。

示例：

- `examples/37_streaming_results.py`：批量提交 + `as_completed` / `iter_results_async`
  流式消费，展示乱序完成与失败视图。
- `examples/38_budget_guard.py`：设置 `max_cost` / `max_tokens`，执行器多次 `report_cost`，
  演示越界后 `BUDGET_EXCEEDED` 终态与成本保留。
- `examples/39_retry_classification.py`：三种失败类别对比重试次数与最终状态。

`examples/readme.txt` 增加 37–39 索引行；示例须实跑通过并打印预期结果。

实施记录（2026-12-20）：`agent-embedding.md` 第 15 节已按六类实践展开（含选型表、预算协作边界、
重试分类场景映射、产物引用示例、取消边界与追踪透传建议）；37–39 示例全部内置 `assert`
并在 memory / 临时 SQLite 上实跑通过，`tests/unit/test_agent_practice_examples.py` 固定输出断言；
`examples/readme.txt` 已追加 37–39 索引行；C4 不新增核心 API、字段或错误码。

## 4. 契约与兼容

- 执行契约新增 7.6 `iter_results` / `as_completed` 语义、超时与清理约定；7.6 编号及错误码
  以 D1 评审结论为准。
- 新增任务错误码 `NON_RETRYABLE_ERROR`、`BUDGET_EXCEEDED`（只追加、不重命名）。
- `Task` 新增字段 `max_cost` / `max_tokens`，默认 `None`；SQLite 走既有迁移列
  `ALTER TABLE ADD COLUMN`，老库打开自动补列；Redis / Memory 无需迁移；
  `to_dict` / `from_dict` / `clone` / `explain` 同步；旧版本读取缺字段任务按 `None` 处理。
- 结果视图 `build_result_view` 字段不变（新字段不进入视图，预算详情走 `explain_task`）。
- `wait_all` / `wait_any` / `report_failure` 默认行为保持兼容（`retryable` 新增关键字默认
  False）；`TaskRepository` 新方法带默认实现，自定义仓储无需改动即可运行。
- 预留键：不新增 `data` 保留键（预算配置走任务字段；若需要执行体内查询见 D3 辅助函数）。

## 5. 待评审关键决策

| 编号 | 决策 | 推荐 |
| :--- | :--- | :--- |
| D1 | 流式超时异常/错误码：复用 `WaitAllTimeoutError` 或新增 `WAIT_STREAM_TIMEOUT` | 新增 `WaitStreamTimeoutError`（`WAIT_STREAM_TIMEOUT`，字段 `completed` 数量、`timed_out`、`timeout`），避免 `wait_all` 的 `results` 位置语义牵连 |
| D2 | 同步 `as_completed` 在事件循环线程内调用行为 | 抛 `RuntimeError` 明确提示改用异步版本，避免死锁 |
| D3 | 是否提供执行体内预算查询辅助（如 `neotask.budget_remaining()` / `check_budget()`） | 可选辅助 `remaining_budget()` 返回只读快照，不强制取消；若评审认为范围偏大则仅文档说明在调用间上报（已实施：`remaining_budget()`） |
| D4 | `explain_task` 预算段与 schema 版本 | 保持 `schema_version: 1`，追加可选 `budget` 键（`max_cost`/`max_tokens`/当前用量/`exceeded`），纯追加不破坏既有消费者（已实施：仅配置预算上限时出现） |
| D5 | `TaskPool.report_failure` 是否支持 `retryable=True` 重新入队 | 不开放（父进程无法保证执行器状态与锁语义）；仅执行体内 `report_failure(retryable=True)` 支持重试，文档说明差异（已实施：公开方法签名不新增 `retryable`） |
| D6 | 批量读取是否进入公开 API | 否，仅内部仓储原语；公开等待/流式 API 自动受益 |

延后项（不在 v1.13 实施）：

- 跨进程/多实例共享速率限制（GroupLimit 仍为进程内）：与单节点边界冲突，留给 2.0 或伴随包。
- SQLite 写批处理 C4b：按 v1.12 剖面报告另立计划。
- 多父 fan-in / DAG / 条件边：归 2.0 / NeoFlow；2.0 等待契约 §12 冻结与联调后开工。
- Redis pub/sub 事件驱动等待、强制中断处理器、产物存储、LLM 网关：不建议进入 1.x。

## 6. 测试与验收

### 单元

- C1：`tests/unit/test_wait_stream.py`——完成顺序产出、调用时多个终态按输入顺序、
  重复 ID 去重、缺失 ID 忽略、空/全缺失立即结束、失败/取消视图、共享超时异常字段、
  提前 `break` 清理 listener（`FutureManager` 引用计数）、同步 `as_completed` 跨线程、
  事件循环线程调用报错（D2）。
- C1 仓储：`tests/unit/test_storage_get_many.py`——memory/sqlite/redis 三后端与 `get`
  结果逐项一致、重复 ID、缺失 ID、SQLite >500 ID 分块、默认回退实现。
- C1 性能：`wait_all` / `iter_results` 对 2000 任务本地快路径与 Redis 打桩下
  `get_many` 批次数断言；与 HEAD 交错 A/B 不出现吞吐回退。
- C2：`tests/unit/test_budget_guard.py`——字段校验（负数/NaN/bool 拒绝）、等于上限不触发、
  严格大于触发、预算越界后状态/错误码/不重试/不进死信、终态追加成本不改写状态、
  SQLite 老库迁移补列、explain `budget` 段（已实现，并补充 `remaining_budget()`、
  `submit`/`submit_many`/`submit_batch`/`submit_chain` 往返、`TaskScheduler` 参数转发、
  HelpenX 契约映射与 durable events 顺序用例）。
- C3：`tests/unit/test_retry_classification.py`——`NonRetryableError` 零重试、`retry_count`
  不变、`NON_RETRYABLE_ERROR` 错误码与成本落库、预算冲突保持 `BUDGET_EXCEEDED`、BaseException
  口径不变、线程执行器、`report_failure` 默认与 `retryable=True` 重试到耗尽进死信、重试成功
  清除失败原因、可重试业务失败遇预算越界停止重试、公开方法无 `retryable` 参数、explain 建议与
  HelpenX 映射（已实现，14 用例）。
- 示例：37–39 在真实 sqlite/memory 上运行断言输出（已实现：示例内置 `assert`，
  `tests/unit/test_agent_practice_examples.py` 自动实跑并断言输出，3 用例）。

### 集成与性能

- 现有 `tests/unit/test_wait_notifications.py`、`test_cost_tracking.py`、
  `test_business_failure.py`、`test_retry_policy.py` 全量回归。
- Redis 模拟跨进程完成场景（另一实例完成任务）下 `iter_results` 在 0.05s 回查窗口内产出，
  并验证 `get_many` 调用形态。
- `submit` / `submit_many` / `submit_batch` / `submit_chain` 新参数在 SQLite 持久化往返；
  `durable_events=True` 下预算失败事件与顺序语义不破坏。

### 退出条件

1. C1–C4 全部实现，单元/集成/相关回归与示例实跑通过；ruff / mypy 无新增问题。
2. 契约 7.6、错误码表、路线图、README 中英、agent-embedding、ARCHITECTURE、AGENTS/CLAUDE、
   skills、示例索引全部同步；`git diff --check` 干净。
3. 现有公开 API 行为无破坏性变化（`wait_all` / `wait_any` / `report_failure` 默认路径）；
   SQLite 老库自动迁移可用。
4. 无跨进程共享限流、无 DAG、无强制中断等越界实现。

## 7. 提交拆分

1. `feat(storage): 新增 get_many 批量读取并接入等待回查`（C1 仓储原语 + 测试）
2. `feat(wait): 新增流式结果回收 iter_results 与 as_completed`（C1 API + 契约 7.6 + 测试）
3. `feat(budget): 新增任务级成本与 Token 预算护栏`（C2 字段/迁移/执行点/错误码 + 测试）
4. `feat(retry): 新增 NonRetryableError 与可重试业务失败`（C3 + 测试）
5. `docs(agent): 补充智能体实践并新增流式/预算/重试示例`（C4 文档 + examples 37–39）
6. `docs(v1.13): 同步契约、路线图、README 与文档入口`（如未随前序提交合入）

按仓库约定逐提交在 detached worktree 携带 `PYTHONPATH=<wt>/src` 验证可运行。

## 8. 风险与注意事项

- 预算护栏是协作式：在途阻塞调用无法被中断，文档必须明确“不保证实时止损”，避免误解为
  强制取消；`apply_cost` 在 handler 仍运行时终结任务会触发 worker 拒绝写入日志，需确保
  不误计失败统计、不重复投递事件/死信。
- `iter_results` 同步封装涉及跨线程队列与事件循环线程归属，需要防止死锁与生成器未关闭
  导致 listener 泄漏；测试覆盖提前退出。
- `get_many` 在 Redis 下 `MGET` 大结果集可能放大单次响应，已按共用 `get_many_chunk_size=500`
  分块（SQLite `IN` 同样受变量上限约束必须分块）。
- 新增任务字段涉及 SQLite 列迁移与序列化兼容；`clone` 易漏字段，需单测覆盖。
- 重试分类改动触碰 worker 失败收尾的核心分支：`report_failure(retryable=True)` 必须走
  `_handle_task_failure` 而不是 `_fail_business`，且保留 `failure_reason` 与成本落库。
- 文档边界一致性：预算/流式不得被写成“强制中断/跨进程推送”；共享限流与 DAG 不在本版承诺。

## 9. 文档更新清单

- [x] `docs/neotask-v1.13-plan.md` 状态与实施进度（C1–C4 已完成并发布 1.13.0）
- [x] `docs/neotask-execution-contract.md`：7.6 流式等待、7.7 预算护栏与 §11 成本说明、错误码表
      （`WAIT_STREAM_TIMEOUT`、`BUDGET_EXCEEDED`、`NON_RETRYABLE_ERROR` 已生效）、
      任务字段/结果视图说明、检查清单
- [x] `docs/neotask-roadmap.md`：v1.13 行与章节、v1.12 / v1.13 发布状态（已发布）
- [x] `docs/agent-embedding.md`：第 15 节智能体实践六类实践、v1.13 标题与示例 37–39 说明
- [x] `docs/ARCHITECTURE.md`：`core/wait.py` 流式能力、仓储 `get_many`、`core/budget.py` 与预算执行点、重试分类、智能体实践与 API 表
- [x] `README.md` / `README_zh.md`：v1.13 C1–C4 功能与边界条目
- [x] `AGENTS.md` / `CLAUDE.md`：版本现状、等待/预算/重试分类/智能体实践说明
- [x] `.agents` / `.claude` skills 与 `examples/readme.txt`（C1–C4 能力与示例 37–39 索引已同步）
- [x] `docs/neotask-v2.0-plan.md` 前置条件按 v1.13 收口结果复核（未引用 v1.13 C2 草案，无需修改）
