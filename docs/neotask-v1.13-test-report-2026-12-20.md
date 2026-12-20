# NeoTask v1.13 发布前测试报告（2026-12-20）

> 代码基线：`3caf90b`（`docs(v1.13): 同步 C4 完成状态到契约、路线图与文档入口`，dev）
> 发布状态：v1.13.0 已于 2026-12-20 发布（tag `v1.13.0` / commit `fa99c0f`，PR #105 / #106；PyPI 与 GitHub Release 已核实）
> 测试时间：2026-12-20
> 环境：Windows 10（19045）、Python 3.13.15、pytest 9.2.0、Redis 3.2（隔离临时 16379，`sitecustomize` 将 loopback 6379 重定向至 16379，未触碰本机 6379 持久实例）
> 本轮新增测试资产（未提交）：`tests/integration/test_v113_integration.py`、`tests/benchmark/test_streaming_performance.py`、`benchmarks/run_wait_stream.py`

## 1. 结论

| 维度 | 命令 | 结果 | 用时 |
| :--- | :--- | :--- | :--- |
| 全量回归 | `pytest tests/ -q` | **1922 passed / 2 skipped / 0 failed** | 498.95s |
| 功能测试 | `pytest tests/unit tests/test_complete_integration.py tests/test_task_pool.py tests/test_task_scheduler.py -q` | **1578 passed** | 196.53s |
| 集成测试 | `pytest tests/integration tests/distributed tests/chaos tests/v.x -q` | **321 passed** | 280.07s |
| 边界测试 | 见第 4 节定向矩阵 | **288 passed** | 52.10s |
| 性能测试 | `pytest tests/benchmark -q -s` | **14 passed** | 19.60s |
| 手动/WebUI | `pytest tests/manual -q` | **11 passed** | 11.32s |
| 实际环境 | wheel 1.13.0 + `.venv1130`（见第 6 节） | **54/54 + 51/51 + 22/22 + 示例 37–39 通过** | - |

本轮**无失败**。全量 2 个 skipped 为 `test_progress_steps.py` / `test_purge_completed.py` 的
Redis 用例依赖 `REDIS_URL` 环境变量（全量轮只设置了 `REDIS_TEST_URL` / `TEST_REDIS_URL`）；
补设 `REDIS_URL` 后 12/12 通过。分套件轮已设置 `REDIS_URL`，无跳过；四段计数合计
1578 + 321 + 14 + 11 = 1924，与全量收集数一致。

新增测试资产通过 `ruff 0.9.10` 与 `mypy --ignore-missing-imports` 检查（无报错）。

## 2. v1.13 能力覆盖

- **C1 流式结果回收**：`iter_results_async` / `as_completed` 完成顺序、已终态输入顺序、
  去重/缺失/空输入、失败与取消视图、共享超时（`WaitStreamTimeoutError` 字段与不取消任务）、
  提前关闭清理；同步跨线程、事件循环线程调用报错；`TaskScheduler` 转发、`TaskEngine`
  仅异步入口。
- **C1 批量读取与跨实例**：Redis 跨实例完成场景下 `iter_results_async` / `as_completed`
  由 0.05s 回查兜底观察终态，并验证每轮仓储回查走 `get_many` 批量读取（首轮批量包含全部
  待等待 ID、等待期间无逐条 `get`）；SQLite 重启后流式产出终态视图。
- **C2 预算护栏**：`max_cost` / `max_tokens` 非法值拒绝（负数/NaN/bool/错误类型）、等于上限
  不触发、严格大于触发 `BUDGET_EXCEEDED` / `failure_reason="budget_exceeded"` / 非重试 /
  成本保留、终态追加成本不改写状态、`remaining_budget()` 只读副本、`explain_task` 可选
  `budget` 段（schema 保持 1）、`submit*` 各入口参数往返；SQLite 重启持久化与旧库自动补列。
- **C3 重试分类**：`NonRetryableError` 零重试直接终结；`report_failure` 默认直终态；
  `report_failure(retryable=True)` 重试成功清除 `failure_reason`、耗尽后保持
  `BUSINESS_FAILURE/retryable=True`；Redis 任务死信仅收录重试耗尽的可重试业务失败；
  `explain_task` 确定性建议与 HelpenX 契约映射（`PERMANENT` / `retryable=False`）。
- **C4 智能体实践**：示例 37–39 在 `tests/unit/test_agent_practice_examples.py` 自动实跑，
  并在 wheel 环境独立运行通过。

## 3. 功能与集成细节

### 功能测试

覆盖任务生命周期、状态机、幂等、结构化查询、checkpoint、signal、锁与 fencing、
Memory/SQLite/Redis 三后端、v1.13 新能力、Web UI/死信 API 与根级核心集成。

### 集成测试

- `tests/integration`：submit → queue → worker → result 全链路、停机恢复矩阵、分组限流、
  v1.7 幂等/查询、worker、真实子进程 supervisor、进度与死信、v1.13 跨实例流式与
  SQLite 重启持久化。
- `tests/distributed`：节点注册/心跳、Redis 分布式锁、回收器、预取、分片。
- `tests/chaos`：异常场景、故障注入与恢复。
- `tests/v.x`：v0.1–v1.0 历史接口兼容。

## 4. 边界矩阵

```bash
pytest \
  tests/unit/test_wait_stream.py \
  tests/unit/test_budget_guard.py \
  tests/unit/test_retry_classification.py \
  tests/unit/test_storage_get_many.py \
  tests/unit/test_wait_notifications.py \
  tests/unit/test_cost_tracking.py \
  tests/unit/test_business_failure.py \
  tests/unit/test_task_fields.py \
  tests/unit/test_waiting_timeout_repo.py \
  tests/unit/test_explain_task.py \
  tests/unit/test_submit_chain.py \
  tests/unit/test_submit_many.py \
  tests/unit/test_task_dependency.py \
  tests/unit/test_retry_policy.py \
  tests/unit/test_agent_practice_examples.py \
  tests/integration/test_v113_integration.py -q
```

结果：**288 passed / 52.10s**。覆盖的 v1.13 边界场景：

- 预算：等于上限不触发、超 `max_cost` 与超 `max_tokens` 分口径、终态追加成本只累加、
  重试预算冲突停止重试、强制终结后 worker 完成写入被拒（不重复计数/事件）、
  durable events 顺序（`CREATED → STARTED → FAILED`）。
- 重试分类：`NonRetryableError` 零重试且 `retry_count` 不变、线程执行器、BaseException
  口径不变、可重试业务失败重试耗尽进死信、重试成功清除 `failure_reason`。
- 流式：2000 个已终态任务单次批量读取、Redis 打桩下每 tick 一次 `get_many`、
  `wait_all` / `wait_any` 语义不回退、提前关闭清理全部 done listener。
- 批量读取：memory/SQLite/Redis 三后端与默认回退一致、重复/缺失 ID、SQLite >500 ID 分块、
  Redis MGET 分块与重复位置保留。
- 迁移：旧 SQLite 库自动补 `max_cost` / `max_tokens` 列并可读写。

## 5. 性能测试

### 5.1 套件（`pytest tests/benchmark -q -s`）

**14 passed / 19.60s**（原 12 项 + 新增 2 项流式基准）：

- 流式等待吞吐（1000 任务 / 8 workers / 3 轮中位，memory）：
  `wait_all` 2049.24 tasks/s，`iter_results` 2304.80 tasks/s（1.125x），
  同步 `as_completed` 2944.96 tasks/s（500 任务 / 8 workers / 2 轮）。
- 原有 12 项基准断言全过（TaskPool 吞吐 1281 ops/s、成功率 100%、
  延迟 P50 15.45ms / P95 16.55ms、优先级队列入队 84 万 ops/s 等）。

### 5.2 流式等待基准（`benchmarks/run_wait_stream.py`，默认 1000 任务 / 8 workers / 3 轮）

| 模式 | 吞吐中位 | 区间 | 耗时中位 |
| :--- | :--- | :--- | :--- |
| `wait_all` | 4449.61 tasks/s | 3986.3–4589.4 | 0.225s |
| `iter_results` | 4445.00 tasks/s | 4423.5–4774.8 | 0.225s |
| `as_completed` | 4359.59 tasks/s | 4267.1–4484.7 | 0.229s |

流式入口与 `wait_all` 同档（噪声内），无额外轮询开销。

### 5.3 基准基线（`benchmarks/run_baseline.py`，默认 1000 任务 / 3 轮 / 8 workers）

- 单任务提交调用：p50 0.31ms / p95 0.87ms / p99 1.07ms（200 次采样）。
- 批量提交：逐条 2574.8 tasks/s，`submit_many` 8005.1 tasks/s，配对加速比中位 3.51x（3.11–4.07）。
- 高并发执行（1000 任务，1/4/8/16/32/64 并发，3 轮中位）：吞吐 1392 → 峰值 1935 tasks/s
  （8 并发，1.39x），p50 延迟 449.6ms → 321.1ms。
- 监控快照：p50 541us / p95 942us / p99 1089us（100 次采样）。
- 事件派发：异步 23.8k events/s，同步 253.7k events/s（100k 事件，3 轮）。
- 进度上报与 checkpoint 开销样本均在既有噪声区间内（同机同脚本口径）。

### 5.4 与 v1.12.0 交错 A/B（6 轮，每轮方向轮换，2000 noop / 10 workers / memory）

| 指标 | v1.12.0 中位 | HEAD 中位 | 配对比值中位 | 区间 | 结论 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 完成吞吐 | 4541.98 tasks/s | 4790.36 tasks/s | **1.082x** | 1.017–1.250 | 无回退（6/6 轮 ≥ 1.0） |
| 终态 `wait_all` 耗时 | 58.39ms | 43.77ms | **0.747x** | 0.695–0.811 | 批量 `get_many` 生效，约快 25% |
| HEAD 流式吞吐 | — | 4833.29 tasks/s | — | 4389.5–5017.7 | 与完成吞吐同档 |
| HEAD 流式终态耗时 | — | 45.45ms | — | 41.3–51.6 | 与 `wait_all` 同档 |

方法说明：单轮吞吐波动可达 2–3 倍，以上为 6 轮交错配对的**同轮比值中位与区间**，
不以跨轮各自中位数之比判读；`terminal wait_ms` 为对 2000 个已终态任务再次调用
`wait_all_async` 的耗时。

## 6. 实际环境（wheel 实装）

- wheel：`E:/neotask-demo/dist/neotask-1.13.0-py3-none-any.whl`（`git archive HEAD` 临时副本
  改版本号构建；测试时仓库版本保持 1.12.0，随后由 release-please 升级为 1.13.0）。
- 环境：`.venv1130`（由 `.venv1120` 复制后 `pip install --force-reinstall --no-deps`）。
- 结果（详见 `E:/neotask-demo/README_113.md`）：

| 入口 | 结果 |
| :--- | :--- |
| `integration_113.py`（新增，54 项断言） | **54/54 通过**（临时 Redis 16379/DB9） |
| `run_all.py` | **7/7 demo，51/51 断言，17.16s** |
| `integration_107.py` | **22/22 通过** |
| `integration_112.py` | 34/35 通过（唯一失败为固定版本号断言 1.12.0，预期） |
| `examples/37–39` | 全部通过，内置断言全过 |

## 7. 遗留与说明

- 本轮新增测试资产已提交（`cb4f0e1` / `086dcc8` / `2e57136`）；v1.13.0 已于 2026-12-20 发布
  （tag `v1.13.0` / commit `fa99c0f`，PR #105 / #106；PyPI wheel+sdist 与 GitHub Release 已核实）。
- `integration_112.py` 版本断言按 1.12.0 硬编码，1.13 上预期仅该项失败；其余 v1.12 回归
  在 `integration_113.py` 与全量套件中覆盖。
- 本机 6379 全程只读未触碰；验证使用 16379 临时无持久化实例，结束后清理/停止。
