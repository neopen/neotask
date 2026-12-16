# NeoTask v1.10 发布前测试报告（2026-12-15）

> 代码基线：`29a422f`（`docs(agent): 增加嵌入示例与文档`，dev）
> 测试时间：2026-12-15
> 环境：Windows 10（19045）、Python 3.13.15、pytest 9.2.0、Redis 3.2（临时 6379 + 隔离 16379/DB9）
> 工作树：测试前干净；测试后仍干净

## 1. 结论

| 维度 | 命令 | 结果 | 用时 |
| :--- | :--- | :--- | :--- |
| 全量回归 | `pytest tests/ -q` | **1668 passed / 0 failed** | 456.48s |
| 功能测试 | `pytest tests/unit tests/test_complete_integration.py tests/test_task_pool.py tests/test_task_scheduler.py -q` | **1327 passed** | 171.40s |
| 集成测试 | `pytest tests/integration tests/distributed tests/chaos tests/v.x -q` | **318 passed** | 267.60s |
| 边界测试 | 见第 4 节定向矩阵 | **199 passed** | 21.44s |
| 性能测试 | `pytest tests/benchmark -q` | **12 passed** | 16.79s |

本轮**无失败、无跳过**。全量回归 14 条 warning，均为既有依赖/环境提示，不影响结果。
分套件与全量存在包含关系，分套件结果用于定位能力域，不作为额外覆盖量相加。

## 2. 1.10 能力覆盖

- **C1 心跳摘要与只读 cluster status**
  - `HeartbeatManager` 摘要写入、失败隔离；
  - `neotask cluster status` 文本/JSON/strict/full；
  - 真实 Redis 心跳与 CLI 聚合验证。
- **C2 死信视图**
  - 事件死信列表/筛选/批量 replay/按消费者 purge；
  - 任务死信只读，禁止 replay/purge；
  - `/deadletters` 页面真实浏览器验证（筛选、空状态、无 console error）。
- **C3 进度子步骤**
  - `report_progress(..., step, total_steps)`；
  - Task/三后端/事件/UI 字段一致；
  - 任务列表显示 `2/3 · inference`。
- **C4 TTL/purge/compact**
  - `purge_completed(before, statuses)`；
  - SQLite 终态时间索引与范围删除；
  - `neotask storage compact --vacuum` integrity=ok；
  - `ttl` 文档统一为结果保留期。
- **C5 current_task**
  - async/thread 执行器可见；
  - 任务结束 reset，多任务不串线；
  - process 执行器明确返回 `None`。
- **C6 snapshot / rate_limit_key**
  - snapshot 稳定展示契约，无任务实体；
  - alias 与 group 等价，冲突/非法 key 报错。
- **C7 示例与文档**
  - examples 30/31/32 实际运行；
  - FastAPI TestClient 跑通提交、async 等待、sync 等待、snapshot；
  - README 中英、ARCHITECTURE、agent-embedding 指南同步。

## 3. 功能与集成细节

### 功能测试

覆盖任务生命周期、状态机、幂等、结构化查询、checkpoint、signal、锁与 fencing、
Memory/SQLite/Redis 三后端、v1.10 新能力、Web UI/死信 API 与根级核心集成。

### 集成测试

- `tests/integration`：submit → queue → worker → result 全链路、停机恢复矩阵、
  分组限流、v1.7 幂等/查询、worker、真实子进程 supervisor、进度与死信。
- `tests/distributed`：节点注册/心跳、Redis 分布式锁、回收器、预取、分片。
- `tests/chaos`：异常场景、故障注入与恢复。
- `tests/v.x`：v0.1–v1.0 历史接口兼容。

## 4. 边界矩阵

```bash
pytest \
  tests/unit/test_internal_priority.py \
  tests/unit/test_multiprocess_config.py \
  tests/unit/test_worker_supervisor.py \
  tests/unit/test_storage_archive.py \
  tests/unit/test_cli_deadletters.py \
  tests/unit/test_diagnostics.py \
  tests/unit/test_cli_cluster.py \
  tests/unit/test_progress_steps.py \
  tests/unit/test_purge_completed.py \
  tests/unit/test_current_task.py \
  tests/unit/test_snapshot_and_rate_limit.py \
  tests/unit/test_web_deadletters_router.py \
  tests/unit/test_storage_atomic_boundaries.py \
  tests/unit/test_storage_cas.py \
  tests/unit/test_queue.py \
  tests/unit/test_signal.py \
  tests/unit/test_lock_fencing.py \
  tests/chaos/test_exception_scenarios.py \
  -q
```

结果：`199 passed, 2 warnings in 21.44s`。

## 5. 性能测试

`pytest tests/benchmark -q`：`12 passed`。

本轮是功能验收型基准套件，未做 v1.9 → v1.10 的交错多轮 A/B；正式性能结论仍按
基准方法论在干净环境复测。

## 6. 环境与清理

- 6379 仅用于少数硬编码 Redis 用例；本轮启动的是临时无持久化实例，结束后已停止。
- 16379 使用 DB9；测试后已 `FLUSHDB` 并停止临时实例。
- 未触碰仓库外数据；测试后工作树保持干净。

## 7. wheel 实装验收（E:\neotask-demo）

从 `HEAD` 源码本地构建 `neotask-1.10.0-py3-none-any.whl`，安装到独立 `.venv1100`
（`neotask[ui,redis]` + `httpx`），不复用源码树：

| 项目 | 结果 |
| :--- | :--- |
| `integration_110.py` | **16/16 断言通过** |
| `run_all.py` | **7/7 demo，51/51 断言通过**，17.27s |
| `integration_107.py` | **22/22 断言通过** |
| `multi_process_batch.py` | **120/120 任务，0 重复，0 残留，PASS**，117 任务/s，3 进程退出码 0 |
| `upgrade110/step2_open_with_110.py` | **UPGRADE DRILL: OK** |
| `pip check` | No broken requirements |

`integration_110.py` 覆盖 current_task、进度子步骤、snapshot、rate_limit_key、
purge_completed、SQLite compact、Redis cluster status、死信页面与 FastAPI 嵌入。
演示说明见 `E:\neotask-demo\README_110.md`。

## 8. 发布前剩余项

- sdist 构建与 `twine check`（当前环境未安装 twine）；
- 版本号与 CHANGELOG/release note；
- PR 评审、CI 与 PyPI 发布授权；
- 官网文档站同步（独立站点仓库）。

当前无阻塞发布缺陷。