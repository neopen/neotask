# NeoTask v1.9 本轮全量测试报告（2026-12-13）

> 代码基线：`25eef8f`（`docs(v1.9): 补齐计划、部署、契约与入口文档`，dev）
> 测试时间：2026-12-13
> 环境：Windows 10（19045）、Python 3.11.13（项目 `.venv`）、Redis 3.2（隔离端口 `16379`，DB 9）
> 工作树：测试前干净；测试后仍干净

## 1. 结论

| 维度 | 命令 | 结果 | 用时 |
| :--- | :--- | :--- | :--- |
| 全量回归 | `pytest tests/ -q` | **1637 passed / 0 failed / 0 skipped** | 506.88s |
| 功能测试 | `pytest tests/unit tests/test_complete_integration.py tests/test_task_pool.py tests/test_task_scheduler.py -q` | **1298 passed** | 202.96s |
| 集成测试 | `pytest tests/integration tests/distributed tests/chaos tests/v.x -q` | **316 passed** | 337.69s |
| 边界测试 | 见第 4 节定向矩阵 | **174 passed** | 20.03s |
| 性能测试 | `pytest tests/benchmark -q` | **12 passed** | 25.09s |

本轮**无失败、无跳过**。全量回归 13 条 warning，均为既有弃用/环境提示，不影响结果。
前一轮暴露的两个既有测试问题已在本轮前修复并包含在基线中：e2e 状态断言竞态、v.x 旧执行器签名。

## 2. 功能测试

```bash
REDIS_URL=redis://127.0.0.1:16379/9 \
TEST_REDIS_URL=redis://127.0.0.1:16379/9 \
REDIS_TEST_URL=redis://127.0.0.1:16379/9 \
pytest tests/unit tests/test_complete_integration.py \
  tests/test_task_pool.py tests/test_task_scheduler.py -q --timeout=120
```

结果：`1298 passed, 4 warnings in 202.96s`。

覆盖内容：
- 任务生命周期、状态机、幂等提交、结构化查询、checkpoint、人工介入 signal、锁与 fencing。
- 三种存储（Memory / SQLite / Redis）的任务与队列操作。
- v1.9 新能力：系统内部优先级、公开入口拒绝、事件指标、死信 CLI、诊断包、归档脚本、多进程配置与聚合指标。
- 根级核心集成：`test_complete_integration.py`、`test_task_pool.py`、`test_task_scheduler.py`。

## 3. 集成测试

```bash
REDIS_URL=redis://127.0.0.1:16379/9 \
TEST_REDIS_URL=redis://127.0.0.1:16379/9 \
REDIS_TEST_URL=redis://127.0.0.1:16379/9 \
pytest tests/integration tests/distributed tests/chaos tests/v.x \
  -q --timeout=180
```

结果：`316 passed, 10 warnings in 337.69s`。

覆盖内容：
- `tests/integration`：submit → queue → worker → result 全链路、停机恢复矩阵、分组限流、v1.7 幂等/查询、worker 集成。
- `tests/distributed`：节点注册/心跳、Redis 分布式锁、回收器、预取、分片（112 项）。
- `tests/chaos`：异常场景、故障注入与恢复（20 项）。
- `tests/v.x`：v0.1–v0.5 历史接口兼容（34 项）。

## 4. 边界测试

定向边界矩阵：

```bash
pytest \
  tests/unit/test_internal_priority.py \
  tests/unit/test_multiprocess_config.py \
  tests/unit/test_worker_supervisor.py \
  tests/unit/test_storage_archive.py \
  tests/unit/test_cli_deadletters.py \
  tests/unit/test_diagnostics.py \
  tests/unit/test_storage_atomic_boundaries.py \
  tests/unit/test_storage_cas.py \
  tests/unit/test_queue.py \
  tests/unit/test_signal.py \
  tests/unit/test_lock_fencing.py \
  tests/chaos/test_exception_scenarios.py \
  -q --timeout=120
```

结果：`174 passed, 1 warning in 20.03s`。

关键边界：
- 优先级：公开入口拒绝 `-1/4/True/1.5`，系统档不出现在 `task.priority`；三后端内部档顺序与 `system` 桶一致。
- 多进程：`workers > 1` 拒绝 SQLite/memory；非法 `shutdown_drain_scope` 拒绝；worker 角色跳过维护/事件/启动恢复。
- 归档：恢复默认预检不写；未知 `format_version` 拒绝；RUNNING 默认重置并补入队；延迟剩余时间保留。
- 死信：`purge` 必须 `--yes`；任务死信在非 Redis 后端明确拒绝；重放不存在事件返回失败。
- 诊断：Redis URL 凭据脱敏；失败摘要不含业务 `data`。
- 存储：容量、原子 CAS、墓碑、pause 屏障、等待超时、锁 fencing 等既有边界。

## 5. 性能测试

### 5.1 基准套件

```bash
pytest tests/benchmark -q --timeout=300
```

结果：`12 passed in 25.09s`。

### 5.2 CLI 基准（500 任务 / 并发 10 / 预热 100，3 轮取中位）

```bash
python -m neotask.benchmark --tasks 500 --concurrency 10 --warmup 100 --json
python -m neotask.benchmark --tasks 500 --concurrency 10 --warmup 100 --json --no-prefetch
```

| 配置 | 吞吐中位（tasks/s） | p50 中位（ms） | p95 中位（ms） | 三轮吞吐 |
| :--- | ---: | ---: | ---: | :--- |
| 默认（预取开） | 926.5 | 3.02 | 8.19 | 781.6 / 926.5 / 1398.3 |
| 预取关闭 | 1124.8 | 1.02 | 3.60 | 1124.8 / 1153.7 / 1051.8 |

说明：本机单轮波动较大；数字是功能验证用途的本地观测，不作为正式官网基线。

### 5.3 单机多进程（3 进程 / 300 任务）

```bash
python examples/29_multiprocess.py   # 20 任务功能演示
python <临时脚本>                     # 3 workers / 300 noop 任务吞吐
```

| 配置 | 任务数 | 完成时间 | 吞吐 |
| :--- | ---: | ---: | ---: |
| 1 control + 2 worker，Redis DB9 | 300 | 1.203s | **249.5 tasks/s** |

说明：任务 Handler 含 20ms 模拟执行，且每个任务走 Redis 队列与锁；该数字用于确认多进程闭环与无重复，不与单进程 memory 基准直接比较。

## 6. 多进程场景验证（本轮补充）

| 场景 | 结果 |
| :--- | :--- |
| 3 进程启动与就绪 | control + 2 worker 全部就绪，state file 生成 |
| 60 任务分发与完成 | 全部完成，聚合指标 completed=60 |
| taskkill 一个 worker | 父进程自动重启；剩余进程完成 40 任务，重启计数=1 |
| 强杀父进程 | 子进程通过管道 EOF 完成 drain 并退出，无孤儿进程 |
| `examples/29_multiprocess.py` | 退出码 0，聚合状态文件生成 |

## 7. 告警与已知项

- 全量 13 条 warning、功能 4 条、集成 10 条：均为既有依赖/环境提示，无失败。
- Redis 测试使用隔离 `16379`；部分既有测试硬编码 `6379/15`，本轮本机 6379 可用，未影响结果。
- 性能数字受本机负载影响较大，单轮波动约 1.2–1.8x；正式性能结论需按基准方法论多轮交错 A/B。
- 1.9 明确不做：任务死信 CLI replay、事件/幂等纳入逻辑归档、持久化重放审计、自定义 Redis key 前缀。

## 8. 结论

v1.9 核心实现（内部优先级、可观测/诊断/死信、归档脚本、单机多进程）通过功能、集成、边界与全量回归；无阻塞发布缺陷。后续进入发布评审时，仍需按发布流程单独执行 CI、PR 与 PyPI 授权。
## 9. 发布收尾复验（2026-12-13 晚）

在代码基线推送后，按发布建议补做了以下验证：

| 项目 | 命令/方式 | 结果 |
| :--- | :--- | :--- |
| CI（push dev） | GitHub Actions，Python 3.10/3.13 + Redis 7 | 两矩阵均 success（4m20s） |
| 最终全量回归（含新增 supervisor 用例） | `pytest tests/ -q`（隔离 Redis 16379 + 本机 6379） | **1638 passed / 0 failed，458.49s** |
| 真实进程集成用例 | `tests/integration/test_process_supervisor.py` | Windows 本地通过；已加入 integration，CI Linux 将随 PR 执行 |
| wheel 内容 | `neotask-1.8.0-py3-none-any.whl` | 含 `neotask/ops/storage_archive.py` 与 `neotask/cli/commands/storage.py` |
| sdist 内容 | `neotask-1.8.0.tar.gz` | 含 `scripts/storage_{backup,restore,migrate,archive}.py` |
| 元数据 | `twine check dist/*` | wheel / sdist 均 PASSED |
| 干净安装 | 新 venv 安装 wheel，`neotask backup --help`、导入 `neotask.ops` | 通过（显示版本 1.8.0，属发布前占位） |
| 性能 A/B | v1.8.0 与当前 HEAD 交错 5 轮，500 任务/并发 10 | 吞吐中位 1859.7 → 1967.3（+5.6%）；p50 1.37 → 1.05ms；p95 5.28 → 3.50ms |

说明：
- 性能单轮波动仍明显（每轮 head/base 比值 0.87–1.96），中位无回退迹象，但正式官网数字需在干净环境按基准方法论复测。
- 归档工具已改为包内 `neotask backup/restore/migrate`；`scripts/storage_*.py` 保留为兼容入口。
- 新增真实进程集成用例验证启动、20 任务执行、聚合状态与优雅停机；CI 的 integration 步骤会覆盖 Linux `SIGTERM` 路径。
- 剩余发布项：官网文档站同步、PR 评审与 release-please/PyPI 授权。

> 2026-12-14 复核：v1.9 功能 PR #97 与 release PR #98 已合并；tag `v1.9.0`、
> GitHub Release（非 draft / 非 prerelease）与 PyPI 1.9.0（wheel + sdist）均已发布。
> 官网文档站同步仍需在对应站点仓库单独确认。
