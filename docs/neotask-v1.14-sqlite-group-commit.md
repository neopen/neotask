# NeoTask v1.14 C4b：SQLite 组提交（Group Commit）

> 日期：2026-12-27
> 关联规划：[evolution-roadmap.md](./evolution-roadmap.md) v1.14 P0、[neotask-v1.12-sqlite-write-profile.md](./neotask-v1.12-sqlite-write-profile.md)
> 基准脚本：`scripts/benchmark_sqlite_group_commit.py`
> 基准数据：`benchmarks/sqlite_group_commit_ab.json`

## 1. 背景与范围

v1.12 剖析显示 SQLite 默认工作负载约一半墙钟耗在事务命令上，其中 BEGIN/COMMIT 固定开销占写路径约六成，每个任务默认产生 3 个事务（创建+入队、start、complete）。C4b 在**不改变语义与线协议**的前提下提供可选的组提交能力：

- **范围**：`LoopBoundSQLiteConnection.run_transaction`（任务创建/入队、状态 CAS、终态写入、事件追加、checkpoint、Blackboard 等事务写入共用入口）；同进程同路径 SQLite 仓储共享同一连接，因此共用同一组提交协调器。
- **不在范围**：单语句直接 `execute`（自动提交）、`executemany_transaction` / `statements_transaction` 保持原有行为；Memory / Redis 后端不变；不新增任务字段或错误码。
- **开关**：`opt-in` 且默认关闭；关闭时走原单事务路径。

## 2. 配置

| 位置 | 字段 | 默认 | 说明 |
| :--- | :--- | ---: | :--- |
| `StorageConfig.sqlite(...)` | `group_commit` → `sqlite_group_commit` | `False` | 是否启用组提交 |
| `StorageConfig` / `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` | `sqlite_group_commit_max_batch` | `16` | 单批最多合并事务数（正整数） |
| `StorageConfig` / `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` | `sqlite_group_commit_window_ms` | `1.0` | 合并窗口（毫秒，非负有限数；`0` 表示不等待窗口） |

`TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` 的值经 `StorageConfig.sqlite` 传到 `SQLiteTaskRepository`，在共享连接初始化时调用 `LoopBoundSQLiteConnection.configure_group_commit(...)`。`StorageConfig.sqlite(...)` 也可直接传 `group_commit=` / `group_commit_max_batch=` / `group_commit_window_ms=`。非法值在配置构造或 `configure_group_commit` 时抛 `ValueError`。

## 3. 执行语义

1. 专用 I/O loop 上按连接维护组提交队列与协调任务；每个 `run_transaction` 调用入队后等待所属批次结果。
2. 批次在队列达到 `max_batch` 或窗口到期时切出；协调任务持有写串行锁执行 `BEGIN IMMEDIATE`，顺序执行批内各事务体，最后一次 `COMMIT`。
3. **成功路径零额外 SQL**：不做逐条 SAVEPOINT（每条 SAVEPOINT/RELEASE 都是一次 SQLite 命令往返，实测会抵消合并收益）。
4. **失败隔离**：任一条事务体抛错时，整批回滚，再按原顺序逐条重放（每条独立 `BEGIN IMMEDIATE / COMMIT`）：成功项各自提交、失败项各自回滚并返回自身异常。等价于逐事务提交的可见性与失败隔离。因此事务体内应只做可重放的数据库操作，不要依赖不可重放的 Python 副作用。
5. 批内顺序执行，后一条事务能看到前一条事务的写入（与逐事务提交一致）；失败项回滚后不会被后续项或后续批次看到。
6. 每条调用在所属批次 `COMMIT` 成功后才返回结果；进程在批次提交前崩溃会整批回滚，不会出现「调用方已拿到成功但写入丢失」的半提交。`BEGIN`/`COMMIT` 失败时批内全部调用收到异常，外层事务回滚。
7. 组提交批次与单条写、其他事务原语共用写串行锁，任意直接写无法插入批次事务中间。共享连接关闭时取消协调任务并让等待中的调用失败，避免悬挂。

## 4. A/B 基准结果

环境：Windows 10 / Python 3.13.15 / SQLite 3.50.4，WAL + `synchronous=NORMAL`。
方法：交错多轮（3 轮）A/B，取中位数；noop handler，逐条 `submit_async`，300 任务，16 workers，8 个并发提交协程，`max_batch=16`、`window_ms=1.0`。

| 指标 | 默认（关闭） | 组提交（开启） | 变化 |
| :--- | ---: | ---: | ---: |
| 吞吐（任务/秒） | 215.70 | 304.16 | **+41.01%** |
| p95 完成延迟（ms） | 232.47 | 151.68 | **−80.79 ms** |
| 平均每批事务数 | — | 13.37 | — |
| 成功率 | 100% | 100% | — |

结果文件：`benchmarks/sqlite_group_commit_ab.json`。另测得持久化事件（`durable_events=True`）开启组提交时 150 任务/16 workers/8 提交协程单轮对比：吞吐 119.5 → 151.3 任务/秒（+26.6%）。

复现：

```bash
PYTHONPATH=src python scripts/benchmark_sqlite_group_commit.py \
  --tasks 300 --concurrency 16 --submit-concurrency 8 --rounds 3
```

## 5. 适用建议与边界

- **建议开启的场景**：多生产者并发提交、较高 `worker_concurrency`、SQLite 写事务占比高（含持久化事件）的服务。保持默认 `max_batch=16`、`window_ms=1.0` 起步。
- **不建议开启的场景**：单个提交协程串行提交且并发很低的进程——每批都要等待合并窗口，可能抵消固定开销收益；如确需开启可将 `sqlite_group_commit_window_ms` 调小或设为 `0`。
- 组配置按连接/数据库路径生效；同进程内同路径的其他 SQLite 仓储（Queue/Event/Checkpoint/Blackboard/Periodic）的 `run_transaction` 会复用同一配置。
- 事务体应只做数据库操作（失败时会重放），不要在事务体内依赖外部副作用或非幂等的 Python 状态变更。
- 组提交只减少提交次数，不改变 SQLite 单写入者边界与跨进程锁竞争；多进程部署仍建议保持合理的 `busy_timeout`。

## 6. 测试

`tests/unit/test_sqlite_group_commit.py`（22 项）：

- 配置默认值与非法参数校验（`StorageConfig` / `TaskPoolConfig` / `SchedulerConfig` / `EngineConfig` / 连接层）；
- 默认关闭不分组；并发事务合并为单次提交；单事务窗口刷新；`max_batch` 拆分；
- 批内失败隔离（失败项回滚、其他项提交、回滚项对后续事务不可见）；
- 并发混合成功/失败状态守恒；关闭连接时等待中的事务失败返回；
- `TaskPool` 组提交提交、持久化重开、重试与持久化事件顺序；`TaskScheduler` 配置透传。
