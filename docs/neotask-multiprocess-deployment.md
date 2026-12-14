# NeoTask 单机多进程部署（v1.9）

> 适用范围：`neotask worker` 启动器与 `src/neotask/worker/process_supervisor.py`。
> 边界：仅单机多进程；不做跨节点认领、远程控制面或租户配额。SQLite 仍只允许单写入进程。

## 1. 拓扑

```text
neotask worker (parent)
├── control (index 0)  TaskScheduler：拉取/执行、心跳/回收、周期任务、维护扫描、事件消费者
├── worker  (index 1)  TaskPool：拉取/执行、心跳/回收
└── worker  (index N)  ...
```

- 所有进程共享同一 Redis 队列、`queue:delayed`、锁与 fencing token、节点注册表。
- 每个进程 `node_id = hostname-pid`，在 Redis 节点表中唯一。
- control 是**角色**而不是主从：它同样执行任务；worker 死亡由父进程重启，control 死亡同样会被重启。

## 2. 启动

```bash
pip install -e ".[redis]"

neotask worker \
  --workers 4 \
  --storage redis \
  --redis-url redis://127.0.0.1:6379/2 \
  --executor myapp.tasks:handle \
  --concurrency 8 \
  --shutdown-timeout 30 \
  --metrics-interval 5 \
  --state-file .neotask/cluster.json
```

- `--workers 1` 允许 `memory` / `sqlite` / `redis`；`--workers > 1` 只允许 Redis（使用 Redis 锁）。
- 执行器写法与 benchmark 一致：`module:func` 或 `./path.py:func`。
- 父进程负责就绪探测、崩溃重启（60s 内最多 5 次）、优雅停机与聚合指标落盘。
- 程序化启动使用 `neotask.worker.process_supervisor.ProcessSupervisor`；`WorkerSupervisor` 仍是进程内 worker 池健康检查器，两者职责不同。

## 3. 角色与开关

| 能力 | control | worker |
| :--- | :--- | :--- |
| 拉取/执行、锁、心跳、回收器 | 是 | 是 |
| 启动恢复（PENDING / 本地 abandoned） | 是 | 否 |
| 终态清理、等待超时扫描、事件清理 | 是 | 否 |
| 周期任务、时间轮 | 是 | 否 |
| 持久化事件消费者 | 是 | 否 |

对应配置：`maintenance_enabled`、`event_dispatcher_enabled`、`startup_recovery_enabled`、
`shutdown_drain_scope`（单进程默认 `shared`，supervisor 子进程为 `local`）。

## 4. 优雅停机

父进程收到 `SIGINT` / `SIGTERM` / Windows `CTRL_BREAK` 后：

1. 向全部子进程发送 `drain`；子进程在本地禁用拉取（不影响其他进程）。
2. 节点状态置 `draining`；心跳继续，避免排空期间被同伴判为孤儿并抢回。
3. 等待本进程在途任务完成；超时后取消并释放锁；预取本地队列回灌。
4. `WorkerPool` 停止后再停回收器、心跳与节点注册，最后关闭队列/执行器。
5. 父进程 `join`，超时升级为 terminate → kill，并返回非零退出码。

`shutdown_drain_scope="local"` **不会等待共享队列清空**：未消费积压留在 Redis，供仍存活或下次启动的进程继续消费。父进程被强杀时，控制管道 EOF 会让子进程触发同样的 drain 后退出。

## 5. 崩溃回收

- worker 异常退出：父进程自动重启并分配新 `node_id`。
- 旧进程的 RUNNING 任务：心跳超时后由同伴回收为 PENDING，并按系统保留优先级 `RECOVERY` 入队；CAS 保证只回收一次。
- 同一任务可能短暂重复执行（at-least-once），业务 Handler 仍需幂等。
- 单进程 Redis 重启不依赖本机 PID 探测，统一走心跳回收；SQLite 保留现有本地 abandoned 恢复。

## 6. 指标与日志

- 子进程每 `--metrics-interval` 秒上报 `get_metrics()`；父进程按规则聚合后原子写入
  `--state-file`：
  - 求和：完成/失败/取消、活跃 worker、重试队列、分组延迟、锁计数、内部重排队；
  - 取 control 快照：pending/running/waiting、队列深度、最老 PENDING、存储健康、事件 lag/死信。

```bash
neotask worker status --state-file .neotask/cluster.json
neotask worker status --state-file .neotask/cluster.json --json
```

存储备份/恢复/迁移使用 `neotask backup` / `restore` / `migrate`；仓库内
`scripts/storage_*.py` 保留为兼容包装。

- 子进程日志写入 `logs/neotask_<date>_w<index>.log`；父进程仍写默认文件，避免多个
  RotatingFileHandler 同时轮转同一文件。
- 状态文件只包含指标与进程信息，不含任务 data。

## 7. SQLite / 事件 / 周期任务边界

- `--workers > 1` 拒绝 SQLite 与 memory；SQLite 单写入者约束不变。
- 持久化事件消费者默认只在 control 运行；如需多消费者分片，后续版本再提供唯一 consumer 命名。
- 周期任务仍使用确定性 slot ID 去重（多进程扫描也不会重复执行同一 slot），当前由 control 独占扫描。
- 沙箱、跨节点认领、分布式租约与控制面不在本部署形态内。

## 8. 故障排查

1. 启动即失败：确认 `--workers` 与存储匹配、Redis 可达、执行器可导入。
2. 状态文件缺失：检查 `--state-file` 路径与子进程日志；supervisor 默认每 5 秒写一次。
3. 停机被拖住：检查 `--shutdown-timeout` 与长任务；`local` 模式不会等待共享积压。
4. 任务重复执行：确认业务幂等；检查是否发生过 worker 崩溃与心跳回收。
5. 指标不更新：确认子进程存活（`worker status` 的 alive/restarts 字段）与 Redis 连接。