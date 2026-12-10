# NeoTask v1.8.0 锁可靠性加固实施计划（候选并行子项）

> 状态：P0/P1/P2 已实现（未发布）
> 版本归属：候选 v1.8 并行子项，是否独立成 patch / minor 由发布时确认
> 范围来源：2026-12-06 用户反馈与代码审计
> 关联文档：[neotask-roadmap.md](./neotask-roadmap.md)、[neotask-execution-contract.md](./neotask-execution-contract.md)

## 0. 实施进度（2026-12-10）

- P0 已完成：`LockCapabilities` 能力声明；内存锁 worker 路径按 `ttl=None`
  持有至 release 且不启动 WatchDog；Redis `extend_status` 区分缺失（-1）与
  持有者变化（0）；瞬时异常在剩余 TTL 预算内退避重试；租约 `lost_event`；
  worker 锁丢失中止执行并按 `lock_lost` / `lock_lost_uncertain` 失败。
- P1 已完成：Redis 端 fencing token——锁值改为 `{owner}:{fence}`，fence 由全局
  `INCR neotask:lock-fence` 生成（计数器刻意放在 `lock:` 前缀之外，避免
  `scan_locks` / 清理误删）；`TaskLock.get_fence()` 暴露当前锁 fence，
  仅 `capabilities.fencing` 为真时由 worker 读取。
- P1 持久化防护：`Task.lock_fence` 字段随迁移新增；`start_task` 写入 fence，
  `complete_task` / `fail_task` / `prepare_retry` 把执行者持有的 fence 作为
  CAS 条件（`expected_fence`），内存 / SQLite / Redis 三后端统一校验，存储值为
  NULL（历史行或内存锁）时放行；不匹配则丢弃写入并记录 `stale_fence`。
- 测试：新增 `tests/unit/test_lock_fencing.py`（模型序列化、三后端 CAS、
  RedisLock fence、生命周期 stale 拒绝）与 worker fence 透传用例；
  全量 `pytest tests/` 1552 passed / 21 skipped。
- P2 已完成：`LockMetrics` 挂在锁实例上，统计续期失败（`transient` /
  `missing` / `mismatch`）、`regrab`、`lost` / `lost_uncertain` 与
  `stale_fence` 丢弃；`pool.get_metrics()["lock_metrics"]` 暴露快照，
  Prometheus 导出 `neotask_lock_*` counter。
- P2 日志与失败原因：看门狗首次续期失败按 warning 记录 task_id、key 与剩余
  TTL，后续失败降为 debug；锁丢失 error 只记一次。`lock_lost` /
  `lock_lost_uncertain` 随 `prepare_retry` / `fail_task` 写入
  `failure_reason` 并进入死信 metadata；`stale_fence` 只进日志/指标，
  不覆盖新执行者的任务记录。
- 测试：新增 `tests/unit/test_lock_observability.py`（计数器、日志降噪、
  失败原因、Prometheus 导出）与 worker stale fence 丢弃用例；
  全量单测 1142 passed / 19 skipped。
- 故障演练：新增 `scripts/lock_failure_drill.py`，模拟键驱逐（自动重取）与
  持有者接管（判定丢失、不重取），并核对计数器落点；本机 DB 13 验证通过。
- 未完成：CI 3.10 / 3.13 与全量集成 / Redis 分布式套件需在推送后确认。

本计划只加固现有进程内 / Redis 任务锁的续期、丢失处理与提交防护，不新增跨节点任务认领、
消费者组或控制面能力，不改变 NeoTask 单节点执行边界。

## 1. 现状与问题

### 1.1 WatchDog 续期失败直接放弃

- `WatchDog._watchdog_loop` 在 `extend()` 返回 `False` 时立即停止续期
  （`src/neotask/lock/watchdog.py`）。
- Redis `LUA_EXTEND` 对“键已过期/不存在”和“owner 不匹配”都返回 `0`，
  无法区分安全重取与已被他人接管。
- 瞬时异常只会在下一个续期周期（TTL × 0.3，默认 9s）重试；若异常持续，锁可能
  在两次重试之间过期，且没有剩余 TTL 预算控制。

### 1.2 Worker 不感知锁丢失

- `WorkerPool._execute_task` 获取锁并启动 WatchDog 后，执行期间不再检查锁状态
  （`src/neotask/worker/pool.py`）。
- `WatchDog.is_running()` 在 `src/` 中只有定义、没有调用方。
- 锁丢失后执行器继续运行，直到正常完成或超时；另一个执行者可能已接管同一任务，
  存在重复执行与旧结果覆盖新状态的风险。

### 1.3 内存锁也启动 WatchDog

- `TaskPoolConfig.lock_type` 默认是 `"memory"`；`WorkerPool` 对任何锁管理器都会
  获取锁并启动 WatchDog。
- 内存锁只在本进程生效，无法跨进程提供保护；当前实现仍按 TTL 过期，且每个任务
  额外创建一个续期协程与计时器，属于无效开销。
- 若直接去掉 WatchDog 而不调整内存锁语义，长任务可能在 30s 后丢失进程内锁，
  因此必须先明确内存锁的租约语义，再移除续期。

## 2. 目标与非目标

### 目标

1. 锁丢失必须可见：worker 不能静默继续执行；任务以明确原因失败/重试。
2. 瞬时续期错误在剩余 TTL 内获得宽限与快速重试，而不是等下一个完整周期。
3. 只有“键已过期且无人持有”才允许安全重取；owner 不匹配绝不重取。
4. 内存锁模式不启动 WatchDog，并消除每任务续期协程开销。
5. 为 Redis 锁引入 fencing token，拒绝旧执行者的终态写入（P1）。

### 非目标

- 不承诺没有 fencing 时的 exactly-once 副作用；锁续期本身只是概率性防护。
- 不新增跨节点任务认领、消费者组、远程控制面或分布式调度。
- 不改变公开 Python API 的调用方式；仅新增能力查询与失败原因。
- 不引入新的 Python 运行时依赖。

## 3. 锁能力模型

在 `TaskLock` 上新增能力声明，调用方按能力决定是否续期与如何收尾：

| 能力 | MemoryLock | RedisLock |
| :--- | :--- | :--- |
| `renewable` | False | True |
| `fencing` | False | P1 起 True |
| 租约过期 | worker 路径按“持有至 release”处理 | TTL |
| 跨进程保护 | 否 | 是 |

建议接口：

```python
@dataclass(frozen=True)
class LockCapabilities:
    renewable: bool
    fencing: bool
    cross_process: bool

class TaskLock(ABC):
    @property
    def capabilities(self) -> LockCapabilities: ...
```

- `WorkerPool`：仅当 `capabilities.renewable` 为真时创建 `WatchDog`。
- `LockManager(auto_extend=True)`：对不可续期锁忽略续期并记录 debug，不创建空协程。
- 公共 `pool.lock(ttl=..., auto_extend=True)` 行为保持不变；内存锁可显式选择
  `ttl=None` 表示“持有至 release”。

## 4. 内存锁语义

推荐方案：**保留进程内锁，worker 路径使用不自动过期的租约**。

- `MemoryLock.acquire(key, ttl=None)`：不设置自动过期时间，只有显式 release 才释放；
  `cleanup_stale_locks()` 仍可按创建时间清理异常残留。
- 现有 `acquire(key, ttl=30)` 的自动过期语义保留，供普通公共锁调用方使用。
- worker 对不可续期锁使用 `ttl=None`，因此无需 WatchDog，也不会因长任务过期。
- 备选方案（不推荐）：内存模式完全跳过锁获取。实现更简单，但会放弃进程内重复执行
  防护，且与现有锁语义不一致，需要额外证明 `PENDING → RUNNING` 已覆盖所有竞态。

行为影响：内存锁的 worker 路径不再有 30s 过期；`get_lock_info()` 对无过期锁返回
`expire_at=None` / `ttl_remaining=None`，文档需同步。

## 5. 续期状态机与宽限策略

```text
HELD -> RENEWING -> HELD
              |-> GRACE -> HELD
              |-> LOST
              |-> LOST_UNCERTAIN
```

- **续期成功**：回到 `HELD`。
- **瞬时异常**：进入 `GRACE`，在剩余 TTL 预算内按 0.5s / 1s / 2s 退避重试；
  每次重试前检查 `remaining_ttl > safety_margin`，预算耗尽则 `LOST_UNCERTAIN`。
- **extend 返回“键缺失”**：允许用同一 owner 做一次 `SET NX` 安全重取；
  成功则回到 `HELD` 并记录 `lock_regrab_total`；失败则 `LOST`。
- **extend 返回“owner 不匹配”**：直接 `LOST`，禁止重取。
- **LOST / LOST_UNCERTAIN**：设置 `lost_event`，停止续期循环；不再重试。

Redis Lua 调整：`LUA_EXTEND` 返回 `1` 续期成功、`0` owner 不匹配、`-1` 键缺失。
公共 `extend()` 仍返回 bool；新增内部 `extend_status()` 或私有结果枚举供 WatchDog 使用。

## 6. Worker 集成

- WatchDog 暴露租约句柄：

```python
lease = await watchdog.start(key, ttl)
# lease.lost_event: asyncio.Event
# lease.state: HELD / LOST / LOST_UNCERTAIN / RELEASED
```

- 执行器以 `asyncio.Task` 方式运行，与 `lease.lost_event.wait()` 竞速：
  - 正常完成：检查租约仍有效后再写终态。
  - 锁丢失：取消执行任务，任务以 `lock_lost` 原因失败并进入现有重试策略；
    不写结果、不发 completed 事件。
- 线程 / 进程执行器只能协作式取消；fencing 是最终正确性保障，P1 前必须文档标注
  “锁丢失后可能已产生副作用，重试需业务幂等”。
- release 继续使用 token 校验，绝不释放他人的锁；锁丢失时不再调用 release。
- 锁竞争重排逻辑（`LOCK_CONTENTION_*`）保持不变。

## 7. Fencing token（P1）

- 已实现：Redis 锁值改为 `{owner}:{fence}`，`fence` 由全局
  `INCR neotask:lock-fence` 生成，单调递增且不受单锁清理影响；
  `INCR` 与 `SET NX` 合并为单个 Lua 脚本，获取锁只需一次往返。
- `start_task` 时把 `fence` 写入任务记录；`complete_task` / `fail_task` /
  `prepare_retry` 的 CAS 同时校验 `status` 与 `lock_fence`。
- 旧 fence 的终态写入被丢弃，worker 记录 `stale_fence`（不新增公开事件类型）；
  状态 CAS 与 fence 拒绝在日志中区分。
- 三后端新增可选字段 `lock_fence`：Memory 直接存储、SQLite 自动补列、Redis 字段扩展；
  旧行读出为 `None`，行为与当前一致。
- 对外线协议不新增必填字段；仅在 `docs/neotask-execution-contract.md` 标注内部语义。

## 8. 指标、日志与失败原因

- 指标：`lock_renew_fail_total{reason=transient|missing|mismatch}`、
  `lock_regrab_total`、`lock_lost_total`、`lock_lost_uncertain_total`、
  `lock_stale_fence_total`（快照键 `renew_fail` / `regrab_total` /
  `lost_total` / `lost_uncertain_total` / `stale_fence_total`）。
- 日志：首次失败 warning 带 task_id、key、剩余 TTL；丢失后 error 一次，避免刷屏。
- 失败原因：`lock_lost` / `lock_lost_uncertain` 随 `prepare_retry` /
  `fail_task` 进入 `failure_reason` 与死信 metadata；`stale_fence` 因写入本身
  被 CAS 拒绝，只进入日志、指标与执行者侧丢弃统计，不覆盖任务记录。
  不新增公开事件类型。

## 9. 测试矩阵

### 单元

- `extend_status` 的 `1 / 0 / -1` 映射；`extend()` bool 兼容。
- 瞬时异常退避序列与 TTL 预算耗尽。
- 键缺失重取成功 / 重取失败；owner 不匹配绝不重取。
- 内存锁 `ttl=None` 不自动过期；普通 `ttl=30` 语义不变。
- 不可续期锁不创建 WatchDog 任务。

### 集成

- Redis 锁丢失：worker 在有限时间内取消执行，任务 `failed/lock_lost`，无 completed 事件，
  不写结果；另一执行者可继续持有锁。
- 两个执行者并发：旧执行者无法完成，新执行者正常收尾。
- Redis 重启 / 键被驱逐 / 续期异常注入：宽限策略生效或明确失败。
- 内存锁模式长任务（> 原 TTL）无重复执行，且无额外续期协程。
- SQLite / Memory / Redis 三后端终态字段与重试路径不回退。

### 性能

- 内存模式每任务开销：WatchDog 协程数从 1/task 降为 0，基准对比提交吞吐与 CPU。
- Redis 续期路径：正常情况下续期间隔与开销不变；失败路径只在异常时增加重试。
- 使用交错多轮 A/B，单轮波动按现有基准口径处理。

## 10. 分阶段交付

### P0：能力模型与内存锁免 WatchDog

- `LockCapabilities` + worker 条件续期 + 内存锁无过期租约。
- WatchDog 区分 missing / mismatch；瞬时异常宽限重试；`lost_event`。
- worker 锁丢失中止与 `lock_lost` 失败原因。
- 单元 + 集成 + 内存模式性能测试。

### P1：fencing token

- Redis 锁单调 fence、任务字段与三后端持久化、终态 CAS 校验。
- 旧 fence 拒绝写入的单元 / 集成 / 故障注入测试。

### P2：可观测与文档

- 指标、日志、失败原因文档；执行契约补充内部语义。
- 示例或故障演练脚本（Redis 断连/键驱逐）仅在 `scripts/` 提供，不进入 `examples/`。

## 11. 验收标准

- [x] 内存锁模式不再创建 WatchDog，长任务不因租约过期重复执行。
- [x] Redis 锁丢失后 worker 在有限时间内停止，任务状态与失败原因明确，无旧结果写入。
- [x] 瞬时续期错误可在剩余 TTL 内恢复；预算耗尽时明确失败，不无限重试。
- [x] owner 不匹配时绝不重取；键缺失场景重取有指标与测试覆盖。
- [x] P1 后旧 fence 的终态写入被拒绝；三后端旧数据兼容。
- [x] Memory / SQLite / Redis 全量测试无回退（本地 1552 passed / 21 skipped）。
- [x] 锁指标、日志降噪与失败原因取值按第 8 节落地。
- [ ] CI 3.10 / 3.13 通过（推送后确认）。
- [x] 文档明确“锁丢失后业务需幂等”的边界，不承诺无 fencing 的 exactly-once。

## 12. 待确认决策

1. 版本归属：作为 v1.8 并行子项，还是独立 patch / minor（版本号由用户确认）。
2. `lock_lost` 是否消耗重试预算：建议消耗，避免持续争抢；需确认业务侧口径。
3. 内存模式是否保留锁获取：建议保留但改为不自动过期；若选择完全跳过锁，需要额外
   竞态证明。
4. fence 生成方式：每任务 Redis `INCR`，还是复用现有 owner token + 本地单调计数。
