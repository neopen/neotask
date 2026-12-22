# NeoTask v2.0 设计文档 — 执行面投递语义（Delivery Semantics）

**基线版本**：v1.13.0（已发布，2026-12-20）
**目标版本**：v2.0.0
**状态**：定稿（2026-12-21，对应执行契约第 12 节冻结与 D1–D11 收口），尚未实现
**范围来源**：[neotask-roadmap.md](./neotask-roadmap.md) 第八节
**关联文档**：[neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节、
[neotask-v1.6-reliable-events-design.md](./neotask-v1.6-reliable-events-design.md)、
[neotask-sandbox-plan.md](./neotask-sandbox-plan.md)

本文档定义 2.0 执行面与 NeoFlow 控制面之间的投递语义。核心结论：

**入站采用“先持久化接收、再 ACK”的事务性收件箱；出站采用“事件存储为源、独立
Delivery State 转发”的事务性发件箱；注册采用“能力 / 资源 / 用量三层报告”。全链路
至少一次，不承诺跨系统 exactly-once；重复由稳定键与 fence 收敛。NeoTask 只负责执行与
报告，任务放置由 NeoFlow 决定。**

本文档已据此确定契约 12.2 的 ACK 时机（2026-12-21 冻结）：**消息只负责把任务交付给执行面，
不承担执行期租约**；长任务不应保持消息未 ACK。修正理由见第四节。

---

## 一、问题与现状

### 1.1 现状

| 能力 | 现状 | 2.0 缺口 |
| :--- | :--- | :--- |
| 任务入站 | 1.x 由宿主直接调用 `submit`；队列是存储内队列（`QueueRepository.push/pop`，`storage/base.py:960`），没有消息 ACK | 没有消费外部消息、没有入站去重与确认语义 |
| 任务提交原子性 | v1.4 起 SQLite / Redis 在单事务内完成“创建任务 + 入队” | 外部消息与本地存储不能同事务，需要收件箱模式 |
| 事件持久化 | v1.6 可选 EventStore，状态与事件同事务，至少一次、消费者位点与死信；默认关闭（`EventStoreConfig.enabled=False`） | 没有外部发布者、没有按目标的投递状态 |
| 事件实时通道 | `EventBus` 进程内尽力而为，队列满可丢弃 | 不能作为 2.0 上报事实来源 |
| 执行互斥 | v1.7.1 Redis 锁 fencing token，`lock_fence` 三后端 CAS 拒绝旧执行者终态写入 | 跨节点执行还需要控制面分配租约或共享锁 |
| 节点注册 | `NodeManager` / `HeartbeatManager` 仅 Redis 模式启用（`api/task_pool.py:243`）；`NodeInfo.metadata` 是自由 dict（`distributed/node.py:57`） | 没有版本化能力/资源 schema，也没有传输无关的注册端口 |
| 故障回收 | `TaskReclaimer` 在无节点视图时跳过超时/孤儿回收（`worker/reclaimer.py:236`） | 2.0 不能依赖本地回收推断节点死亡；需要控制面心跳 |

### 1.2 目标场景

- NeoFlow 通过消息或拉取接口把任务交付给 NeoTask 实例，实例确认接收后由本地引擎执行。
- 实例执行长任务时，消息中间件不因 visibility timeout 重复投递，也不要求执行期续租。
- 实例在任意窗口崩溃，任务与事件要么可恢复，要么可重投；重复不会产生第二个终态。
- NeoTask 把终态与中间态事件可靠上报控制面，控制面按 `task_id` + 状态机幂等推进。
- NeoTask 周期性报告能力、资源与心跳；NeoFlow 据此决定任务放置，NeoTask 不做放置。
- 入站、出站、注册可使用不同通信方式，任一通道故障不拖垮本地执行。

### 1.3 约束

- 控制面归 NeoFlow：DAG、状态推进、任务下发与放置策略不在 NeoTask 内实现。
- 执行面归 NeoTask：拉取/接收任务、执行、本地重试、Checkpoint、等待与恢复。
- 至少一次，不承诺跨系统 exactly-once 副作用；业务 Handler 仍需幂等。
- 1.x 公开结构不变；未启用 2.0 时不增加任何运行时开销。
- 不内置特定 MQ 厂商 SDK；只定义端口与适配器边界。
- 不传输容器 ID、runtime 参数、Socket、挂载路径或宿主凭证。

---

## 二、术语与不变量

### 2.1 术语

| 术语 | 含义 |
| :--- | :--- |
| Inbound / 入站 | NeoFlow → NeoTask 的任务与控制消息 |
| Outbound / 出站 | NeoTask → NeoFlow 的事件与状态上报 |
| Registry / 注册 | NeoTask → NeoFlow 的实例注册、心跳、能力与资源快照 |
| Transactional Inbox | 先把入站任务持久化到本地，再 ACK 消息 |
| Transactional Outbox | 事件与任务状态同事务落库，再由转发器发布 |
| Delivery State | 按目标记录的外部投递状态，独立于本地 EventStore 消费者位点 |
| Claim | 对入站消息的一次接收尝试；只覆盖接收事务，不覆盖执行期 |
| Fence | 单调代次，拒绝旧执行者的终态写入（v1.7.1 `lock_fence`） |
| Capability | 静态能力声明：能执行什么 |
| Resource | 动态资源快照：当前有多少可用 |
| Usage | 事实消耗：这次执行实际用了多少 |
| Staleness | 快照或心跳超过有效期，接收方不得继续据此决策 |

### 2.2 不变量

1. **先持久化，后 ACK**：任务、入队（启用持久化事件时含 `created` 事件）提交成功后才 ACK。
2. **ACK 不等于完成**：ACK 表示执行面已接管任务；完成通过终态事件与控制面状态机体现。
3. **终态唯一**：同一 `task_id` 最多一个终态；状态 CAS + fence 拒绝旧执行者。
4. **事件源唯一**：出站以本地 EventStore 为事实来源；EventBus 不承担可靠上报。
5. **投递状态独立**：外部 Publisher / Delivery State 不复用 EventStore 消费者位点。
6. **顺序按任务**：只保证单任务内事件有序；跨任务不保证全局顺序。
7. **三层分离**：Capability、Resource、Usage 不混用；NeoTask 报告，NeoFlow 决策。
8. **端口隔离**：入站、出站、注册互不阻塞；有界队列与背压，终态事件不得静默丢弃。

---

## 三、三端口模型

### 3.1 端口总览

| 端口 | 方向 | 触发 | 语义 | 故障影响 |
| :--- | :--- | :--- | :--- | :--- |
| `TaskSource` / `TaskConsumer` | NeoFlow → NeoTask | 消息投递或拉取 | 至少一次；收件箱 + ACK | 不接收新任务；在途任务继续 |
| `EventSink` / `EventReporter` | NeoTask → NeoFlow | 事件提交后异步转发 | 至少一次；按目标 Delivery State | 本地继续执行；事件持久待投递 |
| `InstanceRegistry` | NeoTask → NeoFlow | 启动注册 + 周期心跳 | 快照 + TTL；不承诺每条必达 | 本地继续执行；控制面按心跳过期处理 |

Handler 执行、本地重试、Checkpoint、等待与本地取消/暂停仍复用 1.x，不属于跨边界端口。

### 3.2 信封与共享字段

入站与控制消息使用下列信封；出站直接使用第 8 节事件信封，注册直接使用本文档 6.1 节的
注册载荷。三个端口共享 `schema_version` 与 `sent_at` 语义。

| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `message_id` | string | 单条消息唯一；控制消息幂等键 |
| `message_type` | string | `task.submit` / `control.cancel` / `control.pause` / `control.resume` |
| `schema_version` | int | 当前为 `1`；破坏性变更提升 |
| `sent_at` | float | 发送时刻 epoch 秒 |
| `trace_id` | string \| null | 可选链路标识 |
| `partition_key` | string \| null | 建议使用 `task_id`，用于同任务保序 |

任务 JSON、事件信封与沙箱字段沿用执行契约第 6 / 8 / 12.7 节，不在此重复定义。

### 3.3 传输适配器边界

适配器只负责：

- 连接、认证、TLS、序列化与反序列化。
- 至少一次投递、visibility/lease、nack/requeue、死信（若中间件提供）。
- 按 `partition_key` 保序（若中间件支持）。

适配器不负责：任务状态机、重试预算、能力/资源语义、放置决策。核心包不依赖具体 MQ SDK。

### 3.4 状态所有权

- NeoTask 拥有：任务本地状态、入站收件状态、出站 Delivery State、实例本地能力/资源快照。
- NeoFlow 拥有：全局任务状态推进、放置、跨服务重试决策、实例在线判定。
- 两侧都不得假设对方的状态实时一致；以事件 + 状态机 + 幂等键收敛。

---

## 四、入站：任务与控制消息

### 4.1 结论：先持久化，再 ACK

入站不采用“执行完成后再 ACK”。原因：

- 长任务会超过 MQ visibility timeout，执行期续租既复杂又受中间件上限约束。
- NeoTask 本身已有持久队列、重试、Checkpoint、等待与重启恢复；消息只需完成交付。
- “执行完再 ACK”会把 MQ 变成执行租约，重复执行窗口更大。

正确模型是**事务性收件箱**：

```text
receive → validate → persist(task + enqueue [+ created event]) → ACK
                          │
                          └─ 本地 WorkerPool 执行、重试、等待、恢复
```

- 本地提交成功即视为执行面接管；ACK 与执行期解耦。
- 崩溃在提交前：消息重投，重新接收。
- 崩溃在提交后、ACK 前：消息重投，发现任务已存在，直接 ACK，不重复创建。
- 崩溃在执行中：任务由本地存储与恢复机制接管，不需要消息重投。

### 4.2 消息类型与信封

任务消息：

```json
{
  "message_id": "msg_01J...",
  "message_type": "task.submit",
  "schema_version": 1,
  "sent_at": 1790000000.0,
  "partition_key": "TSK2601011200000000abcdef",
  "idempotency_key": null,
  "task": {}
}
```

控制消息：

```json
{
  "message_id": "msg_01J...",
  "message_type": "control.cancel",
  "schema_version": 1,
  "sent_at": 1790000001.0,
  "partition_key": "TSK2601011200000000abcdef",
  "control": {"task_id": "TSK2601011200000000abcdef", "reason": "user_cancelled"}
}
```

- `task` 负载沿用契约第 6 节；`data` 仍为 JSON 字符串。
- 入站幂等键（E7）：信封可选顶层字段 `idempotency_key`（1–255 字符），映射到
  `submit(idempotency_key=...)`；缺省时仅按 `task_id` 查重。
- `control.pause` / `control.resume` 携带 `task_id` 时走任务级暂停/恢复（`paused` 状态 + checkpoint）；
  省略 `task_id` 时仅为实例级（D9），作用于本地拉取与准入。
- 未知 `message_type`：ACK 后告警，不重投；不认识的字段忽略。

### 4.3 接收事务

1. 校验信封与任务字段；非法消息进入入站死信，不落库、不执行。
2. 按 `task_id` / `idempotency_key` 查重。
3. 单事务提交：创建任务、入队、可选写入 `task.created` 持久化事件。
4. 提交成功后 ACK；提交失败（容量、存储不可用）不 ACK，按退避重试，超过上限进死信。
5. 已存在且状态可确认：直接 ACK，不重复创建、不改变状态。

`task_id` 唯一键是入站去重的最终防线；幂等键用于“同键不同参数”冲突检测。

### 4.4 崩溃窗口

| 崩溃点 | 消息行为 | 本地状态 | 结果 |
| :--- | :--- | :--- | :--- |
| 校验后、提交前 | 重投 | 无任务 | 重新接收 |
| 提交中 | 事务回滚或提交；未提交则重投 | 无或完整任务 | 原子，不出现半任务 |
| 提交后、ACK 前 | 重投 | 任务已存在 | 查重后 ACK，不重复创建 |
| 执行中 | 不重投（已 ACK） | PENDING/RUNNING/WAITING | SQLite 恢复本机已退出 RUNNING；Redis 依赖共享队列/心跳；Memory 不承诺 |
| 终态提交中 | 不重投 | 原子终态 + 事件 | 不会出现“状态已变但事件缺失” |
| 终态后、出站前 | 不重投 | 事件在 EventStore | 出站转发器补发 |

Memory 后端只保证进程内；2.0 入站要求 SQLite 或 Redis 作为持久后端。

### 4.5 重复与并发

- 同一条消息重复投递：`task_id` 已存在 → ACK；不产生第二条任务。
- 不同消息并发提交同一 `task_id`：存储唯一键只允许一个成功；失败方按“已存在”处理。
- 同键不同参数：返回幂等冲突，消息 ACK；冲突记录写入审计/指标，不重试。
- 同一任务在本地只允许一个执行者：由任务锁 + fence 保证；旧执行者终态写入被 CAS 拒绝。
- 重复终态不会发生：状态 CAS 先于事件写入，失败方不写事件。

### 4.6 长任务与执行互斥

- 消息 ACK 后，执行期与消息租约无关；长任务不需要续租消息。
- 本地执行互斥沿用 1.7.1：Redis 锁 + fence；Memory 锁只保证进程内。
- 跨节点重复执行的最终防线是 fence；没有共享锁的部署必须由控制面保证同一任务不会
  同时分配给两个节点。
- 控制面重派场景（D11 已收口）：任务在 `data.__helpenx__` 携带 `assignment_id`
  （1–255 字符）与 `assignment_generation`（int ≥ 1，单调递增），两者必须成对出现；NeoTask
  在 2.0 出站事件信封与结果视图中原样回传，控制面拒绝旧代次的结果与事件；本地仍以
  `task_id` 为唯一键，不因代次创建第二条任务。缺省表示无代次约束。
- 重派与原节点恢复可能造成重复执行；业务 Handler 必须幂等，fence / generation 只保证
  旧结果不覆盖新状态。
- 线程/进程执行器只能协作取消；fence 是旧结果不落库的最终保障。

### 4.7 失败分类

| 失败 | 处理 | 是否 ACK |
| :--- | :--- | :--- |
| 信封/字段非法、版本不支持 | 入站死信 | ACK（避免毒消息循环） |
| 容量拒绝、存储暂时不可用 | 退避重试；超限入死信 | 不 ACK |
| 同键不同参数 | 幂等冲突，记录审计 | ACK |
| Handler 抛异常 | 本地按第 9 节重试或转 `failed` | 已 ACK（入站阶段已确认） |
| 等待人工信号 | 本地 `waiting`，释放槽位 | 已 ACK |
| 本地重试排期 | 持久化 `pending` + 延迟队列 | 已 ACK |

原则：业务失败是任务级事件，不是消息 nack；消息级失败只包括“无法交付给执行面”的情况。

### 4.8 控制消息

- `control.cancel`：仅对 `pending` / `running` / `waiting` / `paused` 生效，语义与 `pool.cancel()` 一致；
  终态任务重复投递返回成功并对齐状态，不产生副作用。
- `control.pause` / `control.resume`：携带 `task_id` 时任务进入/退出 `paused`（保存并恢复 checkpoint，
  暂停期间不占 worker，可由 `cancel` 终结）；省略 `task_id` 时为实例级（D9），只影响本地拉取与准入，
  不取消在途任务。针对单任务的控制消息都需要任务存在。
- 幂等键：`message_id`；同一命令重复投递不重复执行。
- 与 `task.submit` 使用同一 `task_id` 作为分区键，保证同任务内顺序。
- 针对单任务的控制消息（`cancel` / `pause` / `resume`）到达时任务尚不存在：有界退避重试（默认最多
  5 次、窗口 60 秒）；超过上限进入控制死信并告警（`CONTROL_UNKNOWN_TASK`），不预写 tombstone，
  避免无界状态。实例级 `pause` / `resume` 不需要任务存在。
- 不支持的控制消息：ACK 后告警（`CONTROL_UNSUPPORTED`），不重投。

### 4.9 背压与死信

- 入站并发与预取有界；达到上限时暂停消费或降低预取，不无界占用内存。
- 入站终止分为死信与审计终止：死信为 `SCHEMA_INVALID` / `UNSUPPORTED_VERSION` /
  `CAPACITY_REJECTED` / `INBOUND_RETRY_EXHAUSTED` / `CONTROL_UNKNOWN_TASK`；
  `IDEMPOTENCY_CONFLICT` 只记录审计，不重放；`CONTROL_UNSUPPORTED` ACK 后告警，不进死信。
- 死信可查询、可重放；重放必须重新走完整校验与去重。

### 4.10 部署模式

| 模式 | 存储 | 入站去重 | 跨节点重复执行 | 节点死亡 |
| :--- | :--- | :--- | :--- | :--- |
| 共享存储 | Redis | 共享唯一键 | 共享锁 + fence | 任务仍在共享队列，控制面重派 |
| 本地存储 | SQLite | 本地唯一键 | 单节点运行；重派需 assignment generation | 由控制面心跳过期后重派 |

2.0 多节点部署要求共享 Redis 或控制面分配租约；SQLite 仅单节点。

---

## 五、出站：事件与状态上报

### 5.1 事实来源

- 事实来源是 v1.6 EventStore：状态与事件同事务提交，带 `event_id` 与全局 `sequence`。
- `EventBus` 仍只做进程内实时通知，不作为上报来源。
- 未启用 EventStore 时，2.0 出站只能尽力而为，不得声称可靠。

### 5.2 Outbox 与 Publisher 分离

v1.6 的“持久化 Outbox”是**本地事件存储 + 本地消费者位点**，不是外部 MQ 发布器。
2.0 必须增加独立的：

- **Publisher**：把已提交事件按目标发布出去。
- **Delivery State**：按 `(target_id, event_id)` 记录投递进度、重试与死信。

不得把 EventStore 的消费者位点当作外部投递位点；两者生命周期与故障语义不同。

```text
terminal commit → EventStore → outbox relay → publish → target ack → ACKED
                                   │
                                   └─ retry / DEAD
```

### 5.3 Delivery State 模型

| 字段 | 说明 |
| :--- | :--- |
| `target_id` | 目标（控制面实例、Webhook、MQ topic） |
| `event_id` | EventStore 事件 ID；与 target 组成唯一键 |
| `task_id` / `sequence` | 关联与排序 |
| `state` | `PENDING` / `INFLIGHT` / `ACKED` / `DEAD` |
| `attempt` | 已尝试次数 |
| `next_retry_at` | 下次重试时刻 |
| `lease_owner` / `lease_expires_at` | 多进程转发租约 |
| `last_error` | 最近一次失败原因（结构化） |
| `created_at` / `updated_at` / `acked_at` | 生命周期 |

唯一键：`(target_id, event_id)`；同一事件对不同目标独立投递。

### 5.4 状态机

```text
PENDING → INFLIGHT → ACKED
   ↑          │
   │          ├─ retryable error → PENDING（退避）
   │          └─ permanent error / max attempts → DEAD
   └─ lease expired / relay crash
```

- 转发器领取任务时写 `INFLIGHT` + 租约；租约过期后可被其他转发器接管。
- 只有目标确认后才写 `ACKED`；确认失败不得提前标记。
- `DEAD` 可查询、可手工重放；重放回到 `PENDING` 并保留原 `event_id`。

### 5.5 重试、死信与重放

- 默认值（D10，可按目标配置）：批量 `batch_max_events = 50`、`batch_max_bytes = 1 MiB`、
  `flush_interval = 1.0s`（达到任一批量或间隔即发送，终态事件可立即刷新）；2.0.0 默认不
  启用压缩，保留 `Content-Encoding: gzip` 协商能力；重试 `base_delay = 1.0s`、指数 ×2、
  `max_delay = 60s`、`max_attempts = 10`、±20% 抖动。
- 可重试：网络错误、超时、HTTP 5xx、429、408、MQ 暂时不可用。
- 不可重试：HTTP 4xx（认证失败、schema 拒绝等），直接 `DEAD` 并告警。
- 死信按目标隔离；一个目标死信不影响其他目标。
- 终态事件不得因队列满被静默丢弃；源已持久化，转发器可滞后但不可丢源。

### 5.6 幂等与顺序

- 接收方按 `event_id` 去重；同一事件重复投递不产生二次副作用。
- 接收方同时按 `task_id` + 状态机推进；重复或乱序事件不得回退状态。
- 同一任务携带单调 `sequence`；接收方发现序号倒退时丢弃并告警。
- 传输无法保序时，接收方以 `sequence` / `event_id` 对齐，不依赖到达顺序。
- 跨任务不保证全局顺序；控制面不得据此推断任务间先后。

### 5.7 事件范围

- 必投：`task.created` / `started` / `completed` / `failed` / `cancelled` / `retry` /
  `status_changed` / `waiting` / `signal_received` / `signal_reverted` / `deleted` /
  `reclaimed`。
- `task.reclaimed`（D6）：2.0 C2 纳入 EventStore 持久化生命周期集合（与任务状态同事务；
  只增不改，未启用 EventStore 的 1.x 行为不变），2.0 列为必投事件。
- 可尽力而为：`checkpointed` / `cost_reported`；成本已随终态事件携带，Checkpoint 属内部状态。
- `progress`：可节流、采样或关闭；不作为可靠上报范围。

### 5.8 沙箱事件

契约 8.5 明确沙箱级事件不进入核心 EventStore（`task_id` 必填）。2.0 处理方式：

- 方案 A（D5 确认）：沙箱伴随组件维护自己的持久化事件流，通过 `EventSource` 端口提供给
  `EventReporter`；核心 EventStore 保持 task-only。
- 方案 B：扩展核心 EventStore 允许 `scope=sandbox/execution` 与可空 `task_id`，需要
  契约升级与三后端迁移。

采用 A（D5 已确认）：不破坏 1.x 事件契约；2.0 在报告层合并多来源，接收方按 `sandbox_id` /
`execution_id` / `lease_generation` 幂等。

### 5.9 多目标与多进程

- 每个目标独立 Delivery State、独立重试与死信；一个目标故障不阻塞其他目标。
- 多进程转发按 `target_id` 分片；每片同一时刻一个租约持有者，避免同任务乱序。
- 同任务事件按 `partition_key=task_id` 分区；不同任务可并行。
- 转发器崩溃后，`INFLIGHT` 租约过期回到 `PENDING`；重复发布由目标按 `event_id` 收敛。
- 租约实现（D7）：复用 1.7.1 Redis 锁原语 + fence，默认 `lease_ttl = 30s`；SQLite 单写入者
  单转发器，Memory 仅用于测试；目标侧按 `event_id` 幂等兜底。

### 5.10 安全

- HTTPS 出站校验证书与主机名；受宿主出口策略约束，防 SSRF。
- 认证凭证按目标最小化，不进入事件负载；不传输容器 ID、挂载路径或宿主凭证。
- 控制面应对上报做鉴权与重放保护；`event_id` 去重窗口覆盖最大重试周期。

---

## 六、注册：能力、资源与心跳

### 6.1 注册与心跳

- 启动时发送全量注册；此后周期心跳（默认间隔 10 秒，资源快照 `ttl_seconds = 30`，可配置）。
- 心跳可携带全量或增量快照；为简单与幂等，建议每轮发送完整的小快照。
- 控制面按 `heartbeat_at` + TTL 判定在线；过期即离线，停止新分配。
- 注册失败不停止本地执行；按退避重试；重连后重新注册全量快照。

### 6.2 Capability

静态能力声明，版本化、命名空间化：

```json
{
  "executors": ["async", "thread", "process"],
  "task_capabilities": ["video_generation"],
  "sandbox_support": {
    "backends": ["oci"],
    "runtime_classes": ["runc"],
    "isolation": ["CONTAINER"]
  }
}
```

- 缺省表示“未声明”，不等于“确定不支持”；NeoFlow 不得自行推断。
- 沙箱策略要求的能力未声明或不支持时 fail-closed。
- 能力变化时重新注册；控制面使旧放置缓存失效。

### 6.3 Resource

动态资源快照，必须带单位、采样时间与有效期：

```json
{
  "sampled_at": 1790000010.0,
  "ttl_seconds": 30,
  "cpu": {"capacity": 8, "available": 6},
  "memory": {"total_mb": 16384, "free_mb": 8192},
  "gpu": [
    {"index": 0, "memory_total_mb": 24576, "memory_free_mb": 18342, "available": true}
  ]
}
```

- `capacity` 是总容量，`available` 是当前可用；两者不可混为一个字段。
- 快照是**建议值**，不是预留；控制面不得把 `available` 当作已锁定资源。
- 超过 TTL 的快照视为未知，不参与放置；不得把过期值当 0 或满额。
- 资源维度使用稳定名称与单位；新增维度可忽略，不破坏旧接收方。

### 6.4 Usage

- 实际消耗随任务结果或执行事件上报：`cost_tracking`、`sandbox_usage`。
- Usage 是事实，不回写为 Resource 可用量；控制面可自行聚合。
- 不把 Usage 混入注册快照，避免把“已用”误读为“可用”。

### 6.5 放置边界

- NeoTask 只报告能力、资源与心跳。
- NeoFlow 决定任务分配到哪个实例；NeoTask 不做跨节点放置。
- 1.9 的单机多进程仍由本地共享队列与 worker 竞争，不引入放置决策。

### 6.6 失败与陈旧

| 场景 | 行为 |
| :--- | :--- |
| 注册接口不可用 | 本地继续执行；退避重试；控制面按心跳过期处理 |
| 心跳丢失 | 控制面标记离线；停止新分配；重连后全量注册 |
| 资源快照过期 | 控制面不得据此放置；等待下一轮心跳 |
| 能力变化 | 重新注册；旧放置缓存失效 |
| 未知字段 | 忽略；不因未知能力/资源拒绝实例 |

### 6.7 sandbox_support

- 在注册端口上报 backend、runtime class、隔离等级、各维度模式与资源上限。
- 未声明或不支持的维度按 fail-closed；不由提交方推断。
- 详细字段与沙箱组件 1.0 契约一致，见执行契约 12.7 节。

---

## 七、跨端口一致性与故障矩阵

### 7.1 故障矩阵

| 故障 | 入站 | 出站 | 注册 | 本地执行 |
| :--- | :--- | :--- | :--- | :--- |
| MQ / 通道断连 | 暂停接收；在途继续 | 视传输而定 | 视传输而定 | 继续 |
| EventStore 不可用 | 无法原子落库 → 不 ACK | 无法产生新事件 | 不涉及 | 状态迁移一起失败 |
| 控制面不可用 | 可继续消费或暂停 | 持久待投递、退避 | 心跳失败 | 继续 |
| 目标返回 5xx | 不涉及 | 退避重试 | 退避重试 | 继续 |
| 目标返回 4xx | 不涉及 | 进死信、告警 | 进死信、告警 | 继续 |
| 进程崩溃 | 已接收任务恢复；未接收重投 | INFLIGHT 租约过期重试 | 心跳过期 | 恢复 |
| 节点死亡 | 控制面心跳过期后重派 | 事件在共享存储则可续发 | 标记离线 | 终止 |

### 7.2 重复与丢失边界

| 数据 | 可能重复 | 允许丢失 | 不得丢失 |
| :--- | :--- | :--- | :--- |
| 入站任务消息 | 是 | 校验/提交前可丢（未接管） | 已提交任务 |
| 任务终态 | 否（CAS + fence） | 否 | 是 |
| 生命周期事件 | 是（至少一次） | 未启用 EventStore 时可能 | 启用后不得丢 |
| 进度事件 | 是 | 是（可采样） | 否 |
| 注册心跳 | 是 | 是（下一次覆盖） | 能力变更需最终可见 |
| 资源快照 | 是 | 是（按 TTL） | 否 |

### 7.3 混合传输

- 三个端口可使用不同传输；不要求同一中间件。
- 端到端状态以 `task_id` + 状态机为准，不以消息到达顺序为准。
- 同一任务的事件必须可排序；跨端口只通过稳定标识关联。
- 入站与控制消息共用端口时，控制消息优先处理，但不得绕过状态机校验。

### 7.4 端口降级

- 入站不可用：不接收新任务；在途任务、等待任务、重试任务继续。
- 出站不可用：本地继续执行；事件在 EventStore 持久待投递。
- 注册不可用：本地继续执行；控制面按心跳过期停止新分配。
- 任一端口恢复后按各自位点/租约续传，不要求其他端口重启。

---

## 八、本地状态与存储

### 8.1 新增仓储端口

建议新增两个端口，具体命名以实现为准：

| 端口 | 职责 | 后端 |
| :--- | :--- | :--- |
| `OutboundDeliveryRepository` | 按 `(target_id, event_id)` 保存 Delivery State、租约、重试与死信 | Memory / SQLite / Redis |
| `InboundReceiptRepository`（可选） | 当传输不提供幂等/租约时，保存入站收件与 ACK 状态 | SQLite / Redis |

- 传输自带消费者组/位点时，入站收件状态可由适配器管理，核心不重复建表。
- 出站 Delivery State 必须由核心持久化，不能依赖进程内队列。

### 8.2 原子性与事务边界

- 入站：任务 + 入队 + `created` 事件同事务；提交成功后才 ACK。
- 出站：事件已由 v1.6 与状态同事务落库；Delivery State 在转发时幂等创建，不与任务事务绑定。
- 不得出现“任务已提交但 `created` 事件缺失”或“事件已发布但本地未提交”。

### 8.3 三后端

- SQLite：Delivery State 建表与索引；启动自动补列；单写入者。
- Redis：独立键族 + Lua 原子更新；按目标分片；租约与 fence 复用现有锁原语。
- Memory：只用于测试与单进程；重启不恢复 Delivery State。

### 8.4 保留与清理

- `ACKED` 记录保留到去重窗口结束，再按 TTL 清理；窗口必须覆盖最大重试周期。
- `DEAD` 记录保留更长，支持查询、重放与人工处理。
- 清理不得删除 `PENDING` / `INFLIGHT`；租约过期的 `INFLIGHT` 先回 `PENDING`。
- 所有队列与表有界；容量不足时背压或拒绝，不静默丢弃。

---

## 九、可观测性

| 端口 | 指标 |
| :--- | :--- |
| 入站 | lag、receive 数、persist 延迟、ack 延迟、查重命中、死信数、按原因分类 |
| 出站 | 每目标 pending / inflight / retry / dead、发布延迟、目标错误码、事件 lag |
| 注册 | 心跳年龄、注册失败数、资源快照陈旧度、能力变更次数 |
| 通用 | 端口错误率、重试次数、fence 拒绝、旧执行者写入丢弃 |

日志要求：结构化、带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id`；
不记录凭证与宿主路径；同一错误降噪，避免重试风暴刷屏。

实现落点（2026-12-22）：`flow/metrics.py`（`LatencyMeter` + Prometheus 渲染）与
`FlowIntegration.collect_metrics()` / `render_metrics()`；各组件 `metrics_snapshot()` 暴露上表指标
（含入站 persist/ack 延迟、按原因拒绝/死信、出站每目标状态与 lag、注册心跳/资源年龄与能力变更、
执行协调活动/过期租约 gauge）。结构化日志统一使用 `neotask.common.logger.log_with_context`，
出站按批次告警、死信单次告警。

---

## 十、兼容与版本

- 1.x 公开结构不变；2.0 作为可选依赖，未启用时零行为变化。
- 消息与快照带 `schema_version`；新增字段可选，接收方忽略未知字段。
- 破坏性变更提升版本，并至少兼容一个 minor。
- 契约第 12 节已冻结（2026-12-21）；本文档与契约冲突时，以契约为准并回写本文档。
- 不引入跨系统事务；不承诺 exactly-once。

---

## 十一、测试计划

### 单元

- 入站：收件事务、查重、幂等冲突、容量拒绝、死信分类、控制消息状态约束。
- 出站：Delivery State 状态机、租约过期、退避序列、4xx/5xx 分类、按目标隔离。
- 注册：能力/资源 schema、TTL/陈旧、未知字段容忍、快照合并。

### 集成

- Redis Stream 入站：正常消费、重复投递、ACK 前崩溃、长任务不占消息租约。
- 共享 Redis 多进程：唯一键、任务锁 + fence、旧执行者终态拒绝。
- HTTPS 出站：2xx / 4xx / 5xx / 超时 / 证书失败 / 重复事件。
- 混沌与降级：提交前/后与发布/ACK 崩溃窗口、Broker 断连、单端口故障降级矩阵。
- 性能：未启用 2.0 时零导入/零组件；入站积压与出站批量排空。

实现落点：`tests/unit/test_flow_webhook_adapter.py`（HTTPS 状态/超时/TLS/SSRF/凭证）、
`tests/unit/test_flow_observability.py`、`tests/integration/test_flow_resilience.py`（混沌与四端口降级）、
`tests/integration/test_flow_performance.py`、`tests/integration/test_flow_neoflow_e2e.py`、
`tests/integration/test_flow_redis_delivery.py`。
- 注册：注册失败重试、心跳过期、能力变更、资源快照过期。
- 混合传输：入站 MQ + 出站 HTTPS + 注册 HTTP，单端口故障不影响其他端口。

### 混沌

- Broker 断连/重启、Redis 重启/键驱逐、网络分区、时钟偏移。
- 在入站提交前/后、出站发布前/后、目标 ACK 前/后强制终止进程。
- 控制面长时间不可用后恢复，验证事件不丢、重复可收敛。

### 性能

- 未启用 2.0：1.x 路径零额外开销。
- 入站：ACK 与本地提交的每任务增量；批量预取与背压。
- 出站：批量发布、每事件开销、积压排空；按目标并发。
- 方法：同机、同参数、交错多轮 A/B，记录中位数与波动区间。

---

## 十二、验收标准

- 任意崩溃窗口下，已提交任务不丢、未提交任务可重投；重复消息不产生第二条任务。
- 同一任务最多一个终态；旧 fence 的终态写入被拒绝。
- 长任务不依赖消息 visibility timeout，ACK 后执行不受消息租约影响。
- 启用 EventStore 时，终态事件在进程崩溃后可重放并上报；重复发布由目标按 `event_id` 收敛。
- 目标 4xx 进死信、5xx 重试；一个目标故障不影响其他目标。
- 沙箱事件按方案 A（D5）不进入核心 EventStore，由伴随组件持久化并在报告层合并；若改用
  方案 B，需同步升级契约与存储迁移。
- 资源快照过期不得用于放置；能力/资源/用量三层不混用。
- 三个端口可用不同传输；单端口故障不拖垮本地执行。
- 未启用 2.0 时 1.x 全量测试与性能无回退。

---

## 十三、实施拆分

| 阶段 | 内容 | 依赖 |
| :--- | :--- | :--- |
| S0 | 契约定稿、消息/注册 schema、端口接口与 no-op 实现 | 本文档 |
| S1 | 出站 Delivery State + outbox relay + HTTPS 适配 + 死信 | EventStore |
| S2 | 入站收件 + 查重 + ACK + Redis Stream 适配 | v1.4 原子提交 |
| S3 | 控制消息 cancel / pause / resume 与幂等 | S2 |
| S4 | InstanceRegistry + 能力/资源/Usage + sandbox_support | 注册端口 |
| S5 | 混合传输、混沌、安全、文档与示例 | S1–S4 |

建议先 S1 后 S2：出站只依赖既有 EventStore，风险低且能先打通控制面可见性；入站再接管任务交付。

---

## 十四、已确认决策（D1–D11，2026-12-21 收口）

与 [neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节和
[neotask-v2.0-plan.md](./neotask-v2.0-plan.md) 第 8 节保持一致：

1. **D1 ACK 时机**：先持久化接收（任务 + 入队 [+ `created` 事件]）再 ACK；ACK 不等于完成，
   执行期不占消息租约。
2. **D2 入站首个适配器**：Redis Stream 优先（消费组 + PEL + XACK）；端口保持传输无关，
   不绑定 MQ SDK。
3. **D3 出站首个适配器**：HTTPS webhook 优先；TLS 证书/主机名校验、防 SSRF、凭证不入载荷。
4. **D4 控制消息早到**：有界退避重试（默认最多 5 次、窗口 60 秒）+ 控制死信
   （`CONTROL_UNKNOWN_TASK`），不预写 tombstone。
5. **D5 沙箱事件持久化**：方案 A —— `neotask-sandbox` 独立持久化事件流经 `EventSource`
   并入 `EventReporter`；核心 EventStore 保持 task-only。
6. **D6 `task.reclaimed` 持久化**：纳入 2.0 C2 的 EventStore 生命周期集合（只增不改；未启用
   EventStore 的 1.x 行为不变）。
7. **D7 多进程转发租约**：按 `target_id` 分片，复用 1.7.1 Redis 锁原语 + fence，默认
   `lease_ttl = 30s`；目标侧按 `event_id` 幂等兜底；SQLite 单写入者单转发器。
8. **D8 多节点部署要求**：多节点共享执行要求共享 Redis；SQLite 明确仅支持单节点（同一存储
   只对应一个执行节点，重派依赖 `assignment_generation`）；Memory 仅进程内/测试。
9. **D9 `pause` 作用域（2026-12-22 更新）**：支持任务级与实例级。携带 `task_id` 时任务进入
   `paused`（保存/复用 checkpoint、中断执行，可被 `cancel`），`resume` 从最近 checkpoint 恢复为
   `pending` 重新入队；省略 `task_id` 时仍为实例级队列暂停/恢复。
10. **D10 批量与压缩**：默认 `batch_max_events = 50`、`batch_max_bytes = 1 MiB`、
    `flush_interval = 1.0s`；2.0.0 默认不压缩（保留 `Content-Encoding: gzip` 协商）；
    重试 `base_delay = 1.0s`、×2、`max_delay = 60s`、`max_attempts = 10`、±20% 抖动。
11. **D11 assignment generation**：`data.__helpenx__.assignment_id`（1–255 字符）与
    `assignment_generation`（int ≥ 1）成对出现；NeoTask 在 2.0 出站事件信封与结果视图原样
    回传，控制面拒绝旧代次；本地仍按 `task_id` 唯一。

---

## 十五、非目标

- DAG 拆解、条件分支、状态推进、任务下发与放置策略。
- 跨系统事务、exactly-once 副作用承诺。
- 内置特定 MQ 厂商 SDK 或云沙箱 SDK。
- 未在 4.8 定义的控制指令；远程控制仍需鉴权与传输安全。
- 多租户治理、租户配额与跨节点消费者组（后续版本再评估）。

---

## 十六、与既有文档的关系

- 执行契约第 12 节：三端口与信封的稳定边界；本文档细化投递状态机与故障矩阵。
- v1.6 可靠事件设计：EventStore 是本文档出站的事实来源；Delivery State 与其消费者位点分离。
- v1.7.1 锁加固：fence 用于拒绝旧执行者终态写入；本文档不重复定义锁语义。
- 沙箱 1.0 计划：sandbox 事件由伴随组件持久化；`sandbox_support` 在注册端口上报。
- 路线图第八节：2.0 仍只做执行面接入，控制面职责归 NeoFlow。

契约与本文档冲突时，以契约定稿为准，并回写本文档。
