# NeoTask v2.0 × NeoFlow 联调说明（Redis Streams 适配器）

> 状态：2026-12-22 已通过真实 NeoFlow 0.3 控制面 + Redis Streams + SQLite 执行面联调（任务成功闭环、取消控制、Lease 续期、Checkpoint 上报、Inventory 上报、任务级暂停/恢复）；HTTPS webhook 适配器/多目标与 C6 可观测性/混沌/性能已实现并通过单元/集成测试。
> 线协议以 Shared Contracts 0.4.0 与 NeoFlow `internal/protocol` 为准；契约入口见
> [neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节。
> 升级、安全边界与回退说明见 [v2.0 升级指南](./neotask-v2.0-upgrade-guide.md)。

## 1. 组件与消息映射

`FlowIntegration` 根据 `FlowConfig` 创建并编排四个运行组件：

| 运行组件 | 端口 | 作用 |
| :--- | :--- | :--- |
| `TaskConsumer`（`flow/inbound/consumer.py`） | `TaskSource` | 消费授权派发与控制命令，提交/暂停/恢复/取消本地任务并回写确认 |
| `EventReporter`（`flow/outbound/reporter.py`） | `EventSink` + `EventSource` | 扫描 EventStore，按 Delivery State 至少一次转发终态/进度事件 |
| `RegistryReporter`（`flow/registry.py`） | `InstanceRegistry` | 启动注册 + 周期心跳，停机发送 `draining` / `stopped` |
| `ExecutionReporter`（`flow/execution.py`） | `ExecutionChannel` | Lease 续期、Checkpoint 上报、Inventory 上报与定向响应处理 |

NeoFlow 侧（Redis Stream 键 `{prefix}:{environment}:{topic}`）：

| 方向 | 主题 | 消息类型 | 映射 |
| :--- | :--- | :--- | :--- |
| NeoFlow → NeoTask | `out:execution.assign.<worker_instance_id>` | `execution.assign` | 解析 `assignment-dispatch`，校验目标/租约/接受截止/能力/沙箱后映射为 `TaskPool.submit_async` |
| NeoTask → NeoFlow | `in:execution.assignment` | `execution.assignment.accepted` / `rejected` | 提交成功后回写 ACCEPTED；校验或提交拒绝时按拒绝码回写 REJECTED |
| NeoFlow → NeoTask | `out:execution.control.<worker_instance_id>` | `execution.cancel` / `pause` / `resume` | `cancel` 校验授权代次后调用 `cancel_async`；`pause` / `resume` 校验代次后调用 `pause_task_async` / `resume_task_async`，持久化 `PAUSED` 并从检查点恢复 |
| NeoTask → NeoFlow | `in:execution.control` | `control.acknowledgement` / `control.result` | 控制执行后回写 ACK 与 `COMPLETED` / `NOT_APPLICABLE` / `REJECTED` |
| NeoTask → NeoFlow | `in:execution.lease.renewal` | `execution.lease.renewal` | 在授权租约有效期 2/3 处发起续期，同一 `renewal_id` 重试使用新信封 `message_id` |
| NeoFlow → NeoTask | `out:execution.lease.renew.<worker_instance_id>` | `execution.lease.renew` | 续期响应（授权租约或错误载荷），更新本地租约到期时间或标记过期 |
| NeoTask → NeoFlow | `in:execution.checkpoint` | `execution.checkpoint.persisted` | 上报已保存的检查点版本，`message_id` 作为 `report_id` |
| NeoFlow → NeoTask | `out:execution.checkpoint.acknowledgement.<worker_instance_id>` | `execution.checkpoint.acknowledged` | 确认检查点上报，推进已上报版本 |
| NeoTask → NeoFlow | `in:runtime.inventory` | `execution.inventory.reported` | 启动后立即并周期上报执行清单（含 PENDING/RUNNING/WAITING/PAUSED 与窗口内终态） |
| NeoTask → NeoFlow | `in:execution.result` | `execution.succeeded` / `execution.failed` | `task.completed` / `failed` / `cancelled` 事件映射为 `execution-result` |
| NeoTask → NeoFlow | `in:execution.progress` | `execution.progress` | `task.progress` 事件映射为进度载荷（需 `__helpenx__.execution_id`） |
| NeoTask → NeoFlow | `in:runtime.register` | `runtime.register` | 启动注册，携带能力声明（`capabilities`）与运行时版本 |
| NeoTask → NeoFlow | `in:runtime.heartbeat` | `runtime.heartbeat` | 周期心跳；首轮注册后立即补发一次心跳缩短可调度等待 |

事件出站信封的 `message_id` 形如 `{worker_instance_id}:{neotask_instance_id}:{event_id}`：
`event_id` 只在单个 NeoTask 存储内全局唯一，NeoFlow Inbox 按 `message_id` 全局去重，
因此必须带生产者身份，避免不同实例的同序号事件互相吞掉。

## 2. 入站语义

- 授权派发必须同时通过：目标匹配、租约 `ACTIVE` 且未过期、`accept_deadline_at` 未过期、
  能力与 `task_type` 匹配、`task_input` 未占用保留键；沙箱策略当前 fail-closed 拒绝。
- 任务输入映射到任务 `data`，平台字段与代次写入 `data.__helpenx__`：
  `execution_id`、`assignment_id`、`assignment_generation`、`fencing_token`、`lease_id`、
  `workflow_id`、`workflow_run_id`、`node_id`、`timeout_ms` 等，出站事件与结果视图原样回传。
- 重复派发按 `task_id` / `idempotency_key` 幂等收敛并重复确认 ACCEPTED；同键不同参数按
  `IDEMPOTENCY_CONFLICT` 拒绝。容量不足退避重试，超过次数后以 `CAPACITY_EXCEEDED` 拒绝并死信。
- 控制命令按 `assignment_id + fencing_token` 校验本地代次；未知任务、代次不匹配、过期命令
  分别拒绝。已终态任务的取消/暂停/恢复返回 `NOT_APPLICABLE`；重复暂停返回 `COMPLETED`。
- 任务级暂停将任务持久化为 `PAUSED`，确保存在可恢复检查点并中断当前执行；恢复时注入最近检查点、
  恢复为 `PENDING` 并以内部高优先级重新入队。省略 `task_id` 的通用 `control.pause` / `resume`
  仍为实例级队列暂停/恢复。
- 入站同时兼容通用 C1 信封（`task.submit` / `control.cancel` / `control.pause` / `control.resume`，
  其中 `control.pause` / `control.resume` 携带 `task_id` 时走任务级语义）。

## 3. 出站与 Delivery State

- Delivery State 按 `(target_id, event_id)` 独立存储，状态为
  `pending / inflight / acked / dead`；`EventReporter` 用转发租约领取到期记录，
  失败按目标错误码决定指数退避（±20% 抖动）或死信，重试耗尽写 `DELIVERY_MAX_ATTEMPTS`。
- 三个后端实现位于 `flow/storage/`：`MemoryOutboundDeliveryRepository`（测试/单进程）、
  `SQLiteOutboundDeliveryRepository`（与任务同库）、`RedisOutboundDeliveryRepository`
  （独立键族 + 原子领取 Lua）。`FlowIntegration` 按 TaskPool 存储类型自动选择。
- 死信可通过 `EventReporter.list_dead()` / `requeue_dead(event_id)` 查询与重放。
- 只有终态与进度事件映射到 NeoFlow；`task.created` 等其他事件直接视为已确认，不进入外部主题。

## 4. 配置示例

```python
from neotask import TaskPool, TaskPoolConfig
from neotask.flow import (
    ExecutionConfig,
    FlowConfig,
    FlowIntegration,
    InboundConfig,
    OutboundConfig,
    RegistryConfig,
)
from neotask.flow.adapters import NeoFlowAdapter, NeoFlowAdapterConfig

adapter = NeoFlowAdapter(
    NeoFlowAdapterConfig(
        redis_url="redis://127.0.0.1:6379/0",
        worker_instance_id="worker-instance-001",
        worker_id="worker-001",
        neotask_instance_id="neotask-001",
        capability_types=["noop"],          # 与 NeoFlow 节点的 taskType 对齐
        agent_id="neotask-agent-001",       # 与工作流节点 agent 对齐
        prefix="neoflow",                   # NeoFlow Redis prefix
        environment="development",          # NeoFlow environment
    )
)

pool = TaskPool(
    executor=handler,
    config=TaskPoolConfig.production(
        "sqlite", sqlite_path="data/tasks.db", durable_events=True
    ),
)
FlowIntegration.attach(
    pool,
    FlowConfig(
        inbound=InboundConfig(source=adapter.task_source, block_seconds=0.1),
        outbound=OutboundConfig(
            sink=adapter.event_sink,
            poll_interval=0.1,
            flush_interval_seconds=0.1,
        ),
        registry=RegistryConfig(
            transport=adapter.instance_registry,
            heartbeat_interval_seconds=10.0,
            collect_resources=True,
        ),
        execution=ExecutionConfig(transport=adapter.execution_channel),
    ),
)
pool.start()
```

`NeoFlowAdapter` 共享同一 Redis Streams 传输并以引用计数启停；未 `attach` 时无任何后台循环或连接。

### 4.1 HTTPS Webhook 与混合传输

端口之间没有传输绑定；可以只用 NeoFlowAdapter 的 Redis Streams 端口，也可以混用 Webhook 或自定义端口：

```python
from neotask.flow.adapters import (
    WebhookEventSink,
    WebhookInstanceRegistry,
)

sink = WebhookEventSink(
    url="https://control.example.com/neotask/events",
    headers={"Authorization": "Bearer <token>"},
    ca_bundle="/etc/ssl/certs/control-ca.pem",
    allowed_hosts=("control.example.com",),
)
registry_transport = WebhookInstanceRegistry(
    url="https://control.example.com/neotask/registry",
    headers={"Authorization": "Bearer <token>"},
)
```

- **安全默认值**：仅 HTTPS；强制 `CERT_REQUIRED` + 主机名校验；解析 DNS 后校验全部地址并固定连接到已校验地址（防 SSRF / DNS rebinding）；默认拒绝私网、回环、链路本地、保留与组播地址；不自动跟随 3xx；凭证仅在请求头、不进入事件或注册载荷、不写日志。
- **出站批次**：`WebhookEventSink.publish` POST `{"schema_version": 1, "target_id": "...", "events": [envelope...]}`，按 HTTP 状态/异常映射契约 §12.3 目标错误码（2xx ack；408/429/5xx/网络/超时可重试；401/403/4xx/3xx/TLS 永久死信）。
- **注册上报**：`WebhookInstanceRegistry.report` POST `RegistrationPayload.to_dict()`；4xx（除 408/429）抛 `RegistryRejectedError` 并停止重试，5xx/超时/网络/TLS 抛 `RegistryUnavailableError` 仅告警重试。
- **演示开关**：`allow_insecure_http` / `allow_private_networks` 仅供本地示例与测试，生产保持默认。
- **多目标出站**：`FlowConfig(extra_outbounds=(OutboundConfig(...),))`，`target_id` 必须全局唯一；每个目标有独立 `EventReporter`、Delivery State 与死信空间，单目标故障/重试/死信不影响其他目标与本地执行。
- 混合传输可运行示例见 `examples/40_flow_mixed_transport.py`（四端口 + Webhook + 指标）与 `examples/41_flow_port_resilience.py`（单端口故障降级）。

### 4.2 可观测性

- `await integration.collect_metrics()` 返回结构化快照；`await integration.render_metrics()` 渲染 Prometheus 文本（`neotask_flow_inbound_*` / `neotask_flow_outbound_*` / `neotask_flow_registry_*` / `neotask_flow_execution_*`，含入站 persist/ack 延迟与出站 publish 延迟直方图）。
- 关键指标：入站 receive/ack/retry/dead-letter/dedup 与按原因分类、unacked；出站每目标 pending/inflight/acked/dead、发布延迟、目标错误码、事件 lag；注册心跳年龄、资源快照年龄、失败分类、能力变更次数；执行协调活动/过期租约、待续期、待确认检查点与操作统计。
- 结构化日志通过 `log_with_context` 输出，携带 `task_id` / `message_id` / `event_id` / `target_id` / `instance_id` / `assignment_id` / `execution_id` 上下文；不记录凭证与宿主路径，出站按批次告警、死信单次告警以避免重试风暴刷屏。

## 5. 联调与验证
本地可用性验证需先启动 NeoFlow（Postgres + Redis 7+，并指向 Shared Contracts `schemas` 目录与 `neoflow` 画像），
然后运行集成测试：

```bash
# 1) Redis 传输与 Delivery State 集成测试
NEOTASK_TEST_REDIS_URL="redis://127.0.0.1:6379/0" \
  PYTHONPATH=src pytest tests/integration/test_flow_redis_delivery.py -q

# 2) 真实 NeoFlow 端到端（成功/取消/Lease/Checkpoint/Inventory/pause-resume）
NEOFLOW_E2E_BASE_URL="http://127.0.0.1:8080" \
NEOFLOW_E2E_REDIS_URL="redis://127.0.0.1:6379/0" \
NEOFLOW_E2E_REDIS_PREFIX="neoflow" \
NEOFLOW_E2E_REDIS_ENVIRONMENT="development" \
  PYTHONPATH=src pytest tests/integration/test_flow_neoflow_e2e.py -q
```

2026-12-21 联调覆盖：注册 → 心跳 → 调度派发 → 授权 ACCEPTED → 任务执行 → `execution.succeeded` →
NeoFlow 运行 `SUCCEEDED`；以及运行取消 → `execution.cancel` → 本地任务取消 → ACK ACCEPTED +
result COMPLETED。NeoFlow 侧同时修复了心跳续期注册有效期与“结果先于确认到达”两个联调阻塞点。
2026-12-22 新增覆盖：Lease 续期时序/重试/响应、Checkpoint 上报重试与确认、Inventory 状态映射与周期上报、
任务级暂停/恢复（含检查点续跑与取消暂停任务）、HTTPS webhook 状态/超时/TLS/SSRF/凭证测试、
多目标隔离、混沌恢复与四端口降级矩阵、入站积压/出站批量排空与未启用零开销。
2026-12-22 真实 NeoFlow 联调共 5 例通过，新增覆盖：
- Checkpoint 上报被 NeoFlow 消费并确认（`checkpoints_acked >= 1`，Redis 消费组 pending=0）；
  Inventory 周期上报被消费（`inventories_sent >= 1`，`in:runtime.inventory` 消费组 pending=0）。
- Lease 续期与真实 NeoFlow 往返：真实任务授权元数据配合缩短后的本地租约时间触发续期，
  收到 `ACTIVE` 响应并延长租约，`lease_rejected = 0`，运行成功收尾。
- 任务级暂停/恢复：运行中保存检查点并等到 NeoFlow 确认 → HTTP pause 使运行进入 `PAUSED`、
  本地任务为 `paused` → HTTP resume 后从检查点续跑并返回 `resumed_from=1`，运行 `SUCCEEDED`。

## 6. 尚未覆盖（后续阶段）

- 沙箱能力仍由伴随组件提供，当前对沙箱策略 fail-closed。
