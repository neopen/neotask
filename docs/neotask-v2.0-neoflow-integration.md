# NeoTask v2.0 × NeoFlow 联调说明（Redis Streams 适配器）

> 状态：2026-12-21 已通过真实 NeoFlow 0.3 控制面 + Redis Streams + SQLite 执行面联调（任务成功闭环与取消控制）。
> 线协议以 Shared Contracts 0.4.0 与 NeoFlow `internal/protocol` 为准；契约入口见
> [neotask-execution-contract.md](./neotask-execution-contract.md) 第 12 节。
> 本文覆盖本次落地的 Redis Streams 三端口适配器与运行组件；HTTPS webhook 适配器、C6 指标/混沌仍待后续阶段。

## 1. 组件与消息映射

`FlowIntegration` 根据 `FlowConfig` 创建并编排三个运行组件：

| 运行组件 | 端口 | 作用 |
| :--- | :--- | :--- |
| `TaskConsumer`（`flow/inbound/consumer.py`） | `TaskSource` | 消费授权派发与控制命令，提交/取消本地任务并回写确认 |
| `EventReporter`（`flow/outbound/reporter.py`） | `EventSink` + `EventSource` | 扫描 EventStore，按 Delivery State 至少一次转发终态/进度事件 |
| `RegistryReporter`（`flow/registry.py`） | `InstanceRegistry` | 启动注册 + 周期心跳，停机发送 `draining` / `stopped` |

NeoFlow 侧（Redis Stream 键 `{prefix}:{environment}:{topic}`）：

| 方向 | 主题 | 消息类型 | 映射 |
| :--- | :--- | :--- | :--- |
| NeoFlow → NeoTask | `out:execution.assign.<worker_instance_id>` | `execution.assign` | 解析 `assignment-dispatch`，校验目标/租约/接受截止/能力/沙箱后映射为 `TaskPool.submit_async` |
| NeoTask → NeoFlow | `in:execution.assignment` | `execution.assignment.accepted` / `rejected` | 提交成功后回写 ACCEPTED；校验或提交拒绝时按拒绝码回写 REJECTED |
| NeoFlow → NeoTask | `out:execution.control.<worker_instance_id>` | `execution.cancel` / `pause` / `resume` | `cancel` 校验授权代次后调用 `cancel_async`；任务级 `pause/resume` 按 D9 返回 `UNSUPPORTED_COMMAND` |
| NeoTask → NeoFlow | `in:execution.control` | `control.acknowledgement` / `control.result` | 取消执行后回写 ACK 与 `COMPLETED` / `NOT_APPLICABLE` / `REJECTED` |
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
  分别拒绝。已终态任务的取消返回 `NOT_APPLICABLE`。
- 入站同时兼容通用 C1 信封（`task.submit` / `control.cancel` / `control.pause` / `control.resume`）。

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
    ),
)
pool.start()
```

`NeoFlowAdapter` 共享同一 Redis Streams 传输并以引用计数启停；未 `attach` 时无任何后台循环或连接。

## 5. 联调与验证

本地可用性验证需先启动 NeoFlow（Postgres + Redis 7+，并指向 Shared Contracts `schemas` 目录与 `neoflow` 画像），
然后运行集成测试：

```bash
# 1) Redis 传输与 Delivery State 集成测试
NEOTASK_TEST_REDIS_URL="redis://127.0.0.1:6379/0" \
  PYTHONPATH=src pytest tests/integration/test_flow_redis_delivery.py -q

# 2) 真实 NeoFlow 端到端（成功闭环 + 取消控制）
NEOFLOW_E2E_BASE_URL="http://127.0.0.1:8080" \
NEOFLOW_E2E_REDIS_URL="redis://127.0.0.1:6379/0" \
NEOFLOW_E2E_REDIS_PREFIX="neoflow" \
NEOFLOW_E2E_REDIS_ENVIRONMENT="development" \
  PYTHONPATH=src pytest tests/integration/test_flow_neoflow_e2e.py -q
```

2026-12-21 联调覆盖：注册 → 心跳 → 调度派发 → 授权 ACCEPTED → 任务执行 → `execution.succeeded` →
NeoFlow 运行 `SUCCEEDED`；以及运行取消 → `execution.cancel` → 本地任务取消 → ACK ACCEPTED +
result COMPLETED。NeoFlow 侧同时修复了心跳续期注册有效期与“结果先于确认到达”两个联调阻塞点。

## 6. 尚未覆盖（后续阶段）

- HTTPS webhook 出站适配器（D3 标准库实现与 SSRF/证书校验）与多目标出站。
- Lease 续期、Checkpoint 上报、Inventory 上报的 NeoTask 主动端口。
- 三端口独立指标、混合传输降级矩阵与混沌/性能验收（C6）。
- 任务级暂停/恢复（D9 明确不做）；沙箱能力仍由伴随组件提供，当前对沙箱策略 fail-closed。
