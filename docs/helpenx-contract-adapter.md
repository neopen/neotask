# HelpenX 共享契约适配层

> 契约基线：HelpenX Shared Contracts `0.4.0`
>
> 归属：由 NeoTask 底座统一实现并随 NeoTask 发行。PenShot、PenGen 及其他嵌入智能体
> 不得各自复制状态、优先级、错误、人工介入与结果映射逻辑。

## 1. 边界与原则

- NeoTask 核心包不依赖共享契约 Python 包；适配层输出纯字典结构，与
  `helpenx-shared-contracts 0.4.0` 的 JSON Schema 对齐。
- 适配层负责 `共享契约 ↔ NeoTask 线协议` 的完整映射：
  - Task / Task State / 完整 Task 重建；
  - 状态、优先级、时间、成本；
  - Error / HumanInteraction / HumanInteractionSubmission；
  - ExecutionResult / AgentResult；
  - Event；
  - 独立/嵌入式模式的合成元数据。
- 业务 `task_input` 不得占用 NeoTask/HelpenX 保留键：
  `__helpenx__`、`__checkpoint__`、`__signal__`、`__parent_result__`。

## 2. 公开入口

```python
from neotask import HELPENX_CONTRACT_VERSION, HelpenXContractAdapter
from neotask.contracts import (
    build_contract_task,
    build_human_interaction,
    build_human_interaction_submission,
    build_task_state,
    expire_human_interaction,
    map_event,
    map_priority_to_contract,
    map_priority_to_neotask,
    map_status_from_contract,
    map_status_to_contract,
    map_task_error,
    normalize_contract_priority,
)
```

`HelpenXContractAdapter` 主要方法：

| 方法 | 说明 |
| --- | --- |
| `submit_embedded` / `submit_embedded_async` | 嵌入式模式提交领域输入与能力要求，由底座合成平台元数据 |
| `submit_task` / `submit_task_async` | NeoFlow 调度模式提交完整共享契约 Task，保留权威 `task_id` / `dispatch_id` |
| `get_contract_task` / `get_contract_task_async` | 从原生任务与 `data.__helpenx__` 重建完整 Task；缺少元数据返回 `None` |
| `get_task_state` / `get_task_state_async` | 输出规范 Task State（字段完整，不输出半个 Task） |
| `get_execution_result` / `get_execution_result_async` | 终态任务的 ExecutionResult |
| `get_agent_result` / `get_agent_result_async` | 成功任务的 AgentResult |
| `get_error` / `get_error_async` | 失败或取消任务的规范 Error |
| `get_human_interaction` | 基于任务元数据构建 HumanInteraction |

纯函数入口适用于已有 NeoTask 原生任务字典的场景（`build_task_state`、`build_contract_task`、
`map_task_error`、`map_event` 等）。

## 3. 任务来源模式与合成元数据

### 3.1 NeoFlow 调度模式（`task_origin="NEOFLOW"`）

- `task_id`、`dispatch_id`、`workflow_id`、`workflow_run_id`、`node_id`、
  `idempotency_key` 均由 NeoFlow/控制面提供，适配层原样保留，不重新生成。
- 重复 `task_id` 导致的 `TaskAlreadyExistsError` 按幂等成功处理。

### 3.2 独立/嵌入式模式（`task_origin="EMBEDDED"`）

调用方只提供领域输入（`task_input`）与能力要求（`required_capabilities`），
其余平台元数据由 NeoTask 底座在提交时统一合成，并写入 `data.__helpenx__`：

| 元数据 | 合成规则 |
| --- | --- |
| `task_id` | 调用方未提供时生成 `task-<uuid4 hex>`，同时作为原生任务 ID |
| `dispatch_id` | 每次派发生成 `dispatch-<uuid4 hex>` |
| `workflow_id` | `embedded.workflow`（仅满足契约结构，不指向真实 NeoFlow 定义） |
| `workflow_run_id` | `embedded.run-<task_id>` |
| `node_id` | 调用方未提供时使用适配器 `node_id`（默认 `embedded-node`） |
| `idempotency_key` | 调用方未提供时生成 `embedded-<task_id>` |
| `execution_id` | `execution-<task_id>` |
| `contract_version` | 适配器锁定的契约版本（默认 `0.4.0`） |
| `task_origin` | `EMBEDDED` |
| `priority` / `timeout_ms` | 保存原始规范值，供 Task State 无损回读 |
| `required_capabilities` | 规范 `capability-requirement` 对象数组 |
| `agent` | 可选：`agent_id` / `agent_version` / `edition`（用于 AgentResult 回填） |
| `trace_context` | 可选透传 |

`data.__helpenx__` 与业务输入隔离；`get_contract_task` 输出完整 Task 结构，
`get_task_state` 输出完整 Task State 结构。

- `batch_id` 直接写入 NeoTask 原生批次字段（不使用 `group=batch_id`）；批次查询可通过
  `TaskQuery(batch_id=...)` 完成。
- `submit_embedded` 可选 `metadata` 原样透传为 NeoTask 原生任务 `metadata`，用于批次序号、
  回调地址等适配层私有字段，不污染领域 `task_input`。
- `submit_embedded` 仅在显式传入 `idempotency_key` 或 `delay` 非零时才向底层透传对应参数，
  兼容 `create_pending_task` 等不接受这些参数的外部入队入口。

## 4. 映射规范

### 4.1 状态

| NeoTask 原生 | 共享契约 TaskState |
| --- | --- |
| `pending` | `PENDING` |
| `scheduled` | `SCHEDULED` |
| `running` | `RUNNING` |
| `waiting` | `WAITING` |
| `paused` | `PAUSED`（NeoTask 2.0 能力，1.x 反向映射明确拒绝） |
| `success` | `SUCCEEDED` |
| `failed` | `FAILED` |
| `cancelled` | `CANCELLED` |

### 4.2 优先级

| 共享契约 0–100 | 命名级别 | NeoTask 0–3 |
| --- | --- | --- |
| `0–24` | `CRITICAL`（10） | `0` |
| `25–49` | `HIGH`（35） | `1` |
| `50–74` | `NORMAL`（50） | `2` |
| `75–100` | `LOW`（85） | `3` |

`normalize_contract_priority` 接受 0–100 整数、数字字符串或命名级别；越界/未知值抛出
`ValueError`。反向映射在缺少原始优先级元数据时输出命名级别代表值（10/35/50/85），
嵌入式任务优先回读 `data.__helpenx__.priority`，保证无损。

### 4.3 时间与 TTL

- 所有时间统一输出 UTC ISO 8601（`Z` 结尾）。
- `timeout_ms` 转换为 NeoTask `ttl` 秒并向上取整（最小 1 秒）。
- 缺失可选时间字段不输出 `null`，而是省略字段。

### 4.4 错误

`map_task_error` 输出共享契约 Error：
`error_code`、`error_category`、`message`、`occurred_at`、`classification`
（`severity` / `retryable`）、`context`、`details`。

- 使用 NeoTask 稳定错误码（`TASK_TIMEOUT`、`WAITING_TIMEOUT`、`HANDLER_ERROR`、
  `BUSINESS_FAILURE`、`PARENT_FAILED` 等）映射错误分类。
- `WAITING_TIMEOUT` → `TIMEOUT`（`retryable=false`）；取消任务 → `TASK_CANCELLED`
  / `CANCELLATION`。
- 不包含堆栈等敏感信息。
- 失败/取消任务的 `ExecutionResult.result_status` 为 `FAILED`，`error` 字段使用
  `error_code` / `error_message` / `retryable` 临时结构。

### 4.5 人工介入

- `build_human_interaction` 构造 `PENDING` 状态的 `HumanInteraction`；
  `get_human_interaction` 从任务元数据补齐 `execution_id` / `assignment_id`。
- `build_human_interaction_submission` 构造 `HumanInteractionSubmission`。
- 等待超时通过 `expire_human_interaction` 将状态标记为 `EXPIRED`，保持与契约“等待超时
  不是业务失败”的语义一致；`get_human_interaction` 对
  `failure_reason="waiting_timeout"` / `error_info.code="WAITING_TIMEOUT"` 的失败任务自动返回
  `EXPIRED` 状态。

### 4.6 结果

- `ExecutionResult`：成功输出 `result_data`（原始 `result` JSON 解码对象）；
  非终态返回 `None`。
- `AgentResult`：仅成功终态输出；`agent` 信息优先使用调用参数，其次回读
  `data.__helpenx__.agent`；`result_type` 默认取任务 `task_type`；`result_data` 为任务
  结果对象。
- 结果字段解码失败时抛出 `ValueError`，不伪装成成功。

### 4.7 事件

`map_event` 接受 `TaskEvent`、`EventRecord` 或字典：
- `producer` 固定为 `neotask` / `NEOTASK`；
- `subject` 为 `TASK`，包含 `subject_id` / `task_id`，可选 `node_id`；
- `occurred_at` 统一 UTC ISO；
- 保留 `event_type`、持久化 `event_id` / `sequence`，缺失 `event_id` 时合成。

## 5. NeoTask 版本能力矩阵

| 共享契约能力 | NeoTask 1.x（当前 1.13） | NeoTask 2.0 |
| --- | --- | --- |
| Task 状态 `PENDING`–`CANCELLED` | 支持（`paused` 仅可读映射） | 支持，含 `PAUSED` |
| `task_origin` / 合成元数据 | 适配层支持 | 原生支持 |
| 优先级 0–100 | 适配层按区间映射 | 原生或适配层 |
| `task_group` 与 `batch_id` 解耦 | 支持（原生独立字段） | 支持 |
| 人工介入等待信号 | 支持 | 支持 |
| Checkpoint / Recovery | 支持 | 支持 |
| Assignment / Lease / Fencing | 不提供 | 原生支持 |
| 持久化事件 | 支持（v1.6+） | 支持 |
| 幂等提交 | 支持（v1.7+） | 支持 |
| `PAUSED` 线协议状态 | 不产生 | 支持 |

1.x 阶段缺口：`PAUSED` 反向映射会被明确拒绝，Assignment/Lease/Fencing 由调用方按共享契约降级语义处理，
适配层不伪造相关字段。

## 6. 使用示例

```python
from neotask import HelpenXContractAdapter, TaskPool, TaskPoolConfig

async def handler(data):
    script = data["script"]
    return {"film_plan": {"schema": "penshot.film_plan", "script": script}}

with TaskPool(handler, TaskPoolConfig.memory()) as pool:
    adapter = HelpenXContractAdapter(pool)
    task_id = adapter.submit_embedded(
        "script.analysis",
        {"script": "第一场 夜晚 街道"},
        required_capabilities=["script.analysis"],
        priority=50,
        timeout_ms=120_000,
        agent_id="penshot",
        agent_version="1.0.0",
        edition="community",
    )
    result = pool.wait_for_result(task_id, timeout=120)
    state = adapter.get_task_state(task_id)
    execution = adapter.get_execution_result(task_id)
    agent_result = adapter.get_agent_result(task_id)
```

## 7. 校验记录

适配层输出已使用 PenShot 快照中的 `helpenx-shared-contracts 0.4.0` Schema 校验通过：
`task`、`task-state`、`execution-result`（成功/失败）、`agent-result`、`error`、
`human-interaction`、`human-interaction-submission`、`event`。

## 8. 契约包分发与加载

Shared Contracts 文件不提交到 NeoTask 仓库，统一由版本化站点
`https://contracts.helpenx.com` 分发：

- PyPI 构建（`.github/workflows/publish-pypi.yml`）在 `python -m build` 前执行
  `python scripts/sync_contracts_bundle.py --version 0.4.0`，下载并校验归档后写入
  `src/neotask/contracts/bundle/`（已加入 `.gitignore`），随 wheel/sdist 一起发布。
- 本地打包前可手动执行同一命令；离线可使用 `--archive path/to/archive.zip`，
  已生成同版本契约时可用 `--if-missing` 跳过网络请求。
- 安装后的 wheel/sdist 自带契约包，无需运行时网络；源码运行或未生成契约包的二进制
  在首次加载时按固定版本从站点拉取到用户缓存目录并复用。
- 加载优先级：`NEOTASK_CONTRACTS_DIR` 显式目录 > 包内构建产物 > 版本化站点缓存/拉取。

```python
from neotask import load_contract_bundle

bundle = load_contract_bundle()
profile = bundle.get_profile("neotask")
schema = bundle.get_schema("task/task.schema.json")
print(bundle.version, bundle.source, profile["contract_version"], schema["$id"])
```

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `NEOTASK_CONTRACTS_DIR` | 空 | 可选外部契约包根目录（含 `schemas/`、`profiles/`）或 `schemas` 目录；设置后优先加载 |
| `NEOTASK_CONTRACTS_BASE_URL` | `https://contracts.helpenx.com` | 版本化契约站点地址；用于运行期拉取 |
| `NEOTASK_CONTRACTS_VERSION` | `0.4.0` | 固定契约版本；不跟随 `latest` |
| `NEOTASK_CONTRACTS_CACHE_DIR` | 系统用户缓存目录 | 运行期拉取缓存根目录，最终目录为 `<cache>/v<version>` |

归档下载会校验 `versions.json` 中的 `archive_sha256`、归档内逐文件 `SHA256SUMS`、
`publication-community.json` 的版本与 `community` 视图；路径穿越、重复文件与超限归档会被拒绝。

## 9. 1.x 与 2.x 跨版本兼容

- 两条版本线共用同一份固定基线 `HelpenX Shared Contracts 0.4.0`，并分别随发行包内嵌同一契约包。
- 兼容方向：1.x 产生的任务、结果与持久化事件可被 2.x 读取；2.x 产生的非 `PAUSED`、非 `neotask.flow` 数据可被 1.x 读取。跨版本数据样本与回归测试位于 `tests/fixtures/contract_compat/` 与 `tests/unit/test_contract_cross_version.py`。
- 能力边界：`PAUSED` 任务状态与 `neotask.flow` 执行面为 2.x 增量能力。1.x 适配层与任务状态还原入口会明确拒绝 `PAUSED`（抛出 `ValueError`），不会静默降级为 `PENDING`。
- 混合部署或从 2.x 回退到 1.x 前，必须先排空或迁移处于 `PAUSED` 状态及 flow 执行中的任务；1.x 不会接管这些任务。
- 安装约束：1.x 维护线固定 `neotask>=1.14,<2`，2.x 固定 `neotask>=2,<3`（2.0.0rc1 core 基线为 1.13.1，尚未合并 1.14 能力）；两条版本线独立发布，版本号由各自发布流程决定。
