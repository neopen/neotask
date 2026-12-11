# NeoTask Sandbox 1.0 沙箱资源域实施计划（可选伴随组件）

> 状态：规划中，尚未实现；作为可选伴随组件 `neotask-sandbox` 独立版本发布，不占用核心 minor
> 定位：Sandbox 是 NeoTask 的一级资源，Task / Execution / Sandbox / Workspace 四个对象分别管理
> 范围来源：[neotask-roadmap.md](./neotask-roadmap.md) 七点七节
> 契约来源：HelpenX Shared Contracts `execution-sandbox-policy`、`execution-sandbox-attestation`、`sandbox-support`、`task`、`assignment`

版本决策（2026-12-11 调整）：

- 沙箱不再占用核心 minor，改为可选伴随组件 `neotask-sandbox`：同仓、同文档站，
  独立版本、独立测试套件与安全评审；核心只提供执行扩展点与契约接缝。
- 1.0 交付资源核心（本文 P0 / P1 与验收标准）：独立创建、绑定、执行、暂停、恢复、销毁，
  独占租约，Workspace v0，OCI 与进程 Adapter；1.0 起承诺公开 API 兼容。
- 1.1 交付池化与复用：预创建/预热、自动分配、共享租约、Workspace 快照，以及 Execution 公共 API。
- 安装：`pip install "neotask[sandbox]"`（核心 extra 拉取伴随包）；依赖核心 1.8 的执行扩展点。
- 启动条件：首个真实使用方出现即启动，不阻塞核心 1.8 / 1.9 / 2.0 的排期。
- Execution 在 1.0 作为内部记录落库并暴露 `execution_id`，不开放创建接口。
- Workspace 采用可插拔存储后端；1.0 先交付受管本地目录/卷后端。
- microVM、WASM、远程沙箱服务在后续版本以新 Adapter 接入。

## 1. 定位

Sandbox 不再是"任务执行器的一个后端"，而是与 Task 平级的资源：

- 可以独立创建、暂停、恢复与销毁，生命周期不依附于单个 Task。
- Task 通过 `sandbox_id` 申请绑定，或提交时携带 `SandboxSpec` 自动创建临时沙箱。
- Execution 表示一次具体执行过程；每次重试新建 Execution，等待恢复沿用同一记录，
  Checkpoint 仍归 Task。
- Workspace 负责代码、文件与工作目录持久化；销毁 Sandbox 不影响 Workspace。

"内置"边界不变：策略、资源模型、生命周期、能力探测、失败关闭、执行证明与契约字段在核心包；
具体隔离技术与存储技术通过 Adapter 接入，核心包不绑定 Docker、gVisor、Firecracker 或云端 SDK。
1.0 的 OCI 与进程 Adapter 只调用宿主 CLI，不新增 Python 依赖。

## 2. 领域模型

| 对象 | 关键字段 | 负责方 |
| :--- | :--- | :--- |
| Task | 现有 `Task` 字段 | Task Lifecycle Manager |
| Execution | `execution_id`、`task_id`、`sandbox_id`、`lease_generation`、状态、用量 | Execution Manager（内部） |
| Sandbox | `sandbox_id`、状态、policy、backend、workspace、owner、时间戳 | Sandbox Manager |
| Workspace | `workspace_id`、owner、backend、storage_ref、挂载模式、信任级别、配额 | Workspace Manager |
| Binding / Lease | `binding_id`、`lease_id`、holder、TTL、generation | Sandbox Manager |

归属语义：

- `SandboxOwner` 取值为 `tenant` / `project` / `task` / `execution` / `manual`，只做归属与策略校验，
  不引入租户鉴权、租户配额或租户管理面。
- 任务提交携带 `SandboxSpec` 时创建 **ephemeral** 沙箱，任务结束后销毁。
- 通过公共 API 创建的是 **managed** 沙箱，生命周期独立；任务结束后解绑，沙箱保持 `READY` 或 `PAUSED`。

## 3. 状态机与不变量

```
Task      : PENDING → RUNNING → WAITING → PENDING → RUNNING → SUCCESS / FAILED / CANCELLED
Execution : CREATED → BOUND → RUNNING ↔ SUSPENDED → COMPLETED / FAILED / CANCELLED
Sandbox   : CREATING → READY → RUNNING → PAUSED → DESTROYED / FAILED
```

不变量：

1. 一个 Execution 同时最多绑定一个 Sandbox；一个 Sandbox 同时最多有一个活跃独占租约。
2. Execution 只能绑定 `READY` 的 Sandbox；Sandbox 可以比 Execution 活得久。
3. Task `WAITING` 不强制改变 Sandbox 状态；Execution `SUSPENDED` 可以释放租约但保留 Sandbox。
4. 自动重试每次新建 Execution；Checkpoint 与业务状态仍按 `task_id` 存取。
5. 租约带 generation；旧代次的 Execution 写入与事件必须被拒绝。
6. 未完成租约的 Sandbox 不允许销毁；销毁前先解绑并终止当前 Execution。

## 4. 租约、绑定与归属

- 1.0 只支持独占租约；共享租约在 1.1 与 Workspace 只读共享一起交付。
- 租约字段：`lease_id`、`sandbox_id`、`execution_id`、`ttl`、`expires_at`、`generation`。
- 执行期间按 `ttl / 3` 续租；续租失败或 generation 不匹配时当前执行必须终止。
- 租约过期默认语义：解绑 → Sandbox 转 `PAUSED`；超过 `paused_ttl` 后销毁。
- 绑定冲突（沙箱已被占用、状态不是 `READY`、策略不匹配）返回 `SANDBOX_BINDING_CONFLICT`，
  不排队、不自动抢占。
- Binding 保留历史记录，用于审计"哪个 Execution 使用过哪个 Sandbox"。

## 5. Workspace

Workspace 是受管存储，不是任意宿主路径：

- 模式：`EPHEMERAL`（执行结束清理）/ `PERSISTENT`（跨沙箱保留）。
- 挂载：`READ_ONLY` / `READ_WRITE`；rw 默认独占，ro 可共享（共享在 1.1 开放）。
- 重置策略：`KEEP` / `RESET` / `SCRATCH`，由 Sandbox Policy 与 Workspace 共同决定。
- 信任：Workspace 带 owner 与 trust 标签；高信任 Workspace 默认禁止挂进低信任 Sandbox，跨租户拒绝。
- 配额：字节数、文件数；超限在挂载前拒绝，而不是执行中静默截断。

可插拔存储后端：

```python
class WorkspaceBackend(Protocol):
    name: str

    async def prepare(self, spec: WorkspaceSpec) -> WorkspaceHandle: ...
    async def mount_plan(self, handle: WorkspaceHandle) -> MountSpec: ...
    async def cleanup(self, handle: WorkspaceHandle, policy: str) -> None: ...
    async def snapshot(self, handle: WorkspaceHandle) -> SnapshotRef: ...  # 1.1
```

1.0 交付 `local` 后端（受管目录或命名卷）；对象存储、宿主路径后端在 1.1 按同一端口接入。
`host_path` 后端必须显式白名单并受 trust 策略约束，默认不提供。

## 6. 范围

### 做（1.0）

- Sandbox 一级资源：创建、查询、列表、绑定、解绑、暂停、恢复、销毁。
- 独占租约与 generation fencing。
- Workspace 模型与可插拔端口，交付 `local` 后端。
- Execution 内部记录，暴露 `execution_id` 与用量。
- `SandboxRuntime` 端口、Adapter 注册、能力探测与不降级选择。
- OCI 容器 Adapter（docker / podman / nerdctl + runc / runsc / kata）。
- 进程沙箱 Adapter（Linux bubblewrap / nsjail）。
- 命令模型执行与结构化结果。
- 策略强制：文件系统、网络、凭证、权限、资源、输出配额。
- 沙箱与执行状态事件、`sandbox_usage`、`sandbox_attestation`。
- 三后端沙箱、Workspace、Execution、租约仓储与启动对账。

### 不做（1.0）

- 池化、预热、自动分配、共享租约、Workspace 快照与复用：1.1。
- Execution 公共创建/取消 API：1.1；1.0 只读查询。
- microVM、WASM、远程沙箱服务：后续 minor。
- Handler-in-sandbox。
- 租户鉴权、租户配额、跨节点调度、Kubernetes 集成。
- 出口代理、DNS pinning、证书校验。
- 任务级 pause 状态机；Task `WAITING` 不映射为 Sandbox `PAUSED`。

## 7. 模块结构

```
src/neotask/sandbox/
├── __init__.py                 # 公共模型与错误码导出
├── models.py                   # Sandbox, SandboxOwner, SandboxSpec, Lease
├── state.py                    # SandboxStatus / ExecutionStatus 与转换校验
├── policy.py                   # 策略解析、校验、强度比较
├── registry.py                 # Adapter 注册、probe、能力选择
├── manager.py                  # 创建/绑定/暂停/恢复/销毁、对账与 GC
├── binding.py                  # Binding 与独占 Lease、续租、fencing
├── workspace.py                # WorkspaceManager 与 WorkspaceBackend 端口
├── executor.py                 # TaskExecutor 桥接：绑定 → 执行 → 解绑
├── attestation.py              # 规范 JSON + sha256
├── errors.py                   # 沙箱/租约/工作区错误
└── adapters/
    ├── base.py                 # SandboxRuntime 端口
    ├── oci.py                  # docker / podman / nerdctl
    └── process.py              # bubblewrap / nsjail

src/neotask/execution/
├── models.py                   # Execution 记录
└── manager.py                  # Execution 的创建、状态与用量

src/neotask/storage/            # 三后端新增 Sandbox / Workspace / Execution 仓储
```

边界：

- `sandbox/` 不实现任务状态机、重试、取消与队列；这些仍在 `core/`、`dispatcher`、`worker`、`queue`。
- `execution/` 只记录"一次尝试"，不改变 Task 的业务状态与 checkpoint 归属。
- `manager.py` 负责运行时生命周期与并发准入；逐项资源强制由 Adapter 实现。
- 不引入 `runtime/agent/`；沙箱只对接执行面。

## 8. 公共 API

保持 sync / async 双入口，方法挂在 `TaskPool` / `TaskScheduler` 上：

```python
# managed 沙箱：独立生命周期
sandbox = pool.create_sandbox(
    policy=SandboxPolicy(...),
    workspace=WorkspaceRef(id="ws_...") | WorkspaceSpec(mode="persistent"),
    owner=SandboxOwner(kind="project", id="penshot"),
    lease_ttl=300,
)
pool.get_sandbox(sandbox_id)
pool.list_sandboxes(owner=..., status=...)
pool.pause_sandbox(sandbox_id)
pool.resume_sandbox(sandbox_id)
pool.destroy_sandbox(sandbox_id)

# 任务绑定
pool.submit(data=..., sandbox_id="sbx_...")          # 绑定已有 managed 沙箱
pool.submit(data=..., sandbox=SandboxSpec(...))      # 创建 ephemeral 沙箱
pool.get_execution(execution_id)                     # 1.0 只读
```

带 `sandbox_policy` 的任务如果没有 `sandbox_id` 或 `SandboxSpec`，以 `SANDBOX_POLICY_INVALID` 拒绝。
`SandboxSpec` 只描述命令模型；1.0 不定义"把宿主 Handler 连同依赖送入沙箱"的协议。

## 9. Runtime Adapter 端口

```python
class SandboxRuntime(Protocol):
    name: str
    isolation: set[IsolationLevel]

    async def probe(self) -> Capabilities: ...
    async def create(self, spec: SandboxSpec) -> SandboxHandle: ...
    async def execute(
        self, handle: SandboxHandle, command: list[str], timeout: float
    ) -> RawResult: ...
    async def pause(self, handle: SandboxHandle) -> None: ...    # 可选
    async def resume(self, handle: SandboxHandle) -> None: ...   # 可选
    async def destroy(self, handle: SandboxHandle) -> None: ...
```

`Capabilities` 声明后端版本、runtime class、隔离等级、网络/文件系统/凭证/权限模式、
资源上限、输出配额与暂停能力。`probe()` 只做能力检测，不创建长期资源。

选择规则：等级"大于等于"且每个维度被显式支持；不满足即 `SANDBOX_UNAVAILABLE`。
`MICROVM` / `WASM` / `REMOTE` 在 1.0 无 Adapter，策略命中时明确拒绝。

隔离等级：`PROCESS` < `CONTAINER` < `CONTAINER_HARDENED` < `MICROVM`；`WASM` 与 `REMOTE`
是正交后端族，必须显式指定，不能靠等级比较命中。

## 10. 执行模型

1.0 只支持命令模型：任务或调用方声明命令/脚本、输入与输出配额，沙箱返回
`{exit_code, stdout, stderr, artifacts}`；`stdout` / `stderr` 按上限截断并标记 `truncated`。

执行流程：

1. Dispatcher 校验策略与规格，创建 Execution 记录，状态 `CREATED`。
2. Sandbox Manager 绑定 `managed` 沙箱，或创建 `ephemeral` 沙箱，签发独占租约。
3. Execution → `BOUND`，Adapter 执行命令，Worker 续租。
4. 结果写入 Execution，采集 `sandbox_usage`，解绑；`ephemeral` 沙箱销毁，`managed` 沙箱保持。
5. 任务进入终态或重试；重试生成新的 Execution。

Task 进入 `WAITING` 时 Execution 置 `SUSPENDED` 并释放租约；signal 唤醒后同一 Execution
恢复，Sandbox 按策略复用或重新创建，处理器从 Checkpoint 重放。

不做 Handler-in-sandbox：任意可调用对象无法跨容器边界，需要连同代码、依赖与虚拟环境一起分发，
等价于另建运行时；现有 `process_executor` 的 pickle 方案到容器内不成立。

## 11. 与现有任务语义的接缝

| 场景 | 语义 |
| :--- | :--- |
| Task `WAITING` | Execution → `SUSPENDED` 并释放租约；Sandbox 按策略保持、暂停或销毁；唤醒后同一 Execution 恢复并重新绑定 |
| 自动 / 手动重试 | 每次重试新建 Execution；Checkpoint 按 `task_id` 恢复 |
| 取消 / 超时 | 终止 Execution，解绑；`ephemeral` 销毁，`managed` 按策略暂停或保持 |
| 租约过期 | 解绑 → Sandbox `PAUSED`；超过 `paused_ttl` 销毁 |
| 宿主进程崩溃 | 启动时对账：`CREATING` / `RUNNING` 沙箱按标签与租约扫描，宽限期后回收 |
| 队列暂停 | 暂停期间不创建或绑定新沙箱 |
| 并发准入 | 每个 Adapter 一个上限；绑定冲突返回 `SANDBOX_BINDING_CONFLICT` |
| 三后端 | Sandbox / Workspace / Execution / Lease 记录持久化；无策略任务不走沙箱路径 |

## 12. 契约映射

| 契约面 | NeoTask 形态 |
| :--- | :--- |
| 沙箱创建请求与配置 | `sandbox_policy` + `sandbox_spec` + `workspace_id` + `owner` + `lease_ttl` |
| 沙箱标识与状态 | `sandbox_id` + `CREATING` / `READY` / `RUNNING` / `PAUSED` / `DESTROYED` / `FAILED` |
| 执行请求与结果 | 命令/输入 → `execution_id` / `exit_code` / `stdout` / `stderr` / `artifacts` |
| 绑定与租约 | `lease_generation` 随执行结果与事件返回 |
| 生命周期事件 | `sandbox.*` 与 `execution.*`；1.x 仅本地 EventBus，2.0 再上报控制面 |
| 资源限制与使用情况 | 策略 limits + `sandbox_usage` |
| 能力与错误 | `sandbox_support` + 稳定错误码 |
| 执行证明 | `sandbox_attestation`：backend、runtime class、隔离等级、各维度模式、策略与镜像摘要 |

错误码：

| 错误码 | 含义 |
| :--- | :--- |
| `SANDBOX_UNAVAILABLE` | 无可用运行时、依赖缺失或权限不足 |
| `SANDBOX_POLICY_INVALID` | 信任级别、策略或执行规格非法 |
| `SANDBOX_BINDING_CONFLICT` | 沙箱已被占用、状态不可绑定或策略不匹配 |
| `SANDBOX_LEASE_EXPIRED` | 租约过期或 generation 不匹配 |
| `SANDBOX_LIMIT_EXCEEDED` | 资源或墙钟时间超限 |
| `SANDBOX_OUTPUT_QUOTA_EXCEEDED` | 输出字节或产物数量超限 |
| `SANDBOX_EXECUTION_ERROR` | 运行时异常终止或沙箱非正常退出 |
| `WORKSPACE_UNAVAILABLE` | Workspace 不存在、不可挂载或配额不足 |
| `WORKSPACE_TRUST_MISMATCH` | Workspace 与沙箱信任级别或归属不匹配 |

实现细节不进入契约：容器 ID、runtime 参数、Adapter 句柄、Socket 路径、挂载路径、
cgroup 路径、镜像拉取凭证、宿主机进程号。

## 13. 安全边界

- 容器内非 root、根文件系统只读、drop all capabilities、no-new-privileges、默认 seccomp。
- 网络 `DENY_ALL` 或经出口网关的 allowlist，绝不默认继承宿主网络。
- 绝不把 Docker Socket、宿主敏感目录或长期凭证暴露给沙箱；Adapter 由宿主侧调用。
- Workspace 只以受管目录/卷挂载，禁止任意宿主路径透传；跨信任与跨租户默认拒绝。
- 环境变量空白启动并按策略显式注入；`TASK_SCOPED` 只下发当次签发的最小作用域凭证。
- 输入只读挂载，输出写临时目录；收集时校验字节数与产物数量，超限终止。
- 失败关闭：CLI 缺失、运行时不可用、权限不足一律拒绝，不落到 `thread` / `process` / `async`。
- 威胁模型：NeoTask 宿主进程可信，沙箱内代码不可信；Docker daemon 视为高权限组件。

## 14. 任务拆分

### S0 契约与领域模型

- 更新契约：沙箱资源状态、`sandbox_id` / `sandbox_status` / `execution_id` / `lease_generation` /
  `workspace_id` / `sandbox_usage`、`sandbox.*` 与 `execution.*` 事件、错误码与能力 schema。
- 定义 `Sandbox` / `Workspace` / `Execution` / `Lease` 模型与状态转换校验。
- 验收：状态机非法转换全部拒绝；契约字段与文档一致。

### S1 策略与 Workspace 模型

- `SandboxPolicy` / `SandboxSpec` / `WorkspaceSpec` 解析、校验与强度比较。
- 拒绝未知信任级别、非法枚举、`UNTRUSTED` 缺策略、`ALLOWLIST` 缺主机、带策略缺规格。
- Workspace 信任与归属校验规则。
- 验收：纯函数用例覆盖非法组合，不依赖运行时。

### S2 三后端仓储与启动对账

- Sandbox / Workspace / Execution / Lease 仓储：Memory、SQLite、Redis。
- SQLite 建表与老库自动补列；Redis 键族与索引；启动对账与孤儿清理。
- 验收：三后端往返一致；进程重启后状态与租约可恢复。

### S3 租约与绑定

- 独占租约签发、续租、过期、generation fencing 与绑定历史。
- 绑定冲突返回稳定错误码，不排队、不抢占。
- 验收：并发绑定只成功一次；旧 generation 写入被拒绝。

### S4 Adapter 端口与选择

- `SandboxRuntime` 端口、注册表、`probe()` 能力探测与不降级选择。
- 无可用 Adapter 时 fail-closed。
- 验收：能力不足、策略要求超限、无 Adapter 三种路径均拒绝。

### S5 OCI 与进程 Adapter

- OCI：CLI 调用 docker / podman / nerdctl，runtime class 支持 runc / runsc / kata。
- 进程：Linux bubblewrap / nsjail；容器策略下必须拒绝。
- 只挂载临时目录与 Workspace；输入只读；禁止宿主路径透传。
- 验收：不可信代码无法访问宿主文件、网络与凭证；runtime class 生效。

### S6 Sandbox Manager 与公共 API

- create / get / list / bind / unbind / pause / resume / destroy 与 sync/async 双入口。
- ephemeral 与 managed 两种归属；并发准入；暂停超时销毁。
- 验收：独立创建、绑定任务、解绑后再次绑定、暂停恢复、销毁全链路通过。

### S7 Execution 内部记录

- 每次重试创建 Execution，记录 `sandbox_id`、`lease_generation`、状态、结果与用量。
- 等待唤醒恢复同一 Execution；自动/手动重试新建 Execution；取消与超时正确收尾。
- 验收：一次任务三次重试产生三条 Execution，Checkpoint 仍按任务恢复。

### S8 策略强制、用量与证明

- 文件系统、网络、凭证、权限、资源、输出配额逐项强制。
- 采集 `sandbox_usage`，生成 `sandbox_attestation` 与规范摘要。
- 发布 `sandbox.*` / `execution.*` 事件，仅启用时派发。
- 验收：每项策略正反例；证明与实际措施一致；事件不含实现细节。

### S9 测试与文档

- 安全：宿主文件读取、未授权网络、凭证泄露、资源耗尽、输出超配额、跨信任 Workspace。
- 兼容：Memory / SQLite / Redis 三后端无沙箱任务行为与性能不回退。
- 文档：安装、平台矩阵、命令模型、Workspace 载体、失败关闭与运维要求。

## 15. 平台与依赖

| 平台 | OCI 后端 | 进程后端 | 默认行为 |
| :--- | :--- | :--- | :--- |
| Linux | 支持 | 支持 | 按策略选择 |
| Windows | 需 Docker Desktop / WSL2 | 不支持 | 无运行时则拒绝 |
| macOS | 需容器运行时 | 不支持 | 无运行时则拒绝 |

1.0 不新增 Python 依赖：OCI 与进程 Adapter 只调用宿主机 CLI；Workspace 的 `local`
后端只使用标准库。`neotask[sandbox]` 保留为后续 SDK 与对象存储后端的依赖入口。

## 16. 风险与待确认

- Docker daemon 是高权限组件，威胁模型需明确宿主进程可信、沙箱内代码不可信。
- runsc / kata 的最低内核与运行时版本需要实测。
- 租约过期、暂停超时与销毁的默认值需要运维确认（建议 `lease_ttl=300s`、`paused_ttl=600s`）。
- Workspace 配额、快照与对象存储后端的语义在 1.1 定稿。
- 输出产物较大时的交付方式（直接返回、本地存储、宿主上传）。
- 镜像预热与本地缓存策略。
- `stdout` / `stderr` 截断上限默认值（建议 1 MiB，可配置）。

## 17. 完成标准

- Sandbox 可独立创建、绑定、解绑、暂停、恢复、销毁；生命周期不依附 Task。
- 一沙箱同时只有一个独占租约；旧 generation 无法写入。
- Workspace 可跨沙箱保留；销毁 Sandbox 不删除 Workspace。
- `UNTRUSTED` 缺策略、策略非法、带策略缺规格、运行时不可用均被拒绝。
- 不可信代码无法逃逸到宿主进程、文件系统、网络或凭证。
- OCI 与进程后端不互相降级；`MICROVM` / `WASM` / `REMOTE` 明确拒绝。
- 每次 Execution 都有 `execution_id`；重试新建、等待恢复同一；证明与用量可复核。
- 无沙箱任务的行为、性能和公开 API 不回退。

## 18. 1.1 规划边界

- 沙箱池：预创建、预热、自动分配与回收。
- 共享租约与只读 Workspace 共享。
- Workspace 快照、对象存储后端与宿主路径白名单后端。
- Execution 公共创建/取消/查询 API、沙箱指标与操作台。
- 仍为单节点能力，不实现跨节点调度或多租户治理。
