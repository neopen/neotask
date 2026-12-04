# NeoTask v1.8.0 沙箱执行器实施计划

> 状态：规划中，尚未实现  
> 范围来源：[neotask-roadmap.md](./neotask-roadmap.md) 七点五节  
> 契约来源：HelpenX Shared Contracts `execution-sandbox-policy`、`execution-sandbox-attestation`、`sandbox-support`、`task`、`assignment`

## 1. 目标

让宿主在处理模型生成代码或命令、第三方文件、外部工具输出等不可信内容时，能够把任务放进受控环境执行，同时保持：

- 核心包零额外运行时依赖，沙箱作为可选 extra。
- 默认执行语义不变，现有 `thread` / `process` / `async` 用户不受影响。
- 策略无法满足时 fail-closed，不回退普通执行器。
- 执行完成后可回报与策略一致的执行证明。

## 2. 范围

### 做

- `neotask[sandbox]` extra 与 `SandboxExecutor`。
- `CONTAINER` 与 `PROCESS` 两种隔离后端，`MICROVM` 预留端口。
- 文件系统、网络、凭证、资源、输出配额强制。
- `execution_trust` / `sandbox_policy` 输入校验。
- `sandbox_attestation` 生成与策略摘要。
- 2.0 注册时上报 `sandbox_support`。

### 不做

- DAG 编排、任务下发、跨节点调度。
- 多租户配额、集群级沙箱池、Kubernetes 集成。
- 根据任务内容自动推断信任级别。
- 替宿主实现出口代理、DNS pinning 或证书校验。

## 3. 契约映射

| 契约字段 | NeoTask 位置 | 规则 |
|---|---|---|
| `execution_trust` | 任务保留元数据 `data.__helpenx__` | `UNTRUSTED` 必须有策略；不得按 `task_type` 推断 |
| `sandbox_policy` | 同上 | 存在即强制执行；缺失/非法时以 `SANDBOX_UNAVAILABLE` 拒绝 |
| `sandbox_support` | 2.0 `runtime-registration` | 声明支持的隔离维度、模式与资源上限 |
| `sandbox_attestation` | 执行结果 | 成功且带策略时必填 |

策略摘要规则与 NeoFlow 保持一致：UTF-8、紧凑 JSON、对象键字典序排序、省略未声明字段，输出 `sha256:<64 hex>`。

## 4. 任务拆分

### S1 契约映射与提交参数

- 从 `data.__helpenx__` 解析 `execution_trust`、`sandbox_policy`。
- 提供 1.x 本地 API 的显式参数，不要求接入 NeoFlow。
- 拒绝未知信任级别、非法枚举、`UNTRUSTED` 缺策略、`ALLOWLIST` 缺主机。
- 验收：非法输入返回稳定错误码，任务不进入执行队列。

### S2 SandboxExecutor 端口与工厂

- 定义 `SandboxRuntime` 端口：准备环境、执行、销毁、获取证明。
- `SandboxExecutor` 实现 `TaskExecutor`，注册到 `ExecutorFactory`。
- 无可用运行时、extra 未安装、权限不足时 fail-closed。
- 验收：工厂可创建执行器；缺少运行时拒绝任务且无普通执行器回退。

### S3 容器后端

- 使用 OCI 容器运行时（Docker/Podman 或兼容接口）。
- 只挂载临时目录；输入只读挂载；禁止宿主路径透传。
- 网络模式 `DENY_ALL` / `ALLOWLIST`。
- 非 root、只读根文件系统、能力裁剪、资源上限。
- 验收：不可信代码无法访问宿主文件、网络与宿主环境凭证。

### S4 进程隔离后端

- Linux 命名空间隔离（bubblewrap / nsjail / 等价实现）。
- 作为容器不可用时的降级选择，但不得弱于策略要求。
- Windows/macOS 明确不支持时拒绝，不静默降级。
- 验收：策略要求 `PROCESS` 时可运行；要求 `CONTAINER` 时进程后端必须拒绝。

### S5 策略强制

- 文件系统：`EPHEMERAL` / `READ_ONLY_INPUTS`。
- 网络：`DENY_ALL` / `ALLOWLIST`。
- 凭证：`NONE` 剥离环境；`TASK_SCOPED` 只注入任务引用凭证。
- 资源：CPU、内存、磁盘、进程数、墙钟时间。
- 输出：字节数与产物数量上限；超限终止并回报失败。
- 验收：每项策略都有正例与反例测试。

### S6 执行证明

- 成功后生成 `sandbox_attestation`：隔离强度、网络/文件系统/凭证模式、运行时、策略摘要。
- 摘要实现与契约一致，跨语言可复核。
- 执行失败、初始化失败或策略无法满足时不伪造证明。
- 验收：证明与策略一致时可被 NeoFlow 校验；降级或摘要不一致被拒绝。

### S7 注册与能力上报（2.0）

- 在 `runtime-registration` 中上报 `sandbox_support`。
- 1.x 以实例元数据暴露同一能力集合。
- 能力变化时重新注册或刷新声明。
- 验收：缺少 `sandbox_support` 的实例不承接带策略任务。

### S8 测试与文档

- 单元：策略解析、摘要、证明、错误码。
- 集成：容器与进程后端各一组端到端用例。
- 安全：宿主文件读取、未授权网络、凭证泄露、资源耗尽、输出超配额。
- 兼容：Memory / SQLite / Redis 三后端无策略任务行为与性能不回退。
- 文档：extra 安装、平台支持矩阵、失败关闭语义、运维要求。

## 5. 平台与依赖

| 平台 | 容器后端 | 进程后端 | 默认行为 |
|---|---|---|---|
| Linux | 支持 | 支持 | 按策略选择 |
| Windows | 需 WSL2/容器运行时 | 不支持 | 无运行时则拒绝 |
| macOS | 需容器运行时 | 不支持 | 无运行时则拒绝 |

沙箱相关依赖只存在于 `neotask[sandbox]`，核心包依赖保持 `aiosqlite` + `croniter`。

## 6. 风险与待确认

- 容器运行时权限与 rootless 模式在不同发行版差异较大，需要明确最低内核与运行时版本。
- `ALLOWLIST` 的 DNS 解析与出口代理由谁提供需要部署侧约定；NeoTask 只消费策略，不内置出口网关。
- 输出产物可能很大，需明确是直接返回、写本地存储还是交给宿主上传。
- Windows 桌面端是否需要沙箱能力尚未确认；当前按“无运行时则拒绝”处理。

## 7. 完成标准

- `UNTRUSTED` 缺策略、策略非法、运行时不可用均被拒绝。
- 不可信代码无法逃逸到宿主进程、宿主文件系统、宿主网络或宿主凭证。
- 带策略任务成功后证明可被 NeoFlow 校验。
- 无策略任务的行为、性能和公开 API 不回退。
- 文档明确平台支持矩阵与失败关闭行为。
