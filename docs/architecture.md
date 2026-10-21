# LogVault 架构与开发指南

本文描述仓库当前实现的组件边界、归档与恢复主流程、核心不变量和日常开发方式。它以代码和部署样例为准；README 中的 PCI DSS 目标设计包含一些尚未实现或尚未生产验收的要求，不能把目标设计当成当前运行能力。

## 1. 项目边界

LogVault 的目标是把 VictoriaLogs 的日期分区快照归档到 S3，并支持按权威提交恢复。当前仓库实现了归档命令、快照 Sidecar、S3 状态和对象存储、Kubernetes Lease、独立的完整性账本 HTTP 服务以及恢复命令。

仓库只构建一个 `logvault` 二进制，通过子命令选择一个进程角色。部署时通常仍会运行多个独立进程：Controller、VictoriaLogs Pod 内的 Sidecar 和 Ledger 服务各自使用同一镜像的不同子命令。单一二进制不代表这些角色共享进程、权限或生命周期。

当前尚未实现的是可信 receipt 生成端。Vector 不需要把日志发给 LogVault：Vector 仍将日志写入两个 VictoriaLogs；如果需要用 Ledger 证明采集覆盖，某个能观察 source 批次和 sink 投递结果的可信组件才需要向 Ledger 提交少量元数据（批次 ID、序号范围、摘要、目标 ACK），而不是原始日志。这个组件可以是 Vector 内的扩展，也可以是与 Vector 投递链路协同的独立适配器，具体边界尚待设计。`deploy/vector-file-source.toml` 只是 Vector 0.39.0 双写和 file-source ACK 设置样例，不会自动把 ACK 写入 Ledger。当前 Ledger writer 仍由调用方声明投递结果，因此 `verified` 只表示账本内收据、封账范围和投递声明满足规则，不是原始日志端到端无丢失证明。

## 2. 总体架构

```mermaid
flowchart LR
    V[Vector file source\n持久化 checkpoint / 双 sink] --> A[VictoriaLogs A\n独立 PVC]
    V --> B[VictoriaLogs B\n独立 PVC]
    E[可信 receipt 生成端\n未来组件 / 可选适配器]
    A -. 投递结果 .-> E
    B -. 投递结果 .-> E

    subgraph LP[LogVault 进程 / 统一 logvault 二进制]
      C[archive 子命令\n归档状态机与调度]
      S[sidecar 子命令\n快照 HTTP API]
      L[ledger 子命令\n收据与 proof HTTP API]
      R[restore 子命令\n校验并下载]
    end

    A --> S
    B --> S
    C -->|Bearer + HTTPS / Range| S
    C -->|按分区获取与续约| K[Kubernetes Lease]
    C -->|读取 proof| L
    E -. 仅收据元数据 .-> L
    L -->|ETag CAS| M[(可变 Ledger 状态 Bucket)]
    C -->|ETag CAS| Q[(可变 Archive 状态 Bucket)]
    C -->|不可变版本 / Object Lock| O[(归档 S3 Bucket)]
    R -->|读权威状态和精确对象版本| Q
    R -->|验证 Manifest / Commit / SHA-256| O
```

数据原则上留在各自 Region。远端 Sidecar 部署模式下，归档 Controller 不挂载 VictoriaLogs PVC；它通过 Sidecar 的认证 API 获取快照清单和文件范围。同进程双根目录模式则要求 Archive 进程可访问两份快照根目录。Sidecar 与对应 VictoriaLogs 容器共享 Pod 内的快照卷和 Pod 身份，但远端 Controller 使用自己的 Kubernetes 与 S3 身份。

## 3. 组件职责

| 组件 | 代码位置 | 负责什么 | 不负责什么 |
|---|---|---|---|
| Cobra CLI | `cmd/logvault` | 唯一可执行入口、信号取消、子命令分派 | 业务状态机 |
| Archive command | `internal/command/archive` | 读取配置，组合 Lease、账本 verifier、VictoriaLogs source、S3 adapter、调度器和告警 | 通用归档规则本身 |
| Archive core | `internal/archive` | 分区归档状态机、快照读取、SHA-256、Manifest、提交修复、恢复、调度和指标 | 具体云 SDK 或 Vector 接入 |
| Snapshot Sidecar | `internal/command/sidecar`、`internal/snapshotapi`、`internal/vlogs` | 调用 VictoriaLogs 快照 API；受控地列举、创建、读取和删除快照文件 | S3、Ledger、Lease 和归档提交 |
| S3 store | `internal/s3store` | 不可变对象、精确版本读、Object Lock 元数据、条件写、可恢复 multipart、上传速率限制 | 归档状态语义 |
| Archive state adapter | `internal/archive/s3_adapters.go` | 把归档 state 通过独立可变 Bucket 的 ETag 条件写入实现 CAS | 跨对象事务 |
| Lease manager | `internal/kubelease` | 每个 `region/date` 获取、续约、释放 Kubernetes Lease；租约丢失时取消任务 | 持久化提交决定或 S3 事务 |
| Ledger service | `internal/command/ledger`、`internal/ledger` | 认证收据、封账和 proof API；用 S3 ETag CAS 持久化每日期状态 | 接收原始日志、判断 writer 声明是否真实 |
| Ledger client | `internal/ledgerhttp` | Archive 读取 proof；提供可信 receipt 生成端写 receipt/seal 的 HTTP 客户端 | 观察 Vector ACK 或生成 receipt 的适配器 |
| Restore command | `internal/command/restore`、`internal/archive/restore.go` | 定位权威 generation、验证对象版本与校验和、写入新的隔离目录 | 覆盖在线 VictoriaLogs 数据目录或启动恢复实例 |
| Alert webhook | `internal/alert` | 重试耗尽时发送经过字段限制的告警事件 | 通用错误转发或原始日志传输 |

## 4. 进程与部署模型

```text
同一个镜像：/usr/local/bin/logvault
  logvault archive --schedule   -> Controller / Worker 进程
  logvault sidecar              -> VictoriaLogs Pod 中的快照 Sidecar
  logvault ledger               -> 独立账本 HTTP 服务
  logvault restore ...          -> 一次性恢复操作
```

命令需要各自的环境变量和权限。不要因为它们由同一二进制构建，就把 Sidecar 的卷访问权限、Ledger writer token、Controller 的 S3/Lease 权限合并到一个 Pod。`deploy/archive-controller.yaml` 仅是 Controller Deployment 示例；仓库没有完整的 Ledger、Sidecar、Service、NetworkPolicy 或云 IAM 生产部署清单。

归档可运行在两种 A/B 模式：

1. **同进程双根目录**：一个 Archive 进程可以读取 A、B 两套本地快照目录。A 为首选；切换前需要检查 A 的健康状态并由所选来源分别通过 Ledger proof。此模式要求同一进程能访问两份快照存储。
2. **双 Worker**：A、B 各自运行 Archive Worker，只挂载自己的 PVC；两者共享 Region/分区身份、Lease、状态 Bucket、归档 Bucket 和 Ledger 视图，Lease holder 不同。B 先探测 A；A 健康时 B 跳过，A 不健康时 B 才尝试从自己的 PVC 归档。

两种模式互斥。双 Worker 的健康检查是时间点判断：A 的 `/metrics` 可达不等于 A 能成功完成归档，也不能提供跨健康检查的原子故障切换。该模式目前是命令级 Worker 行为，不是自定义 Kubernetes Controller。

## 5. 归档核心流程

调度器在启动时补扫，从配置的起始日期处理分区结束至少 48 小时的日期；之后按 UTC 每日运行。单分区 `logvault archive --partition YYYYMMDD` 与调度器最终调用同一个归档服务。

```mermaid
sequenceDiagram
    participant W as Archive Worker
    participant K as Kubernetes Lease
    participant S as State Bucket
    participant V as "Sidecar / VictoriaLogs"
    participant L as Ledger proof API
    participant A as Archive S3 Bucket

    W->>K: Acquire partition Lease
    K-->>W: Lease context + fencing token
    W->>S: Load state and ETag
    W->>L: Verify(region date, source instance)
    L-->>W: proof + ledger reference
    W->>V: Create snapshot And list files ;
    W->>S: CAS SNAPSHOTTED / UPLOADING + checkpoints
    loop Each snapshot file
      W->>V: Read file using bounded ranges
      W->>A: Multipart upload with checksum and retention
      A-->>W: Object version and checksum metadata
      W->>S: CAS upload progress / object reference
    end
    W->>A: Put immutable manifest
    W->>S: CAS pending commit decision
    W->>A: Put immutable commit marker
    W->>S: CAS committed generation
    W->>V: Delete snapshots after commit
    W->>S: CAS cleanup result
    W->>K: Release Lease
```

常见状态路径为 `LOCKED → SNAPSHOTTED → UPLOADING → VERIFIED → UPLOADED → COMMIT_DECIDED → COMMITTED`。异常可能产生 `FAILED` 或 `NEEDS_RECONCILIATION`；`PENDING` 也在状态模型中定义。状态模型见 `internal/archive/model.go`，转移和修复逻辑见 `internal/archive/service.go`。

关键不变量：

- 先获得分区 Lease，再改变对应归档状态；Lease 续约失败会取消持有者的工作。
- Lease 负责降低同分区并发；真正的持久化并发保护由状态 Bucket 的 ETag CAS 提供。二者不可互相替代。
- 首次归档与替换归档都要验证所选来源的 completeness proof。替换已提交分区还必须有 `late_data_ref`，否则进入人工 reconciliation，不覆盖已有提交。
- 上传过程保存 multipart checkpoint；重启后以 S3 `ListParts` 结果对账。快照和未完成上传在提交前不能被当作已完成归档清理。
- Manifest 保存来源、attempt、generation、fencing token、账本引用、文件路径、大小、SHA-256、对象版本及保留截止时间。
- `COMMIT_DECIDED` 是持久化提交决定。进程在写 `commit.json` 前后失败时，下一持有者先修复同一 pending commit，不能擅自换来源或换 attempt。
- 恢复只读状态指向的 committed generation，并按 Manifest 中的精确 S3 version ID 读取；恢复先写临时目录，全部验证成功后再发布新目录。
- 任何失败都不能让未完成的快照被误删，也不能让未验证的数据成为权威 generation。

归档对象位于 `partition=<date>/attempt=<id>/` 前缀下，文件位于 `data/` 子路径；同一 attempt 还写入 `manifest.json` 和 `commit.json`。状态对象位于独立可变状态 Bucket，key 使用分区 ID 的 SHA-256 摘要。归档 Bucket 与状态 Bucket 必须分开：前者启用版本控制和 S3 Object Lock，后者需要支持条件更新，不能启用会阻断覆盖的默认 Compliance retention。

## 6. 快照 Sidecar 与文件传输

Sidecar 调用 VictoriaLogs 内部 partition snapshot create/list/delete API，并将快照路径限制在配置的存储根目录。Controller 侧 `snapshotapi.Client` 使用 Bearer token；非 loopback HTTP 被拒绝，远程连接必须 HTTPS，并且客户端不跟随重定向以避免跨主机转发 token。

主要路由：

| 方法与路径 | 用途 |
|---|---|
| `POST /v1/snapshots` | 创建指定日期分区快照 |
| `GET /v1/snapshots` | 列举快照 ID |
| `DELETE /v1/snapshots?snapshot_id=...` | 删除精确快照 |
| `GET /v1/snapshot-files?snapshot_id=...` | 列举常规文件及大小 |
| `GET /v1/snapshot-file?snapshot_id=...&path=...` | 读取文件，支持 HTTP Range |

服务端拒绝路径穿越和符号链接；客户端对 Range 响应的偏移、长度和文件总长进行检查。传输快照数据使用有界读取，避免把大文件完整加载进内存。若 Snapshot source 与 Controller 共享本地文件系统，可走本地读取；远程 Sidecar 模式实现 `SnapshotFileSource`，通过范围请求流式读取。

## 7. Ledger 账本与信任边界

Ledger 为每个日期保存 receipts 与 target seals，底层使用单独的可变 S3 Bucket 和 ETag CAS。写接口使用 writer token，读 proof 使用独立 reader token；两者至少 32 字节且必须不同。HTTP 服务的 TLS 由受信任 ingress 提供。

| 方法与路径 | 身份 | 功能 |
|---|---|---|
| `POST /v1/receipts` | writer | 写入 batch ID、闭区间序号、payload SHA-256 和各 target 投递布尔值 |
| `POST /v1/partitions/{date}/targets/{target}/seal` | writer | 声明目标应覆盖的首尾序号；`sealed_by` 由服务端配置的 writer ID 赋值 |
| `GET /v1/partitions/{date}/sources/{source}/proof` | reader | 检查有 seal，序号覆盖连续，且覆盖内的该 target 投递均为成功 |

相同 batch ID 的相同 receipt 可幂等重试；同 ID 不同内容、重叠序号区间、无效摘要或 seal 边界倒退会被拒绝。晚到 receipt 会由 Ledger 标记为相关 target 的 late data，并在 proof 中返回引用，以便归档替换流程识别。

账本不存储原始日志，也不会主动连接 Vector。HTTP 身份认证只确认请求持有某个 token；它不能证明 writer 真的观察了 sink ACK、receipt 摘要对应真实事件或 source 序号没有跳过。如果“归档前必须证明采集完整”是产品要求，就需要在能观察这些事实的可信边界生成 receipt，并调用 Ledger API；它可以是 Vector 扩展，也可以是协同适配器，不要求 Vector 核心直接请求 LogVault。现有 `internal/ledgerhttp.Writer` 只是 HTTP 客户端，不会观察 source/sink 状态或生成 receipt。若需求只包含“归档对象与快照文件校验”，则不需要 Vector→Ledger receipt 链路，但当前 Archive 服务仍强制查询 proof，需要先调整该依赖和产品保证。

## 8. 失败、重试与恢复语义

| 失败点 | 当前处理 |
|---|---|
| 获取 Lease 前取消 | 返回；不开始归档 |
| Lease 续约失败 | Lease context 取消，后续持久化应失败；下一持有者读取状态 |
| 快照或文件读取失败 | 记录失败，保留快照供重试，不发布提交 |
| MPU 上传过程中退出 | 状态保留 Upload ID/part checkpoint；重启与 S3 ListParts 对账 |
| Manifest 上传后、commit 决定前退出 | 还未发布权威 generation，可按状态安全重试 |
| `COMMIT_DECIDED` 后退出 | 下一执行者修复同一个 commit marker 和 generation |
| 快照删除失败 | 归档仍可已提交；记录清理失败并允许后续重试 |
| proof 不存在或不完整 | fail closed；不把归档标成 verified |
| 替换缺少 late data proof | 进入 `NEEDS_RECONCILIATION`，不覆盖已有权威归档 |
| 调度尝试耗尽 | 写标准错误；可选发送有限字段 webhook；下次日扫再次重试 |

Lease 的健康切换和 `archive_generation` 的提交决策不是一个事务；生产环境应进行 Lease 过期、进程中断、S3 条件写冲突、MPU 中断及待提交恢复故障注入。

## 9. 本地开发与验证

在仓库根目录运行：

```sh
rtk go run ./cmd/logvault --help
rtk go run ./cmd/logvault archive --help
rtk go run ./cmd/logvault sidecar --help
rtk go run ./cmd/logvault ledger --help
rtk go run ./cmd/logvault restore --help

rtk go test ./...
rtk go vet ./...
```

本地 MinIO Bucket 初始化、S3/归档/Ledger 集成测试、Docker 镜像和 VictoriaLogs 到恢复查询演练详见[本地开发说明](local-development.md)。Tagged integration 测试需要相应环境变量和 MinIO；VictoriaLogs 恢复演练还需要 Docker。普通单元测试通过不能替代这些外部边界验证。

### 常见开发任务

| 变更 | 从哪里开始 | 应验证什么 |
|---|---|---|
| 增加 CLI 命令 | `cmd/logvault/main.go` 与新的 `internal/command/<role>` | CLI help/dispatch、命令包单测、统一二进制构建 |
| 改归档状态或提交规则 | `internal/archive/model.go`、`service.go` | 状态机单测、CAS 冲突、故障窗口和提交恢复测试 |
| 改对象格式/上传 | `internal/s3store`、`internal/archive/s3_adapters.go` | checksum、精确版本、retention、MPU resume 的 MinIO integration tests |
| 改 Lease | `internal/kubelease` | fake Kubernetes client 下创建、过期接管、续约失败取消；生产集群行为仍需验收 |
| 改快照 API | `internal/snapshotapi`、`internal/vlogs` | 认证、路径穿越/符号链接、Range、TLS/redirect、目标 VictoriaLogs 版本 drill |
| 改 Ledger proof | `internal/ledger`、`internal/ledgerhttp` | 缺口、重叠、ACK=false、seal、CAS 并发及 writer/verifier HTTP integration |
| 改恢复逻辑 | `internal/archive/restore.go`、`internal/command/restore` | 精确版本、损坏对象、路径安全、目标目录已存在，以及完整恢复查询 drill |
| 改部署配置 | `deploy/` | YAML/TOML 语法、容器参数、权限和目标集群 dry-run/验收 |

实现新行为时优先扩展 `internal` 中的接口与纯业务逻辑，再由 `internal/command` 装配配置和依赖。修改状态模型或 Manifest 时要考虑已持久化旧版本的兼容性；变更 S3 key、状态 schema 或 Ledger proof contract 时，应先定义迁移与向后兼容策略。

### 新的端到端行为建议

1. 明确输入身份、稳定序号、重试、ACK 与故障重放语义。
2. 为成功、重复、乱序、缺口、进程中断及并发冲突写单元测试。
3. 在对应 port/adapter 边界添加 MinIO、HTTP 或 fake Kubernetes 集成测试。
4. 修改 CLI 时同时更新帮助、环境变量说明和部署示例。
5. 使用 `rtk go test ./...`、`rtk go vet ./...`；按改动边界运行 tagged integration 或真实 VictoriaLogs 恢复演练。
6. 报告验证范围：区分代码单测、本地 MinIO、容器构建、Vector 行为验证和生产集群验收。

## 10. 安全和生产验收边界

- 归档对象 Bucket 与可变 state Bucket 必须分离；归档桶启用版本控制和 Compliance Object Lock，普通运行身份不应有删除或绕过留存权限。
- Sidecar API 只允许可信 Controller 访问，远程流量使用 TLS，Bearer token 放入 Secret。快照卷只挂载给对应 VictoriaLogs Pod 与 Sidecar。
- Ledger reader/writer token 分离；writer token 仅交给可信采集器，Reader token 仅交给查询 proof 的归档侧。
- 生产使用云工作负载身份和最小 RBAC；不要将长期静态凭据烘焙进镜像或配置库。
- Sidecar API、Ledger API、归档 metrics 与 webhook ingress 应通过 NetworkPolicy/TLS/授权限制访问。当前 archive metrics endpoint 无认证，指标只保存在进程内。
- 通过本地 MinIO 和固定 VictoriaLogs 镜像的演练，不等于生产 Region、真实 S3/KMS/IAM、目标 Vector 版本、生产网络或长周期保留清理验收。
- 上线前仍需验证可信 Vector ACK/重放适配器、双 Sink 故障行为、目标集群部署、S3/IAM/KMS/Object Lock 策略、跨副本限速策略、超过在线保留期的恢复及数值化 RPO/RTO。

## 11. 相关资料

- [主设计文档](../README.md)：需求、目标架构、威胁边界和上线验收清单。
- [本地开发说明](local-development.md)：MinIO、集成测试、镜像、Ledger API 和恢复演练操作步骤。
- [Archive Controller 样例](../deploy/archive-controller.yaml)：双副本 Controller 的示范参数，不是完整生产清单。
- [Lease RBAC 样例](../deploy/archive-worker-rbac.yaml)：按分区获取 Lease 所需的示例权限。
- [Vector file source 样例](../deploy/vector-file-source.toml)：Vector 0.39.0 file source、checkpoint、acknowledgement 和双 sink 配置示例。
