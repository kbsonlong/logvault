# LogVault — PCI DSS 审计日志归档平台设计文档

**项目名称：** LogVault  
**项目定位：** 基于 VictoriaLogs 和 Amazon S3 Object Lock 的安全审计日志归档平台  
**版本：** 1.2  
**部署区域：** 美国、新加坡、香港  
**在线日志保留：** 至少 93 天  
**正式归档保留：** 至少 366 天  
**归档策略：** 两个 VictoriaLogs Single 在线双写，每个 Region 每天一份正式 S3 归档  
**任务互斥：** Kubernetes Lease  
**适用场景：** PCI DSS 安全审计、日志留存、不可篡改归档和灾难恢复

## 代码实现与本地验证

仓库提供一个 `logvault` 可执行文件，通过 Cobra 子命令运行归档、快照 Sidecar、账本 HTTP 服务和恢复工具。Kubernetes 中仍按职责运行独立进程，例如 Controller 使用 `logvault archive --schedule`，Sidecar 使用 `logvault sidecar`，Ledger 使用 `logvault ledger`；Restore 使用 `logvault restore --partition <region>/YYYYMMDD --destination <new-directory>`。唯一 CLI 入口位于 `cmd/logvault`，命令实现位于 `internal/command/{archive,sidecar,ledger,restore}`；Docker 镜像只构建和包含统一的 `/usr/local/bin/logvault`。

组件职责、数据流、状态机、故障语义和开发步骤见[整体架构与开发指南](docs/architecture.md)。

命令层支持同一进程访问双 PVC 的 A 首选/B 接管，也支持各自挂载本地 PVC 的 A/B 双 Worker 健康门控；当前还没有自定义 Kubernetes Reconciler 或持久化任务队列，也没有经过目标集群验收的完整生产部署。`internal/archive` 提供归档状态机、完整性验证接口、清单、提交流程和 UTC 分区扫描调度器；`internal/s3store` 提供带 Object Lock 的对象写入、S3 条件状态更新、可恢复 multipart 和单实例上传限速；`internal/vlogs` 封装 VictoriaLogs 快照 API；`internal/kubelease` 提供按分区互斥、续约和丢锁取消。`deploy/archive-controller.yaml` 是远端 Sidecar 模式的双副本 Deployment 示例；`deploy/archive-worker-rbac.yaml` 提供 worker 所需的最小 Lease RBAC 示例。两者都需要按目标集群补齐身份、TLS、网络策略和存储权限并完成验收。

`logvault ledger` 与 `internal/ledger` 提供独立的 S3 持久化账本 proof HTTP 服务，当前有三类接口：`GET /v1/partitions/{YYYYMMDD}/sources/{source_instance}/proof` 用只读 token 查询完整性 proof；`POST /v1/receipts` 用 writer token 写入一个批次的 ID、连续序号范围、payload SHA-256 和各目标交付状态；`POST /v1/partitions/{YYYYMMDD}/targets/{target}/seal` 用 writer token 封存该目标应覆盖的序号边界，`sealed_by` 由服务端的 writer ID 指定。服务拒绝重叠序号区间和内容不一致的重复 batch ID，通过 S3 ETag 条件更新解决并发写入；proof 只有在存在 seal 且范围内的序号连续、对应目标交付均为成功时才返回 `verified: true`。读 proof 的 `LOGVAULT_LEDGER_BEARER_TOKEN` 与写入收据/封账的 `LOGVAULT_LEDGER_WRITER_TOKEN` 必须不同。它不接收或存储原始日志，也不会独立核验 writer 提交的摘要、序号和交付结果；当前尚未接入 Vector source/sink ACK 或独立事件采集端，因此 `verified` 表示账本记录自洽，不等于原始事件已被独立证明无丢失或账本不可篡改。`internal/ledgerhttp` 客户端请求 proof 时校验响应结构和请求身份绑定；HTTPS 为默认要求，仅允许本机回环地址使用 HTTP。迟到数据补档还必须提供 `late_data_ref`，归档库会检查该引用非空并写入 Manifest，但不会核验其目标内容。

`logvault archive --partition YYYYMMDD` 是一次性、fail-closed 的 in-cluster 入口；`logvault archive --schedule` 可在 VictoriaLogs worker 进程内按 UTC 时间扫描配置起始日期至满足“分区结束后 48 小时”的候选分区，启动时先补扫，并对失败分区退避重试。调度参数和可选告警配置见本地开发说明。该调度器每日从起始日期重新扫描，依赖归档状态幂等跳过已提交分区；耗尽重试时写入 stderr，并可向配置的 webhook 发送不含原始错误或凭据的固定事件。命令要求 Kubernetes Lease、VictoriaLogs 快照目录、归档与状态 S3 Bucket、账本 proof API 及相关凭据均已配置；当前 RBAC 文件只示范 Lease 权限，不是完整的生产 Deployment、ServiceAccount 身份配置或对象存储策略。

当前 `S3StateStore` 使用独立的可变 Bucket 和条件写入实现状态 CAS；状态记录不能写入启用了默认 Compliance 保留的归档 Bucket。目标设计允许用 DynamoDB 等状态存储实现相同的条件更新语义，生产环境的状态存储选型、权限和故障恢复仍需落地。

快照文件通过 multipart 分片上传，分区状态持久化 Upload ID 和分片进度。任务重启后以 S3 `ListParts` 的结果为准补齐未完成部分；完成后仍会读取精确对象版本并核对 SHA-256。`s3store.Config.UploadBytesPerSecond` 限制单个 `Store` 实例的 S3 上传字节速率；`LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND` 限制一次归档任务中的快照读取、源文件哈希、multipart 分片校验/上传读取和 S3 对象复核读取，设为 `0` 表示不限速。两项限速都只在当前进程/任务内生效，不提供跨多副本的全局带宽配额。分片大小默认为 8 MiB，S3 非末尾分片不得小于 5 MiB。

`archive.DownloadCommittedArchive` 和 `logvault restore` 可以按状态中的权威 generation 读取精确提交和对象版本，校验 Manifest、留存信息、文件大小与 SHA-256，并将快照写入新的隔离目录；命令不会覆盖已有目录，也不会直接改写 VictoriaLogs 数据目录。已用 VictoriaLogs v1.53.0 和本地 MinIO 完成快照归档、恢复到新实例并查询 marker 的集成演练；目标生产版本、部署配置、超过在线保留期后的恢复、重启及保留清理周期复查和批准的 RTO 证据仍待验证。

双 Worker 模式下，A Worker 使用 A 自己的 source ID 和 PVC；B Worker 使用 B 自己的 source ID 和 PVC，并设置 `LOGVAULT_ARCHIVE_STANDBY_PREFERRED_URL` 指向 A 的 VictoriaLogs 服务地址。B 会在每个分区归档前及获取分区 Lease 后检查 A 的 `/metrics`；A 可达时 B 正常跳过，不重试、不发失败告警；只有探测失败时 B 才从本地快照根目录执行归档，且必须以 B 的 source ID 通过账本 proof。两个 Worker 必须针对相同 Region/分区身份使用同一 Kubernetes namespace、Lease 名称、状态 Bucket、归档 Bucket 和账本视图，同时配置不同的 Lease holder 身份，并各自获得只访问本地 PVC 所需的权限。租约后的健康检查能避免 B 等待 Lease 期间 A 恢复造成的立即切源，但健康判断仍是时间点检查；`/metrics` 可达只代表端点健康，不代表 A 的归档、完整性校验或账本提交一定成功，因此这不是“主端无法提交时自动接管”的原子协调协议。该模式消除了同进程挂载两份 PVC 的要求，但仍不能替代生产 Controller、Pod 部署、故障恢复策略和长周期验收。

另一种进程级 A/B 接管模式通过 `LOGVAULT_SECONDARY_SOURCE_INSTANCE`、`LOGVAULT_SECONDARY_SNAPSHOT_ROOT` 和 `LOGVAULT_SECONDARY_VICTORIALOGS_URL` 配置 B（可选 `LOGVAULT_SECONDARY_VICTORIALOGS_AUTH_KEY`）。它只适用于同一进程能访问 A、B 两份快照根目录的情况；A 不健康或 A 归档失败且健康探测失败时才尝试 B。双 Worker 与同进程双根目录模式互斥，不能同时配置。

Docker MinIO 初始化、Bucket 权限、一键 S3 集成测试和 VictoriaLogs 恢复查询演练见[本地 MinIO 开发说明](docs/local-development.md)。生产接入仍需将账本写入端绑定到可信采集器并验证 Vector ACK/重放语义，完善并在目标集群验收 A、B PVC 的 Controller/Sidecar 部署，明确多副本全局限速，并完成目标 VictoriaLogs 版本的长周期恢复演练与数值化 RPO/RTO 验收。不能把本地 MinIO 测试、writer 自报的账本收据或单机调度验证视为生产验收。

---

## 1. 项目目标

LogVault 负责将 VictoriaLogs 在线日志安全地归档到 Amazon S3，并提供可追溯的归档清单、完整性验证、任务故障恢复和审计证据。

项目需要解决以下问题：

1. 每个 Region 部署两个独立 VictoriaLogs Single，分别位于不同 AZ。
2. Vector Agent 将相同日志双写到两个 Single。
3. 两个 Single 都至少保留 93 天在线日志，但 S3 只保留一份逻辑上的正式归档。
4. 每日归档任务具备互斥、幂等、失败重试和故障接管能力。
5. 归档对象使用 S3 Object Lock 保护，避免普通运维账号提前删除。
6. 每个正式归档都可以验证文件清单、校验和、来源和留存期限。
7. 归档任务失败时不清理唯一可恢复的临时快照。
8. 定期执行恢复演练，验证审计日志可恢复、可查询。

## 2. 总体架构

每个 Region 独立部署，不默认跨境传输原始审计日志。

```text
                       EKS Region
                           |
                     Vector Agent
                           |
                  +--------+--------+
                  |                 |
                  v                 v
           VictoriaLogs A    VictoriaLogs B
              AZ-A / PVC        AZ-B / PVC
                  |                 |
            Backup Sidecar    Backup Sidecar
                  |                 |
                  +--------+--------+
                           |
                  LogVault Archive Controller
                           |
                  Kubernetes Lease 锁
                           |
                  每个分区唯一归档任务
                           |
                 快照、上传、校验、提交
                           |
                    S3 Object Lock
                           |
                  manifest.json / commit.json
                           |
                    恢复与审计验证
```

### 2.1 组件职责

| 组件 | 职责 |
|---|---|
| Vector Agent | 对两个 VictoriaLogs Single 独立双写 |
| VictoriaLogs A | 正常情况下的首选归档来源 |
| VictoriaLogs B | 在线冗余和归档故障接管来源 |
| Backup Sidecar | 与本地 VictoriaLogs 共用 Pod 和 PVC，创建快照并通过受限 API 提供快照文件 |
| LogVault Archive Controller | 通过 Sidecar API 读取快照，管理归档状态、Kubernetes Lease、上传、重试和故障接管 |
| Kubernetes Lease | 控制每个分区归档任务的互斥执行权 |
| S3 Object Lock | 保护已归档对象在保留期内不被提前删除 |
| Manifest | 记录分区、文件清单、大小、SHA-256、来源和留存期限 |
| Audit Monitor | 监控归档失败、双写差异、采集缺失和恢复演练 |

两个 VictoriaLogs Single 是独立实例，不具备自动跨实例数据复制协议。双写是否完整必须通过采集指标和归档前对账验证。

## 3. PCI DSS 留存策略

LogVault 按 PCI DSS v4.0.1 Requirement 10.5.1 的留存目标设计：

- 审计日志至少保留 12 个月。
- 最近 3 个月的日志必须立即可供分析。
- 在线查询层至少保留 93 天，为自然月长度差异留出余量；归档恢复能力不能替代这项在线可用性要求。
- S3 对象的 Object Lock 截止时间不得早于对应 UTC 分区结束时间加 366 天，确保覆盖至少 12 个月的审计日志历史。
- 归档开启 Object Lock Compliance Mode。
- 每个归档分区都有独立清单、完整性验证结果和提交记录。
- 归档恢复必须经过校验，并保留演练证据。

PCI DSS 不强制使用 VictoriaLogs、Kubernetes Lease 或 S3 Object Lock。这些是 LogVault 为满足控制目标选择的技术方案。最终合规性由组织的 PCI 范围、内部合规团队和 QSA 确认。

参考：[PCI SSC 官方文档库（PCI DSS v4.0.1）](https://www.pcisecuritystandards.org/document_library/)

## 4. EBS PVC 与 Backup Sidecar

### 4.1 为什么不让 CronJob 直接挂载生产 PVC

AWS EBS CSI 的 `ReadWriteOnce` 通常限制一个节点上的读写挂载。若独立 CronJob 被调度到其他节点或 AZ，可能因卷挂载约束而失败。

LogVault 不让独立 CronJob 直接挂载 VictoriaLogs 的生产 PVC。

每个 VictoriaLogs StatefulSet Pod 内配置 Backup Sidecar：

```text
StatefulSet Pod
|
+-- victoria-logs
|    |
|    +-- /storage
|
+-- backup-sidecar
     |
     +-- /storage       # 与 VictoriaLogs 共用 PVC
     +-- /backup-work   # 临时工作目录
```

Sidecar 通过 VictoriaLogs 官方分区快照 API 创建快照，并从共享 PVC 提供受认证的文件清单和 Range 读取接口。Controller 使用该接口读取、校验并上传文件到 S3，因此不需要挂载 VictoriaLogs PVC；Lease、归档状态和对象存储权限留在 Controller。Sidecar API 支持创建/列出/删除快照、列出快照文件及按 Range 读取文件，所有路由均要求 Bearer Token，文件路径限制在快照根目录内。非 loopback 监听必须启用 TLS。

当前仓库已提供 `logvault sidecar` 服务和 Controller 远端 Sidecar 客户端，可用 `LOGVAULT_SIDECAR_API_URL` 与 `LOGVAULT_SIDECAR_BEARER_TOKEN` 启用；此模式下 Controller 不配置快照根目录或 VictoriaLogs 管理密钥。生产部署仍需由平台为 API 配置 TLS、Secret、网络策略和最小权限，并验证 Sidecar/Controller 的 Pod 生命周期及 PVC 故障恢复。

### 4.2 约束

- 不直接扫描正在写入的原始分区制作备份。
- 必须使用官方快照流程。
- Sidecar 和 VictoriaLogs 共用 Pod 故障域。
- EBS 或整个 Pod 损坏时，必须能够从 S3 恢复。
- A、B 分别拥有自己的 PVC 和 Sidecar。
- 备份读取和 SHA-256 计算必须限速，避免影响在线查询和写入。
- `-snapshotsMaxAge` 必须大于最长上传耗时、最大故障恢复时间和人工处理缓冲之和；自动过期时间不得短于快照保护窗口。清理任务只能删除没有活动 attempt 引用、且已确认不再需要的快照。

VictoriaLogs 快照接口应根据实际部署版本验证：

```text
POST /internal/partition/snapshot/create?partition_prefix=YYYYMMDD
POST /internal/partition/snapshot/list
POST /internal/partition/snapshot/delete?path=<snapshot-path>
```

内部管理 API 必须限制访问来源，不得暴露给普通业务网络。

参考：  
https://docs.victoriametrics.com/victorialogs/

## 5. 只归档一份的策略

### 5.1 正常流程

每个 Region、每个 UTC 日期分区只允许一个正式归档任务。

1. A 是首选归档来源。
2. A 创建分区快照。
3. LogVault 上传全部对象并验证。
4. LogVault 提交唯一正式归档状态。
5. B 不重复上传相同日期的正式归档。
6. A、B 继续各自至少保留 93 天在线数据。
7. B 作为 A 故障时的候选归档来源。

### 5.2 故障接管

B 不能只根据 A 的健康检查失败就立即接管。

接管前必须：

1. 获取该分区的 Kubernetes Lease。
2. 查询归档状态存储：若已有 `pending_commit`，接管者必须修复该提交，不得启动新的归档 attempt；若已有权威提交且没有经账本确认的迟到数据，则该日期不需要重复归档。
3. 检查 A 是否有尚未完成且尚未形成提交决定的任务，并确认 A 无法完成它。
4. 验证 B 对应分区的数据完整性及其与独立采集账本的一致性。
5. 只有账本验证通过且状态存储条件更新成功，才允许 B 为首次归档或合法的迟到日志补档创建新 attempt。

如果 A、B 数据不一致，或者无法证明 B 的分区完整，任务进入 `NEEDS_RECONCILIATION` 状态，不自动提交正式归档。

### 5.3 完整性要求

仅比较 A、B 的日志条数、分区大小或压缩后文件 SHA-256，不能证明两个实例中的逻辑日志完全相同；两实例也可能共同漏掉相同事件。

生产设计必须定义可独立核对的采集完整性基准：每条事件的稳定 ID 或来源序列号、来源清单、采集批次范围和计数、每个目标的交付状态，以及批次账本的持久化位置和保留时间。账本不能只存放在 VictoriaLogs A/B 中。账本明确返回未验证、缺失可信账本引用，或迟到数据替换缺少 `late_data_ref` 时，归档状态会持久化为 `NEEDS_RECONCILIATION`，保留现有已提交 generation、停止自动来源切换并立即告警，等待人工处理；账本网络故障则作为可重试失败处理。

Vector 双写配置必须明确 source 类型、sink ACK、持久化缓冲、重试与缓冲耗尽行为。只有支持端到端确认的 source 才能依据两个 sink 的处理结果确认上游；不支持确认的 source 不能据此承诺无损。验收需分别模拟 A、B 单个 sink 持续失败及 Agent 重启，检查重放、重复事件和最终对账结果。具体确认语义应按所用 Vector 版本和 source/sink 文档验证，参考 [Vector 端到端确认说明](https://vector.dev/docs/architecture/end-to-end-acknowledgements/)。

生产采集选用 Vector 0.39.0 `file` source 读取 Kubernetes 节点 `/var/log/containers/*.log`，而不使用不支持 source ACK 的 `kubernetes_logs` source。示例配置见 [`deploy/vector-file-source.toml`](deploy/vector-file-source.toml)：显式启用 ACK、CRI 行解析、从容器日志 symlink 文件名提取 Pod/namespace/container/runtime ID，并将相同事件送入 A/B 两个独立 Elasticsearch sink；两路各自使用持久化 disk buffer，满时 `block`，使背压保留在文件读取链路。该文件名解析只提供基础身份字段，不包含 Kubernetes API labels、annotations 或 owner references；若业务查询依赖这些字段，仍需单独增加并验收元数据补全。

部署时必须将 `/var/log/containers` 以只读方式挂载，并将 `/var/lib/vector` 持久化到节点本地存储，使 Vector 重启后保留 file checkpoint 和 sink buffer；节点存储损坏/丢失不在该保证范围内。轮转、symlink 解析、CRI partial 行、权限、重启、A/B 单路持续失败及 buffer 满行为仍需在目标 Kubernetes/Vector 版本上故障注入验收。`file` source 的 ACK 能力与两路 sink ACK 只说明 Vector 的确认和重试链路，不等于账本收据已绑定到每个真实事件：当前 ledger writer 仍接收调用方声明的批次序号与摘要，没有接入该 Vector pipeline，也不能证明真实事件未丢失或摘要与原始事件一致。参考 [Vector 0.39.0 `kubernetes_logs` source](https://raw.githubusercontent.com/vectordotdev/vector/v0.39.0/src/sources/kubernetes_logs/mod.rs#L493-L495)、[`file` source](https://raw.githubusercontent.com/vectordotdev/vector/v0.39.0/src/sources/file.rs#L378-L453) 和 [端到端 ACK 机制](https://vector.dev/docs/architecture/end-to-end-acknowledgements/)。

## 6. Kubernetes Lease 锁机制

### 6.1 设计原则

LogVault 使用 Kubernetes `coordination.k8s.io/v1` 的 Lease 作为每日分区归档任务的互斥锁。

**每个 Region 独立使用本地 Kubernetes Lease。** 美国集群的 Lease 不能直接作为新加坡或香港集群的互斥锁；三个 Region 分别管理自己的归档任务。

建议 Lease 名称：

```text
logvault-archive-20261019
```

也可以使用固定 Lease 名称，例如：

```text
logvault-archive-controller
```

如果一个 Region 同时只运行一个归档任务，固定 Lease 即可；如果需要多个日期分区并行归档，应按分区日期创建独立 Lease，并限制全局并发量。

### 6.2 Lease 示例

```yaml
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata:
  name: logvault-archive-controller
  namespace: victoria-logs
  labels:
    app.kubernetes.io/name: logvault
    app.kubernetes.io/component: archive-controller
spec:
  holderIdentity: ""
  leaseDurationSeconds: 60
  acquireTime: null
  renewTime: null
  leaseTransitions: 0
```

这个对象是锁的初始定义，不代表锁已被持有。运行中的 Controller 负责通过 Kubernetes API 获取和更新 Lease。

### 6.3 获取锁与续约

LogVault Archive Controller 应采用标准 Lease 协调逻辑：

1. 读取 Lease 当前状态。
2. 如果 Lease 没有持有者，尝试获取。
3. 如果 Lease 已过期，重新读取并尝试接管。
4. 获取成功后，将自身唯一身份写入 `holderIdentity`。
5. 执行归档时定期更新 `renewTime`。
6. 任务结束后释放 Lease。
7. 如果续约失败，立即停止发起新的归档写入操作。

建议初始参数：

| 参数 | 初始值 |
|---|---:|
| `leaseDurationSeconds` | 60 秒 |
| 续约周期 | 20 秒 |
| 获取重试周期 | 5 秒 |
| 任务最大运行时间 | 4 小时 |
| 失败重试次数 | 3 次 |

以上为建议初始值，需要根据 Kubernetes API 延迟和归档任务耗时调整。Lease 只用于协调；后续持久化状态的条件更新才是提交权的最终栅栏。

### 6.4 防止旧任务与新任务同时提交

Lease 解决的是任务协调，不是 S3 的事务锁。

在旧任务暂停、网络隔离或进程长时间阻塞时，可能出现 Lease 过期后新任务已经接管，而旧任务仍继续运行的情况。

每个任务必须有稳定的 `partition_id`（Region + UTC 日期）、每个逻辑归档尝试唯一的 `attempt_id`、每次获取或接管 Lease 时递增的 `fencing_token`，以及每次正式归档发布时递增的 `archive_generation`。进程重启或 Lease 接管若继续已有快照或 multipart checkpoint，应沿用该逻辑 attempt 的 ID；没有可恢复进度的新尝试才生成新 ID。成功获取 Lease 后，Controller 还必须通过状态存储条件更新登记当前 `active_attempt_id` 和 `fencing_token`。每个 attempt 只能写入自己的不可变 S3 前缀，例如 `partition=YYYYMMDD/attempt=<attempt_id>/data/`，不得写入可被其他 attempt 覆盖的数据 Key。

正式提交由状态存储的条件更新决定：仅当 `active_attempt_id`、`fencing_token` 和当前 `committed_generation` 都与预期值相同、没有其它 `pending_commit`，且任务是合法的首次提交或经账本确认的迟到数据补档时，才可写入提交决定。被接管的旧任务即使恢复运行，也无法通过该条件更新。DynamoDB 可作为生产状态存储候选，通过条件表达式实现该栅栏；Lease 仍负责减少并发工作，不能代替条件更新。当前代码使用独立可变 S3 Bucket 和 ETag 条件写入，并已在本地 MinIO 验证 CAS；这只验证适配器行为，不代表已完成目标集群的多副本故障、账号权限和灾备验收。

## 7. LogVault 归档状态机

每个分区采用以下状态：

| 状态 | 含义 |
|---|---|
| `PENDING` | 等待归档 |
| `LOCKED` | 已取得 Lease |
| `SNAPSHOTTED` | 快照创建成功 |
| `UPLOADING` | 正在上传 |
| `UPLOADED` | 所有对象上传成功 |
| `VERIFIED` | 文件清单与校验和通过 |
| `COMMIT_DECIDED` | 持久化状态已通过条件更新选出唯一获胜 attempt 和 Manifest |
| `COMMITTED` | 对应提交标记已写入，权威 generation 已提升，可供读取 |
| `NEEDS_RECONCILIATION` | A/B 数据不一致 |
| `FAILED` | 任务失败，等待重试或人工处理 |

状态记录分别保存 `active_attempt_id`、`fencing_token`、`committed_generation`（当前权威归档版本）和 `pending_commit`（正在发布的获胜 attempt）。Controller 先用条件更新核对 active attempt、fencing token 和当前归档版本，再写入 `COMMIT_DECIDED` 与 `pending_commit`；此时不改变现有 `committed_generation`。随后在该 attempt 专属前缀以条件创建方式写入不可变 `commit.json`，最后再次以条件更新确认 `pending_commit` 仍匹配并原子提升 `committed_generation`、清除 `pending_commit`，状态进入 `COMMITTED`。首次归档时权威指针为空；迟到日志生成新版本时，旧的权威指针在新提交完成前保持可用。`fencing_token` 标识执行权，`archive_generation` 标识逻辑归档版本，两者不得混用。

归档读取端只从状态存储读取 `committed_generation`，再按其精确 S3 对象版本读取；不能通过列举对象或读取未限定版本的根路径推断权威归档。

若 Controller 在 `COMMIT_DECIDED` 后、写标记前退出，接管者必须继续写同一 attempt 的提交标记，不得另选获胜 attempt。若标记已写但权威指针尚未提升，接管者校验标记后完成同一条件更新。快照清理状态用独立的 `cleanup_status`（`PENDING`、`SUCCEEDED`、`FAILED`）记录；清理失败不撤销 `COMMITTED`，并触发清理待办告警。

不允许仅因 S3 上传成功就标记归档完成。

## 8. S3 Bucket 与 Object Lock

### 8.1 Bucket 规划

每个 Region 创建独立归档 Bucket：

```text
pci-vlogs-archive-us
pci-vlogs-archive-sg
pci-vlogs-archive-hk
```

启用：

- S3 Versioning
- S3 Object Lock
- SSE-KMS
- CloudTrail S3 Data Events
- 严格的 IAM 最小权限
- Bucket Policy 强制 TLS
- 独立归档任务审计日志

### 8.2 对象目录结构

```text
s3://pci-vlogs-archive-sg/
  partition=20261019/
    attempt=<attempt_id>/
      data/
        snapshot-file-0001
        snapshot-file-0002
      manifest.json
      commit.json               # 标记本 attempt；权威 generation 由状态存储指向
```

### 8.3 Object Lock 策略

正式审计归档建议使用 Compliance Mode。每个对象的 `retain-until` 必须不早于其 UTC 分区结束时间加 366 天；在上传时设置并在提交前逐对象验证，不能只按上传时间简单设置固定天数。

注意：

- Object Lock 保护对象版本，但不阻止应用重复上传相同逻辑归档。
- 不允许通过覆盖对象来回滚归档。
- KMS Key 必须具有独立管理和恢复策略。
- 正式归档的对象版本 ID、加密方式和留存期限应记录到清单或审计记录中。
- 归档 Bucket 不应允许普通备份任务删除受保护的正式归档对象。

## 9. 每日归档流程

### 9.1 分区时间

采用 UTC 日期分区，建议每天 UTC 02:00 处理前一天的数据。

考虑延迟日志，分区在结束 48 小时后进入首次封存候选。48 小时不是完整性证明：封存前还必须确认采集批次账本已覆盖该分区、所有来源已完成交付或已记录缺口。每天 UTC 02:00 扫描所有到期候选分区。

如果封存后仍收到该日期的日志，生成新的全量快照 attempt 并完成同样的完整性验证；新 attempt 的提交标记成功后，才通过状态存储条件更新将该日期的权威 generation 指向新提交。每个 generation 独立保存，不把新旧快照文件合并；恢复时只恢复权威 generation。旧 generation 在新的提交可验证且满足保留策略前不得清理。这样“每天一份”指一个分区只有一个权威逻辑归档，迟到日志可能产生多个不可变物理 generation。

归档 RPO 必须按同时丢失 A、B 在线数据的情形验收。按当前“分区结束后等待 48 小时 + 每日 UTC 02:00 扫描”安排，归档覆盖窗口最坏约为 72 小时，另加任务排队与运行时间，尚未计入上游采集延迟。若业务 RPO 低于该窗口，必须缩短封存等待或提高归档频率。生产上线前还必须为恢复演练定义并验证数值化 RTO；此归档 RPO 不包含 Vector source 无法确认或持久化的上游丢失窗口。

### 9.2 处理步骤

1. LogVault Controller 获取该分区 Lease 并读取状态。若有 `pending_commit`，接管者按第 7 节修复既有提交；否则，有可恢复快照或 multipart checkpoint 的未提交尝试沿用其 `attempt_id`，没有可恢复进度时才创建新 ID。随后用状态存储条件更新递增 `fencing_token`、登记 `active_attempt_id`，读取当前 `committed_generation` 并计算目标 `archive_generation`。
2. 检查采集批次账本、A/B 交付状态和迟到日志，确认候选分区满足封存条件。
3. 选择 A 作为正常来源；若故障接管使用 B，必须先证明 B 覆盖了账本要求的全部事件。
4. 调用 VictoriaLogs 快照 API 并记录返回的快照路径。
5. 将快照文件上传到该 attempt 专属的 S3 前缀；上传时应用 Object Lock 留存设置。
6. 计算本地 SHA-256，读取 S3 指定对象版本并复核内容或校验和，记录 Key、大小、SHA-256、版本 ID 和留存截止时间。
7. 在 attempt 前缀写入不可变 Manifest，并记录其版本 ID 和 SHA-256。
8. 通过状态存储条件更新确认 `active_attempt_id`、`fencing_token` 和当前 `committed_generation` 仍与本次任务预期相同、没有其他待发布提交，并且本次是首次归档或有账本证明的迟到数据补档；将获胜 attempt 与目标 `archive_generation`、Manifest 引用写入 `pending_commit`，状态进入 `COMMIT_DECIDED`；原权威指针保持不变。
9. 以条件创建方式写入不可覆盖的 `commit.json`，其中引用精确的 Manifest 和数据对象版本。
10. 通过条件更新将 `pending_commit` 提升为 `committed_generation` 并进入 `COMMITTED`。若进程在第 8 至 10 步退出，接管者按已保存的提交决定幂等地补完。
11. 删除 VictoriaLogs 临时快照；失败时保留清理待办，不改变已提交状态。
12. 释放 Lease，保存操作记录和执行结果。

快照文件采用可恢复 multipart：分区状态持久化每个文件的对象 Key、Upload ID、校验和、分片大小和已确认分片；任务接管后先向 S3 列出实际分片，再只传缺失分片，并在每片成功后通过状态存储 CAS 保存进度。若 S3 已完成对象而进程尚未更新状态，接管者读取对象并复核大小和 SHA-256 后清除过期 checkpoint。`s3store.Config.UploadBytesPerSecond` 限制单个 `Store` 实例的上传速率，该实例的 multipart 上传共享限速器；它不是跨 Controller 副本的全局带宽配额。归档和状态 Bucket 必须分离，避免状态 CAS 产生大量长期锁定的旧版本。

第 8 步提交决定之前的任一步骤失败时：

- 不得选择正式归档。
- 不得删除唯一可恢复的临时快照。
- 保留任务状态和错误日志。
- 触发告警并按退避策略重试。提交决定之后的失败必须由接管者按既有决定修复，不能另选数据 attempt。

## 10. Manifest 与 Commit 记录

### 10.1 Manifest 示例

```json
{
  "schema_version": 1,
  "project": "LogVault",
  "region": "ap-southeast-1",
  "partition": "20261019",
  "source_instance": "victoria-logs-a",
  "attempt_id": "sg-20261019-<uuid>",
  "archive_generation": 3,
  "fencing_token": 18,
  "source_ledger_ref": "<durable-ledger-reference>",
  "retention_days": 366,
  "file_count": 2,
  "verified": true
}
```

实际清单还应包含每个文件的 S3 Key、大小、SHA-256、对象版本 ID 和精确的 Object Lock 留存截止时间；同时记录采集批次账本引用、覆盖范围和验证结果。`verified` 必须由实际校验生成，不能仅由任务配置写入 `true`。

### 10.2 Commit 规则

`commit.json` 只有在以下条件全部满足且状态存储已原子写入 `COMMIT_DECIDED` 后才允许写入：

- 所有快照对象上传完成。
- 文件清单完整。
- SHA-256 校验通过。
- 状态存储中的 `archive_generation`、`fencing_token` 和获胜 `attempt_id` 与该 Manifest 一致。
- Manifest 和数据对象的精确版本及保留期限均已记录。
- Object Lock 留存策略符合要求。

`commit.json` 位于 attempt 专属前缀，应包含 Region、分区日期、`archive_generation`、`fencing_token`、attempt ID、Manifest Key、Manifest 版本 ID 和 SHA-256，并以条件创建写入。Bucket 策略必须拒绝对提交标记的覆盖和删除；S3 版本控制下若创建删除标记会改变普通 Key 读取结果，因此状态存储和恢复端都必须使用对象版本 ID。

如果同一日期已经存在有效权威提交，普通重试不得创建另一个权威提交。经账本确认存在迟到日志时，才允许按 9.1 节创建全量新 `archive_generation`，并通过包含预期旧 `committed_generation` 的条件更新替换权威指针。

S3 不提供跨多个对象的事务。因此 LogVault 必须依赖明确的提交标记、状态存储和条件写入定义归档完成状态。

## 11. Backup Sidecar 与 IAM 权限

每个 VictoriaLogs Pod 使用专用 ServiceAccount，通过 EKS Pod Identity 或 IRSA 获取临时凭证。ServiceAccount 绑定在 Pod 上，同一 Pod 内的 VictoriaLogs 主容器和 Backup Sidecar 共享该身份和信任边界；不能把它当作容器间的权限隔离。归档 Controller 必须运行在独立 Pod，使用独立 ServiceAccount 和状态存储权限。若要求 Sidecar 与 VictoriaLogs 主容器之间的凭证隔离，需另外设计凭证投递机制，并验证主容器无法读取 Sidecar 凭证。

建议权限边界：

- 只能访问所在 Region 的归档 Bucket。
- 只能写入指定归档前缀。
- 不允许删除正式归档对象。
- 不允许修改或关闭 Object Lock。
- 不允许访问其他业务 Bucket。
- 归档状态更新权限应与对象上传权限分离。
- Lease 的 `get`、`create`、`update`、`patch` 权限仅授予 LogVault Controller。

Sidecar 仅负责调用 VictoriaLogs 快照管理接口、读取本地快照并通过带 Bearer Token 的 API 提供文件清单和 Range 数据；它不访问 S3、状态存储、账本或 Kubernetes Lease。Controller 通过该 API 读取文件并承担校验和 S3 上传，同时管理状态、账本 proof 与 Lease。Sidecar 的 API 应只允许 Controller 网络访问，远端传输必须使用 TLS，token 应通过 Secret 投递。由于 VictoriaLogs 与 Sidecar 同 Pod 并共享 ServiceAccount，当前实现分离了 Sidecar 与 Controller 的权限，未实现 VictoriaLogs 主容器与 Sidecar 之间的凭证隔离。

`deploy/archive-controller.yaml` 提供双副本、双 Sidecar API 的 Controller Deployment 示例。它不挂载 VictoriaLogs PVC，使用 Downward API 为每个 Pod 设置唯一 Lease holder，并将 Sidecar 与账本 token 从 Secret 注入。应用前必须替换镜像、Region、Bucket、KMS 和服务 DNS，并在集群侧配置云工作负载身份、TLS 信任和限制到 Controller 的网络策略；该示例尚未在真实 Kubernetes 集群验收。

## 12. 恢复流程

1. 根据状态存储中的 `committed_generation` 查找该 generation 的 attempt 与 `commit.json`，选择分区的精确归档版本。
2. 验证提交标记、Manifest、对象版本、Object Lock 截止时间和 SHA-256。
3. 下载到隔离恢复环境。
4. 验证文件清单和完整性。
5. 使用记录在 Manifest 中的兼容 VictoriaLogs 版本，在隔离数据目录恢复分区。
6. 设置至少覆盖目标历史分区的 `-retentionPeriod`，并确保磁盘空间策略不会在验证前淘汰该分区。
7. 启动实例或 attach 分区，确认时间范围、账本事件 ID、关键审计事件和查询结果。
8. 记录恢复操作、耗时、结果及审计证据，并与上线前批准的数值化 RTO 对比。

不得将 S3 对象直接覆盖到正在写入的 VictoriaLogs 数据目录。

正式生产前，必须完成至少一个超过在线保留期的指定日期分区恢复演练，并证明恢复后日志能够查询。还应在 VictoriaLogs 重启及一次保留清理周期后复查该分区，确认仍然可查。每次演练记录实测 RTO，并证明三个月数据能够按 PCI DSS 要求立即分析。

## 13. 监控与告警

| 监控项 | 告警条件 |
|---|---|
| Vector A/B Sink 错误 | 持续错误 |
| A/B 数据差异 | 超出预设阈值 |
| Lease 续约失败 | 任意失败 |
| Lease 长期占用 | 超过最大执行时间 |
| 快照创建失败 | 任意失败 |
| S3 上传失败 | 任意失败 |
| SHA-256 校验失败 | 任意失败 |
| Manifest 缺失 | 已上传分区无清单 |
| 最近成功归档时间 | 超过 26 小时 |
| 最老未完成分区 / 连续分区缺口 | 超过归档 SLO 或发现缺口时告警 |
| 临时快照积压 | 超过 `-snapshotsMaxAge` 保护窗口的 50% 或出现活动任务之外的过期快照 |
| S3 临时 attempt 对象 / 未完成 MPU | 超过任务重试与保留窗口，分别告警并按策略清理 |
| PVC 可用空间 | 低于 20% |
| 采集批次账本差异 | 任意无法解释的批次或来源缺口 |
| 恢复演练与 RTO | 未按周期完成或实测超过批准的 RTO |

当前 `logvault archive --schedule` 可通过 `LOGVAULT_ARCHIVE_METRICS_ADDR` 可选暴露调度器指标：归档尝试成功/失败/跳过计数、最近成功与失败时间、活动分区日期。指标只保存在进程内，进程重启后计数重置；该端点不替代表中的告警规则，也未提供 Vector、PVC、Lease 时长或账本差异的采集器。指标监听默认关闭，接入时应限制为可信监控端点可达。

对于 PCI 审计，归档失败必须产生告警、保留任务状态并启动恢复流程，不能只在 CronJob 日志中记录一条错误。

## 14. 上线验收清单

### 部署

- [ ] 每个 Region 有两个独立 VictoriaLogs Single。
- [ ] 两个实例分布在不同 AZ。
- [ ] 每个实例使用独立 PVC。
- [ ] Backup Sidecar 与对应 Single 共用同一个 Pod。
- [ ] 没有独立 CronJob 直接挂载生产 EBS PVC。

### Lease 与任务协调

- [ ] 每个 Region 使用独立 Kubernetes Lease。
- [ ] 同一分区不能由两个任务同时提交。
- [ ] Lease 过期后可以安全接管。
- [ ] 接管任务递增 `fencing_token` 后，旧 attempt 无法通过状态存储条件更新或覆盖权威归档。
- [ ] 归档状态通过持久化记录进行幂等控制。

### 归档

- [ ] 每个分区只有一份正式 S3 归档。
- [ ] A 为首选来源，B 故障接管前必须完成完整性验证。
- [ ] Vector source ACK、双 sink 交付、持久化缓冲、重试与 Agent 重启后的重放行为已验证。
- [ ] 上传失败不会标记成功。
- [ ] 校验失败不会删除快照。
- [ ] 同一日期的迟到日志触发完整新 generation，恢复端只读取权威 generation。
- [ ] `COMMIT_DECIDED` 后进程退出，接管者可补完同一提交；提交标记缺失或状态落后均可修复。
- [ ] Lease 失效的旧 attempt 只能写自己的前缀，不能提交或覆盖新 `archive_generation`。
- [ ] `commit.json`、Manifest 和数据对象版本均无法被普通归档身份覆盖或删除。
- [ ] Object Lock 留存策略通过验证。

### 恢复与审计

- [ ] 指定日期分区恢复演练成功。
- [ ] 最近至少 93 天日志能够立即分析，且符合最近三个自然月的可用性要求。
- [ ] 超过在线保留期的分区恢复后，在重启和保留清理周期后仍可查询。
- [ ] 实测恢复时间满足批准的 RTO；归档窗口满足批准的 RPO。
- [ ] 至少 12 个月的留存策略已经验证。
- [ ] 归档清单、校验结果和恢复证据可追溯。
- [ ] 已完成单实例故障、S3 故障和任务接管演练。

## 15. 最终设计结论

LogVault 采用：

- **在线：** 每个 Region 两个 VictoriaLogs Single，独立 PVC，至少保留 93 天。
- **归档：** 每个 Region 每个日期分区一个权威逻辑归档；迟到数据通过全量新 generation 更新权威指针。
- **正常来源：** VictoriaLogs A。
- **故障接管：** VictoriaLogs B，但必须通过完整性验证。
- **互斥：** Kubernetes Lease。
- **幂等：** 持久化分区状态 + 唯一 attempt ID + 单调 fencing token / archive generation + 条件提交。
- **防篡改：** S3 Object Lock Compliance Mode。
- **恢复：** Manifest + SHA-256 + 分区恢复验证。

Kubernetes Lease 负责减少归档任务并发，但不能单独保证 S3 事务性或审计数据完整性。LogVault 必须将 Lease、条件更新的持久化提交决定、不可变 attempt 对象、可修复的提交标记和独立采集批次账本组合起来，才能安全地实现“两个在线副本、每分区一个权威归档”。上线前必须批准数值化 RPO/RTO，并通过故障注入和超过在线保留期的恢复演练验证。
