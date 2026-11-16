# LogVault — PCI DSS 审计日志归档平台设计文档

**项目名称：** LogVault  
**项目定位：** 基于 VictoriaLogs 和 Amazon S3 的安全审计日志归档平台，支持可选的 S3 Object Lock
**版本：** 1.2  
**部署区域：** 美国、新加坡、香港  
**在线日志保留：** 至少 93 天  
**归档保留：** 由 `LOGVAULT_RETENTION_DAYS` 配置，必须为正整数
**归档策略：** 两个 VictoriaLogs Single 在线双写，每个 Region 每天一份正式 S3 归档  
**任务互斥：** Kubernetes Lease  
**适用场景：** PCI DSS 安全审计、日志留存、不可篡改归档和灾难恢复

## 代码实现与本地验证

仓库提供一个 `logvault` 可执行文件，通过 Cobra 子命令运行归档和恢复工具。生产在每个 VictoriaLogs storage Pod 中运行独立的 `logvault archive --schedule` 容器；复制模式下多个 Archive 共用 Lease，只归档一份健康副本；分布式集群模式下每个 `(cluster name, storage ID)` 使用独立 Lease 并归档自己的 shard。手动归档保留为单分区操作。Restore 既支持 `--partition <partition-id> --destination <new-directory>` 下载并验证单个快照，也支持 `--region <region> --from-date <date> --to-date <date> --storage-data-path <path>` 批量恢复日期范围并安装到全新的 VictoriaLogs 存储目录。唯一 CLI 入口位于 `cmd/logvault`，Docker 镜像只构建统一的 `/usr/local/bin/logvault`。

组件职责、数据流、状态机、故障语义和开发步骤见[整体架构与开发指南](docs/architecture.md)。

从 AWS OIDC/IAM、S3 配置、日常归档检查到日期范围恢复的操作步骤见[LogVault 用户手册](docs/user-guide.md)。

EKS 上通过 AWS CLI 和 eksctl 创建 IRSA、限定 bucket 的 S3 policy 与归档 role 的步骤见[IRSA 最小权限配置](docs/logvault-archive-irsa-setup.md)。

`internal/archive` 提供归档状态机、清单、提交修复和 UTC N-1 调度器；`internal/s3store` 提供可选 Object Lock 的对象写入、状态 CAS、可恢复 multipart 和限速；`internal/vlogs` 封装 VictoriaLogs 快照 API；`internal/kubelease` 提供 Archive leader Lease 和按分区互斥 Lease。`archive --schedule` 内的选主与调度接入代码已实现，完整 Kubernetes/IAM 部署仍需按目标集群验收。RBAC 示例见 `deploy/archive-worker-rbac.yaml`。

`logvault archive --partition YYYYMMDD` 保留为单次手动归档入口。生产中每个 VictoriaLogs Pod 内运行一个独立的 Archive 容器，执行 `logvault archive --schedule`；所有副本竞争同一个 Kubernetes leader Lease。只有本地 VictoriaLogs `/metrics` 健康且获得 Lease 的 archive 进程，才归档 UTC 日期 N-1。常规调度只处理前一天且确实存在的分区；显式配置 `LOGVAULT_ARCHIVE_START_DATE` 才会从指定日期补扫已有分区。对失败分区退避重试。Standby 不运行调度或归档；Lease 丢失或本地 VictoriaLogs 不健康时，leader 取消当前任务并释放 Lease。Archive 容器挂载本地快照 PVC，并通过工作负载身份获得 S3、状态 Bucket 和 Kubernetes Lease 权限。单独的 Archive Controller Deployment 不再需要。

当前 `S3StateStore` 使用独立的可变 Bucket 和条件写入实现状态 CAS；状态记录不能写入启用了默认 Compliance 保留的归档 Bucket。目标设计允许用 DynamoDB 等状态存储实现相同的条件更新语义，生产环境的状态存储选型、权限和故障恢复仍需落地。

快照文件小于 `LOGVAULT_ARCHIVE_MULTIPART_THRESHOLD_BYTES`（默认 5 MiB）时使用单次 PutObject，达到阈值的文件使用可恢复 multipart。状态中持久化 multipart Upload ID；任务接管时以 S3 `ListParts` 结果恢复分片进度，不逐片写入状态。已完成对象清单由 manifest 保存，不重复写入分区状态。普通上传仍会读取精确对象版本并校验 SHA-256。`s3store.Config.UploadBytesPerSecond` 限制单个 `Store` 实例的 S3 上传字节速率；`LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND` 限制一次归档任务中的快照读取、源文件哈希、multipart 分片校验/上传读取和 S3 对象复核读取，设为 `0` 表示不限速。两项限速都只在当前进程/任务内生效，不提供跨多副本的全局带宽配额。分片大小默认为 8 MiB，S3 非末尾分片不得小于 5 MiB。无论单次上传还是 multipart，都会保留 SHA-256 和上传后对象校验。

小文件打包使用 `archive.pack.enabled` opt-in 配置（默认关闭）；启用后，小于 `smallFilesBelowBytes` 的文件写入未压缩 tar pack，pack 目标大小由 `targetSizeBytes` 控制。manifest schema v2 用 `storage: raw|pack` 标识文件来源，并保存 pack ID、数据偏移、长度和文件 SHA-256；pack 对象另有整体 SHA-256。文件清单超过单对象元数据限制时，schema v3 根 manifest 会引用有 SHA-256 和版本校验的分片索引对象，并通过 `file_layout_version` 指明索引条目的布局。恢复器支持 schema v1 原始对象、schema v2 混合格式和 schema v3 分片清单。启用 pack 前应先部署包含相应恢复支持的版本。

`archive.DownloadCommittedArchive` 保留单分区下载校验能力。日期范围模式会逐日读取权威 generation、按精确 S3 对象版本校验 Manifest、文件大小与 SHA-256，全部成功后再把 `partitions` 目录发布到一个空的 VictoriaLogs 数据目录。已用 VictoriaLogs v1.53.0 和本地 MinIO 完成快照归档、恢复到新实例并查询 marker 的集成演练；目标生产版本、部署配置、超过在线保留期后的恢复、重启及保留清理周期复查和批准的 RTO 证据仍待验证。

多个 Archive 容器使用同一个 namespaced leader Lease。每个实例先探测本地 VictoriaLogs `/metrics`，健康时竞争 Lease；只有 Lease holder 运行每日调度、创建本地快照、哈希并上传 S3。Standby 不读写快照、不运行 scheduler。leader 不健康或丢失 Lease 时，取消当前工作并释放选主 Lease；同一来源接管可从共享 State Bucket 和 S3 multipart checkpoint 恢复。若新 leader 来自另一块独立 PVC，旧本地快照不可见，系统会将旧 attempt 标记为 superseded、清理未完成 MPU，并在新来源创建新快照；已经进入 `pending_commit` 的提交决定始终先修复完成。Per-partition Lease 与 leader Lease 分离，分别负责归档互斥和选主。部署示例见 `deploy/archive-worker-rbac.yaml`；Archive 容器与 VictoriaLogs 共挂快照 PVC，并需匹配 workload identity 和本地 VictoriaLogs URL。

Docker MinIO 初始化、Bucket 权限、一键 S3 集成测试和 VictoriaLogs 恢复查询演练见[本地 MinIO 开发说明](docs/local-development.md)。生产接入仍需完善并在目标集群验收 Archive Lease 选主、Pod 内 workload identity 与权限隔离，验证 VictoriaLogs 版本的快照恢复流程，明确多副本全局限速，并完成长周期恢复演练与数值化 RPO/RTO 验收。不能把本地 MinIO 测试或单机调度验证视为生产验收。

---

## 1. 项目目标

LogVault 负责将 VictoriaLogs 在线日志安全地归档到 Amazon S3，并提供可追溯的归档清单、完整性验证、任务故障恢复和审计证据。

项目需要解决以下问题：

1. 每个 Region 部署两个独立 VictoriaLogs Single，分别位于不同 AZ。
2. Vector Agent 将相同日志双写到两个 Single。
3. 两个 Single 都至少保留 93 天在线日志，但 S3 只保留一份逻辑上的正式归档。
4. 每日归档任务具备互斥、幂等、失败重试和故障接管能力。
5. 归档对象通过版本、精确对象引用和 SHA-256 校验保证可追溯；需要合规留存时可启用 S3 Object Lock。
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
           LogVault Archive  LogVault Archive
             健康检查/Lease    健康检查/Lease
                  |                 |
                  +---- leader -----+
                           |
                   N-1 调度与归档
           本地快照 -> 校验 -> S3 上传/提交
                           |
              S3 Archive Bucket + State Bucket
                           |
                  manifest.json / commit.json
                           |
                    恢复与审计验证
```

### 2.1 组件职责

| 组件 | 职责 |
|---|---|
| Vector Agent | 对两个 VictoriaLogs Single 独立双写 |
| VictoriaLogs Archive 副本 | 每个实例与本地 VictoriaLogs 共用 PVC；所有健康 Archive 进程竞争同一个 leader Lease，获胜者归档自己的本地实例 |
| LogVault Archive | 在独立容器中运行 `logvault archive --schedule`；与 VictoriaLogs 共用 Pod 和 PVC，负责健康检查、选主、调度、本地快照、哈希、上传和提交 |
| Kubernetes leader Lease | 在 Archive 进程间确定唯一调度与归档 leader |
| Kubernetes partition Lease | 控制每个分区归档任务的互斥执行权，避免重复提交 |
| S3 Object Lock（可选） | 在目标 Bucket 支持时保护已归档对象在保留期内不被提前删除 |
| Manifest | 记录分区、文件清单、大小、SHA-256、来源和留存期限 |
| Audit Monitor | 监控归档失败、Lease/调度状态、Vector 双写告警和恢复演练；Vector 采集完整性由 Vector 到 VictoriaLogs 的链路负责 |

多个 VictoriaLogs Single 是独立实例，不具备自动跨实例数据复制协议。LogVault 不负责证明 Vector 到 VictoriaLogs 的采集完整性；当次归档内容来自持有 leader Lease 的健康 Archive 容器所在实例。部署方应通过 Vector 和 VictoriaLogs 自身的监控评估双写状态。

## 3. 留存策略配置

LogVault 不强制固定的规范保留期。部署通过 `LOGVAULT_RETENTION_DAYS` 设置归档天数；PCI DSS、功能验证等环境分别按自身策略配置。

- 审计日志至少保留 12 个月。
- 最近 3 个月的日志必须立即可供分析。
- 在线查询层至少保留 93 天，为自然月长度差异留出余量；归档恢复能力不能替代这项在线可用性要求。
- `LOGVAULT_RETENTION_DAYS` 写入 Manifest 和状态记录；当 `LOGVAULT_S3_OBJECT_LOCK_ENABLED=true` 时，S3 对象的 Object Lock 截止时间按 UTC 分区结束时间计算并校验 Compliance Mode。
- 默认 `LOGVAULT_S3_OBJECT_LOCK_ENABLED=false`，此时仍校验 SHA-256、对象大小和精确 Version ID，但 S3 不强制 retention。删除保护依赖 IAM、Bucket Policy、Versioning 和运维控制。
- 每个归档分区都有独立清单、完整性验证结果和提交记录。
- 归档恢复必须经过校验，并保留演练证据。

PCI DSS 不强制使用 VictoriaLogs、Kubernetes Lease 或 S3 Object Lock。这些是 LogVault 为满足控制目标选择的技术方案。最终合规性由组织的 PCI 范围、内部合规团队和 QSA 确认。

参考：[PCI SSC 官方文档库（PCI DSS v4.0.1）](https://www.pcisecuritystandards.org/document_library/)

## 4. EBS PVC 与 Archive 容器

### 4.1 为什么不让 CronJob 直接挂载生产 PVC

AWS EBS CSI 的 `ReadWriteOnce` 通常限制一个节点上的读写挂载。若独立 CronJob 被调度到其他节点或 AZ，可能因卷挂载约束而失败。

LogVault 不让独立 CronJob 直接挂载 VictoriaLogs 的生产 PVC。

每个 VictoriaLogs StatefulSet Pod 内配置独立的 Archive 容器：

```text
StatefulSet Pod
|
+-- victoria-logs
|    |
|    +-- /storage
|
+-- logvault-archive
     |
     +-- /storage       # 与 VictoriaLogs 共用 PVC
     +-- /backup-work   # 临时工作目录
```

多个 Archive 容器共享一个 leader Lease。每个实例先确认本地 VictoriaLogs `/metrics` 可响应，再竞争选主；健康的 Lease holder 在同一 Pod 内运行 N-1 调度器，使用 VictoriaLogs 官方分区快照 API 创建快照，并从共享 PVC 读取、校验和上传文件。快照字节留在 Archive 容器所在 Pod，不经过 HTTP 文件 API。Standby 不运行调度或归档；leader 不健康或 Lease 丢失时会取消归档，新 leader 从 State Bucket 恢复未完成 attempt。

生产 Archive 容器执行 `logvault archive --schedule`，设置 `LOGVAULT_ARCHIVE_LEADER_ELECTION=true`，并配置相同的 UTC schedule、Bucket、KMS、退避参数。仅在需要历史补扫时设置 `LOGVAULT_ARCHIVE_START_DATE`。通过 Downward API 注入 `POD_NAME` 和 `POD_NAMESPACE`，挂载本地快照 PVC，并授予 namespaced Lease RBAC。健康 leader 在该进程内运行 scheduler 和归档服务；不需要 headless peer Service 或独立 Controller。平台还需配置 Secret、网络策略和工作负载身份，并验证 Pod 故障恢复。

### 4.2 约束

- 不直接扫描正在写入的原始分区制作备份。
- 必须使用官方快照流程。
- Archive 容器与 VictoriaLogs 共用 Pod 故障域。
- EBS 或整个 Pod 损坏时，必须能够从 S3 恢复。
- A、B 分别拥有自己的 PVC 和 Archive 容器。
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

每个 Region、每个 UTC 日期分区只允许一个正式归档任务。所有 Archive 容器竞争 leader Lease，健康检查通过且持有 Lease 的实例从自己所在 Pod 的 VictoriaLogs PVC 创建快照，在本地校验后上传 S3。归档来源就是 Lease holder 所在的本地 VictoriaLogs，不通过固定主备 URL 配置。归档状态与 partition Lease 保证同一天只提交一个权威 generation；未成为 leader 的进程不读快照也不上传。

### 5.2 故障接管

没有固定的 A/B 角色。只有本地 VictoriaLogs `/metrics` 健康的 Archive 容器才有资格参加 leader Lease 竞争。Lease holder 不健康或退出时，新 holder 从共享状态恢复。

取得 leader Lease 后，Archive 进程在本地执行以下流程：

1. 对该日期分区获取独立的 Kubernetes partition Lease。
2. 查询归档状态存储：若已有 `pending_commit`，新 leader 必须先修复该提交，不得启动新的归档 attempt。
3. 检查是否已有权威提交；普通调度跳过已提交日期。
4. 再次确认本地 VictoriaLogs 健康，然后从同 Pod 的本地实例创建快照；不访问其他 Archive 容器的快照文件。
5. 同一来源恢复时沿用可访问的快照和 multipart checkpoint；若新 leader 的来源实例不同，因旧快照位于另一块 PVC，先将旧 attempt 记录为 superseded 并清理未完成 MPU，再对本地实例创建新的 attempt。状态条件更新成功后才允许继续。

归档保证本地快照文件完整传输到 S3，不比较副本间的事件采集覆盖。已提交分区不可由普通重试覆盖；LogVault 不自动判断迟到数据，也不自动替换权威提交。

### 5.3 完整性要求

仅比较 A、B 的日志条数、分区大小或压缩后文件 SHA-256，不能证明两个实例中的逻辑日志完全相同；两实例也可能共同漏掉相同事件。

采集完整性属于 Vector 到 VictoriaLogs 的边界，应由 Vector ACK、重试、磁盘 buffer 和监控负责。LogVault 不读取 Vector source checkpoint，也不据此承诺上游日志无丢失。LogVault 的可验证保证是：对快照中的每个文件计算 SHA-256，上传到 S3 后按精确对象版本复核大小/哈希，并仅在 Manifest 与 Commit 成功后将 generation 标为权威。

Vector 双写配置必须明确 source 类型、sink ACK、持久化缓冲、重试与缓冲耗尽行为。只有支持端到端确认的 source 才能依据两个 sink 的处理结果确认上游；不支持确认的 source 不能据此承诺无损。采集链路验收属于 Vector/平台侧工作，与 LogVault 的快照归档提交相互独立。具体确认语义应按所用 Vector 版本和 source/sink 文档验证，参考 [Vector 端到端确认说明](https://vector.dev/docs/architecture/end-to-end-acknowledgements/)。

生产采集选用 Vector 0.39.0 `file` source 读取 Kubernetes 节点 `/var/log/containers/*.log`，而不使用不支持 source ACK 的 `kubernetes_logs` source。示例配置见 [`deploy/vector-file-source.toml`](deploy/vector-file-source.toml)：显式启用 ACK、CRI 行解析、从容器日志 symlink 文件名提取 Pod/namespace/container/runtime ID，并将相同事件送入 A/B 两个独立 Elasticsearch sink；两路各自使用持久化 disk buffer，满时 `block`，使背压保留在文件读取链路。该文件名解析只提供基础身份字段，不包含 Kubernetes API labels、annotations 或 owner references；若业务查询依赖这些字段，仍需单独增加并验收元数据补全。

部署时必须将 `/var/log/containers` 以只读方式挂载，并将 `/var/lib/vector` 持久化到节点本地存储，使 Vector 重启后保留 file checkpoint 和 sink buffer；节点存储损坏/丢失不在该保证范围内。轮转、symlink 解析、CRI partial 行、权限、重启、A/B 单路持续失败及 buffer 满行为仍需在目标 Kubernetes/Vector 版本上故障注入验收。该 Vector 示例用于说明独立采集边界，不是 LogVault 的运行依赖。参考 [Vector 0.39.0 `kubernetes_logs` source](https://raw.githubusercontent.com/vectordotdev/vector/v0.39.0/src/sources/kubernetes_logs/mod.rs#L493-L495)、[`file` source](https://raw.githubusercontent.com/vectordotdev/vector/v0.39.0/src/sources/file.rs#L378-L453) 和 [端到端 ACK 机制](https://vector.dev/docs/architecture/end-to-end-acknowledgements/)。

## 6. Kubernetes Lease 锁机制

### 6.1 设计原则

LogVault 使用 Kubernetes `coordination.k8s.io/v1` 的 Lease 作为每日分区归档任务的互斥锁。

**每个 Region 独立使用本地 Kubernetes Lease。** 美国集群的 Lease 不能直接作为新加坡或香港集群的互斥锁；三个 Region 分别管理自己的归档任务。

建议 Lease 名称：

```text
logvault-archive-20261019
```

生产选主 Lease 是 Archive 容器共享的固定逻辑 ID；归档服务另为每个 `region/date` 获取互斥 Lease。Lease manager 会将逻辑 ID 哈希成 Kubernetes 资源名，因此不需要预先创建 Lease 对象。

手动调试单 worker 时也可以使用固定 Lease ID，例如：

```text
logvault-archive-leader
```

如果一个 Region 同时只运行一个归档任务，固定 Lease 即可；如果需要多个日期分区并行归档，应按分区日期创建独立 Lease，并限制全局并发量。

### 6.2 Lease 示例

```yaml
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata:
  name: logvault-archive-leader
  namespace: victoria-logs
  labels:
    app.kubernetes.io/name: logvault
    app.kubernetes.io/component: archive
spec:
  holderIdentity: ""
  leaseDurationSeconds: 60
  acquireTime: null
  renewTime: null
  leaseTransitions: 0
```

生产运行时 Archive 进程通过 Kubernetes API 自动创建、续约和释放 Lease；不需要手工预创建该对象。上面的固定名称只用于解释锁字段，代码中的实际名称由逻辑 Lease ID 哈希生成。

### 6.3 获取锁与续约

每个 Archive 进程采用标准 Lease 协调逻辑：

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

每个任务必须有稳定的 `partition_id`（Region + UTC 日期）、每个逻辑归档尝试唯一的 `attempt_id`、每次获取或接管 Lease 时递增的 `fencing_token`，以及每次正式归档发布时递增的 `archive_generation`。进程重启或 Lease 接管若继续已有快照或 multipart checkpoint，应沿用该逻辑 attempt 的 ID；没有可恢复进度的新尝试才生成新 ID。成功获取 partition Lease 后，leader Archive 进程还必须通过状态存储条件更新登记当前 `active_attempt_id` 和 `fencing_token`。每个 attempt 只能写入自己的不可变 S3 前缀，例如 `partition=YYYYMMDD/attempt=<attempt_id>/data/`，不得写入可被其他 attempt 覆盖的数据 Key。

正式提交由状态存储的条件更新决定：仅当 `active_attempt_id`、`fencing_token` 和当前 `committed_generation` 都与预期值相同、没有其它 `pending_commit`，且任务是合法的首次提交或允许的迟到数据补档时，才可写入提交决定。被接管的旧任务即使恢复运行，也无法通过该条件更新。DynamoDB 可作为生产状态存储候选，通过条件表达式实现该栅栏；Lease 仍负责减少并发工作，不能代替条件更新。当前代码使用 S3 `partition-state/` 前缀和 ETag 条件写入；状态可与归档共用 Bucket，但 Bucket 不应配置默认 Object Lock 保留，以免状态对象被锁定。此前本地 MinIO 验证只覆盖适配器 CAS 行为，不代表已完成目标集群的多副本故障、账号权限和灾备验收。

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

状态记录分别保存 `active_attempt_id`、`fencing_token`、`committed_generation`（当前权威归档版本）和 `pending_commit`（正在发布的获胜 attempt）。leader Archive 进程先用条件更新核对 active attempt、fencing token 和当前归档版本，再写入 `COMMIT_DECIDED` 与 `pending_commit`；此时不改变现有 `committed_generation`。随后在该 attempt 专属前缀以条件创建方式写入不可变 `commit.json`，最后再次以条件更新确认 `pending_commit` 仍匹配并原子提升 `committed_generation`、清除 `pending_commit`，状态进入 `COMMITTED`。首次归档时权威指针为空；迟到日志生成新版本时，旧的权威指针在新提交完成前保持可用。`fencing_token` 标识执行权，`archive_generation` 标识逻辑归档版本，两者不得混用。

归档读取端只从状态存储读取 `committed_generation`，再按其精确 S3 对象版本读取；不能通过列举对象或读取未限定版本的根路径推断权威归档。

若 leader Archive 进程在 `COMMIT_DECIDED` 后、写标记前退出，下一 leader 必须继续写同一 attempt 的提交标记，不得另选获胜 attempt。若标记已写但权威指针尚未提升，接管者校验标记后完成同一条件更新。快照清理状态用独立的 `cleanup_status`（`PENDING`、`SUCCEEDED`、`FAILED`）记录；清理失败不撤销 `COMMITTED`，并触发清理待办告警。

不允许仅因 S3 上传成功就标记归档完成。

## 8. S3 Bucket 与可选 Object Lock

### 8.1 Bucket 规划

每个 Region 创建独立归档 Bucket：

```text
pci-vlogs-archive-us
pci-vlogs-archive-sg
pci-vlogs-archive-hk
```

启用：

- S3 Versioning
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

`LOGVAULT_S3_OBJECT_LOCK_ENABLED=false` 时不发送 Object Lock 请求，也不要求 Bucket 配置 Object Lock；上传后仍复核精确版本、大小、SHA-256 和 Manifest。`LOGVAULT_S3_OBJECT_LOCK_ENABLED=true` 时，目标 Bucket 必须启用 Object Lock，归档对象使用 Compliance Mode，每个对象的 `retain-until` 按 `LOGVAULT_RETENTION_DAYS` 计算并在提交前逐对象验证。环境可设置不同天数，生命周期规则应只匹配归档对象前缀。

注意：

- Object Lock 保护对象版本，但不阻止应用重复上传相同逻辑归档；关闭 Object Lock 时，重复上传和删除保护由 IAM、Bucket Policy、Versioning 和运维流程承担。
- 不允许通过覆盖对象来回滚归档。
- KMS Key 必须具有独立管理和恢复策略。
- 正式归档的对象版本 ID、加密方式和留存期限应记录到清单或审计记录中。
- 归档 Bucket 不应允许普通备份任务删除受保护的正式归档对象。

## 9. 每日归档流程

### 9.1 分区时间

采用 UTC 日期分区，建议每天 UTC 02:00 处理前一天的数据。若配置的 VictoriaLogs 时区与下一个 UTC 调度时刻落在不同日历日，archive 进程会输出 WARN 并将 `logvault_archive_schedule_utc_date_mismatch` 置为 1；应配置告警，提醒管理员核对 UTC 调度时间和迟到日志策略。

调度器使用 UTC 日期边界：在 UTC 日期 N 运行时，归档 VictoriaLogs 的 N-1 日分区；例如每天 UTC 02:00 运行会归档前一个 UTC 日。常规调度只处理当天之前最近一个且实际存在的分区；设置 `LOGVAULT_ARCHIVE_START_DATE` 才会补扫该日到昨天之间当前存在的分区。VictoriaLogs 配置时区不改变分区计算，但跨日配置会触发上述 WARN 和指标。若 Vector 延迟发送带旧事件时间的日志，且该日志在旧分区快照完成后才进入 VictoriaLogs，它仍属于旧分区，N-1 调度不会自动把它挪到新分区；需要由上游延迟上限、归档运行时间及迟到数据补档策略共同覆盖这一边界。

如果归档后仍有迟到日志进入该日期分区，当前 LogVault 不会自动识别或替换已提交归档。应由管理员按独立运维流程评估并执行补档；普通调度会保留现有权威提交。

归档 RPO 按 VictoriaLogs 在线数据丢失情形验收。按每日 UTC 02:00 处理前一天分区，名义覆盖窗口约为分区结束后 2 小时，另加任务排队与运行时间；错过一次运行会增加约 24 小时，且上游采集延迟和快照期间写入边界需单独评估。生产上线前还必须为恢复演练定义并验证数值化 RTO；此归档 RPO 不包含 Vector source 无法确认或持久化的上游丢失窗口。

### 9.2 处理步骤

1. 当前 leader Archive 获取该分区 Lease 并读取状态。
2. 若有 `pending_commit`，接管者按第 7 节修复既有提交；否则检查是否已有权威提交，普通调度跳过已提交日期。
3. 对未提交日期使用当前 Lease holder 所在 Pod 的本地 VictoriaLogs，不进行 A/B 采集覆盖证明。若接管来源相同，复用可访问的快照和 multipart checkpoint；若来源不同，则旧快照位于另一块 PVC，先记录 superseded attempt 并清理未完成 MPU，再创建新 attempt。
4. 通过状态存储条件更新递增 `fencing_token`、登记 `active_attempt_id`，读取 `committed_generation` 并计算目标 `archive_generation`。
5. 调用 VictoriaLogs 快照 API 并记录返回的快照路径。
6. 将快照文件上传到该 attempt 专属的 S3 前缀；仅在 `LOGVAULT_S3_OBJECT_LOCK_ENABLED=true` 时应用 Object Lock 留存设置。
7. 计算本地 SHA-256，读取 S3 指定对象版本并复核内容或校验和，记录 Key、大小、SHA-256、版本 ID 和留存截止时间。
8. 在 attempt 前缀写入不可变 Manifest，并记录其版本 ID 和 SHA-256。
9. 通过状态存储条件更新确认 `active_attempt_id`、`fencing_token` 和当前 `committed_generation` 仍与本次任务预期相同、没有其他待发布提交，并且本次是首次归档或符合迟到数据补档策略；将获胜 attempt 与目标 `archive_generation`、Manifest 引用写入 `pending_commit`，状态进入 `COMMIT_DECIDED`；原权威指针保持不变。
10. 以条件创建方式写入不可覆盖的 `commit.json`，其中引用精确的 Manifest 和数据对象版本。
11. 通过条件更新将 `pending_commit` 提升为 `committed_generation` 并进入 `COMMITTED`。若进程在第 9 至 11 步退出，接管者按已保存的提交决定幂等地补完。
12. 删除 VictoriaLogs 临时快照；失败时保留清理待办，不改变已提交状态。
13. 释放 Lease，保存操作记录和执行结果。

达到 multipart 阈值的快照文件采用可恢复 multipart：分区状态持久化每个文件的对象 Key、Upload ID、校验和、分片大小和已确认分片；任务接管后先向 S3 列出实际分片，再只传校验和不匹配或缺失的分片。归档器在首次读取源文件时计算整文件和各分片 SHA-256，并逐片核对 S3 返回或列出的 SHA-256；完成后用 HEAD 核对对象版本、大小和整文件 SHA-256 元数据，因此正常上传不再下载整对象复核。小文件走单次 PutObject；S3 返回匹配的 SHA-256 和 VersionID 时跳过读回 GET，否则仍读回验证。若 S3 已完成 multipart 对象而进程尚未更新状态，接管者仍读取该对象并复核大小和 SHA-256 后清除过期 checkpoint。已完成对象引用按批次保存，任务结束时强制刷新最后一批。`s3store.Config.UploadBytesPerSecond` 限制单个 `Store` 实例的上传速率，该实例的 multipart 上传共享限速器；它不是跨 Archive 副本的全局带宽配额。归档和状态 Bucket 必须分离，避免状态 CAS 产生大量长期锁定的旧版本。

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
  "retention_days": 366,
  "file_count": 2,
  "verified": true
}
```

实际清单还应包含来源 VictoriaLogs 实例、每个文件的 S3 Key、大小、SHA-256、对象版本 ID；启用 Object Lock 时再记录精确的留存截止时间。`verified` 表示快照文件与 S3 对象版本校验通过，不代表上游采集完整。

### 10.2 Commit 规则

`commit.json` 只有在以下条件全部满足且状态存储已原子写入 `COMMIT_DECIDED` 后才允许写入：

- 所有快照对象上传完成。
- 文件清单完整。
- SHA-256 校验通过。
- 状态存储中的 `archive_generation`、`fencing_token` 和获胜 `attempt_id` 与该 Manifest 一致。
- Manifest 和数据对象的精确版本及保留期限均已记录。
- 若启用 Object Lock，留存策略符合要求；关闭时，IAM、Bucket Policy 和 Versioning 保护已评估。

`commit.json` 位于 attempt 专属前缀，应包含 Region、分区日期、`archive_generation`、`fencing_token`、attempt ID、Manifest Key、Manifest 版本 ID 和 SHA-256，并以条件创建写入。Bucket 策略必须拒绝对提交标记的覆盖和删除；S3 版本控制下若创建删除标记会改变普通 Key 读取结果，因此状态存储和恢复端都必须使用对象版本 ID。

如果同一日期已经存在有效权威提交，普通重试不得创建另一个权威提交。当前实现不自动替换已提交分区；迟到数据的补档由管理员按独立运维流程处理。

S3 不提供跨多个对象的事务。因此 LogVault 必须依赖明确的提交标记、状态存储和条件写入定义归档完成状态。

## 11. Archive leader 调度与 IAM 权限

每个 VictoriaLogs storage Pod 的 Archive 容器都运行本地健康检查和 Kubernetes Lease 竞争。只有健康且持有 leader Lease 的 Archive 进程才启动 N-1 scheduler；其余实例不归档。Archive 与 VictoriaLogs 主容器共享 Pod ServiceAccount，因此 EKS IRSA 通常也是 Pod 级信任边界，不能视为容器间隔离。若要求容器级凭证隔离，需设计独立凭证投递并验证 VictoriaLogs 主容器无法读取 Archive 凭证。

建议权限边界：

- 只能访问所在 Region 的归档 Bucket。
- 只能写入指定归档前缀。
- 不允许删除正式归档对象。
- 启用 Object Lock 时，不允许修改或关闭 Object Lock；关闭时依赖 IAM、Bucket Policy、Versioning 和运维控制。
- 不允许访问其他业务 Bucket。
- 归档状态更新权限应与对象上传权限分离。
- Lease 的 `get`、`create`、`update` 权限授予 Archive ServiceAccount，限定在 VictoriaLogs namespace。

leader Archive 通过本地文件系统读取快照，并使用工作负载身份访问 S3 archive/state Bucket。由于 VictoriaLogs 与 Archive 同 Pod 并共享 ServiceAccount，当前实现没有 VictoriaLogs 主容器与 Archive 容器之间的凭证隔离。

应用 `deploy/archive-worker-rbac.yaml` 前，需将 ServiceAccount 与 RoleBinding 绑定到 VictoriaLogs StatefulSet 使用的身份，并配置 Archive 容器的 Downward API、PVC snapshot root、schedule、KMS 和 workload identity。Archive 通过同 Pod loopback 调用 VictoriaLogs，不需要 snapshot API Service、headless Service 或 Pod 间 TLS 代理。仓库示例未在真实 Kubernetes 集群验收。

## 12. 恢复流程

1. 根据状态存储中的 `committed_generation` 查找该 generation 的 attempt 与 `commit.json`，选择分区的精确归档版本。
2. 验证提交标记、Manifest、对象版本和 SHA-256；启用 Object Lock 时再验证截止时间。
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
| 恢复演练与 RTO | 未按周期完成或实测超过批准的 RTO |

当前 `logvault archive --schedule` 可通过 `LOGVAULT_ARCHIVE_METRICS_ADDR` 可选暴露调度器指标：归档尝试成功/失败/跳过计数、最近成功与失败时间、活动分区日期。指标只保存在进程内，进程重启后计数重置；该端点不替代表中的告警规则，也未提供 Vector、PVC、Lease 时长或账本差异的采集器。指标监听默认关闭，接入时应限制为可信监控端点可达。

对于 PCI 审计，归档失败必须产生告警、保留任务状态并启动恢复流程，不能只在 CronJob 日志中记录一条错误。

## 14. 上线验收清单

### 部署

- [ ] 每个 Region 有两个独立 VictoriaLogs Single。
- [ ] 两个实例分布在不同 AZ。
- [ ] 每个实例使用独立 PVC。
- [ ] 独立 Archive 容器与对应 VictoriaLogs Single 共用同一个 Pod 和快照 PVC。
- [ ] 没有独立 CronJob 直接挂载生产 EBS PVC。

### Lease 与任务协调

- [ ] 每个 Region 使用独立 Kubernetes Lease。
- [ ] 同一分区不能由两个任务同时提交。
- [ ] Lease 过期后可以安全接管。
- [ ] 接管任务递增 `fencing_token` 后，旧 attempt 无法通过状态存储条件更新或覆盖权威归档。
- [ ] 归档状态通过持久化记录进行幂等控制。

### 归档

- [ ] 每个分区只有一份正式 S3 归档。
- [ ] 所有 Archive 容器使用相同的 leader Lease；只有本地 VictoriaLogs 健康的 holder 执行调度与归档。
- [ ] Vector source ACK、双 sink 交付、持久化缓冲、重试与 Agent 重启后的重放行为已验证。
- [ ] 上传失败不会标记成功。
- [ ] 校验失败不会删除快照。
- [ ] 同一日期的迟到日志触发完整新 generation，恢复端只读取权威 generation。
- [ ] `COMMIT_DECIDED` 后进程退出，接管者可补完同一提交；提交标记缺失或状态落后均可修复。
- [ ] Lease 失效的旧 attempt 只能写自己的前缀，不能提交或覆盖新 `archive_generation`。
- [ ] `commit.json`、Manifest 和数据对象版本均无法被普通归档身份覆盖或删除。
- [ ] Object Lock 开关与 Bucket 配置一致，启用时留存策略通过验证。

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
- **归档来源：** 持有 leader Lease 且本地 VictoriaLogs 健康的 Archive 容器所在实例。
- **互斥：** Kubernetes Lease。
- **幂等：** 持久化分区状态 + 唯一 attempt ID + 单调 fencing token / archive generation + 条件提交。
- **完整性与追溯：** S3 Versioning、精确对象版本和 SHA-256；可选 S3 Object Lock Compliance Mode 提供额外删除保护。
- **恢复：** Manifest + SHA-256 + 分区恢复验证。

Kubernetes leader Lease 负责选出唯一执行归档的 Archive 进程，partition Lease 与状态 CAS 负责分区互斥和提交栅栏；它们不证明 Vector→VictoriaLogs 的采集完整性。LogVault 的保证边界是：健康 leader 从本地 VictoriaLogs 生成快照，将快照对象完整上传、校验并提交到 S3。上线前必须批准数值化 RPO/RTO，并通过故障注入和超过在线保留期的恢复演练验证。
