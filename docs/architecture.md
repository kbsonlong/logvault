# LogVault 架构与开发指南

本文对应当前仓库实现。LogVault 只负责把 VictoriaLogs 的日期分区快照完整归档到 S3，并支持验证后恢复。它不参与 Vector 到 VictoriaLogs 的采集确认，也不部署独立 Controller 或快照代理服务。

## 1. 运行模型

仓库构建一个 Cobra 可执行文件 `logvault`，包含两个子命令：

- `logvault archive --partition YYYYMMDD`：手动归档一个分区。
- `logvault archive --schedule`：在 VictoriaLogs storage Pod 的独立 Archive 容器中运行调度器。
- `logvault restore --partition <partition-id> --destination <new-directory>`：下载并验证已提交归档；集群模式的 ID 包含 region、cluster、storage 和日期。

每个 VictoriaLogs Pod 内的 Archive 容器访问同 Pod 的 VictoriaLogs HTTP API 和共享 PVC。`LOGVAULT_ARCHIVE_TOPOLOGY=replicated` 用于多个接收相同日志的独立单实例：所有 Archive 共用一个 leader Lease 和归档身份，只归档一份副本。`cluster` 用于分布式 VictoriaLogs：每个 `vlstorage` 使用 `(cluster name, storage ID)` 独立选主并归档本地 shard；各 shard 的状态和 S3 对象有独立身份，同时在对象键中归入同一个 cluster 前缀。Helm chart 的三副本示例是三个独立单机存储，因此默认 `replicated`。没有独立 Controller，也没有 sidecar 命令或跨 Pod 快照 HTTP 服务。

采集完整性属于 Vector 到 VictoriaLogs 的链路。LogVault 不读取 Vector checkpoint，也不接收 Vector receipt。其保证从 VictoriaLogs 创建出的快照开始：逐文件计算 SHA-256，将对象写入 S3，按精确对象版本复读并校验，最后提交 Manifest 和 Commit。`verified` 只表示归档快照字节经过校验，不代表上游日志采集无丢失。

## 2. 总体结构

```mermaid
flowchart LR
  V[Vector endpoints] --> VL0[VictoriaLogs Pod 0]
  V --> VL1[VictoriaLogs Pod 1]
  V --> VL2[VictoriaLogs Pod 2]
  subgraph Pod[每个独立 VictoriaLogs Pod]
    VL -->|本地管理 API| A[logvault archive]
    PVC[(共享快照 PVC)] --- VL
    PVC --- A
    A -->|本地健康检查| VL
  end
  A -->|竞争本存储的 leader Lease| K[Kubernetes API]
  A -->|条件写状态 / 恢复检查点| ST[(可变 S3 State Bucket)]
  A -->|不可变数据 / Manifest / Commit| S3[(启用版本控制的 S3 Bucket，可选 Object Lock)]
  R[logvault restore] -->|读取权威状态| ST
  R -->|按版本下载并校验| S3
```

Vector 对同一 source 配置三个 sink，将每条日志分别扇出到三个 VictoriaLogs 实例；实例仍各自保存数据，查询时需指定具体实例。`replicated` 模式由共享 Lease 选出一个健康 Archive，从一个本地快照 PVC 提交一份归档；它依赖 Vector 将日志写到所有副本，不提供副本间原子一致性或落后副本修复。真正分布式集群使用 `cluster` 模式，每个 storage Pod 独立归档本地数据分片，完整恢复时需要恢复同一 cluster/date 下所有 storage 成员。只有归档对象和状态写入 S3。生产部署应给 PVC、VictoriaLogs API、工作负载身份和 Kubernetes Lease 权限配置适当权限。

## 3. 组件职责

| 组件 | 代码 | 职责 |
|---|---|---|
| CLI | `cmd/logvault` | 信号处理、Cobra 子命令注册与分派 |
| Archive command | `internal/command/archive` | 配置解析、S3/VictoriaLogs/Kubernetes 依赖装配、健康检查、leader 选举与调度启动 |
| Archive core | `internal/archive` | 分区状态机、快照枚举、文件哈希、上传、Manifest/Commit、故障恢复、恢复下载和调度指标 |
| VictoriaLogs adapter | `internal/vlogs` | 调用 VictoriaLogs 分区快照管理 API，并访问本地快照目录 |
| S3 adapter | `internal/s3store`、`internal/archive/s3_adapters.go` | AWS SDK 凭证链、对象版本、可选 Object Lock、条件写、multipart 与状态 CAS |
| Kubernetes Lease | `internal/kubelease` | 创建、获取、续约、释放 Lease；Lease 丢失时取消持有者上下文 |
| Restore command | `internal/command/restore` | 解析分区参数、装配 S3 并调用恢复校验流程 |
| Alert webhook | `internal/alert` | 调度重试耗尽后发送受限字段的失败通知 |

开发时先在 `internal` 中实现并测试领域行为，再通过 `internal/command` 装配外部依赖。CLI 子命令保持薄层，不要把状态机或 S3 规则写进 Cobra 配置。

## 4. 归档时序

调度在 UTC 日期 N 归档至 N-1。常规运行只检查前一天，并先通过 VictoriaLogs `/internal/partition/list` 确认该分区存在；空分区会正常跳过。设置可选的 `LOGVAULT_ARCHIVE_START_DATE` 才会从指定 UTC 日期开始，对当前仍存在的分区执行历史补扫。若需要补档已从 VictoriaLogs 中删除的分区，必须走显式的归档恢复/导入流程。VictoriaLogs timezone 用于检测计划运行时刻是否跨越到不同日历日期：发生跨日时记录 WARN，并把 `logvault_archive_schedule_utc_date_mismatch` 指标置为 1，便于管理员告警并核对配置。这个检查不改变 N-1 归档规则。

```mermaid
sequenceDiagram
  participant P as Archive Pod
  participant V as 本地 VictoriaLogs
  participant K as Kubernetes Lease
  participant T as State Bucket
  participant S as Archive Bucket

  P->>V: GET /metrics 健康检查
  P->>K: 竞争共享 leader Lease
  K-->>P: 获得 Lease
  P->>V: 再次确认本地端点健康
  P->>K: 获取分区 Lease
  P->>T: 读取分区状态与 ETag
  P->>V: 创建日期快照并读取本地文件
  P->>T: CAS 保存快照状态与 multipart 检查点
  loop 每个快照文件
    alt 文件小于 multipart 阈值
      P->>S: 单次 PutObject
    else 文件达到阈值
      P->>S: 可恢复 multipart 上传
      P->>T: 每片 CAS 保存 checkpoint
    end
    S-->>P: 对象版本
    P->>S: 按精确版本复读并校验大小和 SHA-256
    P->>T: 按批次 CAS 记录完成对象
  end
  P->>S: 写入 Manifest
  P->>T: CAS 持久化 pending commit 决策
  P->>S: 写入 Commit marker
  P->>T: CAS 标记权威 generation 已提交
  P->>V: 清理快照
```

核心不变量：

1. 健康检查通过后才参与选主；获胜后再次检查。VictoriaLogs 不健康、Lease 失效或进程收到 SIGTERM 时，取消调度与当前任务。
2. Leader Lease 负责从 Archive 容器中选择调度副本：复制模式下同一副本组共享一个 Lease；分布式集群模式下每个 cluster/storage 成员单独选主。分区 Lease 负责同一归档分区互斥；State Bucket 的 ETag CAS 负责持久化并发保护。三者不能互相替代。
3. 归档对象通过独立 attempt 前缀、条件创建、精确 Version ID 和 SHA-256 校验保证可追溯。状态 Bucket 必须支持条件写且不能启用阻止覆盖的默认 Object Lock；归档 Bucket 必须启用版本控制，Object Lock 由 `LOGVAULT_S3_OBJECT_LOCK_ENABLED` 控制。
4. 达到阈值的 multipart 上传进度写入状态对象。进程重启后通过 S3 `ListParts` 对账；上传中断不能被当作已提交归档。小文件使用单次 PutObject，上传后仍校验大小和 SHA-256。已完成对象引用默认每 100 个批量写入状态，循环结束时强制刷新剩余引用。
5. `COMMIT_DECIDED` 是持久化决定。恢复者必须完成同一 Manifest、Commit 与 generation，不能在恢复时切换 attempt。
6. 已提交分区不可由普通重试覆盖。迟到数据的补档/替换需要人工制定并执行独立运维流程；当前实现不会自动判断迟到数据或替换权威 generation。
7. Restore 只读取状态中权威 generation 引用的对象版本，校验 Commit、Manifest、大小和 SHA-256，并写入一个不存在的新目录；不覆盖在线 VictoriaLogs 数据目录。

## 5. 状态与对象布局

归档状态包含分区、活动 attempt、来源实例、fencing token、generation、multipart 检查点、待提交决定和清理结果。状态定义在 `internal/archive/model.go`，归档流程位于 `internal/archive/service.go`。

S3 数据对象按如下结构组织：

```text
region=<escaped-region>/partition=<YYYYMMDD>/attempt=<id>/data/<snapshot-index>/<relative-path>
region=<escaped-region>/partition=<YYYYMMDD>/attempt=<id>/manifest.json
region=<escaped-region>/partition=<YYYYMMDD>/attempt=<id>/commit.json
```

Manifest 记录来源实例、attempt、generation、fencing token、每个数据对象的 key、大小、SHA-256 和精确版本 ID；启用 Object Lock 时再记录保留截止时间。分布式模式还记录 cluster name 和 storage ID。Commit 引用 Manifest。State key 由分区 ID 生成：复制模式为 region/date，集群模式增加 cluster/storage 身份。Archive 对象使用 `region=.../` 前缀，State 使用 `partition-state/` 前缀；可共用一个启用 Versioning 的 Bucket，Object Lock 由配置开关决定，但不能给 Bucket 配置默认 Object Lock 保留规则，以免锁住可变 State。生命周期规则只应匹配 Archive 前缀。旧版本对象仍使用 `partition=<date>/attempt=<id>/...`；State 中的 `object_prefix` 记录新对象路径，缺少该字段的旧状态按旧前缀恢复，因此无需搬迁现存对象。分布式模式下每个 storage 成员有自己的状态与对象前缀，完整恢复同一日期的数据需要收集该集群所有成员的归档。

常见状态路径：

```text
LOCKED -> SNAPSHOTTED -> UPLOADING -> VERIFIED -> UPLOADED
       -> COMMIT_DECIDED -> COMMITTED
```

失败会保留可恢复的状态与快照；未提交的 attempt 不会成为恢复来源。对 `COMMIT_DECIDED` 的恢复优先于新快照创建。

## 6. 选主与调度配置

所有 Archive 副本配置相同的调度、VictoriaLogs、S3 和 Lease 参数，并通过 Downward API 提供自己的 `POD_NAME`、`POD_NAMESPACE`。每个副本的 `LOGVAULT_SOURCE_INSTANCE` 应是稳定的逻辑来源标识，而非会随重启变化的 Pod 名称。Archive 需要访问本地快照 PVC、VictoriaLogs 管理 API、S3 两个 Bucket，以及 namespaced Lease 的 get/create/update 权限。

关键设置：

```text
LOGVAULT_ARCHIVE_LEADER_ELECTION=true
LOGVAULT_ARCHIVE_TOPOLOGY=replicated # replicated 或 cluster
# cluster 模式时还要设置：LOGVAULT_ARCHIVE_CLUSTER_NAME=prod-vl
LOGVAULT_ARCHIVE_LEADER_LEASE_ID=<所有候选 Archive 副本共享的 Lease ID>
LOGVAULT_SNAPSHOT_ROOT=<VictoriaLogs 快照目录>
LOGVAULT_VICTORIALOGS_URL=http://127.0.0.1:9428
# 可选：设置后，从该 UTC 日期开始补扫当前存在的历史分区
LOGVAULT_ARCHIVE_START_DATE=<YYYYMMDD>
LOGVAULT_ARCHIVE_SCHEDULE_UTC=02:00
LOGVAULT_VICTORIALOGS_TIMEZONE=UTC
LOGVAULT_ARCHIVE_REGION=<归档逻辑区域基名>
LOGVAULT_SOURCE_INSTANCE=<稳定的 VictoriaLogs 来源 ID 基名>
LOGVAULT_ARCHIVE_BUCKET=<启用 Versioning 的 Bucket>
LOGVAULT_STATE_BUCKET=<可与归档共用的 Bucket>
LOGVAULT_RETENTION_DAYS=366
LOGVAULT_S3_OBJECT_LOCK_ENABLED=false # true 时目标 Bucket 必须启用 Object Lock
AWS_REGION=<S3 区域>
LOGVAULT_S3_KMS_KEY_ID=<KMS key ARN>
```

S3 凭证使用 AWS SDK for Go v2 默认 provider chain，支持 EKS IRSA/OIDC、ECS/EC2 role、shared profile/SSO 和环境凭证。生产推荐工作负载身份，不要分配长期 AK/SK。IRSA 凭证通常对同 Pod 容器共享，因此需要评估 VictoriaLogs 主容器是否也可访问该身份。

Archive metrics 通过 `LOGVAULT_ARCHIVE_METRICS_ADDR` 开启，仅限调度模式；无内置认证，应限制网络可达范围。调度失败可配置 `LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL` 和可选 Bearer token。

## 7. 开发与验证

```sh
rtk go run ./cmd/logvault --help
rtk go run ./cmd/logvault archive --help
rtk go run ./cmd/logvault restore --help
rtk go test ./...
rtk go vet ./...
```

MinIO、镜像构建和 VictoriaLogs 真实快照恢复演练见[本地开发说明](local-development.md)。普通单元测试通过不代表真实 AWS/EKS、目标 VictoriaLogs 版本或生产 PVC 权限已验收。

| 修改范围 | 主要位置 | 验证重点 |
|---|---|---|
| 状态机或提交规则 | `internal/archive/model.go`、`service.go` | 并发 CAS、崩溃窗口、pending commit 修复、重试幂等 |
| S3 对象与上传 | `internal/s3store`、`internal/archive/s3_adapters.go` | 精确版本、SHA-256、可选 Object Lock、multipart 中断恢复 |
| 快照适配 | `internal/vlogs` | API 认证、快照文件路径与 PVC 权限、目标 VictoriaLogs 版本演练 |
| Kubernetes Lease | `internal/kubelease`、`internal/command/archive/leader.go` | 创建、续约、失效取消、健康检查和接管 |
| 调度与指标 | `internal/archive/scheduler.go`、`metrics.go` | UTC N-1、时区跨日告警、启动补扫、退避和指标 |
| 恢复 | `internal/archive/restore.go`、`internal/command/restore` | 损坏对象、精确版本、路径安全、目标目录存在和恢复查询 |
| 部署 | `deploy/`、Dockerfile | 镜像参数、权限、PVC 挂载、身份与集群 dry-run |

真实环境验证边界需单独记录：MinIO 集成测试验证本地 S3 兼容行为，不等同 AWS Object Lock/IAM；本地 VictoriaLogs drill 不等同生产集群故障切换或恢复验收。
