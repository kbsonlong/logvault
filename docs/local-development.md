# 本地开发与集成验证

本指南覆盖 MinIO、本地测试、构建和 VictoriaLogs 快照恢复演练。Compose 使用的账号仅用于本地开发，不可复用于生产或真实审计数据。

## 1. 启动 MinIO

```sh
rtk docker compose up -d minio
rtk docker compose --profile init run --rm minio-init
```

初始化创建单个 `logvault-archive-local` Bucket（Versioning；Object Lock 可选且不设默认保留规则）；默认 `LOGVAULT_S3_OBJECT_LOCK_ENABLED=false`，归档对象仍校验精确版本、大小和 SHA-256。开启开关后，归档对象按 `LOGVAULT_RETENTION_DAYS` 设置 COMPLIANCE 保留。`region=.../` 是归档前缀，`partition-state/` 是可变状态前缀。

本地端点为 S3 `http://localhost:9000`、Console `http://localhost:9001`，区域 `us-east-1`。Compose 的测试凭证是公开开发默认值，只可用于本地 MinIO。检查服务：

```sh
curl -fsS http://localhost:9000/minio/health/ready
```

## 2. 自动化验证

启动 MinIO 并运行 tagged 集成测试：

```sh
rtk proxy bash scripts/test-minio-integration.sh
```

脚本会复用当前 Compose MinIO；若 endpoint 已健康但不属于此 Compose 项目，则拒绝初始化。可传 `--down-after` 停止服务，默认保留容器和数据卷。

也可以手动指定环境变量运行：

```sh
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
LOGVAULT_MINIO_REGION=us-east-1 \
rtk proxy go test -tags=integration ./internal/s3store/... ./internal/archive/... -count=1
```

测试覆盖精确对象版本、SHA-256、可选 Object Lock 保留、条件创建、multipart 恢复和 Archive State ETag CAS。开启 Object Lock 的测试对象不能提前删除；使用唯一测试身份，并在需要清理时确认后再移除整个本地数据卷。

运行常规检查：

```sh
rtk go test ./...
rtk go vet ./...
rtk go build -o ./logvault ./cmd/logvault
```

## 3. S3 认证

LogVault 使用 AWS SDK for Go v2 默认凭证链。生产可使用 EKS IRSA/OIDC、ECS/EC2 role；开发者可用 shared profile、IAM Identity Center/SSO 或临时环境凭证。推荐生产使用工作负载身份，不要创建长期 AK/SK Kubernetes Secret。`LOGVAULT_S3_ACCESS_KEY` 和 `LOGVAULT_S3_SECRET_KEY` 仅用于确实需要静态凭证的场景，并且必须成对设置；session token 可用于临时凭证。

例如开发者可先运行 `aws sso login --profile audit-dev`，再设置 `AWS_PROFILE=audit-dev`、`AWS_REGION=us-east-1` 后执行命令。MinIO 场景另外配置 `LOGVAULT_S3_ENDPOINT`；凭证选择与 endpoint 相互独立。

## 4. 本地运行调度器

开发环境可在单进程运行调度器。默认只检查昨天，并通过 VictoriaLogs 分区列表跳过不存在的日期。只有设置可选的 `LOGVAULT_ARCHIVE_START_DATE` 时，才从该 UTC 日期补扫当前仍存在的历史分区。UTC 日期 N 每日处理 N-1。UTC 计划时刻映射到 `LOGVAULT_VICTORIALOGS_TIMEZONE` 后若跨到不同日历日期，进程会写 WARN 并置位 `logvault_archive_schedule_utc_date_mismatch` 指标。配置告警监控此指标。

```sh
LOGVAULT_ARCHIVE_REGION=us-east-1 \
LOGVAULT_SOURCE_INSTANCE=local-victoria-logs \
LOGVAULT_SNAPSHOT_ROOT=/path/to/victoria-logs/snapshots \
LOGVAULT_VICTORIALOGS_URL=http://127.0.0.1:9428 \
LOGVAULT_ARCHIVE_BUCKET=logvault-archive-local \
LOGVAULT_STATE_BUCKET=logvault-archive-local \
LOGVAULT_ARCHIVE_SCHEDULE_UTC=02:00 \
LOGVAULT_VICTORIALOGS_TIMEZONE=UTC \
LOGVAULT_RETENTION_DAYS=366 \
LOGVAULT_S3_KMS_KEY_ID=local-test-key \
LOGVAULT_S3_REGION=us-east-1 \
LOGVAULT_S3_ENDPOINT=http://localhost:9000 \
LOGVAULT_S3_ACCESS_KEY=logvault-local \
LOGVAULT_S3_SECRET_KEY=logvault-local-secret \
POD_NAMESPACE=default POD_NAME=local-archive \
rtk go run ./cmd/logvault archive --schedule
```

本地示例不打开 leader 选举；多副本部署时设置 `LOGVAULT_ARCHIVE_LEADER_ELECTION=true`。所有竞争同一逻辑 VictoriaLogs 数据的 Archive 候选者必须共享 `LOGVAULT_ARCHIVE_LEADER_LEASE_ID`、`LOGVAULT_ARCHIVE_REGION` 和稳定的 `LOGVAULT_SOURCE_INSTANCE`，确保同一时间只有一个副本归档，并允许其他健康副本接管。彼此独立且需要分别归档的数据源才使用不同 ID 和 region。指标服务通过 `LOGVAULT_ARCHIVE_METRICS_ADDR` 开启，只接受调度模式。该 endpoint 无认证，应限制到可信监控网络。可选的失败通知配置为 `LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL` 和 `LOGVAULT_ARCHIVE_ALERT_BEARER_TOKEN`。

## 5. Kubernetes Archive 容器

把 Archive 容器放到每个 VictoriaLogs storage Pod 内，与 VictoriaLogs 共享快照 PVC。Kind chart 中三个 Vector sink 将日志分别写入三个独立单机 VictoriaLogs；使用 `LOGVAULT_ARCHIVE_TOPOLOGY=replicated` 时，三个 Archive 共用 Lease，只归档一个健康副本。分布式 VictoriaLogs 集群使用 `LOGVAULT_ARCHIVE_TOPOLOGY=cluster`，并设置稳定的 `LOGVAULT_ARCHIVE_CLUSTER_NAME`；每个 storage Pod 以自身 `POD_NAME` 作为成员身份，获取独立 Lease、归档自己的 shard，S3 对象按 cluster/storage 分层。Vector sink 之间不是事务性复制，leader 切换时可能从另一个本地副本继续；需监控各 sink 的失败和积压。Lease 权限样例为 `deploy/archive-worker-rbac.yaml`。

Archive 需挂载 VictoriaLogs 实际快照目录，并配置以下主要值：

```text
LOGVAULT_ARCHIVE_LEADER_ELECTION=true
LOGVAULT_ARCHIVE_TOPOLOGY=replicated # replicated 或 cluster
# cluster 模式时还要设置：LOGVAULT_ARCHIVE_CLUSTER_NAME=prod-vl
LOGVAULT_ARCHIVE_LEADER_LEASE_ID=<同一归档拓扑候选副本共享的基名>
LOGVAULT_SNAPSHOT_ROOT=<共享 PVC 内快照目录>
LOGVAULT_VICTORIALOGS_URL=http://127.0.0.1:9428
# 可选：仅在启动历史补扫时设置
LOGVAULT_ARCHIVE_START_DATE=<YYYYMMDD>
LOGVAULT_ARCHIVE_SCHEDULE_UTC=02:00
LOGVAULT_VICTORIALOGS_TIMEZONE=<VictoriaLogs 实际 IANA 时区>
LOGVAULT_ARCHIVE_REGION=<逻辑归档区域基名>
LOGVAULT_SOURCE_INSTANCE=<稳定的逻辑来源标识基名>
LOGVAULT_ARCHIVE_BUCKET=<启用 Versioning 的 Bucket>
LOGVAULT_STATE_BUCKET=<与归档共用的 Bucket>
LOGVAULT_RETENTION_DAYS=366
LOGVAULT_S3_OBJECT_LOCK_ENABLED=false
AWS_REGION=<S3 区域>
LOGVAULT_S3_KMS_KEY_ID=<KMS key ARN>
POD_NAME=<Downward API>
POD_NAMESPACE=<Downward API>
```

还需配置可选上传/本地读取限速、重试参数和告警通知。VictoriaLogs 管理 API 开启认证时提供 `LOGVAULT_VICTORIALOGS_AUTH_KEY`。Archive 需要本地 PVC 读写、VictoriaLogs 管理 API、S3 archive/state 所需权限以及 Lease get/create/update。工作负载身份通常以 Pod 为边界，VictoriaLogs 容器可能共享该身份，应评估其权限范围。

## 6. 构建镜像与 CLI

```sh
rtk docker build --platform linux/arm64 -t logvault:dev .
rtk docker image inspect logvault:dev --format '{{.Config.User}} {{json .Config.Entrypoint}}'
rtk go run ./cmd/logvault --help
rtk go run ./cmd/logvault archive --help
rtk go run ./cmd/logvault restore --help
```

镜像构建成功不代表 Kubernetes 部署已验收。需要在目标集群检查非 root 文件权限、真实 PVC mount、AWS 身份、Lease RBAC 和 VictoriaLogs API 访问。

## 7. 恢复已提交分区

单分区 `--partition --destination` 模式从可变状态 Bucket 找到权威 generation，按精确 S3 version ID 下载并验证到一个新目录；它不会修改 VictoriaLogs 数据目录。需要直接恢复到一个全新的 VictoriaLogs 实例时，可使用日期范围模式。它会先恢复并校验范围内全部分区，再将完整 `partitions` 目录发布到 `--storage-data-path`。VictoriaLogs 必须保持停止状态，目标 `partitions` 目录必须不存在或为空；有已存在分区时命令会拒绝覆盖。

```sh
LOGVAULT_S3_REGION=us-east-1 \
LOGVAULT_S3_ENDPOINT=http://localhost:9000 \
LOGVAULT_S3_ACCESS_KEY=logvault-local \
LOGVAULT_S3_SECRET_KEY=logvault-local-secret \
LOGVAULT_ARCHIVE_BUCKET=logvault-archive-local \
LOGVAULT_STATE_BUCKET=logvault-archive-local \
rtk go run ./cmd/logvault restore \
  --partition '<partition-id-from-manifest-or-state>' \
  --destination /tmp/logvault-restore-output
```

恢复 2026-11-05 至 2026-11-09（含首尾）的 replicated 归档到新的 VictoriaLogs 数据目录：

```sh
LOGVAULT_S3_REGION=ap-east-1 \
LOGVAULT_S3_ENDPOINT=http://localhost:9000 \
LOGVAULT_S3_ACCESS_KEY=logvault-local \
LOGVAULT_S3_SECRET_KEY=logvault-local-secret \
LOGVAULT_ARCHIVE_BUCKET=logvault-archive-local \
LOGVAULT_STATE_BUCKET=logvault-archive-local \
rtk go run ./cmd/logvault restore \
  --region ap-east-1-pack \
  --from-date 20261105 \
  --to-date 20261109 \
  --storage-data-path /tmp/victorialogs-restore/storage
```

日期范围按 UTC 日历日解释，最多 3660 天。命令将为每一天查找完整 partition ID（replicated 模式为 `<region>/<date>`），要求每一天均有已提交归档，并验证精确 S3 对象版本和 SHA-256。只有全部恢复成功后，才会一次性发布 `storage/partitions`。对于 cluster topology，可同时传入 `--cluster-name` 和 `--storage-id`；二者必须一起指定。容器中运行 restore 的 UID/GID 应与 VictoriaLogs 进程匹配，以便其读取恢复文件。

生产恢复后仍需使用兼容的 VictoriaLogs 版本启动新实例、查询验证目标分区，并记录 RTO 证据。

## 8. 真实 VictoriaLogs 恢复演练

脚本使用固定 VictoriaLogs 镜像版本，向固定 UTC 分区写入唯一标记，调用真实分区快照 API，经 MinIO 完成归档和 Restore，再启动全新 VictoriaLogs 实例查询标记。Docker 和健康的 MinIO endpoint 必需；脚本无依赖时会输出 `SKIP`。

```sh
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
LOGVAULT_MINIO_REGION=us-east-1 \
rtk proxy bash scripts/test-victorialogs-restore-drill.sh
```

脚本会清理 VictoriaLogs 容器和临时目录。MinIO Archive Bucket 默认不强制 Object Lock；开启 `LOGVAULT_S3_OBJECT_LOCK_ENABLED=true` 时，测试对象使用 COMPLIANCE 保留且不能由应用账号提前删除。演练证明 pinned 本地版本的 snapshot-to-S3-to-restore-to-query 流程，不代替对生产 VictoriaLogs 版本、AWS Object Lock/IAM、PVC 权限和 Kubernetes 故障切换的验收。

## 9. 停止或重置 MinIO

停止容器但保留数据：

```sh
rtk docker compose down
```

确认要销毁本地测试数据后，删除数据卷：

```sh
rtk docker compose down --volumes
```
