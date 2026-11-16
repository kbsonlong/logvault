# LogVault 用户手册

本文以香港 EKS 环境为例，说明从 AWS IAM/OIDC、S3、Helm 配置，到确认每日归档成功和恢复查询的完整操作流程。

## 1. 本例参数

| 参数 | 示例值 | 用途 |
| --- | --- | --- |
| EKS 集群 | `pci-eks-hk-36` | 提供 Kubernetes OIDC issuer |
| AWS 区域 | `ap-east-1` | EKS、S3 bucket 和 AWS API 的实际区域 |
| S3 bucket | `sl-pci-logs-hk` | Archive 对象和可变状态对象；也可以使用两个 bucket |
| LogVault archive region | `ap-east-1-pack` | S3 Key 和 partition ID 中的归档身份；可与 AWS 区域名不同 |
| Kubernetes namespace | `kubesphere-logging-system` | VictoriaLogs 和 Archive Pod 所在 namespace |
| ServiceAccount | `victorialogs-archiver` | IRSA 信任策略绑定的 Kubernetes 身份 |
| IAM role | 由管理员指定 | 由 `${AWS_ACCOUNT_ID}` 和 role 名组成 |

这里 `archive.region` 是**归档身份**；`archive.s3.region` 是 **S3 bucket 所在的 AWS 区域**。对本例，应分别设置成 `ap-east-1-pack` 和 `ap-east-1`。

## 2. AWS 管理员准备 IAM/OIDC

LogVault 使用 EKS IRSA/OIDC。它不需要 Pod Identity Association，也不需要给 Archive Pod 的 IAM role 授予 `eks:CreatePodIdentityAssociation` 或 `iam:PassRole`。IRSA 要求 EKS 集群存在 IAM OIDC provider，并通过 ServiceAccount 注解让 Pod 获取 role 凭证；信任策略应将 `sub` 限定到 namespace 和 ServiceAccount。[AWS EKS IRSA 配置说明](https://docs.aws.amazon.com/eks/latest/userguide/associate-service-account-role.html)

### 2.1 确认 OIDC provider

先在有权限的 AWS CLI profile 下获取账号 ID，并设置集群名和区域：

```sh
export AWS_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
export ARCHIVE_ROLE_NAME="<archive-role-name>"
export EKS_CLUSTER_NAME=pci-eks-hk-36
export AWS_REGION=ap-east-1
```

确认该身份属于 IAM role 所在账号。由有集群管理权限的管理员在 EKS Console 查看 `pci-eks-hk-36` 的 OIDC issuer URL，并在 IAM Console 的 **Identity providers** 中确认对应 provider 已存在。Issuer 通常类似：

```text
https://oidc.eks.ap-east-1.amazonaws.com/id/EXAMPLEOIDCPROVIDERID
```

IAM provider ARN 和信任策略的 condition key 使用去掉 `https://` 的 issuer host。若 provider 不存在，由 EKS/IAM 管理员为该集群创建；此步骤不需要让日常应用部署人员执行 AWS EKS 管理命令。

### 2.2 创建或调整 IAM role 信任策略

从集群读取完整 OIDC issuer。后续 `OIDC_PROVIDER` 使用去掉 `https://` 的 issuer host 和 path；不要只填最后一段 provider ID。`aud` 和 `sub` 必须精确匹配：

```sh
export OIDC_ISSUER="$(aws eks describe-cluster --name "$EKS_CLUSTER_NAME" \
  --region "$AWS_REGION" --query 'cluster.identity.oidc.issuer' --output text)"
export OIDC_PROVIDER="${OIDC_ISSUER#https://}"
```

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowLogVaultArchiveServiceAccount",
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::${AWS_ACCOUNT_ID}:oidc-provider/${OIDC_PROVIDER}"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "${OIDC_PROVIDER}:aud": "sts.amazonaws.com",
          "${OIDC_PROVIDER}:sub": "system:serviceaccount:kubesphere-logging-system:victorialogs-archiver"
        }
      }
    }
  ]
}
```

将 JSON 保存为模板后，用当前 AWS CLI 身份渲染账号和完整 OIDC issuer，再把渲染结果粘贴到 IAM Console 或作为 trust policy 文件使用。变量列表要用单引号，避免 shell 先展开变量：

从 LogVault 仓库根目录执行下面命令；`docs/logvault-archive-trust-policy.json` 是仓库内的输入模板，`>` 会自动创建 `/tmp` 下的输出文件。如果命令在没有仓库的服务器上运行，先把模板复制到该服务器，或把输入路径替换成已有模板（例如 `2.json`）。

```sh
envsubst '${AWS_ACCOUNT_ID} ${OIDC_PROVIDER}' \
  < docs/logvault-archive-trust-policy.json \
  > /tmp/logvault-archive-trust-policy.json
```

`docs/` 下含 IAM ARN 的 JSON 均为模板；IAM 不会自动展开 `${...}`。应用前必须使用 `envsubst` 或等效方式渲染。

仓库也提供可编辑模板：[IRSA trust policy](logvault-archive-trust-policy.json)。IAM role 的 trust policy 决定谁可以 assume role；下面的 S3 permissions policy 决定该 role assume 后可以访问什么。

### 2.3 附加最小 S3 permissions policy

默认策略模板见 [S3 permissions policy](logvault-archive-s3-permissions.json)。将 `${ARCHIVE_BUCKET}` 和 `${STATE_BUCKET}` 渲染为实际 bucket 名后，它只给 Archive 对象授予 `s3:GetObject`、`s3:GetObjectVersion`、`s3:PutObject`、`s3:DeleteObject`、`s3:AbortMultipartUpload` 和 `s3:ListMultipartUploadParts`；State 对象只授予 `s3:GetObject`、`s3:PutObject`。当前 Archive/Restore 实现通过状态记录中的对象 Key 和 multipart Upload ID 工作，不需要列举整个 bucket 或列举所有 multipart uploads。

**每个 role 应只配置它实际需要的 bucket ARN**。Archive 和 State 可以共用 bucket，也可以分别配置不同 bucket。Multipart 上传和恢复检查点需要 `s3:AbortMultipartUpload` 与 `s3:ListMultipartUploadParts`，见 [AWS S3 multipart 权限说明](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)。

该 Archive role 不需要 `s3:ListBucket`。运行独立的只读审计脚本时，审计身份需要另行授予目标 bucket 的 `s3:ListBucket` 和对象的 `s3:GetObject`；不要因此把 bucket 列举权限加回到 Archive role。

`s3:DeleteObject` 用于清理未提交 attempt 和中止后遗留对象；LogVault 不以它删除权威已提交归档。若组织策略禁止 Archive role 删除任何对象，可以移除此 action，但失败 attempt 可能留下孤儿对象，并产生清理失败日志。

bucket 必须开启 Versioning，LogVault 用对象版本信息恢复并校验已提交归档。[S3 Versioning 保留对象多个版本](https://docs.aws.amazon.com/AmazonS3/latest/userguide/versioning-workflows.html)

默认使用 `archive.s3.objectLockEnabled: false`：不要求 bucket 开启 Object Lock，也不需要 `s3:PutObjectRetention` 或 `s3:GetObjectRetention`。若显式启用 Object Lock，才将这两个 action 加到**归档对象 ARN**的策略中；bucket 不应设置会套用到 `partition-state/` 的默认保留期，因为状态对象需要更新。S3 Object Lock 的保留权限说明见 [AWS S3 Object Lock 文档](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html)。

如果使用 SSE-KMS customer-managed key，除了 S3 权限外，还要在 IAM policy 和 KMS key policy 中授权 `kms:GenerateDataKey` 与 `kms:Decrypt`，并把 key ARN 配到 `archive.s3.kmsKeyID`。[AWS SSE-KMS 权限说明](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html)

#### 用 AWS CLI 创建权限策略和 IRSA role

需要命令行创建时，仓库提供了完整的 [AWS CLI + eksctl 最小权限步骤](logvault-archive-irsa-setup.md)：`eksctl utils associate-iam-oidc-provider` 只负责集群 OIDC provider，AWS CLI 创建限定到目标 bucket 对象 ARN 的 S3 policy、创建限制到指定 namespace/ServiceAccount 的 role trust，再把 S3 policy 附加到 role。把示例里的集群、namespace、ServiceAccount 和 bucket 名替换成实际值。

这里区分两类权限：Archive role 的运行时权限只有 S3 对象操作；执行创建的管理员身份需要 IAM 创建/附加策略和 role 的权限，首次创建 OIDC provider 时还需要对应 IAM OIDC provider 权限。应用部署人只需 Helm/Kubernetes 部署权限。IRSA 不需要 `iam:PassRole`、`eks:CreatePodIdentityAssociation`，也不需要给 Archive role 授予 `s3:ListBucket`。

### 2.4 ServiceAccount 注解与部署权限边界

Archive Pod 使用的 ServiceAccount 必须带有 IAM role ARN 注解：

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: victorialogs-archiver
  namespace: kubesphere-logging-system
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::${AWS_ACCOUNT_ID}:role/${ARCHIVE_ROLE_NAME}
```

若 Helm 创建 ServiceAccount，设置 `archive.serviceAccountRoleArn`；若该 ServiceAccount 已由其他配置管理，设置 `archive.createServiceAccount: false` 并确认注解已存在。IRSA 凭证在 Pod 创建时注入；修改注解后需滚动重建对应 Pod，现有 Pod 不会自动获得新 token/role 环境变量。

如果管理员已经创建 IAM role 和信任策略，应用部署人员通常只需要对应 namespace 的 Kubernetes/Helm 部署权限，不需要 IAM 管理权限。不要为了使用 IRSA 而申请 `iam:PassRole`；那是 Pod Identity Association 等不同流程会涉及的权限。

当前 chart 中 VictoriaLogs 与 `logvault-archive` sidecar 位于同一个 Pod、使用同一个 ServiceAccount，因此 IRSA 的权限边界是整个 Pod，而不是单个容器。若安全边界要求 VictoriaLogs 主容器不能取得 S3 凭证，应改为独立的 Archive 工作负载并单独验收，不能只靠 container securityContext 隔离。

恢复过程只读 S3。生产可为恢复 Pod 单独创建 `victorialogs-restore` ServiceAccount/IAM role，只授予 Archive 和 State 对象 ARN 上的 `s3:GetObject`、`s3:GetObjectVersion`，并将信任策略 `sub` 改为 `system:serviceaccount:kubesphere-logging-system:victorialogs-restore`。本手册的测试 YAML 为便于直接验证，复用现有 `victorialogs-archiver` 身份；该 role 会比恢复所需权限更宽。

## 3. S3 bucket 准备

在 S3 Console 对 `sl-pci-logs-hk` 执行以下设置：

1. 区域为 `ap-east-1`。
2. 启用 Versioning。
3. 默认 Object Lock 关闭；LogVault 当前默认不开启 Object Lock。
4. 配置适合组织留存要求的生命周期规则前，先确认不会在所需保留期内删除归档版本。
5. 若 Archive 和 State 使用同一 bucket，不要给 `partition-state/` 设置默认 Object Lock retention。

归档前缀示例：

```text
region=ap-east-1-pack/partition=20261105/attempt=<attempt-id>/data/...
region=ap-east-1-pack/partition=20261105/attempt=<attempt-id>/manifest.json
region=ap-east-1-pack/partition=20261105/attempt=<attempt-id>/commit.json
partition-state/<sha256-of-partition-id>.json
```

复制模式的 partition ID 是 `<archive-region>/<date>`，例如 `ap-east-1-pack/20261105`。Cluster topology 还会包含 cluster 和 storage ID；恢复时必须对应到正确的 storage shard。

## 4. Helm 配置和启动归档

下面是香港新 pack 归档的 values 示例。它启用小文件打包、OIDC 和不开启 Object Lock：

```yaml
archive:
  enabled: true
  topology: replicated
  region: ap-east-1-pack
  timezone: UTC
  scheduleUTC: "02:00"
  startDate: ""
  pack:
    enabled: true
    smallFilesBelowBytes: 1048576
    targetSizeBytes: 67108864
  serviceAccountName: victorialogs-archiver
  serviceAccountRoleArn: arn:aws:iam::${AWS_ACCOUNT_ID}:role/${ARCHIVE_ROLE_NAME}
  createServiceAccount: true
  s3:
    authMode: oidc
    region: ap-east-1
    endpoint: ""
    archiveBucket: sl-pci-logs-hk
    stateBucket: sl-pci-logs-hk
    objectLockEnabled: false
    kmsKeyID: ""

minio:
  enabled: false
```

若 ServiceAccount 已由其他部署管理，改为：

```yaml
archive:
  createServiceAccount: false
  serviceAccountName: victorialogs-archiver
  serviceAccountRoleArn: ""
```

并确认已有 ServiceAccount 带正确的 `eks.amazonaws.com/role-arn` 注解。若当前 VictoriaLogs StatefulSet 不是由此 Helm chart 管理，**不要在同 namespace 额外安装一套 VictoriaLogs**；将等价配置并入现有的 Helm/KubeSphere 配置源。

若当前工作负载确由此 chart 管理，将 values 保存为模板，例如 `values-hk-archive.yaml.template`。先渲染账号和 role 名，再升级既有 release：

```bash
envsubst '${AWS_ACCOUNT_ID} ${ARCHIVE_ROLE_NAME}' \
  < values-hk-archive.yaml.template > values-hk-archive.yaml
helm upgrade <existing-release> deploy/helm/logvault \
  --namespace kubesphere-logging-system \
  --reuse-values \
  -f values-hk-archive.yaml
kubectl rollout status -n kubesphere-logging-system \
  statefulset/<existing-statefulset-name> --timeout=10m
```

默认调度在 UTC 每日 `02:00` 归档 UTC 前一天确实存在的分区。若要把仍在线的旧日期重新写入新的 `ap-east-1-pack` 命名空间，可临时设置 `archive.startDate` 做 catch-up；确认补档结束后再恢复为空，避免每轮调度都重新扫描整段历史。该功能只会从 VictoriaLogs 当前仍存在的分区创建新归档，不会把旧 S3 对象自动改写到新前缀。

本 chart 的默认 `archive.pack.enabled` 是 `false`；未明确启用 pack 时，小文件会单独作为 S3 对象上传。启用后，小于阈值的文件放入 tar pack，manifest 记录每个文件是 `raw` 还是 `pack`，恢复器会按 manifest 自动展开，无需手工判断或解包。

## 5. 验证归档成功

查看部署、身份和归档日志：

```bash
kubectl get pod -n kubesphere-logging-system --context pci-eks-hk-36 victorialogs-0 \
  -o jsonpath='{.spec.serviceAccountName}{"\n"}'

kubectl get serviceaccount -n kubesphere-logging-system --context pci-eks-hk-36 \
  victorialogs-archiver -o yaml

kubectl logs -f -n kubesphere-logging-system --context pci-eks-hk-36 \
  victorialogs-0 -c logvault-archive
```

归档成功日志包含类似字段：

```text
logvault archive: scheduled partition 20261109 status=COMMITTED generation=1 attempt=<id> cleanup_status=<status> manifest=<s3-key>
```

`status=COMMITTED` 表示该分区已有权威提交。若同时出现清理失败日志，检查 `cleanup_status` 和随后的错误；清理状态与归档提交状态要分别判断。

### 5.1 S3 只读审计

在有只读 S3 权限的运维环境运行。审计身份至少需要目标 bucket 的 `s3:ListBucket` 和 `s3:GetObject`；它与 Archive Pod 使用的写入 role 可以不同。

```bash
bash scripts/audit-logvault-archive.sh \
  --region ap-east-1 \
  --archive-region ap-east-1-pack \
  --bucket sl-pci-logs-hk \
  --from-date 20261105 \
  --to-date 20261109
```

判定成功时，每个日期应满足：

- `STATE=COMMITTED`
- `COMMITTED=YES`
- `MANIFEST=YES`
- `COMMIT=YES`
- `DATA_OBJECTS` 大于 0

小文件打包开启后，S3 对象数会显著少于源文件数；不要通过单个 `bloom.bin0` 的对象大小判断整天归档是否完整。审计脚本汇总整个 attempt 的 payload 对象数和总字节数。当前脚本按 replicated 的 `<region>/<date>` 状态键审计；cluster topology 需要按 cluster/storage 身份另外核对状态。

## 6. 常见 IAM/S3 故障

| 错误现象 | 优先检查 |
| --- | --- |
| `AssumeRoleWithWebIdentity ... AccessDenied` | IAM OIDC provider 是否对应当前集群；trust policy 的 `aud`、namespace 和 ServiceAccount `sub` 是否精确；Pod 是否使用带注解的 ServiceAccount。改注解后确认 Pod 已重建。 |
| S3 `AccessDenied` | bucket/object ARN 是否覆盖 Archive 与 State bucket；bucket policy、SCP、permission boundary 是否有显式 deny；若启用 SSE-KMS，确认 role 和 KMS key policy 都授权。 |
| `Bucket is missing ObjectLockConfiguration` | `LOGVAULT_S3_OBJECT_LOCK_ENABLED` / `archive.s3.objectLockEnabled` 应为 `false`，除非目标 bucket 已开启 Object Lock。 |
| 日志有提交状态但审计查不到对象 | 确认审计用了物理 `--region ap-east-1` 和归档身份 `--archive-region ap-east-1-pack`；两者不要混用。 |
| `UPLOADING` 长时间不变 | 查看 Archive 当前日志、S3 multipart 权限和 attempt 对象进度；超过重试仍无提交的日期不能视为归档成功。 |

## 7. 恢复到独立 VictoriaLogs 实例

恢复使用与 pack 格式兼容的 LogVault 镜像。下例用 `<IMAGE_TAG>` 作为镜像 tag；实际部署时替换为要恢复该归档格式的 commit tag。日期范围必须每一天都已在 S3 审计中确认 `COMMITTED`。恢复期间 VictoriaLogs 尚未启动，因此可以直接安装到新 PVC 的 `partitions` 目录。

保存为 `victorialogs-restore-test.yaml`：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: victorialogs-restore-test-headless
  namespace: kubesphere-logging-system
spec:
  clusterIP: None
  selector:
    app: victorialogs-restore-test
  ports:
    - name: http
      port: 9428
      targetPort: 9428
---
apiVersion: v1
kind: Service
metadata:
  name: victorialogs-restore-test
  namespace: kubesphere-logging-system
spec:
  selector:
    app: victorialogs-restore-test
  ports:
    - name: http
      port: 9428
      targetPort: 9428
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: victorialogs-restore-test
  namespace: kubesphere-logging-system
spec:
  serviceName: victorialogs-restore-test-headless
  replicas: 1
  selector:
    matchLabels:
      app: victorialogs-restore-test
  template:
    metadata:
      labels:
        app: victorialogs-restore-test
    spec:
      serviceAccountName: victorialogs-archiver
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        fsGroup: 2000
      initContainers:
        - name: restore-archive
          image: "<REGISTRY_HOST>/<IMAGE_NAMESPACE>/logvault:<IMAGE_TAG>"
          imagePullPolicy: IfNotPresent
          command: ["/usr/local/bin/logvault"]
          args:
            - restore
            - --region=ap-east-1-pack
            - --from-date=20261105
            - --to-date=20261109
            - --storage-data-path=/storage
          env:
            - name: LOGVAULT_S3_REGION
              value: ap-east-1
            - name: LOGVAULT_ARCHIVE_BUCKET
              value: sl-pci-logs-hk
            - name: LOGVAULT_STATE_BUCKET
              value: sl-pci-logs-hk
          volumeMounts:
            - name: storage
              mountPath: /storage
      containers:
        - name: victorialogs
          image: "${AWS_ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/<IMAGE_NAMESPACE>/victoria-logs:<IMAGE_TAG>"
          imagePullPolicy: IfNotPresent
          args:
            - -storageDataPath=/storage
            - -retentionPeriod=1000d
            - -httpListenAddr=:9428
            - -loggerFormat=json
          ports:
            - name: http
              containerPort: 9428
              protocol: TCP
          volumeMounts:
            - name: storage
              mountPath: /storage
  volumeClaimTemplates:
    - metadata:
        name: storage
      spec:
        accessModes:
          - ReadWriteOnce
        storageClassName: gp3
        resources:
          requests:
            storage: 20Gi
```

改 `--region`、日期范围和 bucket 为已确认的归档值；若 registry 需要凭据，为 Pod 加上正确的 `imagePullSecrets`。`runAsUser` 应与目标 VictoriaLogs UID 保持一致，这样 LogVault 创建的文件和目录可由 VictoriaLogs 读取。该示例会申请一个全新的 gp3 PVC。

该示例的 VictoriaLogs ECR 地址含 `${AWS_ACCOUNT_ID}`。保存为模板文件后，使用同一个 AWS CLI 获取的账号 ID 渲染再 apply：

```bash
envsubst '${AWS_ACCOUNT_ID}' \
  < victorialogs-restore-test.yaml.template > victorialogs-restore-test.yaml
```

部署并查看结果：

```bash
kubectl apply -f victorialogs-restore-test.yaml
kubectl rollout status -n kubesphere-logging-system --context pci-eks-hk-36 \
  statefulset/victorialogs-restore-test --timeout=30m
kubectl logs -n kubesphere-logging-system --context pci-eks-hk-36 \
  victorialogs-restore-test-0 -c restore-archive
kubectl logs -n kubesphere-logging-system --context pci-eks-hk-36 \
  victorialogs-restore-test-0 -c victorialogs
```

端口转发并查询：

```bash
kubectl port-forward -n kubesphere-logging-system --context pci-eks-hk-36 \
  svc/victorialogs-restore-test 9428:9428
```

```bash
curl -fsS -X POST \
  --data-urlencode 'query=_time:2026-11-05Z' \
  http://127.0.0.1:9428/select/logsql/query
```

### 恢复的重要限制

- 日期范围恢复先验证所有日期，再一次性发布完整 `partitions` 目录；它要求目标目录不存在或为空，不会覆盖已有分区。
- 当前 StatefulSet 示例适用于新建的恢复测试 PVC。若成功恢复后删除 Pod，StatefulSet 可能在同一 PVC 上重新运行 initContainer，而 CLI 会因 `partitions` 非空拒绝覆盖；不要把这个一次性演练 manifest 当作具备自动重启恢复能力的生产工作负载。
- StatefulSet 删除后 PVC 通常仍保留。确认不再需要恢复数据后，再按组织流程清理测试 PVC。
- 恢复验证的边界是已提交归档的字节完整性和 VictoriaLogs 查询结果；还需在目标版本、真实权限和批准的 RTO 场景完成生产恢复演练。

单分区下载到隔离目录、MinIO 演练和本地开发流程见[本地开发与集成验证](local-development.md)。Helm 参数详见 [Helm chart README](../deploy/helm/logvault/README.md)。
