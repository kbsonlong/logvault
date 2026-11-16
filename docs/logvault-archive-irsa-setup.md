# LogVault 使用 EKS OIDC（IRSA）归档

Archive Pod 使用 AWS SDK 默认凭证链。设置 `authMode: oidc` 后，IRSA admission webhook 会向 Pod 注入 `AWS_ROLE_ARN` 和 `AWS_WEB_IDENTITY_TOKEN_FILE`。这是 EKS OIDC/IRSA 流程，不使用 EKS Pod Identity，也不调用 `eks:CreatePodIdentityAssociation`。

## 使用 AWS CLI 和 eksctl 按最小权限配置

此流程只使用 `eksctl` 确保集群已配置 IAM OIDC provider；AWS CLI 负责创建范围受限的 IAM policy 和 role。这样无需使用 `eksctl create iamserviceaccount` 通过 CloudFormation 创建 IAM 资源，因为该方式需要更广的资源创建权限。以下命令应由 IAM 管理员执行，不要在 Archive Pod 中执行。

先设置集群和账号相关参数：

```sh
export AWS_REGION=ap-east-1
export EKS_CLUSTER_NAME="my-cluster"
export K8S_NAMESPACE=kubesphere-logging-system
export SERVICE_ACCOUNT=victorialogs-archiver
export ARCHIVE_ROLE_NAME=logvault-archive-hk
export ARCHIVE_BUCKET="my-archive-bucket"
export STATE_BUCKET="my-state-bucket"
export AWS_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
```

如果集群尚未创建 OIDC provider，先为该集群创建；然后读取 role 信任策略需要的 issuer：

```sh
eksctl utils associate-iam-oidc-provider \
  --cluster "$EKS_CLUSTER_NAME" --region "$AWS_REGION" --approve
export OIDC_ISSUER="$(aws eks describe-cluster --name "$EKS_CLUSTER_NAME" \
  --region "$AWS_REGION" --query 'cluster.identity.oidc.issuer' --output text)"
export OIDC_PROVIDER="${OIDC_ISSUER#https://}"
```

渲染并创建运行时权限 policy。Archive bucket 获得上传、读取对象版本、恢复 multipart 上传及清理失败 attempt 所需的权限。State bucket 仅获得读取和写入可变状态记录所需的 `GetObject`、`PutObject`。两个 bucket 相同时，IAM 会合并这些范围受限的权限。此策略不包含 `s3:ListBucket`；除非启用相应功能，否则也不包含 Object Lock 或 KMS 权限。

```sh
envsubst '${ARCHIVE_BUCKET} ${STATE_BUCKET}' \
  < docs/logvault-archive-s3-permissions.json \
  > /tmp/logvault-archive-s3-policy.json

export S3_POLICY_ARN="$(aws iam create-policy \
  --policy-name "${ARCHIVE_ROLE_NAME}-s3" \
  --policy-document file:///tmp/logvault-archive-s3-policy.json \
  --query Policy.Arn --output text)"
```

接着为当前集群和 ServiceAccount 创建信任策略，创建 role，并附加 S3 policy：

```sh
cat > /tmp/logvault-archive-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "Federated": "arn:aws:iam::${AWS_ACCOUNT_ID}:oidc-provider/${OIDC_PROVIDER}"
    },
    "Action": "sts:AssumeRoleWithWebIdentity",
    "Condition": {"StringEquals": {
      "${OIDC_PROVIDER}:aud": "sts.amazonaws.com",
      "${OIDC_PROVIDER}:sub": "system:serviceaccount:${K8S_NAMESPACE}:${SERVICE_ACCOUNT}"
    }}
  }]
}
EOF

aws iam create-role --role-name "$ARCHIVE_ROLE_NAME" \
  --assume-role-policy-document file:///tmp/logvault-archive-trust.json
aws iam attach-role-policy --role-name "$ARCHIVE_ROLE_NAME" \
  --policy-arn "$S3_POLICY_ARN"
export ARCHIVE_ROLE_ARN="arn:aws:iam::${AWS_ACCOUNT_ID}:role/${ARCHIVE_ROLE_NAME}"
```

如果 policy 或 role 已存在，不要重复运行 `create-*`。根据现状使用 `aws iam create-policy-version` 或 `aws iam update-assume-role-policy`，并附加已有 policy ARN。可用 `aws iam get-role` 和 `aws iam list-attached-role-policies` 检查结果。

`eksctl utils associate-iam-oidc-provider` 所用身份需要有权限创建或查看 IAM OIDC provider。运行 AWS CLI 创建 role 的身份需要有权限创建指定的 policy 和 role，并将 policy 附加到 role。这些属于管理员的资源配置权限，不应授予 Archive role。Archive role 本身只获得上面的 S3 对象权限；Helm 部署人员只需要 Kubernetes/Helm 部署权限。IRSA 流程不需要 `iam:PassRole` 或 `eks:CreatePodIdentityAssociation`。

如果组织要求操作人员必须用 `eksctl create iamserviceaccount` 创建 IAM role，需先创建上面的 policy，再通过 `--attach-policy-arn "$S3_POLICY_ARN"` 附加。该便捷流程会通过 CloudFormation 创建 IAM 资源，需要更广的 IAM/CloudFormation 权限，不属于操作人员最小权限方案。

## IAM role 信任策略

为拥有该 role 的 AWS 账号渲染 [`logvault-archive-trust-policy.json`](logvault-archive-trust-policy.json)。`OIDC_PROVIDER` 是去掉 `https://` 的完整 issuer host 和 path，例如 `oidc.eks.ap-southeast-1.amazonaws.com/id/EXAMPLE`，不能只填写最后一段 provider ID。


```sh
export AWS_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
export EKS_CLUSTER_NAME=pci-eks-hk-36
export AWS_REGION=ap-east-1
export OIDC_ISSUER="$(aws eks describe-cluster --name "$EKS_CLUSTER_NAME" \
  --region "$AWS_REGION" --query 'cluster.identity.oidc.issuer' --output text)"
export OIDC_PROVIDER="${OIDC_ISSUER#https://}"
envsubst '${AWS_ACCOUNT_ID} ${OIDC_PROVIDER}' \
  < docs/logvault-archive-trust-policy.json \
  > /tmp/logvault-archive-trust-policy.json
```

如果本机的模板文件名是 `2.json`，将输入路径改为 `< 2.json`。确认模板的 `oidc-provider/...` ARN、`:aud` 和 `:sub` 条件键都使用 `${OIDC_PROVIDER}`。应用前先运行 `cat /tmp/logvault-archive-trust-policy.json` 检查渲染结果。

渲染只会在本地生成文件，不会修改 AWS。需要再通过 AWS CLI 创建 role，或更新已有 role 的信任策略：

```sh
# 创建新 role
aws iam create-role --role-name "$ARCHIVE_ROLE_NAME" \
  --assume-role-policy-document file:///tmp/logvault-archive-trust-policy.json

# 或者：role 已存在时，替换它的信任策略
aws iam update-assume-role-policy --role-name "$ARCHIVE_ROLE_NAME" \
  --policy-document file:///tmp/logvault-archive-trust-policy.json
```

如果 S3 permissions policy 尚未附加，再执行附加并检查 role 信任策略：

```sh
aws iam attach-role-policy --role-name "$ARCHIVE_ROLE_NAME" --policy-arn "$S3_POLICY_ARN"
aws iam get-role --role-name "$ARCHIVE_ROLE_NAME" \
  --query Role.AssumeRolePolicyDocument --output json
```

如果该 managed policy 已附加，跳过 `attach-role-policy`。以上 AWS CLI 命令会修改 IAM 资源，当前调用身份必须具有相应 IAM 权限。`docs/` 下的 JSON 都是模板，IAM 不会自动展开 `${...}`。`sub` 条件刻意限制为：

```text
system:serviceaccount:kubesphere-logging-system:victorialogs-archiver
```

该信任策略只允许这个 Archive ServiceAccount。如果 IAM role 还要给其他 workload 使用，应先单独审核访问边界，再添加相应的信任 statement。

上面的命令流程会创建 S3 policy 并将其附加到 Archive role。已有环境也可以使用 [`logvault-archive-s3-permissions.json`](logvault-archive-s3-permissions.json)，但要先把资源 ARN 调整为该 role 实际需要访问的 bucket。S3 权限授予 Archive role，不授予节点 role，也不授予运行 `eksctl` 的操作人员身份。

## Helm values 配置

```yaml
archive:
  serviceAccountName: victorialogs-archiver
  serviceAccountRoleArn: arn:aws:iam::${AWS_ACCOUNT_ID}:role/${ARCHIVE_ROLE_NAME}
  createServiceAccount: true
  s3:
    authMode: oidc
    region: ap-east-1
    endpoint: ""
```

如果 ServiceAccount 已由其他配置管理，将 `createServiceAccount` 设为 `false`，保留 `serviceAccountName`。只有在现有 ServiceAccount 已带以下注解时，才可将 `serviceAccountRoleArn` 留空：

```yaml
eks.amazonaws.com/role-arn: arn:aws:iam::${AWS_ACCOUNT_ID}:role/${ARCHIVE_ROLE_NAME}
```

除非集群明确使用 chart 内的 MinIO，否则应在 EKS values 文件中设置 `minio.enabled: false`。使用 AWS S3 时，将 `archive.s3.archiveBucket` 和 `archive.s3.stateBucket` 设为目标 bucket。

## 操作人员所需权限

如果 IAM 管理员已经创建 role、信任策略和 ServiceAccount，部署人员只需要应用 Helm release 所需的 Kubernetes 权限。如果使用 `eksctl` 创建或更新 IRSA role，还需要 IAM 和 CloudFormation 权限，因此不属于最小权限部署流程。

不要对这个已有 role 使用 `eksctl create iamserviceaccount --attach-role-arn`，以免意外扩大 role 的信任范围。应显式应用信任策略，并让 Helm 只管理 ServiceAccount 注解。

## 恢复和验证顺序

1. 更新 IAM role 信任策略，并附加 S3 policy。
2. 使用 `archive.s3.authMode=oidc` 和已添加 role 注解的 ServiceAccount 部署 chart。
3. 重启 VictoriaLogs StatefulSet，让 webhook 为新 Pod 注入 projected token。
4. 检查 Archive 容器日志。若 `AssumeRoleWithWebIdentity` 返回 `AccessDenied`，检查 issuer、audience、namespace 和 ServiceAccount `sub` 是否与当前集群及 ServiceAccount 完全匹配。
