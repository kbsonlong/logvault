# LogVault archive with EKS OIDC (IRSA)

The archive pod uses the AWS SDK default credential chain. With `authMode: oidc`, the IRSA admission webhook injects `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`. This is the EKS OIDC/IRSA path; it does not use EKS Pod Identity and does not call `eks:CreatePodIdentityAssociation`.

## IAM role trust policy

Apply [`logvault-archive-trust-policy.json`](logvault-archive-trust-policy.json) to `sl-gz-victorialogs` after replacing `{{OIDC_PROVIDER_ID}}` with the provider ID from the cluster's issuer URL. The `sub` condition is intentionally limited to:

```text
system:serviceaccount:kubesphere-logging-system:victorialogs-archiver
```

The policy is intentionally limited to this archive ServiceAccount. If the IAM role is shared with another workload, add that workload's trust statement only after reviewing the separate access boundary.

Attach [`logvault-archive-s3-permissions.json`](logvault-archive-s3-permissions.json) to the role. The S3 permissions belong to `sl-gz-victorialogs`, not to the node role or the operator running `eksctl`.

## Helm values

```yaml
archive:
  serviceAccountName: victorialogs-archiver
  serviceAccountRoleArn: arn:aws:iam::<AWS_ACCOUNT_ID>:role/sl-gz-victorialogs
  createServiceAccount: true
  s3:
    authMode: oidc
    region: ap-east-1
    endpoint: ""
```

For an already managed ServiceAccount, set `createServiceAccount: false`, keep `serviceAccountName`, and leave `serviceAccountRoleArn` empty only when the existing ServiceAccount already has this annotation:

```yaml
eks.amazonaws.com/role-arn: arn:aws:iam::<AWS_ACCOUNT_ID>:role/sl-gz-victorialogs
```

Set `minio.enabled: false` in the EKS values file unless the cluster is intentionally using the chart's in-cluster MinIO. When using AWS S3, set `archive.s3.archiveBucket` and `archive.s3.stateBucket` to the target buckets.

## Minimum operator permissions

If an administrator creates the IAM role, trust policy, and ServiceAccount, the deployer only needs the Kubernetes permissions to apply the Helm release. If `eksctl` is used to create or update the IRSA role, it also needs IAM and CloudFormation permissions and is not a minimum-permission path.

`eksctl create iamserviceaccount` must not be used with `--attach-role-arn` to silently broaden the role trust. For this existing role, apply the trust policy explicitly and let Helm manage only the ServiceAccount annotation.

## Recovery sequence

1. Update the IAM role trust policy and attach the S3 policy.
2. Deploy the chart with `archive.s3.authMode=oidc` and the annotated ServiceAccount.
3. Restart the VictoriaLogs StatefulSet so the webhook injects the projected token into newly created pods.
4. Inspect the archive container logs. An `AccessDenied` from `AssumeRoleWithWebIdentity` means the issuer, audience, or `sub` condition does not exactly match the cluster and ServiceAccount.
