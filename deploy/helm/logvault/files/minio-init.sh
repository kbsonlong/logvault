#!/bin/sh
set -eu

endpoint=${MINIO_ENDPOINT:-http://minio:9000}
root_user=${MINIO_ROOT_USER:-localminioadmin}
root_password=${MINIO_ROOT_PASSWORD:-localminioadminSecret}
bucket=${LOGVAULT_BUCKET:-logvault-archive-local}
state_bucket=${LOGVAULT_STATE_BUCKET:-logvault-state-local}
access_key=${LOGVAULT_ACCESS_KEY:-logvault-local}
secret_key=${LOGVAULT_SECRET_KEY:-logvault-local-secret}
retention_days=${LOGVAULT_RETENTION_DAYS:-366}

case "$bucket" in
  *[!a-z0-9.-]*|.*|*.)
    echo "Invalid S3 bucket name: $bucket" >&2
    exit 2
    ;;
esac
case "$state_bucket" in
  *[!a-z0-9.-]*|.*|*.)
    echo "Invalid S3 state bucket name: $state_bucket" >&2
    exit 2
    ;;
esac
if [ "$bucket" = "$state_bucket" ]; then
  echo "Archive and state buckets must be separate" >&2
  exit 2
fi
case "$retention_days" in
  ''|*[!0-9]*)
    echo "LOGVAULT_RETENTION_DAYS must be a positive integer" >&2
    exit 2
    ;;
esac
if [ "$retention_days" -lt 1 ]; then
  echo "LOGVAULT_RETENTION_DAYS must be a positive integer" >&2
  exit 2
fi

attempt=0
until mc alias set local "$endpoint" "$root_user" "$root_password" >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 60 ]; then
    echo "MinIO did not accept credentials at $endpoint" >&2
    exit 1
  fi
  sleep 2
done

attempt=0
until mc ready local >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 60 ]; then
    echo "MinIO did not become ready at $endpoint" >&2
    exit 1
  fi
  sleep 2
done

if ! mc ls "local/$bucket" >/dev/null 2>&1; then
  mc mb --with-lock "local/$bucket"
fi
if ! mc ls "local/$state_bucket" >/dev/null 2>&1; then
  mc mb "local/$state_bucket"
fi

# These operations are intentionally repeated so the script remains safe to rerun.
mc version enable "local/$bucket"
mc retention set --default COMPLIANCE "${retention_days}d" "local/$bucket"
mc version info "local/$bucket"
mc retention info --default "local/$bucket"

policy_file=$(mktemp)
trap 'rm -f "$policy_file"' EXIT HUP INT TERM
cat >"$policy_file" <<POLICY
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket",
        "s3:ListBucketVersions",
        "s3:GetBucketVersioning",
        "s3:GetBucketObjectLockConfiguration"
      ],
      "Resource": ["arn:aws:s3:::$bucket"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:ListBucket"
      ],
      "Resource": ["arn:aws:s3:::$state_bucket"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": ["arn:aws:s3:::$state_bucket/*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:PutObject",
        "s3:PutObjectRetention",
        "s3:GetObjectRetention",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": ["arn:aws:s3:::$bucket/*"]
    }
  ]
}
POLICY

if mc admin policy info local logvault-local >/dev/null 2>&1; then
  if mc admin user info local "$access_key" >/dev/null 2>&1; then
    mc admin policy detach local logvault-local --user "$access_key" >/dev/null 2>&1 || true
  fi
  mc admin policy remove local logvault-local
fi
mc admin policy create local logvault-local "$policy_file"

if ! mc admin user info local "$access_key" >/dev/null 2>&1; then
  mc admin user add local "$access_key" "$secret_key"
fi
mc admin policy attach local logvault-local --user "$access_key"

echo "MinIO bucket is ready: $bucket"
echo "Object Lock default retention: COMPLIANCE ${retention_days}d"
echo "Local application access key: $access_key"
echo "S3 endpoint from host: http://localhost:9000"
