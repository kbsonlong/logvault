#!/usr/bin/env bash
set -euo pipefail

repo_root="$(rtk proxy git rev-parse --show-toplevel)"
cd "$repo_root"

down_after=0
case "${1:-}" in
	"") ;;
	--down-after) down_after=1 ;;
	*)
		printf 'Usage: %s [--down-after]\n' "$0" >&2
		exit 2
		;;
esac
if (( $# > 1 )); then
	printf 'Usage: %s [--down-after]\n' "$0" >&2
	exit 2
fi

if ! rtk proxy command -v docker >/dev/null 2>&1; then
	printf '%s\n' 'ERROR: Docker is not installed.' >&2
	exit 1
fi
if ! rtk docker compose version >/dev/null 2>&1; then
	printf '%s\n' 'ERROR: Docker Compose v2 is unavailable.' >&2
	exit 1
fi
if ! rtk docker info >/dev/null 2>&1; then
	printf '%s\n' 'ERROR: Docker daemon is unavailable.' >&2
	exit 1
fi

archive_bucket="${LOGVAULT_MINIO_BUCKET:-logvault-archive-local}"
state_bucket="${LOGVAULT_MINIO_STATE_BUCKET:-$archive_bucket}"
object_lock_enabled="${LOGVAULT_S3_OBJECT_LOCK_ENABLED:-false}"
access_key="${LOGVAULT_MINIO_ACCESS_KEY:-logvault-local}"
secret_key="${LOGVAULT_MINIO_SECRET_KEY:-logvault-local-secret}"
region="${LOGVAULT_MINIO_REGION:-us-east-1}"
endpoint="${LOGVAULT_MINIO_ENDPOINT:-http://localhost:9000}"

if [[ "$endpoint" != "http://localhost:9000" && "$endpoint" != "http://127.0.0.1:9000" ]]; then
	printf '%s\n' 'ERROR: this harness only initializes the Compose MinIO endpoint on localhost:9000.' >&2
	exit 2
fi

started_minio=0
cleanup() {
	if (( down_after )); then
		printf '%s\n' 'Stopping the Compose services while preserving the minio_data volume.'
		rtk docker compose down
	fi
}
trap cleanup EXIT

compose_container="$(rtk docker compose ps -q minio)"
if [[ -z "$compose_container" ]]; then
	if rtk proxy curl -fsS --max-time 2 "${endpoint%/}/minio/health/ready" >/dev/null 2>&1; then
		printf 'ERROR: %s is already serving MinIO outside this Compose project; refusing to initialize an unknown instance.\n' "$endpoint" >&2
		exit 1
	fi
	rtk docker compose up -d minio
	started_minio=1
fi

ready=0
for _ in {1..60}; do
	if rtk proxy curl -fsS --max-time 2 "${endpoint%/}/minio/health/ready" >/dev/null 2>&1; then
		ready=1
		break
	fi
	rtk proxy sleep 2
done
if (( ! ready )); then
	printf 'ERROR: MinIO did not become ready at %s.\n' "$endpoint" >&2
	rtk docker compose logs --tail=80 minio >&2
	exit 1
fi

if [[ "$object_lock_enabled" == "true" ]]; then
	# Simulate an archive bucket initialized by the previous release, which set a
	# bucket-wide default retention. The initializer must remove it before state
	# objects are written to the shared bucket.
	rtk docker compose --profile init run --rm \
		-e "LOGVAULT_BUCKET=$archive_bucket" \
		-e "LOGVAULT_S3_OBJECT_LOCK_ENABLED=true" \
		--entrypoint /bin/sh minio-init -c \
		'mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc retention set --default COMPLIANCE 366d "local/$LOGVAULT_BUCKET"'
fi

rtk docker compose --profile init run --rm \
	-e "LOGVAULT_BUCKET=$archive_bucket" \
	-e "LOGVAULT_STATE_BUCKET=$state_bucket" \
	-e "LOGVAULT_ACCESS_KEY=$access_key" \
	-e "LOGVAULT_SECRET_KEY=$secret_key" \
	-e "LOGVAULT_S3_OBJECT_LOCK_ENABLED=$object_lock_enabled" \
	minio-init >/dev/null

retention_info=$(rtk docker compose --profile init run --rm \
	-e "LOGVAULT_BUCKET=$archive_bucket" \
	--entrypoint /bin/sh minio-init -c \
	'mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc retention info --default "local/$LOGVAULT_BUCKET" 2>&1' || true)
if [[ "$retention_info" == *"configured for"* ]]; then
	printf '%s\n' 'ERROR: MinIO bucket still has a default Object Lock retention rule.' >&2
	exit 1
fi

export LOGVAULT_MINIO_ENDPOINT="$endpoint"
export LOGVAULT_MINIO_ACCESS_KEY="$access_key"
export LOGVAULT_MINIO_SECRET_KEY="$secret_key"
export LOGVAULT_MINIO_BUCKET="$archive_bucket"
export LOGVAULT_MINIO_STATE_BUCKET="$state_bucket"
export LOGVAULT_MINIO_REGION="$region"
export LOGVAULT_S3_OBJECT_LOCK_ENABLED="$object_lock_enabled"

rtk proxy go test -tags=integration ./internal/s3store/... ./internal/archive/... -count=1

if (( started_minio )); then
	printf '%s\n' 'MinIO was started by this harness and is left running with its persistent volume.'
else
	printf '%s\n' 'The existing Compose MinIO service was reused; its persistent volume was left unchanged.'
fi
