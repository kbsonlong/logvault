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
state_bucket="${LOGVAULT_MINIO_STATE_BUCKET:-logvault-state-local}"
access_key="${LOGVAULT_MINIO_ACCESS_KEY:-logvault-local}"
secret_key="${LOGVAULT_MINIO_SECRET_KEY:-logvault-local-secret}"
region="${LOGVAULT_MINIO_REGION:-us-east-1}"
endpoint="${LOGVAULT_MINIO_ENDPOINT:-http://localhost:9000}"

if [[ "$archive_bucket" == "$state_bucket" ]]; then
	printf '%s\n' 'ERROR: archive and state buckets must be different.' >&2
	exit 2
fi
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

rtk docker compose --profile init run --rm \
	-e "LOGVAULT_BUCKET=$archive_bucket" \
	-e "LOGVAULT_STATE_BUCKET=$state_bucket" \
	-e "LOGVAULT_ACCESS_KEY=$access_key" \
	-e "LOGVAULT_SECRET_KEY=$secret_key" \
	minio-init >/dev/null

export LOGVAULT_MINIO_ENDPOINT="$endpoint"
export LOGVAULT_MINIO_ACCESS_KEY="$access_key"
export LOGVAULT_MINIO_SECRET_KEY="$secret_key"
export LOGVAULT_MINIO_BUCKET="$archive_bucket"
export LOGVAULT_MINIO_STATE_BUCKET="$state_bucket"
export LOGVAULT_MINIO_LEDGER_BUCKET="$state_bucket"
export LOGVAULT_MINIO_REGION="$region"

rtk proxy go test -tags=integration ./internal/s3store/... ./internal/archive/... ./internal/ledger/... ./internal/ledgerhttp/... -count=1

if (( started_minio )); then
	printf '%s\n' 'MinIO was started by this harness and is left running with its persistent volume.'
else
	printf '%s\n' 'The existing Compose MinIO service was reused; its persistent volume was left unchanged.'
fi
