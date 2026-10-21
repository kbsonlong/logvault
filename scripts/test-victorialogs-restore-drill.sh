#!/usr/bin/env bash
set -euo pipefail

repo_root="$(rtk proxy git rev-parse --show-toplevel)"
cd "$repo_root"

if ! rtk proxy command -v docker >/dev/null 2>&1; then
	printf '%s\n' 'SKIP: Docker is not installed.'
	exit 0
fi
if ! rtk docker info >/dev/null 2>&1; then
	printf '%s\n' 'SKIP: Docker daemon is unavailable.'
	exit 0
fi
if [[ -z "${LOGVAULT_MINIO_ENDPOINT:-}" ]]; then
	printf '%s\n' 'SKIP: set LOGVAULT_MINIO_ENDPOINT to the initialized MinIO endpoint.'
	exit 0
fi
if ! rtk proxy curl -fsS --max-time 3 "${LOGVAULT_MINIO_ENDPOINT%/}/minio/health/ready" >/dev/null 2>&1; then
	printf '%s\n' 'SKIP: MinIO endpoint is not healthy or reachable.'
	exit 0
fi

export LOGVAULT_MINIO_ACCESS_KEY="${LOGVAULT_MINIO_ACCESS_KEY:-logvault-local}"
export LOGVAULT_MINIO_SECRET_KEY="${LOGVAULT_MINIO_SECRET_KEY:-logvault-local-secret}"
export LOGVAULT_MINIO_BUCKET="${LOGVAULT_MINIO_BUCKET:-logvault-archive-local}"
export LOGVAULT_MINIO_STATE_BUCKET="${LOGVAULT_MINIO_STATE_BUCKET:-logvault-state-local}"
export LOGVAULT_MINIO_REGION="${LOGVAULT_MINIO_REGION:-us-east-1}"

image='victoriametrics/victoria-logs:v1.53.0'
partition_date='20251201'
partition_day='2025-12-01'
auth_key="restore-drill-${$}-${RANDOM}"
# Keep the bind mount under the repository's absolute path; Docker Desktop may
# not share the host's /tmp directory with its Linux VM.
workdir="$(rtk proxy mktemp -d "$repo_root/.logvault-vlogs-restore.XXXXXX")"
source_container="logvault-vlogs-restore-source-$$"
restore_container="logvault-vlogs-restore-target-$$"
source_started=0
restore_started=0

cleanup() {
	if (( restore_started )); then
		rtk docker rm -f "$restore_container" >/dev/null 2>&1 || true
	fi
	if (( source_started )); then
		rtk docker rm -f "$source_container" >/dev/null 2>&1 || true
	fi
	rtk proxy rm -rf "$workdir"
}
trap cleanup EXIT INT TERM

rtk docker pull "$image"

start_victorialogs() {
	local name="$1"
	local storage_path="$2"
	rtk proxy mkdir -p "$storage_path"
	rtk docker run -d --name "$name" -p 127.0.0.1::9428 -v "$workdir:$workdir" "$image" \
		"-storageDataPath=$storage_path" -retentionPeriod=1000d "-partitionManageAuthKey=$auth_key" >/dev/null
	local port
	port="$(rtk docker port "$name" 9428/tcp | rtk proxy awk -F: 'NR == 1 { print $NF }')"
	if [[ -z "$port" ]]; then
		printf 'Could not determine the mapped port for %s\n' "$name" >&2
		return 1
	fi
	local url="http://127.0.0.1:$port"
	for _ in {1..60}; do
		if rtk proxy curl -fsS --max-time 2 "$url/metrics" >/dev/null 2>&1; then
			printf '%s\n' "$url"
			return 0
		fi
		rtk proxy sleep 1
	done
	rtk docker logs "$name" >&2
	printf 'VictoriaLogs did not become ready: %s\n' "$name" >&2
	return 1
}

source_started=1
source_url="$(start_victorialogs "$source_container" "$workdir/source/storage")"
marker="logvaultrestore${$}${RANDOM}$(rtk proxy date -u +%Y%m%d%H%M%S)"
rtk proxy curl -fsS --max-time 10 -X POST \
	-H 'Content-Type: application/stream+json' \
	--data-binary "{\"_time\":\"${partition_day}T12:34:56Z\",\"_msg\":\"restore drill ${marker}\",\"drill_marker\":\"${marker}\"}" \
	"$source_url/insert/jsonline" >/dev/null
source_query=''
for _ in {1..30}; do
	if source_query="$(rtk proxy curl -fsS --max-time 5 -X POST \
		--data-urlencode "query=drill_marker:${marker}" \
		"$source_url/select/logsql/query" 2>/dev/null)" && [[ "$source_query" == *"$marker"* ]]; then
		break
	fi
	rtk proxy sleep 1
done
if [[ "$source_query" != *"$marker"* ]]; then
	printf 'Source VictoriaLogs did not expose inserted marker %s before snapshot. Response: %s\n' "$marker" "$source_query" >&2
	exit 1
fi

restore_destination="$workdir/verified-download"
LOGVAULT_VLOGS_ENDPOINT="$source_url" \
LOGVAULT_VLOGS_STORAGE_ROOT="$workdir/source/storage" \
LOGVAULT_VLOGS_AUTH_KEY="$auth_key" \
LOGVAULT_RESTORE_DESTINATION="$restore_destination" \
rtk proxy go test -tags=integration ./internal/command/restore -run '^TestVictoriaLogsMinIORestoreDrill$' -count=1 -v

restore_storage="$workdir/restored-victorialogs/storage"
partition_path="$restore_storage/partitions/$partition_date"
rtk proxy mkdir -p "$partition_path"
rtk proxy cp -a "$restore_destination/snapshot-0000/." "$partition_path/"

restore_started=1
restore_url="$(start_victorialogs "$restore_container" "$restore_storage")"
result=''
for _ in {1..30}; do
	if result="$(rtk proxy curl -fsS --max-time 5 -X POST \
		--data-urlencode "query=_time:${partition_day}Z AND drill_marker:${marker}" \
		"$restore_url/select/logsql/query" 2>/dev/null)" && [[ "$result" == *"$marker"* ]]; then
		break
	fi
	rtk proxy sleep 1
done
if [[ "$result" != *"$marker"* ]]; then
	printf 'Restored query did not return marker %s. Response: %s\n' "$marker" "$result" >&2
	exit 1
fi
printf 'PASS: restored %s and queried marker %s using %s\n' "$partition_date" "$marker" "$image"
