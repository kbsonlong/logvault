#!/usr/bin/env bash
# Read-only audit of LogVault archive objects and partition state.
# Requires: s3:ListBucket and s3:GetObject on the target bucket.
set -Eeuo pipefail
export AWS_PAGER=""
export LC_ALL=C

REGION=ap-east-1
ARCHIVE_REGION=""
BUCKET=sl-pci-logs-hk
DATES=""
FROM_DATE=""
TO_DATE=""
PROFILE=""
ENDPOINT_URL=""
KEEP_TEMP=false

usage() {
  cat <<'USAGE'
Usage:
  audit-logvault-archive.sh --dates 20261105,20261106,20261107
  audit-logvault-archive.sh --from-date 20261105 --to-date 20261110

Options:
  --bucket NAME          S3 bucket (default: sl-pci-logs-hk)
  --region REGION        AWS/S3 bucket region (default: ap-east-1)
  --archive-region NAME  Region identity used in LogVault object keys (default: --region)
  --dates LIST           Comma or space separated YYYYMMDD dates
  --from-date YYYYMMDD   First date in an inclusive range
  --to-date YYYYMMDD     Last date in an inclusive range
  --profile NAME         AWS CLI profile
  --endpoint-url URL     Optional S3-compatible endpoint
  --keep-temp            Keep raw responses under /tmp
  -h, --help             Show this help

Examples:
  ./scripts/audit-logvault-archive.sh --region ap-east-1 --bucket sl-pci-logs-hk \
    --from-date 20261105 --to-date 20261110
  ./scripts/audit-logvault-archive.sh --region ap-east-1 --archive-region ap-east-1-pack \
    --bucket sl-pci-logs-hk --from-date 20261105 --to-date 20261110
USAGE
}

die() { echo "ERROR: $*" >&2; exit 2; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bucket) [[ $# -ge 2 ]] || die "--bucket requires a value"; BUCKET=$2; shift 2 ;;
    --region) [[ $# -ge 2 ]] || die "--region requires a value"; REGION=$2; shift 2 ;;
    --archive-region) [[ $# -ge 2 ]] || die "--archive-region requires a value"; ARCHIVE_REGION=$2; shift 2 ;;
    --dates) [[ $# -ge 2 ]] || die "--dates requires a value"; DATES=$2; shift 2 ;;
    --from-date) [[ $# -ge 2 ]] || die "--from-date requires a value"; FROM_DATE=$2; shift 2 ;;
    --to-date) [[ $# -ge 2 ]] || die "--to-date requires a value"; TO_DATE=$2; shift 2 ;;
    --profile) [[ $# -ge 2 ]] || die "--profile requires a value"; PROFILE=$2; shift 2 ;;
    --endpoint-url) [[ $# -ge 2 ]] || die "--endpoint-url requires a value"; ENDPOINT_URL=$2; shift 2 ;;
    --keep-temp) KEEP_TEMP=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done

command -v aws >/dev/null 2>&1 || die "aws CLI is required"
command -v jq >/dev/null 2>&1 || die "jq is required"
[[ -n "$ARCHIVE_REGION" ]] || ARCHIVE_REGION=$REGION
aws_args=(--region "$REGION")
[[ -n "$PROFILE" ]] && aws_args+=(--profile "$PROFILE")
[[ -n "$ENDPOINT_URL" ]] && aws_args+=(--endpoint-url "$ENDPOINT_URL")

validate_date() {
  local value=$1
  [[ $value =~ ^[0-9]{8}$ ]] || return 1
  if date -u -d "$value" '+%Y%m%d' >/dev/null 2>&1; then
    [[ $(date -u -d "$value" '+%Y%m%d') == "$value" ]]
  else
    [[ $(date -ju -f '%Y%m%d' "$value" '+%Y%m%d') == "$value" ]]
  fi
}
next_date() {
  if date -u -d "$1 + 1 day" '+%Y%m%d' >/dev/null 2>&1; then
    date -u -d "$1 + 1 day" '+%Y%m%d'
  else
    date -ju -f '%Y%m%d' "$1" -v+1d '+%Y%m%d'
  fi
}

dates_file=$(mktemp -t logvault-archive-dates.XXXXXX)
tmp_dir=$(mktemp -d -t logvault-archive-audit.XXXXXX)
cleanup() {
  if [[ $KEEP_TEMP == true ]]; then
    echo "Raw responses kept at: $tmp_dir" >&2
  else
    rm -rf "$tmp_dir" "$dates_file"
  fi
}
trap cleanup EXIT

[[ -z "$DATES" || ( -z "$FROM_DATE" && -z "$TO_DATE" ) ]] || die "use --dates or --from-date/--to-date, not both"
if [[ -n "$DATES" ]]; then
  printf '%s\n' "$DATES" | tr ', ' '\n\n' | awk 'NF' >"$dates_file"
elif [[ -n "$FROM_DATE" || -n "$TO_DATE" ]]; then
  [[ -n "$FROM_DATE" && -n "$TO_DATE" ]] || die "both range dates are required"
  validate_date "$FROM_DATE" || die "invalid --from-date: $FROM_DATE"
  validate_date "$TO_DATE" || die "invalid --to-date: $TO_DATE"
  [[ "$FROM_DATE" < "$TO_DATE" || "$FROM_DATE" == "$TO_DATE" ]] || die "from-date is after to-date"
  current=$FROM_DATE
  while :; do
    echo "$current" >>"$dates_file"
    [[ "$current" == "$TO_DATE" ]] && break
    current=$(next_date "$current")
  done
else
  die "specify --dates or both --from-date and --to-date"
fi
while IFS= read -r d; do validate_date "$d" || die "invalid date: $d"; done <"$dates_file"

human_bytes() {
  awk -v n="$1" 'BEGIN { split("B KiB MiB GiB TiB PiB", u, " "); i=1; while (n>=1024 && i<6) { n/=1024; i++ }; if (i==1) printf "%.0f %s",n,u[i]; else printf "%.2f %s",n,u[i] }'
}
state_hash() {
  if command -v sha256sum >/dev/null 2>&1; then printf '%s' "$1" | sha256sum | awk '{print $1}'; else printf '%s' "$1" | shasum -a 256 | awk '{print $1}'; fi
}
summarize() {
  local prefix=$1 name=$2 listing="$tmp_dir/$2.ls" objects bytes
  if ! aws s3 ls "s3://$BUCKET/$prefix" --recursive --summarize "${aws_args[@]}" >"$listing" 2>"$listing.err"; then
    sed 's/^/  /' "$listing.err" >&2; return 1
  fi
  objects=$(awk '/Total Objects:/ {print $3}' "$listing" | tail -1)
  bytes=$(awk '/Total Size:/ {print $3}' "$listing" | tail -1)
  [[ $objects =~ ^[0-9]+$ ]] || objects=0
  [[ $bytes =~ ^[0-9]+$ ]] || bytes=0
  printf '%s\t%s\n' "$objects" "$bytes"
}
exists() { aws s3api head-object "${aws_args[@]}" --bucket "$BUCKET" --key "$1" >/dev/null 2>&1; }

printf '%s\n' "LogVault archive audit (read-only)" "bucket=$BUCKET s3_region=$REGION archive_region=$ARCHIVE_REGION" "generated_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
printf '%-10s %-36s %-10s %-12s %-14s %-12s %-14s %-9s %-7s %-10s\n' DATE ATTEMPT COMMITTED DATA_OBJECTS DATA_BYTES ALL_OBJECTS ALL_BYTES MANIFEST COMMIT STATE
printf '%-10s %-36s %-10s %-12s %-14s %-12s %-14s %-9s %-7s %-10s\n' ---------- ------------------------------------ ---------- ------------ -------------- ------------ -------------- --------- ------- ----------

while IFS= read -r partition_date; do
  root="region=$ARCHIVE_REGION/partition=$partition_date/"
  state_key="partition-state/$(state_hash "$ARCHIVE_REGION/$partition_date").json"
  state_file="$tmp_dir/state-$partition_date.json"
  status=UNAVAILABLE; committed_attempt=; generation=; object_prefix=
  if aws s3 cp "s3://$BUCKET/$state_key" - "${aws_args[@]}" >"$state_file" 2>/dev/null && jq -e . "$state_file" >/dev/null 2>&1; then
    status=$(jq -r '.status // "UNKNOWN"' "$state_file")
    committed_attempt=$(jq -r '.committed.attempt_id // empty' "$state_file")
    generation=$(jq -r '.committed_generation // 0' "$state_file")
    object_prefix=$(jq -r '.object_prefix // empty' "$state_file")
  fi
  prefixes="$tmp_dir/prefixes-$partition_date.txt"
  if ! aws s3api list-objects-v2 "${aws_args[@]}" --bucket "$BUCKET" --prefix "$root" --delimiter / --query 'CommonPrefixes[].Prefix' --output text >"$prefixes" 2>"$prefixes.err"; then
    echo "$partition_date: LIST_DENIED_OR_FAILED" >&2
    sed 's/^/  /' "$prefixes.err" >&2
    continue
  fi
  # AWS CLI text output may place several queried strings on one tab-separated
  # line. Normalize it before the line-oriented loop below.
  tr '\t' '\n' <"$prefixes" >"$prefixes.normalized"
  mv "$prefixes.normalized" "$prefixes"
  found=false
  while IFS= read -r attempt_prefix; do
    [[ -n "$attempt_prefix" && $attempt_prefix != None ]] || continue
    found=true; attempt_prefix=${attempt_prefix%/}/
    attempt=${attempt_prefix##*attempt=}; attempt=${attempt%/}; safe="$partition_date-$attempt"
    data_summary=$(summarize "${attempt_prefix}data/" "$safe-data") || continue
    all_summary=$(summarize "$attempt_prefix" "$safe-all") || continue
    IFS=$'\t' read -r data_objects data_bytes <<<"$data_summary"
    IFS=$'\t' read -r all_objects all_bytes <<<"$all_summary"
    manifest=NO; commit=NO; committed=NO
    exists "${attempt_prefix}manifest.json" && manifest=YES
    exists "${attempt_prefix}commit.json" && commit=YES
    [[ $status == COMMITTED && $committed_attempt == "$attempt" ]] && committed=YES
    printf '%-10s %-36s %-10s %-12s %-14s %-12s %-14s %-9s %-7s %-10s\n' "$partition_date" "$attempt" "$committed" "$data_objects" "$(human_bytes "$data_bytes")" "$all_objects" "$(human_bytes "$all_bytes")" "$manifest" "$commit" "$status"
  done <"$prefixes"
  if [[ $found == false ]]; then
    echo "$partition_date: no attempt prefix (state=$status committed_attempt=${committed_attempt:-none} generation=${generation:-0})"
  else
    echo "  state: status=$status generation=${generation:-0} committed_attempt=${committed_attempt:-none} object_prefix=${object_prefix:-none}"
  fi
done <"$dates_file"

cat <<'NOTE'

Interpretation:
  DATA_BYTES = snapshot payload under attempt/*/data/.
  ALL_BYTES  = complete attempt prefix, including manifest.json and commit.json.
  A completed archive should have STATE=COMMITTED, COMMITTED=YES, MANIFEST=YES, COMMIT=YES.
  Object Lock being disabled is acceptable; this audit does not require VersionId or retention metadata.
NOTE
