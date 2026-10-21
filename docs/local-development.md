# Local development with MinIO

This Compose stack is for local development and integration tests only. Its credentials are public development defaults, it exposes an Object Lock bucket, and it is not suitable for production or real audit data. The upstream MinIO container repositories were unavailable in the registry at setup time, so Compose pins third-party republished builds of MinIO (`dappros/minio`) and `mc` (`netiedge/minio-mc`). Treat those images as local test dependencies and review their provenance before using them in any shared environment.

## Start MinIO and initialize the test bucket

From the repository root:

```sh
rtk docker compose up -d minio
rtk docker compose --profile init run --rm minio-init
```

The init script is safe to rerun. It creates `logvault-archive-local` with S3 versioning and Object Lock and `logvault-state-local` as a separate mutable state bucket. The archive bucket has default `COMPLIANCE` retention of 366 days; the state bucket has no Object Lock so each conditional state update does not create another permanently retained version. The script provisions the scoped `logvault-local` application user. Its policy allows archive listing, exact-version reads, uploads and retention metadata; state access is limited to list/read/write. It grants no delete or retention-bypass permissions.

The local endpoints are:

- S3 API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001`
- Console/root login: `localminioadmin` / `localminioadminSecret`
- Application access key: `logvault-local`
- Application secret key: `logvault-local-secret`
- Bucket: `logvault-archive-local`
- State bucket: `logvault-state-local`
- Region: `us-east-1`

All credentials above are deliberately local-only. Do not reuse them outside this Compose environment.

Check the service health:

```sh
curl -fsS http://localhost:9000/minio/health/ready
```

The initialization command prints the bucket versioning and default retention configuration after applying them. You can also inspect the bucket and objects in the MinIO Console. To test the restricted app identity, configure the application or an S3 client with the application credentials above; deletion requests should be denied. For a quick credential and bucket-list check using the bundled client image:

```sh
rtk docker run --rm --network logvault_default --entrypoint /bin/sh \
  netiedge/minio-mc:RELEASE.2025-01-17T23-25-50Z \
  -c 'mc alias set app http://minio:9000 logvault-local logvault-local-secret && mc ls app/logvault-archive-local'
```

## Run S3 integration tests

Run the tagged S3 and archive state-store integration tests with the local endpoint and test credentials:

```sh
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
LOGVAULT_MINIO_REGION=us-east-1 \
rtk test go test -tags=integration ./internal/s3store/... ./internal/archive/...
```

The tests create uniquely prefixed objects and verify exact version reads, SHA-256, COMPLIANCE retention, conditional create, multipart part recovery, and state-store ETag CAS. Because the archive bucket uses Compliance retention, test objects cannot be deleted early through the application identity; use unique keys and let the local volume expire or remove the local stack when the test data is no longer needed. Archive state must use the separate `logvault-state-local` bucket with conditional `PutObject` writes; never point `S3StateStore` at the Object Lock archive bucket.

## Download and verify a committed archive

`logvault-restore` reads the authoritative generation from the mutable state bucket, verifies the exact commit marker and manifest versions, then downloads each data object by its recorded version into a new directory. The destination must not already exist. This command prepares a verified snapshot directory; it does not load files into a running VictoriaLogs data directory.

```sh
LOGVAULT_S3_REGION=us-east-1 \
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
rtk go run ./cmd/logvault-restore \
  --partition '<archive-region>/YYYYMMDD' \
  --destination /tmp/logvault-restore-output
```

Replace the partition placeholder with the exact `region/date` stored by the archive worker and choose a destination path that does not exist. This command only downloads and verifies the snapshot; production recovery still requires loading it with a compatible VictoriaLogs version, querying the recovered partition, and recording the approved RTO evidence.

## Run a real VictoriaLogs restore and query drill

This drill starts the official, pinned `victoriametrics/victoria-logs:v1.53.0` image, inserts a unique marker into the fixed UTC partition `20251201`, snapshots that partition through the real VictoriaLogs partition management API, archives the snapshot through MinIO, and runs `logvault-restore`. It then copies the verified `snapshot-0000` contents into a fresh VictoriaLogs `partitions/20251201` directory, starts a second instance of the same image, and confirms the marker is queryable. The source and restored instances use separate temporary storage directories.

First start and initialize MinIO as described above. The archive bucket must have Object Lock enabled and the state bucket must be separate and mutable. Then run this from the repository root:

```sh
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
LOGVAULT_MINIO_REGION=us-east-1 \
rtk proxy bash scripts/test-victorialogs-restore-drill.sh
```

Docker and a healthy MinIO endpoint are required; the script reports `SKIP` if either is unavailable. It pins the VictoriaLogs image tag, shares the same absolute host path with the source container so the Go test can read the API-returned snapshot files, and removes both VictoriaLogs containers and the temporary directories on exit. The test uses a unique archive region/state identity for each run and invokes `/internal/partition/snapshot/create`, `/internal/partition/snapshot/list`, and `/internal/partition/snapshot/delete` with POST requests. For VictoriaLogs v1.53.0 these partition management endpoints require POST; the test supplies `partitionManageAuthKey` through the documented `authKey` query parameter.

Each successful archive writes a small set of data, Manifest, and commit objects to the Object Lock archive bucket. The local bucket uses COMPLIANCE retention, so these test objects cannot be deleted early; use unique run identities and let retention expire, or remove the local MinIO volume only when its retained test data is no longer needed. This drill proves the pinned local image's snapshot-to-S3-to-restore-to-query path; it does not replace testing against the exact VictoriaLogs version and deployment configuration used in production.

## Stop or reset

Stop containers while preserving the local MinIO data:

```sh
rtk docker compose down
```

To intentionally erase all local MinIO data, including retained test objects, remove the Compose volume:

```sh
rtk docker compose down --volumes
```
