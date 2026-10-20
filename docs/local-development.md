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

## Stop or reset

Stop containers while preserving the local MinIO data:

```sh
rtk docker compose down
```

To intentionally erase all local MinIO data, including retained test objects, remove the Compose volume:

```sh
rtk docker compose down --volumes
```
