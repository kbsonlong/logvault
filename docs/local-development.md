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

To start and initialize the Compose MinIO service and run all tagged S3/archive/ledger integration tests in one step:

```sh
rtk proxy bash scripts/test-minio-integration.sh
```

The harness reuses the Compose MinIO service when it is already running, keeps its container and persistent volume by default, and refuses to initialize a healthy MinIO endpoint that is not owned by this Compose project. Pass `--down-after` to stop the Compose services after the tests; the volume remains intact.

You can also run the tagged S3, archive state-store, and ledger CAS integration tests directly after the manual setup above:

```sh
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
LOGVAULT_MINIO_LEDGER_BUCKET=logvault-state-local \
LOGVAULT_MINIO_REGION=us-east-1 \
rtk proxy go test -tags=integration ./internal/s3store/... ./internal/archive/... ./internal/ledger/... ./internal/ledgerhttp/... -count=1
```

The tests create uniquely prefixed objects and verify exact version reads, SHA-256, COMPLIANCE retention, conditional create, multipart part recovery, archive state ETag CAS, concurrent ledger receipt writes through S3 ETag CAS, and the authenticated writer-to-ledger HTTP round trip with proof verification. Ledger tests use timestamped key prefixes in the mutable state bucket. Because archive objects use Compliance retention, test objects cannot be deleted early through the application identity; use unique keys and let the local volume expire or remove the local stack when the test data is no longer needed. Archive and ledger state must use a mutable bucket with conditional `PutObject` writes; never point them at the Object Lock archive bucket.

## Run the scheduled worker mode

`logvault archive --schedule` runs inside the VictoriaLogs worker process so it can read the snapshot files from the same mounted PVC. It performs a catch-up sweep at startup, then scans daily at the configured UTC wall-clock time. It only archives partitions whose end time is at least 48 hours old. Set the first date to scan and tune retries with:

```sh
LOGVAULT_ARCHIVE_START_DATE=20261001 \
LOGVAULT_ARCHIVE_SCHEDULE_UTC=02:00 \
LOGVAULT_ARCHIVE_RETRY_ATTEMPTS=3 \
LOGVAULT_ARCHIVE_RETRY_BASE=1s \
LOGVAULT_ARCHIVE_RETRY_MAX=1m \
LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND=10485760 \
rtk go run ./cmd/logvault archive --schedule
```

Scheduler metrics are disabled unless `LOGVAULT_ARCHIVE_METRICS_ADDR` is set, and the setting is accepted only with `--schedule`. For example, set it to `127.0.0.1:9464` for local access or to a Pod-reachable address for an in-cluster Prometheus scrape, then request `GET /metrics`. The endpoint reports attempt counts by success/failure/intentional skip, last success/failure timestamps, and the active UTC partition date; skips do not refresh the last-success timestamp. It omits raw errors and configuration values. The endpoint has no authentication, so bind it only to an address reachable by trusted monitoring clients. A bind or serve failure stops the scheduled worker, and shutdown closes the listener gracefully.

In local-source mode, the worker also needs the VictoriaLogs snapshot directory and management endpoint. In either mode it needs the Kubernetes Lease, ledger proof API, separate archive/state buckets, and their credentials described by `logvault archive`. `LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND` optionally limits S3 upload bytes, while `LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND` limits snapshot file reads, hashing, and verification reads for each partition archive; set the latter to `0` to disable it. Limits are per process/task, not a cross-replica quota. SIGTERM and SIGINT cancel current work and stop the scheduler. Each daily sweep rescans from `LOGVAULT_ARCHIVE_START_DATE`; already committed dates are skipped by the archive state, while exhausted retries are written to stderr and retried on the next sweep. To also send a sanitized webhook event when retries are exhausted, configure `LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL` and optionally `LOGVAULT_ARCHIVE_ALERT_BEARER_TOKEN`. HTTPS is required except for loopback HTTP, redirects are not followed, and the payload contains only the event name, partition date, and attempt count.

### Separate Controller and snapshot Sidecar

To keep PVC access and VictoriaLogs management credentials out of the archive Controller, run `logvault sidecar` in each VictoriaLogs Pod and connect the Controller through its authenticated snapshot API. For local development, start the Sidecar with `LOGVAULT_SNAPSHOT_ROOT`, `LOGVAULT_VICTORIALOGS_URL`, and `LOGVAULT_SIDECAR_BEARER_TOKEN`; set `LOGVAULT_SIDECAR_LISTEN_ADDR=127.0.0.1:9465` to use loopback HTTP. If VictoriaLogs partition management is protected, provide `LOGVAULT_VICTORIALOGS_AUTH_KEY` to the Sidecar. The Sidecar creates snapshots, lists their files, serves byte ranges, and deletes snapshots after archive completion. It does not access S3, the ledger, or Kubernetes Lease state.

Run the archive Controller with the normal archive/state S3, ledger, and Kubernetes Lease configuration, plus:

```sh
LOGVAULT_SIDECAR_API_URL=http://127.0.0.1:9465 \
LOGVAULT_SIDECAR_BEARER_TOKEN='<sidecar-secret>' \
LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND=10485760 \
rtk go run ./cmd/logvault archive --schedule
```

In this mode, omit `LOGVAULT_SNAPSHOT_ROOT` and `LOGVAULT_VICTORIALOGS_AUTH_KEY` from the Controller. The remote file client fetches bounded HTTP byte ranges and the archive read limiter still applies. Plain HTTP is accepted only for loopback; a Sidecar reachable over the Pod network must use HTTPS with a certificate trusted by the Controller's HTTP client. Keep the bearer token in a Secret and limit API ingress to the Controller. For remote A/B sidecars, configure `LOGVAULT_SECONDARY_SOURCE_INSTANCE`, `LOGVAULT_SECONDARY_SIDECAR_API_URL`, and `LOGVAULT_SECONDARY_SIDECAR_BEARER_TOKEN`; keep `LOGVAULT_VICTORIALOGS_URL` set for the primary health probe. Do not configure secondary local snapshot-root settings in that mode.

## Build the runtime image

The root `Dockerfile` builds one static `/usr/local/bin/logvault` binary for the requested target platform and copies it into a non-root distroless runtime. The image entrypoint is the Cobra CLI. Start each role by passing its subcommand, for example `logvault archive --schedule`, `logvault sidecar`, or `logvault ledger`; supply cloud identity and all runtime configuration through the deployment environment, not the image.

```sh
rtk docker build --platform linux/arm64 -t logvault:dev .
rtk docker image inspect logvault:dev --format '{{.Config.User}} {{json .Config.Entrypoint}}'
```

This creates a buildable application image, not a production deployment. In Sidecar mode, give only the Sidecar the snapshot-root mount and VictoriaLogs management key; give only the Controller the Lease, S3, and ledger credentials. Configure the snapshot-root mount permissions for UID 65532, use the deployment platform's workload identity, and do not bake credentials into image layers.

For an explicit A-preferred, B-secondary fallback, also configure `LOGVAULT_SECONDARY_SOURCE_INSTANCE`, `LOGVAULT_SECONDARY_SNAPSHOT_ROOT`, and `LOGVAULT_SECONDARY_VICTORIALOGS_URL` (plus the optional `LOGVAULT_SECONDARY_VICTORIALOGS_AUTH_KEY`). The command probes A's bounded `/metrics` endpoint before each partition and again after a failed A archive; B is attempted only when A is unhealthy. B's own ledger proof is still required before snapshot/commit. This process-level mode requires both snapshot roots to be mounted and accessible to the worker. It does not coordinate snapshots across independent A/B PVCs or replace a production Controller deployment.

For workers that each mount only their own PVC, run the same scheduled command in both VictoriaLogs pods with the same Region, partition identity, Lease name/namespace, archive bucket, mutable state bucket, and ledger view. Give the workers distinct `LOGVAULT_LEASE_HOLDER` values. Configure A with its local `LOGVAULT_SOURCE_INSTANCE` and `LOGVAULT_SNAPSHOT_ROOT`; configure B with its own local source/root and set:

```sh
LOGVAULT_ARCHIVE_STANDBY_PREFERRED_URL=http://victoria-logs-a:9428 \
LOGVAULT_ARCHIVE_START_DATE=20261001 \
LOGVAULT_ARCHIVE_SCHEDULE_UTC=02:00 \
rtk go run ./cmd/logvault archive --schedule
```

B probes A's bounded `/metrics` endpoint before each partition and checks again after acquiring that partition's Lease. If A is healthy, B skips without retrying or alerting; if A is unhealthy, B archives from its own snapshot root and must pass ledger proof under B's source identity. The post-Lease probe prevents B from switching state after waiting while A recovers, but health is still a point-in-time check. A reachable `/metrics` endpoint does not prove that A can archive or commit, so this mode prefers an endpoint that is up rather than detecting every archive failure. Keep the two-worker mode separate from the dual-root configuration above; setting both is rejected. This command-level mode removes the need to mount both PVCs in one process, but does not provide a production Controller, deployment manifests, or atomic ownership across health checks.

## Run the ledger proof service

`logvault ledger` stores mutable per-partition receipt state in the S3 bucket named by `LOGVAULT_LEDGER_BUCKET`; keep this bucket separate from the Object Lock archive bucket. It requires `AWS_REGION`, a proof-reader token in `LOGVAULT_LEDGER_BEARER_TOKEN`, a different writer token in `LOGVAULT_LEDGER_WRITER_TOKEN`, and a configured writer identity in `LOGVAULT_LEDGER_WRITER_ID`. The archive worker uses the reader token. Only the writer token can submit batch receipts or seal a target's final sequence range. Its HTTP API consists of `GET /v1/partitions/{date}/sources/{source}/proof`, `POST /v1/receipts`, and `POST /v1/partitions/{date}/targets/{target}/seal`.

```sh
AWS_REGION=us-east-1 \
LOGVAULT_LEDGER_BUCKET=logvault-state-local \
LOGVAULT_LEDGER_BEARER_TOKEN='replace-with-reader-token-at-least-32-chars' \
LOGVAULT_LEDGER_WRITER_TOKEN='replace-with-different-writer-token-32-chars' \
LOGVAULT_LEDGER_WRITER_ID=trusted-collector-a \
LOGVAULT_S3_ENDPOINT=http://localhost:9000 \
LOGVAULT_S3_FORCE_PATH_STYLE=true \
AWS_ACCESS_KEY_ID=logvault-local \
AWS_SECRET_ACCESS_KEY='replace-with-local-secret' \
rtk go run ./cmd/logvault ledger
```

The writer submits `POST /v1/receipts`, then seals each delivery target with `POST /v1/partitions/{YYYYMMDD}/targets/{target}/seal`; the archive worker reads `GET /v1/partitions/{YYYYMMDD}/sources/{source_instance}/proof`. A proof fails closed until a target has a seal and the successful receipt ranges continuously cover it. These APIs record authenticated writer claims; they do not independently validate event content, Vector ACKs, or source replay. The service must run behind trusted TLS ingress outside local development.

Code running inside this Go module can use `internal/ledgerhttp.Writer` to submit receipts and seals. Configure it with the ledger HTTPS endpoint and the writer token, call `RecordReceipt` only after the batch's actual delivery results are known, and call `Seal` only after the source has closed that target's sequence range. The client enforces HTTPS except on loopback, disables redirects, applies a request timeout, and sanitizes transport errors. It is only an HTTP client: it does not integrate with Vector or make self-reported delivery claims trustworthy. Keep the writer token inside the trusted collector; a source-specific adapter must still bind receipt creation to the selected source's ACK and replay behavior.

## Download and verify a committed archive

`logvault restore` reads the authoritative generation from the mutable state bucket, verifies the exact commit marker and manifest versions, then downloads each data object by its recorded version into a new directory. The destination must not already exist. This command prepares a verified snapshot directory; it does not load files into a running VictoriaLogs data directory.

```sh
LOGVAULT_S3_REGION=us-east-1 \
LOGVAULT_MINIO_ENDPOINT=http://localhost:9000 \
LOGVAULT_MINIO_ACCESS_KEY=logvault-local \
LOGVAULT_MINIO_SECRET_KEY=logvault-local-secret \
LOGVAULT_MINIO_BUCKET=logvault-archive-local \
LOGVAULT_MINIO_STATE_BUCKET=logvault-state-local \
rtk go run ./cmd/logvault restore \
  --partition '<archive-region>/YYYYMMDD' \
  --destination /tmp/logvault-restore-output
```

Replace the partition placeholder with the exact `region/date` stored by the archive worker and choose a destination path that does not exist. This command only downloads and verifies the snapshot; production recovery still requires loading it with a compatible VictoriaLogs version, querying the recovered partition, and recording the approved RTO evidence.

## Run a real VictoriaLogs restore and query drill

This drill starts the official, pinned `victoriametrics/victoria-logs:v1.53.0` image, inserts a unique marker into the fixed UTC partition `20251201`, snapshots that partition through the real VictoriaLogs partition management API, archives the snapshot through MinIO, and runs `logvault restore`. It then copies the verified `snapshot-0000` contents into a fresh VictoriaLogs `partitions/20251201` directory, starts a second instance of the same image, and confirms the marker is queryable. The source and restored instances use separate temporary storage directories.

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

Docker and a healthy MinIO endpoint are required; the script reports `SKIP` if either is unavailable. It pins the VictoriaLogs image tag and shares the same absolute host path with the source container so the Go test can run an in-process authenticated Sidecar API over the created snapshot files. The archive then reads those files through the remote HTTP Range client before the script restores and queries the result. The script removes both VictoriaLogs containers and temporary directories on exit. The test uses a unique archive region/state identity for each run and invokes `/internal/partition/snapshot/create`, `/internal/partition/snapshot/list`, and `/internal/partition/snapshot/delete` with POST requests. For VictoriaLogs v1.53.0 these partition management endpoints require POST; the test supplies `partitionManageAuthKey` through the documented `authKey` query parameter.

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
