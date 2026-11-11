# LogVault local Helm deployment

This chart deploys three VictoriaLogs single-node stores, the LogVault
`archive` command beside each store, and a single-node MinIO instance for local
kind development. Each VictoriaLogs Pod has its own PVC. The headless Service
gives each Pod a stable DNS name; the Vector example has three independent
sinks, one per Pod, so it copies each event to all three stores. VictoriaLogs
does not replicate those stores: a query to one Pod only sees that Pod's data.
The three Archive containers share one leader Lease and one archive region, so
only the healthy leader archives its local copy. If leadership changes, the
new leader uses its own local VictoriaLogs API and PVC. At `02:00 UTC`, the
leader schedules catch-up through
`N-1`; data written later into that store is picked up by the next run. The
VictoriaLogs timezone and archive partition timezone must match.

`archive.topology` describes the VictoriaLogs data layout. `replicated` is the
default for independent single-node stores that receive the same logs: all
Archive containers share one Lease and one archive identity, so one healthy
copy is archived. `cluster` is for a distributed VictoriaLogs cluster: each
`vlstorage` Pod gets a Lease and archive partition scoped to the configured
cluster name and its stable storage identity. This archives every shard; the
S3 keys group those shards under the same cluster prefix.

## Prerequisites

- Docker and kind; the local cluster name is `kubevisual`.
- `kubectl`, Helm 3, Go, and the LogVault source tree.
- LogVault image available to kind; the node pulls tagged public images for
  VictoriaLogs, MinIO, and the MinIO client.
- A kind node with a default StorageClass (the local cluster's default is used
  when `storageClassName` is empty).

Use a private kubeconfig for this local cluster. In this workstation the normal
kubectl context named `kubevisual` points to a different cluster, so always pass
the explicit file below when operating on the local kind cluster:

```sh
umask 077
kind get kubeconfig --name kubevisual > /tmp/logvault-kind-kubeconfig
export KUBECONFIG=/tmp/logvault-kind-kubeconfig
```

## Build and load images

Build LogVault from the repository root and load the custom image into the kind
cluster:

```sh
docker build -t logvault:kind .
kind load docker-image logvault:kind --name kubevisual
```

## Install and seed a sample partition

The chart requires an explicit oldest partition date. It is a UTC date in
`YYYYMMDD` format. The command below chooses yesterday in UTC. First install
with the scheduler disabled so a sample event can be written before the initial
catch-up run:

```sh
START_DATE="$(date -u -v-1d +%Y%m%d)" # macOS; on Linux use date -u -d 'yesterday' +%Y%m%d
helm upgrade --install logvault deploy/helm/logvault \
  --namespace logvault --create-namespace \
  --set archive.enabled=false \
  --set-string archive.startDate="$START_DATE"
kubectl -n logvault rollout status statefulset/logvault-victoria-logs --timeout=5m
kubectl -n logvault wait --for=condition=complete job -l app.kubernetes.io/component=minio-init --timeout=5m
```

Insert one test log event into the `N-1` partition. Choose an individual Pod;
the stores do not share data. VictoriaLogs uses `_time` to choose the date
partition:

```sh
kubectl -n logvault port-forward pod/logvault-victoria-logs-0 9428:9428
```

In another terminal:

```sh
curl -fsS -X POST 'http://127.0.0.1:9428/insert/jsonline' \
  -H 'Content-Type: application/stream+json' \
  --data-binary '{"_time":"2026-10-20T12:00:00Z","_msg":"logvault kind archive smoke test","source":"kind"}'
```

Use a timestamp on the date selected by `START_DATE` rather than copying the
example timestamp when running on another day. Vector should fan out collected
events to all three stores, while only the elected Archive sidecar creates the
daily archive for the shared logical region.

Enable the archive sidecar and UTC 02:00 schedule:

```sh
helm upgrade --install logvault deploy/helm/logvault \
  --namespace logvault \
  --set archive.enabled=true \
  --set-string archive.startDate="$START_DATE" \
  --set-string archive.scheduleUTC=02:00 \
  --set-string archive.timezone=UTC \
  --set-string victoriaLogs.timezone=UTC
```

On first enable, the scheduler catches up from `START_DATE` through yesterday,
so it may archive immediately. Subsequent runs are scheduled at 02:00 UTC. The
default local MinIO credentials are only for this disposable development
deployment; replace them for any shared environment. Compliance Object Lock is
enabled on the archive bucket with the configured `archive.retentionDays`.

## Verify

```sh
kubectl -n logvault get pods,pvc,leases
kubectl -n logvault logs statefulset/logvault-victoria-logs -c logvault-archive --since=15m
kubectl -n logvault port-forward service/logvault-minio 9000:9000 9001:9001
```

The MinIO console is at `http://127.0.0.1:9001`. Check that the archive bucket
contains a `region=<region>/partition=<date>/attempt=<id>/` prefix in
`replicated` mode, or a
`region=<region>/cluster=<name>/storage=<id>/partition=<date>/attempt=<id>/`
prefix in `cluster` mode. The state bucket contains one committed state per
archive partition. The archive sidecar exposes Prometheus metrics through
`logvault-archive-metrics:9464`; this chart does not create a ServiceMonitor.

## Configuration and external S3

Important values:

| Value | Meaning |
| --- | --- |
| `archive.topology` | `replicated` for identical independent copies, or `cluster` to archive every distributed `vlstorage` member |
| `archive.clusterName` | Stable logical cluster name used to group per-storage cluster archives; defaults to the Helm release name |
| `victoriaLogs.replicas` | Number of single-node stores in the bundled example; each has its own PVC, while Archive replicas share one leader Lease in `replicated` mode |
| `archive.startDate` | Required oldest UTC partition to include in catch-up |
| `archive.scheduleUTC` | Daily schedule in UTC; defaults to `02:00` |
| `archive.timezone` / `victoriaLogs.timezone` | Must be identical; defaults to `UTC` |
| `archive.s3.archiveBucket` | Immutable archive objects; Object Lock is enabled for bundled MinIO |
| `archive.multipartThresholdBytes` | Files smaller than this use one PutObject; default `5242880` (5 MiB) |
| `archive.statePersistEveryObjects` | Batch size for completed object references in state CAS; default `100`; multipart checkpoints remain immediate |
| `archive.s3.stateBucket` | Mutable scheduler/commit state; must differ from archive bucket |
| `archive.s3.kmsKeyID` | Optional AWS SSE-KMS key ID; leave empty for MinIO |
| `archive.s3.existingSecret` | Secret containing keys named by `accessKeyKey` and `secretKeyKey` |
| `minio.enabled` | Disable bundled MinIO to use an external S3-compatible store |

For external AWS S3 or an S3-compatible service, set `minio.enabled=false`,
`archive.s3.endpoint` as needed, and `archive.s3.existingSecret`. Provision the
archive and state buckets before starting LogVault; enable versioning and Object
Lock on the archive bucket when retention enforcement is required. AWS IAM roles
or workload identity are preferred over static access keys. Set
`archive.s3.kmsKeyID` only when using SSE-KMS.

## Persistence and cleanup

VictoriaLogs and MinIO use PVCs. Deleting the Helm release does not delete those
PVCs; inspect and remove them deliberately after preserving any needed data.
The local archive bucket uses Compliance retention, so protected objects cannot
be deleted before the retention period expires.
