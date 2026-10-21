//go:build integration

package restorecmd

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"logvault/internal/archive"
	"logvault/internal/s3store"
	"logvault/internal/snapshotapi"
	"logvault/internal/vlogs"
)

func TestVictoriaLogsMinIORestoreDrill(t *testing.T) {
	endpoint := strings.TrimSpace(os.Getenv("LOGVAULT_MINIO_ENDPOINT"))
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run the VictoriaLogs and MinIO restore drill")
	}
	vlogsEndpoint := strings.TrimSpace(os.Getenv("LOGVAULT_VLOGS_ENDPOINT"))
	if vlogsEndpoint == "" {
		t.Skip("set LOGVAULT_VLOGS_ENDPOINT to a local VictoriaLogs instance")
	}
	snapshotRoot := strings.TrimSpace(os.Getenv("LOGVAULT_VLOGS_STORAGE_ROOT"))
	if snapshotRoot == "" {
		t.Fatal("LOGVAULT_VLOGS_STORAGE_ROOT is required so the test can read VictoriaLogs snapshot files")
	}
	accessKey := firstEnv(os.LookupEnv, "LOGVAULT_MINIO_ACCESS_KEY")
	secretKey := firstEnv(os.LookupEnv, "LOGVAULT_MINIO_SECRET_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("LOGVAULT_MINIO_ACCESS_KEY and LOGVAULT_MINIO_SECRET_KEY are required")
	}
	archiveBucket := firstEnv(os.LookupEnv, "LOGVAULT_MINIO_BUCKET")
	if archiveBucket == "" {
		archiveBucket = "logvault-archive-local"
	}
	stateBucket := firstEnv(os.LookupEnv, "LOGVAULT_MINIO_STATE_BUCKET")
	if stateBucket == "" {
		stateBucket = "logvault-state-local"
	}
	region := firstEnv(os.LookupEnv, "LOGVAULT_MINIO_REGION")
	if region == "" {
		region = "us-east-1"
	}
	if archiveBucket == stateBucket {
		t.Fatal("LOGVAULT_MINIO_BUCKET and LOGVAULT_MINIO_STATE_BUCKET must be different")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	newStore := func(bucket string) *s3store.Store {
		store, err := s3store.New(ctx, s3store.Config{
			Bucket: bucket, Region: region, Endpoint: endpoint,
			AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
		})
		if err != nil {
			t.Fatalf("create MinIO store for %q: %v", bucket, err)
		}
		return store
	}

	partitionDate := "20251201"
	identity := fmt.Sprintf("restore-drill-%d", time.Now().UTC().UnixNano())
	source, err := vlogs.NewClient(vlogsEndpoint, &http.Client{Timeout: 30 * time.Second}, os.Getenv("LOGVAULT_VLOGS_AUTH_KEY"), snapshotRoot)
	if err != nil {
		t.Fatalf("create VictoriaLogs snapshot client: %v", err)
	}
	handler, err := snapshotapi.NewHandler(source, snapshotRoot, "restore-drill-sidecar-token")
	if err != nil {
		t.Fatalf("create snapshot sidecar handler: %v", err)
	}
	sidecar := httptest.NewServer(handler)
	defer sidecar.Close()
	client, err := snapshotapi.NewClient(sidecar.URL, "restore-drill-sidecar-token", sidecar.Client())
	if err != nil {
		t.Fatalf("create remote snapshot client: %v", err)
	}
	service := archive.Service{
		Config: archive.Config{
			Region: identity, SourceInstance: "victoria-logs-restore-drill",
			RetentionDays: 366,
		},
		Source: client, Objects: archive.S3Objects{Store: newStore(archiveBucket)},
		States: archive.S3StateStore{Store: newStore(stateBucket)},
		Leases: victoriaLogsDrillLeaseManager{}, Completeness: victoriaLogsDrillCompleteness{},
	}
	committed, err := service.Archive(ctx, partitionDate)
	if err != nil {
		t.Fatalf("archive real VictoriaLogs partition %s: %v", partitionDate, err)
	}
	if committed.CommittedGeneration != 1 || committed.Committed == nil {
		t.Fatalf("archive result is not committed generation 1: generation=%d", committed.CommittedGeneration)
	}

	lookup := func(name string) (string, bool) {
		if value := os.Getenv(name); value != "" {
			return value, true
		}
		return "", false
	}
	if _, err := os.Stat(snapshotRoot); err != nil {
		t.Fatalf("snapshot root is not accessible to the Go test: %v", err)
	}
	destination := strings.TrimSpace(os.Getenv("LOGVAULT_RESTORE_DESTINATION"))
	if destination == "" {
		destination = filepath.Join(t.TempDir(), "restored")
	}
	var output bytes.Buffer
	if err := run(ctx, []string{"--partition", committed.PartitionID, "--destination", destination}, lookup, &output); err != nil {
		t.Fatalf("run logvault-restore: %v (output: %s)", err, output.String())
	}
	if !strings.Contains(output.String(), "generation=1") || !strings.Contains(output.String(), "files=") {
		t.Fatalf("restore output does not identify the committed generation: %q", output.String())
	}
	entries, err := os.ReadDir(filepath.Join(destination, "snapshot-0000"))
	if err != nil || len(entries) == 0 {
		t.Fatalf("restored snapshot-0000 is missing or empty: entries=%d err=%v", len(entries), err)
	}
	t.Logf("verified partition=%s destination=%s", committed.PartitionID, destination)
}

type victoriaLogsDrillLeaseManager struct{}

func (victoriaLogsDrillLeaseManager) Acquire(context.Context, string) (archive.ArchiveLease, error) {
	return victoriaLogsDrillLease{}, nil
}

type victoriaLogsDrillLease struct{}

func (victoriaLogsDrillLease) Context() context.Context      { return context.Background() }
func (victoriaLogsDrillLease) Renew(context.Context) error   { return nil }
func (victoriaLogsDrillLease) Release(context.Context) error { return nil }
func (victoriaLogsDrillLease) Identity() string              { return "local-victorialogs-restore-drill" }
func (victoriaLogsDrillLease) FenceToken() int64             { return 1 }

type victoriaLogsDrillCompleteness struct{}

func (victoriaLogsDrillCompleteness) Verify(context.Context, string, string) (archive.CompletenessProof, error) {
	return archive.CompletenessProof{LedgerRef: "local-drill://victorialogs-partition", Verified: true}, nil
}
