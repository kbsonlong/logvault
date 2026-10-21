//go:build integration

package restorecmd

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"logvault/internal/archive"
	"logvault/internal/s3store"
)

func TestMinIORestoreCommandDownloadsCommittedGeneration(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run MinIO integration test")
	}
	accessKey := os.Getenv("LOGVAULT_MINIO_ACCESS_KEY")
	secretKey := os.Getenv("LOGVAULT_MINIO_SECRET_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("MinIO application credentials are required")
	}
	archiveBucket := os.Getenv("LOGVAULT_MINIO_BUCKET")
	if archiveBucket == "" {
		archiveBucket = "logvault-archive-local"
	}
	stateBucket := os.Getenv("LOGVAULT_MINIO_STATE_BUCKET")
	if stateBucket == "" {
		stateBucket = "logvault-state-local"
	}
	region := os.Getenv("LOGVAULT_MINIO_REGION")
	if region == "" {
		region = "us-east-1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	newStore := func(bucket string) *s3store.Store {
		store, err := s3store.New(ctx, s3store.Config{
			Bucket: bucket, Region: region, Endpoint: endpoint,
			AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	root := t.TempDir()
	data := []byte("restore command verifies the committed MinIO object version")
	objects := archive.S3Objects{Store: newStore(archiveBucket)}
	states := archive.S3StateStore{Store: newStore(stateBucket)}
	service := archive.Service{
		Config: archive.Config{Region: fmt.Sprintf("integration-restore-%d", time.Now().UnixNano()), SourceInstance: "victoria-logs-a", SnapshotRoot: root, RetentionDays: 366},
		Source: restoreSource{root: root, data: data}, Objects: objects, States: states,
		Leases: restoreLeaseManager{}, Completeness: restoreCompleteness{},
	}
	partitionDate := time.Now().UTC().Add(-48 * time.Hour).Format("20060102")
	committed, err := service.Archive(ctx, partitionDate)
	if err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"LOGVAULT_S3_REGION":        region,
		"LOGVAULT_ARCHIVE_BUCKET":   archiveBucket,
		"LOGVAULT_STATE_BUCKET":     stateBucket,
		"LOGVAULT_S3_ENDPOINT":      endpoint,
		"LOGVAULT_S3_ACCESS_KEY":    accessKey,
		"LOGVAULT_S3_SECRET_KEY":    secretKey,
		"LOGVAULT_S3_SESSION_TOKEN": "",
	}
	lookup := func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
	destination := filepath.Join(t.TempDir(), "restored")
	var output bytes.Buffer
	err = run(ctx, []string{"--partition", committed.PartitionID, "--destination", destination}, lookup, &output)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(output.Bytes(), []byte("generation=1 files=1")) {
		t.Fatalf("restore command output = %q", output.String())
	}
	actual, err := os.ReadFile(filepath.Join(destination, "snapshot-0000", "partition.dat"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(actual, data) {
		t.Fatalf("restored data = %q, want %q", actual, data)
	}
}

type restoreSource struct {
	root string
	data []byte
}

func (s restoreSource) CreateSnapshot(context.Context, string) ([]string, error) {
	path := filepath.Join(s.root, "snapshot")
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(path, "partition.dat"), s.data, 0o600); err != nil {
		return nil, err
	}
	return []string{path}, nil
}

func (restoreSource) ListSnapshots(context.Context) ([]string, error) { return nil, nil }

func (restoreSource) DeleteSnapshot(_ context.Context, path string) error { return os.RemoveAll(path) }

type restoreLeaseManager struct{}

func (restoreLeaseManager) Acquire(context.Context, string) (archive.ArchiveLease, error) {
	return restoreLease{}, nil
}

type restoreLease struct{}

func (restoreLease) Context() context.Context      { return context.Background() }
func (restoreLease) Renew(context.Context) error   { return nil }
func (restoreLease) Release(context.Context) error { return nil }
func (restoreLease) Identity() string              { return "integration" }
func (restoreLease) FenceToken() int64             { return 1 }

type restoreCompleteness struct{}

func (restoreCompleteness) Verify(context.Context, string, string) (archive.CompletenessProof, error) {
	return archive.CompletenessProof{LedgerRef: "integration-ledger://batch", Verified: true}, nil
}
