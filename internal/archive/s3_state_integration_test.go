//go:build integration

package archive

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"logvault/internal/s3store"
)

func TestMinIOStateStoreCAS(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run MinIO integration test")
	}
	accessKey := firstMinIOEnv("LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID")
	secretKey := firstMinIOEnv("LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("MinIO application credentials are required")
	}
	bucket := os.Getenv("LOGVAULT_MINIO_STATE_BUCKET")
	if bucket == "" {
		bucket = "logvault-state-local"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := s3store.New(ctx, s3store.Config{
		Bucket: bucket, Region: minIORegion(), Endpoint: endpoint,
		AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	states := S3StateStore{Store: store}
	partitionID := "integration/minio-state-" + time.Now().UTC().Format("20060102T150405.000000000")
	state := State{SchemaVersion: 1, PartitionID: partitionID, Status: StatusLocked, FencingToken: 1, UpdatedAt: time.Now().UTC()}
	staleETag, err := states.Create(ctx, state)
	if err != nil {
		t.Fatal(err)
	}
	loaded, etag, err := states.Load(ctx, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.PartitionID != partitionID || etag != staleETag {
		t.Fatalf("state load mismatch: state=%+v etag=%q created=%q", loaded, etag, staleETag)
	}
	loaded.Status = StatusUploading
	loaded.UpdatedAt = time.Now().UTC().Add(time.Second)
	loaded.Uploads = map[string]MultipartCheckpoint{
		"snapshot-0000/partition.dat": {
			Bucket: "logvault-archive-local", Key: "state-test-file",
			UploadID: "fake-resumable-upload-id", Size: 1 << 20, PartSize: 8 << 20,
			SHA256: "sha256-test", RetainUntil: time.Now().UTC().Add(366 * 24 * time.Hour),
			Parts: []MultipartPart{{Number: 1, ETag: "etag-test", ChecksumSHA256: "checksum-test", Size: 1 << 20}},
		},
	}
	if _, err := states.CompareAndSwap(ctx, loaded, etag); err != nil {
		t.Fatal(err)
	}
	reloaded, _, err := states.Load(ctx, partitionID)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint := reloaded.Uploads["snapshot-0000/partition.dat"]; checkpoint.UploadID != "fake-resumable-upload-id" || len(checkpoint.Parts) != 1 {
		t.Fatalf("multipart checkpoint was not persisted: %+v", checkpoint)
	}
	if _, err := states.CompareAndSwap(ctx, loaded, etag); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale CAS error = %v, want ErrConflict", err)
	}
}

func firstMinIOEnv(names ...string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return ""
}

func minIORegion() string {
	if region := os.Getenv("LOGVAULT_MINIO_REGION"); region != "" {
		return region
	}
	return "us-east-1"
}
