//go:build integration

package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
		bucket = "logvault-archive-local"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := s3store.New(ctx, s3store.Config{
		Bucket: bucket, Region: minIORegion(), Endpoint: endpoint,
		AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
		ObjectLockEnabled: boolPointer(false),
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

func TestMinIOArchiveEndToEnd(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run MinIO integration test")
	}
	accessKey := firstMinIOEnv("LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID")
	secretKey := firstMinIOEnv("LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("MinIO application credentials are required")
	}
	archiveBucket := os.Getenv("LOGVAULT_MINIO_BUCKET")
	if archiveBucket == "" {
		archiveBucket = "logvault-archive-local"
	}
	stateBucket := os.Getenv("LOGVAULT_MINIO_STATE_BUCKET")
	if stateBucket == "" {
		stateBucket = archiveBucket
	}
	region := minIORegion()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	config := func(bucket string) *s3store.Store {
		store, err := s3store.New(ctx, s3store.Config{
			Bucket: bucket, Region: region, Endpoint: endpoint,
			AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
			ObjectLockEnabled: boolPointer(minioObjectLockEnabled()),
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	archiveObjects := config(archiveBucket)
	stateObjects := config(stateBucket)
	root := t.TempDir()
	data := make([]byte, minS3UploadPartSize+1)
	for i := range data {
		data[i] = byte(i % 251)
	}
	source := &testSnapshotSource{root: root, content: data}
	encryptionKey := bytes.Repeat([]byte{0x5a}, 32)
	partitionDate := time.Now().UTC().Add(-48 * time.Hour).Format("20060102")
	service := &Service{
		Config: Config{
			Region:         fmt.Sprintf("integration-%d", time.Now().UnixNano()),
			SourceInstance: "victoria-logs-a", SnapshotRoot: root, RetentionDays: 366, EncryptionKey: encryptionKey,
		},
		Source: source, Objects: S3Objects{Store: archiveObjects},
		States: S3StateStore{Store: stateObjects},
		Leases: testLeaseManager{},
	}
	committed, err := service.Archive(ctx, partitionDate)
	if err != nil {
		t.Fatal(err)
	}
	if committed.Status != StatusCommitted || committed.CommittedGeneration != 1 || committed.Committed == nil || committed.CleanupStatus != CleanupSucceeded {
		t.Fatalf("unexpected end-to-end archive state: %+v", committed)
	}
	state, _, err := service.States.Load(ctx, committed.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	if state.Committed == nil || state.Committed.Commit.VersionID == "" || len(state.Uploads) != 0 {
		t.Fatalf("authoritative state did not persist final commit: %+v", state)
	}
	manifestBody, _, err := service.Objects.Get(ctx, committed.Committed.Manifest.Key, committed.Committed.Manifest.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	decodeErr := json.NewDecoder(manifestBody).Decode(&manifest)
	closeErr := manifestBody.Close()
	if decodeErr != nil || closeErr != nil {
		t.Fatalf("read manifest: decode=%v close=%v", decodeErr, closeErr)
	}
	if !manifest.Verified || manifest.Encryption != encryptionFormat || manifest.FileCount != 1 || manifest.Files[0].VersionID == "" || manifest.Files[0].Size <= int64(len(data)) {
		t.Fatalf("manifest does not describe uploaded snapshot: %+v", manifest)
	}
	for _, ref := range []ObjectRef{committed.Committed.Manifest, committed.Committed.Commit} {
		head, headErr := archiveObjects.Head(ctx, ref.Key, ref.VersionID)
		if headErr != nil {
			t.Fatal(headErr)
		}
		if head.VersionID != ref.VersionID || (minioObjectLockEnabled() && head.RetentionMode != "COMPLIANCE") {
			t.Fatalf("archive object failed version/retention verification: %+v", head)
		}
	}

	restoreDir := filepath.Join(t.TempDir(), "restored")
	restoredManifest, err := DownloadCommittedArchive(ctx, service.States, service.Objects, committed.PartitionID, restoreDir, encryptionKey)
	if err != nil {
		t.Fatal(err)
	}
	if restoredManifest.ArchiveGeneration != committed.CommittedGeneration {
		t.Fatalf("restored generation = %d, want %d", restoredManifest.ArchiveGeneration, committed.CommittedGeneration)
	}
	restored, err := os.ReadFile(filepath.Join(restoreDir, "snapshot-0000", "partition.dat"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restored, data) {
		t.Fatal("restored snapshot differs from the uploaded source bytes")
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
