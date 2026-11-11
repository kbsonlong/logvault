//go:build integration

package archive

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"logvault/internal/s3store"
)

const minIOResumePartSize int64 = 9 << 20

func TestMinIOServiceResumesAfterMultipartFaultWindows(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	newStore := func(bucket string) *s3store.Store {
		t.Helper()
		store, err := s3store.New(ctx, s3store.Config{
			Bucket: bucket, Region: minIORegion(), Endpoint: endpoint,
			AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true,
			ObjectLockEnabled: boolPointer(minioObjectLockEnabled()),
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	archiveStore := newStore(archiveBucket)
	stateStore := newStore(stateBucket)

	for _, faultWindow := range []string{"part-accepted-before-checkpoint", "complete-before-checkpoint-removal"} {
		t.Run(faultWindow, func(t *testing.T) {
			root := t.TempDir()
			payload := make([]byte, minIOResumePartSize+12345)
			if _, err := io.ReadFull(rand.Reader, payload); err != nil {
				t.Fatal(err)
			}
			source := &testSnapshotSource{root: root, content: payload}
			objects := &minIOResumeFaultStore{
				S3Objects: S3Objects{Store: archiveStore},
				partCalls: make(map[int32]int),
			}
			if faultWindow == "part-accepted-before-checkpoint" {
				objects.failAfterPart = 1
			} else {
				objects.failAfterComplete = true
			}
			region := fmt.Sprintf("integration-resume-%d", time.Now().UTC().UnixNano())
			partitionDate := time.Now().UTC().Format("20060102")
			makeService := func() *Service {
				return &Service{
					Config: Config{
						Region: region, SourceInstance: "victoria-logs-a", SnapshotRoot: root,
						RetentionDays: 366, UploadPartSize: minIOResumePartSize,
					},
					Source: source, Objects: objects,
					States: S3StateStore{Store: stateStore},
					Leases: testLeaseManager{},
				}
			}

			first, err := makeService().Archive(ctx, partitionDate)
			if err == nil || first.Status != StatusFailed {
				t.Fatalf("first Archive = status %q, error %v; want injected failure", first.Status, err)
			}
			if source.deleted || source.created != 1 {
				t.Fatalf("fault did not preserve the same snapshot: deleted=%t created=%d", source.deleted, source.created)
			}
			if len(first.Uploads) != 1 {
				t.Fatalf("first state has %d multipart checkpoints, want 1", len(first.Uploads))
			}
			for _, checkpoint := range first.Uploads {
				if checkpoint.Size <= 8<<20 || checkpoint.PartSize <= 8<<20 {
					t.Fatalf("test did not exercise a >8 MiB multipart object/part: size=%d part_size=%d", checkpoint.Size, checkpoint.PartSize)
				}
				if faultWindow == "part-accepted-before-checkpoint" && len(checkpoint.Parts) != 0 {
					t.Fatalf("failed part should not be in the durable checkpoint: %+v", checkpoint.Parts)
				}
				if faultWindow == "complete-before-checkpoint-removal" && len(checkpoint.Parts) != 2 {
					t.Fatalf("completed upload checkpoint has %d parts, want 2", len(checkpoint.Parts))
				}
			}

			// A new Service instance represents a process restart and takeover. The
			// durable S3 state and archive object store remain the source of truth.
			second, err := makeService().Archive(ctx, partitionDate)
			if err != nil {
				t.Fatal(err)
			}
			if second.Status != StatusCommitted || second.Committed == nil || len(second.Uploads) != 0 {
				t.Fatalf("resumed Archive did not commit and clear checkpoints: %+v", second)
			}
			if second.Committed.AttemptID != first.ActiveAttemptID {
				t.Fatalf("resumed attempt changed: first=%q committed=%q", first.ActiveAttemptID, second.Committed.AttemptID)
			}
			if second.FencingToken <= first.FencingToken {
				t.Fatalf("takeover fencing token did not advance: first=%d second=%d", first.FencingToken, second.FencingToken)
			}
			if source.created != 1 || !source.deleted {
				t.Fatalf("resumed snapshot lifecycle mismatch: created=%d deleted=%t", source.created, source.deleted)
			}
			if faultWindow == "part-accepted-before-checkpoint" {
				if objects.partCalls[1] != 1 || objects.partCalls[2] != 1 {
					t.Fatalf("part uploads after resume = %v, want one upload per part", objects.partCalls)
				}
			} else if objects.partCalls[1] != 1 || objects.partCalls[2] != 1 || objects.completeCalls != 1 {
				t.Fatalf("completed MPU was retransmitted: part uploads=%v complete calls=%d", objects.partCalls, objects.completeCalls)
			}

			body, ref, err := (S3Objects{Store: archiveStore}).Get(ctx, second.Committed.Manifest.Key, second.Committed.Manifest.VersionID)
			if err != nil {
				t.Fatal(err)
			}
			_ = body.Close()
			if ref.VersionID != second.Committed.Manifest.VersionID {
				t.Fatalf("manifest version = %q, want committed version %q", ref.VersionID, second.Committed.Manifest.VersionID)
			}
			config := makeService().Config
			dataKey := objectPrefix(config.Region, config.ClusterName, config.StorageID, partitionDate, second.Committed.AttemptID) + "data/snapshot-0000/partition.dat"
			dataBody, dataRef, err := (S3Objects{Store: archiveStore}).Get(ctx, dataKey, "")
			if err != nil {
				t.Fatal(err)
			}
			got, readErr := io.ReadAll(dataBody)
			closeErr := dataBody.Close()
			if readErr != nil || closeErr != nil {
				t.Fatalf("read committed data: read=%v close=%v", readErr, closeErr)
			}
			if !bytes.Equal(got, payload) || dataRef.Size != int64(len(payload)) {
				t.Fatalf("committed object differs from test payload: size=%d ref=%d", len(got), dataRef.Size)
			}
			head, err := archiveStore.HeadVersion(ctx, dataKey, dataRef.VersionID)
			if err != nil {
				t.Fatalf("head exact recovered data version: %v", err)
			}
			minimumRetention := partitionEnd(partitionDate).Add(366 * 24 * time.Hour)
			if head.VersionID != dataRef.VersionID || head.ContentLength != int64(len(payload)) || (minioObjectLockEnabled() && (head.RetentionMode != "COMPLIANCE" || head.RetainUntil.Before(minimumRetention))) {
				t.Fatalf("recovered data version failed verification: version=%q size=%d mode=%q retain_until=%s", head.VersionID, head.ContentLength, head.RetentionMode, head.RetainUntil)
			}

			persisted, _, err := (S3StateStore{Store: stateStore}).Load(ctx, second.PartitionID)
			if err != nil {
				t.Fatal(err)
			}
			if persisted.Status != StatusCommitted || len(persisted.Uploads) != 0 || persisted.Committed == nil {
				t.Fatalf("durable state did not finish cleanly: %+v", persisted)
			}
		})
	}
}

type minIOResumeFaultStore struct {
	S3Objects
	failAfterPart     int32
	failAfterComplete bool
	partCalls         map[int32]int
	completeCalls     int
}

func (s *minIOResumeFaultStore) UploadMultipartPart(ctx context.Context, checkpoint MultipartCheckpoint, number int32, body io.Reader, size int64) (MultipartPart, error) {
	part, err := s.S3Objects.UploadMultipartPart(ctx, checkpoint, number, body, size)
	if err != nil {
		return MultipartPart{}, err
	}
	s.partCalls[number]++
	if s.failAfterPart == number {
		s.failAfterPart = 0
		return MultipartPart{}, errors.New("injected failure after MinIO accepted multipart part")
	}
	return part, nil
}

func (s *minIOResumeFaultStore) CompleteMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (ObjectRef, error) {
	ref, err := s.S3Objects.CompleteMultipart(ctx, checkpoint)
	if err != nil {
		return ObjectRef{}, err
	}
	s.completeCalls++
	if s.failAfterComplete {
		s.failAfterComplete = false
		return ObjectRef{}, errors.New("injected failure after MinIO completed multipart upload")
	}
	return ref, nil
}

var _ ResumableObjectStore = (*minIOResumeFaultStore)(nil)
var _ ObjectStore = (*minIOResumeFaultStore)(nil)

func minioObjectLockEnabled() bool { return os.Getenv("LOGVAULT_S3_OBJECT_LOCK_ENABLED") == "true" }

func boolPointer(value bool) *bool { return &value }
