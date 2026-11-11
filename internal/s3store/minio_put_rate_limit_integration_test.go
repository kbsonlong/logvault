//go:build integration

package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"sync"
	"testing"
	"time"
)

// TestMinIOPutImmutableUploadRateLimit checks the single PutObject path against
// a real S3-compatible endpoint; multipart uploads have a separate test.
func TestMinIOPutImmutableUploadRateLimit(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run MinIO integration test")
	}
	bucket := os.Getenv("LOGVAULT_MINIO_BUCKET")
	if bucket == "" {
		bucket = "logvault-archive-local"
	}
	accessKey := firstEnv("LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID")
	secretKey := firstEnv("LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("LOGVAULT_MINIO_ACCESS_KEY/SECRET_KEY or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY are required")
	}

	const limit int64 = 8 << 20
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := New(ctx, Config{
		Bucket: bucket, Region: minioRegion(), Endpoint: endpoint,
		AccessKeyID: accessKey, SecretAccessKey: secretKey,
		ForcePathStyle: true, UploadBytesPerSecond: limit, ObjectLockEnabled: boolPointer(minioObjectLockEnabled()),
	})
	if err != nil {
		t.Fatal(err)
	}

	data := bytes.Repeat([]byte{0xa7}, int(5<<20))
	digest := sha256.Sum256(data)
	key := "integration/rate-limit-put/" + time.Now().UTC().Format("20060102T150405.000000000") + "/payload.bin"
	retainUntil := time.Now().UTC().Add(366 * 24 * time.Hour).Truncate(time.Second)
	started := time.Now()
	ref, err := store.PutImmutable(ctx, key, bytes.NewReader(data), int64(len(data)), hex.EncodeToString(digest[:]), retainUntil)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if ref.VersionID == "" || ref.ContentLength != int64(len(data)) || ref.SourceSHA256Hex != hex.EncodeToString(digest[:]) || (minioObjectLockEnabled() && (ref.RetentionMode != "COMPLIANCE" || ref.RetainUntil.Before(retainUntil))) {
		t.Fatalf("PutImmutable returned an unverified object: %+v", ref)
	}

	body, actual, err := store.Get(ctx, key, ref.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(body)
	closeErr := body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read uploaded object: read=%v close=%v", readErr, closeErr)
	}
	if actual.VersionID != ref.VersionID || !bytes.Equal(got, data) {
		t.Fatalf("uploaded object does not match exact source bytes: version=%q size=%d", actual.VersionID, len(got))
	}

	// The shared limiter allows a 64 KiB initial burst. Keep a 25% timing
	// margin to tolerate normal local MinIO and scheduler variation.
	bytesAfterBurst := int64(len(data)) - 64*1024
	minimumDelay := time.Duration(bytesAfterBurst*int64(time.Second)/limit) * 3 / 4
	if elapsed < minimumDelay {
		t.Fatalf("PutImmutable took %s with %d B/s limit, want at least %s", elapsed, limit, minimumDelay)
	}
}

// TestMinIOConcurrentPutImmutableUploadsShareRateLimit verifies that concurrent
// PutImmutable calls on one Store share its upload bandwidth budget.
func TestMinIOConcurrentPutImmutableUploadsShareRateLimit(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT to run MinIO integration test")
	}
	bucket := os.Getenv("LOGVAULT_MINIO_BUCKET")
	if bucket == "" {
		bucket = "logvault-archive-local"
	}
	accessKey := firstEnv("LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID")
	secretKey := firstEnv("LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("LOGVAULT_MINIO_ACCESS_KEY/SECRET_KEY or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY are required")
	}

	const limit int64 = 8 << 20
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := New(ctx, Config{
		Bucket: bucket, Region: minioRegion(), Endpoint: endpoint,
		AccessKeyID: accessKey, SecretAccessKey: secretKey,
		ForcePathStyle: true, UploadBytesPerSecond: limit, ObjectLockEnabled: boolPointer(minioObjectLockEnabled()),
	})
	if err != nil {
		t.Fatal(err)
	}

	data := bytes.Repeat([]byte{0x3c}, int(5<<20))
	digest := sha256.Sum256(data)
	start := make(chan struct{})
	var ready sync.WaitGroup
	ready.Add(2)
	type result struct {
		key string
		ref ObjectRef
		err error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		key := "integration/rate-limit-concurrent/" + time.Now().UTC().Format("20060102T150405.000000000") + "/payload-" + string(rune('1'+i)) + ".bin"
		go func(key string) {
			ready.Done()
			<-start
			deadline := time.Now().UTC().Add(366 * 24 * time.Hour).Truncate(time.Second)
			ref, err := store.PutImmutable(ctx, key, bytes.NewReader(data), int64(len(data)), hex.EncodeToString(digest[:]), deadline)
			results <- result{key: key, ref: ref, err: err}
		}(key)
	}
	ready.Wait()
	started := time.Now()
	close(start)
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			t.Fatalf("PutImmutable(%q): %v", result.key, result.err)
		}
		if result.ref.VersionID == "" || result.ref.ContentLength != int64(len(data)) || result.ref.SourceSHA256Hex != hex.EncodeToString(digest[:]) || (minioObjectLockEnabled() && result.ref.RetentionMode != "COMPLIANCE") {
			t.Fatalf("PutImmutable(%q) returned an unverified object: %+v", result.key, result.ref)
		}
	}
	elapsed := time.Since(started)

	// A single shared 64 KiB burst leaves about 9.94 MiB to pass through the
	// 8 MiB/s limiter. Requiring 75% of that delay tolerates local MinIO and
	// scheduler variance while staying above two independent per-upload limits.
	bytesAfterBurst := int64(2*len(data)) - 64*1024
	minimumDelay := time.Duration(bytesAfterBurst*int64(time.Second)/limit) * 3 / 4
	if elapsed < minimumDelay {
		t.Fatalf("concurrent PutImmutable calls took %s with shared %d B/s limit, want at least %s", elapsed, limit, minimumDelay)
	}
}
