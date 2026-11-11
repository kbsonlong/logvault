package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"
	"time"
)

// TestMinIOUploadRateLimit checks the configured limiter against a real S3
// multipart request. The generous lower bound leaves room for scheduler and
// network variation while still detecting an upload that ignores the limiter.
func TestMinIOUploadRateLimit(t *testing.T) {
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

	data := bytes.Repeat([]byte{0x5a}, int(minMultipartPartSize))
	digest := sha256.Sum256(data)
	checkpoint, err := store.BeginMultipart(ctx, MultipartOptions{
		Key:         "integration/rate-limit/" + time.Now().UTC().Format("20060102T150405.000000000") + "/payload.bin",
		Size:        int64(len(data)),
		PartSize:    minMultipartPartSize,
		SHA256Hex:   hex.EncodeToString(digest[:]),
		RetainUntil: time.Now().UTC().Add(366 * 24 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if err := store.AbortMultipart(cleanupCtx, checkpoint); err != nil {
			t.Errorf("abort rate-limit test upload: %v", err)
		}
	}()

	started := time.Now()
	part, err := store.UploadPart(ctx, checkpoint, 1, bytes.NewReader(data), int64(len(data)))
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if part.Size != int64(len(data)) || part.ChecksumSHA256 == "" {
		t.Fatalf("MinIO accepted an unexpected part result: %+v", part)
	}

	// The limiter permits a 64 KiB initial burst. Require only 75% of the
	// remaining theoretical delay so ordinary local scheduling jitter does not
	// make this integration test flaky.
	bytesAfterBurst := int64(len(data)) - 64*1024
	minimumDelay := time.Duration(bytesAfterBurst*int64(time.Second)/limit) * 3 / 4
	if elapsed < minimumDelay {
		t.Fatalf("multipart upload took %s with %d B/s limit, want at least %s", elapsed, limit, minimumDelay)
	}
}
