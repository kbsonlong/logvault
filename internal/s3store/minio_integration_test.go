package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

// TestMinIOImmutableRoundTrip exercises real conditional PUT, optional Object
// Lock, version-addressed HEAD/GET and SHA-256 upload behavior.
func TestMinIOImmutableRoundTrip(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store, err := New(ctx, Config{
		Bucket:            bucket,
		Region:            minioRegion(),
		Endpoint:          endpoint,
		AccessKeyID:       accessKey,
		SecretAccessKey:   secretKey,
		ForcePathStyle:    true,
		ObjectLockEnabled: boolPointer(minioObjectLockEnabled()),
	})
	if err != nil {
		t.Fatal(err)
	}

	content := "local-minio-integrity-check"
	digest := sha256.Sum256([]byte(content))
	key := "integration/" + time.Now().UTC().Format("20060102T150405.000000000") + "/payload.txt"
	retainUntil := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Second)
	ref, err := store.PutImmutable(ctx, key, strings.NewReader(content), int64(len(content)), hex.EncodeToString(digest[:]), retainUntil)
	if err != nil {
		t.Fatal(err)
	}
	if ref.VersionID == "" {
		t.Fatal("MinIO did not return a version ID; verify bucket versioning is enabled")
	}

	head, err := store.Head(ctx, key, ref.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	if head.SourceSHA256Hex != hex.EncodeToString(digest[:]) || (minioObjectLockEnabled() && (head.RetentionMode != "COMPLIANCE" || !head.RetainUntil.Equal(retainUntil))) {
		t.Fatalf("unexpected object metadata: mode=%q retainUntil=%s sha256=%q", head.RetentionMode, head.RetainUntil, head.SourceSHA256Hex)
	}
	if head.VersionID != ref.VersionID {
		t.Fatalf("HEAD version = %q, want %q", head.VersionID, ref.VersionID)
	}

	body, got, err := store.Get(ctx, key, ref.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content || got.VersionID != ref.VersionID {
		t.Fatalf("unexpected GET: body=%q version=%q", string(data), got.VersionID)
	}

	_, err = store.PutImmutable(ctx, key, strings.NewReader(content), int64(len(content)), hex.EncodeToString(digest[:]), retainUntil)
	if err == nil || !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate immutable PUT error = %v, want ErrAlreadyExists", err)
	}
}

// TestMinIOMultipartResume verifies that S3's part listing repairs a stale
// checkpoint and that completion preserves immutable creation and checksums.
func TestMinIOMultipartResume(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := New(ctx, Config{Bucket: bucket, Region: minioRegion(), Endpoint: endpoint, AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true, ObjectLockEnabled: boolPointer(minioObjectLockEnabled())})
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, minMultipartPartSize+1)
	for i := range data {
		data[i] = byte(i % 251)
	}
	digest := sha256.Sum256(data)
	key := "integration/multipart/" + time.Now().UTC().Format("20060102T150405.000000000") + "/payload.bin"
	deadline := time.Now().UTC().Add(48 * time.Hour).Truncate(time.Second)
	cp, err := store.BeginMultipart(ctx, MultipartOptions{Key: key, Size: int64(len(data)), PartSize: minMultipartPartSize, SHA256Hex: hex.EncodeToString(digest[:]), RetainUntil: deadline})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UploadPart(ctx, cp, 1, bytes.NewReader(data[:minMultipartPartSize]), minMultipartPartSize); err != nil {
		t.Fatal(err)
	}
	// Simulate process death before the archive state persisted the returned part.
	reconciled, err := store.ListParts(ctx, cp)
	if err != nil {
		t.Fatal(err)
	}
	if len(reconciled.Parts) != 1 || reconciled.Parts[0].Number != 1 {
		t.Fatalf("ListParts did not recover uploaded part: %+v", reconciled.Parts)
	}
	part, err := store.UploadPart(ctx, reconciled, 2, bytes.NewReader(data[minMultipartPartSize:]), 1)
	if err != nil {
		t.Fatal(err)
	}
	reconciled.Parts = append(reconciled.Parts, part)
	ref, err := store.CompleteMultipart(ctx, reconciled)
	if err != nil {
		t.Fatal(err)
	}
	if ref.VersionID == "" || ref.ContentLength != int64(len(data)) || ref.SourceSHA256Hex != hex.EncodeToString(digest[:]) || (minioObjectLockEnabled() && (ref.RetentionMode != "COMPLIANCE" || ref.RetainUntil.Before(deadline))) {
		t.Fatalf("completed object failed verification: %+v", ref)
	}
	overwriteDigest := sha256.Sum256([]byte("overwrite"))
	_, err = store.PutImmutable(ctx, key, strings.NewReader("overwrite"), int64(len("overwrite")), hex.EncodeToString(overwriteDigest[:]), deadline)
	if err == nil || !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected conditional immutable create to reject overwrite, got %v", err)
	}
}

func firstEnv(names ...string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return ""
}

func minioRegion() string {
	if region := os.Getenv("LOGVAULT_MINIO_REGION"); region != "" {
		return region
	}
	return "us-east-1"
}

func minioObjectLockEnabled() bool { return os.Getenv("LOGVAULT_S3_OBJECT_LOCK_ENABLED") == "true" }

func boolPointer(value bool) *bool { return &value }
