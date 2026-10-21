package ledger

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"logvault/internal/s3store"
)

// TestS3CASConcurrentReceipts exercises actual S3 conditional writes. It is
// opt-in because it writes to a dedicated mutable state bucket.
func TestS3CASConcurrentReceipts(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	bucket := os.Getenv("LOGVAULT_MINIO_LEDGER_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT and dedicated LOGVAULT_MINIO_LEDGER_BUCKET to run S3 CAS integration test")
	}
	accessKey, secretKey := os.Getenv("LOGVAULT_MINIO_ACCESS_KEY"), os.Getenv("LOGVAULT_MINIO_SECRET_KEY")
	if accessKey == "" || secretKey == "" {
		t.Fatal("LOGVAULT_MINIO_ACCESS_KEY and LOGVAULT_MINIO_SECRET_KEY are required")
	}
	region := os.Getenv("LOGVAULT_MINIO_REGION")
	if region == "" {
		region = "us-east-1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	store, err := s3store.New(ctx, s3store.Config{Bucket: bucket, Region: region, Endpoint: endpoint,
		AccessKeyID: accessKey, SecretAccessKey: secretKey, ForcePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	date := time.Now().UTC().Format("20060102")
	prefix := "ledger-integration/" + time.Now().UTC().Format("20060102T150405.000000000")
	repository, err := NewS3Repository(store, bucket, prefix)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(repository)
	if err != nil {
		t.Fatal(err)
	}
	const n = 16
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- service.RecordReceipt(ctx, Receipt{PartitionDate: date, BatchID: fmt.Sprintf("batch-%02d", i),
				FirstSequence: uint64(i + 1), LastSequence: uint64(i + 1), PayloadSHA256: strings.Repeat("c", 64),
				Deliveries: map[string]bool{"vl-a": true}})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := service.SealPartition(ctx, Seal{PartitionDate: date, Target: "vl-a", FirstSequence: 1, LastSequence: n, SealedBy: "integration-writer"}); err != nil {
		t.Fatal(err)
	}
	proof, err := service.GetProof(ctx, date, "vl-a")
	if err != nil {
		t.Fatal(err)
	}
	if !proof.Verified {
		t.Fatalf("S3 CAS state did not retain a complete receipt sequence: %+v", proof)
	}
}
