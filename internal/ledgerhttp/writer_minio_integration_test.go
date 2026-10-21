//go:build integration

package ledgerhttp_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"logvault/internal/ledger"
	"logvault/internal/ledgerhttp"
	"logvault/internal/s3store"
)

func TestWriterAndVerifierAgainstLedgerAndMinIO(t *testing.T) {
	endpoint := os.Getenv("LOGVAULT_MINIO_ENDPOINT")
	bucket := os.Getenv("LOGVAULT_MINIO_LEDGER_BUCKET")
	if endpoint == "" || bucket == "" {
		t.Skip("set LOGVAULT_MINIO_ENDPOINT and LOGVAULT_MINIO_LEDGER_BUCKET to run ledger HTTP integration test")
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
	prefix := "ledger-http-integration/" + time.Now().UTC().Format("20060102T150405.000000000")
	repository, err := ledger.NewS3Repository(store, bucket, prefix)
	if err != nil {
		t.Fatal(err)
	}
	service, err := ledger.NewService(repository)
	if err != nil {
		t.Fatal(err)
	}
	writerToken, readerToken := strings.Repeat("w", 32), strings.Repeat("r", 32)
	handler, err := ledger.NewHTTPHandler(service, ledger.HTTPConfig{
		WriterBearerToken: writerToken, ReaderBearerToken: readerToken, WriterID: "collector-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	writer, err := ledgerhttp.NewWriter(ledgerhttp.WriterConfig{Endpoint: server.URL, WriterBearerToken: writerToken})
	if err != nil {
		t.Fatal(err)
	}
	date := time.Now().UTC().Format("20060102")
	if err := writer.RecordReceipt(ctx, ledger.Receipt{PartitionDate: date, BatchID: "batch-1", FirstSequence: 1, LastSequence: 1,
		PayloadSHA256: strings.Repeat("a", 64), Deliveries: map[string]bool{"archive": true}}); err != nil {
		t.Fatalf("record receipt: %v", err)
	}
	if err := writer.Seal(ctx, ledger.Seal{PartitionDate: date, Target: "archive", FirstSequence: 1, LastSequence: 1}); err != nil {
		t.Fatalf("seal partition: %v", err)
	}
	verifier, err := ledgerhttp.NewVerifier(ledgerhttp.Config{Endpoint: server.URL, BearerToken: readerToken})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := verifier.Verify(ctx, date, "archive")
	if err != nil {
		t.Fatalf("verify proof: %v", err)
	}
	if !proof.Verified || !strings.HasPrefix(proof.LedgerRef, fmt.Sprintf("s3://%s/", bucket)) {
		t.Fatalf("unexpected ledger proof: %+v", proof)
	}
}
