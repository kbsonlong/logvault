package ledgerhttp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"logvault/internal/ledger"
)

const writerToken = "test-writer-token-that-is-at-least-32-bytes"

func TestWriterRecordsReceiptAndSeal(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Header.Get("Authorization") != "Bearer "+writerToken {
			t.Errorf("unexpected authorization header")
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected content type %q", r.Header.Get("Content-Type"))
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		switch r.URL.Path {
		case "/api/v1/receipts":
			if body["batch_id"] != "batch-1" || body["payload_sha256"] == nil || body["deliveries"] == nil {
				t.Errorf("unexpected receipt payload: %#v", body)
			}
		case "/api/v1/partitions/20261019/targets/archive/seal":
			if len(body) != 2 || body["first_sequence"] != float64(1) || body["last_sequence"] != float64(3) {
				t.Errorf("unexpected seal payload: %#v", body)
			}
		default:
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	writer, err := NewWriter(WriterConfig{Endpoint: server.URL + "/api/", WriterBearerToken: writerToken})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("batch"))
	receipt := ledger.Receipt{PartitionDate: "20261019", BatchID: "batch-1", FirstSequence: 1, LastSequence: 3,
		PayloadSHA256: hex.EncodeToString(digest[:]), Deliveries: map[string]bool{"archive": true}}
	if err := writer.RecordReceipt(context.Background(), receipt); err != nil {
		t.Fatalf("RecordReceipt: %v", err)
	}
	seal := ledger.Seal{PartitionDate: "20261019", Target: "archive", FirstSequence: 1, LastSequence: 3, SealedBy: "writer-a"}
	if err := writer.Seal(context.Background(), seal); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if requests != 2 {
		t.Fatalf("got %d requests, want 2", requests)
	}
}

func TestNewWriterRequiresSecureEndpointAndExplicitToken(t *testing.T) {
	for _, test := range []struct {
		name   string
		config WriterConfig
	}{
		{name: "no token", config: WriterConfig{Endpoint: "https://ledger.example"}},
		{name: "short token", config: WriterConfig{Endpoint: "https://ledger.example", WriterBearerToken: "short"}},
		{name: "remote http", config: WriterConfig{Endpoint: "http://ledger.example", WriterBearerToken: writerToken}},
		{name: "endpoint credentials", config: WriterConfig{Endpoint: "https://user:pass@ledger.example", WriterBearerToken: writerToken}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewWriter(test.config); err == nil {
				t.Fatal("NewWriter succeeded for invalid configuration")
			}
		})
	}
	if _, err := NewWriter(WriterConfig{Endpoint: "http://127.0.0.1:8080", WriterBearerToken: writerToken}); err != nil {
		t.Fatalf("loopback HTTP rejected: %v", err)
	}
}

func TestWriterDisablesRedirectsAndSanitizesErrors(t *testing.T) {
	var destinationRequests int
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		destinationRequests++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer destination.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", destination.URL+"?token="+writerToken)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("secret response body " + writerToken))
	}))
	defer origin.Close()

	var callerRedirectCalls int
	client := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		callerRedirectCalls++
		return nil
	}}
	writer, err := NewWriter(WriterConfig{Endpoint: origin.URL, WriterBearerToken: writerToken, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.RecordReceipt(context.Background(), ledger.Receipt{})
	if err == nil {
		t.Fatal("RecordReceipt succeeded for error response")
	}
	if got := err.Error(); strings.Contains(got, writerToken) || strings.Contains(got, "secret response body") || strings.Contains(got, origin.URL) {
		t.Fatalf("error contains sensitive data: %q", got)
	}
	if destinationRequests != 0 || callerRedirectCalls != 0 {
		t.Fatalf("redirect was followed (destination=%d caller hook=%d)", destinationRequests, callerRedirectCalls)
	}
	if client.CheckRedirect == nil {
		t.Fatal("NewWriter mutated the caller's HTTP client")
	}
}

func TestWriterResponseBodyIsBounded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("x", maxResponseBytes+1)))
	}))
	defer server.Close()
	writer, err := NewWriter(WriterConfig{Endpoint: server.URL, WriterBearerToken: writerToken})
	if err != nil {
		t.Fatal(err)
	}
	err = writer.RecordReceipt(context.Background(), ledger.Receipt{})
	if err == nil {
		t.Fatal("RecordReceipt succeeded for unexpected response status")
	}
	if strings.Contains(err.Error(), strings.Repeat("x", 100)) {
		t.Fatal("error contains response body")
	}
}

func TestWriterHonorsHTTPClientTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := &http.Client{Timeout: 20 * time.Millisecond}
	writer, err := NewWriter(WriterConfig{Endpoint: server.URL, WriterBearerToken: writerToken, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	err = writer.RecordReceipt(context.Background(), ledger.Receipt{})
	if err == nil {
		t.Fatal("RecordReceipt succeeded after the HTTP client timeout")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("request took %s despite a 20ms timeout", elapsed)
	}
	if got := err.Error(); strings.Contains(got, server.URL) || strings.Contains(got, writerToken) {
		t.Fatalf("timeout error contains sensitive data: %q", got)
	}
}
