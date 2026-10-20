package ledgerhttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVerifyProof(t *testing.T) {
	var proofRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proofRequests++
		if r.Method != http.MethodGet {
			t.Errorf("method = %q, want GET", r.Method)
		}
		if got, want := r.URL.EscapedPath(), "/gateway/v1/partitions/20261019/sources/source%2Fone/proof"; got != want {
			t.Errorf("escaped path = %q, want %q (decoded %q)", got, want, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"schema_version":1,"partition_date":"20261019","source_instance":"source/one","ledger_ref":"ledger://daily/20261019/source-one","verified":true,"late_data_ref":"ledger://late/20261019/batch-2"}`)
	}))
	defer server.Close()

	verifier, err := NewVerifier(Config{Endpoint: server.URL + "/gateway/", BearerToken: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := verifier.Verify(context.Background(), "20261019", "source/one")
	if err != nil {
		t.Fatal(err)
	}
	if proof.LedgerRef != "ledger://daily/20261019/source-one" || !proof.Verified || proof.LateDataRef != "ledger://late/20261019/batch-2" {
		t.Fatalf("unexpected completeness proof: %+v", proof)
	}
	if proofRequests != 1 {
		t.Fatalf("proof requests = %d, want 1", proofRequests)
	}
}

func TestVerifyAcceptsFalseAndAbsentLateDataReference(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"ledger://daily/20261019/source-a","verified":false}`)
	}))
	defer server.Close()
	verifier, err := NewVerifier(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := verifier.Verify(context.Background(), "20261019", "source-a")
	if err != nil {
		t.Fatal(err)
	}
	if proof.Verified || proof.LateDataRef != "" {
		t.Fatalf("unexpected proof: %+v", proof)
	}
}

func TestNewVerifierURLValidation(t *testing.T) {
	for _, endpoint := range []string{
		"http://ledger.example",
		"https://user:pass@ledger.example",
		"https://ledger.example?token=value",
		"https://ledger.example/#fragment",
		"ftp://localhost:8080",
	} {
		t.Run(endpoint, func(t *testing.T) {
			if _, err := NewVerifier(Config{Endpoint: endpoint}); err == nil {
				t.Fatalf("NewVerifier(%q) unexpectedly succeeded", endpoint)
			}
		})
	}
	for _, endpoint := range []string{"http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]:8080"} {
		if _, err := NewVerifier(Config{Endpoint: endpoint}); err != nil {
			t.Errorf("loopback endpoint %q rejected: %v", endpoint, err)
		}
	}
}

func TestVerifyRejectsInvalidInputsWithoutRequest(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests++ }))
	defer server.Close()
	verifier, err := NewVerifier(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []struct{ date, source string }{
		{"20260229", "source-a"},
		{"2026101", "source-a"},
		{"2026-10-19", "source-a"},
		{"20261019", "  "},
	} {
		if _, err := verifier.Verify(context.Background(), input.date, input.source); err == nil {
			t.Errorf("Verify(%q, %q) unexpectedly succeeded", input.date, input.source)
		}
	}
	if requests != 0 {
		t.Fatalf("invalid input made %d requests", requests)
	}
}

func TestVerifyRejectsMalformedOrUnboundProofs(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"bad json", `{`},
		{"unsupported schema", `{"schema_version":2,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"ref","verified":true}`},
		{"wrong partition", `{"schema_version":1,"partition_date":"20261018","source_instance":"source-a","ledger_ref":"ref","verified":true}`},
		{"wrong source", `{"schema_version":1,"partition_date":"20261019","source_instance":"source-b","ledger_ref":"ref","verified":true}`},
		{"missing ledger ref", `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"  ","verified":true}`},
		{"missing verified", `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"ref"}`},
		{"unknown field", `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"ref","verified":true,"ignored":true}`},
		{"trailing JSON", `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"ref","verified":true}{}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			verifier, err := NewVerifier(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			if proof, err := verifier.Verify(context.Background(), "20261019", "source-a"); err == nil {
				t.Fatalf("Verify succeeded with invalid proof %+v", proof)
			}
		})
	}
}

func TestVerifySanitizesHTTPAndTransportErrors(t *testing.T) {
	const token = "sensitive-ledger-token"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "private upstream response", http.StatusInternalServerError)
	}))
	defer server.Close()
	verifier, err := NewVerifier(Config{Endpoint: server.URL, BearerToken: token})
	if err != nil {
		t.Fatal(err)
	}
	_, err = verifier.Verify(context.Background(), "20261019", "source-a")
	if err == nil || strings.Contains(err.Error(), token) || strings.Contains(err.Error(), "private upstream response") || strings.Contains(err.Error(), server.URL) {
		t.Fatalf("HTTP error was not sanitized: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = verifier.Verify(ctx, "20261019", "source-a")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled request error = %v, want context.Canceled", err)
	}
}

func TestVerifyDoesNotForwardBearerTokenOnRedirect(t *testing.T) {
	var targetRequests int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetRequests++ }))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	providedClient := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return nil // The verifier must not allow caller hooks to forward its bearer token.
	}}
	verifier, err := NewVerifier(Config{Endpoint: origin.URL, BearerToken: "do-not-forward", HTTPClient: providedClient})
	if err != nil {
		t.Fatal(err)
	}
	_, err = verifier.Verify(context.Background(), "20261019", "source-a")
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("redirect response error = %v, want status 307", err)
	}
	if targetRequests != 0 {
		t.Fatalf("redirect target received %d requests", targetRequests)
	}
}

func TestVerifyBoundsResponseBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"schema_version":1,"partition_date":"20261019","source_instance":"source-a","ledger_ref":"`, strings.Repeat("x", maxResponseBytes), `","verified":true}`)
	}))
	defer server.Close()
	verifier, err := NewVerifier(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.Verify(context.Background(), "20261019", "source-a"); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected response size error, got %v", err)
	}
}

func TestNewVerifierCopiesHTTPClientAndSetsTimeout(t *testing.T) {
	provided := &http.Client{}
	verifier, err := NewVerifier(Config{Endpoint: "http://localhost:1234", HTTPClient: provided})
	if err != nil {
		t.Fatal(err)
	}
	if verifier.http == provided || provided.CheckRedirect != nil {
		t.Fatal("NewVerifier mutated or reused the caller's HTTP client")
	}
	if verifier.http.Timeout != 0 {
		t.Fatalf("provided client timeout changed to %s", verifier.http.Timeout)
	}

	defaultVerifier, err := NewVerifier(Config{Endpoint: "http://localhost:1234"})
	if err != nil {
		t.Fatal(err)
	}
	if defaultVerifier.http.Timeout != defaultTimeout {
		t.Fatalf("default timeout = %s, want %s", defaultVerifier.http.Timeout, defaultTimeout)
	}
}

func TestProofResponseJSONSchema(t *testing.T) {
	body, err := json.Marshal(map[string]any{
		"schema_version": 1, "partition_date": "20261019", "source_instance": "source-a",
		"ledger_ref": "ledger://daily", "verified": true, "late_data_ref": "ledger://late",
	})
	if err != nil {
		t.Fatal(err)
	}
	proof, err := decodeProof(body, "20261019", "source-a")
	if err != nil || !proof.Verified || proof.LedgerRef != "ledger://daily" || proof.LateDataRef != "ledger://late" {
		t.Fatalf("decoded proof = %+v, %v", proof, err)
	}
}
