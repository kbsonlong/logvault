package ledgerhttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestVerifyOverridesCallerRedirectHook(t *testing.T) {
	var destinationRequests int
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		destinationRequests++
		w.WriteHeader(http.StatusOK)
	}))
	defer destination.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()

	var redirectHookCalls int
	client := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		redirectHookCalls++
		return nil
	}}
	verifier, err := NewVerifier(Config{
		Endpoint: origin.URL, BearerToken: "sensitive-token", HTTPClient: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = verifier.Verify(context.Background(), "20261019", "source-a")
	if err == nil {
		t.Fatal("Verify succeeded after redirect")
	}
	if destinationRequests != 0 {
		t.Fatalf("redirect destination received %d requests", destinationRequests)
	}
	if redirectHookCalls != 0 {
		t.Fatalf("caller redirect hook was called %d times", redirectHookCalls)
	}
	if client.CheckRedirect == nil {
		t.Fatal("NewVerifier mutated the caller's HTTP client")
	}
}
