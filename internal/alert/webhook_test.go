package alert

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNewWebhookValidatesEndpoint(t *testing.T) {
	for _, endpoint := range []string{
		"https://hooks.example/alert",
		"http://127.0.0.1:8080/alert",
		"http://[::1]:8080/alert",
		"http://localhost:8080/alert",
	} {
		t.Run(endpoint, func(t *testing.T) {
			if _, err := NewWebhook(Config{Endpoint: endpoint}); err != nil {
				t.Fatalf("NewWebhook(%q): %v", endpoint, err)
			}
		})
	}
	for _, endpoint := range []string{
		"http://hooks.example/alert",
		"http://127.0.0.2.example/alert",
		"file:///tmp/alert",
		"https://name@hooks.example/alert",
		"https://hooks.example/alert?token=secret",
		"https://hooks.example/alert#fragment",
		"https://",
	} {
		t.Run("reject-"+endpoint, func(t *testing.T) {
			if _, err := NewWebhook(Config{Endpoint: endpoint}); err == nil {
				t.Fatalf("NewWebhook(%q) unexpectedly succeeded", endpoint)
			}
		})
	}
}

func TestNotifyFailureSendsOnlySanitizedEvent(t *testing.T) {
	const secret = "top-secret-token"
	var got map[string]any
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request: method=%s content-type=%q", r.Method, r.Header.Get("Content-Type"))
		}
		if r.Header.Get("Authorization") != "Bearer "+secret {
			t.Errorf("authorization header = %q", r.Header.Get("Authorization"))
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Errorf("decode event: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := server.Client()
	notifier, err := NewWebhook(Config{Endpoint: server.URL, BearerToken: secret, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	if err := notifier.NotifyFailure(context.Background(), FailureEvent{PartitionDate: "20261020", Attempts: 4}); err != nil {
		t.Fatalf("NotifyFailure: %v", err)
	}
	if got["event"] != "archive_partition_retry_exhausted" || got["partition_date"] != "20261020" || got["attempts"] != float64(4) || len(got) != 3 {
		t.Fatalf("unexpected event payload: %#v", got)
	}
	encoded, _ := json.Marshal(got)
	if strings.Contains(string(encoded), secret) || strings.Contains(string(encoded), "error") || strings.Contains(string(encoded), "credential") {
		t.Fatalf("event contains sensitive or raw failure data: %s", encoded)
	}
}

func TestNotifyFailureDoesNotFollowRedirectOrForwardToken(t *testing.T) {
	const secret = "redirect-secret"
	receivedAtTarget := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAtTarget = true
		if r.Header.Get("Authorization") != "" {
			t.Errorf("authorization forwarded to redirect target: %q", r.Header.Get("Authorization"))
		}
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	notifier, err := NewWebhook(Config{Endpoint: source.URL, BearerToken: secret})
	if err != nil {
		t.Fatal(err)
	}
	err = notifier.NotifyFailure(context.Background(), FailureEvent{PartitionDate: "20261020", Attempts: 3})
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("redirect result = %v, want sanitized status 307", err)
	}
	if receivedAtTarget {
		t.Fatal("webhook followed redirect")
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), target.URL) {
		t.Fatalf("redirect error leaked credentials or URL: %v", err)
	}
}

func TestNotifyFailureSanitizesTransportAndStatusErrors(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "private backend detail")
	}))
	notifier, err := NewWebhook(Config{Endpoint: server.URL, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	err = notifier.NotifyFailure(context.Background(), FailureEvent{PartitionDate: "20261020", Attempts: 2})
	server.Close()
	if err == nil || !strings.Contains(err.Error(), "500") || strings.Contains(err.Error(), "private backend detail") {
		t.Fatalf("unsanitized HTTP error: %v", err)
	}

	closed := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	endpoint := closed.URL
	closed.Close()
	notifier, err = NewWebhook(Config{Endpoint: endpoint, BearerToken: "network-secret", HTTPClient: closed.Client()})
	if err != nil {
		t.Fatal(err)
	}
	err = notifier.NotifyFailure(context.Background(), FailureEvent{PartitionDate: "20261020", Attempts: 2})
	if err == nil || err.Error() != "alert webhook request failed" || strings.Contains(err.Error(), "network-secret") {
		t.Fatalf("unsanitized transport error: %v", err)
	}
}

func TestNotifyFailureRejectsInvalidEvents(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	notifier, err := NewWebhook(Config{Endpoint: server.URL, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range []FailureEvent{{PartitionDate: "20260230", Attempts: 2}, {PartitionDate: "20261020", Attempts: 0}} {
		if err := notifier.NotifyFailure(context.Background(), event); err == nil || err.Error() != "invalid alert event" {
			t.Errorf("NotifyFailure(%+v) = %v, want invalid alert event", event, err)
		}
	}
}
