package vlogs

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCreateListAndDeleteSnapshots(t *testing.T) {
	root := t.TempDir()
	snapshot := filepath.Join(root, "snapshots", "20261019")
	if err := os.MkdirAll(snapshot, 0o700); err != nil {
		t.Fatal(err)
	}
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodPost {
			t.Errorf("method = %q, want POST", r.Method)
		}
		if got := r.URL.Query().Get("authKey"); got != "test-secret" {
			t.Errorf("authKey = %q, want configured key", got)
		}
		switch r.URL.Path {
		case "/vlogs/internal/partition/snapshot/create":
			if got := r.URL.Query().Get("partition_prefix"); got != "20261019" {
				t.Errorf("partition_prefix = %q", got)
			}
			_, _ = io.WriteString(w, `[`+mustJSON(t, snapshot)+`]`)
		case "/vlogs/internal/partition/snapshot/list":
			_, _ = io.WriteString(w, `[`+mustJSON(t, snapshot)+`]`)
		case "/vlogs/internal/partition/snapshot/delete":
			if got := r.URL.Query().Get("path"); got != snapshot {
				t.Errorf("delete path = %q, want %q", got, snapshot)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request path %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL+"/vlogs", nil, "test-secret", root)
	if err != nil {
		t.Fatal(err)
	}
	created, err := client.CreateSnapshot(context.Background(), "20261019")
	if err != nil || len(created) != 1 || created[0] != snapshot {
		t.Fatalf("CreateSnapshot() = %v, %v", created, err)
	}
	listed, err := client.ListSnapshots(context.Background())
	if err != nil || len(listed) != 1 || listed[0] != snapshot {
		t.Fatalf("ListSnapshots() = %v, %v", listed, err)
	}
	if err := client.DeleteSnapshot(context.Background(), listed[0]); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("request count = %d, want 3", calls)
	}
}

func TestCreateSnapshotRejectsInvalidDates(t *testing.T) {
	client, err := NewClient("http://localhost:9428", nil, "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, date := range []string{"", "20260229", "2026101", "2026-10-19", "20261301"} {
		if _, err := client.CreateSnapshot(context.Background(), date); err == nil {
			t.Errorf("CreateSnapshot(%q) unexpectedly succeeded", date)
		}
	}
	if paths, err := client.CreateSnapshot(context.Background(), "20261019"); err == nil || paths != nil {
		t.Fatalf("CreateSnapshot should fail without a server, got %v, %v", paths, err)
	}
}

func TestSnapshotPathsMustResolveInsideStorageRoot(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	outsidePath := filepath.Join(outside, "snapshot")
	if err := os.Mkdir(outsidePath, 0o700); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(root, "escape")
	if err := os.Symlink(outsidePath, linkPath); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `[`+mustJSON(t, filepath.Join(root, "..", "snapshot"))+`]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, nil, "", root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListSnapshots(context.Background()); err == nil {
		t.Fatal("ListSnapshots accepted a traversal path")
	}
	if err := client.DeleteSnapshot(context.Background(), filepath.Join(root, "..", "snapshot")); err == nil {
		t.Fatal("DeleteSnapshot accepted a traversal path")
	}
	if err := client.DeleteSnapshot(context.Background(), linkPath); err == nil {
		t.Fatal("DeleteSnapshot accepted a symlink escaping the storage root")
	}
	if err := client.DeleteSnapshot(context.Background(), filepath.Join(linkPath, "missing")); err == nil {
		t.Fatal("DeleteSnapshot accepted a missing path below a symlink escaping the storage root")
	}
}

func TestDeleteMissingSnapshotIsIdempotent(t *testing.T) {
	root := t.TempDir()
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, nil, "", root)
	if err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(root, "snapshots", "20261107")
	if err := client.DeleteSnapshot(context.Background(), missing); err != nil {
		t.Fatalf("DeleteSnapshot(missing) = %v, want success", err)
	}
	if calls != 0 {
		t.Fatalf("delete API calls = %d, want no request for a missing snapshot", calls)
	}
}

func TestErrorsDoNotLeakAuthKey(t *testing.T) {
	const secret = "never-show-this-key"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "sensitive upstream details", http.StatusForbidden)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, nil, secret, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ListSnapshots(context.Background())
	if err == nil {
		t.Fatal("ListSnapshots unexpectedly succeeded")
	}
	if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "sensitive upstream details") {
		t.Fatalf("error leaked sensitive information: %v", err)
	}
}

func TestRedirectDoesNotForwardAuthKeyWithCustomRedirectPolicy(t *testing.T) {
	const authKey = "never-forward-this-key"
	var targetRequests int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetRequests++
		if got := r.URL.Query().Get("authKey"); got != "" {
			t.Errorf("redirect target received authKey %q", got)
		}
	}))
	defer target.Close()

	var customRedirectCalls int
	providedClient := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		customRedirectCalls++
		return nil
	}}
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()

	client, err := NewClient(origin.URL, providedClient, authKey, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if providedClient.CheckRedirect == nil {
		t.Fatal("NewClient modified the caller's HTTP client")
	}
	if _, err := client.ListSnapshots(context.Background()); err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("ListSnapshots redirect error = %v, want HTTP status 307", err)
	}
	if targetRequests != 0 {
		t.Fatalf("redirect target received %d requests, want none", targetRequests)
	}
	if customRedirectCalls != 0 {
		t.Fatalf("caller redirect hook ran %d times, want none", customRedirectCalls)
	}
}

func TestResponseBodyIsBounded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `[`+mustJSON(t, strings.Repeat("x", maxResponseBytes))+`]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, nil, "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListSnapshots(context.Background()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected bounded-response error, got %v", err)
	}
}

func TestConstructorValidatesInputsAndDefaultTimeout(t *testing.T) {
	if _, err := NewClient("file:///tmp/vlogs", nil, "", t.TempDir()); err == nil {
		t.Fatal("accepted non-HTTP URL")
	}
	if _, err := NewClient("http://user:pass@localhost", nil, "", t.TempDir()); err == nil {
		t.Fatal("accepted URL credentials")
	}
	if _, err := NewClient("http://localhost", nil, "", filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("accepted missing storage root")
	}
	client, err := NewClient("http://localhost", nil, "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if client.http.Timeout != defaultTimeout {
		t.Errorf("default timeout = %s, want %s", client.http.Timeout, defaultTimeout)
	}
}

func TestAuthKeyIsEncodedAsQueryParameter(t *testing.T) {
	root := t.TempDir()
	snapshot := filepath.Join(root, "snapshot")
	if err := os.Mkdir(snapshot, 0o700); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("authKey"); got != "key with&symbols" {
			t.Errorf("decoded authKey = %q", got)
		}
		_, _ = io.WriteString(w, `[`+mustJSON(t, snapshot)+`]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, nil, "key with&symbols", root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ListSnapshots(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func mustJSON(t *testing.T, value string) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
