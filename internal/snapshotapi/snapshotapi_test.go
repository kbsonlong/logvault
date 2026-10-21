package snapshotapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type testSource struct {
	root      string
	deletedID string
}

func (s *testSource) CreateSnapshot(_ context.Context, date string) ([]string, error) {
	path := filepath.Join(s.root, date)
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	return []string{path}, nil
}
func (s *testSource) ListSnapshots(context.Context) ([]string, error) {
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return nil, err
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			paths = append(paths, filepath.Join(s.root, entry.Name()))
		}
	}
	return paths, nil
}
func (s *testSource) DeleteSnapshot(_ context.Context, path string) error {
	s.deletedID = path
	return os.RemoveAll(path)
}

func setupServer(t *testing.T) (*testSource, *httptest.Server) {
	t.Helper()
	root := t.TempDir()
	snapshot := filepath.Join(root, "20261019")
	if err := os.Mkdir(snapshot, 0o700); err != nil {
		t.Fatal(err)
	}
	content := bytes.Repeat([]byte("snapshot-data-"), 120000)
	if err := os.WriteFile(filepath.Join(snapshot, "data.bin"), content, 0o600); err != nil {
		t.Fatal(err)
	}
	source := &testSource{root: root}
	handler, err := NewHandler(source, root, "test-secret")
	if err != nil {
		t.Fatal(err)
	}
	return source, httptest.NewServer(handler)
}

func TestAllRoutesRequireBearerToken(t *testing.T) {
	_, server := setupServer(t)
	defer server.Close()
	for _, request := range []struct{ method, path string }{
		{http.MethodPost, "/v1/snapshots"},
		{http.MethodGet, "/v1/snapshots"},
		{http.MethodDelete, "/v1/snapshots?snapshot_id=20261019"},
		{http.MethodGet, "/v1/snapshot-files?snapshot_id=20261019"},
		{http.MethodGet, "/v1/snapshot-file?snapshot_id=20261019&path=data.bin"},
	} {
		req, _ := http.NewRequest(request.method, server.URL+request.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s %s status=%d, want 401", request.method, request.path, resp.StatusCode)
		}
	}
	for _, token := range []string{"", "Bearer ", "Bearer wrong", "Bearer test-secret-extra"} {
		req, _ := http.NewRequest(http.MethodGet, server.URL+"/v1/snapshots", nil)
		req.Header.Set("Authorization", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("token %q status=%d, want 401", token, resp.StatusCode)
		}
	}
}

func TestSnapshotCreateListDeleteAndRangeReads(t *testing.T) {
	source, server := setupServer(t)
	defer server.Close()
	client, err := NewClient(server.URL, "test-secret", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	created, err := client.CreateSnapshot(ctx, "20261020")
	if err != nil || len(created) != 1 || created[0] != "20261020" {
		t.Fatalf("CreateSnapshot()=%v, %v", created, err)
	}
	listed, err := client.ListSnapshots(ctx)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListSnapshots()=%v, %v", listed, err)
	}
	files, err := client.ListSnapshotFiles(ctx, "20261019")
	if err != nil || len(files) != 1 || files[0].Path != "data.bin" {
		t.Fatalf("ListSnapshotFiles()=%v, %v", files, err)
	}
	want := bytes.Repeat([]byte("snapshot-data-"), 120000)
	reader, err := client.OpenSnapshotFile(ctx, "20261019", "data.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	// Verify arbitrary offsets cause correct independent Range requests.
	for _, offset := range []int64{rangeChunkSize + 15, 8, int64(len(want) - 9)} {
		if _, err := reader.Seek(offset, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 7)
		n, err := io.ReadFull(reader, buf)
		if err != nil || n != len(buf) || !bytes.Equal(buf, want[offset:offset+7]) {
			t.Fatalf("read at %d = %q, %v", offset, buf[:n], err)
		}
	}
	if err := client.DeleteSnapshot(ctx, "20261020"); err != nil {
		t.Fatal(err)
	}
	canonicalRoot, _ := filepath.EvalSymlinks(source.root)
	if source.deletedID != filepath.Join(canonicalRoot, "20261020") {
		t.Fatalf("deleted path %q", source.deletedID)
	}
}

func TestServerRejectsTraversalAndSymlinks(t *testing.T) {
	_, server := setupServer(t)
	defer server.Close()
	for _, target := range []string{
		"/v1/snapshot-files?snapshot_id=../outside",
		"/v1/snapshot-files?snapshot_id=%2Ftmp%2Foutside",
		"/v1/snapshot-file?snapshot_id=20261019&path=..%2Foutside",
		"/v1/snapshot-file?snapshot_id=20261019&path=%5Coutside",
	} {
		resp := doAuthorized(t, server, http.MethodGet, target, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s status=%d, want 400", target, resp.StatusCode)
		}
		resp.Body.Close()
	}
	// A symlink inside a snapshot is never listed or opened.
	// setupServer keeps the test root private, so use a separate handler rooted
	// at a known directory for the symlink case.
	dir := t.TempDir()
	snapshot := filepath.Join(dir, "snap")
	if err := os.Mkdir(snapshot, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(snapshot, "link")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	source := &testSource{root: dir}
	handler, err := NewHandler(source, dir, "test-secret")
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(handler)
	defer ts.Close()
	resp := doAuthorized(t, ts, http.MethodGet, "/v1/snapshot-files?snapshot_id=snap", "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("symlink list status=%d, want 404", resp.StatusCode)
	}
	resp = doAuthorized(t, ts, http.MethodGet, "/v1/snapshot-file?snapshot_id=snap&path=link", "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("symlink read status=%d, want 404", resp.StatusCode)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "escape")); err != nil {
		t.Fatal(err)
	}
	resp = doAuthorized(t, ts, http.MethodGet, "/v1/snapshot-files?snapshot_id=escape", "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("symlink snapshot root status=%d, want 400", resp.StatusCode)
	}
}

func TestClientRejectsNonHTTPSExceptLoopback(t *testing.T) {
	for _, endpoint := range []string{"http://example.com", "ftp://localhost", "https://user:pass@example.com", "https://example.com/?token=bad"} {
		if _, err := NewClient(endpoint, "secret", nil); err == nil {
			t.Errorf("NewClient(%q) succeeded", endpoint)
		}
	}
	if _, err := NewClient("http://127.0.0.1:8080", "secret", nil); err != nil {
		t.Fatalf("loopback HTTP rejected: %v", err)
	}
}

func TestClientErrorsDoNotExposeTokenOrBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "private response body")
	}))
	defer server.Close()
	client, err := NewClient(server.URL, "top-secret-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ListSnapshots(context.Background())
	if err == nil {
		t.Fatal("ListSnapshots unexpectedly succeeded")
	}
	for _, secret := range []string{"top-secret-token", "private response body", server.URL} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error leaked %q: %v", secret, err)
		}
	}
}

func TestRangeReaderRejectsInvalidContentRange(t *testing.T) {
	if _, _, _, err := parseContentRange("bytes 0-1/1"); err == nil {
		t.Fatal("accepted total equal to end")
	}
	if _, _, _, err := parseContentRange("bytes 1-0/2"); err == nil {
		t.Fatal("accepted reversed range")
	}
	if _, _, _, err := parseContentRange(fmt.Sprintf("bytes 0-%d/*", rangeChunkSize)); err == nil {
		t.Fatal("accepted unknown total")
	}
}

func doAuthorized(t *testing.T, server *httptest.Server, method, path, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer test-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}
