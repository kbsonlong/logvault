package snapshotapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"logvault/internal/archive"
)

const (
	clientTimeout     = 30 * time.Second
	maxJSONResponse   = 4 << 20
	rangeChunkSize    = 1 << 20
	maxSnapshotIDSize = 4096
)

// Client calls the snapshot sidecar and implements both archive snapshot
// interfaces. HTTP is accepted only for loopback endpoints; other endpoints
// must use HTTPS.
type Client struct {
	endpoint *url.URL
	token    string
	http     *http.Client
}

// NewClient creates a sidecar client. A nil HTTP client uses a client with a
// 30-second timeout. Redirects are not followed so the bearer token cannot be
// forwarded to another endpoint.
func NewClient(endpoint, bearerToken string, httpClient *http.Client) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil || parsed == nil {
		return nil, errors.New("snapshot API endpoint is invalid")
	}
	if parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, errors.New("snapshot API endpoint must be an absolute HTTPS URL")
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return nil, errors.New("snapshot API endpoint must use HTTPS except on loopback")
	}
	if strings.TrimSpace(bearerToken) == "" {
		return nil, errors.New("snapshot API bearer token is required")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: clientTimeout}
	}
	copyClient := *httpClient
	copyClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{endpoint: parsed, token: bearerToken, http: &copyClient}, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := netParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func netParseIP(host string) net.IP { return net.ParseIP(host) }

// CreateSnapshot creates a snapshot and returns its stable sidecar IDs.
func (c *Client) CreateSnapshot(ctx context.Context, partitionDate string) ([]string, error) {
	if !validPartitionDate(partitionDate) {
		return nil, errors.New("snapshot API create: invalid partition date")
	}
	var response snapshotsResponse
	err := c.jsonRequest(ctx, http.MethodPost, "/v1/snapshots", nil, map[string]string{"partition_date": partitionDate}, &response)
	if err != nil {
		return nil, fmt.Errorf("snapshot API create: %w", err)
	}
	if err := validateIDs(response.SnapshotIDs); err != nil {
		return nil, errors.New("snapshot API create: invalid response")
	}
	return response.SnapshotIDs, nil
}

// ListSnapshots returns stable snapshot IDs known to the sidecar.
func (c *Client) ListSnapshots(ctx context.Context) ([]string, error) {
	var response snapshotsResponse
	if err := c.jsonRequest(ctx, http.MethodGet, "/v1/snapshots", nil, nil, &response); err != nil {
		return nil, fmt.Errorf("snapshot API list: %w", err)
	}
	if err := validateIDs(response.SnapshotIDs); err != nil {
		return nil, errors.New("snapshot API list: invalid response")
	}
	return response.SnapshotIDs, nil
}

// DeleteSnapshot deletes the snapshot identified by snapshotID.
func (c *Client) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if !validRelativePath(snapshotID) {
		return errors.New("snapshot API delete: invalid snapshot ID")
	}
	resp, status, err := c.request(ctx, http.MethodDelete, "/v1/snapshots", url.Values{"snapshot_id": []string{snapshotID}}, nil)
	if err != nil {
		return fmt.Errorf("snapshot API delete: %w", err)
	}
	defer resp.Body.Close()
	if status != http.StatusNoContent && status != http.StatusOK {
		return fmt.Errorf("snapshot API delete: unexpected HTTP status %d", status)
	}
	return nil
}

// ListSnapshotFiles lists regular files in a snapshot.
func (c *Client) ListSnapshotFiles(ctx context.Context, snapshotID string) ([]archive.SnapshotFile, error) {
	if !validRelativePath(snapshotID) {
		return nil, errors.New("snapshot API list files: invalid snapshot ID")
	}
	var response filesResponse
	err := c.jsonRequest(ctx, http.MethodGet, "/v1/snapshot-files", url.Values{"snapshot_id": []string{snapshotID}}, nil, &response)
	if err != nil {
		return nil, fmt.Errorf("snapshot API list files: %w", err)
	}
	for _, file := range response.Files {
		if !validRelativePath(file.Path) || file.Size < 0 {
			return nil, errors.New("snapshot API list files: invalid response")
		}
	}
	files := make([]archive.SnapshotFile, len(response.Files))
	for i, file := range response.Files {
		files[i] = archive.SnapshotFile{Path: file.Path, Size: file.Size}
	}
	return files, nil
}

// OpenSnapshotFile returns a seekable reader whose reads are fetched in
// bounded HTTP ranges. Each range response is checked against the requested
// offset, total file size, and exact body length.
func (c *Client) OpenSnapshotFile(ctx context.Context, snapshotID, relativePath string) (io.ReadSeekCloser, error) {
	if !validRelativePath(snapshotID) || !validRelativePath(relativePath) {
		return nil, errors.New("snapshot API open file: invalid path")
	}
	files, err := c.ListSnapshotFiles(ctx, snapshotID)
	if err != nil {
		return nil, fmt.Errorf("snapshot API open file: %w", err)
	}
	var size int64 = -1
	for _, file := range files {
		if file.Path == relativePath {
			size = file.Size
			break
		}
	}
	if size < 0 {
		return nil, errors.New("snapshot API open file: file not found")
	}
	return &rangeReader{client: c, ctx: ctx, snapshotID: snapshotID, path: relativePath, size: size}, nil
}

func validateIDs(ids []string) error {
	for _, id := range ids {
		if len(id) > maxSnapshotIDSize || !validRelativePath(id) {
			return errors.New("invalid snapshot ID")
		}
	}
	return nil
}

func (c *Client) jsonRequest(ctx context.Context, method, route string, query url.Values, input any, output any) error {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return errors.New("encode request")
		}
		body = bytes.NewReader(encoded)
	}
	resp, err := c.do(ctx, method, route, query, body, "")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxJSONResponse+1))
	if err != nil || len(data) > maxJSONResponse {
		return errors.New("invalid response body")
	}
	if output != nil {
		if err := json.Unmarshal(data, output); err != nil {
			return errors.New("invalid response body")
		}
	}
	return nil
}

func (c *Client) request(ctx context.Context, method, route string, query url.Values, body io.Reader) (*http.Response, int, error) {
	resp, err := c.do(ctx, method, route, query, body, "")
	if err != nil {
		return nil, 0, err
	}
	return resp, resp.StatusCode, nil
}

func (c *Client) do(ctx context.Context, method, route string, query url.Values, body io.Reader, rangeValue string) (*http.Response, error) {
	u := *c.endpoint
	u.Path = strings.TrimRight(u.Path, "/") + route
	u.RawPath = ""
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, errors.New("build request")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if rangeValue != "" {
		req.Header.Set("Range", rangeValue)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, errors.New("request failed")
	}
	return resp, nil
}

type rangeReader struct {
	client     *Client
	ctx        context.Context
	snapshotID string
	path       string
	size       int64
	position   int64
	mu         sync.Mutex
	chunkStart int64
	chunk      []byte
	closed     bool
}

func (r *rangeReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, os.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r.position >= r.size {
		return 0, io.EOF
	}
	if r.position < r.chunkStart || r.position >= r.chunkStart+int64(len(r.chunk)) {
		if err := r.fetchChunk(); err != nil {
			return 0, err
		}
	}
	offset := r.position - r.chunkStart
	n := copy(p, r.chunk[offset:])
	r.position += int64(n)
	return n, nil
}

func (r *rangeReader) fetchChunk() error {
	start := (r.position / rangeChunkSize) * rangeChunkSize
	end := start + rangeChunkSize - 1
	if end >= r.size {
		end = r.size - 1
	}
	if r.size == 0 {
		return io.EOF
	}
	query := url.Values{"snapshot_id": []string{r.snapshotID}, "path": []string{r.path}}
	resp, err := r.client.do(r.ctx, http.MethodGet, "/v1/snapshot-file", query, nil, fmt.Sprintf("bytes=%d-%d", start, end))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("range request returned HTTP status %d", resp.StatusCode)
	}
	expected := end - start + 1
	gotStart, gotEnd, total, err := parseContentRange(resp.Header.Get("Content-Range"))
	if err != nil || gotStart != start || gotEnd != end || total != r.size {
		return errors.New("range response has invalid Content-Range")
	}
	if resp.ContentLength >= 0 && resp.ContentLength != expected {
		return errors.New("range response has invalid size")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, expected+1))
	if err != nil || int64(len(data)) != expected {
		return errors.New("range response has invalid size")
	}
	r.chunkStart, r.chunk = start, data
	return nil
}

func parseContentRange(value string) (int64, int64, int64, error) {
	if !strings.HasPrefix(value, "bytes ") {
		return 0, 0, 0, errors.New("invalid content range")
	}
	parts := strings.Split(strings.TrimPrefix(value, "bytes "), "/")
	if len(parts) != 2 {
		return 0, 0, 0, errors.New("invalid content range")
	}
	positions := strings.Split(parts[0], "-")
	if len(positions) != 2 {
		return 0, 0, 0, errors.New("invalid content range")
	}
	start, e1 := strconv.ParseInt(positions[0], 10, 64)
	end, e2 := strconv.ParseInt(positions[1], 10, 64)
	total, e3 := strconv.ParseInt(parts[1], 10, 64)
	if e1 != nil || e2 != nil || e3 != nil || start < 0 || end < start || total <= end {
		return 0, 0, 0, errors.New("invalid content range")
	}
	return start, end, total, nil
}

func (r *rangeReader) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return r.position, os.ErrClosed
	}
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.position + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return r.position, errors.New("invalid seek whence")
	}
	if next < 0 {
		return r.position, errors.New("negative seek position")
	}
	r.position = next
	return next, nil
}

func (r *rangeReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	r.chunk = nil
	return nil
}

var _ archive.SnapshotSource = (*Client)(nil)
