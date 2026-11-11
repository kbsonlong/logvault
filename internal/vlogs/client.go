package vlogs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultTimeout   = 30 * time.Second
	maxResponseBytes = 1 << 20
	maxSnapshotPath  = 4096
)

// Client calls the VictoriaLogs partition snapshot management API.
// The base URL should point at a VictoriaLogs instance, including its port.
type Client struct {
	baseURL *url.URL
	root    string
	http    *http.Client
	authKey string
}

// NewClient constructs a snapshot API client. A nil HTTP client uses a client
// with a 30-second timeout. The auth key is sent as the API's authKey query
// parameter and is never included in returned errors.
func NewClient(baseURL string, httpClient *http.Client, authKey, snapshotRoot string) (*Client, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return nil, fmt.Errorf("parse VictoriaLogs base URL: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("VictoriaLogs base URL must be an absolute HTTP(S) URL")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("VictoriaLogs base URL must not include credentials, query, or fragment")
	}
	if strings.TrimSpace(snapshotRoot) == "" {
		return nil, errors.New("VictoriaLogs snapshot storage root is required")
	}
	root, err := filepath.Abs(snapshotRoot)
	if err != nil {
		return nil, errors.New("resolve VictoriaLogs snapshot storage root")
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("resolve VictoriaLogs snapshot storage root: %w", err)
	}
	rootInfo, err := os.Stat(root)
	if err != nil || !rootInfo.IsDir() {
		return nil, errors.New("VictoriaLogs snapshot storage root must be an existing directory")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultTimeout}
	}
	// Never let an API response redirect a request that carries authKey to a
	// different host, even if the caller supplied a permissive redirect policy.
	clientCopy := *httpClient
	clientCopy.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{baseURL: parsed, root: root, http: &clientCopy, authKey: authKey}, nil
}

// CreateSnapshot creates a snapshot for the UTC YYYYMMDD partition and returns
// the snapshot paths reported by VictoriaLogs.
func (c *Client) CreateSnapshot(ctx context.Context, partitionDate string) ([]string, error) {
	if _, err := time.Parse("20060102", partitionDate); err != nil || len(partitionDate) != 8 {
		return nil, fmt.Errorf("invalid partition date %q: expected UTC YYYYMMDD", partitionDate)
	}
	return c.getPaths(ctx, "create snapshot", "/internal/partition/snapshot/create", url.Values{
		"partition_prefix": []string{partitionDate},
	})
}

// ListSnapshots returns snapshot paths currently reported by VictoriaLogs.
func (c *Client) ListSnapshots(ctx context.Context) ([]string, error) {
	return c.getPaths(ctx, "list snapshots", "/internal/partition/snapshot/list", nil)
}

// ListPartitions returns the UTC day partitions currently active in VictoriaLogs.
func (c *Client) ListPartitions(ctx context.Context) ([]string, error) {
	body, err := c.request(ctx, "list partitions", "/internal/partition/list", nil, true)
	if err != nil {
		return nil, err
	}
	var partitions []string
	if err := json.Unmarshal(body, &partitions); err != nil {
		return nil, fmt.Errorf("VictoriaLogs list partitions: decode response: %w", err)
	}
	for _, partition := range partitions {
		if len(partition) != 8 {
			return nil, errors.New("VictoriaLogs list partitions: invalid partition date")
		}
		if _, err := time.Parse("20060102", partition); err != nil {
			return nil, errors.New("VictoriaLogs list partitions: invalid partition date")
		}
	}
	return partitions, nil
}

// DeleteSnapshot deletes a snapshot by the exact path returned by VictoriaLogs.
func (c *Client) DeleteSnapshot(ctx context.Context, snapshotPath string) error {
	exists, err := c.resolveSnapshotPath(snapshotPath)
	if err != nil {
		return fmt.Errorf("delete snapshot: %w", err)
	}
	if !exists {
		// VictoriaLogs may expire snapshots automatically. Treat an already
		// missing path as successfully cleaned up so archive state can converge.
		return nil
	}
	_, err = c.request(ctx, "delete snapshot", "/internal/partition/snapshot/delete", url.Values{
		"path": []string{snapshotPath},
	}, false)
	return err
}

func (c *Client) getPaths(ctx context.Context, operation, endpoint string, query url.Values) ([]string, error) {
	body, err := c.request(ctx, operation, endpoint, query, true)
	if err != nil {
		return nil, err
	}
	var paths []string
	if err := json.Unmarshal(body, &paths); err != nil {
		return nil, fmt.Errorf("VictoriaLogs %s: decode response: %w", operation, err)
	}
	for _, snapshotPath := range paths {
		if err := c.validateSnapshotPath(snapshotPath); err != nil {
			return nil, fmt.Errorf("VictoriaLogs %s: invalid snapshot path: %w", operation, err)
		}
	}
	return paths, nil
}

func (c *Client) request(ctx context.Context, operation, endpoint string, query url.Values, readBody bool) ([]byte, error) {
	requestURL := *c.baseURL
	requestURL.Path = strings.TrimRight(requestURL.Path, "/") + endpoint
	requestURL.RawPath = ""
	values := make(url.Values)
	for key, entries := range query {
		values[key] = append([]string(nil), entries...)
	}
	if c.authKey != "" {
		values.Set("authKey", c.authKey)
	}
	requestURL.RawQuery = values.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("VictoriaLogs %s: build request", operation)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		// Avoid formatting the underlying error: net/http errors can include the
		// request URL, which contains the authKey query parameter.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("VictoriaLogs %s: %w", operation, ctxErr)
		}
		return nil, fmt.Errorf("VictoriaLogs %s: request failed", operation)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("VictoriaLogs %s: unexpected HTTP status %d", operation, resp.StatusCode)
	}
	if !readBody {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("VictoriaLogs %s: read response", operation)
	}
	if len(body) > maxResponseBytes {
		return nil, fmt.Errorf("VictoriaLogs %s: response exceeds %d bytes", operation, maxResponseBytes)
	}
	return body, nil
}

func (c *Client) validateSnapshotPath(snapshotPath string) error {
	if err := c.validateSnapshotPathSyntax(snapshotPath); err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(snapshotPath)
	if err != nil {
		return errors.New("snapshot path does not resolve")
	}
	return c.validateResolvedPath(resolved, false)
}

// resolveSnapshotPath validates a path returned by VictoriaLogs and reports
// whether it still exists. For missing snapshots, it resolves the nearest
// existing ancestor to keep symlink escapes outside the storage root rejected.
func (c *Client) resolveSnapshotPath(snapshotPath string) (bool, error) {
	if err := c.validateSnapshotPathSyntax(snapshotPath); err != nil {
		return false, err
	}
	resolved, err := filepath.EvalSymlinks(snapshotPath)
	if err == nil {
		return true, c.validateResolvedPath(resolved, false)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return false, errors.New("resolve snapshot path")
	}
	ancestor := filepath.Dir(snapshotPath)
	for {
		resolvedAncestor, ancestorErr := filepath.EvalSymlinks(ancestor)
		if ancestorErr == nil {
			return false, c.validateResolvedPath(resolvedAncestor, true)
		}
		if !errors.Is(ancestorErr, os.ErrNotExist) {
			return false, errors.New("resolve snapshot path ancestor")
		}
		next := filepath.Dir(ancestor)
		if next == ancestor {
			return false, errors.New("snapshot path has no existing ancestor")
		}
		ancestor = next
	}
}

func (c *Client) validateSnapshotPathSyntax(snapshotPath string) error {
	if snapshotPath == "" || len(snapshotPath) > maxSnapshotPath {
		return errors.New("snapshot path is empty or too long")
	}
	if strings.ContainsAny(snapshotPath, "\\?#") {
		return errors.New("snapshot path contains a forbidden character")
	}
	for _, r := range snapshotPath {
		if r < 0x20 || r == 0x7f {
			return errors.New("snapshot path contains a control character")
		}
	}
	for _, segment := range strings.Split(filepath.ToSlash(snapshotPath), "/") {
		if segment == "." || segment == ".." {
			return errors.New("snapshot path contains a traversal segment")
		}
	}
	if !filepath.IsAbs(snapshotPath) || filepath.Clean(snapshotPath) != snapshotPath {
		return errors.New("snapshot path is not canonical")
	}
	return nil
}

func (c *Client) validateResolvedPath(resolved string, allowRoot bool) error {
	rel, err := filepath.Rel(c.root, resolved)
	if err != nil || (!allowRoot && rel == ".") || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return errors.New("snapshot path is outside the configured storage root")
	}
	return nil
}
