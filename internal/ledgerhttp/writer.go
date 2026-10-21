package ledgerhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"logvault/internal/ledger"
)

// WriterConfig configures an authenticated client for the ledger's write API.
type WriterConfig struct {
	Endpoint          string
	WriterBearerToken string
	HTTPClient        *http.Client
}

// Writer sends receipts and seals to the completeness ledger.
type Writer struct {
	endpoint *url.URL
	token    string
	http     *http.Client
}

// NewWriter constructs a client for the ledger write API. HTTPS is required
// except for loopback endpoints intended for local development. The client is
// copied so redirect handling and timeout limits do not mutate caller state.
func NewWriter(config WriterConfig) (*Writer, error) {
	endpointValue := strings.TrimSpace(config.Endpoint)
	if strings.ContainsAny(endpointValue, "?#") {
		return nil, errors.New("ledger writer endpoint must not include query or fragment")
	}
	if len(config.WriterBearerToken) < 32 || strings.ContainsAny(config.WriterBearerToken, "\r\n") {
		return nil, errors.New("ledger writer bearer token must contain at least 32 bytes and no header breaks")
	}
	endpoint, err := url.Parse(endpointValue)
	if err != nil {
		return nil, errors.New("invalid ledger writer endpoint")
	}
	if endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, errors.New("ledger writer endpoint must not include credentials, query, or fragment")
	}
	if endpoint.Scheme != "https" && !(endpoint.Scheme == "http" && isLoopback(endpoint.Hostname())) {
		return nil, errors.New("ledger writer endpoint must use HTTPS (HTTP is allowed only on loopback)")
	}
	if endpoint.Opaque != "" {
		return nil, errors.New("ledger writer endpoint must be hierarchical")
	}
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{}
	}
	httpClient := *config.HTTPClient
	if httpClient.Timeout <= 0 || httpClient.Timeout > defaultTimeout {
		httpClient.Timeout = defaultTimeout
	}
	httpClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Writer{endpoint: endpoint, token: config.WriterBearerToken, http: &httpClient}, nil
}

// RecordReceipt posts one receipt to /v1/receipts.
func (w *Writer) RecordReceipt(ctx context.Context, receipt ledger.Receipt) error {
	return w.postJSON(ctx, "record receipt", []string{"v1", "receipts"}, receipt)
}

// Seal posts one seal to the ledger's partition/target seal route.
// The API assigns sealed_by from its trusted writer configuration, so the
// request body contains only the sequence boundary accepted by that route.
func (w *Writer) Seal(ctx context.Context, seal ledger.Seal) error {
	body := struct {
		FirstSequence uint64 `json:"first_sequence"`
		LastSequence  uint64 `json:"last_sequence"`
	}{FirstSequence: seal.FirstSequence, LastSequence: seal.LastSequence}
	return w.postJSON(ctx, "seal partition", []string{"v1", "partitions", seal.PartitionDate, "targets", seal.Target, "seal"}, body)
}

func (w *Writer) postJSON(ctx context.Context, operation string, segments []string, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("ledger writer could not encode %s", operation)
	}
	if len(body) > ledger.MaxRequestBytes {
		return fmt.Errorf("ledger writer %s exceeds %d bytes", operation, ledger.MaxRequestBytes)
	}
	requestURL, err := w.requestURL(segments)
	if err != nil {
		return errors.New("ledger writer request path is invalid")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("ledger writer could not build %s request", operation)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+w.token)
	response, err := w.http.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("ledger writer %s: %w", operation, ctxErr)
		}
		// net/http errors include the request URL. Never return them because the
		// URL, authorization header, or request fields may contain sensitive data.
		return fmt.Errorf("ledger writer %s request failed", operation)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("ledger writer %s returned HTTP status %d", operation, response.StatusCode)
	}
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("ledger writer could not read %s response", operation)
	}
	if len(responseBody) > maxResponseBytes {
		return fmt.Errorf("ledger writer %s response exceeds %d bytes", operation, maxResponseBytes)
	}
	if len(responseBody) != 0 {
		return fmt.Errorf("ledger writer %s returned an unexpected response body", operation)
	}
	return nil
}

func (w *Writer) requestURL(segments []string) (*url.URL, error) {
	requestURL := *w.endpoint
	basePath := strings.TrimRight(requestURL.EscapedPath(), "/")
	parts := make([]string, len(segments))
	for i, segment := range segments {
		parts[i] = url.PathEscape(segment)
	}
	escapedPath := basePath + "/" + strings.Join(parts, "/")
	decodedPath, err := url.PathUnescape(escapedPath)
	if err != nil {
		return nil, err
	}
	requestURL.Path = decodedPath
	requestURL.RawPath = escapedPath
	return &requestURL, nil
}
