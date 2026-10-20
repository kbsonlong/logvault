// Package ledgerhttp adapts a completeness ledger's HTTP API to archive's
// CompletenessVerifier interface.
package ledgerhttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"logvault/internal/archive"
)

const (
	defaultTimeout   = 15 * time.Second
	maxResponseBytes = 1 << 20
)

// Config configures the completeness ledger API.
type Config struct {
	Endpoint    string
	BearerToken string
	HTTPClient  *http.Client
}

// Verifier calls the ledger proof endpoint and validates that its response is
// bound to the requested partition and source.
type Verifier struct {
	endpoint *url.URL
	token    string
	http     *http.Client
}

// NewVerifier constructs an HTTP verifier. HTTPS is required except for
// loopback endpoints intended for local development. The HTTP client is copied
// so the verifier can safely prevent redirects from forwarding bearer tokens.
func NewVerifier(config Config) (*Verifier, error) {
	endpointValue := strings.TrimSpace(config.Endpoint)
	if strings.ContainsAny(endpointValue, "?#") {
		return nil, errors.New("completeness ledger endpoint must not include query or fragment")
	}
	if strings.ContainsAny(config.BearerToken, "\r\n") {
		return nil, errors.New("completeness ledger bearer token contains invalid header characters")
	}
	endpoint, err := url.Parse(endpointValue)
	if err != nil {
		return nil, errors.New("invalid completeness ledger endpoint")
	}
	if endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, errors.New("completeness ledger endpoint must not include credentials, query, or fragment")
	}
	if endpoint.Scheme != "https" && !(endpoint.Scheme == "http" && isLoopback(endpoint.Hostname())) {
		return nil, errors.New("completeness ledger endpoint must use HTTPS (HTTP is allowed only on loopback)")
	}
	if endpoint.Opaque != "" {
		return nil, errors.New("completeness ledger endpoint must be hierarchical")
	}
	if config.HTTPClient == nil {
		config.HTTPClient = &http.Client{Timeout: defaultTimeout}
	}
	httpClient := *config.HTTPClient
	httpClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Verifier{endpoint: endpoint, token: config.BearerToken, http: &httpClient}, nil
}

// Verify retrieves a ledger proof for the requested UTC partition and source.
func (v *Verifier) Verify(ctx context.Context, partitionDate, sourceInstance string) (archive.CompletenessProof, error) {
	if !validPartitionDate(partitionDate) {
		return archive.CompletenessProof{}, errors.New("partition date must be a valid UTC YYYYMMDD date")
	}
	if strings.TrimSpace(sourceInstance) == "" {
		return archive.CompletenessProof{}, errors.New("source instance is required")
	}

	requestURL := *v.endpoint
	basePath := strings.TrimRight(requestURL.EscapedPath(), "/")
	escapedPath := basePath + "/v1/partitions/" + url.PathEscape(partitionDate) + "/sources/" + url.PathEscape(sourceInstance) + "/proof"
	decodedPath, err := url.PathUnescape(escapedPath)
	if err != nil {
		return archive.CompletenessProof{}, errors.New("invalid completeness ledger request path")
	}
	requestURL.Path = decodedPath
	requestURL.RawPath = escapedPath

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), nil)
	if err != nil {
		return archive.CompletenessProof{}, errors.New("build completeness ledger request")
	}
	request.Header.Set("Accept", "application/json")
	if v.token != "" {
		request.Header.Set("Authorization", "Bearer "+v.token)
	}
	response, err := v.http.Do(request)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return archive.CompletenessProof{}, fmt.Errorf("completeness ledger request: %w", ctxErr)
		}
		// The underlying net/http error includes the URL. Keep it out of the
		// returned error because credentials and source identifiers are sensitive.
		return archive.CompletenessProof{}, errors.New("completeness ledger request failed")
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return archive.CompletenessProof{}, fmt.Errorf("completeness ledger returned HTTP status %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return archive.CompletenessProof{}, errors.New("read completeness ledger response")
	}
	if len(body) > maxResponseBytes {
		return archive.CompletenessProof{}, fmt.Errorf("completeness ledger response exceeds %d bytes", maxResponseBytes)
	}
	return decodeProof(body, partitionDate, sourceInstance)
}

type proofResponse struct {
	SchemaVersion  int     `json:"schema_version"`
	PartitionDate  string  `json:"partition_date"`
	SourceInstance string  `json:"source_instance"`
	LedgerRef      string  `json:"ledger_ref"`
	Verified       *bool   `json:"verified"`
	LateDataRef    *string `json:"late_data_ref,omitempty"`
}

func decodeProof(body []byte, partitionDate, sourceInstance string) (archive.CompletenessProof, error) {
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	decoder.DisallowUnknownFields()
	var response proofResponse
	if err := decoder.Decode(&response); err != nil {
		return archive.CompletenessProof{}, errors.New("decode completeness ledger proof")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return archive.CompletenessProof{}, errors.New("completeness ledger response must contain one JSON object")
	}
	if response.SchemaVersion != 1 {
		return archive.CompletenessProof{}, fmt.Errorf("unsupported completeness proof schema version %d", response.SchemaVersion)
	}
	if response.PartitionDate != partitionDate || response.SourceInstance != sourceInstance {
		return archive.CompletenessProof{}, errors.New("completeness ledger proof does not match the requested partition and source")
	}
	if strings.TrimSpace(response.LedgerRef) == "" {
		return archive.CompletenessProof{}, errors.New("completeness ledger proof is missing ledger_ref")
	}
	if response.Verified == nil {
		return archive.CompletenessProof{}, errors.New("completeness ledger proof is missing verified")
	}
	proof := archive.CompletenessProof{LedgerRef: response.LedgerRef, Verified: *response.Verified}
	if response.LateDataRef != nil {
		proof.LateDataRef = *response.LateDataRef
	}
	return proof, nil
}

func validPartitionDate(value string) bool {
	if len(value) != 8 {
		return false
	}
	parsed, err := time.Parse("20060102", value)
	return err == nil && parsed.UTC().Format("20060102") == value
}

func isLoopback(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
