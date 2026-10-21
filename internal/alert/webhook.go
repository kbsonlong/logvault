// Package alert sends minimal operational alerts for archive scheduling.
package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const requestTimeout = 5 * time.Second

// FailureEvent contains only stable, non-sensitive scheduler metadata.
type FailureEvent struct {
	Event         string `json:"event"`
	PartitionDate string `json:"partition_date"`
	Attempts      int    `json:"attempts"`
}

// Webhook posts archive retry exhaustion events to a configured endpoint.
type Webhook struct {
	endpoint string
	token    string
	client   *http.Client
}

// Config configures the optional webhook notifier. HTTPClient is intended for
// custom transports and tests; the notifier always applies its own timeout and
// redirect policy.
type Config struct {
	Endpoint    string
	BearerToken string
	HTTPClient  *http.Client
}

// NewWebhook validates the endpoint and creates a bounded, redirect-blocking
// notifier. HTTPS is required except for explicit loopback HTTP endpoints.
func NewWebhook(cfg Config) (*Webhook, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	parsed, err := url.Parse(endpoint)
	if err != nil || !validEndpoint(parsed) {
		return nil, errors.New("invalid alert webhook endpoint")
	}
	token := strings.TrimSpace(cfg.BearerToken)
	if strings.ContainsAny(token, "\r\n") {
		return nil, errors.New("invalid alert webhook token")
	}
	client := &http.Client{Timeout: requestTimeout}
	if cfg.HTTPClient != nil {
		*client = *cfg.HTTPClient
		if client.Timeout <= 0 || client.Timeout > requestTimeout {
			client.Timeout = requestTimeout
		}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Webhook{endpoint: parsed.String(), token: token, client: client}, nil
}

// NotifyFailure sends a sanitized event. Errors intentionally omit URLs,
// response bodies, transport details, and credentials.
func (w *Webhook) NotifyFailure(ctx context.Context, event FailureEvent) error {
	if w == nil || w.client == nil {
		return errors.New("alert webhook is unavailable")
	}
	if !validPartitionDate(event.PartitionDate) || event.Attempts < 1 {
		return errors.New("invalid alert event")
	}
	event.Event = "archive_partition_retry_exhausted"
	body, err := json.Marshal(event)
	if err != nil {
		return errors.New("encode alert event")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.endpoint, bytes.NewReader(body))
	if err != nil {
		return errors.New("create alert request")
	}
	req.Header.Set("Content-Type", "application/json")
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return errors.New("alert webhook request canceled or timed out")
		}
		return errors.New("alert webhook request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("alert webhook returned HTTP status %d", resp.StatusCode)
	}
	return nil
}

func validEndpoint(u *url.URL) bool {
	if u == nil || u.Opaque != "" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return true
	case "http":
		host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
		if host == "localhost" {
			return true
		}
		ip := net.ParseIP(host)
		return ip != nil && ip.IsLoopback()
	default:
		return false
	}
}

func validPartitionDate(value string) bool {
	parsed, err := time.Parse("20060102", value)
	return err == nil && parsed.Format("20060102") == value
}
