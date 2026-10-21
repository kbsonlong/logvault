package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"logvault/internal/archive"
)

type preferredArchiver struct {
	primary        archive.PartitionArchiver
	secondary      archive.PartitionArchiver
	primaryHealthy func(context.Context) bool
}

func (a preferredArchiver) Archive(ctx context.Context, partitionDate string) (archive.State, error) {
	// Avoid switching a durable in-progress attempt away from B merely to learn
	// that A is still unavailable on every scheduler retry.
	if a.secondary != nil && a.primaryHealthy != nil && !a.primaryHealthy(ctx) {
		return a.secondary.Archive(ctx, partitionDate)
	}
	state, err := a.primary.Archive(ctx, partitionDate)
	if err == nil || errors.Is(err, archive.ErrAlreadyCommitted) || a.secondary == nil || a.primaryHealthy == nil {
		return state, err
	}
	if a.primaryHealthy(ctx) {
		return state, err
	}
	secondaryState, secondaryErr := a.secondary.Archive(ctx, partitionDate)
	if secondaryErr == nil || errors.Is(secondaryErr, archive.ErrAlreadyCommitted) {
		return secondaryState, secondaryErr
	}
	return secondaryState, errors.Join(
		fmt.Errorf("primary source archive failed: %w", err),
		fmt.Errorf("secondary source archive failed: %w", secondaryErr),
	)
}

type victoriaLogsHealthProbe struct {
	endpoint string
	client   *http.Client
}

func newVictoriaLogsHealthProbe(baseURL string, timeout time.Duration) (*victoriaLogsHealthProbe, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("invalid VictoriaLogs health endpoint")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/") + "/metrics"
	parsed.RawPath = ""
	if timeout <= 0 {
		return nil, errors.New("health check timeout must be positive")
	}
	return &victoriaLogsHealthProbe{
		endpoint: parsed.String(),
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (p *victoriaLogsHealthProbe) Healthy(ctx context.Context) bool {
	if p == nil || p.client == nil || p.endpoint == "" {
		return false
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.endpoint, nil)
	if err != nil {
		return false
	}
	response, err := p.client.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	return response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices
}
