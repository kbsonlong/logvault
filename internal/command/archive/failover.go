package archivecmd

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

// standbyArchiver always archives from the process-local source. It skips a
// partition while the preferred worker is healthy and only invokes the local
// Service after that worker becomes unavailable.
type standbyArchiver struct {
	local            archive.PartitionArchiver
	preferredHealthy func(context.Context) bool
}

// standbyLeaseManager rechecks the preferred source after acquiring the
// partition lease. This closes the race where A recovers while B is waiting
// for the lease.
type standbyLeaseManager struct {
	leases           archive.LeaseManager
	preferredHealthy func(context.Context) bool
}

func (m standbyLeaseManager) Acquire(ctx context.Context, partitionID string) (archive.ArchiveLease, error) {
	lease, err := m.leases.Acquire(ctx, partitionID)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		if releaseErr := lease.Release(context.Background()); releaseErr != nil {
			return nil, errors.Join(err, releaseErr)
		}
		return nil, err
	}
	healthy := m.preferredHealthy != nil && m.preferredHealthy(ctx)
	if err := ctx.Err(); err != nil {
		if releaseErr := lease.Release(context.Background()); releaseErr != nil {
			return nil, errors.Join(err, releaseErr)
		}
		return nil, err
	}
	if healthy {
		if err := lease.Release(context.Background()); err != nil {
			return nil, fmt.Errorf("release standby lease after preferred source recovered: %w", err)
		}
		return nil, archive.ErrPreferredSourceHealthy
	}
	return lease, nil
}

func (a standbyArchiver) Archive(ctx context.Context, partitionDate string) (archive.State, error) {
	if err := ctx.Err(); err != nil {
		return archive.State{}, err
	}
	if a.preferredHealthy != nil && a.preferredHealthy(ctx) {
		if err := ctx.Err(); err != nil {
			return archive.State{}, err
		}
		return archive.State{}, archive.ErrPreferredSourceHealthy
	}
	if err := ctx.Err(); err != nil {
		return archive.State{}, err
	}
	if a.local == nil {
		return archive.State{}, errors.New("standby local archiver is required")
	}
	return a.local.Archive(ctx, partitionDate)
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
