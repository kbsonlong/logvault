package archivecmd

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"logvault/internal/archive"
	"logvault/internal/kubelease"
)

const archiveLeaderLeaseID = "logvault-archive-leader"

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
		client: &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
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

// runLeaderScheduler elects one healthy, local archive process. The winner
// runs the ordinary scheduler in this process and releases the lease when its
// local VictoriaLogs endpoint or lease becomes unhealthy.
func runLeaderScheduler(ctx context.Context, leases *kubelease.Manager, health *victoriaLogsHealthProbe, scheduler *archive.Scheduler, leaseID, metricsAddr string) error {
	if leases == nil || health == nil || scheduler == nil {
		return errors.New("archive leader dependencies are required")
	}
	if strings.TrimSpace(leaseID) == "" {
		leaseID = archiveLeaderLeaseID
	}
	for ctx.Err() == nil {
		if !health.Healthy(ctx) {
			log.Printf("logvault archive: local VictoriaLogs is unhealthy; waiting before leader election")
			if !waitContext(ctx, 2*time.Second) {
				return nil
			}
			continue
		}

		lease, err := leases.Acquire(ctx, leaseID)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("logvault archive: WARN acquire leader Lease failed; retrying")
			if !waitContext(ctx, 2*time.Second) {
				return nil
			}
			continue
		}
		if !health.Healthy(ctx) {
			log.Printf("logvault archive: local VictoriaLogs became unhealthy after election; releasing leader Lease")
			_ = lease.Release(context.Background())
			if !waitContext(ctx, 2*time.Second) {
				return nil
			}
			continue
		}

		log.Printf("logvault archive: acquired leader Lease; starting local schedule")
		leaderCtx, cancelLeader := context.WithCancel(lease.Context())
		runDone := make(chan error, 1)
		go func() { runDone <- runScheduler(leaderCtx, scheduler, metricsAddr) }()
		ticker := time.NewTicker(2 * time.Second)
		var runErr error
		running := true
		runExited := false
		for running {
			select {
			case <-ctx.Done():
				running = false
			case <-lease.Context().Done():
				log.Printf("logvault archive: lost leader Lease; stopping local schedule")
				running = false
			case runErr = <-runDone:
				runExited = true
				running = false
			case <-ticker.C:
				if !health.Healthy(leaderCtx) {
					log.Printf("logvault archive: WARN local VictoriaLogs is unhealthy; stopping schedule and releasing leader Lease")
					running = false
				}
			}
		}
		ticker.Stop()
		cancelLeader()
		if !runExited {
			select {
			case runErr = <-runDone:
			case <-time.After(10 * time.Second):
				return errors.New("archive scheduler did not stop after leadership ended")
			}
		}
		if err := lease.Release(context.Background()); err != nil {
			log.Printf("logvault archive: WARN release leader Lease failed")
		}
		if ctx.Err() != nil {
			return nil
		}
		if runErr != nil {
			log.Printf("logvault archive: WARN leader scheduler stopped: %v", runErr)
			return runErr
		}
		if !waitContext(ctx, 2*time.Second) {
			return nil
		}
	}
	return nil
}

func waitContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
