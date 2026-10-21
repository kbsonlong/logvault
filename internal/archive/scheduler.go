package archive

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrPreferredSourceHealthy indicates that a standby worker intentionally
// skipped a partition because its preferred source is healthy.
var ErrPreferredSourceHealthy = errors.New("preferred archive source is healthy")

// PartitionArchiver archives one UTC date partition.
type PartitionArchiver interface {
	Archive(ctx context.Context, partitionDate string) (State, error)
}

// Scheduler scans eligible UTC partitions and retries failed work. It does
// not choose or compare VictoriaLogs sources; the configured Archiver remains
// responsible for verifying the selected source against its completeness
// ledger before committing.
type Scheduler struct {
	Archiver      PartitionArchiver
	StartDate     string
	RunAt         time.Duration
	RetryAttempts int
	RetryBase     time.Duration
	RetryMax      time.Duration
	Clock         func() time.Time
	Sleep         func(context.Context, time.Duration) error
	OnFailure     func(partitionDate string, attempt int)
	Metrics       *SchedulerMetrics
}

// Run performs a catch-up sweep immediately, then starts one sweep each day
// at RunAt UTC. A retry that still fails is reported through OnFailure and is
// retried by the next sweep; processing then continues with the next date.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	for {
		_ = s.RunOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		delay := nextRun(s.now(), s.RunAt).Sub(s.now())
		if err := s.sleep(ctx, delay); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// RunOnce scans all dates whose partition end is at least 48 hours old.
// Already committed partitions and intentional standby skips are successful.
func (s *Scheduler) RunOnce(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	start, _ := time.Parse("20060102", s.StartDate)
	// A UTC date partition ending at midnight becomes eligible after its end
	// plus the 48-hour late-arrival window.
	eligibleThrough := s.now().Add(-48 * time.Hour).UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	if eligibleThrough.Before(start) {
		return nil
	}
	var failures []error
	for date := start; !date.After(eligibleThrough); date = date.AddDate(0, 0, 1) {
		partitionDate := date.Format("20060102")
		if err := s.archiveWithRetry(ctx, partitionDate); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("partition %s failed after retries", partitionDate))
		}
	}
	return errors.Join(failures...)
}

func (s *Scheduler) archiveWithRetry(ctx context.Context, partitionDate string) error {
	if s.Metrics != nil {
		s.Metrics.BeginPartition(partitionDate)
		defer s.Metrics.EndPartition()
	}
	for attempt := 1; attempt <= s.RetryAttempts; attempt++ {
		_, err := s.Archiver.Archive(ctx, partitionDate)
		result := schedulerAttemptFailure
		succeeded := err == nil || errors.Is(err, ErrAlreadyCommitted) || errors.Is(err, ErrPreferredSourceHealthy)
		if err == nil {
			result = schedulerAttemptSuccess
		} else if succeeded {
			result = schedulerAttemptSkip
		}
		if s.Metrics != nil {
			s.Metrics.RecordAttempt(result, s.now())
		}
		if succeeded {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrNeedsReconciliation) {
			if s.OnFailure != nil {
				s.OnFailure(partitionDate, attempt)
			}
			return err
		}
		if attempt == s.RetryAttempts {
			if s.OnFailure != nil {
				s.OnFailure(partitionDate, attempt)
			}
			return err
		}
		delay := s.RetryBase
		for n := 1; n < attempt && delay < s.RetryMax; n++ {
			if delay > s.RetryMax/2 {
				delay = s.RetryMax
				break
			}
			delay *= 2
		}
		if delay > s.RetryMax {
			delay = s.RetryMax
		}
		if err := s.sleep(ctx, delay); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) validate() error {
	if s.Archiver == nil {
		return errors.New("partition archiver is required")
	}
	if !validDate(s.StartDate) {
		return errors.New("scheduler start date must be a valid UTC YYYYMMDD date")
	}
	if s.RunAt < 0 || s.RunAt >= 24*time.Hour {
		return errors.New("scheduler UTC run time must be within a day")
	}
	if s.RetryAttempts < 1 || s.RetryBase <= 0 || s.RetryMax < s.RetryBase {
		return errors.New("scheduler retry attempts and backoff must be positive and ordered")
	}
	return nil
}

func (s *Scheduler) now() time.Time {
	if s.Clock != nil {
		return s.Clock().UTC()
	}
	return time.Now().UTC()
}

func (s *Scheduler) sleep(ctx context.Context, duration time.Duration) error {
	if s.Sleep != nil {
		return s.Sleep(ctx, duration)
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func nextRun(now time.Time, runAt time.Duration) time.Time {
	utc := now.UTC()
	next := time.Date(utc.Year(), utc.Month(), utc.Day(), 0, 0, 0, 0, time.UTC).Add(runAt)
	if !next.After(utc) {
		next = next.AddDate(0, 0, 1)
	}
	return next
}

func validDate(value string) bool {
	parsed, err := time.Parse("20060102", value)
	return err == nil && parsed.Format("20060102") == value
}
