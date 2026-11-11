package archive

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// PartitionArchiver archives one UTC date partition.
type PartitionArchiver interface {
	Archive(ctx context.Context, partitionDate string) (State, error)
}

// PartitionLister returns the active UTC day partitions available from the
// source. It lets the scheduler distinguish a missing day from an archive
// failure.
type PartitionLister interface {
	ListPartitions(ctx context.Context) ([]string, error)
}

// Scheduler scans eligible UTC partitions and retries failed work. It does
// not choose or compare VictoriaLogs sources; the configured Archiver remains
// responsible for archiving from its local VictoriaLogs instance.
type Scheduler struct {
	Archiver             PartitionArchiver
	Partitions           PartitionLister
	StartDate            string
	RunAt                time.Duration
	ScheduleLocation     *time.Location
	RetryAttempts        int
	RetryBase            time.Duration
	RetryMax             time.Duration
	Clock                func() time.Time
	Sleep                func(context.Context, time.Duration) error
	OnFailure            func(partitionDate string, attempt int, err error)
	OnPartitionComplete  func(partitionDate string, state State)
	OnPartitionListError func(error)
	OnScheduleWarning    func(utcRun, referenceRun time.Time)
	Metrics              *SchedulerMetrics
}

// Run performs an archive sweep immediately, then starts one sweep each day
// at RunAt UTC. A retry that still fails is reported through OnFailure and is
// retried by the next sweep; processing then continues with the next date.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	previousCrossDate := false
	for {
		now := s.now()
		utcRun := nextRun(now, s.RunAt)
		referenceRun := utcRun.In(s.scheduleLocation())
		crossDate := utcRun.Format("20060102") != referenceRun.Format("20060102")
		if s.Metrics != nil {
			s.Metrics.SetScheduleUTCDateMismatch(crossDate)
		}
		if crossDate && !previousCrossDate && s.OnScheduleWarning != nil {
			s.OnScheduleWarning(utcRun, referenceRun)
		}
		previousCrossDate = crossDate
		_ = s.RunOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		delay := utcRun.Sub(now)
		if err := s.sleep(ctx, delay); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (s *Scheduler) scheduleLocation() *time.Location {
	if s.ScheduleLocation == nil {
		return time.UTC
	}
	return s.ScheduleLocation
}

// RunOnce archives active source partitions through yesterday (N-1). Without
// StartDate it processes only yesterday; setting StartDate explicitly enables
// a historical catch-up from that date. Missing calendar dates are skipped.
func (s *Scheduler) RunOnce(ctx context.Context) error {
	if err := s.validate(); err != nil {
		return err
	}
	// On UTC date N, archive through the previous UTC date (N-1). VictoriaLogs
	// names daily partitions by UTC date, so the scheduler uses that same
	// boundary regardless of the process host's local timezone.
	eligibleThrough := s.now().UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	start := eligibleThrough
	if s.StartDate != "" {
		start, _ = time.Parse("20060102", s.StartDate)
	}
	if eligibleThrough.Before(start) {
		return nil
	}
	var dates []string
	if s.Partitions != nil {
		available, err := s.Partitions.ListPartitions(ctx)
		if err != nil {
			if ctx.Err() == nil && s.OnPartitionListError != nil {
				s.OnPartitionListError(err)
			}
			return fmt.Errorf("list VictoriaLogs partitions: %w", err)
		}
		seen := make(map[string]struct{}, len(available))
		for _, value := range available {
			if !validDate(value) {
				return fmt.Errorf("VictoriaLogs returned invalid partition date %q", value)
			}
			partitionDate, _ := time.Parse("20060102", value)
			if partitionDate.Before(start) || partitionDate.After(eligibleThrough) {
				continue
			}
			if _, exists := seen[value]; exists {
				continue
			}
			seen[value] = struct{}{}
			dates = append(dates, value)
		}
		sort.Strings(dates)
	} else {
		for date := start; !date.After(eligibleThrough); date = date.AddDate(0, 0, 1) {
			dates = append(dates, date.Format("20060102"))
		}
	}
	var failures []error
	for _, partitionDate := range dates {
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
		state, err := s.Archiver.Archive(ctx, partitionDate)
		result := schedulerAttemptFailure
		succeeded := err == nil || errors.Is(err, ErrAlreadyCommitted)
		if err == nil {
			result = schedulerAttemptSuccess
		} else if succeeded {
			result = schedulerAttemptSkip
		}
		if s.Metrics != nil {
			s.Metrics.RecordAttempt(result, s.now())
		}
		if succeeded {
			if state.Status == StatusCommitted && s.OnPartitionComplete != nil {
				s.OnPartitionComplete(partitionDate, state)
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrNeedsReconciliation) {
			if s.OnFailure != nil {
				s.OnFailure(partitionDate, attempt, err)
			}
			return err
		}
		if attempt == s.RetryAttempts {
			if state.Status == StatusCommitted && s.OnPartitionComplete != nil {
				s.OnPartitionComplete(partitionDate, state)
			}
			if s.OnFailure != nil {
				s.OnFailure(partitionDate, attempt, err)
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
	if s.StartDate != "" && !validDate(s.StartDate) {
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
