package archive

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSchedulerRunOnceArchivesThroughPreviousUTCDateAndSkipsCommitted(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261016": {ErrAlreadyCommitted},
	}}
	scheduler := testScheduler(archiver, "20261016", time.Date(2026, 10, 21, 11, 0, 0, 0, time.UTC))
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"20261016", "20261017", "20261018", "20261019", "20261020"}
	if !reflect.DeepEqual(archiver.dates, want) {
		t.Fatalf("dates = %v, want %v", archiver.dates, want)
	}
}

func TestSchedulerReportsCompletedPartitionState(t *testing.T) {
	archiver := &schedulerTestArchiver{}
	scheduler := testScheduler(archiver, "20261020", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	var completedDate string
	var completed State
	scheduler.OnPartitionComplete = func(date string, state State) {
		completedDate = date
		completed = state
	}
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if completedDate != "20261020" || completed.Status != StatusCommitted || completed.CommittedGeneration != 1 || completed.Committed == nil {
		t.Fatalf("completion callback = date %q, state %+v", completedDate, completed)
	}
}

func TestSchedulerAlertsImmediatelyForReconciliation(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {ErrNeedsReconciliation},
	}}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	scheduler.RetryAttempts = 3
	var failures int
	scheduler.OnFailure = func(date string, attempts int, err error) {
		if date != "20261018" || attempts != 1 {
			t.Fatalf("unexpected reconciliation alert: date=%s attempts=%d", date, attempts)
		}
		if !errors.Is(err, ErrNeedsReconciliation) {
			t.Fatalf("reconciliation error = %v, want %v", err, ErrNeedsReconciliation)
		}
		failures++
	}
	scheduler.Sleep = func(context.Context, time.Duration) error { t.Fatal("reconciliation must not retry"); return nil }
	if err := scheduler.RunOnce(context.Background()); err == nil {
		t.Fatal("reconciliation state did not fail the sweep")
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261019", "20261020"}) || failures != 1 {
		t.Fatalf("reconciliation was retried or not alerted: calls=%v failures=%d", archiver.dates, failures)
	}
}

func TestSchedulerRunOnceRetriesWithExponentialBackoff(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {errors.New("temporary"), errors.New("temporary")},
	}}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	var delays []time.Duration
	scheduler.Sleep = func(_ context.Context, delay time.Duration) error {
		delays = append(delays, delay)
		return nil
	}
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(delays, []time.Duration{time.Second, 2 * time.Second}) {
		t.Fatalf("retry delays = %v, want [1s 2s]", delays)
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261018", "20261018", "20261019", "20261020"}) {
		t.Fatalf("archive attempts = %v, want three attempts for the same partition", archiver.dates)
	}
}

func TestSchedulerContinuesAfterPartitionExhaustsRetries(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {errors.New("temporary"), errors.New("temporary"), errors.New("temporary")},
	}}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC))
	scheduler.RetryAttempts = 3
	scheduler.Sleep = func(context.Context, time.Duration) error { return nil }
	var failed []string
	scheduler.OnFailure = func(date string, attempt int, err error) {
		if attempt != 3 {
			t.Errorf("failure attempt = %d, want 3", attempt)
		}
		if err == nil || err.Error() != "temporary" {
			t.Errorf("failure error = %v, want temporary", err)
		}
		failed = append(failed, date)
	}
	if err := scheduler.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce succeeded despite an exhausted partition")
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261018", "20261018", "20261019", "20261020", "20261021"}) {
		t.Fatalf("archive calls = %v, want failed date retries followed by the next date", archiver.dates)
	}
	if !reflect.DeepEqual(failed, []string{"20261018"}) {
		t.Fatalf("failed partitions = %v, want [20261018]", failed)
	}
}

func TestSchedulerNextRunIsNextUTCWallClockOccurrence(t *testing.T) {
	utc := time.UTC
	date := time.Date(2026, 10, 21, 1, 0, 0, 0, utc)
	if got, want := nextRun(date, 2*time.Hour), time.Date(2026, 10, 21, 2, 0, 0, 0, utc); !got.Equal(want) {
		t.Fatalf("nextRun before schedule = %s, want %s", got, want)
	}
	date = time.Date(2026, 10, 21, 2, 0, 0, 0, utc)
	if got, want := nextRun(date, 2*time.Hour), time.Date(2026, 10, 22, 2, 0, 0, 0, utc); !got.Equal(want) {
		t.Fatalf("nextRun at schedule = %s, want %s", got, want)
	}
}

func TestSchedulerRunCatchesUpThenStopsOnContextCancellation(t *testing.T) {
	archiver := &schedulerTestArchiver{}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithCancel(context.Background())
	scheduler.Sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	if err := scheduler.Run(ctx); err != nil {
		t.Fatalf("Run returned on graceful cancellation: %v", err)
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261019", "20261020"}) {
		t.Fatalf("startup catch-up dates = %v, want [20261018 20261019 20261020]", archiver.dates)
	}
}

func TestSchedulerUsesPreviousUTCDateAtMidnightRegardlessOfClockLocation(t *testing.T) {
	archiver := &schedulerTestArchiver{}
	// This is 2026-10-21 00:15 UTC, represented in a +08:00 location.
	now := time.Date(2026, 10, 21, 8, 15, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	scheduler := testScheduler(archiver, "20261018", now)
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"20261018", "20261019", "20261020"}
	if !reflect.DeepEqual(archiver.dates, want) {
		t.Fatalf("dates = %v, want previous UTC date boundary %v", archiver.dates, want)
	}
}

func TestSchedulerWarnsAndSetsMetricWhenRunCrossesReferenceTimezoneDate(t *testing.T) {
	archiver := &schedulerTestArchiver{}
	metrics := &SchedulerMetrics{}
	scheduler := testScheduler(archiver, "20261022", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	scheduler.RunAt = 18 * time.Hour
	scheduler.ScheduleLocation = time.FixedZone("UTC+8", 8*60*60)
	scheduler.Metrics = metrics
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var warnings int
	scheduler.OnScheduleWarning = func(utcRun, referenceRun time.Time) {
		warnings++
		if utcRun.Format("20060102") != "20261021" || referenceRun.Format("20060102") != "20261022" {
			t.Errorf("unexpected crossed run dates: utc=%s reference=%s", utcRun, referenceRun)
		}
	}
	scheduler.Sleep = func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}
	if err := scheduler.Run(ctx); err != nil {
		t.Fatalf("Run returned on graceful cancellation: %v", err)
	}
	if warnings != 1 {
		t.Fatalf("schedule warnings = %d, want 1", warnings)
	}
	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(response.Body.String(), "logvault_archive_schedule_utc_date_mismatch 1") {
		t.Fatalf("schedule mismatch metric missing: %s", response.Body.String())
	}
}

func testScheduler(archiver PartitionArchiver, startDate string, now time.Time) *Scheduler {
	return &Scheduler{
		Archiver: archiver, StartDate: startDate,
		RunAt: 2 * time.Hour, RetryAttempts: 3,
		RetryBase: time.Second, RetryMax: 4 * time.Second,
		Clock: func() time.Time { return now },
	}
}

type schedulerTestArchiver struct {
	dates        []string
	errorsByDate map[string][]error
}

func (a *schedulerTestArchiver) Archive(_ context.Context, date string) (State, error) {
	a.dates = append(a.dates, date)
	queued := a.errorsByDate[date]
	if len(queued) == 0 {
		return State{Status: StatusCommitted, CommittedGeneration: 1, Committed: &CommitRef{AttemptID: "test-attempt"}}, nil
	}
	err := queued[0]
	a.errorsByDate[date] = queued[1:]
	if errors.Is(err, ErrAlreadyCommitted) {
		return State{Status: StatusCommitted, CommittedGeneration: 1, Committed: &CommitRef{AttemptID: "existing"}}, err
	}
	return State{}, err
}
