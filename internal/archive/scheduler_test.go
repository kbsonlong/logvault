package archive

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestSchedulerRunOnceUses48HourUTCWindowAndSkipsCommitted(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261016": {ErrAlreadyCommitted},
	}}
	scheduler := testScheduler(archiver, "20261016", time.Date(2026, 10, 21, 11, 0, 0, 0, time.UTC))
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"20261016", "20261017", "20261018"}
	if !reflect.DeepEqual(archiver.dates, want) {
		t.Fatalf("dates = %v, want %v", archiver.dates, want)
	}
}

func TestSchedulerTreatsHealthyPreferredSourceAsSuccessfulSkip(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {ErrPreferredSourceHealthy},
	}}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC))
	scheduler.RetryAttempts = 3
	var failures int
	scheduler.OnFailure = func(string, int) { failures++ }
	scheduler.Sleep = func(context.Context, time.Duration) error { t.Fatal("skip must not retry"); return nil }
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatalf("healthy preferred source skip failed the sweep: %v", err)
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261019"}) || failures != 0 {
		t.Fatalf("skip behavior: calls=%v failure alerts=%d", archiver.dates, failures)
	}
}

func TestSchedulerAlertsImmediatelyForReconciliation(t *testing.T) {
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {ErrNeedsReconciliation},
	}}
	scheduler := testScheduler(archiver, "20261018", time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	scheduler.RetryAttempts = 3
	var failures int
	scheduler.OnFailure = func(date string, attempts int) {
		if date != "20261018" || attempts != 1 {
			t.Fatalf("unexpected reconciliation alert: date=%s attempts=%d", date, attempts)
		}
		failures++
	}
	scheduler.Sleep = func(context.Context, time.Duration) error { t.Fatal("reconciliation must not retry"); return nil }
	if err := scheduler.RunOnce(context.Background()); err == nil {
		t.Fatal("reconciliation state did not fail the sweep")
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018"}) || failures != 1 {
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
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261018", "20261018"}) {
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
	scheduler.OnFailure = func(date string, attempt int) {
		if attempt != 3 {
			t.Errorf("failure attempt = %d, want 3", attempt)
		}
		failed = append(failed, date)
	}
	if err := scheduler.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce succeeded despite an exhausted partition")
	}
	if !reflect.DeepEqual(archiver.dates, []string{"20261018", "20261018", "20261018", "20261019"}) {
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
	if !reflect.DeepEqual(archiver.dates, []string{"20261018"}) {
		t.Fatalf("startup catch-up dates = %v, want [20261018]", archiver.dates)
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
		return State{Status: StatusCommitted}, nil
	}
	err := queued[0]
	a.errorsByDate[date] = queued[1:]
	return State{}, err
}
