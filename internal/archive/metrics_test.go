package archive

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSchedulerMetricsHandlerReportsAggregateState(t *testing.T) {
	metrics := &SchedulerMetrics{}
	activeDate := "20261018"
	metrics.BeginPartition(activeDate)
	metrics.RecordAttempt(schedulerAttemptFailure, time.Date(2026, 10, 21, 11, 0, 0, 0, time.UTC))
	metrics.RecordAttempt(schedulerAttemptSuccess, time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", response.Code)
	}
	if got := response.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", got)
	}
	body := response.Body.String()
	for _, want := range []string{
		`logvault_archive_attempts_total{result="success"} 1`,
		`logvault_archive_attempts_total{result="failure"} 1`,
		`logvault_archive_attempts_total{result="skip"} 0`,
		"logvault_archive_last_success_timestamp_seconds 1792584000.000000000",
		"logvault_archive_last_failure_timestamp_seconds 1792580400.000000000",
		"logvault_archive_active_partition_date 20261018",
		"logvault_archive_schedule_utc_date_mismatch 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics response missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "temporary") || strings.Contains(body, "bucket") || strings.Contains(body, "source") {
		t.Fatalf("metrics response includes non-aggregate or sensitive data:\n%s", body)
	}

	metrics.EndPartition()
	response = httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(response.Body.String(), "logvault_archive_active_partition_date 0") {
		t.Fatalf("idle metrics did not clear active partition: %s", response.Body.String())
	}
}

func TestSchedulerMetricsDoesNotTreatSkippedPartitionsAsArchiveSuccess(t *testing.T) {
	metrics := &SchedulerMetrics{}
	metrics.RecordAttempt(schedulerAttemptSkip, time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC))
	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := response.Body.String()
	for _, want := range []string{
		`logvault_archive_attempts_total{result="success"} 0`,
		`logvault_archive_attempts_total{result="failure"} 0`,
		`logvault_archive_attempts_total{result="skip"} 1`,
		"logvault_archive_last_success_timestamp_seconds 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics response missing %q:\n%s", want, body)
		}
	}
}

func TestSchedulerMetricsTracksEachRetryAttempt(t *testing.T) {
	// Keep this focused on one eligible partition: on UTC date N the
	// scheduler scans through N-1.
	clock := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	archiver := &schedulerTestArchiver{errorsByDate: map[string][]error{
		"20261018": {errors.New("temporary backend detail"), nil},
	}}
	metrics := &SchedulerMetrics{}
	scheduler := testScheduler(archiver, "20261018", clock)
	scheduler.Metrics = metrics
	scheduler.Sleep = func(context.Context, time.Duration) error { return nil }
	if err := scheduler.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := response.Body.String()
	for _, want := range []string{
		`logvault_archive_attempts_total{result="success"} 1`,
		`logvault_archive_attempts_total{result="failure"} 1`,
		`logvault_archive_attempts_total{result="skip"} 0`,
		"logvault_archive_active_partition_date 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics response missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "temporary backend detail") {
		t.Fatalf("raw archive error leaked in metrics:\n%s", body)
	}
}

func TestSchedulerMetricsRejectsNonGETRequests(t *testing.T) {
	metrics := &SchedulerMetrics{}
	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("POST /metrics status=%d allow=%q", response.Code, response.Header().Get("Allow"))
	}
}

func TestSchedulerMetricsReportsScheduleUTCDateMismatch(t *testing.T) {
	metrics := &SchedulerMetrics{}
	metrics.SetScheduleUTCDateMismatch(true)
	response := httptest.NewRecorder()
	metrics.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(response.Body.String(), "logvault_archive_schedule_utc_date_mismatch 1") {
		t.Fatalf("schedule UTC date mismatch metric missing: %s", response.Body.String())
	}
}
