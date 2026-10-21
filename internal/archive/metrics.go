package archive

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// SchedulerMetrics records bounded-cardinality archive scheduler state.
// It intentionally stores no error text, bucket names, source IDs, or tokens.
type SchedulerMetrics struct {
	mu                      sync.RWMutex
	successes               uint64
	failures                uint64
	skips                   uint64
	lastSuccess             time.Time
	lastFailure             time.Time
	activePartition         string
	scheduleUTCDateMismatch bool
}

type schedulerAttemptResult uint8

const (
	schedulerAttemptSuccess schedulerAttemptResult = iota
	schedulerAttemptFailure
	schedulerAttemptSkip
)

// BeginPartition marks the partition currently being archived or retried.
func (m *SchedulerMetrics) BeginPartition(partitionDate string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.activePartition = partitionDate
	m.mu.Unlock()
}

// EndPartition clears the active partition gauge.
func (m *SchedulerMetrics) EndPartition() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.activePartition = ""
	m.mu.Unlock()
}

// SetScheduleUTCDateMismatch reports whether the next scheduled UTC instant
// falls on a different calendar date in the configured VictoriaLogs timezone.
func (m *SchedulerMetrics) SetScheduleUTCDateMismatch(mismatch bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.scheduleUTCDateMismatch = mismatch
	m.mu.Unlock()
}

// RecordAttempt records one call to the partition archiver. Intentional
// idempotent skips are counted separately and do not refresh success time.
func (m *SchedulerMetrics) RecordAttempt(result schedulerAttemptResult, at time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch result {
	case schedulerAttemptSuccess:
		m.successes++
		m.lastSuccess = at
	case schedulerAttemptSkip:
		m.skips++
	case schedulerAttemptFailure:
		m.failures++
		m.lastFailure = at
	}
}

// ServeHTTP exposes only aggregate scheduler metrics and the active UTC date.
func (m *SchedulerMetrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if m == nil {
		http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
		return
	}
	m.mu.RLock()
	successes, failures, skips := m.successes, m.failures, m.skips
	lastSuccess, lastFailure := m.lastSuccess, m.lastFailure
	active := m.activePartition
	scheduleMismatch := m.scheduleUTCDateMismatch
	m.mu.RUnlock()

	activeDate := int64(0)
	if active != "" {
		activeDate, _ = strconv.ParseInt(active, 10, 64)
	}
	scheduleMismatchValue := 0
	if scheduleMismatch {
		scheduleMismatchValue = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "# HELP logvault_archive_attempts_total Number of archive attempts by result.\n# TYPE logvault_archive_attempts_total counter\nlogvault_archive_attempts_total{result=\"success\"} %d\nlogvault_archive_attempts_total{result=\"failure\"} %d\nlogvault_archive_attempts_total{result=\"skip\"} %d\n", successes, failures, skips)
	_, _ = fmt.Fprintf(w, "# HELP logvault_archive_last_success_timestamp_seconds Unix timestamp of the last successful archive attempt, or 0 if none.\n# TYPE logvault_archive_last_success_timestamp_seconds gauge\nlogvault_archive_last_success_timestamp_seconds %s\n", unixSeconds(lastSuccess))
	_, _ = fmt.Fprintf(w, "# HELP logvault_archive_last_failure_timestamp_seconds Unix timestamp of the last failed archive attempt, or 0 if none.\n# TYPE logvault_archive_last_failure_timestamp_seconds gauge\nlogvault_archive_last_failure_timestamp_seconds %s\n", unixSeconds(lastFailure))
	_, _ = fmt.Fprintf(w, "# HELP logvault_archive_active_partition_date Active UTC partition date in YYYYMMDD form, or 0 when idle.\n# TYPE logvault_archive_active_partition_date gauge\nlogvault_archive_active_partition_date %d\n", activeDate)
	_, _ = fmt.Fprintf(w, "# HELP logvault_archive_schedule_utc_date_mismatch 1 when the next UTC schedule run falls on a different calendar date in the configured VictoriaLogs timezone.\n# TYPE logvault_archive_schedule_utc_date_mismatch gauge\nlogvault_archive_schedule_utc_date_mismatch %d\n", scheduleMismatchValue)
}

func unixSeconds(at time.Time) string {
	if at.IsZero() {
		return "0"
	}
	return strconv.FormatFloat(float64(at.UnixNano())/float64(time.Second), 'f', 9, 64)
}
