package archivecmd

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"logvault/internal/archive"
	"logvault/internal/kubelease"

	"k8s.io/client-go/kubernetes/fake"
)

func TestLeaderSchedulerReleasesLeaseWhenLocalVictoriaLogsBecomesUnhealthy(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	manager, err := kubelease.NewManager(fake.NewSimpleClientset(), kubelease.Config{
		Namespace: "victoria-logs", Holder: "archive-pod-a", Duration: 5 * time.Second,
		RenewPeriod: time.Second, RetryPeriod: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("create fake Lease manager: %v", err)
	}
	probe, err := newVictoriaLogsHealthProbe(server.URL, time.Second)
	if err != nil {
		t.Fatalf("create local health probe: %v", err)
	}
	scheduler := &archive.Scheduler{
		Archiver: archiveTestArchiver{}, StartDate: "20990101", RunAt: time.Hour,
		RetryAttempts: 1, RetryBase: time.Millisecond, RetryMax: time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runLeaderScheduler(ctx, manager, probe, scheduler, archiveLeaderLeaseID, "") }()

	waitUntil(t, 2*time.Second, func() bool {
		holder, err := manager.Holder(context.Background(), archiveLeaderLeaseID)
		return err == nil && holder != ""
	})
	healthy.Store(false)
	waitUntil(t, 4*time.Second, func() bool {
		holder, err := manager.Holder(context.Background(), archiveLeaderLeaseID)
		return err == nil && holder == ""
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("leader scheduler returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader scheduler did not stop after cancellation")
	}
}

type archiveTestArchiver struct{}

func (archiveTestArchiver) Archive(context.Context, string) (archive.State, error) {
	return archive.State{}, nil
}

func waitUntil(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
