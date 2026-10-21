package archivecmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"logvault/internal/archive"
)

type stubArchiver struct {
	state archive.State
	err   error
	calls int
}

func (s *stubArchiver) Archive(context.Context, string) (archive.State, error) {
	s.calls++
	return s.state, s.err
}

func TestPreferredArchiverUsesPrimaryWithoutHealthProbeOnSuccess(t *testing.T) {
	primary := &stubArchiver{state: archive.State{PartitionDate: "20261020"}}
	secondary := &stubArchiver{}
	probeCalls := 0
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool {
		probeCalls++
		return true
	}}
	state, err := archiver.Archive(context.Background(), "20261020")
	if err != nil || state.PartitionDate != "20261020" || primary.calls != 1 || secondary.calls != 0 || probeCalls != 1 {
		t.Fatalf("primary success result: state=%+v err=%v primary=%d secondary=%d probes=%d", state, err, primary.calls, secondary.calls, probeCalls)
	}
}

func TestPreferredArchiverFallsBackOnlyWhenPrimaryIsUnhealthy(t *testing.T) {
	primary := &stubArchiver{err: errors.New("primary archive failed")}
	secondary := &stubArchiver{state: archive.State{ActiveSourceInstance: "vl-prod-b"}}
	probeResults := []bool{true, false}
	probeCalls := 0
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool {
		result := probeResults[probeCalls]
		probeCalls++
		return result
	}}
	state, err := archiver.Archive(context.Background(), "20261020")
	if err != nil || state.ActiveSourceInstance != "vl-prod-b" || primary.calls != 1 || secondary.calls != 1 || probeCalls != 2 {
		t.Fatalf("unhealthy-primary fallback result: state=%+v err=%v primary=%d secondary=%d probes=%d", state, err, primary.calls, secondary.calls, probeCalls)
	}
}

func TestPreferredArchiverSkipsUnhealthyPrimaryBeforeCallingArchive(t *testing.T) {
	primary := &stubArchiver{state: archive.State{ActiveSourceInstance: "vl-prod-a"}}
	secondary := &stubArchiver{state: archive.State{ActiveSourceInstance: "vl-prod-b"}}
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool { return false }}
	state, err := archiver.Archive(context.Background(), "20261020")
	if err != nil || state.ActiveSourceInstance != "vl-prod-b" || primary.calls != 0 || secondary.calls != 1 {
		t.Fatalf("unhealthy primary was attempted: state=%+v err=%v primary=%d secondary=%d", state, err, primary.calls, secondary.calls)
	}
}

func TestPreferredArchiverDoesNotFallbackWhenPrimaryIsHealthy(t *testing.T) {
	primaryErr := errors.New("primary archive failed")
	primary := &stubArchiver{err: primaryErr}
	secondary := &stubArchiver{state: archive.State{ActiveSourceInstance: "vl-prod-b"}}
	probes := 0
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool { probes++; return true }}
	state, err := archiver.Archive(context.Background(), "20261020")
	if !errors.Is(err, primaryErr) || secondary.calls != 0 || state.ActiveSourceInstance != "" || probes != 2 {
		t.Fatalf("healthy-primary failure should not fall back: state=%+v err=%v secondary=%d probes=%d", state, err, secondary.calls, probes)
	}
}

func TestPreferredArchiverPropagatesSecondaryProofFailure(t *testing.T) {
	primary := &stubArchiver{err: errors.New("primary archive failed")}
	root := t.TempDir()
	states := &failoverTestStateStore{}
	secondarySource := &failoverTestSnapshotSource{}
	verifier := &failoverTestCompleteness{}
	secondary := &archive.Service{
		Config: archive.Config{Region: "us-east-1", SourceInstance: "vl-prod-b", SnapshotRoot: root, RetentionDays: 366},
		Source: secondarySource, Objects: failoverTestObjectStore{}, States: states,
		Leases: failoverTestLeaseManager{}, Completeness: verifier,
	}
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool { return false }}
	_, err := archiver.Archive(context.Background(), "20261020")
	if err == nil || verifier.source != "vl-prod-b" || secondarySource.created != 0 {
		t.Fatalf("secondary source without verified proof was not blocked: err=%v proof source=%q snapshots=%d", err, verifier.source, secondarySource.created)
	}
	if states.state == nil || states.state.Status != archive.StatusNeedsReconciliation || states.state.Committed != nil {
		t.Fatalf("failed B proof changed committed archive state: %+v", states.state)
	}
}

func TestPreferredArchiverDoesNotFallbackForAlreadyCommitted(t *testing.T) {
	primary := &stubArchiver{err: archive.ErrAlreadyCommitted}
	secondary := &stubArchiver{}
	probes := 0
	archiver := preferredArchiver{primary: primary, secondary: secondary, primaryHealthy: func(context.Context) bool {
		probes++
		return true
	}}
	_, err := archiver.Archive(context.Background(), "20261020")
	if !errors.Is(err, archive.ErrAlreadyCommitted) || secondary.calls != 0 || probes != 1 {
		t.Fatalf("already-committed result triggered fallback: err=%v secondary=%d probes=%d", err, secondary.calls, probes)
	}
}

func TestVictoriaLogsHealthProbeUsesBoundedMetricsRequest(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodGet || r.URL.Path != "/base/metrics" {
			t.Errorf("unexpected health request: method=%s path=%q", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	probe, err := newVictoriaLogsHealthProbe(server.URL+"/base/", 250*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !probe.Healthy(context.Background()) || requests != 1 || probe.client.Timeout != 250*time.Millisecond {
		t.Fatalf("health probe was not successful/bounded: requests=%d timeout=%s", requests, probe.client.Timeout)
	}
}

func TestVictoriaLogsHealthProbeRejectsRedirect(t *testing.T) {
	targetRequests := 0
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { targetRequests++ }))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()

	probe, err := newVictoriaLogsHealthProbe(source.URL, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if probe.Healthy(context.Background()) || targetRequests != 0 {
		t.Fatalf("redirect counted as healthy or was followed: target requests=%d", targetRequests)
	}
}

type failoverTestLeaseManager struct{}

func (failoverTestLeaseManager) Acquire(ctx context.Context, _ string) (archive.ArchiveLease, error) {
	return failoverTestLease{ctx: ctx}, nil
}

type failoverTestLease struct{ ctx context.Context }

func (l failoverTestLease) Context() context.Context    { return l.ctx }
func (failoverTestLease) Renew(context.Context) error   { return nil }
func (failoverTestLease) Release(context.Context) error { return nil }
func (failoverTestLease) Identity() string              { return "failover-test" }
func (failoverTestLease) FenceToken() int64             { return 1 }

type failoverTestStateStore struct {
	state   *archive.State
	version int
}

func (s *failoverTestStateStore) Load(context.Context, string) (archive.State, string, error) {
	if s.state == nil {
		return archive.State{}, "", archive.ErrNotFound
	}
	return *s.state, fmt.Sprint(s.version), nil
}

func (s *failoverTestStateStore) Create(_ context.Context, state archive.State) (string, error) {
	if s.state != nil {
		return "", archive.ErrConflict
	}
	copy := state
	s.state = &copy
	s.version = 1
	return fmt.Sprint(s.version), nil
}

func (s *failoverTestStateStore) CompareAndSwap(_ context.Context, state archive.State, etag string) (string, error) {
	if s.state == nil || etag != fmt.Sprint(s.version) {
		return "", archive.ErrConflict
	}
	copy := state
	s.state = &copy
	s.version++
	return fmt.Sprint(s.version), nil
}

type failoverTestSnapshotSource struct{ created int }

func (s *failoverTestSnapshotSource) CreateSnapshot(context.Context, string) ([]string, error) {
	s.created++
	return nil, nil
}
func (s *failoverTestSnapshotSource) ListSnapshots(context.Context) ([]string, error) {
	return nil, nil
}
func (s *failoverTestSnapshotSource) DeleteSnapshot(context.Context, string) error { return nil }

type failoverTestCompleteness struct{ source string }

func (v *failoverTestCompleteness) Verify(_ context.Context, _, source string) (archive.CompletenessProof, error) {
	v.source = source
	return archive.CompletenessProof{LedgerRef: "ledger://test", Verified: false}, nil
}

type failoverTestObjectStore struct{}

func (failoverTestObjectStore) PutImmutable(context.Context, string, io.Reader, int64, string, time.Time) (archive.ObjectRef, error) {
	return archive.ObjectRef{}, errors.New("unexpected object upload")
}
func (failoverTestObjectStore) Get(context.Context, string, string) (io.ReadCloser, archive.ObjectRef, error) {
	return nil, archive.ObjectRef{}, errors.New("unexpected object read")
}
