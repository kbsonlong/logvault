package archivecmd

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"logvault/internal/archive"
)

func TestStandbyArchiverSkipsHealthyPreferredSource(t *testing.T) {
	local := &stubArchiver{}
	probes := 0
	archiver := standbyArchiver{local: local, preferredHealthy: func(context.Context) bool { probes++; return true }}
	state, err := archiver.Archive(context.Background(), "20261020")
	if !errors.Is(err, archive.ErrPreferredSourceHealthy) || !reflect.DeepEqual(state, archive.State{}) || local.calls != 0 || probes != 1 {
		t.Fatalf("healthy standby result: state=%+v err=%v local calls=%d probes=%d", state, err, local.calls, probes)
	}
}

func TestStandbyArchiverUsesLocalSourceWhenPreferredIsUnhealthy(t *testing.T) {
	want := archive.State{PartitionDate: "20261020", ActiveSourceInstance: "vl-prod-b"}
	local := &stubArchiver{state: want}
	archiver := standbyArchiver{local: local, preferredHealthy: func(context.Context) bool { return false }}
	state, err := archiver.Archive(context.Background(), "20261020")
	if err != nil || !reflect.DeepEqual(state, want) || local.calls != 1 {
		t.Fatalf("unhealthy standby result: state=%+v err=%v local calls=%d", state, err, local.calls)
	}
}

func TestStandbyArchiverCancellationDoesNotFallBackToLocal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	local := &stubArchiver{}
	archiver := standbyArchiver{local: local, preferredHealthy: func(context.Context) bool { cancel(); return false }}
	_, err := archiver.Archive(ctx, "20261020")
	if !errors.Is(err, context.Canceled) || local.calls != 0 {
		t.Fatalf("canceled standby check: err=%v local calls=%d", err, local.calls)
	}
}

func TestStandbyLeaseRechecksPreferredSourceBeforeStateMutation(t *testing.T) {
	root := t.TempDir()
	states := &failoverTestStateStore{}
	source := &failoverTestSnapshotSource{}
	verifier := &failoverTestCompleteness{}
	leaseManager := &standbyTestLeaseManager{}
	probes := []bool{false, true}
	probeIndex := 0
	healthy := func(context.Context) bool {
		result := probes[probeIndex]
		probeIndex++
		return result
	}
	service := &archive.Service{
		Config: archive.Config{Region: "us-east-1", SourceInstance: "vl-prod-b", SnapshotRoot: root, RetentionDays: 366},
		Source: source, Objects: failoverTestObjectStore{}, States: states,
		Leases: standbyLeaseManager{leases: leaseManager, preferredHealthy: healthy}, Completeness: verifier,
	}
	archiver := standbyArchiver{local: service, preferredHealthy: healthy}
	_, err := archiver.Archive(context.Background(), "20261020")
	if !errors.Is(err, archive.ErrPreferredSourceHealthy) || probeIndex != 2 || leaseManager.acquires != 1 || leaseManager.lease.releases != 1 {
		t.Fatalf("recovery during lease wait: err=%v probes=%d acquire=%d release=%d", err, probeIndex, leaseManager.acquires, leaseManager.lease.releases)
	}
	if states.state != nil || source.created != 0 || verifier.source != "" {
		t.Fatalf("healthy preferred source caused local mutation: state=%+v snapshots=%d proof=%q", states.state, source.created, verifier.source)
	}
}

func TestStandbyLeaseProceedsWhenPreferredRemainsUnhealthy(t *testing.T) {
	root := t.TempDir()
	states := &failoverTestStateStore{}
	source := &failoverTestSnapshotSource{}
	verifier := &failoverTestCompleteness{}
	leaseManager := &standbyTestLeaseManager{}
	probeIndex := 0
	healthy := func(context.Context) bool { probeIndex++; return false }
	service := &archive.Service{
		Config: archive.Config{Region: "us-east-1", SourceInstance: "vl-prod-b", SnapshotRoot: root, RetentionDays: 366},
		Source: source, Objects: failoverTestObjectStore{}, States: states,
		Leases: standbyLeaseManager{leases: leaseManager, preferredHealthy: healthy}, Completeness: verifier,
	}
	archiver := standbyArchiver{local: service, preferredHealthy: healthy}
	_, err := archiver.Archive(context.Background(), "20261020")
	if err == nil || errors.Is(err, archive.ErrPreferredSourceHealthy) || probeIndex != 2 || leaseManager.lease.releases != 1 {
		t.Fatalf("unhealthy preferred source did not reach local archive: err=%v probes=%d releases=%d", err, probeIndex, leaseManager.lease.releases)
	}
	if verifier.source != "vl-prod-b" || states.state == nil || states.state.Status != archive.StatusNeedsReconciliation || source.created != 0 {
		t.Fatalf("local proof did not fail closed: proof source=%q state=%+v snapshots=%d", verifier.source, states.state, source.created)
	}
}

func TestStandbyLeaseReleasesWhenHealthProbeIsCanceled(t *testing.T) {
	manager := &standbyTestLeaseManager{}
	ctx, cancel := context.WithCancel(context.Background())
	wrapped := standbyLeaseManager{
		leases: manager,
		preferredHealthy: func(context.Context) bool {
			cancel()
			return false
		},
	}
	_, err := wrapped.Acquire(ctx, "us-east-1/20261020")
	if !errors.Is(err, context.Canceled) || manager.acquires != 1 || manager.lease.releases != 1 {
		t.Fatalf("canceled under-lease health probe: err=%v acquire=%d release=%d", err, manager.acquires, manager.lease.releases)
	}
}

type standbyTestLeaseManager struct {
	acquires int
	lease    *standbyTestLease
}

func (m *standbyTestLeaseManager) Acquire(ctx context.Context, _ string) (archive.ArchiveLease, error) {
	m.acquires++
	m.lease = &standbyTestLease{ctx: ctx}
	return m.lease, nil
}

type standbyTestLease struct {
	ctx      context.Context
	releases int
}

func (l *standbyTestLease) Context() context.Context    { return l.ctx }
func (l *standbyTestLease) Renew(context.Context) error { return nil }
func (l *standbyTestLease) Release(context.Context) error {
	l.releases++
	return nil
}
func (l *standbyTestLease) Identity() string  { return "standby-test" }
func (l *standbyTestLease) FenceToken() int64 { return 1 }
