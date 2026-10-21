package kubelease

import (
	"context"
	"errors"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func testManager(t *testing.T, client *fake.Clientset, now time.Time) *Manager {
	t.Helper()
	manager, err := NewManager(client, Config{
		Namespace: "logs", Holder: "controller-a", Duration: 60 * time.Second,
		RenewPeriod: 20 * time.Second, RetryPeriod: time.Millisecond,
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	return manager
}

func TestLeaseNameStableAndDNSCompatible(t *testing.T) {
	first := LeaseName("us-east-1/20261020")
	if first != LeaseName("us-east-1/20261020") {
		t.Fatal("Lease name must be stable")
	}
	if len(first) > 63 || first == "" {
		t.Fatalf("invalid Lease name length: %q", first)
	}
	for _, r := range first {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
			t.Fatalf("Lease name is not DNS-label safe: %q", first)
		}
	}
}

func TestHolderReturnsOnlyLiveLeaseHolder(t *testing.T) {
	now := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	client := fake.NewSimpleClientset(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: LeaseName("archive-leader"), Namespace: "logs"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       pointer("vlogs-0/abcdef0123456789"),
			LeaseDurationSeconds: pointer(int32(60)),
			RenewTime:            microTimePointer(now),
		},
	})
	manager, err := NewManager(client, Config{Namespace: "logs", Holder: "reader", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	holder, err := manager.Holder(context.Background(), "archive-leader")
	if err != nil || holder != "vlogs-0/abcdef0123456789" {
		t.Fatalf("Holder() = %q, %v", holder, err)
	}
	manager.cfg.Now = func() time.Time { return now.Add(time.Minute) }
	holder, err = manager.Holder(context.Background(), "archive-leader")
	if err != nil || holder != "" {
		t.Fatalf("expired Holder() = %q, %v", holder, err)
	}
}

func TestAcquireCreatesLeaseAndReleaseClearsHolder(t *testing.T) {
	now := time.Date(2026, 10, 20, 2, 0, 0, 0, time.UTC)
	client := fake.NewSimpleClientset()
	manager := testManager(t, client, now)
	lease, err := manager.Acquire(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	if lease.FenceToken() != 0 {
		t.Fatalf("first acquisition transitions = %d, want 0", lease.FenceToken())
	}
	object, err := client.CoordinationV1().Leases("logs").Get(context.Background(), LeaseName("us-east-1/20261019"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if holderOf(object) != lease.Identity() {
		t.Fatalf("holder = %q, want %q", holderOf(object), lease.Identity())
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := lease.Context().Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("lease context error = %v, want canceled", err)
	}
	object, err = client.CoordinationV1().Leases("logs").Get(context.Background(), LeaseName("us-east-1/20261019"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if holderOf(object) != "" {
		t.Fatalf("holder after release = %q, want empty", holderOf(object))
	}
}

func TestExpiredLeaseCanBeTakenOverAndIncrementsTransitions(t *testing.T) {
	now := time.Date(2026, 10, 20, 2, 0, 0, 0, time.UTC)
	oldHolder := "controller-old"
	oldTransitions := int32(7)
	renew := metav1.NewMicroTime(now.Add(-2 * time.Minute))
	client := fake.NewSimpleClientset(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: LeaseName("us-east-1/20261019"), Namespace: "logs"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity: &oldHolder, LeaseDurationSeconds: pointer[int32](60),
			RenewTime: &renew, LeaseTransitions: &oldTransitions,
		},
	})
	manager := testManager(t, client, now)
	lease, err := manager.Acquire(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	if lease.FenceToken() != 8 {
		t.Fatalf("fencing token = %d, want 8", lease.FenceToken())
	}
	object, err := client.CoordinationV1().Leases("logs").Get(context.Background(), LeaseName("us-east-1/20261019"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if holderOf(object) != lease.Identity() {
		t.Fatalf("holder = %q, want takeover holder %q", holderOf(object), lease.Identity())
	}
	if object.Spec.AcquireTime == nil || !object.Spec.AcquireTime.Time.Equal(now) {
		t.Fatalf("acquireTime = %v, want %v", object.Spec.AcquireTime, now)
	}
	_ = lease.Release(context.Background())
}

func TestAcquireWaitsOnUnexpiredLeaseAndHonorsContext(t *testing.T) {
	now := time.Date(2026, 10, 20, 2, 0, 0, 0, time.UTC)
	holder := "controller-other"
	renew := metav1.NewMicroTime(now)
	client := fake.NewSimpleClientset(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: LeaseName("us-east-1/20261019"), Namespace: "logs"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: pointer[int32](60), RenewTime: &renew},
	})
	manager := testManager(t, client, now)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := manager.Acquire(ctx, "us-east-1/20261019")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire error = %v, want deadline exceeded", err)
	}
}

func TestRenewalFailureCancelsLeaseContext(t *testing.T) {
	now := time.Date(2026, 10, 20, 2, 0, 0, 0, time.UTC)
	client := fake.NewSimpleClientset()
	manager := testManager(t, client, now)
	lease, err := manager.Acquire(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	object, err := client.CoordinationV1().Leases("logs").Get(context.Background(), LeaseName("us-east-1/20261019"), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	other := object.DeepCopy()
	other.Spec.HolderIdentity = pointer("controller-replacement")
	if _, err := client.CoordinationV1().Leases("logs").Update(context.Background(), other, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := lease.Renew(context.Background()); err == nil {
		t.Fatal("Renew should fail after holder changes")
	}
	if err := lease.Context().Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("lease context error = %v, want canceled", err)
	}
	_ = lease.Release(context.Background())
}
