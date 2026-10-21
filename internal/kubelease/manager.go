package kubelease

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"logvault/internal/archive"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	defaultDuration = 60 * time.Second
	defaultRenew    = 20 * time.Second
	defaultRetry    = 2 * time.Second
)

type Config struct {
	Namespace   string
	Holder      string
	Duration    time.Duration
	RenewPeriod time.Duration
	RetryPeriod time.Duration
	Now         func() time.Time
}

type Manager struct {
	client kubernetes.Interface
	cfg    Config

	mu     sync.Mutex
	active map[string]struct{}
}

func NewManager(client kubernetes.Interface, cfg Config) (*Manager, error) {
	if client == nil {
		return nil, errors.New("kubernetes client is required")
	}
	if cfg.Namespace == "" {
		return nil, errors.New("lease namespace is required")
	}
	if cfg.Holder == "" {
		return nil, errors.New("lease holder identity is required")
	}
	if cfg.Duration == 0 {
		cfg.Duration = defaultDuration
	}
	if cfg.RenewPeriod == 0 {
		cfg.RenewPeriod = defaultRenew
	}
	if cfg.RetryPeriod == 0 {
		cfg.RetryPeriod = defaultRetry
	}
	if cfg.Duration < time.Second || cfg.RenewPeriod <= 0 || cfg.RetryPeriod <= 0 || cfg.RenewPeriod >= cfg.Duration {
		return nil, errors.New("lease duration, renew period and retry period must be positive; renew period must be shorter than duration")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Manager{client: client, cfg: cfg, active: make(map[string]struct{})}, nil
}

// NewInCluster constructs a manager using the ServiceAccount credentials and
// API endpoint mounted in a Kubernetes Pod.
func NewInCluster(cfg Config) (*Manager, error) {
	clusterConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("load in-cluster Kubernetes configuration: %w", err)
	}
	client, err := kubernetes.NewForConfig(clusterConfig)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}
	return NewManager(client, cfg)
}

func (m *Manager) Acquire(ctx context.Context, partitionID string) (archive.ArchiveLease, error) {
	if strings.TrimSpace(partitionID) == "" {
		return nil, errors.New("partition ID is required")
	}
	name := LeaseName(partitionID)
	m.mu.Lock()
	if _, exists := m.active[name]; exists {
		m.mu.Unlock()
		return nil, fmt.Errorf("lease %s is already held by this manager", name)
	}
	m.active[name] = struct{}{}
	m.mu.Unlock()

	holder, err := uniqueHolder(m.cfg.Holder)
	if err != nil {
		m.unmarkActive(name)
		return nil, err
	}
	lease, err := m.acquire(ctx, name, partitionID, holder)
	if err != nil {
		m.unmarkActive(name)
		return nil, err
	}
	lease.startRenewal()
	return lease, nil
}

// Holder returns the current, non-expired holder identity for a logical lease.
// An absent or expired lease has no holder.
func (m *Manager) Holder(ctx context.Context, partitionID string) (string, error) {
	if strings.TrimSpace(partitionID) == "" {
		return "", errors.New("partition ID is required")
	}
	object, err := m.client.CoordinationV1().Leases(m.cfg.Namespace).Get(ctx, LeaseName(partitionID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get Lease holder: %w", err)
	}
	if isExpired(object, m.cfg.Now().UTC()) {
		return "", nil
	}
	return holderOf(object), nil
}

func (m *Manager) acquire(ctx context.Context, name, partitionID, holder string) (*Lease, error) {
	client := m.client.CoordinationV1().Leases(m.cfg.Namespace)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		now := m.cfg.Now().UTC()
		current, err := client.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			candidate := newLease(name, partitionID, holder, m.cfg.Duration, now, 0)
			created, createErr := client.Create(ctx, candidate, metav1.CreateOptions{})
			if createErr == nil {
				return m.newHandle(ctx, name, partitionID, holder, created), nil
			}
			if !apierrors.IsAlreadyExists(createErr) && !apierrors.IsConflict(createErr) {
				return nil, fmt.Errorf("create Lease %s: %w", name, createErr)
			}
		} else if err != nil {
			return nil, fmt.Errorf("get Lease %s: %w", name, err)
		} else if isExpired(current, now) || holderOf(current) == "" {
			transitions := int32(0)
			if current.Spec.LeaseTransitions != nil {
				transitions = *current.Spec.LeaseTransitions
			}
			if holderOf(current) != holder {
				transitions++
			}
			candidate := current.DeepCopy()
			setLeaseHolder(candidate, holder, m.cfg.Duration, now, transitions, true)
			updated, updateErr := client.Update(ctx, candidate, metav1.UpdateOptions{})
			if updateErr == nil {
				return m.newHandle(ctx, name, partitionID, holder, updated), nil
			}
			if !apierrors.IsConflict(updateErr) {
				return nil, fmt.Errorf("acquire Lease %s: %w", name, updateErr)
			}
		}
		if err := waitContext(ctx, m.cfg.RetryPeriod); err != nil {
			return nil, err
		}
	}
}

func (m *Manager) newHandle(parent context.Context, name, partitionID, holder string, object *coordinationv1.Lease) *Lease {
	leaseCtx, cancel := context.WithCancel(parent)
	transitions := int64(0)
	if object.Spec.LeaseTransitions != nil {
		transitions = int64(*object.Spec.LeaseTransitions)
	}
	return &Lease{
		manager: m, name: name, partitionID: partitionID, holder: holder,
		transitions: transitions, ctx: leaseCtx, cancel: cancel,
		lastRenew: m.cfg.Now().UTC(),
	}
}

func (m *Manager) unmarkActive(name string) {
	m.mu.Lock()
	delete(m.active, name)
	m.mu.Unlock()
}

func (m *Manager) durationSeconds() int32 { return int32(m.cfg.Duration / time.Second) }

type Lease struct {
	manager     *Manager
	name        string
	partitionID string
	holder      string
	transitions int64

	mu          sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	lastRenew   time.Time
	releaseOnce sync.Once
	released    bool
	renewErr    error
}

// Context is canceled when renewal fails, the lease is lost, or Release is called.
func (l *Lease) Context() context.Context { return l.ctx }

func (l *Lease) Identity() string { return l.holder }

func (l *Lease) FenceToken() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.transitions
}

func (l *Lease) RenewalError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.renewErr
}

func (l *Lease) Renew(ctx context.Context) error {
	l.mu.Lock()
	if l.released {
		l.mu.Unlock()
		return errors.New("lease has been released")
	}
	l.mu.Unlock()

	client := l.manager.client.CoordinationV1().Leases(l.manager.cfg.Namespace)
	current, err := client.Get(ctx, l.name, metav1.GetOptions{})
	if err != nil {
		return l.lose(fmt.Errorf("get Lease for renewal: %w", err))
	}
	if holderOf(current) != l.holder {
		return l.lose(errors.New("lease holder identity changed"))
	}
	now := l.manager.cfg.Now().UTC()
	transitions := int32(l.transitions)
	candidate := current.DeepCopy()
	setLeaseHolder(candidate, l.holder, l.manager.cfg.Duration, now, transitions, false)
	updated, err := client.Update(ctx, candidate, metav1.UpdateOptions{})
	if err != nil {
		return l.lose(fmt.Errorf("update Lease renewal: %w", err))
	}
	l.mu.Lock()
	l.lastRenew = now
	if updated.Spec.LeaseTransitions != nil {
		l.transitions = int64(*updated.Spec.LeaseTransitions)
	}
	l.mu.Unlock()
	return nil
}

func (l *Lease) Release(ctx context.Context) error {
	var releaseErr error
	l.releaseOnce.Do(func() {
		l.mu.Lock()
		l.released = true
		l.mu.Unlock()
		l.cancel()
		defer l.manager.unmarkActive(l.name)

		client := l.manager.client.CoordinationV1().Leases(l.manager.cfg.Namespace)
		current, err := client.Get(ctx, l.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if err != nil {
			releaseErr = fmt.Errorf("get Lease for release: %w", err)
			return
		}
		if holderOf(current) != l.holder {
			return
		}
		candidate := current.DeepCopy()
		candidate.Spec.HolderIdentity = pointer("")
		now := metav1.NewMicroTime(l.manager.cfg.Now().UTC())
		candidate.Spec.RenewTime = &now
		_, err = client.Update(ctx, candidate, metav1.UpdateOptions{})
		if err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			releaseErr = fmt.Errorf("release Lease: %w", err)
		}
	})
	return releaseErr
}

func (l *Lease) startRenewal() {
	go func() {
		ticker := time.NewTicker(l.manager.cfg.RenewPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-l.ctx.Done():
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(l.ctx, l.manager.cfg.RenewPeriod)
				err := l.Renew(ctx)
				cancel()
				if err != nil {
					return
				}
			}
		}
	}()
}

func (l *Lease) lose(err error) error {
	l.mu.Lock()
	if l.renewErr == nil {
		l.renewErr = err
	}
	l.mu.Unlock()
	l.cancel()
	return err
}

func newLease(name, partitionID, holder string, duration time.Duration, now time.Time, transitions int32) *coordinationv1.Lease {
	object := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name}}
	setLeaseHolder(object, holder, duration, now, transitions, true)
	object.Annotations = map[string]string{"logvault.io/partition-id": partitionID}
	return object
}

func setLeaseHolder(object *coordinationv1.Lease, holder string, duration time.Duration, now time.Time, transitions int32, newAcquire bool) {
	seconds := int32(duration / time.Second)
	object.Spec.HolderIdentity = pointer(holder)
	object.Spec.LeaseDurationSeconds = pointer(seconds)
	object.Spec.RenewTime = microTimePointer(now)
	if newAcquire || object.Spec.AcquireTime == nil {
		object.Spec.AcquireTime = microTimePointer(now)
	}
	object.Spec.LeaseTransitions = pointer(transitions)
}

func isExpired(object *coordinationv1.Lease, now time.Time) bool {
	if object.Spec.LeaseDurationSeconds == nil || *object.Spec.LeaseDurationSeconds <= 0 {
		return true
	}
	renew := object.Spec.RenewTime
	if renew == nil {
		renew = object.Spec.AcquireTime
	}
	if renew == nil {
		return true
	}
	return !now.Before(renew.Time.Add(time.Duration(*object.Spec.LeaseDurationSeconds) * time.Second))
}

func holderOf(object *coordinationv1.Lease) string {
	if object.Spec.HolderIdentity == nil {
		return ""
	}
	return *object.Spec.HolderIdentity
}

func LeaseName(partitionID string) string {
	sum := sha256.Sum256([]byte(partitionID))
	return "logvault-archive-" + hex.EncodeToString(sum[:])[:24]
}

func uniqueHolder(base string) (string, error) {
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("create unique Lease holder identity: %w", err)
	}
	return base + "/" + hex.EncodeToString(suffix[:]), nil
}

func microTimePointer(value time.Time) *metav1.MicroTime {
	result := metav1.NewMicroTime(value)
	return &result
}

func pointer[T any](value T) *T { return &value }

func waitContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
