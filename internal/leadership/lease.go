// Package leadership runs one controller term per process. Every contender has
// its own identity, even after a container restart in the same Pod.
package leadership

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const (
	Name          = "agentcd-leader"
	Maintenance   = "maintenance/"
	RestoredAt    = "agentcd.io/restored-at"
	duration      = 10 * time.Second
	renewDeadline = 6 * time.Second
	retry         = time.Second
)

var ErrLost = errors.New("controller does not hold a fresh leader lease")

// The Lease is provisioned by the installer. The controller cannot create,
// delete or acquire it while an interrupted offline restore owns it.
type lock struct {
	*resourcelock.LeaseLock
	renewed atomic.Pointer[time.Time]
	stopped atomic.Bool
	cancel  context.CancelFunc
}

// A term is single-use. In particular, a resumed former leader cannot become
// a ready proxy for a few seconds while its election loop is shutting down.
func (l *lock) retire() {
	if !l.stopped.Swap(true) && l.cancel != nil {
		l.cancel()
	}
}

func (l *lock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	rec, data, err := l.LeaseLock.Get(ctx)
	if err == nil && rec.HolderIdentity != l.Identity() {
		if l.renewed.Load() != nil {
			l.retire()
			return nil, nil, ErrLost
		}
		if strings.HasPrefix(rec.HolderIdentity, Maintenance) {
			return nil, nil, errors.New("controller state is under maintenance")
		}
	}
	return rec, data, err
}

func (l *lock) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return errors.New("missing agentcd-leader Lease, apply deploy/rbac.yaml")
}

func (l *lock) Update(ctx context.Context, rec resourcelock.LeaderElectionRecord) error {
	// Count from the start of a successful request. A delayed response
	// cannot extend the local authority window.
	start := time.Now()
	if previous := l.renewed.Load(); l.stopped.Load() || previous != nil && start.Sub(*previous) >= renewDeadline {
		l.retire()
		return ErrLost
	}
	if err := l.LeaseLock.Update(ctx, rec); err != nil {
		return err
	}
	l.renewed.Store(&start)
	return nil
}

type Term struct {
	lock    *lock
	leases  coordination.LeaseInterface
	elector *leaderelection.LeaderElector
	started chan context.Context
}

// Election heartbeats have an independent client budget. A flood of checks
// from proxy traffic or guarded writes must not queue ahead of a renewal.
func New(election, checks coordination.CoordinationV1Interface, namespace, pod, ip string) (*Term, error) {
	if ip != "" && net.ParseIP(ip) == nil {
		return nil, errors.New("invalid controller Pod IP")
	}
	identity := ip + "/" + pod + "/" + uuid.NewString()
	if len(identity) > 128 || strings.Contains(pod, "/") {
		return nil, errors.New("invalid controller Pod name")
	}
	l := &lock{LeaseLock: &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Name: Name, Namespace: namespace}, Client: election,
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity}}}
	term := &Term{lock: l, leases: checks.Leases(namespace), started: make(chan context.Context, 1)}
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: l, LeaseDuration: duration, RenewDeadline: renewDeadline, RetryPeriod: retry, Name: Name,
		// Release only after HTTP handlers and the worker pool have drained.
		ReleaseOnCancel: false,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) { term.started <- ctx },
			OnStoppedLeading: func() { l.stopped.Store(true) },
		},
	})
	if err != nil {
		return nil, err
	}
	term.elector = elector
	return term, nil
}

func (t *Term) Run(ctx context.Context, start func(context.Context) error) error {
	election, cancel := context.WithCancel(ctx)
	defer cancel()
	t.lock.cancel = cancel
	done := make(chan struct{})
	go func() { defer close(done); t.elector.Run(election) }()
	var err error
	select {
	case lead := <-t.started:
		if lead.Err() == nil && t.Active() {
			err = start(lead)
		}
		cancel()
		<-done
	case <-done:
	}
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrLost
}

func (t *Term) Active() bool {
	at := t.lock.renewed.Load()
	return at != nil && !t.lock.stopped.Load() && time.Since(*at) < renewDeadline
}

// RestoreFloor survives a crash between unlocking a restored snapshot and
// persisting the first retention-cutoff update in the new controller term.
func (t *Term) RestoreFloor(ctx context.Context) (time.Time, error) {
	lease, err := t.leases.Get(ctx, Name, metav1.GetOptions{})
	if err != nil {
		return time.Time{}, err
	}
	if value := lease.Annotations[RestoredAt]; value != "" {
		return time.Parse(time.RFC3339Nano, value)
	}
	return time.Time{}, nil
}

// A standby can lag behind the election by a full retry period. Use a live
// read so a ready standby does not forward to a terminated Pod after a roll.
func (t *Term) Peer(ctx context.Context) string {
	if t.lock.stopped.Load() || t.lock.renewed.Load() != nil {
		return ""
	}
	lease, err := t.leases.Get(ctx, Name, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity == nil {
		return ""
	}
	host, _, _ := strings.Cut(*lease.Spec.HolderIdentity, "/")
	own, _, _ := strings.Cut(t.lock.Identity(), "/")
	if own == "" || own == host || net.ParseIP(host) == nil {
		return ""
	}
	return host
}

// Check reads the Lease using a dedicated client, independent of the workload
// limiter. Even a paused former leader must revalidate before its next write.
func (t *Term) Check(ctx context.Context) error {
	if !t.Active() {
		return ErrLost
	}
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	lease, err := t.leases.Get(check, Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("check controller lease: %w", err)
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != t.lock.Identity() {
		t.lock.retire()
		return ErrLost
	}
	if !t.Active() {
		return ErrLost
	}
	return ctx.Err()
}

// Wrap covers CRD writes, Kubernetes operations and cleanup, including calls
// made with context.WithoutCancel. Kubernetes CAS and dispatch receipts still
// decide the outcome of writes already accepted by the API server.
func (t *Term) Wrap(next http.RoundTripper) http.RoundTripper {
	return guarded{t, next}
}

type guarded struct {
	term *Term
	next http.RoundTripper
}

func (g guarded) RoundTrip(req *http.Request) (*http.Response, error) {
	switch req.Method {
	case http.MethodGet, http.MethodHead:
	default:
		if err := g.term.Check(req.Context()); err != nil {
			if req.Body != nil {
				_ = req.Body.Close()
			}
			return nil, err
		}
	}
	return g.next.RoundTrip(req)
}

// Release is used only on clean shutdown. Delayed releases cannot evict a
// successor, and failed releases fall back to normal expiry.
func (t *Term) Release(ctx context.Context) error {
	if t.lock.renewed.Load() == nil {
		return nil
	}
	lease, err := t.leases.Get(ctx, Name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if id := lease.Spec.HolderIdentity; id == nil || *id != t.lock.Identity() {
		return nil
	}
	lease.Spec.HolderIdentity = nil
	_, err = t.leases.Update(ctx, lease, metav1.UpdateOptions{})
	return err
}
