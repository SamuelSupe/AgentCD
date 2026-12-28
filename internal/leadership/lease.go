// Package leadership runs one controller term per process.
package leadership

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	c "agentcd/internal/contract"
	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const Name, Maintenance, RestoredAt, renewDeadline = "agentcd-leader", "maintenance/", "agentcd.io/restored-at", 6 * time.Second

var ErrLost = errors.New("controller does not hold a fresh leader lease")

type (
	lock struct {
		*resourcelock.LeaseLock
		renewed atomic.Pointer[time.Time]
		stopped atomic.Bool
		cancel  context.CancelFunc
	}
	Term struct {
		lock    *lock
		leases  coordination.LeaseInterface
		elector *leaderelection.LeaderElector
		started chan context.Context
	}
	rtFunc func(*http.Request) (*http.Response, error)
)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func (l *lock) retire() error {
	c.DoIf(!l.stopped.Swap(true) && l.cancel != nil, func() { l.cancel() })
	return ErrLost
}
func (*lock) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return errors.New("missing agentcd-leader Lease, apply deploy/rbac.yaml")
}
func (l *lock) Get(ctx context.Context) (rec *resourcelock.LeaderElectionRecord, data []byte, err error) {
	if rec, data, err = l.LeaseLock.Get(ctx); err == nil && rec.HolderIdentity != l.Identity() && l.renewed.Load() != nil {
		return nil, nil, l.retire()
	} else if err == nil && strings.HasPrefix(rec.HolderIdentity, Maintenance) {
		return nil, nil, errors.New("controller state is under maintenance")
	}
	return rec, data, err
}
func (l *lock) Update(ctx context.Context, rec resourcelock.LeaderElectionRecord) (err error) {
	if start, prev := time.Now(), l.renewed.Load(); l.stopped.Load() || prev != nil && start.Sub(*prev) >= renewDeadline {
		return l.retire()
	} else if err = l.LeaseLock.Update(ctx, rec); err == nil {
		l.renewed.Store(&start)
	}
	return err
}
func New(election, checks coordination.CoordinationV1Interface, namespace, pod, ip string) (*Term, error) {
	id := ip + "/" + pod + "/" + uuid.NewString()
	if ip != "" && net.ParseIP(ip) == nil || len(id) > 128 || strings.Contains(pod, "/") {
		return nil, errors.New("invalid controller Pod IP or name")
	}
	l, started := &lock{LeaseLock: &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Name: Name, Namespace: namespace}, Client: election, LockConfig: resourcelock.ResourceLockConfig{Identity: id}}}, make(chan context.Context, 1)
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{Lock: l, LeaseDuration: 10 * time.Second, RenewDeadline: renewDeadline, RetryPeriod: time.Second, Name: Name, Callbacks: leaderelection.LeaderCallbacks{OnStartedLeading: func(ctx context.Context) { started <- ctx }, OnStoppedLeading: func() { l.stopped.Store(true) }}})
	return &Term{l, checks.Leases(namespace), elector, started}, err
}
func (t *Term) Run(ctx context.Context, start func(context.Context) error) (err error) {
	election, cancel := context.WithCancel(ctx)
	defer cancel()
	t.lock.cancel = cancel
	done := make(chan struct{})
	go func() {
		t.elector.Run(election)
		close(done)
	}()
	select {
	case lead := <-t.started:
		c.DoIf(lead.Err() == nil && t.Active(), func() { err = start(lead) })
		cancel()
		<-done
	case <-done:
	}
	return c.Pick[error](ctx.Err() != nil, nil, cmp.Or(err, ErrLost))
}
func (t *Term) Active() bool {
	at := t.lock.renewed.Load()
	return at != nil && !t.lock.stopped.Load() && time.Since(*at) < renewDeadline
}
func (t *Term) RestoreFloor(ctx context.Context) (time.Time, error) {
	if l, err := t.leases.Get(ctx, Name, metav1.GetOptions{}); err != nil || l.Annotations[RestoredAt] == "" {
		return time.Time{}, err
	} else {
		return time.Parse(time.RFC3339Nano, l.Annotations[RestoredAt])
	}
}
func (t *Term) Peer(ctx context.Context) string {
	if own, _, _ := strings.Cut(t.lock.Identity(), "/"); own != "" && !t.lock.stopped.Load() && t.lock.renewed.Load() == nil {
		if l, err := t.leases.Get(ctx, Name, metav1.GetOptions{}); err == nil && l.Spec.HolderIdentity != nil {
			if h, _, _ := strings.Cut(*l.Spec.HolderIdentity, "/"); own != h && net.ParseIP(h) != nil {
				return h
			}
		}
	}
	return ""
}
func (t *Term) Check(ctx context.Context) error {
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if !t.Active() {
		return ErrLost
	} else if l, err := t.leases.Get(check, Name, metav1.GetOptions{}); err != nil {
		return err
	} else if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != t.lock.Identity() {
		return t.lock.retire()
	} else if !t.Active() {
		return ErrLost
	}
	return ctx.Err()
}
func (t *Term) Wrap(next http.RoundTripper) http.RoundTripper {
	return rtFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			if err := t.Check(req.Context()); err != nil {
				c.DoIf(req.Body != nil, func() { _ = req.Body.Close() })
				return nil, err
			}
		}
		return next.RoundTrip(req)
	})
}
func (t *Term) Release(ctx context.Context) (err error) {
	if t.lock.renewed.Load() != nil {
		if l, gerr := t.leases.Get(ctx, Name, metav1.GetOptions{}); gerr != nil {
			return gerr
		} else if l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == t.lock.Identity() {
			l.Spec.HolderIdentity = nil
			_, err = t.leases.Update(ctx, l, metav1.UpdateOptions{})
		}
	}
	return err
}
