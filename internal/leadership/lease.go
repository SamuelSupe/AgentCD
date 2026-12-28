// Package leadership runs one controller term per process.
package leadership

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const (
	Name, Maintenance, RestoredAt = "agentcd-leader", "maintenance/", "agentcd.io/restored-at"
	renewDeadline                 = 6 * time.Second
)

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
	guarded struct {
		*Term
		http.RoundTripper
	}
)

func (l *lock) retire() {
	if !l.stopped.Swap(true) && l.cancel != nil {
		l.cancel()
	}
}
func (l *lock) Create(context.Context, resourcelock.LeaderElectionRecord) error {
	return errors.New("missing agentcd-leader Lease, apply deploy/rbac.yaml")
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
func (l *lock) Update(ctx context.Context, rec resourcelock.LeaderElectionRecord) error {
	start := time.Now()
	if prev := l.renewed.Load(); l.stopped.Load() || prev != nil && start.Sub(*prev) >= renewDeadline {
		l.retire()
		return ErrLost
	}
	err := l.LeaseLock.Update(ctx, rec)
	if err == nil {
		l.renewed.Store(&start)
	}
	return err
}
func New(election, checks coordination.CoordinationV1Interface, namespace, pod, ip string) (*Term, error) {
	id := ip + "/" + pod + "/" + uuid.NewString()
	if ip != "" && net.ParseIP(ip) == nil || len(id) > 128 || strings.Contains(pod, "/") {
		return nil, errors.New("invalid controller Pod IP or name")
	}
	l := &lock{LeaseLock: &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Name: Name, Namespace: namespace}, Client: election, LockConfig: resourcelock.ResourceLockConfig{Identity: id}}}
	t := &Term{lock: l, leases: checks.Leases(namespace), started: make(chan context.Context, 1)}
	var err error
	t.elector, err = leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: l, LeaseDuration: 10 * time.Second, RenewDeadline: renewDeadline, RetryPeriod: time.Second, Name: Name,
		Callbacks: leaderelection.LeaderCallbacks{OnStartedLeading: func(ctx context.Context) { t.started <- ctx }, OnStoppedLeading: func() { l.stopped.Store(true) }},
	})
	return t, err
}
func (t *Term) lease(ctx context.Context) (*coordinationv1.Lease, string, error) {
	if l, err := t.leases.Get(ctx, Name, metav1.GetOptions{}); err != nil || l.Spec.HolderIdentity == nil {
		return l, "", err
	} else {
		return l, *l.Spec.HolderIdentity, nil
	}
}
func (t *Term) Run(ctx context.Context, start func(context.Context) error) error {
	election, cancel := context.WithCancel(ctx)
	defer cancel()
	t.lock.cancel = cancel
	done, err := make(chan struct{}), ErrLost
	go func() { defer close(done); t.elector.Run(election) }()
	select {
	case lead := <-t.started:
		if lead.Err() == nil && t.Active() {
			err = cmp.Or(start(lead), ErrLost)
		}
		cancel()
		<-done
	case <-done:
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}
func (t *Term) Active() bool {
	at := t.lock.renewed.Load()
	return at != nil && !t.lock.stopped.Load() && time.Since(*at) < renewDeadline
}
func (t *Term) RestoreFloor(ctx context.Context) (time.Time, error) {
	if l, _, err := t.lease(ctx); err != nil || l.Annotations[RestoredAt] == "" {
		return time.Time{}, err
	} else {
		return time.Parse(time.RFC3339Nano, l.Annotations[RestoredAt])
	}
}
func (t *Term) Peer(ctx context.Context) string {
	if t.lock.stopped.Load() || t.lock.renewed.Load() != nil {
		return ""
	}
	if _, holder, err := t.lease(ctx); err == nil {
		host, _, _ := strings.Cut(holder, "/")
		own, _, _ := strings.Cut(t.lock.Identity(), "/")
		if own != "" && own != host && net.ParseIP(host) != nil {
			return host
		}
	}
	return ""
}
func (t *Term) Check(ctx context.Context) error {
	if !t.Active() {
		return ErrLost
	}
	check, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, holder, err := t.lease(check); err != nil {
		return fmt.Errorf("check controller lease: %w", err)
	} else if holder != t.lock.Identity() {
		t.lock.retire()
	}
	if !t.Active() {
		return ErrLost
	}
	return ctx.Err()
}
func (g guarded) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		if err := g.Check(req.Context()); err != nil {
			if req.Body != nil {
				_ = req.Body.Close()
			}
			return nil, err
		}
	}
	return g.RoundTripper.RoundTrip(req)
}
func (t *Term) Wrap(next http.RoundTripper) http.RoundTripper { return guarded{t, next} }
func (t *Term) Release(ctx context.Context) error {
	if t.lock.renewed.Load() == nil {
		return nil
	}
	if l, holder, err := t.lease(ctx); err != nil || holder != t.lock.Identity() {
		return err
	} else {
		l.Spec.HolderIdentity = nil
		_, err = t.leases.Update(ctx, l, metav1.UpdateOptions{})
		return err
	}
}
