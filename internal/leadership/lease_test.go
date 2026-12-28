package leadership

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func newTerm(t *testing.T) *Term {
	t.Helper()
	client := fake.NewSimpleClientset(&coordination.Lease{ObjectMeta: metav1.ObjectMeta{Name: Name, Namespace: "agentcd"}})
	term, err := New(client.CoordinationV1(), client.CoordinationV1(), "agentcd", "test", "10.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	return term
}

func setHolder(t *testing.T, term *Term, id string) {
	t.Helper()
	row, err := term.leases.Get(t.Context(), Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	row.Spec.HolderIdentity = &id
	if _, err = term.leases.Update(t.Context(), row, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// A paused process can still have a successful local renewal. The write
// transport must check the live holder, including when cleanup detached.
func TestDisplacedLeaderCannotWriteOrReleaseSuccessor(t *testing.T) {
	term := newTerm(t)
	setHolder(t, term, term.lock.Identity())
	var writes atomic.Int32
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writes.Add(1)
		w.WriteHeader(200)
	}))
	defer api.Close()
	transport := term.Wrap(http.DefaultTransport)
	write := func() error {
		req, _ := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPut, api.URL, nil)
		response, err := transport.RoundTrip(req)
		if response != nil {
			response.Body.Close()
		}
		return err
	}
	old := time.Now().Add(-renewDeadline)
	term.lock.renewed.Store(&old)
	if err := write(); !errors.Is(err, ErrLost) {
		t.Fatalf("expired authority: %v", err)
	}
	now := time.Now()
	term.lock.renewed.Store(&now)
	if err := write(); err != nil {
		t.Fatal(err)
	}
	setHolder(t, term, "10.0.0.2/next/new")
	if err := write(); !errors.Is(err, ErrLost) || term.Active() {
		t.Fatalf("displaced authority: %v", err)
	}
	if writes.Load() != 1 {
		t.Fatalf("sent %d writes", writes.Load())
	}
	term.lock.renewed.Store(&now)
	if err := term.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	lease, err := term.leases.Get(t.Context(), Name, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != "10.0.0.2/next/new" || term.Peer(t.Context()) != "" {
		t.Fatal("former leader served traffic or evicted its successor", err)
	}
	term = newTerm(t)
	setHolder(t, term, Maintenance+"incomplete")
	if _, _, err := term.lock.Get(t.Context()); err == nil || term.Peer(t.Context()) != "" || term.Active() {
		t.Fatal("restore lock was bypassed")
	}
}

func TestLeadershipStopsBeforeRelease(t *testing.T) {
	term := newTerm(t)
	work, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- term.Run(work, func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("never became leader")
	}
	if err := term.Check(work); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil || term.Active() {
			t.Fatalf("failed to stop: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("did not drain")
	}
	lease, err := term.leases.Get(t.Context(), Name, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != term.lock.Identity() {
		t.Fatal("lease released before explicit drain", err)
	}
	if err = term.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	lease, err = term.leases.Get(t.Context(), Name, metav1.GetOptions{})
	if err != nil || lease.Spec.HolderIdentity != nil {
		t.Fatal("failed to relinquish", err)
	}
}
