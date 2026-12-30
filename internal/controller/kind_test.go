//go:build integration

package controller

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/store"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/clientcmd"
)

type kindDriver struct {
	*executor.Kubernetes
	Core coretyped.CoreV1Interface
}

// Only run with a dedicated, explicitly selected local Kind context.
// Every test gets new management and workload records in its own namespace.
func kindEnvironment(t *testing.T) (store.Kube, *kindDriver, v.Target) {
	t.Helper()
	selected := os.Getenv("AGENTCD_E2E_CONTEXT")
	raw, err := clientcmd.LoadFromFile(os.Getenv("KUBECONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(selected, "kind-agentcd-") || raw.CurrentContext != selected {
		t.Fatal("dedicated kind-agentcd-* context required")
	}
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, selected, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	cfg.QPS = 150
	cfg.Burst = 250
	cfg.Timeout = 10 * time.Second
	core, err := coretyped.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ns, err := core.Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "agentcd-evidence-"}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := core.Namespaces().Delete(ctx, ns.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &ns.UID}}); err != nil {
			t.Error(err)
		}
	})
	db, err := store.NewKube(cfg, ns.Name)
	if err != nil {
		t.Fatal(err)
	}
	mapper, err := executor.NewDiscoveryMapper(cfg)
	if err != nil {
		t.Fatal(err)
	}
	d := &kindDriver{Kubernetes: &executor.Kubernetes{DB: db, Client: db.Client, Mapper: mapper}, Core: core}
	return db, d, v.Target{Namespace: ns.Name, App: "orders"}
}

func TestKindIdleSubscriptionReceipt(t *testing.T) {
	for _, stage := range []string{"receipt", "clear-receipt"} {
		t.Run(stage, func(t *testing.T) {
			db, d, app := kindEnvironment(t)
			now := time.Now().UTC()
			exerciseIdleReceipt(t, testEngine(t, db, d, &now), app, stage)
		})
	}
}

func TestKindExpiredDelegationReleasesReservation(t *testing.T) {
	db, d, app := kindEnvironment(t)
	ctx, now := t.Context(), time.Now().UTC()
	e := testEngine(t, db, d, &now)
	e.Clock = time.Now
	start := once(v.Action{Type: "decision"})
	start.Input.Target = &app
	r := applyCommand(t, e, key(now, "run"), start)
	ticks(t, e, 1)
	take := ctrl(r, "takeover")
	take.Input.LeaseSeconds = 5
	applyCommand(t, e, key(now, "take"), take)
	ticks(t, e, 1)
	held, err := e.Run(ctx, "agent", r.RunID)
	if err != nil || held.Run.Control.LeaseUntil == nil {
		t.Fatal("delegation failed", err, held)
	}
	slow := &slowDispatchReceipt{Store: db, delay: func(ctx context.Context, _ time.Time) error {
		select {
		case <-time.After(time.Until(*held.Run.Control.LeaseUntil) + 20*time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	e.DB = slow
	zero := 0
	a := v.Action{Type: "deploy", Name: "orders", Track: "stable", Replicas: &zero, Image: "agentcd-orders:v1", Port: 8080}
	cmd := v.Command{Kind: "operation", Input: v.Input{RunID: held.RunID, BaseRevision: held.Revision, Epoch: held.Epoch, Action: &a}}
	id := key(now, "manual")
	submitted := applyCommand(t, e, id, cmd)
	ticks(t, e, 2)
	now = time.Now().UTC()
	e = testEngine(t, db, d, &now)
	out := applyCommand(t, e, id, cmd)
	op := out.Run.Find(submitted.OperationID)
	if !slow.delayed || !out.Replayed || op == nil || op.Sent || op.Code != "NOT_DISPATCHED" || op.State != v.Cancelled || out.Run.Control.Mode != v.Suspended {
		t.Fatalf("late operation not cancelled durably: delayed=%t replayed=%t op=%+v", slow.delayed, out.Replayed, op)
	}
	if _, err = db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace(app.Namespace).Get(ctx, a.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no live deployment: %v", err)
	}
	if _, err = db.Get(ctx, store.Bindings, a.Resource().BindingName(app.Namespace)); !errors.Is(err, store.NotFound) {
		t.Fatalf("expected no unused binding: %v", err)
	}
}

func TestKindInterruptions(t *testing.T) {
	for _, stage := range boundaries {
		t.Run(stage, func(t *testing.T) {
			db, d, app := kindEnvironment(t)
			now := time.Now().UTC()
			zero := 0
			action := v.Action{Type: "deploy", Name: "orders", Track: "stable", Replicas: &zero, Image: "agentcd-orders:v1", Port: 8080}
			cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &action}}
			out := exerciseBoundary(t, db, d, stage, cmd, now)
			op := out.Run.Steps[0]
			row, err := db.Get(t.Context(), store.Targets, app.ID())
			if err != nil {
				t.Fatal(err)
			}
			if stage == "dispatch" {
				if op.State != v.Unknown || out.RunState != v.Paused {
					t.Fatal("missing effect was inferred as successful")
				}
				t.Logf("stage=%s run=%s operation=%s state=%s rv=%s", stage, out.RunID, op.ID, op.State, row.Version)
				return
			}
			if out.RunState != v.Completed || op.State != v.Succeeded || op.Change.UID == "" {
				t.Fatalf("recovery failed: %+v", op)
			}
			t.Logf("stage=%s run=%s operation=%s state=%s rv=%s object=%s generation=%v", stage, out.RunID, op.ID, op.State, row.Version, op.Change.UID, op.Result["generation"])
			if op.Result["generation"] != float64(1) {
				t.Fatal("unexpected repeated write")
			}
			if stage == "effect" {
				// A GET on restart proves the managed fields, but cannot prove
				// that other fields were unchanged since the create response.
				e := testEngine(t, db, d, &now)
				applyCommand(t, e, key(now, "delete-uncertain"), v.Command{Kind: "control", Input: v.Input{
					RunID: out.RunID, BaseRevision: out.Revision, Epoch: out.Epoch, Control: "rollback",
				}})
				ticks(t, e, 6)
				after, err := e.readRun(t.Context(), out.RunID)
				if err != nil || after.State != v.Failed || after.Steps[len(after.Steps)-1].Code != "RESOURCE_DRIFT" {
					t.Fatal("rollback removed an object without its original creation fingerprint", err)
				}
				live, err := db.Client.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).
					Namespace(app.Namespace).Get(t.Context(), "orders", metav1.GetOptions{})
				if err != nil || string(live.GetUID()) != op.Change.UID {
					t.Fatal("the recovered object was not preserved", err)
				}
			}
		})
	}
}

func TestKindStatusCASAndCutoff(t *testing.T) {
	db, d, app := kindEnvironment(t)
	now := time.Now().UTC().Truncate(time.Second)
	e := testEngine(t, db, d, &now)
	cmd := v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &v.Action{Type: "wait", Seconds: 2}}}
	result := applyCommand(t, e, key(now, "expiry"), cmd)
	ticks(t, e, 1)
	row, state, err := e.target(t.Context(), app, false)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Second)
	ticks(t, e, 2)
	if _, err = db.Update(t.Context(), store.Targets, row, state); !errors.Is(err, store.Conflict) {
		t.Fatalf("stale update: %v", err)
	}
	now = now.Add(31 * 24 * time.Hour)
	if err = e.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Get(t.Context(), store.Requests, v.RequestName("agent", result.RequestID)); !errors.Is(err, store.NotFound) {
		t.Fatalf("request was not collected: %v", err)
	}
	e = testEngine(t, db, d, &now)
	e.Retention = 90 * 24 * time.Hour
	_, err = e.Submit(t.Context(), "agent", result.RequestID, cmd)
	checkError(t, err, "REQUEST_ID_EXPIRED")
	old, err := e.Run(t.Context(), "agent", result.RunID)
	if err != nil || old.RunState != v.Completed {
		t.Fatal("history lost")
	}
	t.Logf("CAS conflict confirmed, 31d collected, restart 90d rejected %s", result.RequestID)
}
