//go:build integration

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestKindClaimOnlyBecomesPermanentAfterObservedWrite(t *testing.T) {
	for _, tc := range []string{"rejected", "prepare-interrupted", "uncertain", "confirmed"} {
		t.Run(tc, func(t *testing.T) {
			db, k, app := kindEnvironment(t)
			now := time.Now().UTC()
			e := testEngine(t, db, k, &now)
			targetB := v.Target{Namespace: app.Namespace, App: "other"}
			route := v.Action{Type: "ingress", Name: "shared", Service: "orders", Host: "isolated.test", Path: "/orders", Port: 8080}
			kind := schema.GroupVersionResource{Group: "networking.k8s.io", Version: "v1", Resource: "ingresses"}
			api := db.Client.Resource(kind).Namespace(app.Namespace)
			// The existing route is not yet owned by either release target.
			object := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": map[string]any{"name": "shared"},
				"spec": map[string]any{"rules": []any{map[string]any{"host": "isolated.test", "http": map[string]any{"paths": []any{
					map[string]any{"pathType": "Prefix", "path": "/initial", "backend": map[string]any{"service": map[string]any{"name": "orders", "port": map[string]any{"number": int64(8080)}}}},
				}}}}},
			}}
			prior, err := api.Create(t.Context(), object, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			run := func(id string, owner v.Target, a v.Action) *v.Run {
				t.Helper()
				reply := applyCommand(t, e, key(now, id), v.Command{Kind: "operation", Input: v.Input{Target: &owner, Action: &a}})
				ticks(t, e, 3)
				r, err := e.readRun(t.Context(), reply.RunID)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			switch tc {
			case "rejected":
				bad := route
				bad.Path = "/bad/../bad"
				if r := run("bad", app, bad); r.State != v.Failed || r.Steps[0].Code != "INVALID_RESOURCE" {
					t.Fatal("invalid ingress was not rejected")
				}
			case "prepare-interrupted":
				applyCommand(t, e, key(now, "reserve"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &route}})
				task := &executor.Task{Target: app, Action: route, Actor: "agent", Op: v.Operation{ID: "op-reservation", State: v.Started}}
				if err = k.Prepare(t.Context(), task); err != nil {
					t.Fatal(err)
				}
			case "confirmed":
				if r := run("confirmed", app, route); r.State != v.Completed {
					t.Fatal("claim was not confirmed")
				}
			case "uncertain":
				e.Driver = &ambiguousWrite{Driver: k}
				if r := run("unknown", app, route); len(r.Blockers()) != 1 {
					t.Fatal("uncertain dispatch lost its blocker")
				}
			}
			e = testEngine(t, db, k, &now)
			if tc == "prepare-interrupted" {
				_, s, err := e.target(t.Context(), app, false)
				if err != nil {
					t.Fatal(err)
				}
				applyCommand(t, e, key(now, "stop"), ctrl(v.Response{RunID: s.Run.ID, Revision: s.Run.Revision, Epoch: s.Run.Control.Epoch}, "cancel"))
				ticks(t, e, 2)
			}
			result := run("other", targetB, route)
			if tc == "rejected" || tc == "prepare-interrupted" {
				if result.State != v.Completed || result.Steps[0].Change.UID != string(prior.GetUID()) {
					t.Fatalf("unused claim blocked legitimate update, state=%s code=%s", result.State, result.Steps[0].Code)
				}
			} else if result.Steps[0].Sent || result.Steps[0].Code != "OWNERSHIP_CONFLICT" {
				t.Fatal("a confirmed or ambiguous claim was released")
			}
			t.Logf("first owner=%s, subsequent owner state=%s code=%s", tc, result.State, result.Steps[0].Code)
		})
	}
}

type revokePreparedGrant struct {
	executor.Driver
	db    store.Kube
	grant store.Record
}

func (d revokePreparedGrant) Prepare(ctx context.Context, task *executor.Task) error {
	if err := d.Driver.Prepare(ctx, task); err != nil {
		return err
	}
	return d.db.Delete(ctx, store.Policies, d.grant)
}

func TestKindPolicyRevokedAfterResourceClaim(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	grant, err := db.Create(t.Context(), store.Policies, "write-orders", v.Policy{Rules: []v.Rule{{
		Subjects: []string{"agent"}, Apps: []string{app.App}, Namespaces: []string{app.Namespace},
		Actions: []string{"read", "operation", "service"}, Resources: map[string][]string{"Service": {"orders"}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	e := testEngine(t, db, revokePreparedGrant{Driver: k, db: db, grant: grant}, &now)
	e.Policy = policy.Engine{DB: db}
	a := v.Action{Type: "service", Name: "orders", Track: "stable", Port: 8080}
	r := applyCommand(t, e, key(now, "claim"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a}})
	ticks(t, e, 3)
	out, err := e.readRun(t.Context(), r.RunID)
	if err != nil || len(out.Steps) != 1 || out.Steps[0].Sent || out.Steps[0].Code != "FORBIDDEN" || out.State != v.Failed {
		t.Fatal("service dispatch did not stop after revocation", err)
	}
	if _, err = db.Get(t.Context(), store.Bindings, a.Resource().BindingName(app.Namespace)); !errors.Is(err, store.NotFound) {
		t.Fatal("unused claim was retained", err)
	}
	if _, err = k.Core.Services(app.Namespace).Get(t.Context(), a.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("service was created after revocation", err)
	}
	t.Logf("removed ReleasePolicy %s after Prepare, operation %s left no claim and no Service", grant.UID, out.Steps[0].ID)
}

func TestKindReadOnlyTargetReturnsEmptyLists(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	_, err := db.Create(t.Context(), store.Policies, "observer", v.Policy{Rules: []v.Rule{{
		Subjects: []string{"observer"}, Namespaces: []string{app.Namespace}, Apps: []string{app.App}, Actions: []string{"read"},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	e := testEngine(t, db, k, &now)
	e.Policy = policy.Engine{DB: db}
	out, err := e.Target(t.Context(), "observer", app)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Allowed []string                        `json:"allowedActions"`
		Live    struct{ Resources, Pods []any } `json:"live"`
	}
	data, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Allowed == nil || len(decoded.Allowed) != 0 || decoded.Live.Resources == nil || decoded.Live.Pods == nil {
		t.Fatalf("empty target is not iterable by a read-only agent: %s", data)
	}
}

type prepareUntilTimeout struct{ executor.Driver }

func (d prepareUntilTimeout) Prepare(ctx context.Context, task *executor.Task) error {
	if err := d.Driver.Prepare(ctx, task); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func TestKindPreparationTimeoutReleasesUnusedClaim(t *testing.T) {
	db, k, app := kindEnvironment(t)
	now := time.Now().UTC()
	e := testEngine(t, db, prepareUntilTimeout{k}, &now)
	e.Clock = time.Now
	a := v.Action{Type: "service", Name: "shared", Track: "stable", Port: 8080}
	first := applyCommand(t, e, key(now, "time-out"), v.Command{Kind: "operation", Input: v.Input{Target: &app, Action: &a, Timeout: 1}})
	ticks(t, e, 3)
	out, err := e.readRun(t.Context(), first.RunID)
	if err != nil || len(out.Steps) != 1 || out.Steps[0].Sent || out.Steps[0].Code != "TIMEOUT" || out.State != v.Failed {
		t.Fatal("preparation did not time out as expected", err)
	}
	e.Driver = k
	other := v.Target{Namespace: app.Namespace, App: "second"}
	second := applyCommand(t, e, key(now, "other-owner"), v.Command{Kind: "operation", Input: v.Input{Target: &other, Action: &a}})
	ticks(t, e, 3)
	out, err = e.readRun(t.Context(), second.RunID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("without restart, second owner state=%s code=%s", out.State, out.Steps[0].Code)
	if out.State != v.Completed {
		t.Fatal("timed-out preparation blocked the next owner")
	}
}
