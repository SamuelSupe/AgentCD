package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Keep the serialization boundary. The counts below are logical store calls,
// not Kubernetes HTTP requests (a List may take more than one page).
type countedStore struct {
	store.Store
	gets, lists, writes int
}

func (s *countedStore) Get(ctx context.Context, kind, name string) (store.Record, error) {
	s.gets++
	return s.Store.Get(ctx, kind, name)
}
func (s *countedStore) List(ctx context.Context, kind string) ([]store.Record, error) {
	s.lists++
	return s.Store.List(ctx, kind)
}
func (s *countedStore) Update(ctx context.Context, kind string, row store.Record, status any) (store.Record, error) {
	s.writes++
	return s.Store.Update(ctx, kind, row, status)
}

func fixtureRecord(t testing.TB, db store.Store, kind, name string, spec, status any) {
	t.Helper()
	rec, err := db.Create(t.Context(), kind, name, spec)
	if err == nil && status != nil {
		_, err = db.Update(t.Context(), kind, rec, status)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func benchmarkEngine(b *testing.B) (*Engine, *countedStore, *v.Run) {
	db := memory()
	// One matching rule at the end of a multi-team policy. All lookups are
	// real policy checks rather than calls through the permissive test stub.
	rules := make([]v.Rule, 24)
	for i := range rules {
		rules[i] = v.Rule{
			Subjects: []string{fmt.Sprintf("agent-%02d", i)}, Namespaces: []string{target.Namespace},
			Apps: []string{"*"}, Actions: []string{"*"}, Resources: map[string][]string{"Deployment": {"*"}},
		}
	}
	rules[len(rules)-1].Subjects = []string{"agent"}
	fixtureRecord(b, db, store.Policies, "teams", v.Policy{Rules: rules}, nil)
	var plan v.Plan
	for i := range 24 {
		plan.Steps = append(plan.Steps, v.Step{ID: fmt.Sprintf("inspect%d", i), Action: v.Action{Type: "observe", Name: "orders"}})
	}
	plan.Steps = append(plan.Steps, v.Step{ID: "review", Action: v.Action{Type: "decision"}})
	var current *v.Run
	for i := range 16 {
		app := managedApp()
		if i > 0 {
			app.Target.App = fmt.Sprintf("orders-%02d", i)
		}
		t := app.Target
		fixtureRecord(b, db, store.Applications, applicationName(t), app, nil)
		var r *v.Run
		parent := ""
		count := 1
		if i == 0 {
			count = 12
		}
		for j := range count {
			id := fmt.Sprintf("run-%02d-%02d", i, j)
			r = &v.Run{ID: id, Target: t, Subject: "agent", State: v.Completed, Sequence: 55, Revision: 1, Plan: plan, Created: origin, EndedAt: &origin, Control: v.Control{Holder: "agent", Mode: v.Managed, Epoch: 1}}
			for n, s := range plan.Steps {
				a := workflow.Start(r, s, 1, 1, 1, "agent", origin)
				a.State, a.Sent, a.EndedAt, a.ChangedAt = v.Succeeded, true, &origin, int64(n+1)
				a.Result = map[string]any{"name": "orders", "ready": true, "replicas": 2, "detail": strings.Repeat("x", 512)}
				r.Steps = append(r.Steps, a)
			}
			r.Release = &v.ReleaseRecord{Parent: parent, Result: "Promoted", Candidate: v.VersionRef{RunID: id, Version: fmt.Sprintf("v%d", j+1)}, PromotedAt: &origin}
			if i == 0 && j == count-1 {
				r.Steps[len(r.Steps)-1] = workflow.Start(r, plan.Steps[len(plan.Steps)-1], 1, 1, 1, "agent", origin)
				r.State, r.EndedAt, r.Release.PromotedAt, r.Release.Result = v.WaitingDecision, nil, nil, "InProgress"
				current = r
			}
			parent = id
			rev := v.Revision{RunID: id, Author: "agent", Number: 1, Plan: plan}
			r.Revisions = []string{v.RevisionName(r.ID, 1, v.Digest(rev))}
			fixtureRecord(b, db, store.Revisions, r.Revisions[0], rev, nil)
			fixtureRecord(b, db, store.Runs, id, v.RunRef{ID: id, Target: t, Subject: "agent"}, r)
		}
		fixtureRecord(b, db, store.Targets, t.ID(), t, v.TargetState{Run: r, Application: &v.ApplicationState{Mode: "active", LastRelease: parent}})
	}
	meter := &countedStore{Store: db}
	e := New(meter, policy.Engine{DB: meter}, &appDriver{})
	e.Clock = func() time.Time { return origin }
	e.active[target.ID()] = targetSchedule{}
	return e, meter, current
}

func BenchmarkController(b *testing.B) {
	for _, name := range []string{"Applications16", "History12", "Context", "UnchangedCursor", "WaitingTick", "IdleDecision", "PlanGrants", "ProjectUnchanged"} {
		b.Run(name, func(b *testing.B) {
			e, db, r := benchmarkEngine(b)
			ctx := b.Context()
			if name == "IdleDecision" {
				row, st, err := e.target(ctx, target, false)
				if err != nil {
					b.Fatal(err)
				}
				st.Run.Release, st.Application = nil, nil
				if _, err = db.Update(ctx, store.Targets, row, st); err != nil {
					b.Fatal(err)
				}
			}
			token := cursor(r)
			// Warm the immutable revision cache outside the measured region.
			if err := e.tick(ctx, target.ID()); err != nil {
				b.Fatal(err)
			}
			rec, st, err := e.target(ctx, target, false)
			if err != nil {
				b.Fatal(err)
			}
			db.gets, db.lists, db.writes = 0, 0, 0
			b.ReportAllocs()
			for b.Loop() {
				switch name {
				case "Applications16":
					out, err := e.Applications(ctx, "agent", "", 16)
					if err != nil || len(out["items"].([]map[string]any)) != 16 {
						b.Fatal(err)
					}
				case "History12":
					out, err := e.ReleaseHistory(ctx, "agent", target, "", 12)
					if err != nil || len(out["items"].([]map[string]any)) != 12 {
						b.Fatal(err)
					}
				case "Context":
					out, err := e.Context(ctx, "agent", r.ID, "summary")
					if err != nil || out["cursor"] != token {
						b.Fatal(err)
					}
				case "UnchangedCursor":
					out, err := e.Changes(ctx, "agent", r.ID, token, 0)
					if err != nil || out.Changed {
						b.Fatal(err)
					}
				case "WaitingTick", "IdleDecision":
					if err := e.tick(ctx, target.ID()); err != nil {
						b.Fatal(err)
					}
				case "PlanGrants":
					if err := policy.CheckPlan(ctx, e.Policy, "agent", target, r.Plan); err != nil {
						b.Fatal(err)
					}
				case "ProjectUnchanged":
					if _, err := e.project(ctx, rec, &st); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(db.gets)/float64(b.N), "get/op")
			b.ReportMetric(float64(db.lists)/float64(b.N), "list/op")
			if db.writes != 0 {
				b.Fatalf("unexpected writes: %d", db.writes)
			}
		})
	}
}

func BenchmarkArtifactCatalog(b *testing.B) {
	for _, op := range []string{"FirstPage", "FirstPageCold", "UnchangedSync", "UnchangedSyncCold"} {
		b.Run(op, func(b *testing.B) {
			db := &countedStore{Store: memory()}
			app := autoApp()
			fixtureRecord(b, db, store.Applications, applicationName(target), app, nil)
			e := New(db, allow{}, &appDriver{})
			e.Clock = func() time.Time { return origin }
			const catalogSize = 128
			pins := make(map[string]string, catalogSize)
			for i := range catalogSize {
				pins[fmt.Sprintf("v%03d", i)] = fmt.Sprintf("sha256:%064x", i+1)
			}
			ctx := b.Context()
			if added, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins); err != nil || added != len(pins) || denied != 0 {
				b.Fatal(added, denied, err)
			}
			db.gets, db.lists, db.writes = 0, 0, 0
			b.ReportAllocs()
			for b.Loop() {
				// Cold includes creating a fresh engine with an empty cache.
				if strings.HasSuffix(op, "Cold") {
					e = New(db, allow{}, &appDriver{})
					e.Clock = func() time.Time { return origin }
				}
				if strings.HasPrefix(op, "FirstPage") {
					page, err := e.Artifacts(ctx, "agent", target, "", 30)
					if err != nil || page["total"] != len(pins) || page["next"] != "v029" {
						b.Fatal(err, page["total"], page["next"])
					}
				} else if added, denied, err := e.SyncArtifacts(ctx, target, *app.ArtifactSource, pins); err != nil || added != 0 || denied != 0 {
					b.Fatal(added, denied, err)
				}
			}
			if db.writes != 0 || db.gets != 2*b.N {
				b.Fatalf("expected two reads and no writes per request, got %d reads, %d writes for %d requests", db.gets, db.writes, b.N)
			}
			b.ReportMetric(float64(db.gets)/float64(b.N), "gets/op")
			b.ReportMetric(float64(db.writes)/float64(b.N), "writes/op")
		})
	}
}
