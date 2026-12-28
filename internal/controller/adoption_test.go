package controller

import (
	"context"
	"errors"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

type adoptionFixture struct {
	appDriver
	uid string
}

func (d *adoptionFixture) InspectAdoption(_ context.Context, a v.Application, _ string) (v.VersionRef, error) {
	artifact := a.Versions[0]
	return v.VersionRef{
		Version: artifact.Version, Image: artifact.Image, Replicas: artifact.Replicas,
		Slot: a.Slots[0], ArtifactDigest: v.Digest(artifact),
		Adopted: &v.Adoption{ServiceSelectorDigest: "original", Resources: []v.Baseline{
			{Resource: v.Resource{Kind: "Deployment", Name: a.Slots[0].Deployment}, UID: d.uid},
			{Resource: v.Resource{Kind: "Service", Name: a.Service}, UID: "service"},
		}},
	}, nil
}

type adoptionFault struct {
	store.Store
	at string
}

var errLostAdoption = errors.New("leader interrupted")

func (db *adoptionFault) Update(ctx context.Context, kind string, row store.Record, input any) (store.Record, error) {
	state, ok := input.(v.TargetState)
	committing := ok && kind == store.Targets && state.Pending != nil
	if committing && db.at == "before commit" {
		return store.Record{}, errLostAdoption
	}
	rec, err := db.Store.Update(ctx, kind, row, input)
	if err == nil && (committing && db.at == "lost commit" || kind == store.Bindings && db.at == "partial projection") {
		return store.Record{}, errLostAdoption
	}
	return rec, err
}

func TestAdoptionRecoveryRespectsCommitBoundary(t *testing.T) {
	for _, at := range []string{"before commit", "lost commit", "partial projection"} {
		t.Run(at, func(t *testing.T) {
			ctx, now, db := t.Context(), origin, memory()
			app := managedApp()
			app.Strategy, app.Percentages, app.Route, app.Risk.MaxStepPercent = "blueGreen", nil, nil, 100
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
			d := &adoptionFixture{uid: "original-deployment"}
			e := testEngine(t, &adoptionFault{Store: db, at: at}, d, &now)
			p, err := e.AdoptionPlan(ctx, "agent", target, "")
			if err != nil {
				t.Fatal(err)
			}
			id := key(now, "adopt")
			cmd := v.Command{Kind: "adopt", Input: v.Input{Target: &target, ReleaseVersion: p.Stable.Version, PreviewDigest: p.PreviewDigest, Reason: "verified live resources"}}
			if _, err = e.Submit(ctx, "agent", id, cmd); !errors.Is(err, errLostAdoption) {
				t.Fatal("fault not reached", err)
			}
			claims, err := db.List(ctx, store.Bindings)
			if err != nil || len(claims) != 2 {
				t.Fatal("missing reservation", err)
			}
			// A replacement workload between attempts invalidates the old
			// preview. An already committed adoption must retain the old UID.
			d.uid = "recreated"
			e = testEngine(t, db, d, &now)
			_, s, err := e.target(ctx, target, false)
			if err != nil || s.Pending != nil || len(s.AdoptionClaims) != 0 {
				t.Fatal("dangling adoption", err)
			}
			reply, err := e.Submit(ctx, "agent", id, cmd)
			claims, _ = db.List(ctx, store.Bindings)
			if at == "before commit" {
				checkError(t, err, "PREVIEW_STALE")
				if len(claims) != 0 || s.Application != nil || s.Run != nil {
					t.Fatal("rejected adoption left claims or a head")
				}
				return
			}
			if err != nil || !reply.Replayed || reply.RunState != v.Completed || s.Application.Generation != 1 || s.Application.Stable.RunID != reply.RunID || len(claims) != 2 {
				t.Fatal("adoption not recovered exactly once", err)
			}
			for _, claim := range claims {
				var b v.Binding
				var grant v.BindingState
				if err = claim.Decode(&b, &grant); err != nil {
					t.Fatal(err)
				}
				if b.Resource.Kind == "Deployment" {
					if grant.UID != "original-deployment" {
						t.Fatal("switched Deployment UID")
					}
				} else if grant.UID != "service" || grant.Original == nil || grant.Original.DeploymentUID != "original-deployment" || grant.Original.SelectorDigest != "original" {
					t.Fatal("lost original Service backend")
				}
			}
		})
	}
}
