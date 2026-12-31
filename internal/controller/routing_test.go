package controller

import (
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
)

func runningContainerStatuses(containers any) []any {
	var statuses []any
	for _, raw := range containers.([]any) {
		ct := raw.(M)
		statuses = append(statuses, M{
			"name": ct["name"], "image": ct["image"], "ready": true, "started": true, "imageID": "sha256:loader-runtime",
			"state": M{"running": M{}},
		})
	}
	return statuses
}

// Start from an adopted Service so both the original selector and the
// following two ordinary managed slots are exercised.
func plainBlueGreen(t *testing.T, hpa bool) (*Engine, *managedPinCluster, v.Application, *time.Time) {
	t.Helper()
	return adoptedBlueGreen(t, hpa, "")
}

func adoptedBlueGreen(t *testing.T, hpa bool, config string) (*Engine, *managedPinCluster, v.Application, *time.Time) {
	t.Helper()
	db, now := memory(), origin
	cluster := newManagedPinCluster(t)
	cluster.seedAdopted("", "build-41")
	app := managedPinApp("", false)
	app.IdleSlot, app.Rebaseline = nil, nil
	app.Versions[1].Image, app.Versions[2].Image = "shop:v2", "shop:v3"
	if hpa {
		app.Autoscaling = cluster.seedHPA("first")
	}
	if config != "" {
		if config == "orders-v1" {
			for i := range app.Versions {
				art := &app.Versions[i]
				art.ConfigMap, art.Config = "orders-"+art.Version, map[string]string{"VERSION": art.Version}
			}
		}
		cluster.mu.Lock()
		main := cluster.objects["deployments"]["first"]["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
		main["envFrom"] = []any{M{"configMapRef": M{"name": config}}}
		cluster.objects["configmaps"] = map[string]M{config: {
			"apiVersion": "v1", "kind": "ConfigMap", "immutable": true, "data": M{"VERSION": "v1"},
			"metadata": M{"name": config, "namespace": "shop", "uid": "uid-" + config, "resourceVersion": "1"},
		}}
		cluster.reconcileLocked()
		cluster.mu.Unlock()
	}
	updateAppRecord(t, db, app)
	k := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
	e := testEngine(t, db, k, &now)
	adoptPinBaseline(t, e, &now, "v1")
	return e, cluster, app, &now
}

func (cluster *managedPinCluster) addForeignBackend() {
	cluster.addBackendWithLabels(M{"agentcd.io/app": target.App, "agentcd.io/track": "green", "agentcd.io/workload": "other"})
}

func (cluster *managedPinCluster) addBackendWithLabels(labels M) {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	other := clone(cluster.objects["deployments"]["first"])
	meta, spec := other["metadata"].(M), other["spec"].(M)
	meta["name"], meta["uid"] = "other", "uid-other"
	spec["selector"] = M{"matchLabels": M{"agentcd.io/workload": "other"}}
	spec["template"].(M)["metadata"] = M{"labels": labels}
	cluster.objects["deployments"]["other"] = other
	cluster.reconcileLocked()
}

// Simulate Pod admission changing one actual backend without altering the
// Deployment, the owner chain, the ReplicaSet or any readiness conditions.
func (cluster *managedPinCluster) changeBackend(slot, field string) {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	cluster.mutatePod = func(dep string, index int, pod M) {
		if dep == slot && index == 0 {
			main := pod["spec"].(M)["containers"].([]any)[0].(M)
			switch field {
			case "image":
				main["image"] = "shop:external"
			case "runtime":
				pod["status"].(M)["containerStatuses"].([]any)[0].(M)["image"] = "docker.io/library/shop:old"
			case "generation":
				pod["metadata"].(M)["generation"] = int64(5)
				pod["status"].(M)["observedGeneration"] = int64(4)
			case "envFrom":
				main["envFrom"] = []any{M{"configMapRef": M{"name": "external"}}}
			}
		}
	}
	cluster.reconcileLocked()
}

func TestReleaseRejectsMismatchedReadyPod(t *testing.T) {
	for _, tc := range []struct{ stage, field string }{
		{"adoption", "image"}, {"adoption", "runtime"}, {"before-switch", "image"}, {"before-switch", "generation"},
		{"gate", "image"}, {"gate", "runtime"}, {"gate", "generation"}, {"stable", "envFrom"}, {"stable", "runtime"},
	} {
		stage := tc.stage
		t.Run(stage+"/"+tc.field, func(t *testing.T) {
			ctx := t.Context()
			if stage == "adoption" {
				cluster := newManagedPinCluster(t)
				cluster.seedAdopted("", "build-41")
				cluster.changeBackend("first", tc.field)
				k := &executor.Kubernetes{Client: cluster.client}
				app := managedPinApp("", false)
				app.Rebaseline = nil
				_, err := k.InspectAdoption(ctx, app, "v1")
				checkError(t, err, "RESOURCE_DRIFT")
				return
			}
			e, cluster, app, now := plainBlueGreen(t, stage == "gate")
			k := e.Driver.(*executor.Kubernetes)
			if stage == "stable" {
				promoteVersion(t, e, now, "v2")
				cluster.changeBackend("second", tc.field)
				_, state, err := e.target(ctx, target, false)
				if err != nil {
					t.Fatal(err)
				}
				ref := *state.Application.Stable
				checkError(t, k.CheckStable(ctx, app, ref), "RESOURCE_DRIFT")
				view, err := k.ObserveStable(ctx, app, ref)
				field := "runningPodMismatch"
				if tc.field == "runtime" {
					field = "runningPodRuntime"
					if view.ObservedVersion != "" {
						t.Fatalf("stale running image reported as %s", view.ObservedVersion)
					}
				}
				if err != nil || view.Health != "Unhealthy" || !slices.ContainsFunc(view.Differences, func(d v.Difference) bool {
					return d.Field == field
				}) {
					t.Fatalf("unverified Pod missing from live inspection: %+v %v", view, err)
				}
				return
			}
			p, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !p.Allowed {
				t.Fatalf("plan: %v %+v", err, p.Findings)
			}
			sub := applyCommand(t, e, key(*now, "release-v2"), v.Command{Kind: "release", Input: v.Input{
				Target: &target, ReleaseVersion: "v2", PreviewDigest: p.PreviewDigest,
			}})
			if stage == "before-switch" {
				cluster.changeBackend("second", tc.field)
			}
			ticks(t, e, 24)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if stage == "gate" {
				if run.RunState != v.WaitingDecision {
					t.Fatalf("did not reach review: %+v", run.Run.Steps)
				}
				cluster.changeBackend("second", tc.field)
				e = recoverTemplateEngine(t, e)
				*now = now.Add(time.Second)
				_, err = e.Submit(ctx, "agent", key(*now, "decide-drifted"), v.Command{Kind: "decide", Input: v.Input{
					RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
					StepID: "review100", Iteration: 1, Decision: "continue", BusinessVerdict: "Passed",
					Reason: "promote candidate", EvidenceRefs: []string{"obs:v2"},
				}})
				checkError(t, err, "RESOURCE_DRIFT")
				current, err := e.Run(ctx, "agent", run.RunID)
				if err != nil || current.RunState != v.WaitingDecision {
					t.Fatalf("failed decision advanced the run: %s %v", current.RunState, err)
				}
				cluster.changeBackend("second", "")
				if err := k.VerifyGate(ctx, current.Run); err != nil {
					t.Fatalf("gate remained blocked after status converged: %v", err)
				}
				return
			}
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			if !v.JSONEqual(cluster.objects["services"]["public"]["spec"].(M)["selector"], M{"legacy": "blue"}) ||
				!slices.ContainsFunc(run.Run.Steps, func(s v.Attempt) bool { return s.State == v.Failed && s.Code == "RESOURCE_DRIFT" }) {
				t.Fatalf("cutover did not reject the changed Pod: %+v", run.Run.Steps)
			}
		})
	}
}

func advanceReleaseThrough(t *testing.T, e *Engine, runID, step string) {
	t.Helper()
	for range 20 {
		ticks(t, e, 1)
		r, err := e.Run(t.Context(), "agent", runID)
		if err != nil {
			t.Fatal(err)
		}
		if steps := r.Run.Steps; len(steps) > 0 && steps[len(steps)-1].StepID == step && steps[len(steps)-1].State == v.Succeeded {
			return
		}
	}
	t.Fatalf("release did not complete %s", step)
}

func TestDeploymentPatrolDoesNotInferUnverifiedVersions(t *testing.T) {
	for _, issue := range []string{"adopted-config", "managed-config", "extra-reference", "stale-runtime"} {
		t.Run(issue, func(t *testing.T) {
			ctx := t.Context()
			e, cluster, app, now := adoptedBlueGreen(t, true, "orders-v1")
			if issue != "adopted-config" {
				promoteVersion(t, e, now, "v2")
			}
			_, state, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			ref := *state.Application.Stable
			cluster.mu.Lock()
			switch issue {
			case "stale-runtime":
				// A different catalog entry matches the new spec, but the
				// kubelet still reports the previous running image.
				main := cluster.objects["pods"]["second-pod-0"]["spec"].(M)["containers"].([]any)[0].(M)
				main["image"], main["envFrom"] = "shop:v3", []any{M{"configMapRef": M{"name": "orders-v3"}}}
			case "extra-reference":
				main := cluster.objects["deployments"]["second"]["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
				main["envFrom"] = append(main["envFrom"].([]any), M{"prefix": "EXTRA_", "configMapRef": M{"name": "other"}})
				cluster.reconcileLocked()
			default:
				cluster.objects["configmaps"][ref.ConfigMap]["metadata"].(M)["uid"] = "replacement"
			}
			cluster.mu.Unlock()
			observed, err := e.Driver.(*executor.Kubernetes).ObserveStable(ctx, app, ref)
			if err != nil || observed.ObservedVersion != "" || observed.Status != "Drifted" {
				t.Fatalf("executor inferred an unverified version: %+v %v", observed, err)
			}
			view, err := e.Inspect(ctx, "agent", target)
			if err != nil || view.StableVersion != ref.Version || view.ObservedVersion != "" || len(view.Running) == 0 ||
				slices.ContainsFunc(view.Running, func(p v.PodVersion) bool { return p.Version != "" || p.Image == "shop:v3" && p.Ready != 0 }) {
				t.Fatalf("inspection inferred an unverified running version: %+v %v", view, err)
			}
		})
	}
}

func TestDeploymentPatrolSeparatesUnverifiedPodConfig(t *testing.T) {
	e, cluster, _, now := adoptedBlueGreen(t, true, "orders-v1")
	promoteVersion(t, e, now, "v2")
	view, err := e.Inspect(t.Context(), "agent", target)
	if err != nil || len(view.Running) != 1 || view.Running[0].Version != "v2" || view.Running[0].Ready != 2 {
		t.Fatalf("expected two confirmed v2 Pods: %+v %v", view.Running, err)
	}
	// Admission changes only one Pod. The unprefixed artifact reference,
	// Deployment, image and Kubernetes readiness are unchanged.
	cluster.mu.Lock()
	main := cluster.objects["pods"]["second-pod-0"]["spec"].(M)["containers"].([]any)[0].(M)
	main["envFrom"] = append(main["envFrom"].([]any), M{"prefix": "EXTRA_", "configMapRef": M{"name": "other"}})
	cluster.mu.Unlock()
	view, err = e.Inspect(t.Context(), "agent", target)
	if err != nil || view.Status != "Drifted" || len(view.Running) != 2 ||
		view.Running[0].Version != "v2" || view.Running[1].Version != "" {
		t.Fatalf("admitted Pod counted as a confirmed revision: %+v %v", view, err)
	}
	for _, group := range view.Running {
		if group.Replicas != 1 || group.Ready != 1 || group.Image != "shop:v2" || group.ConfigMap != "orders-v2" {
			t.Fatalf("lost observed runtime facts: %+v", view.Running)
		}
	}
}

func changePublicService(cluster *managedPinCluster, issue string) {
	cluster.mu.Lock()
	defer cluster.mu.Unlock()
	svc := cluster.objects["services"]["public"]
	svc["metadata"].(M)["resourceVersion"] = "100"
	spec := svc["spec"].(M)
	switch issue {
	case "service-port":
		spec["ports"].([]any)[0].(M)["port"] = int64(9292)
	case "service-policy":
		spec["publishNotReadyAddresses"] = true
	}
}

func TestGateRejectsDriftedPublicService(t *testing.T) {
	for _, issue := range []string{"service-port", "service-policy"} {
		t.Run(issue, func(t *testing.T) {
			ctx := t.Context()
			e, cluster, _, now := plainBlueGreen(t, false)
			plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !plan.Allowed {
				t.Fatalf("preview: %v %+v", err, plan.Findings)
			}
			sub := applyCommand(t, e, key(*now, "v2"), v.Command{Kind: "release", Input: v.Input{
				Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest,
			}})
			ticks(t, e, 24)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil || run.RunState != v.WaitingDecision {
				t.Fatalf("gate not reached: %s %v", run.RunState, err)
			}
			changePublicService(cluster, issue)
			e = recoverTemplateEngine(t, e)
			checkError(t, e.Driver.(*executor.Kubernetes).VerifyGate(ctx, run.Run), "RESOURCE_DRIFT")
			*now = now.Add(time.Second)
			_, err = e.Submit(ctx, "agent", key(*now, "decide-drifted"), v.Command{Kind: "decide", Input: v.Input{
				RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch, StepID: "review100", Iteration: 1,
				Decision: "continue", BusinessVerdict: "Passed", Reason: "promote candidate", EvidenceRefs: []string{"obs:v2"},
			}})
			checkError(t, err, "RESOURCE_DRIFT")
			if after, err := e.Run(ctx, "agent", sub.RunID); err != nil || after.RunState != v.WaitingDecision {
				t.Fatalf("failed decision advanced the run: %s %v", after.RunState, err)
			}
		})
	}
}

func TestReleaseRechecksRetainedConfigBeforeSwitchAndApproval(t *testing.T) {
	for _, stage := range []string{"before-switch", "gate"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			e, cluster, _, now := adoptedBlueGreen(t, true, "orders-v1")
			promoteVersion(t, e, now, "v2")
			promoteVersion(t, e, now, "v3")
			plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !plan.Allowed {
				t.Fatalf("reuse preview: %v %+v", err, plan.Findings)
			}
			*now = now.Add(time.Second)
			sub := applyCommand(t, e, key(*now, "reuse-v2"), v.Command{Kind: "release", Input: v.Input{
				Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest,
			}})
			if stage == "gate" {
				ticks(t, e, 24)
			} else {
				advanceReleaseThrough(t, e, sub.RunID, "backends")
			}
			cluster.mu.Lock()
			cluster.objects["configmaps"]["orders-v2"]["metadata"].(M)["uid"] = "replacement"
			cluster.mu.Unlock()
			e = recoverTemplateEngine(t, e)
			if stage == "before-switch" {
				ticks(t, e, 24)
			}
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if stage == "gate" {
				if run.RunState != v.WaitingDecision {
					t.Fatalf("did not reach the gate: %+v", run.Run.Steps)
				}
				checkError(t, e.Driver.(*executor.Kubernetes).VerifyGate(ctx, run.Run), "RESOURCE_DRIFT")
				return
			}
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			if cluster.objects["services"]["public"]["spec"].(M)["selector"].(M)["agentcd.io/track"] != "blue" ||
				!slices.ContainsFunc(run.Run.Steps, func(s v.Attempt) bool { return s.State == v.Failed && s.Code == "RESOURCE_DRIFT" }) ||
				slices.ContainsFunc(run.Run.Steps, func(s v.Attempt) bool { return s.StepID == "switch" && s.State == v.Succeeded }) {
				t.Fatalf("replaced configuration reached production: %+v", run.Run.Steps)
			}
		})
	}
}

func TestReleaseRechecksDeploymentAndRoutesAfterRestart(t *testing.T) {
	for _, issue := range []string{"inherited-config", "runtime", "service-replaced", "service-port", "service-policy", "config-replaced"} {
		t.Run(issue, func(t *testing.T) {
			ctx := t.Context()
			config := ""
			if issue == "config-replaced" {
				config = "orders-v1"
			}
			e, cluster, _, now := adoptedBlueGreen(t, true, config)
			plan, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !plan.Allowed {
				t.Fatalf("preview: %v %+v", err, plan.Findings)
			}
			*now = now.Add(time.Second)
			sub := applyCommand(t, e, key(*now, "handoff"), v.Command{Kind: "release", Input: v.Input{
				Target: &target, ReleaseVersion: "v2", PreviewDigest: plan.PreviewDigest,
			}})
			after, blocked := "routed", "autoscaling"
			if issue == "inherited-config" {
				after, blocked = "candidate", "ready"
			}
			advanceReleaseThrough(t, e, sub.RunID, after)
			switch issue {
			case "inherited-config":
				// The Deployment and every ready Pod agree on the same extra
				// configuration, which never appeared in the reviewed artifact.
				cluster.mu.Lock()
				main := cluster.objects["deployments"]["second"]["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
				main["envFrom"] = []any{M{"configMapRef": M{"name": "other"}}}
				cluster.mu.Unlock()
				cluster.scaleSlot("second", 2)
			case "runtime":
				cluster.changeBackend("second", "runtime")
			case "service-port", "service-policy":
				changePublicService(cluster, issue)
			case "service-replaced":
				cluster.mu.Lock()
				cluster.objects["services"]["public"]["metadata"].(M)["uid"] = "replacement"
				cluster.reconcileLocked()
				cluster.mu.Unlock()
			case "config-replaced":
				cluster.mu.Lock()
				cluster.objects["configmaps"]["orders-v2"]["metadata"].(M)["uid"] = "replacement"
				cluster.mu.Unlock()
			}
			e = recoverTemplateEngine(t, e)
			ticks(t, e, 24)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil || !slices.ContainsFunc(run.Run.Steps, func(s v.Attempt) bool {
				return s.StepID == blocked && s.State == v.Failed && s.Code == "RESOURCE_DRIFT"
			}) {
				t.Fatalf("expected drift at %s: %v %+v", blocked, err, run.Run.Steps)
			}
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			if got := cluster.objects["horizontalpodautoscalers"]["orders-scaler"]["spec"].(M)["scaleTargetRef"].(M)["name"]; got != "first" {
				t.Fatalf("transferred capacity control to an unverified deployment: %v", got)
			}
			if issue != "service-replaced" && issue != "service-port" && issue != "service-policy" && !v.JSONEqual(cluster.objects["services"]["public"]["spec"].(M)["selector"], M{"legacy": "blue"}) {
				t.Fatal("candidate drift prevented recovery of the original Service")
			}
			if issue == "config-replaced" && (run.RunState != v.Failed || cluster.objects["configmaps"]["orders-v2"]["metadata"].(M)["uid"] != "replacement") {
				t.Fatal("retained ConfigMap identity drift was ignored or the replacement object was modified")
			}
		})
	}
}

func TestAdoptedRollbackChecksAllBackendsBeforeWrites(t *testing.T) {
	for _, change := range []string{"config-replaced", "cold-config", "foreign-backend", "wrong-image", "runtime"} {
		t.Run(change, func(t *testing.T) {
			cold := change == "cold-config"
			e, cluster, app, now := adoptedBlueGreen(t, !cold, "orders-v1")
			if cold {
				app.IdleSlot = &v.IdleSlotPolicy{ScaleDownDelaySeconds: 5, Replicas: new(0)}
				updateAppRecord(t, e.DB, app)
			}
			source := promoteVersion(t, e, now, "v2")
			if cold {
				*now = now.Add(time.Hour)
				if err := e.ReconcileIdleSlot(t.Context(), target); err != nil {
					t.Fatal(err)
				}
			}
			code := "RESOURCE_DRIFT"
			switch change {
			case "config-replaced", "cold-config":
				cluster.mu.Lock()
				// Identical immutable data must not hide a replacement.
				cluster.objects["configmaps"]["orders-v1"]["metadata"].(M)["uid"] = "replacement"
				cluster.mu.Unlock()
			case "foreign-backend":
				cluster.addBackendWithLabels(M{"agentcd.io/workload": "other", "legacy": "blue"})
				code = "FOREIGN_BACKEND"
			case "wrong-image":
				cluster.changeBackend("first", "image")
			case "runtime":
				cluster.changeBackend("first", "runtime")
			}
			e = recoverTemplateEngine(t, e)
			*now = now.Add(time.Second)
			sub := applyCommand(t, e, key(*now, "rollback-v2"), v.Command{Kind: "operation", Input: v.Input{
				Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: source},
			}})
			ticks(t, e, 24)
			run, err := e.Run(t.Context(), "agent", sub.RunID)
			if err != nil || run.RunState != v.Failed || len(run.Run.Steps) == 0 || run.Run.Steps[0].Code != code {
				t.Fatalf("expected %s before any rollback write: %v %+v", code, err, run.Run.Steps)
			}
			if cold {
				cluster.mu.Lock()
				replicas := asInt64(cluster.objects["deployments"]["first"]["spec"].(M)["replicas"])
				cluster.mu.Unlock()
				if run.Run.Steps[0].UndoOf != "scaleStable:first" || replicas != 0 {
					t.Fatalf("started idle replicas with replacement config: %d %+v", replicas, run.Run.Steps)
				}
			}
			_, state, err := e.target(t.Context(), target, false)
			if err != nil || state.Application.Stable.Version != "v2" {
				t.Fatalf("lost stable v2: %v %+v", err, state.Application)
			}
			if err := e.Driver.(*executor.Kubernetes).CheckStable(t.Context(), app, *state.Application.Stable); err != nil {
				t.Fatalf("rollback moved a Service or autoscaler or removed the healthy slot: %v", err)
			}
		})
	}
}

func TestAdoptionKeepsSharedConfigurationAcrossReleases(t *testing.T) {
	e, cluster, app, now := adoptedBlueGreen(t, false, "shared")
	// Older records lack the per-reference digest. The original Deployment
	// fingerprint remains sufficient to prove the first clone.
	legacy, err := e.ReleasePlan(t.Context(), "agent", target, "v2")
	if err != nil || !legacy.Allowed {
		t.Fatalf("initial preview: %v %+v", err, legacy.Findings)
	}
	legacy.Release.Stable.InheritedEnvFromDigest, legacy.Release.Candidate.InheritedEnvFromDigest = "", ""
	k := e.Driver.(*executor.Kubernetes)
	if err := k.CheckStable(t.Context(), app, *legacy.Release.Stable); err != nil {
		t.Fatal(err)
	}
	if err := k.Preview(t.Context(), &legacy); err != nil || !legacy.Allowed || legacy.Release.Candidate.InheritedEnvFromDigest == "" {
		t.Fatalf("could not carry forward verified legacy configuration: %v %+v", err, legacy.Findings)
	}
	for _, version := range []string{"v1", "v2", "v3"} {
		if version != "v1" {
			promoteVersion(t, e, now, version)
		}
		e = recoverTemplateEngine(t, e)
		_, state, err := e.target(t.Context(), target, false)
		if err != nil {
			t.Fatal(err)
		}
		ref := *state.Application.Stable
		view, err := e.Driver.(*executor.Kubernetes).ObserveStable(t.Context(), app, ref)
		if err != nil || view.Status != "Healthy" || view.ObservedVersion != version || len(view.Differences) != 0 {
			t.Fatalf("shared reference confused with a versioned artifact: %v %+v", err, view)
		}
		cluster.mu.Lock()
		main := cluster.objects["deployments"][ref.Slot.Deployment]["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
		shared := v.JSONEqual(main["envFrom"], []any{M{"configMapRef": M{"name": "shared"}}})
		cluster.mu.Unlock()
		if !shared {
			t.Fatalf("shared reference lost in %s", version)
		}
	}
}

func TestPlainReleaseRejectsForeignBackend(t *testing.T) {
	for _, stage := range []string{"before-switch", "gate", "stable"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			e, cluster, app, now := plainBlueGreen(t, false)
			k := e.Driver.(*executor.Kubernetes)
			if stage == "stable" {
				promoteVersion(t, e, now, "v2")
				cluster.addForeignBackend()
				_, state, err := e.target(ctx, target, false)
				if err != nil {
					t.Fatal(err)
				}
				checkError(t, k.CheckStable(ctx, app, *state.Application.Stable), "FOREIGN_BACKEND")
				return
			}
			p, err := e.ReleasePlan(ctx, "agent", target, "v2")
			if err != nil || !p.Allowed {
				t.Fatalf("plan: %v %+v", err, p.Findings)
			}
			sub := applyCommand(t, e, key(*now, "plain-v2"), v.Command{Kind: "release", Input: v.Input{
				Target: &target, ReleaseVersion: "v2", PreviewDigest: p.PreviewDigest,
			}})
			if stage == "before-switch" {
				cluster.addForeignBackend()
			}
			ticks(t, e, 24)
			run, err := e.Run(ctx, "agent", sub.RunID)
			if err != nil {
				t.Fatal(err)
			}
			if stage == "gate" {
				if run.RunState != v.WaitingDecision {
					t.Fatalf("did not reach the gate: %+v", run.Run.Steps)
				}
				cluster.addForeignBackend()
				checkError(t, k.VerifyGate(ctx, run.Run), "FOREIGN_BACKEND")
				return
			}
			cluster.mu.Lock()
			defer cluster.mu.Unlock()
			sel := cluster.objects["services"]["public"]["spec"].(M)["selector"]
			if !v.JSONEqual(sel, M{"legacy": "blue"}) || !slices.ContainsFunc(run.Run.Steps, func(step v.Attempt) bool {
				return step.Code == "FOREIGN_BACKEND" && step.State == v.Failed
			}) {
				t.Fatalf("foreign backend must block cutover: selector=%v incident=%+v", sel, run.Run.Release.Incident)
			}
		})
	}
}

func TestWarmRollbackRejectsChangedDestinationBeforeCutover(t *testing.T) {
	for _, mode := range []string{"fixed", "hpa", "paused", "extra-config", "runtime", "service-replaced"} {
		t.Run(mode, func(t *testing.T) {
			e, cluster, app, now := plainBlueGreen(t, mode == "hpa" || mode == "extra-config" || mode == "service-replaced")
			promoteVersion(t, e, now, "v2")
			rid := promoteVersion(t, e, now, "v3")
			var originalUID any
			rollout := func(changed bool) {
				if mode == "runtime" {
					if changed {
						cluster.changeBackend("second", "runtime")
					} else {
						cluster.changeBackend("second", "")
					}
					return
				}
				cluster.mu.Lock()
				if mode == "service-replaced" {
					meta := cluster.objects["services"]["public"]["metadata"].(M)
					if changed {
						originalUID, meta["uid"] = meta["uid"], "external"
					} else {
						meta["uid"] = originalUID
					}
					cluster.reconcileLocked()
					cluster.mu.Unlock()
					return
				}
				spec := cluster.objects["deployments"]["second"]["spec"].(M)
				main := spec["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)
				if !changed {
					delete(spec, "paused")
					delete(main, "envFrom")
					main["image"] = "shop:v2"
				} else {
					switch mode {
					case "paused":
						spec["paused"] = true
					case "extra-config":
						main["envFrom"] = []any{M{"configMapRef": M{"name": "external"}}}
					default:
						main["image"] = "shop:external"
					}
				}
				cluster.mu.Unlock()
				cluster.scaleSlot("second", 2) // Roll the changed template to full readiness.
			}
			rollout(true)
			e = recoverTemplateEngine(t, e)
			*now = now.Add(time.Second)
			sub := applyCommand(t, e, key(*now, "undo-v3"), v.Command{Kind: "operation", Input: v.Input{
				Target: &target, Action: &v.Action{Type: "rollback", SourceRunID: rid},
			}})
			ticks(t, e, 24)
			run, err := e.Run(t.Context(), "agent", sub.RunID)
			if err != nil || run.RunState != v.Failed || len(run.Run.Steps) == 0 || run.Run.Steps[0].Code != "RESOURCE_DRIFT" {
				t.Fatalf("expected drift before the first rollback write: state=%s err=%v", run.RunState, err)
			}
			_, state, err := e.target(t.Context(), target, false)
			if err != nil || state.Application.Stable.Version != "v3" {
				t.Fatalf("lost the stable release: %v %+v", err, state.Application)
			}
			if mode == "service-replaced" {
				cluster.mu.Lock()
				scaler := cluster.objects["horizontalpodautoscalers"]["orders-scaler"]["spec"].(M)["scaleTargetRef"].(M)["name"]
				cluster.mu.Unlock()
				if scaler != "first" {
					t.Fatalf("moved autoscaler before checking the replaced Service: %v", scaler)
				}
				rollout(false)
			}
			if err := e.Driver.(*executor.Kubernetes).CheckStable(t.Context(), app, *state.Application.Stable); err != nil {
				t.Fatalf("serving Deployment, Service or autoscaler was changed: %v", err)
			}
			rollout(false)
			*now = now.Add(time.Second)
			applyCommand(t, e, key(*now, "retry-warm"), v.Command{Kind: "control", Input: v.Input{
				Control: "rollback", RunID: run.RunID, BaseRevision: run.Revision, Epoch: run.Epoch,
			}})
			ticks(t, e, 24)
			done, err := e.Run(t.Context(), "agent", run.RunID)
			if err != nil || done.RunState != v.Completed || done.Run.Release.Result != "Restored" {
				t.Fatalf("retry after correction failed: state=%s err=%v", done.RunState, err)
			}
		})
	}
}

func TestWarmRollbackUsesPreviousConfigurationAfterRestart(t *testing.T) {
	db, now := memory(), origin
	cluster := newManagedPinCluster(t)
	app := idleBlueGreenApp(0, nil)
	app.IdleSlot, app.DrainSeconds = nil, 1
	app.Autoscaling = cluster.seedHPA("first")
	for i := range app.Versions {
		art := &app.Versions[i]
		art.ConfigMap, art.Config = "orders-"+art.Version, map[string]string{"VERSION": art.Version}
	}
	updateAppRecord(t, db, app)
	k := &executor.Kubernetes{Client: cluster.client, DB: db, Clock: func() time.Time { return now }}
	e := testEngine(t, db, k, &now)
	promoteVersion(t, e, &now, "v1")
	cluster.scaleSlot("first", 3)
	rid := promoteVersion(t, e, &now, "v2")
	e = recoverTemplateEngine(t, e)
	rollbackManagedPin(t, e, &now, rid, "warm-config")
	_, state, err := e.target(t.Context(), target, false)
	if err != nil || state.Application.Stable.ConfigMap != "orders-v1" {
		t.Fatalf("previous configuration was not restored: %v %+v", err, state.Application)
	}
	if err := k.CheckStable(t.Context(), app, *state.Application.Stable); err != nil {
		t.Fatal(err)
	}
}
