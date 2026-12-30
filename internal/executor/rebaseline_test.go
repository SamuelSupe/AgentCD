package executor

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

type rebaselineFixture struct {
	*issue1KubeMock
	db       *secPropStore
	app      v.Application
	old      v.VersionRef
	initName string
}

func newRebaselineFixture(t *testing.T, image, oldPin, newPin string) *rebaselineFixture {
	t.Helper()
	return newLoaderFixture(t, image, oldPin, newPin, "")
}

func newLoaderFixture(t *testing.T, image, oldPin, newPin, initName string) *rebaselineFixture {
	t.Helper()
	f := &rebaselineFixture{issue1KubeMock: newIssue1KubeMock(t), db: newSecPropStore(), initName: initName}
	f.app = v.Application{
		Target: v.Target{Namespace: "shop", App: "orders"}, Strategy: "blueGreen", Container: "gateway", Port: 8080, MinReady: 2,
		Slots:    []v.Slot{{Deployment: "blue", Track: "blue"}, {Deployment: "green", Track: "green"}},
		Services: []v.ServiceSpec{{Name: "primary"}, {Name: "secondary"}}, PreviewService: "preview",
		Versions: []v.Artifact{{Version: "v1", Image: image, Replicas: 2}, {Version: "v2", Image: image, Replicas: 2}},
		Risk:     v.RiskPolicy{MaxReplicas: 4},
	}
	f.rollout("1", image, oldPin)
	k := &Kubernetes{Client: f.client, DB: f.db}
	previous, err := k.InspectAdoption(t.Context(), f.app, "v1")
	if err != nil {
		t.Fatal(err)
	}
	f.old = previous
	for _, b := range previous.Adopted.Resources {
		state := v.BindingState{UID: b.UID}
		if b.Resource.Kind == "Service" {
			state.Original = &v.OriginalBackend{DeploymentUID: "dep", SelectorDigest: previous.Adopted.SelectorDigestFor(b.Resource.Name)}
		}
		f.db.seedBinding(f.app.Target, b.Resource, state)
	}
	// Existing adoptions can opt in after the original fingerprint was recorded.
	if initName != "" {
		f.app.Rebaseline = &v.RebaselinePolicy{InitContainer: initName, VersionEnv: "ARTIFACT", Pins: map[string]string{"v1": oldPin, "v2": newPin}}
	}
	f.rollout("2", image, newPin)
	return f
}

// A complete external rollout replaces Pods, ReplicaSet and endpoints, but
// neither Service nor Deployment changes identity.
func (f *rebaselineFixture) rollout(rev, image, pin string) {
	labels := M{"app": "orders", "primary": "yes", "secondary": "yes"}
	ct := M{"name": "gateway", "image": image, "ports": []any{M{"containerPort": int64(8080), "protocol": "TCP"}},
		"env": []any{M{"name": "ARTIFACT", "value": pin}, M{"name": "OTHER", "value": "never-export-this"}}}
	template := M{"containers": []any{ct}}
	if f.initName != "" {
		template["initContainers"] = []any{M{"name": f.initName, "image": "shop:fetch", "env": []any{M{"name": "ARTIFACT", "value": pin}}}}
	}
	f.put("deployments", "blue", M{
		"apiVersion": "apps/v1", "kind": "Deployment", "metadata": M{"name": "blue", "namespace": "shop", "uid": "dep", "generation": int64(2), "resourceVersion": rev},
		"spec":   M{"replicas": int64(2), "selector": M{"matchLabels": labels}, "template": M{"metadata": M{"labels": labels}, "spec": template}},
		"status": M{"observedGeneration": int64(2), "replicas": int64(2), "updatedReplicas": int64(2), "availableReplicas": int64(2)},
	})
	f.put("replicasets", "rs", makeRS("shop", "rs", "rs-"+rev, "blue", "dep"))
	var endpoints []any
	for _, n := range []string{"2", "1"} {
		id, ip := "pod-"+rev+"-"+n, "10.0."+rev+"."+n
		pod := makePod("shop", n, id, "rs", "rs-"+rev, "node-"+n, labels, true)
		pod["spec"].(M)["containers"] = []any{ct}
		if f.initName != "" {
			pod["spec"].(M)["initContainers"] = template["initContainers"]
			pod["status"].(M)["initContainerStatuses"] = []any{M{"name": f.initName, "image": "shop:fetch", "imageID": "sha256:fetch", "state": M{"terminated": M{"exitCode": int64(0), "reason": "Completed"}}}}
		}
		pod["status"].(M)["podIP"] = ip
		pod["status"].(M)["containerStatuses"] = []any{M{"name": "gateway", "image": image, "ready": true, "state": M{"running": M{}}, "imageID": "sha256:first"}}
		f.put("pods", n, pod)
		endpoints = append(endpoints, M{"conditions": M{"ready": true}, "addresses": []any{ip}, "targetRef": M{"kind": "Pod", "name": n, "uid": id}})
	}
	for _, name := range f.app.ServiceNames() {
		f.put("services", name, M{
			"apiVersion": "v1", "kind": "Service", "metadata": M{"name": name, "namespace": "shop", "uid": "uid-" + name, "resourceVersion": "1"},
			"spec": M{"type": "ClusterIP", "selector": M{name: "yes"}, "ports": []any{M{"port": int64(8080), "protocol": "TCP"}}},
		})
		f.put("endpointslices", name, M{
			"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
			"metadata": M{"name": name, "namespace": "shop", "uid": "ep-" + name, "resourceVersion": rev, "labels": M{"kubernetes.io/service-name": name},
				"ownerReferences": []any{M{"kind": "Service", "name": name, "uid": "uid-" + name, "controller": true}}},
			"ports": []any{M{"protocol": "TCP", "port": int64(8080)}}, "endpoints": endpoints,
		})
	}
}

func (f *rebaselineFixture) inspect(t *testing.T, code string) v.RebaselineObservation {
	t.Helper()
	k := &Kubernetes{Client: f.client, DB: f.db}
	out, err := k.InspectRebaseline(t.Context(), f.app, f.old, "v2")
	if code != "" {
		assertCode(t, err, code)
	} else if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRebaselineVerifiesAdoptedArtifactAndAllBackends(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
	before := v.Digest(f.objects)
	first := f.inspect(t, "")
	if first.LiveDigest == "" || len(first.Differences) != 1 || first.Proposed.Version != "v2" || first.Proposed.ArtifactDigest != v.Digest(f.app.Versions[1]) || len(first.Backends) != 2 {
		t.Fatal(first)
	}
	d := first.Differences[0]
	if first.Proposed.VersionEnv != "ARTIFACT" || first.Proposed.VersionPin != "v2" || d.UID != "dep" || d.Field != "spec.template.spec.containers[gateway].env[ARTIFACT].value" || d.Expected != "v1" || d.Actual != "v2" || d.Repairable {
		t.Fatal(first.Proposed, d)
	}
	for _, b := range first.Backends {
		if b.Ready != 2 || b.Required != 2 || b.UID != "uid-"+b.Service || !slices.Equal(b.PodUIDs, []string{"pod-2-1", "pod-2-2"}) {
			t.Fatal(b)
		}
	}
	raw, err := json.Marshal(first)
	if err != nil || strings.Contains(string(raw), "never-export-this") {
		t.Fatal("unrelated environment leaked", err)
	}
	if x := f.inspect(t, ""); v.Digest(x) != v.Digest(first) || v.Digest(f.objects) != before || len(f.puts) != 0 {
		t.Fatal("read-only preview changed on repeated read")
	}
	k := &Kubernetes{Client: f.client, DB: f.db}
	if err := k.CheckStable(t.Context(), f.app, first.Proposed); err != nil {
		t.Fatal(err)
	}
	assertCode(t, k.CheckStable(t.Context(), f.app, f.old), "RESOURCE_DRIFT")
	// Same spec but a new endpoint revision or replacement Pods must stale a prior preview.
	ep := f.get("endpointslices", "secondary")
	ep["metadata"].(M)["resourceVersion"] = "3"
	f.put("endpointslices", "secondary", ep)
	if x := f.inspect(t, ""); x.LiveDigest == first.LiveDigest {
		t.Fatal("ignored changed secondary backend")
	}
	f.rollout("3", "shop:v1", "v2")
	if x := f.inspect(t, ""); x.LiveDigest == first.LiveDigest || v.Digest(x.Proposed) != v.Digest(first.Proposed) {
		t.Fatal("lost Pod replacement or included Pod UIDs in the long-term baseline")
	}
}

func TestRebaselineRejectsUnprovenChanges(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		change     func(*rebaselineFixture)
	}{
		{"no drift", "NO_DRIFT", func(f *rebaselineFixture) { f.rollout("3", "shop:v1", "v1") }},
		{"undeclared change", "REBASELINE_CONFLICT", func(f *rebaselineFixture) {
			dep := f.get("deployments", "blue")
			dep["spec"].(M)["minReadySeconds"] = int64(9)
			f.put("deployments", "blue", dep)
		}},
		{"recreated Deployment", "OWNERSHIP_CONFLICT", func(f *rebaselineFixture) {
			dep := f.get("deployments", "blue")
			dep["metadata"].(M)["uid"] = "replacement"
			f.put("deployments", "blue", dep)
		}},
		{"indirect version pin", "ARTIFACT_MISMATCH", func(f *rebaselineFixture) {
			dep := f.get("deployments", "blue")
			ct := container(&obj{Object: dep}, "gateway", true)
			ct["env"].([]any)[0] = M{"name": "ARTIFACT", "valueFrom": M{"configMapKeyRef": M{"name": "build", "key": "version"}}}
			f.put("deployments", "blue", dep)
		}},
		{"duplicate pin", "AMBIGUOUS_VERSION", func(f *rebaselineFixture) {
			dep := f.get("deployments", "blue")
			ct := container(&obj{Object: dep}, "gateway", true)
			ct["env"] = append(ct["env"].([]any), M{"name": "ANOTHER", "value": "v2"})
			f.put("deployments", "blue", dep)
		}},
		{"old Pod pin", "ARTIFACT_MISMATCH", func(f *rebaselineFixture) {
			pod := f.get("pods", "1")
			podContainer(&obj{Object: pod}, "gateway", "spec", "containers")["env"] = []any{M{"name": "ARTIFACT", "value": "v1"}}
			f.put("pods", "1", pod)
		}},
		{"mixed runtime images", "AMBIGUOUS_VERSION", func(f *rebaselineFixture) {
			pod := f.get("pods", "2")
			podContainer(&obj{Object: pod}, "gateway", "status", "containerStatuses")["imageID"] = "sha256:second"
			f.put("pods", "2", pod)
		}},
		{"missing runtime ID", "ARTIFACT_MISMATCH", func(f *rebaselineFixture) {
			pod := f.get("pods", "2")
			delete(pod["status"].(M), "containerStatuses")
			f.put("pods", "2", pod)
		}},
		{"changed service binding", "OWNERSHIP_CONFLICT", func(f *rebaselineFixture) {
			f.db.seedBinding(f.app.Target, res("Service", "secondary"), v.BindingState{UID: "uid-secondary", Original: &v.OriginalBackend{DeploymentUID: "dep", SelectorDigest: "changed"}})
		}},
		{"other ReplicaSet owner", "FOREIGN_BACKEND", func(f *rebaselineFixture) {
			f.put("replicasets", "rs", makeRS("shop", "rs", "rs-2", "other", "other-deployment"))
		}},
		{"wrong backend IP", "FOREIGN_BACKEND", func(f *rebaselineFixture) {
			ep := f.get("endpointslices", "secondary")
			ep["endpoints"].([]any)[0].(M)["addresses"] = []any{"10.11.12.13"}
			f.put("endpointslices", "secondary", ep)
		}},
		{"secondary backend converging", "BACKENDS_CONVERGING", func(f *rebaselineFixture) {
			ep := f.get("endpointslices", "secondary")
			ep["endpoints"].([]any)[0].(M)["conditions"] = M{"ready": false}
			f.put("endpointslices", "secondary", ep)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebaselineFixture(t, "shop:v1", "v1", "v2")
			tc.change(f)
			f.inspect(t, tc.code)
		})
	}
}

func TestRebaselineConfiguredPinsAndImageChanges(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "build-41", "build-42")
	f.inspect(t, "ARTIFACT_MISMATCH")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT", Pins: map[string]string{"v1": "build-41", "v2": "build-42"}}
	if out := f.inspect(t, ""); out.Proposed.VersionEnv != "ARTIFACT" || out.Proposed.VersionPin != "build-42" || len(out.Differences) != 1 || out.Differences[0].Actual != "build-42" {
		t.Fatal(out)
	}
	f.app.Rebaseline.VersionEnv = "OTHER"
	f.inspect(t, "ARTIFACT_MISMATCH")
	f.app.Rebaseline = nil
	f.app.Versions[1].Image = "shop:v2"
	f.rollout("3", "shop:v2", "build-41")
	f.inspect(t, "ARTIFACT_MISMATCH")
	img := "shop@sha256:" + strings.Repeat("a", 64)
	f.app.Versions[1].Image = img
	f.rollout("4", img, "build-41")
	if out := f.inspect(t, ""); out.Proposed.VersionEnv != "" || out.Proposed.VersionPin != "" || len(out.Differences) != 1 || out.Differences[0].Actual != img {
		t.Fatal(out)
	}
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: img, Replicas: 2})
	f.inspect(t, "AMBIGUOUS_VERSION")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT", Pins: map[string]string{"v1": "build-41", "v2": "build-42"}}
	f.rollout("5", img, "build-42")
	if out := f.inspect(t, ""); len(out.Differences) != 2 || out.Differences[0].Actual != img || out.Differences[1].Actual != "build-42" {
		t.Fatal(out)
	}
}

func TestRebaselinePatrolVerifiesAcceptedPinOnEveryService(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "build-41", "build-42")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT", Pins: map[string]string{"v1": "build-41", "v2": "build-42"}}
	checkSecondaryPinDrift(t, f, "containers", "gateway")
}

func TestRebaselinePatrolVerifiesInitPinOnEveryService(t *testing.T) {
	f := newLoaderFixture(t, "shop:v1", "build-41", "build-42", "fetch")
	checkSecondaryPinDrift(t, f, "initContainers", "fetch")
}

func checkSecondaryPinDrift(t *testing.T, f *rebaselineFixture, group, name string) {
	t.Helper()
	accepted := f.inspect(t, "").Proposed
	k := &Kubernetes{Client: f.client, DB: f.db}
	ctx := t.Context()
	f.app.Rebaseline = nil
	f.rollout("3", "shop:v1", "build-42")
	view, err := k.ObserveStable(ctx, f.app, accepted)
	if err != nil || view.Status != "Healthy" || view.ObservedVersion != "v2" || len(view.Differences) != 0 {
		t.Fatal(err, view)
	}

	// Only the secondary Service selects this replacement Pod. Its admission
	// changed the artifact without modifying the Deployment or either Service.
	primary := f.get("pods", "1")
	primary["metadata"].(M)["labels"].(M)["secondary"] = "no"
	f.put("pods", "1", primary)
	replacement := f.get("pods", "1")
	meta := replacement["metadata"].(M)
	meta["labels"], meta["name"], meta["uid"] = M{"secondary": "yes"}, "replaced", "admitted"
	podContainer(&obj{Object: replacement}, name, "spec", group)["env"] = []any{M{"name": "ARTIFACT", "value": "private-unexpected-value"}}
	f.put("pods", "replaced", replacement)
	ep := f.get("endpointslices", "secondary")
	ep["endpoints"].([]any)[1].(M)["targetRef"] = M{"kind": "Pod", "name": "replaced", "uid": "admitted"}
	f.put("endpointslices", "secondary", ep)
	assertCode(t, k.CheckStable(ctx, f.app, accepted), "RESOURCE_DRIFT")
	view, err = k.ObserveStable(ctx, f.app, accepted)
	if err != nil || view.Status != "Drifted" || view.Health != "Unhealthy" || view.ObservedVersion != "" ||
		!slices.ContainsFunc(view.Differences, func(d v.Difference) bool { return d.Field == "runningVersionPin" && !d.Repairable && !d.HealthOnly }) {
		t.Fatal(err, view)
	}
	raw, err := json.Marshal(view)
	if err != nil || strings.Contains(string(raw), "private-unexpected-value") {
		t.Fatal("unexpected live pin leaked", err)
	}

	// An older adoption carries no accepted pin. Preserve its existing
	// fingerprint contract even if a policy is configured later.
	f.reset()
	f.rollout("4", "shop:v1", "build-41")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "OTHER"}
	if err := k.CheckStable(ctx, f.app, f.old); err != nil {
		t.Fatal(err)
	}
}

func TestRebaselineRetainsPreviouslyVerifiedPinIdentity(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v1", "build-41", "build-42")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT", Pins: map[string]string{"v1": "build-41", "v2": "build-42"}}
	accepted := f.inspect(t, "").Proposed
	k := &Kubernetes{Client: f.client, DB: f.db}
	ctx := t.Context()
	f.app.Versions = append(f.app.Versions, v.Artifact{Version: "v3", Image: "shop:v1", Replicas: 2})
	f.app.Rebaseline = nil
	f.rollout("3", "shop:v1", "v3")
	out, err := k.InspectRebaseline(ctx, f.app, accepted, "v3")
	if err != nil || out.Proposed.VersionEnv != "ARTIFACT" || out.Proposed.VersionPin != "v3" || out.Differences[0].Expected != "build-42" {
		t.Fatal(err, out)
	}
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "OTHER"}
	_, err = k.InspectRebaseline(ctx, f.app, accepted, "v3")
	assertCode(t, err, "REBASELINE_CONFLICT")
	f.app.Rebaseline = &v.RebaselinePolicy{VersionEnv: "ARTIFACT", Pins: map[string]string{"v2": "redefined", "v3": "v3"}}
	_, err = k.InspectRebaseline(ctx, f.app, accepted, "v3")
	assertCode(t, err, "ARTIFACT_MISMATCH")
	f.app.Rebaseline = nil
	img := "shop@sha256:" + strings.Repeat("a", 64)
	f.app.Versions[2].Image = img
	f.rollout("4", img, "build-42")
	_, err = k.InspectRebaseline(ctx, f.app, accepted, "v3")
	assertCode(t, err, "ARTIFACT_MISMATCH")
}

func TestRollbackDoesNotRouteToDriftedRebaseline(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct{ name, initName string }{
		{"primary", ""}, {"secondary", ""}, {"HTTPRoute", ""},
		{"primary", "fetch"}, {"secondary", "fetch"}, {"HTTPRoute", "fetch"},
	} {
		name := tc.name
		t.Run(strings.TrimSuffix(name+"/"+tc.initName, "/"), func(t *testing.T) {
			f := newLoaderFixture(t, "shop:v1", "v1", "v2", tc.initName)
			stable := f.inspect(t, "").Proposed
			f.app.Rebaseline = nil
			k := &Kubernetes{Client: f.client, DB: f.db}
			undo := &v.Change{}
			protect := &v.Availability{Services: f.app.ServiceNames(), MinReady: 2}
			plural, object := "services", name
			if name == "HTTPRoute" {
				// In a canary rollback the official Service can still point at
				// the original slot, with the Gateway routing to the preview.
				plural, object = "httproutes", "orders"
				protect = &v.Availability{Service: "primary", MinReady: 2}
				f.put("gateways", "gw", M{
					"apiVersion": "gateway.networking.k8s.io/v1", "kind": "Gateway", "metadata": M{"name": "gw", "uid": "gw", "generation": int64(1)},
					"status": M{"conditions": []any{M{"type": "Programmed", "status": "True", "observedGeneration": int64(1)}}},
				})
				route := func(weight int) v.Patch {
					return routePatch(nil, v.Action{Port: 8080, Host: "orders.test", Path: "/", Traffic: &v.Traffic{StableService: "primary", CandidateService: "preview", Gateway: "gw", Percent: &weight}}, true)
				}
				undo.Resource, undo.UID, undo.Before, undo.After = res("HTTPRoute", object), "route", route(0), route(100)
				f.put(plural, object, M{"apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute", "metadata": M{"name": object, "namespace": "shop", "uid": undo.UID, "resourceVersion": "7"}, "spec": M(undo.After)})
				f.db.seedBinding(f.app.Target, undo.Resource, v.BindingState{UID: undo.UID})
			} else {
				svc := f.get(plural, object)
				spec := svc["spec"].(M)
				undo.Resource, undo.UID = res("Service", name), "uid-"+name
				undo.Before = v.Patch{"selector": spec["selector"]}
				spec["selector"] = M{appLabel: "orders", trackLabel: "green"}
				undo.After = v.Patch{"selector": spec["selector"]}
				f.put(plural, object, svc)
			}
			task := func() *Task {
				return &Task{ApplicationContainer: f.app.Container, Target: f.app.Target, Release: &v.ReleaseRecord{Stable: &stable}, Action: v.Action{Type: "rollback"}, InRestore: true, Protect: protect, Undo: undo, Op: v.Operation{ID: "undo", State: v.Started}}
			}
			unchanged := v.Digest(f.get(plural, object))
			dep := f.get("deployments", "blue")
			ct := container(&obj{Object: dep}, "gateway", true)
			pin := ct["env"].([]any)[0].(M)
			pin["value"] = "v1"
			f.put("deployments", "blue", dep)
			assertCode(t, k.Prepare(ctx, task()), "RESOURCE_DRIFT")
			pin["value"] = "v2"
			f.put("deployments", "blue", dep)

			late := task()
			if err := k.Prepare(ctx, late); err != nil {
				t.Fatal(err)
			}
			pod := f.get("pods", "1")
			group, target := "containers", "gateway"
			if tc.initName != "" {
				group, target = "initContainers", tc.initName
			}
			pin = podContainer(&obj{Object: pod}, target, "spec", group)["env"].([]any)[0].(M)
			pin["value"] = "v1"
			f.put("pods", "1", pod)
			k.Execute(ctx, late, false)
			if late.Op.State != v.Failed || late.Op.Code != "RESOURCE_DRIFT" || len(f.puts) != 0 || v.Digest(f.get(plural, object)) != unchanged {
				t.Fatal("drifted backend was routed", late.Op)
			}
			pin["value"] = "v2"
			f.put("pods", "1", pod)
			retry := task()
			if err := k.Prepare(ctx, retry); err != nil {
				t.Fatal(err)
			}
			k.Execute(ctx, retry, false)
			if retry.Op.State != v.Succeeded || len(f.puts) != 1 || !v.JSONEqual(values(&obj{Object: f.get(plural, object)}, "", undo.Before), undo.Before) {
				t.Fatal("verified backend could not be restored", retry.Op)
			}
		})
	}
}
