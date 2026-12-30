package executor

import (
	"encoding/json"
	"testing"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

func TestArtifactPodTemplateReusedSlotRestore(t *testing.T) {
	target := v.Target{Namespace: "test", App: "app"}
	a := v.Action{Type: "deploy", Name: "blue", Track: "blue", Container: "app", Image: "image:v3", Port: 8080, Replicas: new(1)}
	dep := initial(target, a)
	dep.SetUID("slot-one")
	apply(dep, "app", desired(dep, target, a, "old", true, ""))
	main := container(dep, "app", true)
	main["image"] = "image:v1"
	main["env"] = []any{M{"name": "LEVEL", "value": "info"}, M{"name": "DB", "valueFrom": M{"secretKeyRef": M{"name": "database", "key": "url"}}}}
	main["resources"] = M{"requests": M{"cpu": "10m"}}
	original := dep.DeepCopy()
	b := &v.TemplateBinding{PodTemplate: &v.ArtifactPodTemplate{
		Env:                           map[string]string{"LEVEL": "warn", "REGION": "west"},
		Resources:                     &v.TemplateResources{Limits: map[string]string{"cpu": "0.25", "memory": "64Mi"}},
		ReadinessProbe:                &v.HTTPStartupProbe{Port: 8080, Path: "/ready"},
		LivenessProbe:                 &v.HTTPStartupProbe{Port: 8080, Path: "/live"},
		TerminationGracePeriodSeconds: 15,
	}}
	task := &Task{Target: target, Action: a, Release: &v.ReleaseRecord{
		Candidate: v.VersionRef{Template: b}, ApprovalPolicy: v.ApprovalPolicy{Mode: "independent"},
	}}
	k := &Kubernetes{}
	registered := b.PodTemplate
	k.reviewArtifactPod(t.Context(), task, dep)
	if registered.Resources.Requests != nil || !v.JSONEqual(b.PodTemplate.Resources.Requests, map[string]string{"memory": "64Mi"}) {
		t.Fatalf("must bind only defaulted values and leave the original pin unchanged: %+v", b.PodTemplate.Resources)
	}
	k.verifyDeploymentTemplate(t.Context(), task, dep)
	change := propose(task, a.Resource(), dep, false)
	if !v.JSONEqual(dep.Object, original.Object) || b.ReviewedDigest == "" {
		t.Fatal("preview mutated the object or omitted its digest")
	}
	apply(dep, "app", change.After)
	compare(dep, "app", change.After)
	k.verifyDeploymentTemplate(t.Context(), task, dep)
	if got := at[M](at[M](main, "resources"), "limits")["cpu"]; got != "250m" {
		t.Fatalf("resource quantity was not canonicalized: %v", got)
	}
	// Simulate a restarted controller recovering the serialized operation.
	data, _ := json.Marshal(change)
	if err := json.Unmarshal(data, &task.Undo); err != nil {
		t.Fatal(err)
	}
	task.InRestore = true
	undo := propose(task, a.Resource(), dep, false)
	apply(dep, "app", undo.After)
	compare(dep, "app", undo.After)
	k.verifyDeploymentTemplate(t.Context(), task, dep)
	if !v.JSONEqual(dep.Object, original.Object) {
		t.Fatalf("rollback changed unrelated settings or retained new fields: got %v, want %v", dep.Object["spec"], original.Object["spec"])
	}
}

func TestArtifactPodTemplateRejectsPrivatePreimages(t *testing.T) {
	for _, key := range []string{"env", "startupProbe"} {
		t.Run(key, func(t *testing.T) {
			dep := initial(v.Target{App: "app"}, v.Action{Type: "deploy", Name: "blue", Container: "app", Port: 8080})
			main := container(dep, "app", true)
			main["env"] = []any{M{"name": "DB", "valueFrom": M{"secretKeyRef": M{"name": "database", "key": "url"}}}}
			main["startupProbe"] = M{"exec": M{"command": []any{"private-command"}}}
			if err := c.Try(func() { artifactPodValues(dep, "app", M{key: M{"DB": "public"}}) }); err == nil {
				t.Fatalf("permitted overwriting private %s", key)
			}
		})
	}
}

func TestArtifactPodTemplateDeletionRollbackRestoresOrderAndResources(t *testing.T) {
	target := v.Target{Namespace: "shop", App: "orders"}
	a := v.Action{Type: "deploy", Name: "blue", Track: "blue", Container: "app", Image: "shop:v3", Port: 8080, Replicas: new(1)}
	dep := initial(target, a)
	dep.SetUID("original")
	apply(dep, "app", desired(dep, target, a, "", true, ""))
	main := container(dep, "app", true)
	main["env"] = []any{M{"name": "FIRST", "value": "1"}, M{"name": "DB", "valueFrom": M{"secretKeyRef": M{"name": "private", "key": "dsn"}}}, M{"name": "LAST", "value": "3"}}
	main["resources"] = M{"requests": M{"cpu": "10m", "memory": "16Mi"}, "limits": M{"cpu": "200m"}}
	main["livenessProbe"] = M{"httpGet": M{"port": int64(8080), "path": "/live", "scheme": "HTTP"}}
	mapAt(dep, "spec", "template", "spec")["terminationGracePeriodSeconds"] = int64(12)
	before := dep.DeepCopy()
	b := &v.TemplateBinding{PodTemplate: &v.ArtifactPodTemplate{
		Env:    map[string]string{"NEW_SETTING": "ok"},
		Remove: &v.TemplateRemoval{Env: []string{"LAST", "FIRST"}, Requests: []string{"cpu"}, Limits: []string{"cpu"}, LivenessProbe: true, TerminationGracePeriodSeconds: true},
	}}
	task := &Task{Target: target, Action: a, Release: &v.ReleaseRecord{
		Candidate: v.VersionRef{Template: b}, ApprovalPolicy: v.ApprovalPolicy{Mode: "independent"},
	}}
	k := &Kubernetes{}
	k.reviewArtifactPod(t.Context(), task, dep)
	change := propose(task, a.Resource(), dep, false)
	apply(dep, "app", change.After)
	compare(dep, "app", change.After)
	k.verifyDeploymentTemplate(t.Context(), task, dep)
	if len(at[[]any](main, "env")) != 2 || main["livenessProbe"] != nil || !v.JSONEqual(main["resources"], M{"requests": M{"memory": "16Mi"}}) ||
		integer(dep, "spec", "template", "spec", "terminationGracePeriodSeconds") != 30 {
		t.Fatalf("incorrect deletion: %v", dep.Object["spec"])
	}
	raw, _ := json.Marshal(change)
	if err := json.Unmarshal(raw, &task.Undo); err != nil {
		t.Fatal(err)
	}
	task.InRestore = true
	restore := propose(task, a.Resource(), dep, false)
	apply(dep, "app", restore.After)
	compare(dep, "app", restore.After)
	k.verifyDeploymentTemplate(t.Context(), task, dep)
	if !v.JSONEqual(dep.Object, before.Object) {
		t.Fatalf("lost pre-release template after recovery: %v", dep.Object["spec"])
	}
}

func TestArtifactPodTemplateWaitsForTerminatingReplicaSet(t *testing.T) {
	f := newRebaselineFixture(t, "shop:v2", "v1", "v2")
	f.addProbe()
	digest := computeReviewed(t, f, "")
	ref := v.VersionRef{Slot: f.app.Slots[0], Image: "shop:v2", Template: &v.TemplateBinding{
		ReviewedDigest: digest, Policy: v.TemplatePolicy{ReviewedDigest: digest},
		PodTemplate: &v.ArtifactPodTemplate{StartupProbe: f.app.TemplateReconciliation.StartupProbe},
	}}
	task := &Task{Target: f.app.Target, ApplicationContainer: f.app.Container, Release: &v.ReleaseRecord{Candidate: ref}}
	k := &Kubernetes{Client: f.client, DB: f.db}
	dep := &obj{Object: f.get("deployments", "blue")}
	// The Deployment reports its full updated count while Kubernetes still
	// lists the final Pod from its previous ReplicaSet under the same selector.
	f.put("replicasets", "old", makeRS("shop", "old", "old-rs", "blue", "dep"))
	old := makePod("shop", "old", "old-uid", "old", "old-rs", "node-1", mapAt(dep, "spec", "selector", "matchLabels"), true)
	at[M](old, "metadata")["deletionTimestamp"] = "2026-01-01T00:00:01Z"
	f.put("pods", "old", old)
	if !depReady(dep) || k.verifyReadyPods(t.Context(), task, dep) {
		t.Fatal("must wait before switching traffic while old Pods are terminating")
	}
	f.mu.Lock()
	delete(f.objects["pods"], "old")
	f.mu.Unlock()
	if !k.verifyReadyPods(t.Context(), task, dep) {
		t.Fatal("did not accept the fully converged rollout")
	}
	pod := f.get("pods", "1")
	main := podContainer(&obj{Object: pod}, f.app.Container, "spec", "containers")
	main["image"] = "shop:unexpected"
	f.put("pods", "1", pod)
	assertCode(t, c.Try(func() { k.verifyReadyPods(t.Context(), task, dep) }), "RESOURCE_DRIFT")
	main["image"] = ref.Image
	delete(main, "startupProbe")
	f.put("pods", "1", pod)
	assertCode(t, c.Try(func() { k.verifyReadyPods(t.Context(), task, dep) }), "RESOURCE_DRIFT")
}
