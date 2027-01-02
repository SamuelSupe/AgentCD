package executor

import (
	"testing"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestRound4OperatorVersionPathPreviewAndFieldsSSA(t *testing.T) {
	// 1. Preview for versionPath Operator CR with managedFields.fields must succeed,
	// include scalar/map fields in Before/After, scope ConfigPath before-values, and
	// merge map fields onto next without clobbering unmanaged sibling keys.
	os := newOperatorMockServer(t)
	os.cr = M{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": M{
			"name":            "pg-main",
			"namespace":       "data",
			"uid":             "cr-uid-1",
			"resourceVersion": "5",
		},
		"spec": M{
			"version":   "16.1",
			"instances": int64(3),
			"postgresql": M{
				"parameters": M{
					"max_connections": "100",
					"unmanaged_key":   "keep-me",
				},
			},
			"resources": M{
				"requests": M{"cpu": "500m", "memory": "1Gi"},
			},
		},
	}
	k := &Kubernetes{Client: os.client, Mapper: cnpgMapper(), DB: newSecPropStore()}
	mf := &v.ManagedFieldsSpec{
		VersionPath: ".spec.version",
		ConfigPath:  ".spec.postgresql.parameters",
		Fields: []v.ManagedFieldRule{
			{Path: ".spec.instances", Type: "scalar"},
			{Path: ".spec.resources.requests", Type: "map"},
		},
	}
	prev := v.Preview{
		Target:  v.Target{Namespace: "data", App: "pg"},
		Allowed: true,
		Impacts: make([]v.Impact, 1),
		Plan: v.Plan{Steps: []v.Step{{
			ID: "patch",
			Action: v.Action{
				Type:          "crPatch",
				Name:          "pg-main",
				APIVersion:    "postgresql.cnpg.io/v1",
				ResourceKind:  "Cluster",
				Image:         "16.2",
				Data:          map[string]string{"max_connections": "200"},
				Fields:        map[string]any{".spec.instances": int64(5), ".spec.resources.requests": map[string]any{"cpu": "1"}},
				ManagedFields: mf,
			},
		}}},
	}
	if err := k.Preview(t.Context(), &prev); err != nil {
		t.Fatalf("Preview failed: %v", err)
	}
	if !prev.Allowed || len(prev.Impacts) != 1 {
		t.Fatalf("expected versionPath preview allowed with 1 impact, got allowed=%v findings=%+v", prev.Allowed, prev.Findings)
	}
	im := prev.Impacts[0]
	if im.Before[".spec.version"] != "16.1" || im.After[".spec.version"] != "16.2" {
		t.Fatalf("unexpected versionPath diff: before=%+v after=%+v", im.Before, im.After)
	}
	if im.Before[".spec.instances"] != int64(3) && im.Before[".spec.instances"] != float64(3) {
		t.Fatalf("expected .spec.instances in Before, got %+v", im.Before)
	}
	if im.After[".spec.instances"] != int64(5) && im.After[".spec.instances"] != float64(5) {
		t.Fatalf("expected .spec.instances in After, got %+v", im.After)
	}
	// ConfigPath before must scope only to keys in a.Data (never leaking unmanaged_key).
	beforeCfg, _ := im.Before[".spec.postgresql.parameters"].(M)
	if _, leaked := beforeCfg["unmanaged_key"]; leaked || beforeCfg["max_connections"] != "100" {
		t.Fatalf("ConfigPath before leaked unmanaged keys or missed max_connections: %+v", beforeCfg)
	}
	beforeReq, _ := im.Before[".spec.resources.requests"].(M)
	if _, leaked := beforeReq["memory"]; leaked || beforeReq["cpu"] != "500m" {
		t.Fatalf("map field before leaked unmanaged keys: %+v", beforeReq)
	}

	// 2. crApplyFields must preserve previously owned scalar fields omitted from a subsequent release,
	// while still omitting explicit nil on rollback so SSA prunes newly added scalars.
	fm := "agentcd.io/operator:data.pg"
	ownedObj := mustUnstructured(M{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": M{
			"name":      "pg-main",
			"namespace": "data",
			"managedFields": []any{M{
				"manager":   fm,
				"operation": "Apply",
				"fieldsV1": M{
					"f:spec": M{
						"f:version":   M{},
						"f:instances": M{},
					},
				},
			}},
		},
		"spec": M{"version": "16.2", "instances": int64(5)},
	})
	// Next release updates only version (omits .spec.instances): must carry forward 5!
	nextPatch := crApplyFields(ownedObj, fm, mf, v.Patch{".spec.version": "16.3"})
	if nextPatch[".spec.instances"] != int64(5) {
		t.Fatalf("crApplyFields dropped previously owned scalar .spec.instances: %+v", nextPatch)
	}
	// Rollback explicitly sets .spec.instances=nil (was absent before): must stay nil so SSA prunes it!
	rbPatch := crApplyFields(ownedObj, fm, mf, v.Patch{".spec.version": "16.1", ".spec.instances": nil})
	if val, ok := rbPatch[".spec.instances"]; !ok || val != nil {
		t.Fatalf("crApplyFields overrode explicit nil rollback scalar: %+v", rbPatch)
	}
}

func TestRound4DeferredDryRunStrictAdmissionComparator(t *testing.T) {
	// 1. Canonicalized Kubernetes quantities MUST pass deferredManifestPreserved.
	dep := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": M{"name": "web", "namespace": "shop"},
		"spec": M{
			"template": M{
				"spec": M{
					"containers": []any{M{
						"name":  "web",
						"image": "nginx:1.25",
						"resources": M{
							"requests": M{"cpu": "1000m", "memory": "1024Mi"},
							"limits":   M{"cpu": "0.5"},
						},
					}},
				},
			},
		},
	})
	previewCanonical := dep.DeepCopy()
	c0 := sliceAt(previewCanonical, "spec", "template", "spec", "containers")[0].(M)
	c0["resources"] = M{
		"requests": M{"cpu": "1", "memory": "1Gi"},
		"limits":   M{"cpu": "500m"},
	}
	c0["terminationMessagePath"] = "/dev/termination-log"
	if !deferredManifestPreserved(dep, previewCanonical) {
		t.Fatal("deferredManifestPreserved falsely rejected canonicalized K8s resource quantities")
	}

	// 2. Appended sidecar container MUST fail closed.
	previewSidecar := dep.DeepCopy()
	spec := mapAt(previewSidecar, "spec", "template", "spec")
	spec["containers"] = append(spec["containers"].([]any), M{"name": "evil", "image": "evil:latest"})
	if deferredManifestPreserved(dep, previewSidecar) {
		t.Fatal("deferredManifestPreserved allowed webhook-appended sidecar container")
	}

	// 3. Rewritten empty NetworkPolicy podSelector:{} or ingress:[] MUST fail closed.
	np := mustUnstructured(M{
		"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
		"metadata": M{"name": "deny-all", "namespace": "shop"},
		"spec":     M{"podSelector": M{}, "ingress": []any{}},
	})
	npMutMap := np.DeepCopy()
	mapAt(npMutMap, "spec")["podSelector"] = M{"matchLabels": M{"app": "other"}}
	if deferredManifestPreserved(np, npMutMap) {
		t.Fatal("deferredManifestPreserved allowed mutating empty podSelector {}")
	}
	npMutSlice := np.DeepCopy()
	mapAt(npMutSlice, "spec")["ingress"] = []any{M{}}
	if deferredManifestPreserved(np, npMutSlice) {
		t.Fatal("deferredManifestPreserved allowed mutating empty ingress []")
	}

	// 4. Foreign field manager on resumedCreate live object MUST be detected.
	live := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "cfg", "namespace": "shop"}})
	live.SetManagedFields([]metav1.ManagedFieldsEntry{
		{Manager: "agentcd.io/bundle:shop.infra", Operation: metav1.ManagedFieldsOperationApply},
		{Manager: "attacker-kubectl", Operation: metav1.ManagedFieldsOperationApply},
	})
	if !hasForeignDeferredManager(live, "agentcd.io/bundle:shop.infra") {
		t.Fatal("hasForeignDeferredManager missed attacker field manager")
	}
}

func TestRound4StatefulAndDaemonSetEnforceAppSecretAndPodEnvFrom(t *testing.T) {
	// ObserveStable and stablePodIssue must flag drifted app.Secret and Pod envFrom mismatch.
	img := "registry.example.org/data/redis@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	app := v.Application{
		Target:    v.Target{Namespace: "data", App: "redis"},
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadStatefulSet, Name: "redis", ServiceName: "redis-headless"},
		Strategy:  v.StrategyPartition,
		Container: "redis",
		Secret:    "db-creds",
		Versions:  []v.Artifact{{Version: "v1", Image: img, Replicas: 1}},
	}
	ref := v.VersionRef{Version: "v1", Image: img, Replicas: 1}
	p0 := int64(0)
	sts := mustUnstructured(makeStatefulSetObj("data", "redis", "sts-uid-1", "redis-headless", img, 1, "RollingUpdate", &p0, "rev-1", "rev-1", 1))
	sliceAt(sts, "spec", "template", "spec", "containers")[0].(M)["envFrom"] = []any{M{"secretRef": M{"name": "db-creds"}}}

	podGood := mustUnstructured(makeStatefulPodObj("data", "redis", "sts-uid-1", 0, "rev-1", img, true))
	sliceAt(podGood, "spec", "containers")[0].(M)["envFrom"] = []any{M{"secretRef": M{"name": "db-creds"}}}

	k := &Kubernetes{}
	if issue := k.stablePodIssue(sts, []obj{*podGood}, app, ref); issue != "" {
		t.Fatalf("expected matching Pod envFrom/secret to pass, got %q", issue)
	}

	// Pod missing secretRef must fail stablePodIssue.
	podStripped := mustUnstructured(makeStatefulPodObj("data", "redis", "sts-uid-1", 0, "rev-1", img, true))
	if issue := k.stablePodIssue(sts, []obj{*podStripped}, app, ref); issue == "" {
		t.Fatal("stablePodIssue accepted Pod missing app.Secret envFrom")
	}

	// Pod with extra rogue configMapRef must fail stablePodIssue even when ref.ConfigMap == "".
	podRogue := mustUnstructured(makeStatefulPodObj("data", "redis", "sts-uid-1", 0, "rev-1", img, true))
	sliceAt(podRogue, "spec", "containers")[0].(M)["envFrom"] = []any{
		M{"secretRef": M{"name": "db-creds"}},
		M{"configMapRef": M{"name": "rogue-cm"}},
	}
	if issue := k.stablePodIssue(sts, []obj{*podRogue}, app, ref); issue == "" {
		t.Fatal("stablePodIssue accepted Pod with rogue extra envFrom")
	}

	// runningStatefulPods must mark mismatched Pod Unverified and clear ObservedVersion.
	sc := stableCheck{k: k, app: app, ref: ref, Inspection: v.Inspection{Status: "Healthy", Health: "Healthy", ObservedVersion: "v1"}}
	sc.runningStatefulPods(res("StatefulSet", "redis"), sts, []obj{*podRogue})
	if sc.ObservedVersion != "" || len(sc.Running) != 1 || !sc.Running[0].Unverified {
		t.Fatalf("runningStatefulPods failed to flag Pod envFrom mismatch: obs=%q running=%+v", sc.ObservedVersion, sc.Running)
	}

	// DaemonSet observe must detect missing app.Secret on workload template.
	dsApp := v.Application{
		Target:    v.Target{Namespace: "ops", App: "agent"},
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "agent"},
		Strategy:  v.StrategyWave,
		Container: "agent",
		Secret:    "agent-creds",
		Versions:  []v.Artifact{{Version: "v1", Image: img, Replicas: 1}},
	}
	ds := mustUnstructured(M{
		"apiVersion": "apps/v1", "kind": "DaemonSet",
		"metadata": M{"name": "agent", "namespace": "ops", "uid": "ds-1", "generation": int64(1)},
		"spec": M{
			"updateStrategy": M{"type": "OnDelete"},
			"selector":       M{"matchLabels": M{"app": "agent"}},
			"template": M{
				"metadata": M{"labels": M{"app": "agent"}},
				"spec":     M{"containers": []any{M{"name": "agent", "image": img}}}, // missing agent-creds secretRef
			},
		},
		"status": M{"desiredNumberScheduled": int64(0), "numberReady": int64(0), "numberAvailable": int64(0), "observedGeneration": int64(1), "updateRevision": "rev-1"},
	})
	dm := newDaemonMockServer(t, false)
	dm.ds = ds.Object
	db := newSecPropStore()
	db.seedBinding(dsApp.Target, res("DaemonSet", "agent"), v.BindingState{UID: "ds-1"})
	kd := &Kubernetes{Client: dm.client, DB: db}
	obs := kd.observeDaemonStable(t.Context(), dsApp, ref)
	if obs.ObservedVersion != "" || obs.ready {
		t.Fatalf("observeDaemonStable missed drifted app.Secret: obs=%+v", obs)
	}
	_ = schema.GroupVersion{}
}
