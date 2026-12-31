package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type operatorMockServer struct {
	mu           sync.Mutex
	cr           M
	patches      []M
	fieldMgrs    []string
	contentTypes []string
	forceParams  []string
	srv          *httptest.Server
	client       dynamic.Interface
}

func cnpgMapper() meta.RESTMapper {
	gv := schema.GroupVersion{Group: "postgresql.cnpg.io", Version: "v1"}
	m := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	m.Add(gv.WithKind("Cluster"), meta.RESTScopeNamespace)
	return m
}

func deepMergeMap(dst, src M) M {
	out := canonical(dst).(M)
	for k, val := range src {
		if sm, ok := val.(M); ok {
			if dm, dok := out[k].(M); dok {
				out[k] = deepMergeMap(dm, sm)
				continue
			}
		}
		out[k] = canonical(val)
	}
	return out
}

func newOperatorMockServer(t *testing.T) *operatorMockServer {
	t.Helper()
	os := &operatorMockServer{}
	os.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		os.mu.Lock()
		defer os.mu.Unlock()
		if os.cr == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		switch r.Method {
		case http.MethodGet:
			_ = json.NewEncoder(w).Encode(os.cr)
			return
		case http.MethodPatch:
			var body M
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			os.patches = append(os.patches, canonical(body).(M))
			os.fieldMgrs = append(os.fieldMgrs, r.URL.Query().Get("fieldManager"))
			os.contentTypes = append(os.contentTypes, r.Header.Get("Content-Type"))
			os.forceParams = append(os.forceParams, r.URL.Query().Get("force"))
			os.cr = deepMergeMap(os.cr, body)
			meta := at[M](os.cr, "metadata")
			meta["generation"] = int64(valueInt(meta["generation"])) + 1
			meta["resourceVersion"] = fmt.Sprintf("%d", len(os.patches)+1)
			_ = json.NewEncoder(w).Encode(os.cr)
			return
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(os.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: os.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	os.client = cl
	return os
}

func makeCNPGCluster(ns, name, uidVal, image string, phase string, obsGen int64) M {
	return M{
		"apiVersion": "postgresql.cnpg.io/v1",
		"kind":       "Cluster",
		"metadata": M{
			"name":            name,
			"namespace":       ns,
			"uid":             uidVal,
			"resourceVersion": "1",
			"generation":      int64(1),
		},
		"spec": M{
			"instances": int64(3),
			"imageName": image,
			"storage":   M{"size": "100Gi", "storageClass": "fast-ssd"},
			"backup":    M{"retentionPolicy": "30d"},
			"postgresql": M{
				"parameters": M{"max_connections": "200", "shared_buffers": "256MB"},
				"pg_hba":     []any{"host all all 10.0.0.0/8 scram-sha-256"},
			},
		},
		"status": M{
			"observedGeneration": obsGen,
			"image":              image,
			"phase":              phase,
			"conditions": []any{
				M{"type": "Ready", "status": "True"},
			},
		},
	}
}

func TestOperatorCRPatchSSAOnlyTouchesWhitelistedFields(t *testing.T) {
	os := newOperatorMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "orders-pg"}
	imgV1 := "ghcr.io/cloudnative-pg/postgresql:16.1@sha256:aaaa"
	imgV2 := "ghcr.io/cloudnative-pg/postgresql:16.2@sha256:bbbb"
	os.cr = makeCNPGCluster("data", "orders-pg", "cr-uid-1", imgV1, "Cluster in healthy state", 1)
	db.seedBinding(target, res("Cluster", "orders-pg"), v.BindingState{UID: "cr-uid-1"})

	k := &Kubernetes{Client: os.client, DB: db, Mapper: cnpgMapper()}
	mf := &v.ManagedFieldsSpec{
		ImagePath:  ".spec.imageName",
		ConfigPath: ".spec.postgresql.parameters",
	}
	task := &Task{
		Target: target,
		Action: v.Action{
			Type:          "crPatch",
			Name:          "orders-pg",
			APIVersion:    "postgresql.cnpg.io/v1",
			ResourceKind:  "Cluster",
			Image:         imgV2,
			ManagedFields: mf,
			Data:          map[string]string{"max_connections": "300", "shared_buffers": "512MB"},
		},
		Op: v.Operation{ID: "op-cr-1"},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatalf("Prepare crPatch failed: %v", err)
	}
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("Execute crPatch failed: state=%s code=%s msg=%s", task.Op.State, task.Op.Code, task.Op.Message)
	}
	if len(os.patches) != 1 {
		t.Fatalf("expected 1 SSA patch, got %d", len(os.patches))
	}

	// Verify SSA HTTP semantics.
	if os.contentTypes[0] != "application/apply-patch+yaml" {
		t.Fatalf("expected SSA content type, got %q", os.contentTypes[0])
	}
	if os.fieldMgrs[0] != "agentcd.io/operator:data.orders-pg" {
		t.Fatalf("unexpected fieldManager %q", os.fieldMgrs[0])
	}
	if os.forceParams[0] != "true" {
		t.Fatalf("expected force=true, got %q", os.forceParams[0])
	}

	// Verify ONLY whitelisted fields were sent in the SSA payload!
	sentSpec := at[M](os.patches[0], "spec")
	if len(sentSpec) != 2 || sentSpec["imageName"] != imgV2 {
		t.Fatalf("unexpected SSA spec keys: %#v", sentSpec)
	}
	for _, forbidden := range []string{"instances", "storage", "backup"} {
		if _, exists := sentSpec[forbidden]; exists {
			t.Fatalf("Operator-owned field %q leaked into SSA patch: %#v", forbidden, sentSpec)
		}
	}
	sentPG := at[M](sentSpec, "postgresql")
	if len(sentPG) != 1 || sentPG["pg_hba"] != nil {
		t.Fatalf("Operator-owned postgresql fields leaked into SSA patch: %#v", sentPG)
	}

	// Verify Operator-owned fields survived on the live CR.
	liveSpec := at[M](os.cr, "spec")
	if valueInt(liveSpec["instances"]) != 3 || at[M](liveSpec, "storage")["size"] != "100Gi" {
		t.Fatalf("Operator-owned fields lost on live CR: %#v", liveSpec)
	}

	// Rollback restores previous image and parameters cleanly via SSA.
	undoTask := &Task{
		Target:    target,
		Action:    task.Action,
		Undo:      task.Op.Change,
		InRestore: true,
		Op:        v.Operation{ID: "op-cr-undo"},
	}
	if err := k.Prepare(t.Context(), undoTask); err != nil {
		t.Fatalf("Prepare crPatch undo failed: %v", err)
	}
	k.Execute(t.Context(), undoTask, false)
	if undoTask.Op.State != v.Succeeded {
		t.Fatalf("Execute crPatch undo failed: %+v", undoTask.Op)
	}
	if at[M](os.cr, "spec")["imageName"] != imgV1 {
		t.Fatalf("undo did not restore imageName to %s: %#v", imgV1, at[M](os.cr, "spec")["imageName"])
	}
}

func TestOperatorCRSettingsOwnership(t *testing.T) {
	mf := &v.ManagedFieldsSpec{ImagePath: ".spec.imageName", ConfigPath: ".spec.postgresql.parameters"}
	a := v.Action{Name: "orders-pg", APIVersion: "postgresql.cnpg.io/v1", ResourceKind: "Cluster", ManagedFields: mf}
	owner := func(manager, operation string, keys M) M {
		return M{"manager": manager, "operation": operation, "fieldsV1": M{
			"f:spec": M{"f:postgresql": M{"f:parameters": keys}},
		}}
	}
	atomic := owner("operator", "Update", M{})
	granular := owner("operator", "Apply", M{"f:max_connections": M{}, "f:shared_buffers": M{}})
	change := M{"max_connections": "300", "extra": "added"}
	for _, tc := range []struct {
		name   string
		owners []any
		delta  M
		want   M
	}{
		{"first atomic update", []any{atomic}, change, M{"max_connections": "300", "shared_buffers": "256MB", "extra": "added"}},
		{"image only leaves external map alone", []any{atomic}, nil, nil},
		{"granular update", []any{granular}, change, change},
		// Applying an empty granular map also produces a leaf entry. Other
		// managers' per-key records disambiguate it from an atomic map.
		{"empty granular owner", []any{owner("other", "Apply", M{}), granular}, change, change},
		{"prior empty granular apply", []any{granular, owner("agentcd", "Apply", M{})}, change, change},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live := &obj{Object: makeCNPGCluster("data", a.Name, "uid", "db:v1", "Ready", 1)}
			at[M](live.Object, "metadata")["managedFields"] = tc.owners
			after := v.Patch{mf.ImagePath: "db:v2"}
			if tc.delta != nil {
				after[mf.ConfigPath] = tc.delta
			}
			fields := crApplyFields(live, "agentcd", mf, after)
			payload, err := buildCRSSAPayload(a, live, "op", fields, allowedCRWritePaths(mf))
			if err != nil {
				t.Fatal(err)
			}
			var patch obj
			if err := json.Unmarshal(payload, &patch); err != nil {
				t.Fatal(err)
			}
			if got := readCRPath(&patch, mf.ConfigPath); !v.JSONEqual(got, tc.want) {
				t.Fatalf("SSA parameters = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOperatorCRReadyAdoptionAndStable(t *testing.T) {
	os := newOperatorMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "orders-pg"}
	imgV1 := "ghcr.io/cloudnative-pg/postgresql:16.1@sha256:aaaa"
	os.cr = makeCNPGCluster("data", "orders-pg", "cr-uid-1", imgV1, "Cluster in healthy state", 1)

	k := &Kubernetes{Client: os.client, DB: db, Mapper: cnpgMapper()}
	rd := &v.CRReadinessSpec{
		ImagePath: ".status.image",
		Conditions: []v.CRCondition{
			{Path: ".status.phase", Equals: "Cluster in healthy state"},
			{Path: ".status.conditions[type=Ready].status", Equals: "True"},
		},
	}
	readyTask := &Task{
		Target: target,
		Action: v.Action{
			Type:         "crReady",
			Name:         "orders-pg",
			APIVersion:   "postgresql.cnpg.io/v1",
			ResourceKind: "Cluster",
			Image:        imgV1,
			Readiness:    rd,
		},
		Op: v.Operation{ID: "op-cr-ready"},
	}
	if err := k.Prepare(t.Context(), readyTask); err != nil {
		t.Fatalf("Prepare crReady failed: %v", err)
	}
	k.Execute(t.Context(), readyTask, false)
	if readyTask.Op.State != v.Succeeded || readyTask.Op.Result["ready"] != true {
		t.Fatalf("crReady failed: %+v", readyTask.Op)
	}

	// Adoption + CheckStable + ObserveStable.
	app := v.Application{
		Target: target,
		Workload: &v.WorkloadSpec{
			Kind:         v.WorkloadCustomResource,
			Name:         "orders-pg",
			APIVersion:   "postgresql.cnpg.io/v1",
			ResourceKind: "Cluster",
			ManagedFields: &v.ManagedFieldsSpec{
				ImagePath:  ".spec.imageName",
				ConfigPath: ".spec.postgresql.parameters",
			},
			Readiness: rd,
		},
		Strategy:          v.StrategyOperator,
		DataCompatibility: v.DataCompatibilityForwardOnly,
		Versions:          []v.Artifact{{Version: "v16.1", Image: imgV1, Replicas: 1}},
	}
	ref, err := k.InspectAdoption(t.Context(), app, "v16.1")
	if err != nil {
		t.Fatalf("InspectAdoption CR failed: %v", err)
	}
	if ref.Version != "v16.1" || ref.Adopted == nil || len(ref.Adopted.Resources) != 1 {
		t.Fatalf("unexpected CR adoption ref: %+v", ref)
	}
	db.seedBinding(target, res("Cluster", "orders-pg"), v.BindingState{UID: "cr-uid-1"})
	if err := k.CheckStable(t.Context(), app, ref); err != nil {
		t.Fatalf("CheckStable CR failed: %v", err)
	}
	obs, err := k.ObserveStable(t.Context(), app, ref)
	if err != nil || obs.Status != "Healthy" {
		t.Fatalf("ObserveStable CR unexpected: obs=%+v err=%v", obs, err)
	}

	// Patrol receives an application without its image-only runtime catalog.
	ciOnly := app
	ciOnly.Versions = nil
	if err := k.CheckStable(t.Context(), ciOnly, ref); err != nil {
		t.Fatalf("image-only version failed stable check: %v", err)
	}
	configured := app
	configured.Versions = []v.Artifact{
		{Version: "a", Image: imgV1, Config: map[string]string{"missing": ""}},
		{Version: "b", Image: imgV1, Config: map[string]string{"max_connections": "200"}},
	}
	picked, err := k.InspectAdoption(t.Context(), configured, "")
	if err != nil || picked.Version != "b" {
		t.Fatalf("expected only the version with matching managed keys, got %+v, %v", picked, err)
	}
	if err := k.CheckStable(t.Context(), ciOnly, picked); !isFault(err, "RESOURCE_DRIFT") {
		t.Fatalf("missing configuration declaration did not block stable check: %v", err)
	}

	// Unhealthy status fails CheckStable.
	os.mu.Lock()
	at[M](os.cr, "status")["phase"] = "Setting up primary"
	os.mu.Unlock()
	if err := k.CheckStable(t.Context(), app, ref); err == nil {
		t.Fatal("expected CheckStable CR to fail when phase is unhealthy")
	}
}

func TestOperatorQualifiedConditionGeneration(t *testing.T) {
	o := mustUnstructured(makeCNPGCluster("data", "db", "uid", "pg:v2", "healthy", 2))
	o.SetGeneration(2)
	condition := M{"type": "example.org/Ready", "status": "True"}
	mapAt(o, "status")["conditions"] = []any{condition}
	path := ".status.conditions[type=example.org/Ready].status"
	spec := &v.CRReadinessSpec{Conditions: []v.CRCondition{{Path: path, Equals: "True"}}}
	for _, tc := range []struct {
		generation any
		ready      bool
	}{{int64(1), false}, {"2", false}, {int64(2), true}} {
		condition["observedGeneration"] = tc.generation
		if _, ready, err := crReadinessOK(o, "", spec); err != nil || ready != tc.ready || currentBundleCondition(o, path) != tc.ready {
			t.Fatalf("coordinated generation check for %#v: ready=%t err=%v", tc.generation, ready, err)
		}
	}
}

func TestPropertyOperatorCRSSAWhitelistAndPathSafety(t *testing.T) {
	// Bad write paths MUST be rejected.
	for _, bad := range []string{
		"",
		".",
		".status.phase",
		".metadata.annotations",
		".metadata.ownerReferences",
		".spec",
		".spec..image",
		".spec.containers[0].image",
		".spec.*",
		"apiVersion",
	} {
		if _, err := parseWritePath(bad); err == nil {
			t.Fatalf("expected invalid write path %q to be rejected", bad)
		}
	}

	// Forbidden kinds in parseCRGVK MUST be rejected.
	for _, tc := range [][2]string{
		{"v1", "Secret"},
		{"v1", "secret"},
		{"v1", "PersistentVolumeClaim"},
		{"v1", "PersistentVolume"},
		{"v1", "Namespace"},
		{"apiextensions.k8s.io/v1", "CustomResourceDefinition"},
	} {
		if _, err := parseCRGVK(tc[0], tc[1]); err == nil {
			t.Fatalf("expected forbidden CR GVK %s/%s to be rejected", tc[0], tc[1])
		}
	}

	// 100 randomized SSA payload generations proving ONLY whitelisted paths ever appear in spec.
	rng := rand.New(rand.NewPCG(0x09e4a704, 0x55a00001))
	for i := range 100 {
		imgPath := fmt.Sprintf(".spec.nested%d.image", rng.IntN(5))
		cfgPath := fmt.Sprintf(".spec.cfg%d.params", rng.IntN(5))
		mf := &v.ManagedFieldsSpec{ImagePath: imgPath, ConfigPath: cfgPath}
		allowed := allowedCRWritePaths(mf)
		act := v.Action{
			Type:          "crPatch",
			Name:          "db",
			APIVersion:    "example.io/v1",
			ResourceKind:  "Database",
			Image:         "db:v2",
			ManagedFields: mf,
		}

		// Attempting to inject an un-whitelisted path in after MUST fail with 403 UNSUPPORTED_RESOURCE!
		badAfter := v.Patch{imgPath: "db:v2", ".spec.replicas": int64(99)}
		live := &obj{}
		live.SetNamespace("data")
		_, err := buildCRSSAPayload(act, live, "op-1", badAfter, allowed)
		var f *v.Error
		if !errors.As(err, &f) || f.Code != v.CodeUnsupportedResource {
			t.Fatalf("case=%d expected UNSUPPORTED_RESOURCE for un-whitelisted path, got %v", i, err)
		}

		// Valid whitelisted payload must contain ONLY imagePath (and cfgPath when present).
		goodAfter := v.Patch{imgPath: "db:v2", cfgPath: M{"k": "v"}}
		raw, err := buildCRSSAPayload(act, live, "op-1", goodAfter, allowed)
		if err != nil {
			t.Fatalf("case=%d buildCRSSAPayload failed: %v", i, err)
		}
		var parsed M
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Fatal(err)
		}
		for topKey := range parsed {
			if topKey != "apiVersion" && topKey != "kind" && topKey != "metadata" && topKey != "spec" {
				t.Fatalf("case=%d unexpected top-level key %q in SSA payload", i, topKey)
			}
		}
		specMap := at[M](parsed, "spec")
		wantTop1 := strings.Split(strings.TrimPrefix(imgPath, "."), ".")[1]
		wantTop2 := strings.Split(strings.TrimPrefix(cfgPath, "."), ".")[1]
		for k := range specMap {
			if k != wantTop1 && k != wantTop2 {
				t.Fatalf("case=%d unexpected spec key %q in SSA payload: %#v", i, k, specMap)
			}
		}
	}
}

func TestOperatorCRMultiPathAndVersionPathSSA(t *testing.T) {
	os := newOperatorMockServer(t)
	db := newSecPropStore()
	target := v.Target{Namespace: "data", App: "events-kafka"}

	// Simulate an Operator CR (e.g. Strimzi Kafka) using .spec.kafka.version
	// (non-image scalar) plus additional whitelisted scalar & map fields.
	os.cr = M{
		"apiVersion": "kafka.strimzi.io/v1beta2",
		"kind":       "Kafka",
		"metadata": M{
			"name":            "events-kafka",
			"namespace":       "data",
			"uid":             "kafka-uid-1",
			"resourceVersion": "1",
			"generation":      int64(1),
		},
		"spec": M{
			"kafka": M{
				"version":  "3.7.0",
				"replicas": int64(3),
				"config":   M{"offsets.topic.replication.factor": "3", "log.retention.hours": "168"},
			},
			"entityOperator": M{
				"topicOperator": M{"image": "quay.io/strimzi/operator:0.42.0"},
			},
		},
		"status": M{
			"observedGeneration": int64(1),
			"kafkaVersion":       "3.7.0",
			"conditions":         []any{M{"type": "Ready", "status": "True"}},
		},
	}
	db.seedBinding(target, res("Kafka", "events-kafka"), v.BindingState{UID: "kafka-uid-1"})

	gv := schema.GroupVersion{Group: "kafka.strimzi.io", Version: "v1beta2"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("Kafka"), meta.RESTScopeNamespace)

	k := &Kubernetes{Client: os.client, DB: db, Mapper: mapper}
	mf := &v.ManagedFieldsSpec{
		VersionPath: ".spec.kafka.version",
		Fields: []v.ManagedFieldRule{
			{Path: ".spec.entityOperator.topicOperator.image", Type: "scalar"},
			{Path: ".spec.kafka.config", Type: "map"},
		},
	}
	task := &Task{
		Target: target,
		Action: v.Action{
			Type:          "crPatch",
			Name:          "events-kafka",
			APIVersion:    "kafka.strimzi.io/v1beta2",
			ResourceKind:  "Kafka",
			Image:         "3.8.0",
			ManagedFields: mf,
			Fields: map[string]any{
				".spec.entityOperator.topicOperator.image": "quay.io/strimzi/operator:0.43.0",
				".spec.kafka.config":                       map[string]any{"log.retention.hours": "336"},
			},
		},
		Op: v.Operation{ID: "op-kafka-1"},
	}
	if err := k.Prepare(t.Context(), task); err != nil {
		t.Fatalf("Prepare multi-path crPatch failed: %v", err)
	}
	k.Execute(t.Context(), task, false)
	if task.Op.State != v.Succeeded {
		t.Fatalf("Execute multi-path crPatch failed: %+v", task.Op)
	}
	// Verify all three whitelisted paths updated while unmanaged spec.kafka.replicas stayed untouched.
	if got := readCRPath(&obj{Object: os.cr}, ".spec.kafka.version"); got != "3.8.0" {
		t.Fatalf("expected version 3.8.0, got %v", got)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.entityOperator.topicOperator.image"); got != "quay.io/strimzi/operator:0.43.0" {
		t.Fatalf("expected updated topicOperator image, got %v", got)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.kafka.config"); !v.JSONEqual(got, M{"offsets.topic.replication.factor": "3", "log.retention.hours": "336"}) {
		t.Fatalf("expected merged kafka config, got %v", got)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.kafka.replicas"); got != int64(3) {
		t.Fatalf("unmanaged replicas field was modified: %v", got)
	}

	// Verify undo restores all three fields cleanly.
	undoTask := &Task{
		Target: target,
		Action: task.Action,
		Undo:   task.Op.Change,
		Op:     v.Operation{ID: "op-kafka-undo"},
	}
	if err := k.Prepare(t.Context(), undoTask); err != nil {
		t.Fatalf("Prepare undo failed: %v", err)
	}
	k.Execute(t.Context(), undoTask, false)
	if undoTask.Op.State != v.Succeeded {
		t.Fatalf("Execute undo failed: %+v", undoTask.Op)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.kafka.version"); got != "3.7.0" {
		t.Fatalf("expected restored version 3.7.0, got %v", got)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.entityOperator.topicOperator.image"); got != "quay.io/strimzi/operator:0.42.0" {
		t.Fatalf("expected restored topicOperator image, got %v", got)
	}
	if got := readCRPath(&obj{Object: os.cr}, ".spec.kafka.config"); !v.JSONEqual(got, M{"offsets.topic.replication.factor": "3", "log.retention.hours": "168"}) {
		t.Fatalf("expected restored kafka config, got %v", got)
	}
}
