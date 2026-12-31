package executor

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

type bundleMockServer struct {
	mu               sync.Mutex
	objects          map[string]M // key: plural/ns/name
	applyOrder       []string
	dryRunCalls      int32
	writeCalls       int32
	deleteCalls      []string
	secretRequests   atomic.Int32
	protectedDeletes atomic.Int32
	pvcWrites        atomic.Int32
	lastFieldMgr     string
	nextUID          int
	srv              *httptest.Server
	client           dynamic.Interface
	beforeWrite      func(string)
	beforeRead       func(string)
	admit            func(key string, body M, dryRun bool) *apierrors.StatusError
}

func newBundleMockServer(t *testing.T) *bundleMockServer {
	t.Helper()
	bm := &bundleMockServer{objects: map[string]M{}}
	bm.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")

		// Parse plural, ns, name from either namespaced or cluster-scoped path.
		var plural, ns, name string
		if nsIdx := slices.Index(parts, "namespaces"); nsIdx >= 0 && nsIdx+2 < len(parts) {
			ns = parts[nsIdx+1]
			plural = parts[nsIdx+2]
			if nsIdx+3 < len(parts) {
				name = parts[nsIdx+3]
			}
		} else if len(parts) >= 3 {
			// /api/v1/<plural>/<name> or /apis/<group>/<ver>/<plural>/<name>
			if parts[0] == "api" && len(parts) >= 3 {
				plural = parts[2]
				if len(parts) >= 4 {
					name = parts[3]
				}
			} else if parts[0] == "apis" && len(parts) >= 4 {
				plural = parts[3]
				if len(parts) >= 5 {
					name = parts[4]
				}
			}
		}

		// Record security violations on the wire!
		if strings.EqualFold(plural, "secrets") {
			bm.secretRequests.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`))
			return
		}
		if r.Method == http.MethodDelete && isProtectedKindOrResource("", plural) {
			bm.protectedDeletes.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403}`))
			return
		}
		if r.Method != http.MethodGet && strings.EqualFold(plural, "persistentvolumeclaims") {
			bm.pvcWrites.Add(1)
		}

		key := plural + "/" + ns + "/" + name
		bm.mu.Lock()
		defer bm.mu.Unlock()

		switch r.Method {
		case http.MethodGet:
			if bm.beforeRead != nil {
				bm.beforeRead(key)
			}
			o, ok := bm.objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
				return
			}
			_ = json.NewEncoder(w).Encode(o)
			return

		case http.MethodPost, http.MethodPatch:
			var body M
			if r.Header.Get("Content-Type") == "application/json-patch+json" {
				var changes []struct {
					Op, Path string
					Value    any
				}
				if err := json.NewDecoder(r.Body).Decode(&changes); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				meta := M{}
				for _, change := range changes {
					if change.Op != "replace" || (change.Path != "/metadata/managedFields" && change.Path != "/metadata/resourceVersion") {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					meta[strings.TrimPrefix(change.Path, "/metadata/")] = change.Value
				}
				body = M{"metadata": meta}
			} else if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			dryRun := r.URL.Query().Get("dryRun") == "All"
			bm.lastFieldMgr = r.URL.Query().Get("fieldManager")
			meta := at[M](body, "metadata")
			if r.Method == http.MethodPost {
				name = at[string](meta, "name")
				key = plural + "/" + ns + "/" + name
			}
			if !dryRun && bm.beforeWrite != nil {
				bm.beforeWrite(key)
			}
			if bm.admit != nil {
				if err := bm.admit(key, body, dryRun); err != nil {
					err.ErrStatus.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
					w.WriteHeader(int(err.ErrStatus.Code))
					_ = json.NewEncoder(w).Encode(err.ErrStatus)
					return
				}
			}
			existing := bm.objects[key]
			if r.Method == http.MethodPost && existing != nil {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}`))
				return
			}
			if expected := at[string](meta, "uid"); expected != "" && expected != at[string](at[M](existing, "metadata"), "uid") ||
				meta["resourceVersion"] != nil && meta["resourceVersion"] != at[M](existing, "metadata")["resourceVersion"] {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409}`))
				return
			}
			var merged M
			if existing != nil {
				merged = deepMergeMap(existing, body)
			} else {
				merged = canonical(body).(M)
				meta := at[M](merged, "metadata")
				if meta["uid"] == nil || meta["uid"] == "" {
					bm.nextUID++
					meta["uid"] = fmt.Sprintf("uid-%s-%d", name, bm.nextUID)
				}
				meta["resourceVersion"] = "1"
			}
			if dryRun {
				atomic.AddInt32(&bm.dryRunCalls, 1)
			} else {
				atomic.AddInt32(&bm.writeCalls, 1)
				bm.objects[key] = merged
				bm.applyOrder = append(bm.applyOrder, fmt.Sprintf("%s/%s", at[string](merged, "kind"), name))
			}
			_ = json.NewEncoder(w).Encode(merged)
			return

		case http.MethodDelete:
			var opts metav1.DeleteOptions
			if json.NewDecoder(r.Body).Decode(&opts) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if !slices.Contains(opts.DryRun, metav1.DryRunAll) {
				bm.deleteCalls = append(bm.deleteCalls, key)
				delete(bm.objects, key)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Success"})
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	t.Cleanup(bm.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: bm.srv.URL, QPS: -1})
	if err != nil {
		t.Fatal(err)
	}
	bm.client = cl
	return bm
}

func (bm *bundleMockServer) put(plural, ns, name string, o M) {
	bm.mu.Lock()
	bm.objects[plural+"/"+ns+"/"+name] = o
	bm.mu.Unlock()
}

func mustUnstructured(m M) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: m}
}

func sampleBundleSpec() v.ManifestBundle {
	return v.ManifestBundle{
		Target: v.Target{Namespace: "shop", App: "infra"},
		Scope: v.BundleScope{
			Namespaces: []string{"shop"},
			AllowedGVKs: []v.GVK{
				{Group: "", Version: "v1", Kind: "ServiceAccount"},
				{Group: "", Version: "v1", Kind: "ConfigMap"},
				{Group: "", Version: "v1", Kind: "Service"},
				{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "Role"},
				{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "RoleBinding"},
				{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"},
				{Group: "batch", Version: "v1", Kind: "CronJob"},
			},
		},
		PrunePolicy: v.PrunePolicyManual,
	}
}

func TestBundlePreviewApplyAdoptPruneAndRollback(t *testing.T) {
	bm := newBundleMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	bundle := sampleBundleSpec()

	// Seed an existing ConfigMap so we observe create, update, and unchanged ops.
	bm.put("configmaps", "shop", "existing-cm", M{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": M{"name": "existing-cm", "namespace": "shop", "uid": "uid-cm-1", "resourceVersion": "1"},
		"data":     M{"k": "old"},
	})
	bm.put("networkpolicies", "shop", "obsolete-np", M{
		"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
		"metadata": M{"name": "obsolete-np", "namespace": "shop", "uid": "uid-np-old", "resourceVersion": "1"},
		"spec":     M{"podSelector": M{}},
	})
	db.seedBinding(bundle.Target, res("NetworkPolicy", "obsolete-np"), v.BindingState{UID: "uid-np-old"})

	// Pass manifests deliberately OUT OF ORDER to prove deterministic tier ordering!
	manifestsV1 := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "batch/v1", "kind": "CronJob", "metadata": M{"name": "nightly", "namespace": "shop"}, "spec": M{"schedule": "0 2 * * *"}}),
		mustUnstructured(M{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": M{"name": "rb", "namespace": "shop"}, "roleRef": M{"kind": "Role", "name": "r"}}),
		mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "existing-cm", "namespace": "shop"}, "data": M{"k": "v1"}}),
		mustUnstructured(M{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": M{"name": "worker", "namespace": "shop"}}),
	}
	prevResources := []v.BundleManifestDigest{
		{GVK: v.GVK{Group: "networking.k8s.io", Version: "v1", Kind: "NetworkPolicy"}, Namespace: "shop", Name: "obsolete-np", UID: "uid-np-old"},
		// Also include a protected PVC in previous resources -> MUST NOT appear in PruneList!
		{GVK: v.GVK{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}, Namespace: "shop", Name: "db-data-0", UID: "uid-pvc-0"},
	}

	// 1. BundlePreview with dryRun=All and prune=true.
	preview, err := k.BundlePreview(t.Context(), bundle, "v1.0.0", "sha256:1111", manifestsV1, prevResources, true)
	if err != nil {
		t.Fatalf("BundlePreview failed: %v", err)
	}
	if !preview.Allowed || preview.PreviewDigest == "" {
		t.Fatalf("expected allowed preview with digest, got %+v", preview)
	}
	if atomic.LoadInt32(&bm.writeCalls) != 0 || atomic.LoadInt32(&bm.dryRunCalls) != 4 {
		t.Fatalf("preview must use dryRun=All only: writes=%d dryRuns=%d", bm.writeCalls, bm.dryRunCalls)
	}
	if bm.lastFieldMgr != "agentcd.io/bundle:shop.infra" {
		t.Fatalf("unexpected fieldManager: %q", bm.lastFieldMgr)
	}
	// Verify deterministic tier order: ServiceAccount (tier 1) -> RoleBinding (tier 2) -> ConfigMap (tier 3) -> CronJob (tier 6).
	wantOrder := []string{"ServiceAccount", "RoleBinding", "ConfigMap", "CronJob"}
	for i, d := range preview.Diffs {
		if d.GVK.Kind != wantOrder[i] {
			t.Fatalf("preview order[%d]=%s, want %s", i, d.GVK.Kind, wantOrder[i])
		}
	}
	// Verify PruneList includes obsolete-np and EXCLUDES protected PVC db-data-0!
	if len(preview.PruneList) != 1 || preview.PruneList[0].Name != "obsolete-np" {
		t.Fatalf("unexpected PruneList: %+v", preview.PruneList)
	}
	hasProtectedWarn := slices.ContainsFunc(preview.Findings, func(f v.Finding) bool {
		return f.Severity == "warning" && f.Code == v.CodeProtectedResource
	})
	if !hasProtectedWarn {
		t.Fatalf("expected PROTECTED_RESOURCE warning for retained PVC, got %+v", preview.Findings)
	}

	// 2. BundleApply executes in deterministic order and prunes ONLY the previewed obsolete-np!
	summary, err := k.BundleApply(t.Context(), bundle, "v1.0.0", "sha256:1111", manifestsV1, preview.PruneList, "op-bundle-1")
	if err != nil {
		t.Fatalf("BundleApply failed: %v", err)
	}
	if summary.Created != 3 || summary.Updated != 1 || summary.Pruned != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	wantApplyOrder := []string{"ServiceAccount/worker", "RoleBinding/rb", "ConfigMap/existing-cm", "CronJob/nightly"}
	if !slices.Equal(bm.applyOrder, wantApplyOrder) {
		t.Fatalf("applyOrder=%v, want %v", bm.applyOrder, wantApplyOrder)
	}

	// 3. Re-applying identical manifests reports all unchanged.
	summary2, err := k.BundleApply(t.Context(), bundle, "v1.0.0", "sha256:1111", manifestsV1, nil, "op-bundle-2")
	if err != nil {
		t.Fatalf("idempotent BundleApply failed: %v", err)
	}
	if summary2.Unchanged != 4 || summary2.Created != 0 || summary2.Updated != 0 {
		t.Fatalf("expected all 4 unchanged, got %+v", summary2)
	}

	// 4. BundleAdopt on a fresh bundle store claims live UIDs via dryRun=All with ZERO cluster writes!
	db2 := newSecPropStore()
	k2 := &Kubernetes{Client: bm.client, DB: db2}
	writesBeforeAdopt := atomic.LoadInt32(&bm.writeCalls)
	adoptedRef, err := k2.BundleAdopt(t.Context(), bundle, "v1.0.0", "sha256:1111", manifestsV1)
	if err != nil {
		t.Fatalf("BundleAdopt failed: %v", err)
	}
	if atomic.LoadInt32(&bm.writeCalls) != writesBeforeAdopt {
		t.Fatal("BundleAdopt must perform zero-downtime UID claim via dryRun=All without mutating cluster resources")
	}
	if len(adoptedRef.Resources) != 4 {
		t.Fatalf("expected 4 adopted resources, got %d", len(adoptedRef.Resources))
	}

	// 5. The same UID is not eligible for cleanup under adoption alone.
	manifestsV0 := manifestsV1[1:] // drop CronJob
	if result, err := k2.BundleRollback(t.Context(), bundle, "v0.9.0", "sha256:0000", manifestsV0, adoptedRef.Resources, true, "op-adopted"); err != nil || result.Pruned != 0 || len(bm.deleteCalls) != 1 {
		t.Fatalf("rollback pruned adopted resources: %+v, %v", result, err)
	}
	// The original manager has creation evidence for the CronJob.
	var currentTracked []v.BundleManifestDigest
	for _, d := range summary.Diffs {
		if d.Op == v.BundleOpCreate {
			currentTracked = append(currentTracked, v.BundleManifestDigest{
				GVK: d.GVK, Namespace: d.Namespace, Name: d.Name, UID: d.UID, Digest: d.AfterDigest, Created: true,
			})
		}
	}
	currentTracked = append(currentTracked, v.BundleManifestDigest{
		GVK: v.GVK{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}, Namespace: "shop", Name: "db-data-0", UID: "uid-pvc-0",
	})
	rbSummary, err := k.BundleRollback(t.Context(), bundle, "v0.9.0", "sha256:0000", manifestsV0, currentTracked, true, "op-bundle-rb")
	if err != nil {
		t.Fatalf("BundleRollback failed: %v", err)
	}
	if rbSummary.Pruned != 1 {
		t.Fatalf("expected 1 non-protected resource pruned during rollback, got %+v", rbSummary)
	}
	if bm.protectedDeletes.Load() != 0 || bm.secretRequests.Load() != 0 {
		t.Fatalf("security violation: protectedDeletes=%d secretRequests=%d", bm.protectedDeletes.Load(), bm.secretRequests.Load())
	}

	// A different CronJob has taken the pruned name. Reverse SSA must not
	// claim its new UID or write the previous manifest over it.
	bm.put("cronjobs", "shop", "nightly", M{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": M{"name": "nightly", "namespace": "shop", "uid": "replacement"},
		"spec":     M{"schedule": "0 3 * * *"},
	})
	writes := atomic.LoadInt32(&bm.writeCalls)
	_, err = k.BundleRollback(t.Context(), bundle, "v1.0.0", "sha256:1111", manifestsV1[:1], nil, false, "op-restore")
	var fault *v.Error
	if !errors.As(err, &fault) || fault.Code != v.CodeOwnershipConflict || atomic.LoadInt32(&bm.writeCalls) != writes {
		t.Fatalf("expected unchanged replacement and ownership conflict, got err=%v, writes=%d", err, bm.writeCalls-writes)
	}
}

func TestBundleWriteRacesDoNotClaimOrChangeReplacement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		initial bool
		nextUID string
		state   v.BindingState
	}{
		{"recreate pruned", false, "replacement", v.BindingState{RetiredUID: "old"}},
		{"repair missing", false, "replacement", v.BindingState{UID: "old", BundleGVK: v.GVK{Version: "v1", Kind: "ConfigMap"}, BundleNamespace: "shop"}},
		{"replaced during update", true, "replacement", v.BindingState{UID: "old"}},
		{"deleted during update", true, "", v.BindingState{UID: "old"}},
		{"modified during update", true, "old", v.BindingState{UID: "old"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bm, db := newBundleMockServer(t), newSecPropStore()
			k := &Kubernetes{Client: bm.client, DB: db}
			bundle := sampleBundleSpec()
			r := res("ConfigMap", "settings")
			db.seedBinding(bundle.Target, r, tc.state)
			manifest := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": r.Name, "namespace": "shop"}, "data": M{"mode": "intended"}})
			if tc.initial {
				initial := manifest.DeepCopy()
				initial.SetUID("old")
				initial.SetResourceVersion("1")
				bm.put("configmaps", "shop", r.Name, initial.Object)
			}
			bm.beforeWrite = func(key string) {
				bm.beforeWrite = nil
				delete(bm.objects, key)
				if tc.nextUID != "" {
					bm.objects[key] = M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": r.Name, "namespace": "shop", "uid": tc.nextUID, "resourceVersion": "2"}, "data": M{"mode": "external"}}
				}
			}
			_, err := k.BundleApply(t.Context(), bundle, "v1", "digest", []*obj{manifest}, nil, "op")
			if !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) && !isFault(err, v.CodeOwnershipConflict) {
				t.Fatalf("expected conflict, got %v", err)
			}
			_, state, found := k.bindingOf(t.Context(), bundle.Target, r)
			if !found || state.UID != tc.state.UID || state.RetiredUID != tc.state.RetiredUID || atomic.LoadInt32(&bm.writeCalls) != 0 {
				t.Fatalf("unexpected change: binding=%+v writes=%d", state, bm.writeCalls)
			}
		})
	}
}

func TestBundleRecoverInterruptedCreate(t *testing.T) {
	bm, db := newBundleMockServer(t), newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	bundle := sampleBundleSpec()
	r := res("ConfigMap", "settings")
	db.seedBinding(bundle.Target, r, v.BindingState{RetiredUID: "old"})
	manifest := mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": r.Name, "namespace": "shop"}, "data": M{"mode": "initial"}})
	live := manifest.DeepCopy()
	live.SetUID("new")
	live.SetResourceVersion("2")
	setMarker(live, "op")
	bm.put("configmaps", "shop", r.Name, live.Object)
	apply := func() error {
		_, err := k.BundleApply(t.Context(), bundle, "v1", "digest", []*obj{manifest}, nil, "op")
		return err
	}
	if err := apply(); !isFault(err, v.CodeOwnershipConflict) || atomic.LoadInt32(&bm.writeCalls) != 0 {
		t.Fatalf("a copied operation annotation must not authorize a replacement: %v", err)
	}

	// Simulate a POST that committed before the binding update and a
	// concurrent status write before the ownership conversion.
	at[M](live.Object, "metadata")["managedFields"] = []any{
		M{"manager": bundleFieldManager(bundle), "operation": "Update", "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": M{"f:data": M{"f:mode": M{}}}},
		M{"manager": "external", "operation": "Update", "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": M{"f:metadata": M{"f:labels": M{"f:other": M{}}}}},
	}
	bm.beforeWrite = func(key string) {
		bm.beforeWrite = nil
		at[M](bm.objects[key], "metadata")["resourceVersion"] = "3"
	}
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	_, state, found := k.bindingOf(t.Context(), bundle.Target, r)
	if !found || state.UID != "new" || state.RetiredUID != "" || !state.Created {
		t.Fatalf("did not rebind the created object: %+v", state)
	}
	recovered, err := k.BundleApply(t.Context(), bundle, "v1", "digest", []*obj{manifest}, nil, "op")
	if err != nil || recovered.Created != 1 || recovered.Diffs[0].UID != "new" {
		t.Fatalf("lost creation evidence after resuming the same operation: %+v %v", recovered, err)
	}
	got, err := k.getBundleObject(t.Context(), manifest.GroupVersionKind(), "shop", r.Name)
	if err != nil {
		t.Fatal(err)
	}
	owners := got.GetManagedFields()
	if len(owners) != 2 || owners[0].Manager != bundleFieldManager(bundle) || owners[0].Operation != "Apply" || owners[1].Manager != "external" || owners[1].Operation != "Update" {
		t.Fatalf("expected only bundle ownership to convert to Apply: %+v", owners)
	}
}

func TestBundleOwnershipConflictWithDeliveryApplication(t *testing.T) {
	bm := newBundleMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	bundle := sampleBundleSpec()

	// DeliveryApplication shop/orders owns Service/orders in namespace shop!
	appTarget := v.Target{Namespace: "shop", App: "orders"}
	db.seedBinding(appTarget, res("Service", "orders"), v.BindingState{UID: "svc-orders-uid"})
	bm.put("services", "shop", "orders", M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": "orders", "namespace": "shop", "uid": "svc-orders-uid"},
		"spec":     M{"ports": []any{M{"port": int64(80)}}},
	})

	manifests := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": M{"name": "ok-sa", "namespace": "shop"}}),
		mustUnstructured(M{"apiVersion": "v1", "kind": "Service", "metadata": M{"name": "orders", "namespace": "shop"}, "spec": M{"ports": []any{M{"port": int64(80)}}}}),
	}

	// 1. BundlePreview blocks with OWNERSHIP_CONFLICT.
	prev, err := k.BundlePreview(t.Context(), bundle, "v1", "sha256:1111", manifests, nil, false)
	if err != nil {
		t.Fatalf("BundlePreview error: %v", err)
	}
	if prev.Allowed || !slices.ContainsFunc(prev.Findings, func(f v.Finding) bool {
		return f.Severity == "block" && f.Code == v.CodeOwnershipConflict
	}) {
		t.Fatalf("expected OWNERSHIP_CONFLICT block in preview, got %+v", prev)
	}

	// 2. BundleApply fails fast with 409 OWNERSHIP_CONFLICT and issues ZERO writes!
	_, err = k.BundleApply(t.Context(), bundle, "v1", "sha256:1111", manifests, nil, "op-conflict")
	var f *v.Error
	if !errors.As(err, &f) || f.Code != v.CodeOwnershipConflict {
		t.Fatalf("expected OWNERSHIP_CONFLICT from BundleApply, got %v", err)
	}
	if atomic.LoadInt32(&bm.writeCalls) != 0 {
		t.Fatalf("BundleApply must fail fast with 0 writes on OWNERSHIP_CONFLICT, got %d", bm.writeCalls)
	}

	// 3. BundleAdopt also rejects with OWNERSHIP_CONFLICT.
	_, err = k.BundleAdopt(t.Context(), bundle, "v1", "sha256:1111", manifests)
	if !errors.As(err, &f) || f.Code != v.CodeOwnershipConflict {
		t.Fatalf("expected OWNERSHIP_CONFLICT from BundleAdopt, got %v", err)
	}
}

func TestPropertySecurityProtectedKindsNeverDeletedAcrossAllPaths(t *testing.T) {
	bm := newBundleMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	bundle := sampleBundleSpec()
	bundle.Scope.AllowedGVKs = append(bundle.Scope.AllowedGVKs,
		v.GVK{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"},
		v.GVK{Group: "", Version: "v1", Kind: "PersistentVolume"},
		v.GVK{Group: "", Version: "v1", Kind: "Namespace"},
		v.GVK{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"},
	)

	protectedCases := []struct {
		gvk    v.GVK
		ns     string
		name   string
		plural string
	}{
		{v.GVK{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"}, "shop", "data-0", "persistentvolumeclaims"},
		{v.GVK{Group: "", Version: "v1", Kind: "persistentvolumeclaim"}, "shop", "data-1", "persistentvolumeclaims"},
		{v.GVK{Group: "", Version: "v1", Kind: "PersistentVolume"}, "", "pv-0", "persistentvolumes"},
		{v.GVK{Group: "", Version: "v1", Kind: "Namespace"}, "", "shop", "namespaces"},
		{v.GVK{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}, "", "foos.example.io", "customresourcedefinitions"},
		{v.GVK{Group: "apiextensions.k8s.io", Version: "v1", Kind: " CUSTOMRESOURCEDEFINITION "}, "", "bars.example.io", "customresourcedefinitions"},
	}

	cmManifest := []*unstructured.Unstructured{
		mustUnstructured(M{"apiVersion": "v1", "kind": "ConfigMap", "metadata": M{"name": "safe-cm", "namespace": "shop"}, "data": M{"a": "1"}}),
	}

	for _, tc := range protectedCases {
		bm.put(tc.plural, tc.ns, tc.name, M{
			"apiVersion": "v1", "kind": strings.TrimSpace(tc.gvk.Kind),
			"metadata": M{"name": tc.name, "namespace": tc.ns, "uid": "uid-" + tc.name},
		})
		db.seedBinding(bundle.Target, res(strings.TrimSpace(tc.gvk.Kind), tc.name), v.BindingState{UID: "uid-" + tc.name})

		// Path 1: BundlePreview(prune=true) MUST never put protected kind into PruneList.
		prev, err := k.BundlePreview(t.Context(), bundle, "v2", "sha256:2222", cmManifest, []v.BundleManifestDigest{
			{GVK: tc.gvk, Namespace: tc.ns, Name: tc.name, UID: "uid-" + tc.name},
		}, true)
		if err != nil {
			t.Fatalf("BundlePreview(%s) error: %v", tc.gvk.Kind, err)
		}
		if len(prev.PruneList) != 0 {
			t.Fatalf("protected kind %s leaked into PruneList: %+v", tc.gvk.Kind, prev.PruneList)
		}

		// Path 2: Forged pruneList passed directly to BundleApply MUST fail with 403 PROTECTED_RESOURCE.
		forgedPrune := []v.BundleResourceDiff{{GVK: tc.gvk, Namespace: tc.ns, Name: tc.name, UID: "uid-" + tc.name, Op: v.BundleOpPrune}}
		_, err = k.BundleApply(t.Context(), bundle, "v2", "sha256:2222", cmManifest, forgedPrune, "op-forged")
		var f *v.Error
		if !errors.As(err, &f) || f.Code != v.CodeProtectedResource {
			t.Fatalf("BundleApply forged prune(%s): got err=%v, want PROTECTED_RESOURCE", tc.gvk.Kind, err)
		}

		// Path 3: Direct deleteBundleObject MUST fail with 403 PROTECTED_RESOURCE.
		_, err = k.deleteBundleObject(t.Context(), bundle, forgedPrune[0])
		if !errors.As(err, &f) || f.Code != v.CodeProtectedResource {
			t.Fatalf("deleteBundleObject(%s): got err=%v, want PROTECTED_RESOURCE", tc.gvk.Kind, err)
		}

		// Path 4: BundleRollback(prune=true) MUST retain protected kind with 0 deletes.
		_, err = k.BundleRollback(t.Context(), bundle, "v1", "sha256:1111", cmManifest, []v.BundleManifestDigest{
			{GVK: tc.gvk, Namespace: tc.ns, Name: tc.name, UID: "uid-" + tc.name},
		}, true, "op-rb")
		if err != nil {
			t.Fatalf("BundleRollback(%s) error: %v", tc.gvk.Kind, err)
		}

		// Path 5: Standard execWrite with Remove=true MUST reject with PROTECTED_RESOURCE.
		delTask := &Task{
			Target: bundle.Target,
			Action: v.Action{Type: "rollback"},
			Undo:   &v.Change{Resource: res(strings.TrimSpace(tc.gvk.Kind), tc.name), Created: true, UID: "uid-" + tc.name, CreatedDigest: "abc"},
			Op: v.Operation{
				ID: "op-del-" + tc.name,
				Change: &v.Change{
					Resource:      res(strings.TrimSpace(tc.gvk.Kind), tc.name),
					UID:           "uid-" + tc.name,
					Remove:        true,
					CreatedDigest: "abc",
				},
			},
		}
		k.Execute(t.Context(), delTask, false)
		if delTask.Op.State != v.Failed || delTask.Op.Code != v.CodeProtectedResource {
			t.Fatalf("execWrite remove(%s): got state=%s code=%s, want Failed/PROTECTED_RESOURCE", tc.gvk.Kind, delTask.Op.State, delTask.Op.Code)
		}

		// Path 6: RetireBinding MUST return false without deleting.
		retired, rerr := k.RetireBinding(t.Context(), v.Binding{Target: bundle.Target, Resource: res(strings.TrimSpace(tc.gvk.Kind), tc.name)}, v.BindingState{UID: "uid-" + tc.name})
		if rerr != nil || retired {
			t.Fatalf("RetireBinding(%s): got retired=%v err=%v, want false/nil", tc.gvk.Kind, retired, rerr)
		}
	}

	if bm.protectedDeletes.Load() != 0 || len(bm.deleteCalls) != 0 {
		t.Fatalf("PROTECTED DELETE INVARIANT VIOLATED: protectedDeletes=%d deleteCalls=%v", bm.protectedDeletes.Load(), bm.deleteCalls)
	}
}

func TestPropertySecuritySecretNeverReadOrWrittenInBundle(t *testing.T) {
	bm := newBundleMockServer(t)
	db := newSecPropStore()
	k := &Kubernetes{Client: bm.client, DB: db}
	rng := rand.New(rand.NewPCG(0x5ec4e700, 0x00bad001))

	secretVariants := []struct {
		apiVersion string
		kind       string
	}{
		{"v1", "Secret"},
		{"v1", "secret"},
		{"v1", "SECRET"},
		{"V1", "Secret"},
		{"v1", " Secret "},
		{"v1", "Secrets"},
	}

	for i := range 60 {
		sv := secretVariants[rng.IntN(len(secretVariants))]
		bundle := sampleBundleSpec()
		// Even if an attacker tries to add Secret or wildcards to AllowedGVKs!
		switch rng.IntN(4) {
		case 0:
			bundle.Scope.AllowedGVKs = append(bundle.Scope.AllowedGVKs, v.GVK{Group: "", Version: sv.apiVersion, Kind: sv.kind})
		case 1:
			bundle.Scope.AllowedGVKs = append(bundle.Scope.AllowedGVKs, v.GVK{Group: "*", Version: "*", Kind: "*"})
		case 2:
			bundle.Scope.AllowedGVKs = append(bundle.Scope.AllowedGVKs, v.GVK{Group: "", Version: "v1", Kind: "Sec*"})
		}

		secObj := mustUnstructured(M{
			"apiVersion": sv.apiVersion,
			"kind":       sv.kind,
			"metadata":   M{"name": fmt.Sprintf("db-creds-%d", i), "namespace": "shop"},
			"stringData": M{"password": "super-secret-value"},
		})
		manifests := []*unstructured.Unstructured{secObj}

		assertForbidden := func(op string, err error) {
			var f *v.Error
			if !errors.As(err, &f) || f.Code != v.CodeUnsupportedResource {
				t.Fatalf("case=%d %s(%s/%s): got err=%v, want 403 UNSUPPORTED_RESOURCE", i, op, sv.apiVersion, sv.kind, err)
			}
		}

		_, err := k.BundlePreview(t.Context(), bundle, "v1", "sha256:aaaa", manifests, nil, false)
		assertForbidden("BundlePreview", err)

		_, err = k.BundleApply(t.Context(), bundle, "v1", "sha256:aaaa", manifests, nil, "op-sec")
		assertForbidden("BundleApply", err)

		_, err = k.BundleAdoptPreview(t.Context(), bundle, "v1", "sha256:aaaa", manifests)
		assertForbidden("BundleAdoptPreview", err)

		_, err = k.BundleAdopt(t.Context(), bundle, "v1", "sha256:aaaa", manifests)
		assertForbidden("BundleAdopt", err)

		_, err = k.BundleRollback(t.Context(), bundle, "v0", "sha256:0000", manifests, nil, true, "op-rb")
		assertForbidden("BundleRollback", err)

		_, err = k.ssaPatchObject(t.Context(), secObj, "agentcd.io/bundle:shop.infra", false, "")
		assertForbidden("ssaPatchObject", err)

		_, err = k.getBundleObject(t.Context(), secObj.GroupVersionKind(), "shop", secObj.GetName())
		assertForbidden("getBundleObject", err)

		_, err = k.deleteBundleObject(t.Context(), bundle, v.BundleResourceDiff{
			GVK: v.GVK{Version: sv.apiVersion, Kind: sv.kind}, Namespace: "shop", Name: secObj.GetName(), Op: v.BundleOpPrune,
		})
		assertForbidden("deleteBundleObject", err)
	}

	if bm.secretRequests.Load() != 0 {
		t.Fatalf("SECRET BOUNDARY VIOLATED: %d HTTP requests reached /secrets", bm.secretRequests.Load())
	}
}
