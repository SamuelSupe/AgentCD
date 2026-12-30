package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	v "agentcd/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

const apiPath = "/proxy/apis/" + v.Group + "/" + v.Version + "/namespaces/test/" + Targets

func TestPollsUseSpareCapacityButYieldToReconciliation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := fairLimiter{RateLimiter: flowcontrol.NewTokenBucketRateLimiter(20, 1),
			polls: flowcontrol.NewTokenBucketRateLimiter(5, 1)}
		start := time.Now()
		poll := Polling(t.Context())
		if err := limit.Wait(poll); err != nil || time.Since(start) != 0 {
			t.Fatal("idle poll delayed", err)
		}
		if err := limit.Wait(poll); err != nil || time.Since(start) < 50*time.Millisecond {
			t.Fatal("shared budget bypassed", err)
		}
		done := make(chan error, 1)
		go func() { done <- limit.Wait(poll) }()
		synctest.Wait()
		if err := limit.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
			t.Fatal("queued poll ran ahead of reconciliation")
		default:
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func testKube(t *testing.T, handler http.HandlerFunc) Kube {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	db, err := NewKube(&rest.Config{Host: server.URL + "/proxy"}, "test")
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestApplicationPreviewUsesServerDryRunForCreateAndDelete(t *testing.T) {
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dryRun") != metav1.DryRunAll {
			t.Error("missing server dry-run")
		}
		switch r.Method {
		case "DELETE":
			var opts metav1.DeleteOptions
			if err := json.NewDecoder(r.Body).Decode(&opts); err != nil || !slices.Equal(opts.DryRun, []string{metav1.DryRunAll}) {
				t.Error("delete preview must include dryRun in the body", err)
			}
			if p := opts.Preconditions; p == nil || p.UID == nil || *p.UID != "decl" || p.ResourceVersion == nil || *p.ResourceVersion != "7" {
				t.Errorf("unguarded preview: %+v", p)
			}
		case "POST":
			if r.URL.Query().Get("fieldValidation") != "Strict" {
				t.Error("template fields must be validated")
			}
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
		fmt.Fprint(w, `{}`)
	})
	if err := db.PreviewApplication(t.Context(), "shop.orders", json.RawMessage(`{"strategy":"blueGreen"}`), Record{}); err != nil {
		t.Fatal(err)
	}
	if err := db.PreviewApplication(t.Context(), "shop.orders", nil, Record{UID: "decl", Version: "7"}); err != nil {
		t.Fatal(err)
	}
}

func TestKubeStatusAndDeletePreconditions(t *testing.T) {
	const value int64 = 9007199254740993
	type state struct {
		Generation int64 `json:"generation"`
	}
	const response = `{"kind":"ReleaseTarget","apiVersion":"agentcd.io/v1alpha1","metadata":{"name":"shop","uid":"u","resourceVersion":"%s"},"spec":{"generation":9007199254740993},"status":{"generation":9007199254740993}}`
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST " + apiPath, "PUT " + apiPath + "/shop/status":
			var body struct {
				APIVersion, Kind string
				Metadata         metav1.ObjectMeta
				Spec, Status     *state
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			m := body.Metadata
			if body.APIVersion != v.Group+"/"+v.Version || body.Kind != "ReleaseTarget" || m.Namespace != "test" || m.Name != "shop" {
				t.Errorf("unexpected object: %+v", body)
			}
			if r.Method == "POST" {
				if body.Spec == nil || body.Spec.Generation != value || body.Status != nil || m.UID != "" || m.ResourceVersion != "" {
					t.Errorf("unexpected create: %+v", body)
				}
				fmt.Fprintf(w, response, "7")
				return
			}
			if body.Status == nil || body.Status.Generation != value || body.Spec != nil || m.UID != "u" || m.ResourceVersion != "7" {
				t.Errorf("unexpected status update: %+v", body)
			}
			fmt.Fprintf(w, response, "8")
		case "DELETE " + apiPath + "/shop":
			var opts metav1.DeleteOptions
			if err := json.NewDecoder(r.Body).Decode(&opts); err != nil {
				t.Error(err)
			}
			if p := opts.Preconditions; p == nil || p.UID == nil || *p.UID != "u" || p.ResourceVersion == nil || *p.ResourceVersion != "8" {
				t.Errorf("unguarded deletion: %+v", p)
			}
			fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
		}
	})
	ctx := t.Context()
	r, err := db.Create(ctx, Targets, "shop", state{value})
	if err != nil {
		t.Fatal(err)
	}
	r, err = db.Update(ctx, Targets, r, state{value})
	if err != nil {
		t.Fatal(err)
	}
	var spec, status state
	if err = r.Decode(&spec, &status); err != nil || spec.Generation != value || status.Generation != value || r.Version != "8" {
		t.Fatal(spec, status, r.Version, err)
	}
	if err = db.Delete(ctx, Targets, r); err != nil {
		t.Fatal(err)
	}
	r.UID = ""
	if err = db.Delete(ctx, Targets, r); err == nil {
		t.Fatal("missing UID accepted")
	}
	if _, err = db.Update(ctx, Targets, r, status); err == nil {
		t.Fatal("missing UID accepted")
	}
}

func TestKubeEnsureDoesNotConflateAdjacentIntegers(t *testing.T) {
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST " + apiPath:
			w.WriteHeader(409)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}`)
		case "GET " + apiPath + "/shop":
			fmt.Fprint(w, `{"kind":"ReleaseTarget","apiVersion":"agentcd.io/v1alpha1","metadata":{"name":"shop","uid":"u","resourceVersion":"7"},"spec":{"generation":9007199254740993}}`)
		case "GET " + apiPath + "/absent":
			w.WriteHeader(404)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	})
	_, err := db.Get(t.Context(), Targets, "absent")
	if !errors.Is(err, NotFound) {
		t.Fatal(err)
	}
	for _, n := range []int64{9007199254740993, 9007199254740992} {
		_, err = Ensure(t.Context(), db, Targets, "shop", map[string]int64{"generation": n})
		var problem *v.Error
		if n == 9007199254740993 && err != nil || n == 9007199254740992 && (!errors.As(err, &problem) || problem.Code != "OWNERSHIP_CONFLICT") {
			t.Errorf("generation=%d err=%v", n, err)
		}
	}
}

func TestKubeWalkPagesAndInterruptions(t *testing.T) {
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != apiPath || q.Get("limit") != "16" {
			t.Errorf("unexpected list: %s", r.URL)
		}
		switch q.Get("continue") {
		case "":
			fmt.Fprint(w, `{"kind":"ReleaseTargetList","apiVersion":"agentcd.io/v1alpha1","metadata":{"continue":"page+/= two"},"items":[{"metadata":{"name":"one","uid":"u1","resourceVersion":"1"},"spec":{}}]}`)
		case "page+/= two":
			fmt.Fprint(w, `{"kind":"ReleaseTargetList","apiVersion":"agentcd.io/v1alpha1","metadata":{},"items":[{"metadata":{"name":"two","uid":"u2","resourceVersion":"2"},"spec":{}}]}`)
		default:
			t.Errorf("bad continuation: %s", r.URL)
		}
	})
	var seen []string
	err := Walk(t.Context(), db, Targets, func(r Record) error { seen = append(seen, r.Name); return nil })
	if err != nil || !slices.Equal(seen, []string{"one", "two"}) {
		t.Fatal(seen, err)
	}
	stop := errors.New("stop after first item")
	err = Walk(t.Context(), db, Targets, func(r Record) error {
		if r.Name != "one" {
			t.Errorf("visited %s after failure", r.Name)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
}

func TestTargetVersionsAcrossMetadataPages(t *testing.T) {
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != apiPath || r.Header.Get("Accept") != "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1" {
			t.Errorf("expected a metadata request: %s %v", r.URL, r.Header)
		}
		switch r.URL.Query().Get("continue") {
		case "":
			fmt.Fprint(w, `{"metadata":{"continue":"next"},"items":[{"metadata":{"name":"one","uid":"a","resourceVersion":"12"}},{"metadata":{"name":"unrelated","uid":"x","resourceVersion":"1"}}]}`)
		case "next":
			fmt.Fprint(w, `{"items":[{"metadata":{"name":"two","uid":"b","resourceVersion":"37"}},{"metadata":{"name":"missingVersion","uid":"c"}}]}`)
		default:
			t.Error("invalid continuation")
		}
	})
	index, err := db.TargetVersions(t.Context(), []string{"one", "two", "missingVersion", "deleted"})
	rows := index.Versions
	if err != nil || index.Complete || len(rows) != 2 || rows["one"].Version != "12" || rows["two"].UID != "b" {
		t.Fatal(index, err)
	}
}

func TestTargetAbsenceRequiresCompleteList(t *testing.T) {
	names := make([]string, 16)
	for i := range names {
		names[i] = fmt.Sprintf("target-%d", i)
	}
	for _, tc := range []struct {
		response string
		complete bool
	}{
		{`{"items":[]}`, true},
		{`{"metadata":{"continue":"more"},"items":[]}`, false},
		{`{"metadata":{}}`, false},
	} {
		db := testKube(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, tc.response) })
		if got := IndexTargets(t.Context(), db, names); got.Complete != tc.complete {
			t.Fatalf("catalog inferred wrong presence from %s", tc.response)
		}
	}
}

func TestKubeManifestBundleCRUD(t *testing.T) {
	const bundlePath = "/proxy/apis/" + v.Group + "/" + v.Version + "/namespaces/test/" + Bundles
	if Kinds[Bundles] != "ManifestBundle" {
		t.Fatalf("Kinds[Bundles] = %q, want ManifestBundle", Kinds[Bundles])
	}
	spec := v.ManifestBundle{
		Target:      v.Target{Namespace: "shop", App: "infra"},
		Source:      v.BundleSource{Repository: "registry.example.org/platform/shop-infra", TagPattern: "v[0-9]+"},
		Scope:       v.BundleScope{Namespaces: []string{"shop"}, AllowedGVKs: []v.GVK{{Group: "", Version: "v1", Kind: "ConfigMap"}}},
		PrunePolicy: v.PrunePolicyManual,
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 1800},
	}
	var savedSpec json.RawMessage
	db := testKube(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST " + bundlePath:
			var body struct {
				APIVersion, Kind string
				Metadata         metav1.ObjectMeta
				Spec             json.RawMessage
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body.APIVersion != v.Group+"/"+v.Version || body.Kind != "ManifestBundle" || body.Metadata.Name != "shop.infra" {
				t.Errorf("unexpected ManifestBundle create: %+v", body)
			}
			savedSpec = body.Spec
			fmt.Fprintf(w, `{"apiVersion":"agentcd.io/v1alpha1","kind":"ManifestBundle","metadata":{"name":"shop.infra","uid":"ub1","resourceVersion":"1"},"spec":%s}`, savedSpec)
		case "GET " + bundlePath + "/shop.infra":
			fmt.Fprintf(w, `{"apiVersion":"agentcd.io/v1alpha1","kind":"ManifestBundle","metadata":{"name":"shop.infra","uid":"ub1","resourceVersion":"1"},"spec":%s}`, savedSpec)
		case "GET " + bundlePath:
			fmt.Fprintf(w, `{"apiVersion":"agentcd.io/v1alpha1","kind":"ManifestBundleList","metadata":{},"items":[{"metadata":{"name":"shop.infra","uid":"ub1","resourceVersion":"1"},"spec":%s}]}`, savedSpec)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
		}
	})
	rec, err := db.Create(t.Context(), Bundles, "shop.infra", spec)
	if err != nil {
		t.Fatal(err)
	}
	got, err := db.Get(t.Context(), Bundles, "shop.infra")
	if err != nil || got.UID != rec.UID {
		t.Fatalf("Get ManifestBundle failed: %+v %v", got, err)
	}
	var decoded v.ManifestBundle
	if err := got.Decode(&decoded, nil); err != nil || decoded.Target != spec.Target || !decoded.Approval.RequireHuman || decoded.PrunePolicy != v.PrunePolicyManual {
		t.Fatalf("decoded ManifestBundle mismatch: %+v %v", decoded, err)
	}
	rows, err := db.List(t.Context(), Bundles)
	if err != nil || len(rows) != 1 || rows[0].Name != "shop.infra" {
		t.Fatalf("List ManifestBundles failed: %+v %v", rows, err)
	}
}
