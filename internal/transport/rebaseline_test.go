package transport

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/controller"
	"agentcd/internal/store"
)

func TestRebaselinePreviewAndApplyRequestBoundary(t *testing.T) {
	db := newNotifTestStore()
	app := v.Application{
		Target: v.Target{Namespace: "shop", App: "orders"}, Strategy: "blueGreen",
		Slots:     []v.Slot{{Deployment: "first", Track: "blue"}, {Deployment: "second", Track: "green"}},
		Container: "app", Port: 8080, Service: "public", PreviewService: "preview", MinReady: 1, DrainSeconds: 1,
		Approval:               v.ApprovalPolicy{Mode: "independent"},
		TemplateReconciliation: &v.TemplatePolicy{StartupProbe: &v.HTTPStartupProbe{Path: "/health", Port: 8080}},
		Versions:               []v.Artifact{{Version: "v2", Image: "shop:v2", Replicas: 1}},
		Risk:                   v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 3, MaxChangedResources: 4},
	}
	if _, err := db.Create(t.Context(), store.Applications, "shop.orders", app); err != nil {
		t.Fatal(err)
	}
	server := Server{Engine: controller.New(db, allowAllPolicy{}, nil), Auth: func(context.Context, string) (string, error) { return "agent", nil }}
	server.Engine.Ready.Store(true)
	handler := server.Handler()
	const target = `{"target":{"namespace":"shop","app":"orders"},"releaseVersion":"v2",`
	const base = target + `"evidenceRefs":["verify/42"],`
	const preview = base + `"mode":"preview"}`
	digest := strings.Repeat("a", 64)
	confirmation := `"mode":"apply","reason":"verified","previewDigest":"` + strings.Repeat("c", 64) + `"`
	apply := base + confirmation + `}`
	templateBase := target + `"evidenceRefs":["sha256:` + digest + `"],`
	templatePreview := templateBase + `"mode":"preview"}`
	unapproved := templateBase + confirmation + `}`
	templateApply := templateBase + confirmation + `,"approvalDigest":"` + digest + `"}`
	for _, tc := range []struct {
		operation, body, key, code string
		status                     int
	}{
		{"rebaseline", preview, "", "NO_STABLE_VERSION", 409},
		{"rebaseline", preview, "unexpected", "INVALID_ARGUMENT", 400},
		{"rebaseline", apply, "", "REQUEST_ID_REQUIRED", 400},
		{"reconcile-template", templatePreview, "", "NO_STABLE_VERSION", 409},
		{"reconcile-template", templatePreview, "unexpected", "INVALID_ARGUMENT", 400},
		{"reconcile-template", templateBase + `"mode":"preview","reason":""}`, "", "INVALID_ARGUMENT", 400},
		{"reconcile-template", preview, "", "INVALID_ARGUMENT", 400},
		{"reconcile-template", unapproved, "unapproved", "INVALID_ARGUMENT", 400},
		{"reconcile-template", templateApply, "", "REQUEST_ID_REQUIRED", 400},
	} {
		req := httptest.NewRequest("POST", "/v1/apps/"+tc.operation, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer agent")
		if tc.key != "" {
			req.Header.Set("Idempotency-Key", tc.key)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var reply struct{ Error v.Error }
		if rec.Code != tc.status || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.Error.Code != tc.code {
			t.Fatalf("%s expected HTTP %d %s, got %d %s", tc.operation, tc.status, tc.code, rec.Code, rec.Body)
		}
	}
	for _, kind := range []string{store.Requests, store.Targets, store.Bindings} {
		if rows, err := db.List(t.Context(), kind); err != nil || len(rows) != 0 {
			t.Fatalf("unexpected %s writes: %v %v", kind, rows, err)
		}
	}
}
