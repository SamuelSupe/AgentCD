package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/controller"
)

var _ BundleEngine = (*controller.Engine)(nil)

type stubBundleEngine struct {
	lastPrincipal v.Principal
	hasPrincipal  bool
	lastAction    string
}

func (b *stubBundleEngine) capture(ctx context.Context, act string) {
	b.lastPrincipal, b.hasPrincipal = v.PrincipalFromContext(ctx)
	b.lastAction = act
}

func (b *stubBundleEngine) Bundles(ctx context.Context, _ string, _ string, _ int) (map[string]any, error) {
	b.capture(ctx, "list")
	return map[string]any{"items": []any{}}, nil
}

func (b *stubBundleEngine) BundleInspect(ctx context.Context, _ string, target v.Target, _ string) (map[string]any, error) {
	b.capture(ctx, "inspect")
	return map[string]any{"target": target, "specDigest": strings.Repeat("a", 64)}, nil
}

func (b *stubBundleEngine) BundlePlan(ctx context.Context, _ string, target v.Target, version string) (v.BundlePreview, error) {
	b.capture(ctx, "plan")
	return v.BundlePreview{
		Target: target, Mode: "apply", BundleVersion: version,
		BundleDigest: "sha256:" + strings.Repeat("a", 64), Allowed: true,
		PreviewDigest: strings.Repeat("b", 64), Diffs: []v.BundleResourceDiff{}, Findings: []v.Finding{},
	}, nil
}

func (b *stubBundleEngine) BundleRollbackPlan(ctx context.Context, actor string, target v.Target, version string) (v.BundlePreview, error) {
	preview, err := b.BundlePlan(ctx, actor, target, version)
	preview.Mode = "rollback"
	b.capture(ctx, "rollback")
	return preview, err
}

func (b *stubBundleEngine) BundleAdoptPlan(ctx context.Context, _ string, target v.Target, version string) (v.BundlePreview, error) {
	b.capture(ctx, "adopt")
	return v.BundlePreview{
		Target: target, Mode: "adopt", BundleVersion: version,
		Allowed: true, PreviewDigest: strings.Repeat("c", 64),
		Diffs: []v.BundleResourceDiff{}, Findings: []v.Finding{},
	}, nil
}

func (b *stubBundleEngine) BundleRepairPlan(ctx context.Context, _ string, target v.Target) (v.BundlePreview, error) {
	b.capture(ctx, "repair")
	return v.BundlePreview{
		Target: target, Mode: "repair",
		Allowed: true, PreviewDigest: strings.Repeat("d", 64),
		Diffs: []v.BundleResourceDiff{}, Findings: []v.Finding{},
	}, nil
}

func TestIdentityGetHumanClassificationAndSAHardInvariant(t *testing.T) {
	db := newNotifTestStore()
	eng := controller.New(db, allowAllPolicy{}, nil)
	eng.Ready.Store(true)

	humanPol := v.HumanPolicy{
		Prefixes: []string{"oidc:", "system:"}, // adversarial prefix "system:" must still exclude SA!
		Groups:   []string{"dba-team", "system:authenticated"},
	}

	cases := []struct {
		name      string
		principal v.Principal
		wantHuman bool
		wantClass string
	}{
		{
			name:      "oidc-human",
			principal: humanPol.Classify("oidc:alice@example.com", nil),
			wantHuman: true,
			wantClass: v.PrincipalClassHuman,
		},
		{
			name:      "group-human",
			principal: humanPol.Classify("bob@example.com", []string{"dba-team"}),
			wantHuman: true,
			wantClass: v.PrincipalClassHuman,
		},
		{
			name:      "serviceaccount-never-human-even-with-matching-prefix-and-group",
			principal: humanPol.Classify("system:serviceaccount:ops:ai-bot", []string{"dba-team", "system:authenticated"}),
			wantHuman: false,
			wantClass: v.PrincipalClassServiceAccount,
		},
		{
			name: "forged-auth-principal-serviceaccount-neutralized",
			principal: v.Principal{
				Subject:        "system:serviceaccount:prod:agent",
				Groups:         []string{"dba-team"},
				IsHuman:        true,
				PrincipalClass: v.PrincipalClassHuman,
			},
			wantHuman: false,
			wantClass: v.PrincipalClassServiceAccount,
		},
		{
			name: "forged-auth-principal-empty-neutralized",
			principal: v.Principal{
				Subject:        "",
				IsHuman:        true,
				PrincipalClass: v.PrincipalClassHuman,
			},
			wantHuman: false,
			wantClass: v.PrincipalClassAgent,
		},
		{
			name: "forged-auth-principal-anonymous-neutralized",
			principal: v.Principal{
				Subject:        "System:Anonymous",
				IsHuman:        true,
				PrincipalClass: v.PrincipalClassHuman,
			},
			wantHuman: false,
			wantClass: v.PrincipalClassAgent,
		},
		{
			name: "forged-auth-principal-sa-group-neutralized",
			principal: v.Principal{
				Subject:        "oidc:spoof",
				Groups:         []string{"system:serviceaccounts:ops"},
				IsHuman:        true,
				PrincipalClass: v.PrincipalClassHuman,
			},
			wantHuman: false,
			wantClass: v.PrincipalClassServiceAccount,
		},
		{
			name:      "unmatched-non-sa-agent",
			principal: humanPol.Classify("ci-bot", []string{"builders"}),
			wantHuman: false,
			wantClass: v.PrincipalClassAgent,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := Server{
				Engine:  eng,
				Cluster: "prod",
				Human:   humanPol,
				AuthPrincipal: func(context.Context, string) (v.Principal, error) {
					return tc.principal, nil
				},
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/v1/whoami", nil)
			req.Header.Set("Authorization", "Bearer tok")
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			var got contract.Identity
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.IsHuman != tc.wantHuman || got.PrincipalClass != tc.wantClass || got.Subject != tc.principal.Subject {
				t.Fatalf("identity_get = %+v, want isHuman=%v class=%q subject=%q", got, tc.wantHuman, tc.wantClass, tc.principal.Subject)
			}
		})
	}
}

func TestBundleHTTPRoutesAndContextPropagation(t *testing.T) {
	db := newNotifTestStore()
	eng := controller.New(db, allowAllPolicy{}, nil)
	eng.Ready.Store(true)
	bundleStub := &stubBundleEngine{}
	humanPol := v.HumanPolicy{Prefixes: []string{"oidc:"}}

	srv := Server{
		Engine:  eng,
		Bundle:  bundleStub,
		Cluster: "prod",
		Human:   humanPol,
		AuthPrincipal: func(context.Context, string) (v.Principal, error) {
			return humanPol.Classify("oidc:dba@example.com", []string{"dba"}), nil
		},
	}
	h := srv.Handler()

	// 1. GET /v1/bundles
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/bundles", nil)
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "list" || !bundleStub.hasPrincipal || !bundleStub.lastPrincipal.IsHuman {
		t.Fatalf("bundle_list failed: code=%d body=%s principal=%+v", rec.Code, rec.Body.String(), bundleStub.lastPrincipal)
	}

	// 2. GET /v1/bundles/{namespace}/{app}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/bundles/shop/infra?view=summary", nil)
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "inspect" {
		t.Fatalf("bundle_inspect failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. GET /v1/bundles/{namespace}/{app}/plan (requires bundleVersion)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/bundles/shop/infra/plan", nil)
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bundle_plan without bundleVersion: got %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/bundles/shop/infra/plan?bundleVersion=v1.0.0", nil)
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "plan" || !strings.Contains(rec.Body.String(), `"previewDigest"`) {
		t.Fatalf("bundle_plan failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/bundles/shop/infra/plan?bundleVersion=v1.0.0&mode=rollback", nil)
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "rollback" {
		t.Fatalf("rollback preview failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. POST /v1/bundles/adopt (preview requires NO Idempotency-Key; apply requires Idempotency-Key)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/bundles/adopt", strings.NewReader(`{"target":{"namespace":"shop","app":"infra"},"mode":"preview","bundleVersion":"v1.0.0"}`))
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "adopt" {
		t.Fatalf("bundle_adopt preview failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/bundles/adopt", strings.NewReader(`{"target":{"namespace":"shop","app":"infra"},"mode":"preview","bundleVersion":"v1.0.0"}`))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Idempotency-Key", "20261230T000000Z-bad")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bundle_adopt preview with Idempotency-Key: got %d, want 400", rec.Code)
	}

	// 5. POST /v1/bundles/repair (preview)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/bundles/repair", strings.NewReader(`{"target":{"namespace":"shop","app":"infra"},"mode":"preview"}`))
	req.Header.Set("Authorization", "Bearer tok")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || bundleStub.lastAction != "repair" {
		t.Fatalf("bundle_repair preview failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 6. When Server.Bundle is nil, transport auto-binds directly to *controller.Engine's BundleEngine methods.
	srvAutoBind := Server{
		Engine: eng,
		Auth:   func(context.Context, string) (string, error) { return "oidc:alice", nil },
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/v1/bundles", nil)
	req.Header.Set("Authorization", "Bearer tok")
	srvAutoBind.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Fatalf("expected 200 with empty bundle list via Engine auto-bind, got %d %s", rec.Code, rec.Body.String())
	}
}
