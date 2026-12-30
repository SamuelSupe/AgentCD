package recovery

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

type memRecoveryStore struct {
	rows        map[string]map[string]store.Record
	createOrder []string
}

func newMemRecoveryStore() *memRecoveryStore {
	return &memRecoveryStore{rows: map[string]map[string]store.Record{}}
}
func (m *memRecoveryStore) Get(_ context.Context, kind, name string) (store.Record, error) {
	if r, ok := m.rows[kind][name]; ok {
		return r, nil
	}
	return store.Record{}, store.NotFound
}
func (m *memRecoveryStore) List(_ context.Context, kind string) ([]store.Record, error) {
	var out []store.Record
	for _, r := range m.rows[kind] {
		out = append(out, r)
	}
	return out, nil
}
func (m *memRecoveryStore) Create(_ context.Context, kind, name string, spec any) (store.Record, error) {
	if m.rows[kind] == nil {
		m.rows[kind] = map[string]store.Record{}
	}
	if _, ok := m.rows[kind][name]; ok {
		return store.Record{}, store.Conflict
	}
	var raw json.RawMessage
	if rm, ok := spec.(json.RawMessage); ok {
		raw = rm
	} else {
		b, err := json.Marshal(spec)
		if err != nil {
			return store.Record{}, err
		}
		raw = b
	}
	r := store.Record{Name: name, UID: "u-" + kind + "-" + name, Version: "1", Spec: raw}
	m.rows[kind][name] = r
	m.createOrder = append(m.createOrder, kind)
	return r, nil
}
func (m *memRecoveryStore) Update(_ context.Context, kind string, old store.Record, status any) (store.Record, error) {
	cur, ok := m.rows[kind][old.Name]
	if !ok || cur.Version != old.Version || cur.UID != old.UID {
		return store.Record{}, store.Conflict
	}
	var raw json.RawMessage
	if rm, ok := status.(json.RawMessage); ok {
		raw = rm
	} else {
		b, err := json.Marshal(status)
		if err != nil {
			return store.Record{}, err
		}
		raw = b
	}
	cur.Status = raw
	cur.Version = "2"
	m.rows[kind][old.Name] = cur
	return cur, nil
}
func (m *memRecoveryStore) Delete(_ context.Context, kind string, old store.Record) error {
	delete(m.rows[kind], old.Name)
	return nil
}

func TestManagementV3BackupRestoreIncludesNotificationResourcesAndAppLabels(t *testing.T) {
	ctx := t.Context()
	src := newMemRecoveryStore()
	tgt := v.Target{Namespace: "production", App: "checkout"}
	cutoff := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)

	// Seed NotificationPolicy, DeliveryApplication (with spec.labels), ManifestBundle, NotificationDelivery, and Targets (including retention-cutoff).
	if _, err := src.Create(ctx, store.NotificationPolicies, "prod-alerts", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"production"}, MatchLabels: map[string]string{"tier": "critical"}},
		Destinations: []v.NotificationDestination{
			{Name: "release-bot", Type: "feishu", SecretRef: "feishu-prod"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Create(ctx, store.Applications, "production.checkout", v.Application{
		Target: tgt, Strategy: "blueGreen", Service: "checkout", PreviewService: "checkout-preview",
		Container: "app", Port: 8080, MinReady: 1, DrainSeconds: 5,
		Labels:   map[string]string{"tier": "critical", "team": "payments"},
		Slots:    []v.Slot{{Deployment: "checkout-blue", Track: "blue"}, {Deployment: "checkout-green", Track: "green"}},
		Versions: []v.Artifact{{Version: "v1", Image: "ghcr.io/acme/checkout:v1", Replicas: 2}},
		Risk:     v.RiskPolicy{OnBreach: "rollback", MaxStepPercent: 100, MaxReplicas: 10, MaxScaleDelta: 5, MaxChangedResources: 5},
	}); err != nil {
		t.Fatal(err)
	}
	bundleTarget := v.Target{Namespace: "production", App: "infra"}
	if _, err := src.Create(ctx, store.Bundles, "production.infra", v.ManifestBundle{
		Target: bundleTarget,
		Labels: map[string]string{"tier": "platform"},
		Source: v.BundleSource{Repository: "registry.example.org/platform/prod-infra", TagPattern: "v[0-9]+\\.[0-9]+\\.[0-9]+"},
		Scope: v.BundleScope{
			Namespaces:  []string{"production"},
			AllowedGVKs: []v.GVK{{Group: "", Version: "v1", Kind: "ConfigMap"}, {Group: "policy", Version: "v1", Kind: "PodDisruptionBudget"}},
		},
		PrunePolicy: v.PrunePolicyManual,
		Approval:    v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 1800},
	}); err != nil {
		t.Fatal(err)
	}
	ndName := v.NotificationDeliveryName(tgt, "prod-alerts", "release-bot")
	ndRow, err := src.Create(ctx, store.NotificationDeliveries, ndName, v.NotificationDeliverySpec{
		Target: tgt, Policy: "prod-alerts", Destination: "release-bot",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Update(ctx, store.NotificationDeliveries, ndRow, v.NotificationDeliveryStatus{
		Route:    v.Hash("feishu\x00https://open.feishu.cn/open-apis/bot/v2/hook/tok"),
		Provider: "feishu",
		Standard: v.WebhookState{Delivery: v.EventDelivery{Ack: 5}, DeadCount: 1},
	}); err != nil {
		t.Fatal(err)
	}
	cutRow, err := src.Create(ctx, store.Targets, "retention-cutoff", v.Target{Namespace: "agentcd", App: "retention"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Update(ctx, store.Targets, cutRow, v.TargetState{Cutoff: &cutoff}); err != nil {
		t.Fatal(err)
	}
	tRow, err := src.Create(ctx, store.Targets, tgt.ID(), tgt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Update(ctx, store.Targets, tRow, v.TargetState{
		Feed: v.EventLog{Sequence: 5, PolicyPins: []v.PolicyDeliveryPin{{Key: "prod-alerts/release-bot", Ack: 5, Pending: 0}}},
	}); err != nil {
		t.Fatal(err)
	}

	// Capture -> Save -> Load -> Verify management-v3 format & all 12 collections (including ManifestBundle).
	snap, err := capture(ctx, src, "prod-cluster", "uid-1", "agentcd")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Format != "agentcd.io/management-v3" || len(snap.Records) != len(store.Kinds) {
		t.Fatalf("unexpected snapshot format=%q len=%d want=%d", snap.Format, len(snap.Records), len(store.Kinds))
	}
	path := filepath.Join(t.TempDir(), "snap-v3.json")
	if err := snap.save(path); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}

	// Restore onto a brand-new empty cluster and verify ordering + lossless labels & notification state!
	dst := newMemRecoveryStore()
	plan, err := loaded.compare(ctx, dst, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := loaded.restore(ctx, dst, plan); err != nil {
		t.Fatal(err)
	}
	polIdx := slices.Index(dst.createOrder, store.NotificationPolicies)
	ndIdx := slices.Index(dst.createOrder, store.NotificationDeliveries)
	tgtIdx := slices.Index(dst.createOrder, store.Targets)
	if polIdx < 0 || ndIdx < 0 || tgtIdx < 0 || !(polIdx < ndIdx && ndIdx < tgtIdx) {
		t.Fatalf("restore ordering violated: NotificationPolicies=%d NotificationDeliveries=%d Targets=%d (order=%v)", polIdx, ndIdx, tgtIdx, dst.createOrder)
	}
	restoredAppRow, err := dst.Get(ctx, store.Applications, "production.checkout")
	if err != nil {
		t.Fatal(err)
	}
	var restoredApp v.Application
	if err := restoredAppRow.Decode(&restoredApp, nil); err != nil {
		t.Fatal(err)
	}
	if restoredApp.Labels["tier"] != "critical" || restoredApp.Labels["team"] != "payments" {
		t.Fatalf("cold backup/restore lost DeliveryApplication.spec.labels: %+v", restoredApp.Labels)
	}
	restoredBundleRow, err := dst.Get(ctx, store.Bundles, "production.infra")
	if err != nil {
		t.Fatal(err)
	}
	var restoredBundle v.ManifestBundle
	if err := restoredBundleRow.Decode(&restoredBundle, nil); err != nil {
		t.Fatal(err)
	}
	if restoredBundle.Target != bundleTarget || restoredBundle.PrunePolicy != v.PrunePolicyManual || !restoredBundle.Approval.RequireHuman || len(restoredBundle.Scope.AllowedGVKs) != 2 {
		t.Fatalf("cold backup/restore lost ManifestBundle fields: %+v", restoredBundle)
	}
	bundleIdx := slices.Index(dst.createOrder, store.Bundles)
	if bundleIdx < 0 || bundleIdx >= tgtIdx {
		t.Fatalf("ManifestBundle restore ordering violated: Bundles=%d Targets=%d (order=%v)", bundleIdx, tgtIdx, dst.createOrder)
	}
	restoredND, err := dst.Get(ctx, store.NotificationDeliveries, ndName)
	if err != nil {
		t.Fatal(err)
	}
	var ndStat v.NotificationDeliveryStatus
	if err := restoredND.Decode(nil, &ndStat); err != nil || ndStat.Provider != "feishu" || ndStat.Standard.Delivery.Ack != 5 {
		t.Fatalf("restored NotificationDelivery mismatch: %+v err=%v", ndStat, err)
	}
}

func TestManagementV2BackwardCompatibleLoadAndRestore(t *testing.T) {
	ctx := t.Context()
	cutoff := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	v2Snap := Snapshot{
		Format:     formatV2,
		Cluster:    "legacy-cluster",
		ClusterUID: "uid-legacy",
		Namespace:  "agentcd",
		At:         cutoff,
		Records: map[string][]record{
			store.Policies:     {},
			store.Applications: {},
			store.Archives:     {},
			store.Revisions:    {},
			store.Bindings:     {},
			store.Requests:     {},
			store.Runs:         {},
			store.Notices:      {},
			store.Targets: {{
				Name:   "retention-cutoff",
				Spec:   json.RawMessage(`{"app":"retention","namespace":"agentcd"}`),
				Status: json.RawMessage(`{"cutoff":"2026-12-25T00:00:00Z"}`),
			}},
		},
	}
	dig, err := v2Snap.digest()
	if err != nil {
		t.Fatal(err)
	}
	v2Snap.SHA256 = dig

	path := filepath.Join(t.TempDir(), "legacy-v2.json")
	raw, err := json.Marshal(v2Snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}

	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("failed to load valid management-v2 snapshot: %v", err)
	}
	if loaded.SHA256 != dig || loaded.Format != formatV2 {
		t.Fatalf("v2 metadata altered on load: %+v", loaded)
	}

	// Restore v2 snapshot onto clean cluster succeeds.
	dst := newMemRecoveryStore()
	plan, err := loaded.compare(ctx, dst, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := loaded.restore(ctx, dst, plan); err != nil {
		t.Fatalf("v2 snapshot restore failed: %v", err)
	}
	if _, err := dst.Get(ctx, store.Targets, "retention-cutoff"); err != nil {
		t.Fatalf("v2 restore missed cutoff target: %v", err)
	}

	// Restoring a v2 snapshot onto a cluster with a pre-existing NotificationPolicy refuses conflict cleanly!
	if _, err := dst.Create(ctx, store.NotificationPolicies, "unexpected", v.NotificationPolicy{
		Targets:      v.NotificationTargets{Namespaces: []string{"prod"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{{Name: "d", Type: "webhook", SecretRef: "s"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := loaded.compare(ctx, dst, false); err == nil {
		t.Fatal("v2 compare silently ignored conflicting live NotificationPolicy")
	}

	// Tampered v2 checksum is rejected.
	loaded.Records[store.Targets][0].Status = json.RawMessage(`{"cutoff":"2026-12-26T00:00:00Z"}`)
	if err := loaded.verify(); err == nil {
		t.Fatal("tampered v2 snapshot passed verify")
	}
}

func TestManagementV3Legacy11KindsBackwardCompatibleAndManifestBundleConflict(t *testing.T) {
	ctx := t.Context()
	cutoff := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	legacyV3 := Snapshot{
		Format:     format,
		Cluster:    "legacy-v3-cluster",
		ClusterUID: "uid-v3",
		Namespace:  "agentcd",
		At:         cutoff,
		Records: map[string][]record{
			store.Policies:               {},
			store.NotificationPolicies:   {},
			store.Applications:           {},
			store.Archives:               {},
			store.Revisions:              {},
			store.Bindings:               {},
			store.Requests:               {},
			store.Runs:                   {},
			store.Notices:                {},
			store.NotificationDeliveries: {},
			store.Targets: {{
				Name:   "retention-cutoff",
				Spec:   json.RawMessage(`{"app":"retention","namespace":"agentcd"}`),
				Status: json.RawMessage(`{"cutoff":"2026-12-28T00:00:00Z"}`),
			}},
		},
	}
	dig, err := legacyV3.digest()
	if err != nil {
		t.Fatal(err)
	}
	legacyV3.SHA256 = dig

	path := filepath.Join(t.TempDir(), "legacy-v3.json")
	if err := legacyV3.save(path); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path)
	if err != nil {
		t.Fatalf("failed to load legacy 11-kind management-v3 snapshot: %v", err)
	}

	dst := newMemRecoveryStore()
	plan, err := loaded.compare(ctx, dst, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := loaded.restore(ctx, dst, plan); err != nil {
		t.Fatalf("legacy 11-kind v3 restore failed: %v", err)
	}

	// Restoring a legacy 11-kind v3 snapshot onto a cluster with a pre-existing ManifestBundle refuses conflict!
	if _, err := dst.Create(ctx, store.Bundles, "shop.infra", v.ManifestBundle{
		Target: v.Target{Namespace: "shop", App: "infra"},
		Source: v.BundleSource{Repository: "registry.example.org/shop/infra", TagPattern: "v.*"},
		Scope:  v.BundleScope{Namespaces: []string{"shop"}, AllowedGVKs: []v.GVK{{Group: "", Version: "v1", Kind: "ConfigMap"}}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := loaded.compare(ctx, dst, false); err == nil {
		t.Fatal("legacy v3 compare silently ignored conflicting live ManifestBundle")
	}
}
