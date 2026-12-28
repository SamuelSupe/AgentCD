package transport

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
	"agentcd/internal/controller"
	"agentcd/internal/notification"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type notifTestStore struct {
	mu   sync.Mutex
	seq  int
	rows map[string]map[string]store.Record
}

func newNotifTestStore() *notifTestStore {
	return &notifTestStore{rows: map[string]map[string]store.Record{}}
}
func (s *notifTestStore) Get(_ context.Context, kind, name string) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.rows[kind][name]; ok {
		return r, nil
	}
	return store.Record{}, store.NotFound
}
func (s *notifTestStore) List(_ context.Context, kind string) ([]store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.Record
	for _, r := range s.rows[kind] {
		out = append(out, r)
	}
	return out, nil
}
func (s *notifTestStore) Create(_ context.Context, kind, name string, spec any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows[kind] == nil {
		s.rows[kind] = map[string]store.Record{}
	}
	if _, ok := s.rows[kind][name]; ok {
		return store.Record{}, store.Conflict
	}
	s.seq++
	raw, err := json.Marshal(spec)
	if err != nil {
		return store.Record{}, err
	}
	r := store.Record{Name: name, UID: "u" + string(rune('a'+s.seq%26)), Version: string(rune('0' + s.seq%10)), Spec: raw}
	s.rows[kind][name] = r
	return r, nil
}
func (s *notifTestStore) Update(_ context.Context, kind string, old store.Record, status any) (store.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.rows[kind][old.Name]
	if !ok || cur.Version != old.Version {
		return store.Record{}, store.Conflict
	}
	s.seq++
	raw, err := json.Marshal(status)
	if err != nil {
		return store.Record{}, err
	}
	cur.Status = raw
	cur.Version = cur.Version + "x"
	s.rows[kind][old.Name] = cur
	return cur, nil
}
func (s *notifTestStore) Delete(_ context.Context, kind string, old store.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rows[kind], old.Name)
	return nil
}

type allowAllPolicy struct{}

func (allowAllPolicy) Check(_ context.Context, _ string, _ v.Target, _ v.Action) (policy.Grant, error) {
	return policy.Grant{Version: "v1"}, nil
}

func TestNotificationEndpointsHTTPClientAndSchemaRoundTrip(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)

	feishuSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0}`)
	}))
	defer feishuSrv.Close()
	host, _, _ := net.SplitHostPort(strings.TrimPrefix(feishuSrv.URL, "https://"))
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: feishuSrv.Certificate().Raw}))

	db := newNotifTestStore()
	if _, err := db.Create(ctx, store.NotificationPolicies, "prod", v.NotificationPolicy{
		Targets: v.NotificationTargets{Namespaces: []string{"production"}, Apps: []string{"*"}},
		Destinations: []v.NotificationDestination{
			{Name: "release-bot", Type: "feishu", SecretRef: "bot-secret"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	tgt := v.Target{Namespace: "production", App: "api"}
	creds := notification.ResolvedCreds{
		URL:           feishuSrv.URL + notification.FeishuPathPrefix + "secret-tok",
		SigningSecret: "sign-key",
		CAPEM:         ca,
	}
	routeHash := creds.RouteFor("feishu")
	ev := v.DeliveryEvent{
		ID: "1.abcdef0123456789", Sequence: 1, Type: "operation.completed", At: now,
		RunID: "run-http-1", Status: v.Completed, Routes: []string{"prod/release-bot"},
	}
	tRec, err := db.Create(ctx, store.Targets, tgt.ID(), tgt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Update(ctx, store.Targets, tRec, v.TargetState{
		Feed: v.EventLog{
			Sequence:   1,
			Tail:       []v.DeliveryEvent{ev},
			PolicyPins: []v.PolicyDeliveryPin{{Key: "prod/release-bot", Ack: 1, Pending: 0}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ndRec, err := db.Create(ctx, store.NotificationDeliveries, v.NotificationDeliveryName(tgt, "prod", "release-bot"), v.NotificationDeliverySpec{
		Target: tgt, Policy: "prod", Destination: "release-bot",
	})
	if err != nil {
		t.Fatal(err)
	}
	dlEv := ev
	dlEv.Hook, dlEv.Routes = routeHash, nil
	if _, err := db.Update(ctx, store.NotificationDeliveries, ndRec, v.NotificationDeliveryStatus{
		Route:    routeHash,
		Provider: "feishu",
		Standard: v.WebhookState{
			Delivery:  v.EventDelivery{Ack: 1},
			DeadCount: 1,
			Tail:      []v.DeadLetter{{Event: dlEv, Attempts: 2, Error: "FEISHU_CODE_19021", FailedAt: now}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	eng := controller.New(db, allowAllPolicy{}, nil)
	eng.Cluster = "test-cluster"
	eng.Clock = func() time.Time { return now }
	eng.NotificationEgress = notification.EgressPolicy{AllowLoopback: true, AllowedHosts: []string{host}}
	eng.NotificationSecrets = notification.StaticSecrets{"bot-secret": creds}
	eng.Ready.Store(true)

	srv := Server{
		Engine:  eng,
		Cluster: "test-cluster",
		Auth:    func(_ context.Context, tok string) (string, error) { return "ops-agent", nil },
	}
	httpSrv := httptest.NewServer(srv.Handler())
	defer httpSrv.Close()

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokFile, []byte("tok"), 0600); err != nil {
		t.Fatal(err)
	}
	cli, err := client.New(client.Config{Server: httpSrv.URL, TokenFile: tokFile, StateDir: filepath.Join(dir, "state")})
	if err != nil {
		t.Fatal(err)
	}

	// 1. notification_preview via HTTP + ValidateReply!
	opPrev, _ := contract.Lookup("notification_preview")
	prevRaw, err := cli.Call(ctx, opPrev, contract.Args{Namespace: "production", App: "api", EventType: "operation.completed"})
	if err != nil {
		t.Fatalf("notification_preview failed: %v", err)
	}
	if !strings.Contains(string(prevRaw), `"covered":true`) || strings.Contains(string(prevRaw), "secret-tok") || strings.Contains(string(prevRaw), "sign-key") {
		t.Fatalf("unexpected notification_preview response: %s", prevRaw)
	}

	// 2. notification_status(?runId=...) via HTTP + ValidateReply!
	opStat, _ := contract.Lookup("notification_status")
	statRaw, err := cli.Call(ctx, opStat, contract.Args{Namespace: "production", App: "api", Input: v.Input{RunID: "run-http-1", Lane: "standard"}})
	if err != nil {
		t.Fatalf("notification_status failed: %v", err)
	}
	if !strings.Contains(string(statRaw), `"state":"dead_lettered"`) || !strings.Contains(string(statRaw), `"FEISHU_CODE_19021"`) || strings.Contains(string(statRaw), "secret-tok") {
		t.Fatalf("unexpected notification_status response: %s", statRaw)
	}

	// 3. notification_control(mode=replay, eventId=...) via HTTP + ValidateReply!
	opCtrl, _ := contract.Lookup("notification_control")
	ctrlRaw, err := cli.Call(ctx, opCtrl, contract.Args{
		Input: v.Input{
			Target: &tgt, Policy: "prod", Destination: "release-bot",
			Lane: "standard", Mode: "replay", EventID: ev.ID,
			FromRoute: routeHash, ToRoute: routeHash, Reason: "replay after bot fix",
		},
	})
	if err != nil {
		t.Fatalf("notification_control failed: %v", err)
	}
	if !strings.Contains(string(ctrlRaw), `"commandState":"Applied"`) {
		t.Fatalf("unexpected notification_control response: %s", ctrlRaw)
	}
}
