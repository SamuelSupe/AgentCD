// Package notification records Kubernetes Warnings for committed incidents
// and implements declarative NotificationPolicy routing, credential resolution,
// SSRF-safe egress, and multi-destination delivery providers.
package notification

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/egress"
	"agentcd/internal/store"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/util/workqueue"
)

const (
	SecretType               = "agentcd.io/notification-destination"
	SecretRoleLabel          = "agentcd.io/secret-role"
	SecretRoleValue          = "notification-destination"
	FeishuPathPrefix         = "/open-apis/bot/v2/hook/"
	MaxDestinationsPerTarget = 8
	MaxResponseBody          = 8192
	secretCacheTTL           = 30 * time.Second
	maxSecretCacheEntries    = 256
)

var (
	ErrSecretUnavailable = errors.New("secret_unavailable")
	DefaultFeishuHosts   = []string{"open.feishu.cn", "open.larksuite.com"}
	policyDocCache       sync.Map
	policyDocLast        atomic.Pointer[compiledPolicyDoc]
	policyDocCount       atomic.Int32
	larkMDEscaper        = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `_`, `\_`, `~`, `\~`, "`", "\\`", `[`, `\[`, `]`, `\]`, `<`, `\<`, `>`, `\>`)
)

type (
	Notice struct {
		ID      string    `json:"id"`
		Cluster string    `json:"cluster"`
		RunID   string    `json:"runId"`
		Target  v.Target  `json:"target"`
		StepID  string    `json:"stepId"`
		Code    string    `json:"code"`
		Action  string    `json:"action"`
		At      time.Time `json:"at"`
	}
	Receipt struct {
		Attempts  int        `json:"attempts"`
		Delivered *time.Time `json:"deliveredAt,omitempty"`
		Next      *time.Time `json:"nextAttemptAt,omitempty"`
		Error     string     `json:"lastError,omitempty"`
	}
	Status struct {
		Phase string  `json:"phase"`
		Event Receipt `json:"event"`
	}
	Dispatcher struct {
		Telemetry *telemetry.Signals
		pendingMu sync.Mutex
		pending   map[string]bool
		db        store.Store
		cluster   string
		queue     workqueue.TypedRateLimitingInterface[string]
		now       func() time.Time
		event     func(context.Context, Notice, string) string
		check     func(context.Context) error
	}
	Webhook struct {
		attempts, maxPending int
		targets              []v.Target
		types                []string
		url, token, route    string
		client               *http.Client
	}
)

func New(db store.Store, cluster, namespace string, events coretyped.EventInterface, check func(context.Context) error) *Dispatcher {
	return &Dispatcher{pending: map[string]bool{}, db: db, cluster: cluster, now: time.Now, check: check, event: warningEvents(events, namespace), queue: workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](time.Second, time.Minute))}
}
func (d *Dispatcher) track(id string, active bool) {
	contract.DoIf(d.Telemetry.HasMetrics(), func() {
		d.pendingMu.Lock()
		contract.PutIf(d.pending, active, id, true)
		contract.DoIf(!active, func() { delete(d.pending, id) })
		d.Telemetry.PendingNotices(context.Background(), len(d.pending))
		d.pendingMu.Unlock()
	})
}
func (d *Dispatcher) Enqueue(id string) {
	d.track(id, true)
	d.queue.Add(id)
}
func (d *Dispatcher) backfill(ctx context.Context) error {
	return store.Walk(ctx, d.db, store.Runs, func(row store.Record) error {
		var r v.Run
		if row.Decode(nil, &r) != nil {
			slog.Warn("invalid notification source", "run", row.Name)
		} else if r.Release != nil && r.Release.Incident != nil && r.Release.Candidate.RunID == row.Name {
			d.Enqueue(row.Name)
		}
		return nil
	})
}
func (d *Dispatcher) Run(ctx context.Context) {
	d.track("", false)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for id, stop := d.queue.Get(); !stop; id, stop = d.queue.Get() {
				if ctx.Err() == nil {
					if after, err := d.sync(ctx, id); err != nil && ctx.Err() == nil {
						slog.Warn("notification state unavailable, retrying", "run", id, "error", fmt.Sprintf("%T", err))
						d.queue.AddRateLimited(id)
					} else if d.queue.Forget(id); after > 0 {
						d.queue.AddAfter(id, after)
					} else if err == nil {
						d.track(id, false)
					}
				}
				d.queue.Done(id)
			}
		})
	}
	for ctx.Err() == nil && d.backfill(ctx) != nil {
		slog.Warn("notification journal scan failed, retrying")
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	<-ctx.Done()
	d.queue.ShutDown()
	wg.Wait()
}
func (d *Dispatcher) sync(ctx context.Context, id string) (delay time.Duration, err error) {
	defer contract.Catch(&err)
	source, rerr := d.db.Get(ctx, store.Runs, id)
	contract.Ensure(!errors.Is(rerr, store.NotFound), nil)
	run := v.Run{}
	contract.Check(rerr)
	contract.Check(source.Decode(nil, &run))
	contract.Ensuref(run.ID == id && run.Release != nil && run.Release.Candidate.RunID == id && run.Release.Incident != nil, "missing committed incident")
	i := run.Release.Incident
	want := Notice{v.Hash(d.cluster + "/" + id + "/circuit"), d.cluster, id, run.Target, i.StepID, i.Code, i.Action, i.At}
	row, rerr := d.db.Get(ctx, store.Notices, id)
	if errors.Is(rerr, store.NotFound) {
		cur, gerr := d.db.Get(ctx, store.Runs, id)
		contract.Ensure(!errors.Is(gerr, store.NotFound), nil)
		contract.Ensuref(contract.Must(cur, gerr).UID == source.UID, "notification source changed")
		row = contract.Must(store.Ensure(ctx, d.db, store.Notices, id, want))
	} else {
		contract.Check(rerr)
	}
	n, s := Notice{}, Status{}
	contract.Check(row.Decode(&n, &s))
	contract.Ensuref(n == want && s.Event.Attempts >= 0, "invalid Warning receipt")
	if r := &s.Event; r.Delivered != nil {
		return 0, nil
	} else if now := d.now(); r.Next != nil && now.Before(*r.Next) {
		return max(time.Nanosecond, r.Next.Sub(now)), nil
	} else {
		send, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		contract.Check(d.check(send))
		send, end := d.Telemetry.Delivery(send, "event", n.RunID)
		r.Error = d.event(send, n, source.UID)
		end(r.Error == "")
		contract.Check(ctx.Err())
		r.Attempts++
		at := d.now().UTC()
		if r.Error == "" {
			r.Delivered, r.Next, s.Phase = &at, nil, "Delivered"
		} else {
			delay = min(time.Second<<min(r.Attempts, 9), 5*time.Minute)
			r.Next, s.Phase = new(at.Add(delay)), "Pending"
			slog.Warn("Kubernetes Warning pending", "run", id, "reason", r.Error, "retryIn", delay)
		}
	}
	contract.Must(d.db.Update(ctx, store.Notices, row, s))
	return delay, nil
}
func warningEvents(events coretyped.EventInterface, namespace string) func(context.Context, Notice, string) string {
	return func(ctx context.Context, n Notice, uid string) string {
		at := metav1.NewTime(n.At)
		ev := &core.Event{ObjectMeta: metav1.ObjectMeta{Name: n.RunID + ".circuit", Namespace: namespace}, Source: core.EventSource{Component: "agentcd"}, InvolvedObject: core.ObjectReference{APIVersion: v.Group + "/" + v.Version, Kind: "WorkflowRun", Namespace: namespace, Name: n.RunID, UID: types.UID(uid)}, Type: core.EventTypeWarning, Reason: "ReleaseCircuitOpened", FirstTimestamp: at, LastTimestamp: at, Count: 1, Message: fmt.Sprintf("%s %s at %s. Policy action %s. Inspect run %s.", n.Target.String(), n.Code, n.StepID, n.Action, n.RunID)}
		if _, err := events.Create(ctx, ev, metav1.CreateOptions{}); apierrors.IsAlreadyExists(err) {
			if cur, gerr := events.Get(ctx, ev.Name, metav1.GetOptions{}); gerr != nil {
				return eventErrorReason(gerr)
			} else if cur.InvolvedObject != ev.InvolvedObject || cur.Reason != ev.Reason || cur.Message != ev.Message || cur.Type != ev.Type {
				return "EventConflict"
			}
		} else if err != nil {
			return eventErrorReason(err)
		}
		return ""
	}
}
func eventErrorReason(err error) string {
	if r := string(apierrors.ReasonForError(err)); r != "" {
		return r
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "Timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "Canceled"
	}
	return "TransportError"
}
func LoadEventWebhook(path string) (w *Webhook, err error) {
	if path == "" {
		return nil, nil
	}
	defer contract.Catch(&err)
	var c struct {
		Attempts   *int       `json:"maxAttempts"`
		MaxPending *int       `json:"maxPendingSeconds"`
		Targets    []v.Target `json:"targets"`
		Types      []string   `json:"eventTypes"`
		URL        string     `json:"url"`
		Token      string     `json:"token"`
		CA         string     `json:"caPEM"`
	}
	contract.Ensuref(contract.Strict(contract.Must(os.ReadFile(path)), &c) == nil, "invalid webhook JSON")
	u, uerr := url.Parse(c.URL)
	roots, attempts, maxPending := x509.NewCertPool(), contract.Deref(c.Attempts), contract.Deref(c.MaxPending)
	contract.Ensuref((c.Attempts == nil || attempts >= 1 && attempts <= 32) && (c.MaxPending == nil || maxPending >= 5 && maxPending <= 86400) && len(c.Targets) > 0 && len(c.Targets) <= 1024 && !slices.ContainsFunc(c.Targets, func(t v.Target) bool { return workflow.Target(t) != nil }) && !slices.ContainsFunc(c.Types, func(k string) bool { return !slices.Contains(v.EventTypes, k) }) && uerr == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Fragment == "" && !strings.ContainsAny(c.Token, "\r\n") && roots.AppendCertsFromPEM([]byte(c.CA)), "invalid HTTPS webhook configuration")
	return &Webhook{attempts, maxPending, c.Targets, c.Types, c.URL, c.Token, v.Hash(c.URL), &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, IdleConnTimeout: time.Minute}}}, nil
}
func (w *Webhook) Route() string          { return contract.Deref(w).route }
func (w *Webhook) MaxAttempts() int       { return contract.Deref(w).attempts }
func (w *Webhook) MaxPendingSeconds() int { return contract.Deref(w).maxPending }
func (w *Webhook) Matches(t v.Target, kind string) bool {
	return w != nil && slices.Contains(w.targets, t) && (len(w.types) == 0 || slices.Contains(w.types, kind))
}
func (w *Webhook) DeliverEvent(ctx context.Context, cluster string, t v.Target, event v.DeliveryEvent) (reason string) {
	if !w.Matches(t, event.Type) || w.route != event.Hook {
		return "RouteUnavailable"
	}
	event.Hook, event.Routes = "", nil
	if data, err := json.Marshal(map[string]any{"cluster": cluster, "target": t, "event": event}); err != nil {
		return "EncodeFailed"
	} else if req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(data)); err != nil {
		return "RequestFailed"
	} else {
		req.Header, req.GetBody = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {event.ID}}, nil
		contract.PutIf(req.Header, w.token != "", "Authorization", []string{"Bearer " + w.token})
		resp, err := w.client.Do(req)
		if err != nil {
			return "TransportError"
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return contract.Pick(resp.StatusCode/100 != 2, fmt.Sprintf("HTTP_%d", resp.StatusCode), "")
	}
}

// ---------- Declarative NotificationPolicy Router ----------

type (
	compiledPolicyDoc struct {
		key  [3]string
		name string
		raw  []byte
		spec v.NotificationPolicy
		err  error
	}
	Router struct {
		docs []*compiledPolicyDoc
	}
	ResolvedDestination struct {
		Policy            string
		Destination       string
		Key               string
		Tier              int
		MatchTier         string
		Spec              v.NotificationDestination
		EventTypes        []string
		Template          string
		MaxAttempts       int
		MaxPendingSeconds int
		TimeoutSeconds    int
	}
	ExcludedPolicy struct {
		Policy      string `json:"policy"`
		Destination string `json:"destination,omitempty"`
		Status      string `json:"status"`
		Reason      string `json:"reason"`
	}
	PolicyWarning struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	Resolution struct {
		Matches  []ResolvedDestination
		Excluded []ExcludedPolicy
		Warnings []PolicyWarning
	}
)

func (d ResolvedDestination) MatchesEvent(eventType string) bool {
	return len(d.EventTypes) == 0 || slices.Contains(d.EventTypes, eventType)
}
func isIMProvider(providerType string) bool {
	return contract.OneOf(providerType, "feishu", "slack", "dingtalk", "wecom")
}
func effectiveTemplate(dest v.NotificationDestination) string {
	if dest.Template != "" {
		return dest.Template
	}
	return contract.Pick(isIMProvider(dest.Type), "release-card", "envelope")
}
func effectiveMaxAttempts(dest v.NotificationDestination) int {
	return cmp.Or(dest.MaxAttempts, 6)
}
func effectiveMaxPending(dest v.NotificationDestination) int {
	return cmp.Or(dest.MaxPendingSeconds, 600)
}
func effectiveTimeout(dest v.NotificationDestination) int {
	return cmp.Or(dest.TimeoutSeconds, 5)
}
func ValidatePolicy(p v.NotificationPolicy) error {
	if len(p.Targets.Namespaces) == 0 || len(p.Targets.Namespaces) > 64 {
		return errors.New("targets.namespaces must contain 1..64 explicit namespaces")
	}
	for _, ns := range p.Targets.Namespaces {
		if ns == "*" || !workflow.Name(ns) {
			return fmt.Errorf("invalid namespace %q in notification policy", ns)
		}
	}
	if len(p.Targets.Apps) == 0 && len(p.Targets.MatchLabels) == 0 {
		return errors.New("targets must specify apps or matchLabels")
	}
	if len(p.Targets.Apps) > 256 || len(p.Targets.ExcludeApps) > 256 {
		return errors.New("too many app selectors")
	}
	if slices.Contains(p.Targets.Apps, "*") {
		if len(p.Targets.Apps) != 1 {
			return errors.New("wildcard '*' in targets.apps must be standalone")
		}
	} else {
		for _, a := range p.Targets.Apps {
			if !workflow.Name(a) {
				return fmt.Errorf("invalid app selector %q", a)
			}
		}
	}
	for _, a := range p.Targets.ExcludeApps {
		if !workflow.Name(a) {
			return fmt.Errorf("invalid excludeApps entry %q", a)
		}
	}
	if err := workflow.Labels(p.Targets.MatchLabels, 16); err != nil {
		return err
	}
	for _, k := range p.Targets.Kinds {
		if !contract.OneOf(k, "managed", "standalone") {
			return fmt.Errorf("invalid target kind %q", k)
		}
	}
	for i, et := range p.EventTypes {
		if !slices.Contains(v.EventTypes, et) || slices.Contains(p.EventTypes[:i], et) {
			return fmt.Errorf("invalid or duplicate policy eventType %q", et)
		}
	}
	if len(p.Destinations) == 0 || len(p.Destinations) > MaxDestinationsPerTarget {
		return errors.New("destinations must contain 1..8 entries")
	}
	seenDest := make(map[string]bool, len(p.Destinations))
	for _, d := range p.Destinations {
		if !workflow.Name(d.Name) || seenDest[d.Name] {
			return fmt.Errorf("invalid or duplicate destination name %q", d.Name)
		}
		seenDest[d.Name] = true
		if !contract.OneOf(d.Type, "feishu", "slack", "dingtalk", "wecom", "webhook") {
			return fmt.Errorf("unsupported destination provider %q", d.Type)
		}
		if !workflow.Subdomain(d.SecretRef) {
			return fmt.Errorf("invalid secretRef %q", d.SecretRef)
		}
		tmpl := effectiveTemplate(d)
		if isIMProvider(d.Type) && !contract.OneOf(tmpl, "release-card", "summary") || d.Type == "webhook" && !contract.OneOf(tmpl, "envelope", "summary") {
			return fmt.Errorf("template %q is incompatible with provider %q", tmpl, d.Type)
		}
		if len(d.TitlePrefix) > 48 || strings.ContainsFunc(d.TitlePrefix, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return errors.New("invalid destination titlePrefix")
		}
		if d.MaxAttempts != 0 && (d.MaxAttempts < 1 || d.MaxAttempts > 32) || d.MaxPendingSeconds != 0 && (d.MaxPendingSeconds < 5 || d.MaxPendingSeconds > 86400) || d.TimeoutSeconds != 0 && (d.TimeoutSeconds < 1 || d.TimeoutSeconds > 15) {
			return errors.New("destination delivery limits out of range")
		}
		for i, et := range d.EventTypes {
			if !slices.Contains(v.EventTypes, et) || slices.Contains(d.EventTypes[:i], et) {
				return fmt.Errorf("invalid or duplicate destination eventType %q", et)
			}
		}
	}
	return nil
}
func compilePolicyDoc(row store.Record) *compiledPolicyDoc {
	key := [3]string{row.Name, row.UID, row.Version}
	if c := policyDocLast.Load(); c != nil && c.key == key && (row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec)) {
		return c
	} else if val, ok := policyDocCache.Load(key); ok {
		if c := val.(*compiledPolicyDoc); row.UID != "" && row.Version != "" && len(c.raw) == len(row.Spec) || bytes.Equal(c.raw, row.Spec) {
			policyDocLast.Store(c)
			return c
		}
	}
	doc := &compiledPolicyDoc{key: key, name: row.Name, raw: bytes.Clone(row.Spec)}
	if !workflow.Name(row.Name) {
		doc.err = fmt.Errorf("invalid notification policy name %q", row.Name)
	} else if err := contract.Strict(row.Spec, &doc.spec); err != nil {
		doc.err = fmt.Errorf("invalid notification policy spec: %w", err)
	} else {
		doc.err = ValidatePolicy(doc.spec)
	}
	if policyDocCount.Add(1)&255 == 0 {
		policyDocCache.Clear()
	}
	policyDocCache.Store(key, doc)
	policyDocLast.Store(doc)
	return doc
}
func CompilePolicies(rows []store.Record) *Router {
	if len(rows) == 0 {
		return &Router{}
	}
	docs := make([]*compiledPolicyDoc, 0, len(rows))
	for _, row := range rows {
		docs = append(docs, compilePolicyDoc(row))
	}
	slices.SortFunc(docs, func(a, b *compiledPolicyDoc) int { return strings.Compare(a.name, b.name) })
	return &Router{docs: docs}
}
func (r *Router) PolicyCount() int {
	if r == nil {
		return 0
	}
	n := 0
	for _, d := range r.docs {
		if d.err == nil && (d.spec.Enabled == nil || *d.spec.Enabled) {
			n++
		}
	}
	return n
}
func (r *Router) LookupDestination(policyName, destName string) (ResolvedDestination, bool) {
	if r == nil {
		return ResolvedDestination{}, false
	}
	for _, d := range r.docs {
		if d.name != policyName || d.err != nil || (d.spec.Enabled != nil && !*d.spec.Enabled) {
			continue
		}
		for _, dest := range d.spec.Destinations {
			if dest.Name == destName && !dest.Disabled {
				evTypes := d.spec.EventTypes
				if len(dest.EventTypes) > 0 {
					evTypes = dest.EventTypes
				}
				return ResolvedDestination{
					Policy: policyName, Destination: destName, Key: policyName + "/" + destName,
					Spec: dest, EventTypes: evTypes, Template: effectiveTemplate(dest),
					MaxAttempts: effectiveMaxAttempts(dest), MaxPendingSeconds: effectiveMaxPending(dest),
					TimeoutSeconds: effectiveTimeout(dest),
				}, true
			}
		}
	}
	return ResolvedDestination{}, false
}
func tierName(tier int) string {
	switch tier {
	case 1:
		return "exact"
	case 2:
		return "label"
	default:
		return "wildcard"
	}
}
func (r *Router) Resolve(t v.Target, appLabels map[string]string, isManaged bool) Resolution {
	out := Resolution{}
	if r == nil || len(r.docs) == 0 {
		return out
	}
	targetKind := contract.Pick(isManaged, "managed", "standalone")
	var candidates []ResolvedDestination
	for _, doc := range r.docs {
		if doc.err != nil {
			out.Warnings = append(out.Warnings, PolicyWarning{Code: "INVALID_POLICY", Message: fmt.Sprintf("policy %s is invalid and ignored", doc.name)})
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "invalid_policy"})
			continue
		}
		if doc.spec.Enabled != nil && !*doc.spec.Enabled {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "policy_disabled"})
			continue
		}
		tgt := doc.spec.Targets
		if !slices.Contains(tgt.Namespaces, t.Namespace) {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "namespace_mismatch"})
			continue
		}
		if slices.Contains(tgt.ExcludeApps, t.App) {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "excluded_app"})
			continue
		}
		if len(tgt.Kinds) > 0 && !slices.Contains(tgt.Kinds, targetKind) {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "kind_mismatch"})
			continue
		}
		if len(tgt.MatchLabels) > 0 {
			if !isManaged {
				out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "label_mismatch: standalone target has no DeliveryApplication labels"})
				continue
			}
			labelOK := true
			for k, want := range tgt.MatchLabels {
				if val, ok := appLabels[k]; !ok || val != want {
					labelOK = false
					break
				}
			}
			if !labelOK {
				out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "label_mismatch"})
				continue
			}
		}
		tier := 3
		if len(tgt.Apps) > 0 && tgt.Apps[0] != "*" {
			if !slices.Contains(tgt.Apps, t.App) {
				out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: doc.name, Status: "no_matching_policy", Reason: "app_mismatch"})
				continue
			}
			tier = 1
		} else if len(tgt.MatchLabels) > 0 {
			tier = 2
		}
		for _, dest := range doc.spec.Destinations {
			evTypes := doc.spec.EventTypes
			if len(dest.EventTypes) > 0 {
				evTypes = dest.EventTypes
			}
			candidates = append(candidates, ResolvedDestination{
				Policy: doc.name, Destination: dest.Name, Key: doc.name + "/" + dest.Name,
				Tier: tier, MatchTier: tierName(tier), Spec: dest, EventTypes: evTypes,
				Template: effectiveTemplate(dest), MaxAttempts: effectiveMaxAttempts(dest),
				MaxPendingSeconds: effectiveMaxPending(dest), TimeoutSeconds: effectiveTimeout(dest),
			})
		}
	}
	slices.SortFunc(candidates, func(a, b ResolvedDestination) int {
		return cmp.Or(cmp.Compare(a.Tier, b.Tier), strings.Compare(a.Policy, b.Policy), strings.Compare(a.Destination, b.Destination))
	})
	winners := make(map[[2]string]ResolvedDestination, len(candidates))
	var active []ResolvedDestination
	for _, cand := range candidates {
		ck := [2]string{cand.Spec.Type, cand.Spec.SecretRef}
		if prev, exists := winners[ck]; exists {
			if prev.Tier == cand.Tier {
				out.Warnings = append(out.Warnings, PolicyWarning{
					Code:    "AMBIGUOUS_DESTINATION_OVERRIDE",
					Message: fmt.Sprintf("destination %s overrides %s at tier %s for provider %s", prev.Key, cand.Key, cand.MatchTier, cand.Spec.Type),
				})
			}
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: cand.Policy, Destination: cand.Destination, Status: "filtered", Reason: "overridden_by:" + prev.Key})
			continue
		}
		winners[ck] = cand
		if cand.Spec.Disabled {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: cand.Policy, Destination: cand.Destination, Status: "filtered", Reason: "destination_disabled"})
			continue
		}
		active = append(active, cand)
	}
	if len(active) > MaxDestinationsPerTarget {
		out.Warnings = append(out.Warnings, PolicyWarning{
			Code:    "DESTINATION_LIMIT_EXCEEDED",
			Message: fmt.Sprintf("target %s matched %d destinations; capped at %d", t, len(active), MaxDestinationsPerTarget),
		})
		for _, drop := range active[MaxDestinationsPerTarget:] {
			out.Excluded = append(out.Excluded, ExcludedPolicy{Policy: drop.Policy, Destination: drop.Destination, Status: "filtered", Reason: "destination_limit_exceeded"})
		}
		active = active[:MaxDestinationsPerTarget]
	}
	out.Matches = active
	return out
}

// ---------- SecretResolver (Control-Plane K8s Get-only & os.OpenRoot Dir) ----------

type (
	ResolvedCreds struct {
		URL             string
		SigningSecret   string
		Token           string
		CAPEM           string
		UseSystemRoots  bool
		AllowUnsigned   bool
		SignatureHeader string
		TimestampHeader string
		CustomHeaders   map[string]string
		SecretVersion   string
	}
	SecretResolver interface {
		Resolve(ctx context.Context, secretRef string, forceRefresh bool) (ResolvedCreds, error)
	}
	cachedCreds struct {
		creds     ResolvedCreds
		expiresAt time.Time
	}
	kubeSecretResolver struct {
		secrets coretyped.SecretInterface
		now     func() time.Time
		mu      sync.RWMutex
		cache   map[string]cachedCreds
	}
	dirSecretResolver struct {
		root  *os.Root
		now   func() time.Time
		mu    sync.RWMutex
		cache map[string]cachedCreds
	}
	StaticSecrets map[string]ResolvedCreds
)

func (c ResolvedCreds) RouteFor(providerType string) string {
	if c.URL == "" {
		return ""
	}
	return v.Hash(providerType + "\x00" + c.URL)
}
func (s StaticSecrets) Resolve(_ context.Context, secretRef string, _ bool) (ResolvedCreds, error) {
	if !workflow.Subdomain(secretRef) {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	c, ok := s[secretRef]
	if !ok || c.URL == "" {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	return c, nil
}
func validWebhookHeaderName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		ok := ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_'
		if !ok {
			return false
		}
	}
	switch strings.ToLower(name) {
	case "host", "content-length", "content-type", "authorization", "idempotency-key", "transfer-encoding", "connection":
		return false
	}
	return true
}

func validateCustomHeaders(raw map[string]string, sigHdr, tsHdr string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > 8 {
		return nil, ErrSecretUnavailable
	}
	out := make(map[string]string, len(raw))
	seen := make(map[string]bool, len(raw))
	if sigHdr != "" {
		seen[strings.ToLower(sigHdr)] = true
	}
	if tsHdr != "" {
		seen[strings.ToLower(tsHdr)] = true
	}
	for k, val := range raw {
		name := strings.TrimSpace(k)
		vStr := strings.TrimSpace(val)
		if !validWebhookHeaderName(name) || len(vStr) == 0 || len(vStr) > 512 ||
			strings.ContainsFunc(vStr, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return nil, ErrSecretUnavailable
		}
		lo := strings.ToLower(name)
		if seen[lo] {
			return nil, ErrSecretUnavailable
		}
		seen[lo] = true
		out[name] = vStr
	}
	return out, nil
}

func parseCustomHeadersJSON(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var m map[string]string
	if contract.Strict([]byte(trimmed), &m) != nil {
		return nil, ErrSecretUnavailable
	}
	return m, nil
}

func parseCredFields(urlStr, signingSecret, token, caPEM, useSysRoots, allowUnsigned, ver string) (ResolvedCreds, error) {
	return parseCredFieldsExt(urlStr, signingSecret, token, caPEM, useSysRoots, allowUnsigned, "", "", nil, ver)
}

func parseCredFieldsExt(urlStr, signingSecret, token, caPEM, useSysRoots, allowUnsigned, sigHdr, tsHdr string, customHdrs map[string]string, ver string) (ResolvedCreds, error) {
	uStr := strings.TrimSpace(urlStr)
	sign := strings.TrimSpace(signingSecret)
	tok := strings.TrimSpace(token)
	ca := strings.TrimSpace(caPEM)
	sigH := strings.TrimSpace(sigHdr)
	tsH := strings.TrimSpace(tsHdr)
	if uStr == "" || strings.ContainsAny(uStr, "\r\n\t ") || strings.ContainsAny(sign, "\r\n") || strings.ContainsAny(tok, "\r\n") {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	if sigH != "" && !validWebhookHeaderName(sigH) || tsH != "" && !validWebhookHeaderName(tsH) ||
		sigH != "" && tsH != "" && strings.EqualFold(sigH, tsH) {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	hdrs, herr := validateCustomHeaders(customHdrs, cmp.Or(sigH, "X-Agentcd-Signature-256"), cmp.Or(tsH, "X-Agentcd-Timestamp"))
	if herr != nil {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	u, err := url.Parse(uStr)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	if ca != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(ca)) {
			return ResolvedCreds{}, ErrSecretUnavailable
		}
	}
	return ResolvedCreds{
		URL: uStr, SigningSecret: sign, Token: tok, CAPEM: ca,
		UseSystemRoots:  strings.EqualFold(strings.TrimSpace(useSysRoots), "true"),
		AllowUnsigned:   strings.EqualFold(strings.TrimSpace(allowUnsigned), "true"),
		SignatureHeader: sigH,
		TimestampHeader: tsH,
		CustomHeaders:   hdrs,
		SecretVersion:   ver,
	}, nil
}
func cacheStoreCreds(cache map[string]cachedCreds, key string, creds ResolvedCreds, now time.Time) {
	if len(cache) >= maxSecretCacheEntries {
		for k, ent := range cache {
			if !now.Before(ent.expiresAt) {
				delete(cache, k)
			}
		}
		if len(cache) >= maxSecretCacheEntries {
			clear(cache)
		}
	}
	cache[key] = cachedCreds{creds: creds, expiresAt: now.Add(secretCacheTTL)}
}
func NewKubeSecretResolver(secrets coretyped.SecretInterface) SecretResolver {
	return &kubeSecretResolver{secrets: secrets, now: time.Now, cache: map[string]cachedCreds{}}
}
func (r *kubeSecretResolver) Resolve(ctx context.Context, secretRef string, forceRefresh bool) (ResolvedCreds, error) {
	if r == nil || r.secrets == nil || !workflow.Subdomain(secretRef) {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	now := r.now()
	if !forceRefresh {
		r.mu.RLock()
		ent, ok := r.cache[secretRef]
		r.mu.RUnlock()
		if ok && now.Before(ent.expiresAt) {
			return ent.creds, nil
		}
	}
	sec, err := r.secrets.Get(ctx, secretRef, metav1.GetOptions{})
	if err != nil || sec == nil || string(sec.Type) != SecretType || sec.Labels[SecretRoleLabel] != SecretRoleValue {
		r.mu.Lock()
		delete(r.cache, secretRef)
		r.mu.Unlock()
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	customHdrs, herr := parseCustomHeadersJSON(string(sec.Data["customHeaders"]))
	var creds ResolvedCreds
	perr := herr
	if perr == nil {
		creds, perr = parseCredFieldsExt(
			string(sec.Data["url"]), string(sec.Data["signingSecret"]), string(sec.Data["token"]),
			string(sec.Data["caPEM"]), string(sec.Data["useSystemRoots"]), string(sec.Data["allowUnsigned"]),
			string(sec.Data["signatureHeader"]), string(sec.Data["timestampHeader"]), customHdrs,
			sec.ResourceVersion,
		)
	}
	if perr != nil {
		r.mu.Lock()
		delete(r.cache, secretRef)
		r.mu.Unlock()
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	r.mu.Lock()
	cacheStoreCreds(r.cache, secretRef, creds, now)
	r.mu.Unlock()
	return creds, nil
}
func NewDirSecretResolver(dir string) (SecretResolver, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &dirSecretResolver{root: root, now: time.Now, cache: map[string]cachedCreds{}}, nil
}
func (r *dirSecretResolver) Close() error {
	if r == nil || r.root == nil {
		return nil
	}
	return r.root.Close()
}
func readRootFile(root *os.Root, name string, maxBytes int64) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > maxBytes {
		return nil, ErrSecretUnavailable
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || int64(len(b)) > maxBytes {
		return nil, ErrSecretUnavailable
	}
	return b, nil
}
func (r *dirSecretResolver) Resolve(_ context.Context, secretRef string, forceRefresh bool) (ResolvedCreds, error) {
	if r == nil || r.root == nil || !workflow.Subdomain(secretRef) || strings.ContainsAny(secretRef, `/\`) || secretRef == "." || secretRef == ".." {
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	now := r.now()
	if !forceRefresh {
		r.mu.RLock()
		ent, ok := r.cache[secretRef]
		r.mu.RUnlock()
		if ok && now.Before(ent.expiresAt) {
			return ent.creds, nil
		}
	}
	var creds ResolvedCreds
	var perr error
	if data, err := readRootFile(r.root, secretRef+".json", 64<<10); err == nil {
		var body struct {
			URL             string            `json:"url"`
			SigningSecret   string            `json:"signingSecret"`
			Token           string            `json:"token"`
			CAPEM           string            `json:"caPEM"`
			UseSystemRoots  bool              `json:"useSystemRoots"`
			AllowUnsigned   bool              `json:"allowUnsigned"`
			SignatureHeader string            `json:"signatureHeader"`
			TimestampHeader string            `json:"timestampHeader"`
			CustomHeaders   map[string]string `json:"customHeaders"`
		}
		if contract.Strict(data, &body) != nil {
			perr = ErrSecretUnavailable
		} else {
			creds, perr = parseCredFieldsExt(body.URL, body.SigningSecret, body.Token, body.CAPEM, strconv.FormatBool(body.UseSystemRoots), strconv.FormatBool(body.AllowUnsigned), body.SignatureHeader, body.TimestampHeader, body.CustomHeaders, v.Hash(string(data))[:16])
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		perr = ErrSecretUnavailable
	} else if sub, serr := r.root.OpenRoot(secretRef); serr == nil {
		defer sub.Close()
		readOpt := func(k string) (string, error) {
			b, e := readRootFile(sub, k, 64<<10)
			if e != nil {
				if errors.Is(e, os.ErrNotExist) {
					return "", nil
				}
				return "", ErrSecretUnavailable
			}
			return string(b), nil
		}
		var u, sign, tok, ca, sys, uns, sigH, tsH, chRaw string
		var rerr error
		for _, field := range []struct {
			name string
			dst  *string
		}{
			{"url", &u}, {"signingSecret", &sign}, {"token", &tok},
			{"caPEM", &ca}, {"useSystemRoots", &sys}, {"allowUnsigned", &uns},
			{"signatureHeader", &sigH}, {"timestampHeader", &tsH}, {"customHeaders", &chRaw},
		} {
			if *field.dst, rerr = readOpt(field.name); rerr != nil {
				perr = rerr
				break
			}
		}
		if perr == nil {
			var customHdrs map[string]string
			customHdrs, perr = parseCustomHeadersJSON(chRaw)
			if perr == nil {
				creds, perr = parseCredFieldsExt(u, sign, tok, ca, sys, uns, sigH, tsH, customHdrs, v.Hash(u + "\x00" + sign + "\x00" + tok + "\x00" + ca + "\x00" + sys + "\x00" + uns + "\x00" + sigH + "\x00" + tsH + "\x00" + chRaw)[:16])
			}
		}
	} else {
		perr = ErrSecretUnavailable
	}
	if perr != nil {
		r.mu.Lock()
		delete(r.cache, secretRef)
		r.mu.Unlock()
		return ResolvedCreds{}, ErrSecretUnavailable
	}
	r.mu.Lock()
	cacheStoreCreds(r.cache, secretRef, creds, now)
	r.mu.Unlock()
	return creds, nil
}

// ---------- SSRF & DNS-Rebinding-Safe Egress ----------

type (
	IPResolver   = egress.IPResolver
	EgressPolicy struct {
		AllowedHosts    []string
		BlockedIPs      []netip.Addr
		BlockedPrefixes []netip.Prefix
		AllowLoopback   bool
		Resolver        IPResolver
	}
	DeliveryResult struct {
		FailureCode string
		Retryable   bool
	}
	HookSnapshot struct {
		Stage    string            `json:"stage"`
		Template string            `json:"template,omitempty"`
		Outcome  string            `json:"outcome,omitempty"`
		Summary  string            `json:"summary,omitempty"`
		Metrics  map[string]string `json:"metrics,omitempty"`
	}
	GroundTruthPanel struct {
		TargetUID         string         `json:"targetUid,omitempty"`
		Resource          string         `json:"resource,omitempty"`
		WorkloadKind      string         `json:"workloadKind,omitempty"`
		ExactDigest       string         `json:"exactDigest,omitempty"`
		DiffSummary       []string       `json:"diffSummary,omitempty"`
		DataCompatibility string         `json:"dataCompatibility,omitempty"`
		PartitionOrWave   string         `json:"partitionOrWave,omitempty"`
		HookEvidence      []HookSnapshot `json:"hookEvidence,omitempty"`
		WindowStartUTC    string         `json:"windowStartUTC,omitempty"`
		WindowEndUTC      string         `json:"windowEndUTC,omitempty"`
		WindowOpen        *bool          `json:"windowOpen,omitempty"`
		Deadline          *time.Time     `json:"deadline,omitempty"`
		RequireHuman      bool           `json:"requireHuman,omitempty"`
	}
	AIAssessmentPanel struct {
		Subject        string   `json:"subject,omitempty"`
		Recommendation string   `json:"recommendation,omitempty"`
		Summary        string   `json:"summary,omitempty"`
		EvidenceRefs   []string `json:"evidenceRefs,omitempty"`
		At             string   `json:"at,omitempty"`
	}
	RenderContext struct {
		Cluster        string
		Target         v.Target
		Event          v.DeliveryEvent
		Policy         string
		Destination    string
		Template       string
		TitlePrefix    string
		TimeoutSeconds int
		GroundTruth    *GroundTruthPanel
		AIAssessment   *AIAssessmentPanel
		Now            time.Time
	}
	Sink interface {
		Type() string
		ValidateURL(u *url.URL, creds ResolvedCreds) error
		Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult
	}
	FeishuSink struct {
		Egress EgressPolicy
		Now    func() time.Time
	}
	WebhookSink struct {
		Egress EgressPolicy
		Now    func() time.Time
	}
)

func NewEgressPolicy(podIP string, allowedHosts []string) EgressPolicy {
	p := egress.NewPolicy(podIP, allowedHosts)
	return EgressPolicy{AllowedHosts: p.AllowedHosts, BlockedIPs: p.BlockedIPs, BlockedPrefixes: p.BlockedPrefixes}
}
func hostMatchesList(host string, list []string) bool {
	return egress.HostMatchesList(host, list)
}
func (p EgressPolicy) egress() egress.Policy {
	return egress.Policy{
		AllowedHosts:    p.AllowedHosts,
		BlockedIPs:      p.BlockedIPs,
		BlockedPrefixes: p.BlockedPrefixes,
		AllowLoopback:   p.AllowLoopback,
		Resolver:        p.Resolver,
	}
}
func (p EgressPolicy) checkIP(ip netip.Addr, allowPrivate bool) error {
	return p.egress().CheckIP(ip, allowPrivate)
}
func (p EgressPolicy) dialContext(allowPrivate bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return p.egress().DialContext(allowPrivate)
}
func buildNotificationClient(egress EgressPolicy, creds ResolvedCreds, allowPrivate bool, serverName string, timeoutSec int) (*http.Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if creds.CAPEM != "" {
		var roots *x509.CertPool
		if creds.UseSystemRoots {
			sys, err := x509.SystemCertPool()
			if err != nil || sys == nil {
				return nil, ErrSecretUnavailable
			}
			roots = sys
		} else {
			roots = x509.NewCertPool()
		}
		if !roots.AppendCertsFromPEM([]byte(creds.CAPEM)) {
			return nil, ErrSecretUnavailable
		}
		tlsCfg.RootCAs = roots
	}
	timeout := time.Duration(clampInt(timeoutSec, 1, 15, 5)) * time.Second
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			TLSClientConfig:     tlsCfg,
			DialContext:         egress.dialContext(allowPrivate),
			TLSHandshakeTimeout: min(timeout, 3*time.Second),
			DisableKeepAlives:   true,
		},
	}, nil
}
func clampInt(val, lo, hi, def int) int {
	if val == 0 {
		return def
	}
	return max(lo, min(hi, val))
}
func DefaultSinks(egress EgressPolicy) map[string]Sink {
	return map[string]Sink{
		"feishu":   &FeishuSink{Egress: egress, Now: time.Now},
		"slack":    &SlackSink{Egress: egress, Now: time.Now},
		"dingtalk": &DingTalkSink{Egress: egress, Now: time.Now},
		"wecom":    &WeComSink{Egress: egress, Now: time.Now},
		"webhook":  &WebhookSink{Egress: egress, Now: time.Now},
	}
}

// ---------- Safe Non-Turing-Complete Templates ----------

func isHiddenControlRune(r rune) bool {
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) ||
		r == 0x061c || r == 0x200e || r == 0x200f ||
		(r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) || r == 0xfeff
}

func cleanText(s string, maxLen int) string {
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	n := 0
	for _, r := range s {
		if r == '\t' || r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029 {
			r = ' '
		} else if isHiddenControlRune(r) {
			continue
		}
		if n >= maxLen {
			break
		}
		b.WriteRune(r)
		n++
	}
	return strings.TrimSpace(b.String())
}
func escLark(s string, maxLen int) string { return larkMDEscaper.Replace(cleanText(s, maxLen)) }
func eventVerificationBanner(ev v.DeliveryEvent) (badge, detail string) {
	switch ev.Type {
	case "run.assessed":
		return "AI Agent Assessment", "AI Copilot Assessment Recorded (advisory only — verify independently; does not advance gate)"
	case "bundle.registered":
		return "ManifestBundle Registered", "Immutable OCI ManifestBundle Registered (not yet applied)"
	case "bundle.applied":
		ver := cmp.Or(cleanText(ev.Version, 64), "")
		if ver == "" && ev.Summary != nil {
			ver = cleanText(ev.Summary.BundleVersion, 64)
		}
		if ver != "" {
			return "ManifestBundle Applied", fmt.Sprintf("ManifestBundle %s Applied via Server-Side Apply", ver)
		}
		return "ManifestBundle Applied", "ManifestBundle Applied via Server-Side Apply"
	case "bundle.rolled_back":
		return "ManifestBundle Rolled Back", "ManifestBundle Reversed to Prior Immutable OCI Digest"
	case "bundle.repaired":
		return "ManifestBundle Repaired", "ManifestBundle Drift Reconciled via Server-Side Apply"
	case "bundle.drift":
		return "ManifestBundle Drift Detected", "ManifestBundle Drift Detected (patrol alert — no automatic overwrite)"
	}
	s := ev.Summary
	if s == nil {
		if strings.HasPrefix(ev.Type, "operation.") {
			return "Unverified Standalone Operation", "Unverified Standalone Operation (application health NOT verified)"
		}
		if ev.Type == "approval.requested" {
			return "Human Approval Requested", "Human-Gated Change Proposal Pending Review"
		}
		if ev.Type == "release.waiting_decision" {
			return "Gate Review Waiting", "Managed Release Waiting at Decision Gate"
		}
		return "Managed Event", "Managed Release Event"
	}
	if s.Kind == "standalone_operation" {
		switch s.Action {
		case "image":
			return "Unverified Standalone Image Update", "Unverified Standalone Image Update (application health NOT verified)"
		case "job":
			exitStr := "unknown"
			if s.ExitCode != nil {
				exitStr = strconv.Itoa(*s.ExitCode)
			}
			tmpl := cmp.Or(cleanText(s.Template, 64), "job")
			msg := fmt.Sprintf("Standalone Job (%s, exit=%s — application health NOT verified)", tmpl, exitStr)
			return "Standalone Job", msg
		case "rollback":
			return "Standalone Rollback", "Standalone Rollback (application health NOT verified)"
		default:
			act := cmp.Or(cleanText(s.Action, 32), "operation")
			return "Unverified Standalone Operation", fmt.Sprintf("Unverified Standalone Operation (%s — application health NOT verified)", act)
		}
	}
	resVer := cmp.Or(s.ResourceVerification, "NotVerified")
	biz := cmp.Or(s.BusinessVerdict, "NotEvaluated")
	switch {
	case ev.Type == "release.completed" && ev.Status == "Promoted":
		return "Verified Managed Promotion", fmt.Sprintf("Managed Release Promoted — Resource Verification: %s | Business Verdict: %s", resVer, biz)
	case ev.Type == "release.completed" && ev.Status == "Restored":
		return "Managed Release Restored", fmt.Sprintf("Managed Release Restored — Resource Verification: %s", resVer)
	case ev.Type == "release.completed" && ev.Status == "Adopted":
		return "Managed Baseline Adopted", fmt.Sprintf("Managed Baseline Adopted — Resource Verification: %s", resVer)
	case ev.Type == "release.completed" && ev.Status == "TemplateReconciled":
		return "Adopted Template Confirmed", fmt.Sprintf("Template verified without rollout — Resource verification %s", resVer)
	case ev.Type == "release.completed" && ev.Status == "Rebaselined":
		return "Managed Baseline Updated", fmt.Sprintf("Live version accepted without rollout — Resource verification %s", resVer)
	case ev.Type == "release.started":
		return "Managed Release Started", fmt.Sprintf("Managed Release Started (%s)", cmp.Or(cleanText(s.Action, 32), "release"))
	case ev.Type == "release.traffic_changed":
		if s.TrafficPercent != nil {
			return "Traffic Shifted", fmt.Sprintf("Managed Release Traffic Changed to %d%%", *s.TrafficPercent)
		}
		return "Traffic Shifted", "Managed Release Traffic Changed"
	case ev.Type == "release.rollback_started":
		if s.Automatic {
			return "Automatic Rollback Started", "Automatic Rollback Started by Risk Policy"
		}
		return "Rollback Started", "Managed Release Rollback Started"
	case ev.Type == "release.hook_completed":
		return "Release Hook Completed", fmt.Sprintf("Lifecycle Hook %s: %s", cmp.Or(cleanText(s.HookStage, 32), "hook"), cmp.Or(cleanText(s.HookOutcome, 32), ev.Status))
	case ev.Type == "application.idle_slot_scaled" && ev.Status == "Blocked":
		return "Idle Slot Scale-Down Blocked", fmt.Sprintf("Idle slot scale-down blocked (%s)", cmp.Or(cleanText(ev.Code, 48), "BLOCKED"))
	case ev.Type == "application.idle_slot_scaled":
		return "Idle Slot Scaled Down", fmt.Sprintf("Idle slot %s scaled down after warm window", cmp.Or(cleanText(s.Resource, 64), "Deployment"))
	default:
		return "Managed Release", fmt.Sprintf("Managed Release — %s", cmp.Or(cleanText(ev.Status, 48), ev.Type))
	}
}
func cardHeaderColor(ev v.DeliveryEvent) string {
	switch ev.Type {
	case "release.circuit_opened", "recovery.failed", "release.recovery_required", "operation.resolution_required":
		return "red"
	case "release.rollback_started":
		return "purple"
	case "release.waiting_decision", "operation.waiting_decision", "approval.requested", "application.drift", "application.capacity_warning", "bundle.drift":
		return "orange"
	case "run.assessed":
		// Advisory AI assessments are NEVER green.
		if ev.Summary != nil && contract.OneOf(ev.Summary.Recommendation, v.RecommendationPause, v.RecommendationRollback, v.RecommendationInvestigate) {
			return "orange"
		}
		return "wathet"
	case "bundle.registered":
		return "wathet"
	case "bundle.applied":
		if ev.Status == v.Failed || ev.Status == v.Cancelled {
			return "red"
		}
		return "green"
	case "bundle.repaired":
		return "green"
	case "bundle.rolled_back":
		return "purple"
	case "application.idle_slot_scaled":
		if ev.Status == "Blocked" {
			return "orange"
		}
		return "blue"
	case "application.repaired":
		return "green"
	case "release.completed":
		switch ev.Status {
		case "Promoted", "Adopted", "Rebaselined", "TemplateReconciled":
			return "green"
		case "Restored":
			return "purple"
		default:
			return "red"
		}
	case "operation.completed":
		if ev.Status == v.Failed || ev.Status == v.Cancelled {
			return "red"
		}
		// Deliberately blue (wathet), NEVER green, to distinguish standalone operations from verified promotions.
		return "wathet"
	case "release.started", "release.traffic_changed":
		return "wathet"
	case "release.hook_completed":
		if ev.Status == "Passed" {
			return "green"
		}
		if ev.Status == "Inconclusive" || ev.Status == "Timeout" {
			return "orange"
		}
		return "red"
	default:
		return "grey"
	}
}
func isDualPanelEvent(rc RenderContext) bool {
	if rc.GroundTruth != nil || rc.AIAssessment != nil {
		return true
	}
	return contract.OneOf(rc.Event.Type, "approval.requested", "release.waiting_decision", "operation.waiting_decision", "run.assessed")
}

type dualPanelData struct {
	GroundTruth  map[string]any
	AIAssessment map[string]any
	GTLines      []string
	AILines      []string
}

func formatWindowRemaining(now time.Time, startUTC, endUTC string, open *bool) (windowStr, remaining string) {
	if startUTC == "" && endUTC == "" {
		return "", ""
	}
	state := "unknown"
	if open != nil {
		state = contract.Pick(*open, "OPEN", "CLOSED")
	}
	windowStr = fmt.Sprintf("%s-%s UTC [%s]", cleanText(startUTC, 8), cleanText(endUTC, 8), state)
	if !now.IsZero() && open != nil && *open && len(endUTC) == 5 {
		if endTod, err := time.Parse("15:04", endUTC); err == nil {
			endTime := time.Date(now.UTC().Year(), now.UTC().Month(), now.UTC().Day(), endTod.Hour(), endTod.Minute(), 0, 0, time.UTC)
			if !endTime.After(now.UTC()) {
				endTime = endTime.Add(24 * time.Hour)
			}
			remaining = endTime.Sub(now.UTC()).Truncate(time.Second).String()
		}
	}
	return windowStr, remaining
}

func formatDeadlineRemaining(now time.Time, dl *time.Time) string {
	if dl == nil || dl.IsZero() {
		return ""
	}
	if now.IsZero() {
		return dl.UTC().Format(time.RFC3339)
	}
	rem := dl.UTC().Sub(now.UTC())
	if rem <= 0 {
		return "EXPIRED (" + dl.UTC().Format(time.RFC3339) + ")"
	}
	return fmt.Sprintf("%s (%s)", rem.Truncate(time.Second), dl.UTC().Format(time.RFC3339))
}

// buildDualPanelData constructs strictly separated immutable control-plane
// ground truth (Panel 1) and untrusted AI advisory assessment (Panel 2).
// Credentials are never passed to this function, and AI fields never enter Panel 1.
func buildDualPanelData(rc RenderContext) dualPanelData {
	ev := rc.Event
	now := rc.Now
	if now.IsZero() {
		now = ev.At
	}
	gt := rc.GroundTruth
	ai := rc.AIAssessment

	// --- Panel 1: Control-Plane Ground Truth (immutable sources ONLY) ---
	targetUID, resource, workloadKind, exactDigest, dataCompat, partWave := "", "", "", "", "", ""
	var diffSummary []string
	var hooks []HookSnapshot
	var winStart, winEnd string
	var winOpen *bool
	var requireHuman bool
	deadline := ev.Deadline

	if ev.Summary != nil {
		resource = ev.Summary.Resource
		workloadKind = ev.Summary.WorkloadKind
		dataCompat = ev.Summary.DataCompatibility
		exactDigest = cmp.Or(ev.Summary.BundleDigest, ev.Summary.Image)
		if ev.Summary.HookStage != "" || ev.Summary.HookOutcome != "" {
			hooks = append(hooks, HookSnapshot{
				Stage:    ev.Summary.HookStage,
				Template: ev.Summary.Template,
				Outcome:  ev.Summary.HookOutcome,
			})
		}
	}
	if exactDigest == "" {
		exactDigest = ev.Digest
	}
	if gt != nil {
		targetUID = cmp.Or(gt.TargetUID, targetUID)
		resource = cmp.Or(gt.Resource, resource)
		workloadKind = cmp.Or(gt.WorkloadKind, workloadKind)
		exactDigest = cmp.Or(gt.ExactDigest, exactDigest)
		diffSummary = gt.DiffSummary
		dataCompat = cmp.Or(gt.DataCompatibility, dataCompat)
		partWave = cmp.Or(gt.PartitionOrWave, partWave)
		if len(gt.HookEvidence) > 0 {
			hooks = gt.HookEvidence
		}
		winStart, winEnd, winOpen = gt.WindowStartUTC, gt.WindowEndUTC, gt.WindowOpen
		requireHuman = gt.RequireHuman
		if gt.Deadline != nil {
			deadline = gt.Deadline
		}
	}
	if partWave == "" && ev.StepID != "" {
		if ev.Iteration > 0 {
			partWave = fmt.Sprintf("%s#%d", ev.StepID, ev.Iteration)
		} else {
			partWave = ev.StepID
		}
	}
	if partWave == "" && ev.Summary != nil && ev.Summary.TrafficPercent != nil {
		partWave = fmt.Sprintf("traffic=%d%%", *ev.Summary.TrafficPercent)
	}
	forwardOnly := dataCompat == v.DataCompatibilityForwardOnly
	utcWin, remWin := formatWindowRemaining(now, winStart, winEnd, winOpen)
	remDL := formatDeadlineRemaining(now, deadline)

	gtObj := map[string]any{
		"title":     "Control-Plane Ground Truth",
		"immutable": true,
		"cluster":   cleanText(rc.Cluster, 64),
		"target":    rc.Target.String(),
		"eventType": cleanText(ev.Type, 64),
		"status":    cleanText(cmp.Or(ev.Status, "-"), 48),
	}
	contract.PutIf(gtObj, ev.RunID != "", "runId", any(cleanText(ev.RunID, 80)))
	contract.PutIf(gtObj, ev.Version != "", "version", any(cleanText(ev.Version, 64)))
	contract.PutIf(gtObj, targetUID != "", "targetUid", any(cleanText(targetUID, 80)))
	contract.PutIf(gtObj, workloadKind != "", "workloadKind", any(cleanText(workloadKind, 48)))
	contract.PutIf(gtObj, resource != "", "resource", any(cleanText(resource, 128)))
	contract.PutIf(gtObj, exactDigest != "", "exactDigest", any(cleanText(exactDigest, 200)))
	if len(diffSummary) > 0 {
		cleanDiff := make([]string, 0, min(len(diffSummary), 12))
		for _, d := range diffSummary[:min(len(diffSummary), 12)] {
			cleanDiff = append(cleanDiff, cleanText(d, 160))
		}
		gtObj["diffSummary"] = cleanDiff
	}
	contract.PutIf(gtObj, dataCompat != "", "dataCompatibility", any(cleanText(dataCompat, 32)))
	contract.PutIf(gtObj, forwardOnly, "forwardOnlyWarning", any(true))
	contract.PutIf(gtObj, partWave != "", "partitionOrWave", any(cleanText(partWave, 80)))
	contract.PutIf(gtObj, requireHuman, "requireHuman", any(true))
	contract.PutIf(gtObj, utcWin != "", "utcWindow", any(utcWin))
	contract.PutIf(gtObj, remWin != "", "remainingWindow", any(remWin))
	if deadline != nil && !deadline.IsZero() {
		gtObj["deadline"] = deadline.UTC().Format(time.RFC3339)
		contract.PutIf(gtObj, remDL != "", "remainingDeadline", any(remDL))
	}
	if len(hooks) > 0 {
		cleanHooks := make([]map[string]any, 0, min(len(hooks), 8))
		for _, h := range hooks[:min(len(hooks), 8)] {
			hm := map[string]any{
				"stage":    cleanText(h.Stage, 32),
				"template": cleanText(h.Template, 64),
				"outcome":  cleanText(h.Outcome, 32),
			}
			contract.PutIf(hm, h.Summary != "", "summary", any(cleanText(h.Summary, 200)))
			if len(h.Metrics) > 0 {
				mm := make(map[string]string, len(h.Metrics))
				for k, val := range h.Metrics {
					mm[cleanText(k, 48)] = cleanText(val, 96)
				}
				hm["metrics"] = mm
			}
			cleanHooks = append(cleanHooks, hm)
		}
		gtObj["hookEvidence"] = cleanHooks
	}

	var gtMD []string
	gtMD = append(gtMD, "**[Panel 1] Control-Plane Ground Truth (Immutable)**")
	gtMD = append(gtMD, fmt.Sprintf("**Cluster:** %s  |  **Target:** `%s`", escLark(rc.Cluster, 64), escLark(rc.Target.String(), 128)))
	if workloadKind != "" || resource != "" || targetUID != "" {
		var parts []string
		if workloadKind != "" {
			parts = append(parts, "**Workload:** `"+escLark(workloadKind, 48)+"`")
		}
		if resource != "" {
			parts = append(parts, "**Resource:** `"+escLark(resource, 128)+"`")
		}
		if targetUID != "" {
			parts = append(parts, "**UID:** `"+escLark(targetUID, 80)+"`")
		}
		gtMD = append(gtMD, strings.Join(parts, "  |  "))
	}
	gtMD = append(gtMD, fmt.Sprintf("**Event:** `%s`  |  **Status:** %s", escLark(ev.Type, 64), escLark(cmp.Or(ev.Status, "-"), 48)))
	if ev.RunID != "" || ev.Version != "" {
		var parts []string
		if ev.RunID != "" {
			parts = append(parts, "**Run ID:** `"+escLark(ev.RunID, 80)+"`")
		}
		if ev.Version != "" {
			parts = append(parts, "**Version:** `"+escLark(ev.Version, 64)+"`")
		}
		gtMD = append(gtMD, strings.Join(parts, "  |  "))
	}
	if exactDigest != "" {
		gtMD = append(gtMD, fmt.Sprintf("**Exact Digest:** `%s`", escLark(exactDigest, 200)))
	}
	if len(diffSummary) > 0 {
		var clean []string
		for _, d := range diffSummary[:min(len(diffSummary), 8)] {
			clean = append(clean, "`"+escLark(d, 140)+"`")
		}
		gtMD = append(gtMD, "**Managed Diff:** "+strings.Join(clean, "; "))
	}
	if dataCompat != "" {
		if forwardOnly {
			gtMD = append(gtMD, "**DataCompatibility:** ⚠️ **FORWARD-ONLY** (`forwardOnly` — irreversible data; auto-rollback forbidden, freeze on anomaly)")
		} else {
			gtMD = append(gtMD, fmt.Sprintf("**DataCompatibility:** `%s`", escLark(dataCompat, 32)))
		}
	}
	if partWave != "" {
		gtMD = append(gtMD, fmt.Sprintf("**Partition / Wave:** `%s`", escLark(partWave, 80)))
	}
	if requireHuman {
		gtMD = append(gtMD, "**Human Gate:** `requireHuman=true` (ServiceAccounts blocked)")
	}
	if len(hooks) > 0 {
		var hParts []string
		for _, h := range hooks[:min(len(hooks), 6)] {
			seg := fmt.Sprintf("%s=%s", escLark(cmp.Or(h.Stage, "hook"), 32), escLark(cmp.Or(h.Outcome, "-"), 32))
			if h.Template != "" {
				seg += "(" + escLark(h.Template, 48) + ")"
			}
			if h.Summary != "" {
				seg += ": " + escLark(h.Summary, 120)
			}
			if len(h.Metrics) > 0 {
				var mp []string
				for _, k := range slices.Sorted(maps.Keys(h.Metrics)) {
					mp = append(mp, escLark(k, 32)+"="+escLark(h.Metrics[k], 64))
				}
				seg += " [" + strings.Join(mp, ", ") + "]"
			}
			hParts = append(hParts, seg)
		}
		gtMD = append(gtMD, "**Hook Snapshot Evidence (fail-closed):** "+strings.Join(hParts, "; "))
	}
	if utcWin != "" || remDL != "" {
		var wParts []string
		if utcWin != "" {
			seg := "**UTC Window:** " + escLark(utcWin, 48)
			if remWin != "" {
				seg += " (" + escLark(remWin, 24) + " left)"
			}
			wParts = append(wParts, seg)
		}
		if remDL != "" {
			wParts = append(wParts, "**Deadline:** "+escLark(remDL, 64))
		}
		gtMD = append(gtMD, strings.Join(wParts, "  |  "))
	}
	if ev.Code != "" {
		gtMD = append(gtMD, fmt.Sprintf("**Code:** `%s`", escLark(ev.Code, 64)))
	}

	// --- Panel 2: AI Agent Assessment (advisory ONLY — verify independently) ---
	aiSubj, aiRec, aiSum, aiAt := "", "", "", ""
	var aiRefs []string
	if ev.Summary != nil {
		aiSubj = ev.Summary.AssessedBy
		aiRec = ev.Summary.Recommendation
		aiSum = ev.Summary.AssessmentSummary
	}
	if ai != nil {
		aiSubj = cmp.Or(ai.Subject, aiSubj)
		aiRec = cmp.Or(ai.Recommendation, aiRec)
		aiSum = cmp.Or(ai.Summary, aiSum)
		aiRefs = ai.EvidenceRefs
		aiAt = ai.At
	}
	aiObj := map[string]any{
		"title":        "AI Agent Assessment — verify independently",
		"advisoryOnly": true,
	}
	contract.PutIf(aiObj, aiSubj != "", "subject", any(cleanText(aiSubj, 128)))
	contract.PutIf(aiObj, aiRec != "", "recommendation", any(cleanText(aiRec, 32)))
	contract.PutIf(aiObj, aiSum != "", "summary", any(cleanText(aiSum, 512)))
	if len(aiRefs) > 0 {
		cleanRefs := make([]string, 0, min(len(aiRefs), 8))
		for _, ref := range aiRefs[:min(len(aiRefs), 8)] {
			cleanRefs = append(cleanRefs, cleanText(ref, 256))
		}
		aiObj["evidenceRefs"] = cleanRefs
	}
	contract.PutIf(aiObj, aiAt != "", "at", any(cleanText(aiAt, 40)))

	var aiMD []string
	aiMD = append(aiMD, "**[Panel 2] AI Agent Assessment — verify independently**")
	if aiSubj == "" && aiRec == "" && aiSum == "" && len(aiRefs) == 0 {
		aiMD = append(aiMD, "_No AI agent assessment attached yet._")
	} else {
		if aiSubj != "" {
			aiMD = append(aiMD, fmt.Sprintf("**Agent Subject:** `%s`", escLark(aiSubj, 128)))
		}
		if aiRec != "" {
			aiMD = append(aiMD, fmt.Sprintf("**Recommendation:** `%s`", escLark(aiRec, 32)))
		}
		if aiSum != "" {
			aiMD = append(aiMD, fmt.Sprintf("**Summary:** %s", escLark(aiSum, 512)))
		}
		if len(aiRefs) > 0 {
			var refs []string
			for _, ref := range aiRefs[:min(len(aiRefs), 8)] {
				refs = append(refs, "`"+escLark(ref, 256)+"`")
			}
			aiMD = append(aiMD, "**Evidence Refs:** "+strings.Join(refs, ", "))
		}
	}

	return dualPanelData{GroundTruth: gtObj, AIAssessment: aiObj, GTLines: gtMD, AILines: aiMD}
}

func renderFeishuPayload(rc RenderContext) map[string]any {
	ev := rc.Event
	_, banner := eventVerificationBanner(ev)
	prefix := cleanText(rc.TitlePrefix, 48)
	title := fmt.Sprintf("%s %s (%s)", rc.Target.String(), ev.Type, cmp.Or(cleanText(ev.Status, 32), "update"))
	if prefix != "" {
		title = prefix + " " + title
	}
	title = cleanText(title, 140)
	footer := fmt.Sprintf("Event ID: %s | Policy: %s/%s", cleanText(ev.ID, 80), cleanText(rc.Policy, 63), cleanText(rc.Destination, 63))

	if isDualPanelEvent(rc) {
		dp := buildDualPanelData(rc)
		if rc.Template == "summary" {
			lines := []string{title, banner, "--- Control-Plane Ground Truth (Immutable) ---"}
			lines = append(lines, dp.GTLines[1:]...)
			lines = append(lines, "--- AI Agent Assessment (verify independently) ---")
			lines = append(lines, dp.AILines[1:]...)
			lines = append(lines, footer)
			return map[string]any{
				"msg_type": "text",
				"content":  map[string]any{"text": strings.Join(lines, "\n")},
			}
		}
		panel1 := append([]string{"**" + escLark(banner, 200) + "**"}, dp.GTLines...)
		headerColor := cardHeaderColor(ev)
		if ev.Type == "run.assessed" && headerColor == "wathet" && rc.AIAssessment != nil && contract.OneOf(rc.AIAssessment.Recommendation, v.RecommendationPause, v.RecommendationRollback, v.RecommendationInvestigate) {
			headerColor = "orange"
		}
		return map[string]any{
			"msg_type": "interactive",
			"card": map[string]any{
				"config": map[string]any{"wide_screen_mode": true},
				"header": map[string]any{
					"template": headerColor,
					"title":    map[string]any{"tag": "plain_text", "content": title},
				},
				"elements": []any{
					map[string]any{"tag": "div", "text": map[string]any{"tag": "lark_md", "content": strings.Join(panel1, "\n")}},
					map[string]any{"tag": "hr"},
					map[string]any{"tag": "div", "text": map[string]any{"tag": "lark_md", "content": strings.Join(dp.AILines, "\n")}},
					map[string]any{"tag": "note", "elements": []any{map[string]any{"tag": "plain_text", "content": footer}}},
				},
			},
		}
	}

	if rc.Template == "summary" {
		var lines []string
		lines = append(lines, title, banner)
		lines = append(lines, fmt.Sprintf("Cluster: %s | Target: %s", cleanText(rc.Cluster, 64), rc.Target.String()))
		if ev.RunID != "" {
			lines = append(lines, "Run: "+cleanText(ev.RunID, 80))
		}
		if ev.Version != "" {
			lines = append(lines, "Version: "+cleanText(ev.Version, 64))
		}
		if ev.Summary != nil && ev.Summary.Image != "" {
			lines = append(lines, "Image: "+cleanText(ev.Summary.Image, 160))
		}
		if ev.Summary != nil && ev.Summary.BundleDigest != "" {
			lines = append(lines, "BundleDigest: "+cleanText(ev.Summary.BundleDigest, 160))
		}
		if ev.Code != "" {
			lines = append(lines, "Code: "+cleanText(ev.Code, 64))
		}
		lines = append(lines, footer)
		return map[string]any{
			"msg_type": "text",
			"content":  map[string]any{"text": strings.Join(lines, "\n")},
		}
	}

	// Default: "release-card" Feishu interactive card
	var md []string
	md = append(md, "**"+escLark(banner, 200)+"**")
	md = append(md, fmt.Sprintf("**Cluster:** %s  |  **Target:** `%s`", escLark(rc.Cluster, 64), escLark(rc.Target.String(), 128)))
	md = append(md, fmt.Sprintf("**Event:** `%s`  |  **Status:** %s", escLark(ev.Type, 64), escLark(cmp.Or(ev.Status, "-"), 48)))
	if ev.RunID != "" {
		line := fmt.Sprintf("**Run ID:** `%s`", escLark(ev.RunID, 80))
		if ev.ExternalTaskID != "" {
			line += fmt.Sprintf("  |  **Task:** `%s`", escLark(ev.ExternalTaskID, 128))
		}
		md = append(md, line)
	}
	if ev.Version != "" {
		md = append(md, fmt.Sprintf("**Version:** `%s`", escLark(ev.Version, 64)))
	}
	if ev.Summary != nil {
		s := ev.Summary
		if s.TrafficPercent != nil {
			md = append(md, fmt.Sprintf("**Traffic:** %d%%", *s.TrafficPercent))
		}
		if s.Resource != "" {
			md = append(md, fmt.Sprintf("**Resource:** `%s`", escLark(s.Resource, 128)))
		}
		if s.Image != "" {
			md = append(md, fmt.Sprintf("**Image:** `%s`", escLark(s.Image, 160)))
		}
		if s.BundleVersion != "" {
			md = append(md, fmt.Sprintf("**Bundle Version:** `%s`", escLark(s.BundleVersion, 64)))
		}
		if s.BundleDigest != "" {
			md = append(md, fmt.Sprintf("**Bundle Digest:** `%s`", escLark(s.BundleDigest, 160)))
		}
		if s.DataCompatibility != "" {
			md = append(md, fmt.Sprintf("**DataCompatibility:** `%s`", escLark(s.DataCompatibility, 32)))
		}
		if s.Template != "" {
			md = append(md, fmt.Sprintf("**Template:** `%s`", escLark(s.Template, 64)))
		}
		if s.SourceRunID != "" {
			md = append(md, fmt.Sprintf("**Source Run:** `%s`", escLark(s.SourceRunID, 80)))
		}
	}
	if ev.StepID != "" {
		stepLine := fmt.Sprintf("**Step:** `%s`", escLark(ev.StepID, 64))
		if ev.Deadline != nil {
			stepLine += fmt.Sprintf("  |  **Deadline:** %s", ev.Deadline.UTC().Format(time.RFC3339))
		}
		md = append(md, stepLine)
	}
	if ev.Code != "" {
		md = append(md, fmt.Sprintf("**Code:** `%s`", escLark(ev.Code, 64)))
	}
	return map[string]any{
		"msg_type": "interactive",
		"card": map[string]any{
			"config": map[string]any{"wide_screen_mode": true},
			"header": map[string]any{
				"template": cardHeaderColor(ev),
				"title":    map[string]any{"tag": "plain_text", "content": title},
			},
			"elements": []any{
				map[string]any{"tag": "div", "text": map[string]any{"tag": "lark_md", "content": strings.Join(md, "\n")}},
				map[string]any{"tag": "note", "elements": []any{map[string]any{"tag": "plain_text", "content": footer}}},
			},
		},
	}
}

// ---------- FeishuSink ----------

func (s *FeishuSink) Type() string { return "feishu" }
func (s *FeishuSink) ValidateURL(u *url.URL, creds ResolvedCreds) error {
	if u == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
		return errors.New("invalid_url")
	}
	if u.EscapedPath() != u.Path || !strings.HasPrefix(u.Path, FeishuPathPrefix) {
		return errors.New("invalid_feishu_path")
	}
	tok := strings.TrimPrefix(u.Path, FeishuPathPrefix)
	if tok == "" || tok == "." || tok == ".." || strings.ContainsAny(tok, `/\%`) {
		return errors.New("invalid_feishu_path")
	}
	if creds.SigningSecret == "" && !creds.AllowUnsigned {
		return errors.New("feishu_signing_required")
	}
	host := u.Hostname()
	if hostMatchesList(host, DefaultFeishuHosts) {
		return nil
	}
	if hostMatchesList(host, s.Egress.AllowedHosts) && creds.CAPEM != "" {
		return nil
	}
	return errors.New("feishu_host_not_allowed")
}
func (s *FeishuSink) Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult {
	u, err := url.Parse(creds.URL)
	if err != nil || s.ValidateURL(u, creds) != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	allowPrivate := !hostMatchesList(u.Hostname(), DefaultFeishuHosts) && hostMatchesList(u.Hostname(), s.Egress.AllowedHosts) && creds.CAPEM != ""
	client, cerr := buildNotificationClient(s.Egress, creds, allowPrivate, u.Hostname(), rc.TimeoutSeconds)
	if cerr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	rc.Event.Hook, rc.Event.Routes = "", nil
	if rc.Now.IsZero() && s.Now != nil {
		rc.Now = s.Now()
	}
	payload := renderFeishuPayload(rc)
	if creds.SigningSecret != "" {
		nowFn := s.Now
		if nowFn == nil {
			nowFn = time.Now
		}
		ts := strconv.FormatInt(nowFn().UTC().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(ts+"\n"+creds.SigningSecret))
		payload["timestamp"] = ts
		payload["sign"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	}
	data, merr := json.Marshal(payload)
	if merr != nil {
		return DeliveryResult{FailureCode: "EncodeFailed", Retryable: false}
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, creds.URL, bytes.NewReader(data))
	if rerr != nil {
		return DeliveryResult{FailureCode: "RequestFailed", Retryable: false}
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {rc.Event.ID}}
	req.GetBody = nil
	resp, derr := client.Do(req)
	if derr != nil {
		return DeliveryResult{FailureCode: "TransportError", Retryable: true}
	}
	defer resp.Body.Close()
	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBody+1))
	if resp.StatusCode/100 != 2 {
		return DeliveryResult{FailureCode: fmt.Sprintf("HTTP_%d", resp.StatusCode), Retryable: true}
	}
	if rerr != nil || len(raw) > MaxResponseBody {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	var body struct {
		Code       *int `json:"code"`
		StatusCode *int `json:"StatusCode"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || (body.Code == nil && body.StatusCode == nil) {
		return DeliveryResult{FailureCode: "INVALID_BOT_RESPONSE", Retryable: true}
	}
	if body.Code != nil && *body.Code != 0 {
		return DeliveryResult{FailureCode: fmt.Sprintf("FEISHU_CODE_%d", *body.Code), Retryable: true}
	}
	if body.StatusCode != nil && *body.StatusCode != 0 {
		return DeliveryResult{FailureCode: fmt.Sprintf("FEISHU_CODE_%d", *body.StatusCode), Retryable: true}
	}
	return DeliveryResult{}
}

// ---------- WebhookSink ----------

func (s *WebhookSink) Type() string { return "webhook" }
func (s *WebhookSink) ValidateURL(u *url.URL, creds ResolvedCreds) error {
	if u == nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("invalid_url")
	}
	if len(s.Egress.AllowedHosts) > 0 && !hostMatchesList(u.Hostname(), s.Egress.AllowedHosts) {
		return errors.New("webhook_host_not_allowed")
	}
	return nil
}
func renderWebhookPayload(rc RenderContext) map[string]any {
	var payload map[string]any
	if rc.Template == "summary" {
		badge, banner := eventVerificationBanner(rc.Event)
		payload = map[string]any{
			"schemaVersion":     "v1",
			"cluster":           rc.Cluster,
			"target":            rc.Target,
			"eventId":           rc.Event.ID,
			"eventType":         rc.Event.Type,
			"at":                rc.Event.At,
			"runId":             rc.Event.RunID,
			"version":           rc.Event.Version,
			"status":            rc.Event.Status,
			"code":              rc.Event.Code,
			"verificationBadge": badge,
			"headline":          banner,
			"summary":           rc.Event.Summary,
			"policy":            map[string]string{"name": rc.Policy, "destination": rc.Destination},
		}
	} else {
		payload = map[string]any{
			"schemaVersion": "v1",
			"cluster":       rc.Cluster,
			"target":        rc.Target,
			"event":         rc.Event,
			"policy":        map[string]string{"name": rc.Policy, "destination": rc.Destination},
		}
	}
	if isDualPanelEvent(rc) || rc.GroundTruth != nil || rc.AIAssessment != nil {
		dp := buildDualPanelData(rc)
		payload["panels"] = map[string]any{
			"controlPlaneGroundTruth": dp.GroundTruth,
			"aiAgentAssessment":       dp.AIAssessment,
		}
	}
	return payload
}
func (s *WebhookSink) Deliver(ctx context.Context, creds ResolvedCreds, rc RenderContext) DeliveryResult {
	u, err := url.Parse(creds.URL)
	if err != nil || s.ValidateURL(u, creds) != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	sigHdr := cmp.Or(strings.TrimSpace(creds.SignatureHeader), "X-Agentcd-Signature-256")
	tsHdr := cmp.Or(strings.TrimSpace(creds.TimestampHeader), "X-Agentcd-Timestamp")
	if !validWebhookHeaderName(sigHdr) || !validWebhookHeaderName(tsHdr) || strings.EqualFold(sigHdr, tsHdr) {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	customHdrs, herr := validateCustomHeaders(creds.CustomHeaders, sigHdr, tsHdr)
	if herr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	allowPrivate := creds.CAPEM != ""
	client, cerr := buildNotificationClient(s.Egress, creds, allowPrivate, u.Hostname(), rc.TimeoutSeconds)
	if cerr != nil {
		return DeliveryResult{FailureCode: "RouteUnavailable", Retryable: false}
	}
	rc.Event.Hook, rc.Event.Routes = "", nil
	if rc.Now.IsZero() && s.Now != nil {
		rc.Now = s.Now()
	}
	payload := renderWebhookPayload(rc)
	data, merr := json.Marshal(payload)
	if merr != nil {
		return DeliveryResult{FailureCode: "EncodeFailed", Retryable: false}
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, creds.URL, bytes.NewReader(data))
	if rerr != nil {
		return DeliveryResult{FailureCode: "RequestFailed", Retryable: false}
	}
	req.Header = http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {rc.Event.ID}}
	req.GetBody = nil
	for _, key := range slices.Sorted(maps.Keys(customHdrs)) {
		req.Header.Set(key, customHdrs[key])
	}
	if creds.Token != "" {
		req.Header.Set("Authorization", "Bearer "+creds.Token)
	}
	if creds.SigningSecret != "" {
		nowFn := s.Now
		if nowFn == nil {
			nowFn = time.Now
		}
		ts := strconv.FormatInt(nowFn().UTC().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(creds.SigningSecret))
		mac.Write([]byte(ts))
		mac.Write([]byte("."))
		mac.Write(data)
		req.Header.Set(tsHdr, ts)
		req.Header.Set(sigHdr, "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	resp, derr := client.Do(req)
	if derr != nil {
		return DeliveryResult{FailureCode: "TransportError", Retryable: true}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, MaxResponseBody))
	if resp.StatusCode/100 != 2 {
		return DeliveryResult{FailureCode: fmt.Sprintf("HTTP_%d", resp.StatusCode), Retryable: true}
	}
	return DeliveryResult{}
}
