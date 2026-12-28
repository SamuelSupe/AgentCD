package notification

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/workflow"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coretyped "k8s.io/client-go/kubernetes/typed/core/v1"
)

func warningEvents(events coretyped.EventInterface, namespace string) func(context.Context, Notice, string) string {
	return func(ctx context.Context, n Notice, uid string) string {
		at := metav1.NewTime(n.At)
		event := &core.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: n.RunID + ".circuit", Namespace: namespace},
			InvolvedObject: core.ObjectReference{APIVersion: v.Group + "/" + v.Version, Kind: "WorkflowRun", Namespace: namespace, Name: n.RunID, UID: types.UID(uid)},
			Source:         core.EventSource{Component: "agentcd"}, Type: core.EventTypeWarning, Reason: "ReleaseCircuitOpened",
			Message:        fmt.Sprintf("%s %s at %s. Policy action %s. Inspect run %s.", n.Target.String(), n.Code, n.StepID, n.Action, n.RunID),
			FirstTimestamp: at, LastTimestamp: at, Count: 1,
		}
		_, err := events.Create(ctx, event, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			var existing *core.Event
			existing, err = events.Get(ctx, event.Name, metav1.GetOptions{})
			if err == nil && (existing.InvolvedObject != event.InvolvedObject || existing.Reason != event.Reason || existing.Message != event.Message || existing.Type != event.Type) {
				return "EventConflict"
			}
		}
		if err != nil {
			return string(apierrors.ReasonForError(err))
		}
		return ""
	}
}

type Webhook struct {
	attempts, maxPending int
	targets              []v.Target
	types                []string
	url, token, route    string
	client               *http.Client
}

func (w *Webhook) Route() string {
	if w == nil {
		return ""
	}
	return w.route
}

// Read once from the administrator's mounted Secret. The service image has
// no ambient root store. No endpoint, credential or response body is logged.
func LoadEventWebhook(path string) (*Webhook, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c struct {
		Attempts   *int       `json:"maxAttempts"`
		MaxPending *int       `json:"maxPendingSeconds"`
		Targets    []v.Target `json:"targets"`
		Types      []string   `json:"eventTypes"`
		URL        string     `json:"url"`
		Token      string     `json:"token"`
		CA         string     `json:"caPEM"`
	}
	if contract.Strict(data, &c) != nil {
		return nil, errors.New("invalid webhook JSON")
	}
	var attempts, maxPending int
	if c.Attempts != nil {
		if *c.Attempts < 1 || *c.Attempts > 32 {
			return nil, errors.New("event webhook maxAttempts must be between 1 and 32 or omitted")
		}
		attempts = *c.Attempts
	}
	if c.MaxPending != nil {
		if *c.MaxPending < 5 || *c.MaxPending > 86400 {
			return nil, errors.New("event webhook maxPendingSeconds must be between 5 and 86400 or omitted")
		}
		maxPending = *c.MaxPending
	}
	if len(c.Targets) == 0 || len(c.Targets) > 1024 {
		return nil, errors.New("event webhook requires explicit targets")
	}
	for _, target := range c.Targets {
		if workflow.Target(target) != nil {
			return nil, errors.New("invalid event webhook target")
		}
	}
	for _, kind := range c.Types {
		if !slices.Contains(v.EventTypes, kind) {
			return nil, errors.New("invalid event webhook type")
		}
	}
	u, err := url.Parse(c.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || strings.ContainsAny(c.Token, "\r\n") {
		return nil, errors.New("invalid HTTPS webhook configuration")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(c.CA)) {
		return nil, errors.New("webhook requires a PEM trust bundle")
	}
	client := &http.Client{
		Timeout:       3 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Webhook{attempts: attempts, maxPending: maxPending, targets: c.Targets, types: c.Types, url: c.URL, token: c.Token, route: v.Hash(c.URL), client: client}, nil
}

func (w *Webhook) MaxAttempts() int {
	if w == nil {
		return 0
	}
	return w.attempts
}

func (w *Webhook) MaxPendingSeconds() int {
	if w == nil {
		return 0
	}
	return w.maxPending
}

func (w *Webhook) Matches(t v.Target, kind string) bool {
	return w != nil && slices.Contains(w.targets, t) && (len(w.types) == 0 || slices.Contains(w.types, kind))
}

func (w *Webhook) DeliverEvent(ctx context.Context, cluster string, t v.Target, event v.DeliveryEvent) string {
	if !w.Matches(t, event.Type) || w.route != event.Hook {
		return "RouteUnavailable"
	}
	event.Hook = ""
	return w.send(ctx, event.ID, map[string]any{"cluster": cluster, "target": t, "event": event})
}

func (w *Webhook) send(ctx context.Context, id string, value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "EncodeFailed"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(data))
	if err != nil {
		return "RequestFailed"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", id)
	// Only the durable queue may retry. A rewindable body lets net/http
	// repeat a keyed POST without charging an attempt or waiting for backoff.
	req.GetBody = nil
	if w.token != "" {
		req.Header.Set("Authorization", "Bearer "+w.token)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return "TransportError"
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return fmt.Sprintf("HTTP_%d", resp.StatusCode)
	}
	return ""
}
