// Package transport exposes the same command engine to agents over HTTP,
// through agentctl and through the local MCP adapter.
package transport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/controller"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	authentication "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authtyped "k8s.io/client-go/kubernetes/typed/authentication/v1"
)

const peerCacheTTL = 250 * time.Millisecond

type (
	Authenticate func(context.Context, string) (string, error)
	Leadership   interface {
		Active() bool
		Peer(context.Context) string
	}
	Server struct {
		Engine  *controller.Engine
		Auth    Authenticate
		Cluster string
	}
	endpoint func(*http.Request, string) (any, error)
)

func TokenReview(client authtyped.AuthenticationV1Interface, audience string) Authenticate {
	return func(ctx context.Context, token string) (string, error) {
		review, err := client.TokenReviews().Create(ctx, &authentication.TokenReview{Spec: authentication.TokenReviewSpec{Token: token, Audiences: []string{audience}}}, metav1.CreateOptions{})
		if err != nil {
			return "", v.Err(503, "AUTH_UNAVAILABLE", "identity service unavailable")
		}
		if s := review.Status; !s.Authenticated || s.User.Username == "" || s.User.Username == "system:anonymous" || !slices.Contains(s.Audiences, audience) {
			return "", v.Err(401, "UNAUTHENTICATED", "invalid or expired credential")
		}
		return review.Status.User.Username, nil
	}
}
func PeerTransport(leaf *x509.Certificate, name string) (*http.Transport, error) {
	if leaf == nil || leaf.VerifyHostname(name) != nil {
		return nil, errors.New("controller TLS certificate must cover " + name)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, ServerName: name, RootCAs: roots, VerifyConnection: func(s tls.ConnectionState) error {
			if !bytes.Equal(leaf.Raw, s.PeerCertificates[0].Raw) {
				return errors.New("peer serving certificate mismatch")
			}
			return nil
		}},
		DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, TLSHandshakeTimeout: 3 * time.Second,
		IdleConnTimeout: 60 * time.Second, MaxIdleConnsPerHost: 16, ResponseHeaderTimeout: 55 * time.Second,
	}, nil
}
func bearerToken(r *http.Request) (string, bool) {
	scheme, tok, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	return tok, ok && strings.EqualFold(scheme, "Bearer") && tok != "" && len(tok) <= 16384
}
func (s *Server) HA(standby context.Context, term Leadership, peers http.RoundTripper, port string) http.Handler {
	local, hop := s.Handler(), "X-Agentcd-Relayed"
	var peer struct {
		sync.Mutex
		host string
		exp  time.Time
	}
	clearPeer := func() { peer.Lock(); peer.host, peer.exp = "", time.Time{}; peer.Unlock() }
	unavail := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		failure(w, r, v.Err(503, "RECOVERING", "leader unavailable, retry with the original request ID"))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active := term.Active()
		switch {
		case r.URL.Path == "/healthz" || active && r.URL.Path != "/leaderz":
			local.ServeHTTP(w, r)
			return
		case r.URL.Path == "/leaderz":
			if !active || !s.Engine.Ready.Load() {
				unavail(w, r)
			} else {
				send(w, 200, map[string]bool{"leader": true})
			}
			return
		case r.URL.Path != "/readyz": // SEC-04: reject unauthenticated traffic before Lease Peer lookup
			if _, ok := bearerToken(r); !ok {
				failure(w, r, v.Err(401, "UNAUTHENTICATED", "provide an AgentCD audience bearer token"))
				return
			}
		}
		host := ""
		if standby.Err() == nil && peers != nil && len(r.Header.Values(hop)) == 0 {
			peer.Lock()
			if host = peer.host; host == "" || !time.Now().Before(peer.exp) {
				peer.Unlock()
				host = term.Peer(r.Context())
				peer.Lock()
				if peer.host = host; host != "" {
					peer.exp = time.Now().Add(peerCacheTTL)
				}
			}
			peer.Unlock()
		}
		if host == "" {
			unavail(w, r)
			return
		}
		dest := &url.URL{Scheme: "https", Host: net.JoinHostPort(host, port)}
		if r.URL.Path == "/readyz" {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, dest.String()+"/leaderz", nil)
			resp, err := peers.RoundTrip(req)
			ok := err == nil && resp.StatusCode == 200
			if err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
			}
			if !ok {
				clearPeer()
				unavail(w, r)
			} else {
				send(w, 200, map[string]bool{"ready": true})
			}
			return
		}
		relay, cancel := context.WithCancel(r.Context())
		defer cancel()
		defer context.AfterFunc(standby, cancel)()
		(&httputil.ReverseProxy{
			Transport:    peers,
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) { clearPeer(); unavail(w, r) },
			Rewrite: func(p *httputil.ProxyRequest) {
				p.SetURL(dest)
				p.Out = p.Out.WithContext(relay)
				p.Out.URL.RawQuery = p.In.URL.RawQuery
				p.Out.Header.Set(hop, "1")
			},
		}).ServeHTTP(w, r)
	})
}
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { send(w, 200, map[string]bool{"alive": true}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok := s.Engine.Ready.Load()
		send(w, map[bool]int{false: 503, true: 200}[ok], map[string]bool{"ready": ok})
	})
	for _, op := range contract.Operations {
		if op.Method != "LOCAL" {
			pattern, fn := op.Method+" "+op.Path, s.read(op)
			if op.Kind != "" {
				fn = s.command(op)
			}
			mux.HandleFunc(pattern, s.Engine.Telemetry.Handler(pattern, s.authenticated(fn)))
		}
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		failure(w, r, v.Err(404, "NOT_FOUND", "unknown endpoint"))
	})
	return mux
}
func (s *Server) authenticated(fn endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.Engine.Ready.Load() {
			failure(w, r, v.Err(503, "RECOVERING", "service is recovering"))
			return
		}
		tok, ok := bearerToken(r)
		if !ok {
			failure(w, r, v.Err(401, "UNAUTHENTICATED", "provide an AgentCD audience bearer token"))
			return
		}
		who, err := s.Auth(r.Context(), tok)
		var value any
		if err == nil {
			r.Body = http.MaxBytesReader(w, r.Body, v.MaxCommand)
			value, err = fn(r, who)
		}
		if err != nil {
			failure(w, r, err)
			return
		}
		status := http.StatusOK
		if reply, ok := value.(v.Response); ok {
			value = s.Engine.CompactReceipt(reply)
			if r.Method != http.MethodGet {
				status = map[bool]int{false: http.StatusAccepted, true: http.StatusOK}[reply.Replayed]
				w.Header().Set("Location", "/v1/requests/"+reply.RequestID)
			}
		}
		send(w, status, value)
	}
}
func (s *Server) command(op contract.Operation) endpoint {
	return func(r *http.Request, who string) (any, error) {
		var args contract.Args
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, v.Err(413, "COMMAND_TOO_LARGE", "body exceeds %d bytes", v.MaxCommand)
		}
		if err = op.Decode(b, &args); err != nil {
			return nil, err
		}
		if id := r.PathValue("runId"); id != "" {
			if args.RunID != "" && args.RunID != id {
				return nil, v.Err(400, "RUN_MISMATCH", "body and path run IDs differ")
			}
			args.RunID = id
		}
		if args.RequestID != "" {
			return nil, v.Err(400, "INVALID_ARGUMENT", "use Idempotency-Key for requestId")
		}
		if err = op.Validate(args); err != nil {
			return nil, err
		}
		keys := r.Header.Values("Idempotency-Key")
		switch {
		case op.Preview(args) && len(keys) != 0:
			return nil, v.Err(400, "INVALID_ARGUMENT", "omit Idempotency-Key for read-only previews")
		case op.Preview(args) && op.Kind == "adopt":
			return s.Engine.AdoptionPlan(r.Context(), who, *args.Target, args.ReleaseVersion)
		case op.Preview(args):
			return s.Engine.Inspect(r.Context(), who, *args.Target)
		case len(keys) != 1 || keys[0] == "":
			return nil, v.Err(400, "REQUEST_ID_REQUIRED", "supply one Idempotency-Key")
		}
		return s.Engine.Submit(r.Context(), who, keys[0], op.Command(args))
	}
}
func parseReadQuery(r *http.Request, allowed []string) (q url.Values, limit int, wait time.Duration, err error) {
	if r.URL.RawQuery == "" {
		return nil, 0, 0, nil
	}
	if q, err = url.ParseQuery(r.URL.RawQuery); err != nil {
		return nil, 0, 0, v.Err(400, "INVALID_ARGUMENT", "malformed query string")
	}
	for k, vals := range q {
		if !slices.Contains(allowed, k) || len(vals) != 1 {
			return nil, 0, 0, v.Err(400, "INVALID_ARGUMENT", "unexpected or repeated query parameter %s", k)
		}
	}
	if q.Has("limit") {
		limit, err = contract.Number("limit", q.Get("limit"))
	}
	if err == nil && q.Has("waitSeconds") {
		var w int
		if w, err = contract.Number("waitSeconds", q.Get("waitSeconds")); err == nil {
			wait = time.Duration(w) * time.Second
		}
	}
	return q, limit, wait, err
}
func (s *Server) read(op contract.Operation) endpoint {
	allowed := op.QueryFields()
	return func(r *http.Request, who string) (any, error) {
		ctx, e, t, runID := r.Context(), s.Engine, v.Target{Namespace: r.PathValue("namespace"), App: r.PathValue("app")}, r.PathValue("runId")
		switch op.Name {
		case "run_revision":
			if n, err := contract.Number("revision", r.PathValue("revision")); err != nil {
				return nil, err
			} else {
				return e.Revision(ctx, who, runID, n)
			}
		case "target_get":
			return e.Target(ctx, who, t)
		}
		q, limit, wait, err := parseReadQuery(r, allowed)
		if err != nil {
			return nil, err
		}
		after, view := q.Get("after"), q.Get("view")
		var qt *v.Target
		if q.Has("namespace") || q.Has("app") {
			qt = &v.Target{Namespace: q.Get("namespace"), App: q.Get("app")}
		}
		switch op.Name {
		case "run_list", "request_list":
			if qt != nil {
				if err = workflow.Target(*qt); err != nil {
					return nil, err
				}
			}
			return e.ListByTask(ctx, who, map[string]string{"run_list": store.Runs, "request_list": store.Requests}[op.Name], after, limit, qt, view, q.Get("externalTaskId"))
		case "app_list":
			return e.Applications(ctx, who, after, limit)
		case "approval_get":
			return e.Approval(ctx, who, t)
		case "app_inspect":
			return e.ApplicationView(ctx, who, t, view)
		case "retention_status":
			return e.RetentionStatus(ctx, who, t)
		case "archive_list":
			return e.Archives(ctx, who, t, q.Get("category"), after, limit)
		case "rollback_readiness":
			return e.RollbackReadiness(ctx, who, t, q.Get("releaseVersion"))
		case "release_plan":
			return e.ReleasePlan(ctx, who, t, q.Get("releaseVersion"))
		case "webhook_status":
			return e.WebhookStatus(ctx, who, t, after, limit, q.Get("lane"))
		case "artifact_list":
			return e.Artifacts(ctx, who, t, after, limit)
		case "release_history":
			return e.ReleaseHistory(ctx, who, t, after, limit)
		case "request_get":
			return e.Request(ctx, who, r.PathValue("requestId"))
		case "run_context":
			return e.WaitContext(ctx, who, runID, view, q.Get("cursor"), wait, q.Get("until"))
		case "run_watch":
			return e.Watch(ctx, who, runID, q.Get("cursor"), wait, q.Get("until"))
		case "identity_get":
			info := contract.Identity{Subject: who, Cluster: s.Cluster, RequestIDTag: e.RequestIDTag()}
			if !q.Has("view") {
				return info, nil
			}
			if view != "permissions" {
				return nil, v.Err(400, "INVALID_ARGUMENT", "unknown identity view")
			}
			grants, err := policy.DiscoveryGrants(ctx, e.Policy, who)
			if err == nil {
				info.Extensions = contract.EligibleTools(grants)
			}
			return info, err
		case "agent_inbox":
			sub := q.Get("subscription")
			switch {
			case view == "actionable" && !q.Has("subscription"):
				return e.Actionable(ctx, who, qt, after, limit, wait)
			case view == "actionable":
				return nil, v.Err(400, "INVALID_ARGUMENT", "actionable work does not use a subscription")
			case view == "events" || view == "":
				if qt != nil {
					return e.TargetInbox(ctx, who, *qt, sub, after, limit, wait)
				}
				return e.Inbox(ctx, who, sub, after, limit, wait)
			case view == "pending" && !q.Has("subscription") && !q.Has("waitSeconds"):
				return e.Pending(ctx, who, qt, after, limit)
			}
			return nil, v.Err(400, "INVALID_ARGUMENT", "choose events, actionable, or pending without subscription or wait")
		}
		return nil, v.Err(404, "NOT_FOUND", "unknown endpoint")
	}
}
func failure(w http.ResponseWriter, r *http.Request, err error) {
	var fault *v.Error
	switch {
	case errors.As(err, &fault):
		cp := *fault
		fault = &cp
	case errors.Is(err, store.NotFound):
		fault = v.Err(404, "NOT_FOUND", "record does not exist")
	case errors.Is(err, store.Conflict):
		fault = v.Err(503, "CONCURRENT_UPDATE", "state changed concurrently, retry using the same request ID")
	default:
		slog.Warn("backend request failed", "method", r.Method, "route", r.Pattern, "category", http.StatusText(503))
		fault = v.Err(503, "UNAVAILABLE", "service temporarily unavailable, query with the original ID")
	}
	for _, id := range [...]string{r.Header.Get("Idempotency-Key"), r.PathValue("requestId")} {
		if id != "" && len(id) <= 128 && fault.RequestID == "" {
			fault.RequestID = id
		}
	}
	if fault.Status == 401 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="agentcd"`)
	}
	send(w, fault.Status, map[string]any{"error": fault})
}
func send(w http.ResponseWriter, status int, value any) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
