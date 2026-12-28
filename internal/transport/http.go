// Package transport exposes the same command engine to agents over HTTP,
// through agentctl and through the local MCP adapter.
package transport

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/controller"
	"agentcd/internal/store"
	authentication "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authtyped "k8s.io/client-go/kubernetes/typed/authentication/v1"
)

type Authenticate func(context.Context, string) (string, error)

func TokenReview(client authtyped.AuthenticationV1Interface, audience string) Authenticate {
	return func(ctx context.Context, token string) (string, error) {
		review, err := client.TokenReviews().Create(ctx, &authentication.TokenReview{Spec: authentication.TokenReviewSpec{
			Token: token, Audiences: []string{audience},
		}}, metav1.CreateOptions{})
		if err != nil {
			return "", v.Err(503, "AUTH_UNAVAILABLE", "identity service unavailable")
		}
		s := review.Status
		if !s.Authenticated || s.User.Username == "" || s.User.Username == "system:anonymous" || !slices.Contains(s.Audiences, audience) {
			return "", v.Err(401, "UNAUTHENTICATED", "invalid or expired credential")
		}
		return s.User.Username, nil
	}
}

type Server struct {
	Engine  *controller.Engine
	Auth    Authenticate
	Cluster string
}
type endpoint func(*http.Request, string) (any, error)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { send(w, 200, map[string]bool{"alive": true}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		ok := s.Engine.Ready.Load()
		status := 200
		if !ok {
			status = 503
		}
		send(w, status, map[string]bool{"ready": ok})
	})
	for _, op := range contract.Operations {
		if op.Method == "LOCAL" {
			continue
		}
		pattern := op.Method + " " + op.Path
		var fn endpoint
		if op.Kind != "" {
			fn = s.command(op)
		} else {
			fn = s.read(op)
		}
		mux.HandleFunc(pattern, s.Engine.Telemetry.Handler(pattern, s.authenticated(fn)))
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
		scheme, token, found := strings.Cut(r.Header.Get("Authorization"), " ")
		if !found || !strings.EqualFold(scheme, "Bearer") || token == "" || len(token) > 16384 {
			failure(w, r, v.Err(401, "UNAUTHENTICATED", "provide an AgentCD audience bearer token"))
			return
		}
		who, err := s.Auth(r.Context(), token)
		if err != nil {
			failure(w, r, err)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, v.MaxCommand)
		value, err := fn(r, who)
		if err != nil {
			failure(w, r, err)
			return
		}
		status := http.StatusOK
		if reply, ok := value.(v.Response); ok {
			value = s.Engine.CompactReceipt(reply)
			if r.Method != http.MethodGet {
				if !reply.Replayed {
					status = http.StatusAccepted
				}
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
		if args.RequestID != "" {
			return nil, v.Err(400, "INVALID_ARGUMENT", "use Idempotency-Key for requestId")
		}
		if id := r.PathValue("runId"); id != "" {
			if args.RunID != "" && args.RunID != id {
				return nil, v.Err(400, "RUN_MISMATCH", "body and path run IDs differ")
			}
			args.RunID = id
		}
		if err = op.Validate(args); err != nil {
			return nil, err
		}
		keys := r.Header.Values("Idempotency-Key")
		if op.Preview(args) {
			if len(keys) != 0 {
				return nil, v.Err(400, "INVALID_ARGUMENT", "omit Idempotency-Key for read-only previews")
			}
			if op.Kind == "adopt" {
				return s.Engine.AdoptionPlan(r.Context(), who, *args.Target, args.ReleaseVersion)
			}
			return s.Engine.Inspect(r.Context(), who, *args.Target)
		}
		if len(keys) != 1 || keys[0] == "" {
			return nil, v.Err(400, "REQUEST_ID_REQUIRED", "supply one Idempotency-Key")
		}
		return s.Engine.Submit(r.Context(), who, keys[0], op.Command(args))
	}
}

func failure(w http.ResponseWriter, r *http.Request, err error) {
	var fault *v.Error
	switch {
	case errors.As(err, &fault):
		copy := *fault
		fault = &copy
	case errors.Is(err, store.NotFound):
		fault = v.Err(404, "NOT_FOUND", "record does not exist")
	case errors.Is(err, store.Conflict):
		fault = v.Err(503, "CONCURRENT_UPDATE", "state changed concurrently, retry using the same request ID")
	default:
		slog.Warn("backend request failed", "method", r.Method, "route", r.Pattern, "category", http.StatusText(503))
		fault = v.Err(503, "UNAVAILABLE", "service temporarily unavailable, query with the original ID")
	}
	id := r.Header.Get("Idempotency-Key")
	if id == "" {
		id = r.PathValue("requestId")
	}
	if len(id) <= 128 && fault.RequestID == "" {
		fault.RequestID = id
	}
	if fault.Status == 401 {
		w.Header().Set("WWW-Authenticate", `Bearer realm="agentcd"`)
	}
	send(w, fault.Status, map[string]any{"error": fault})
}
func send(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
