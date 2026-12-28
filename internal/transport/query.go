package transport

import (
	"net/http"
	"net/url"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func query(r *http.Request, allowed ...string) (url.Values, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, v.Err(400, "INVALID_ARGUMENT", "malformed query string")
	}
	for key, values := range q {
		if !slices.Contains(allowed, key) || len(values) != 1 {
			return nil, v.Err(400, "INVALID_ARGUMENT", "unexpected or repeated query parameter %s", key)
		}
	}
	return q, nil
}
func number(q url.Values, name string) (int, error) {
	if !q.Has(name) {
		return 0, nil
	}
	return contract.Number(name, q.Get(name))
}

type readParams struct {
	url.Values
	limit int
	wait  time.Duration
}

func readQuery(r *http.Request, allowed []string) (readParams, error) {
	q, err := query(r, allowed...)
	if err != nil {
		return readParams{}, err
	}
	limit, err := number(q, "limit")
	if err != nil {
		return readParams{}, err
	}
	wait, err := number(q, "waitSeconds")
	if err != nil {
		return readParams{}, err
	}
	return readParams{Values: q, limit: limit, wait: time.Duration(wait) * time.Second}, nil
}

func (q readParams) target() *v.Target {
	if !q.Has("namespace") && !q.Has("app") {
		return nil
	}
	return &v.Target{Namespace: q.Get("namespace"), App: q.Get("app")}
}

func (s *Server) read(op contract.Operation) endpoint {
	allowed := op.QueryFields()
	return func(r *http.Request, who string) (any, error) {
		ctx := r.Context()
		engine := s.Engine
		target := v.Target{Namespace: r.PathValue("namespace"), App: r.PathValue("app")}
		runID := r.PathValue("runId")
		// These two lookups have always used only the path, ignoring the query.
		switch op.Name {
		case "run_revision":
			n, err := contract.Number("revision", r.PathValue("revision"))
			if err != nil {
				return nil, err
			}
			return engine.Revision(ctx, who, runID, n)
		case "target_get":
			return engine.Target(ctx, who, target)
		}
		q, err := readQuery(r, allowed)
		if err != nil {
			return nil, err
		}
		after, view := q.Get("after"), q.Get("view")
		switch op.Name {
		case "identity_get":
			return s.identity(r, who, q)
		case "agent_inbox":
			return s.inbox(r, who, q)
		case "app_list":
			return engine.Applications(ctx, who, after, q.limit)
		case "approval_get":
			return engine.Approval(ctx, who, target)
		case "app_inspect":
			return engine.ApplicationView(ctx, who, target, view)
		case "retention_status":
			return engine.RetentionStatus(ctx, who, target)
		case "archive_list":
			return engine.Archives(ctx, who, target, q.Get("category"), after, q.limit)
		case "rollback_readiness":
			return engine.RollbackReadiness(ctx, who, target, q.Get("releaseVersion"))
		case "release_plan":
			return engine.ReleasePlan(ctx, who, target, q.Get("releaseVersion"))
		case "webhook_status":
			return engine.WebhookStatus(ctx, who, target, after, q.limit, q.Get("lane"))
		case "artifact_list":
			return engine.Artifacts(ctx, who, target, after, q.limit)
		case "release_history":
			return engine.ReleaseHistory(ctx, who, target, after, q.limit)
		case "request_get":
			return engine.Request(ctx, who, r.PathValue("requestId"))
		case "run_context":
			return engine.WaitContext(ctx, who, runID, view, q.Get("cursor"), q.wait, q.Get("until"))
		case "run_watch":
			return engine.Watch(ctx, who, runID, q.Get("cursor"), q.wait, q.Get("until"))
		case "run_list", "request_list":
			kind := store.Runs
			if op.Name == "request_list" {
				kind = store.Requests
			}
			filter := q.target()
			if filter != nil {
				if err := workflow.Target(*filter); err != nil {
					return nil, err
				}
			}
			return engine.ListByTask(ctx, who, kind, after, q.limit, filter, view, q.Get("externalTaskId"))
		default:
			return nil, v.Err(404, "NOT_FOUND", "unknown endpoint")
		}
	}
}

func (s *Server) identity(r *http.Request, who string, q readParams) (any, error) {
	info := contract.Identity{Subject: who, Cluster: s.Cluster, RequestIDTag: s.Engine.RequestIDTag()}
	if q.Has("view") {
		if q.Get("view") != "permissions" {
			return nil, v.Err(400, "INVALID_ARGUMENT", "unknown identity view")
		}
		grants, err := policy.DiscoveryGrants(r.Context(), s.Engine.Policy, who)
		if err != nil {
			return nil, err
		}
		info.Extensions = contract.EligibleTools(grants)
	}
	return info, nil
}

func (s *Server) inbox(r *http.Request, who string, q readParams) (any, error) {
	ctx := r.Context()
	t, after, subscription := q.target(), q.Get("after"), q.Get("subscription")
	switch q.Get("view") {
	case "actionable":
		if q.Has("subscription") {
			return nil, v.Err(400, "INVALID_ARGUMENT", "actionable work does not use a subscription")
		}
		return s.Engine.Actionable(ctx, who, t, after, q.limit, q.wait)
	case "events", "":
		if t != nil {
			return s.Engine.TargetInbox(ctx, who, *t, subscription, after, q.limit, q.wait)
		}
		return s.Engine.Inbox(ctx, who, subscription, after, q.limit, q.wait)
	case "pending":
		if !q.Has("subscription") && !q.Has("waitSeconds") {
			return s.Engine.Pending(ctx, who, t, after, q.limit)
		}
	}
	return nil, v.Err(400, "INVALID_ARGUMENT", "choose events, actionable, or pending without subscription or wait")
}
