package controller

import (
	"context"
	"errors"
	"log/slog"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

func (e *Engine) Submit(ctx context.Context, who, id string, c v.Command) (out v.Response, failure error) {
	ctx, finished := e.Telemetry.Command(ctx, c.Kind)
	defer func() { finished(out, failure) }()
	var empty v.Response
	if who == "" {
		return empty, v.Err(401, "UNAUTHENTICATED", "authenticated identity required")
	}
	if !e.Ready.Load() {
		return empty, v.Err(503, "RECOVERING", "service is recovering")
	}
	if id == "" {
		return empty, v.Err(400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required")
	}
	if v.Size(c) > v.MaxCommand {
		return empty, v.Err(413, "COMMAND_TOO_LARGE", "command exceeds %d bytes", v.MaxCommand)
	}
	name := v.RequestName(who, id)
	digest := v.Digest(c)
	proof, proofErr := e.artifactProof(ctx, who, name, c)
	e.mu.Lock()
	defer e.mu.Unlock()
	row, err := e.DB.Get(ctx, store.Requests, name)
	if err == nil {
		return e.replay(ctx, who, row, digest)
	}
	if !errors.Is(err, store.NotFound) {
		return empty, err
	}
	now := e.now()
	expires, err := e.validNewID(ctx, id, now)
	if err != nil {
		return empty, err
	}
	req := v.Request{ExternalTaskID: c.Input.ExternalTaskID, ArtifactProof: proof, TraceParent: e.Telemetry.Parent(ctx), ID: id, Subject: who, Digest: digest, Command: c, Received: now, Expires: expires, RunID: c.Input.RunID}
	if err = e.preflight(ctx, &req); err != nil {
		return empty, err
	}
	if proofErr != nil {
		return empty, proofErr
	}
	// Keep the deterministic key queued even if the API server persisted the
	// object but the response or the caller's connection was lost.
	e.pending[name] = true
	e.notify()
	row, err = e.DB.Create(ctx, store.Requests, name, req)
	if errors.Is(err, store.Conflict) {
		row, err = e.DB.Get(ctx, store.Requests, name)
		if err != nil {
			return empty, err
		}
		return e.replay(ctx, who, row, digest)
	}
	if err != nil {
		return empty, err
	}
	slog.Info("request recorded", "request", id, "run", req.RunID, "kind", c.Kind, "target", req.Target.String())
	state, err := e.process(ctx, row)
	if err != nil {
		return empty, err
	}
	auth, _ := policy.Snapshot(ctx, e.Policy)
	return e.requestResult(ctx, auth, req, state, false)
}
func (e *Engine) replay(ctx context.Context, who string, row store.Record, digest string) (v.Response, error) {
	var req v.Request
	var state v.RequestState
	if err := row.Decode(&req, &state); err != nil {
		return v.Response{}, err
	}
	if who != req.Subject {
		return v.Response{}, store.NotFound
	}
	auth, err := e.readAccess(ctx, who, req.Target)
	if err != nil {
		return v.Response{}, err
	}
	if digest != "" && req.Digest != digest {
		return v.Response{}, v.Err(409, "REQUEST_ID_CONFLICT", "the request ID already identifies different input")
	}
	if state.State == "" || state.State == "Pending" {
		state.State = "Pending"
		e.pending[row.Name] = true
		e.notify()
	}
	if state.Error != nil {
		return v.Response{}, state.Error
	}
	return e.requestResult(ctx, auth, req, state, true)
}
func (e *Engine) Request(ctx context.Context, who, id string) (v.Response, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	row, err := e.DB.Get(ctx, store.Requests, v.RequestName(who, id))
	if errors.Is(err, store.NotFound) {
		if _, fault := e.validNewID(ctx, id, e.now()); fault != nil {
			return v.Response{}, fault
		}
	}
	if err != nil {
		return v.Response{}, err
	}
	return e.replay(ctx, who, row, "")
}
func (e *Engine) requestResult(ctx context.Context, auth policy.Access, req v.Request, s v.RequestState, replayed bool) (v.Response, error) {
	out := v.Response{ExternalTaskID: req.ExternalTaskID, RequestID: req.ID, Expires: &req.Expires, RunID: req.RunID, Replayed: replayed, CommandState: s.State, OperationID: s.OperationID, Next: []string{"request_get"}}
	r, err := e.runAt(ctx, req.Target, req.RunID)
	if errors.Is(err, store.NotFound) && s.State == "Pending" {
		return out, nil
	}
	if err != nil {
		return out, err
	}
	e.describe(ctx, auth, req.Subject, r, &out)
	return out, nil
}
