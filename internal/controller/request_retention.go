package controller

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

const maxIDSkew = 5 * time.Minute

// The old server may have admitted an ID from a fast client before the
// disaster. Distinguish fresh IDs in that overlapping time range without
// delaying a new approval for five minutes. The tag is not a credential.
func (e *Engine) tagAt(ts time.Time) string {
	if e.RestoreFloor.IsZero() || ts.After(e.RestoreFloor.Add(maxIDSkew)) {
		return ""
	}
	return "dr" + v.Hash(e.RestoreFloor.UTC().Format(time.RFC3339Nano))[:24] + "-"
}

func (e *Engine) RequestIDTag() string {
	if e.RestoreFloor.IsZero() {
		return ""
	}
	return e.tagAt(e.now().Truncate(time.Second))
}

var keyPattern = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$`)

func requestTime(id string, now time.Time) (time.Time, error) {
	if id == "" {
		return time.Time{}, v.Err(400, "REQUEST_ID_REQUIRED", "Idempotency-Key is required")
	}
	if !keyPattern.MatchString(id) {
		return time.Time{}, v.Err(400, "REQUEST_ID_INVALID", "expected UTC timestamp and unique suffix, e.g. 20261226T073000Z-orders-01")
	}
	ts, err := time.Parse(v.TimeLayout, id[:len(v.TimeLayout)])
	if err != nil || ts.After(now.Add(maxIDSkew)) {
		return time.Time{}, v.Err(400, "REQUEST_ID_INVALID", "invalid timestamp or more than five minutes in the future")
	}
	return ts, nil
}

func (e *Engine) cutoff(ctx context.Context) (time.Time, error) {
	rec, err := e.DB.Get(ctx, store.Targets, watermark)
	if errors.Is(err, store.NotFound) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	var state v.TargetState
	if err = rec.Decode(nil, &state); err != nil {
		return time.Time{}, err
	}
	if state.Cutoff == nil {
		return time.Time{}, nil
	}
	return *state.Cutoff, nil
}
func (e *Engine) validNewID(ctx context.Context, id string, now time.Time) (time.Time, error) {
	ts, err := requestTime(id, now)
	if err != nil {
		return ts, err
	}
	cutoff, err := e.cutoff(ctx)
	if err != nil {
		return ts, err
	}
	expires := ts.Add(e.Retention)
	if !expires.After(now) || !ts.After(cutoff) || !strings.HasPrefix(id[len(v.TimeLayout)+1:], e.tagAt(ts)) {
		return ts, v.Err(410, "REQUEST_ID_EXPIRED", "request ID expired, inspect existing runs and do not issue a replacement automatically")
	}
	return expires, nil
}

func (e *Engine) advanceCutoff(ctx context.Context, now time.Time) (time.Time, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	cutoff := now.Add(-e.Retention)
	// A snapshot has no receipts for requests admitted between its capture
	// and the disaster. Never treat those identifiers as new commands.
	if e.RestoreFloor.After(cutoff) {
		cutoff = e.RestoreFloor
	}
	mark, err := store.Ensure(ctx, e.DB, store.Targets, watermark, v.Target{Namespace: "agentcd", App: "retention"})
	if err != nil {
		return time.Time{}, err
	}
	var current v.TargetState
	if err = mark.Decode(nil, &current); err != nil {
		return time.Time{}, err
	}
	advanceRestore := !e.RestoreFloor.IsZero() && (current.RestoredAt == nil || current.RestoredAt.Before(e.RestoreFloor))
	if current.Cutoff != nil && !current.Cutoff.Before(cutoff) {
		if !advanceRestore {
			return *current.Cutoff, nil
		}
		cutoff = *current.Cutoff
	}
	if advanceRestore {
		at := e.RestoreFloor
		current.RestoredAt = &at
	}
	current.Cutoff = &cutoff
	_, err = e.DB.Update(ctx, store.Targets, mark, current)
	return cutoff, err
}

func (e *Engine) Collect(ctx context.Context) error {
	now := e.now()
	cutoff, err := e.advanceCutoff(ctx, now)
	if err != nil {
		return err
	}
	// The monotone cutoff must be durable before the first deletion. Hold
	// the dispatch lock only while rechecking one candidate and its receipt.
	return store.Walk(ctx, e.DB, store.Requests, func(row store.Record) error {
		var req struct {
			ID       string    `json:"requestId"`
			RunID    string    `json:"runId"`
			Target   v.Target  `json:"target"`
			Received time.Time `json:"receivedAt"`
			Expires  time.Time `json:"expiresAt"`
		}
		var status v.RequestState
		if err := row.Decode(&req, &status); err != nil {
			return err
		}
		if (status.State != "Applied" && status.State != "Rejected") || req.Expires.After(now) {
			return nil
		}
		// A clock correction cannot invalidate already admitted IDs.
		ts, err := requestTime(req.ID, req.Received)
		if err != nil || ts.After(cutoff) {
			return err
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		_, state, err := e.target(ctx, req.Target, false)
		if err != nil {
			return err
		}
		if state.Pending != nil && state.Pending.Name == row.Name {
			return nil
		}
		if r := state.Run; r != nil && r.ID == req.RunID && (!r.Finished() || len(r.Blockers()) != 0 || r.Control.Mode == v.Draining) {
			return nil
		}
		if err = e.DB.Delete(ctx, store.Requests, row); errors.Is(err, store.NotFound) {
			return nil
		}
		return err
	})
}
