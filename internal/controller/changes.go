package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/store"
)

// The target status is the commit point. Updating a projected receipt alone
// must not advance the cursor or wake a waiter. Attempts are append-only.
func stampChanges(old, r *v.Run) bool {
	if r == nil {
		return false
	}
	if old != nil && old.ID == r.ID {
		if reflect.DeepEqual(old, r) {
			return false
		}
		r.Sequence = old.Sequence + 1
	} else {
		old = nil
		r.Sequence = 1
	}
	for i := range r.Steps {
		if old == nil || len(old.Steps) <= i || !reflect.DeepEqual(old.Steps[i], r.Steps[i]) {
			r.Steps[i].ChangedAt = r.Sequence
		}
	}
	return true
}

type runWatch struct {
	changed chan struct{}
	count   int
}

// Register before reading to cover a commit between the read and select.
// A notification is only a hint. Every response is read and authorized anew.
func (e *Engine) watch(id string) (<-chan struct{}, func()) {
	e.watchMu.Lock()
	defer e.watchMu.Unlock()
	if e.watchers == nil {
		e.watchers = map[string]*runWatch{}
	}
	w := e.watchers[id]
	if w == nil {
		w = &runWatch{changed: make(chan struct{})}
		e.watchers[id] = w
	}
	w.count++
	return w.changed, func() {
		e.watchMu.Lock()
		defer e.watchMu.Unlock()
		w.count--
		if w.count == 0 && e.watchers[id] == w {
			delete(e.watchers, id)
		}
	}
}
func (e *Engine) broadcast(id string) {
	e.watchMu.Lock()
	defer e.watchMu.Unlock()
	if w := e.watchers[id]; w != nil {
		close(w.changed)
		delete(e.watchers, id)
	}
}

func cursor(r *v.Run) string {
	return fmt.Sprintf("%s.%d.%t", r.ID, r.Sequence, r.Archived)
}

func parseCursor(r *v.Run, token string) (int64, error) {
	if token == "" {
		return -1, nil
	}
	parts := strings.Split(token, ".")
	invalid := v.Err(400, "INVALID_CURSOR", "cursor must come from the same run")
	if len(parts) != 3 || parts[0] != r.ID || (parts[2] != "false" && parts[2] != "true") || (parts[2] == "true" && !r.Archived) {
		return 0, invalid
	}
	n, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || n < 0 || n > r.Sequence || strconv.FormatInt(n, 10) != parts[1] {
		return 0, invalid
	}
	if n < r.HistoryFloor {
		return 0, v.Err(410, "CURSOR_EXPIRED", "control history rotated, reload run_context before continuing")
	}
	return n, nil
}

type Delta struct {
	ExternalTaskID string             `json:"externalTaskId,omitempty"`
	Reason         string             `json:"reason"`
	Outcome        *v.DeliveryOutcome `json:"outcome,omitempty"`
	RunID          string             `json:"runId"`
	Cursor         string             `json:"cursor"`
	Changed        bool               `json:"changed"`
	TimedOut       bool               `json:"timedOut"`
	Finished       bool               `json:"finished"`
	Archived       bool               `json:"archived,omitempty"`
	State          string             `json:"runState"`
	Revision       int                `json:"appliedRevision"`
	Epoch          int64              `json:"controlEpoch"`
	Control        *v.Control         `json:"control,omitempty"`
	Events         []v.Record         `json:"events"`
	Attempts       []attemptFact      `json:"attempts"`
	Rollback       *v.Restore         `json:"rollback,omitempty"`
}

// Check the cursor without materializing a plan, evidence and every past
// attempt on each idle poll. A changed response uses the same target read.
func (e *Engine) pollRun(ctx context.Context, t v.Target, id, after string, wait bool) (*v.Run, error) {
	if after == "" && !wait {
		return e.runAt(ctx, t, id)
	}
	row, err := e.DB.Get(ctx, store.Targets, t.ID())
	if err != nil {
		return nil, err
	}
	var header struct {
		Run struct {
			v.RunRef
			ExternalTaskID string     `json:"externalTaskId"`
			Sequence       int64      `json:"sequence"`
			HistoryFloor   int64      `json:"historyFloor"`
			Revision       int        `json:"appliedRevision"`
			State          string     `json:"runState"`
			Control        v.Control  `json:"control"`
			EndedAt        *time.Time `json:"endedAt"`
		} `json:"run"`
	}
	if err = decodeTarget(row, t, &header); err != nil {
		return nil, err
	}
	h := header.Run
	if h.ID != id {
		return e.archivedRun(ctx, t, id)
	}
	if h.Target != t {
		return nil, errors.New("current run target mismatch")
	}
	r := &v.Run{ID: id, ExternalTaskID: h.ExternalTaskID, Target: t, Sequence: h.Sequence, HistoryFloor: h.HistoryFloor, Revision: h.Revision, State: h.State, Control: h.Control, EndedAt: h.EndedAt}
	if !r.Finished() && (after == "" || cursor(r) == after) {
		return r, nil
	}
	var full v.TargetState
	if err = row.Decode(nil, &full); err != nil {
		return nil, err
	}
	return full.Run, nil
}

// Changes returns the current state of each changed attempt, not an event
// for each intermediate write. The bounded control history is ordered.
func (e *Engine) Changes(ctx context.Context, who, id, after string, wait time.Duration) (Delta, error) {
	return e.Watch(ctx, who, id, after, wait, "")
}

// Watch keeps the original cursor until the selected milestone so intermediate
// changes survive coalescing. A milestone is level-triggered. Completion wins.
func (e *Engine) Watch(ctx context.Context, who, id, after string, wait time.Duration, until string) (Delta, error) {
	_, d, err := e.awaitSnapshot(ctx, who, id, after, wait, until, false)
	return d, err
}

// Return the same authorized run that satisfied the condition. A second
// load could already refer to a new gate, holder, or archived revision.
func (e *Engine) awaitSnapshot(ctx context.Context, who, id, after string, wait time.Duration, until string, full bool) (*v.Run, Delta, error) {
	if !contract.ValidUntil(until) {
		return nil, Delta{}, v.Err(400, "INVALID_ARGUMENT", "unknown watch condition")
	}
	filtered := until != "" && until != "change"
	if wait < 0 || wait > 30*time.Second {
		return nil, Delta{}, v.Err(400, "INVALID_WAIT", "wait must be at most 30 seconds")
	}
	deadline := time.Now().Add(wait)
	ctx = store.Polling(ctx)
	t, err := e.runTarget(ctx, id)
	if err != nil {
		return nil, Delta{}, e.runReadError(ctx, who, id, err)
	}
	for {
		var ch <-chan struct{}
		release := func() {}
		if wait > 0 {
			ch, release = e.watch(id)
		}
		var r *v.Run
		if full || filtered {
			r, err = e.runAt(ctx, t, id)
		} else {
			r, err = e.pollRun(ctx, t, id, after, wait > 0)
		}
		if err == nil {
			err = e.readable(ctx, who, r.Target)
		}
		if err != nil {
			release()
			return nil, Delta{}, e.runReadError(ctx, who, id, err)
		}
		if after == "" && wait > 0 {
			after = cursor(r)
		}
		seq, err := parseCursor(r, after)
		if err != nil {
			release()
			return nil, Delta{}, err
		}
		left := time.Until(deadline)
		out := Delta{RunID: id, ExternalTaskID: r.ExternalTaskID, Cursor: cursor(r), Finished: r.Finished(), Archived: r.Archived, State: r.State, Revision: r.Revision, Epoch: r.Control.Epoch, Events: []v.Record{}, Attempts: []attemptFact{}}
		out.Changed = out.Cursor != after
		out.Reason = "unchanged"
		if r.Finished() {
			out.Reason = "finished"
		} else if !filtered && out.Changed {
			out.Reason = "change"
		} else if filtered {
			for _, work := range runWork(r, e.now()) {
				kind := "intervention"
				if work.Type == "decision" {
					kind = "decision"
				}
				if until == "action" || until == kind {
					out.Reason = kind
					break
				}
			}
		}
		if out.Reason != "unchanged" || left <= 0 {
			release()
			out.TimedOut = wait > 0 && out.Reason == "unchanged"
			if out.TimedOut {
				out.Reason = "timeout"
			}
			if full {
				return r, out, nil
			}
			if filtered || out.Changed || r.Finished() {
				outcome := deliveryOutcome(r, e.now())
				out.Outcome = &outcome
			}
			if out.Changed {
				out.Control = &r.Control
				if r.Restore != nil {
					rollback := *r.Restore
					rollback.Operations = nil
					out.Rollback = &rollback
				}
				for _, s := range r.Steps {
					if s.ChangedAt > seq {
						out.Attempts = append(out.Attempts, fact(s))
					}
				}
				for _, event := range r.History {
					if event.Sequence > seq {
						out.Events = append(out.Events, event)
					}
				}
			}
			return r, out, nil
		}
		// Catch ambiguous API-server writes and revoked grants even without a signal.
		timer := time.NewTimer(min(left, 3*time.Second))
		select {
		case <-ctx.Done():
			timer.Stop()
			release()
			return nil, Delta{}, ctx.Err()
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		release()
	}
}
