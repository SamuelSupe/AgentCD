package controller

import (
	"context"
	"encoding/hex"
	"errors"
	"strconv"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
)

type Summary struct {
	ExternalTaskID string     `json:"externalTaskId,omitempty"`
	RunID          string     `json:"runId"`
	RequestID      string     `json:"requestId,omitempty"`
	Kind           string     `json:"kind,omitempty"`
	Digest         string     `json:"digest,omitempty"`
	OperationID    string     `json:"operationId,omitempty"`
	RunState       string     `json:"runState,omitempty"`
	Target         v.Target   `json:"target"`
	Created        time.Time  `json:"createdAt"`
	Expires        *time.Time `json:"expiresAt,omitempty"`
	State          string     `json:"state"`
	Revision       int        `json:"appliedRevision,omitempty"`
	Cursor         string     `json:"-"`
}
type Page struct {
	Items []Summary `json:"items"`
	Next  string    `json:"next,omitempty"`
}

func (e *Engine) List(ctx context.Context, who, kind, after string, limit int, t *v.Target) (Page, error) {
	return e.ListView(ctx, who, kind, after, limit, t, "")
}

// ListView never replays requests. Discovery uses descending receipt time,
// with the immutable row name as a tie breaker for simultaneous submissions.
func (e *Engine) ListView(ctx context.Context, who, kind, after string, limit int, t *v.Target, view string) (Page, error) {
	return e.ListByTask(ctx, who, kind, after, limit, t, view, "")
}

func (e *Engine) ListByTask(ctx context.Context, who, kind, after string, limit int, t *v.Target, view, external string) (Page, error) {
	if external != "" && !externalTaskPattern.MatchString(external) {
		return Page{}, v.Err(400, "INVALID_ARGUMENT", "invalid externalTaskId")
	}
	if view != "" && (kind != store.Requests || view != "unresolved" && view != "recent") {
		return Page{}, v.Err(400, "INVALID_ARGUMENT", "unknown request view")
	}
	if view != "" && after != "" && !validRequestCursor(after) {
		return Page{}, v.Err(400, "INVALID_PAGE", "use the returned request cursor")
	}
	result := Page{Items: []Summary{}}
	if kind != store.Runs && kind != store.Requests {
		return result, store.NotFound
	}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize {
		return result, v.Err(400, "INVALID_PAGE", "limit must be in 1..100")
	}
	auth, err := policy.Snapshot(ctx, e.Policy)
	if err != nil {
		return result, err
	}
	allowed := map[v.Target]bool{}
	var active map[v.Target]requestHead
	page := newOrderedPage(after, limit, func(s Summary) string { return s.Cursor })
	err = store.Walk(ctx, e.DB, kind, func(row store.Record) error {
		if view == "" && !page.accepts(row.Name) {
			return nil
		}
		item, ok, err := decodeSummary(row, kind, who, view)
		if err != nil || !ok {
			return err
		}
		if view != "" && !page.accepts(item.Cursor) {
			return nil
		}
		if external != "" && item.ExternalTaskID != external {
			return nil
		}
		if t != nil && item.Target != *t {
			return nil
		}
		if _, ok := allowed[item.Target]; !ok {
			_, err := auth.Check(ctx, who, item.Target, v.Action{Type: "read"})
			var fault *v.Error
			if err != nil && (!errors.As(err, &fault) || fault.Status != 403) {
				return err
			}
			allowed[item.Target] = err == nil
		}
		if !allowed[item.Target] {
			return nil
		}
		if view == "unresolved" && item.State != "Pending" {
			if item.State != "Applied" {
				return nil
			}
			if active == nil {
				heads, err := e.unresolvedHeads(ctx, t)
				if err != nil {
					return err
				}
				active = heads
			}
			head := active[item.Target]
			if head.Run.ID == item.RunID && item.RunID != "" {
				item.RunState = head.Run.State
			} else if head.Application.RecoveryRun == item.RunID && item.RunID != "" {
				item.RunState = "RecoveryRequired"
			} else {
				return nil
			}
		}
		page.add(item)
		return nil
	})
	if err != nil {
		return Page{}, err
	}
	result.Items, result.Next = page.result()
	return result, nil
}

// Decode only discovery metadata. Full command bodies and operation snapshots
// can be much larger than a summary, especially for unresolved releases.
func decodeSummary(row store.Record, kind, who, view string) (Summary, bool, error) {
	item := Summary{Cursor: row.Name}
	if kind == store.Requests {
		var req struct {
			Digest         string `json:"digest"`
			ExternalTaskID string `json:"externalTaskId"`
			Command        struct {
				Kind string `json:"kind"`
			} `json:"command"`
			Subject   string    `json:"subject"`
			RequestID string    `json:"requestId"`
			RunID     string    `json:"runId"`
			Target    v.Target  `json:"target"`
			Received  time.Time `json:"receivedAt"`
			Expires   time.Time `json:"expiresAt"`
		}
		var status v.RequestState
		if err := row.Decode(&req, &status); err != nil {
			return Summary{}, false, err
		}
		if req.Subject != who {
			return Summary{}, false, nil
		}
		item.ExternalTaskID = req.ExternalTaskID
		item.Created, item.RequestID, item.RunID = req.Received, req.RequestID, req.RunID
		item.Digest, item.Kind, item.OperationID = req.Digest, req.Command.Kind, status.OperationID
		if view != "" {
			item.Cursor = requestCursor(req.Received, row.Name)
		}
		item.Target, item.Expires, item.State = req.Target, &req.Expires, status.State
		if item.State == "" {
			item.State = "Pending"
		}
	} else {
		var run struct {
			Summary
			State string `json:"runState"`
		}
		if err := row.Decode(nil, &run); err != nil {
			return Summary{}, false, err
		}
		if run.RunID == "" {
			return Summary{}, false, nil
		}
		item.ExternalTaskID = run.ExternalTaskID
		item.RunID, item.Created, item.Target, item.State, item.Revision = run.RunID, run.Created, run.Target, run.State, run.Revision
	}
	return item, true, nil
}

// Keep only the fields needed for discovery, never rollback operations or
// application catalogs. A fleet page shares one paginated target snapshot.
type requestHead struct {
	FailedRepair string `json:"failedRepair"`
	Run          struct {
		ID      string     `json:"runId"`
		State   string     `json:"runState"`
		EndedAt *time.Time `json:"endedAt"`
		Restore struct {
			State string `json:"state"`
		} `json:"rollback"`
		Repair *struct{} `json:"repair"`
	} `json:"run"`
	Application struct {
		RecoveryRun string `json:"recoveryRunId"`
	} `json:"application"`
}

func (e *Engine) unresolvedHeads(ctx context.Context, scope *v.Target) (map[v.Target]requestHead, error) {
	heads := make(map[v.Target]requestHead)
	visit := func(row store.Record) error {
		if row.Name == watermark {
			return nil
		}
		var target v.Target
		var head requestHead
		if err := row.Decode(&target, &head); err != nil {
			return err
		}
		if row.Name != target.ID() || scope != nil && target != *scope {
			return errors.New("target identity mismatch")
		}
		r := &head.Run
		if r.EndedAt != nil && r.Restore.State != v.Failed && !(r.Repair != nil && head.FailedRepair != "") {
			r.ID = ""
		}
		if r.ID != "" || head.Application.RecoveryRun != "" {
			heads[target] = head
		}
		return nil
	}
	if scope == nil {
		return heads, store.Walk(ctx, e.DB, store.Targets, visit)
	}
	row, err := e.DB.Get(ctx, store.Targets, scope.ID())
	if errors.Is(err, store.NotFound) {
		return heads, nil
	}
	if err != nil {
		return nil, err
	}
	return heads, visit(row)
}

// Fixed-width descending timestamps keep pagination independent of locale.
func requestCursor(at time.Time, name string) string {
	return strconv.FormatInt(999999999999999999-at.UnixMicro(), 10) + "." + name
}
func validRequestCursor(cursor string) bool {
	if len(cursor) != 63 || cursor[18:23] != ".req-" {
		return false
	}
	_, err := strconv.ParseUint(cursor[:18], 10, 64)
	_, hashErr := hex.DecodeString(cursor[23:])
	return err == nil && hashErr == nil
}
