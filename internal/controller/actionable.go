package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Recovery and ambiguous writes take priority over routine decisions. The
// target is the tie breaker so a busy page never starves a later deadline.
func workKey(w v.PendingWork, t v.Target) string {
	priority := 2
	switch w.Type {
	case "resolution", "recovery":
		priority = 0
	case "intervention", "offer":
		priority = 1
	case "drift":
		priority = 3
	}
	stamp := int64(1<<63 - 1)
	if w.Deadline != nil {
		stamp = w.Deadline.UnixNano()
	}
	return fmt.Sprintf("act-%d-%019d-%s", priority, stamp, applicationName(t))
}

func validWorkCursor(key string) bool {
	parts := strings.SplitN(key, "-", 4)
	if len(parts) != 4 || parts[0] != "act" || len(parts[1]) != 1 || parts[1] < "0" || parts[1] > "3" || len(parts[2]) != 19 {
		return false
	}
	ns, app, _ := strings.Cut(parts[3], ".")
	stamp, err := strconv.ParseInt(parts[2], 10, 64)
	return err == nil && stamp >= 0 && workflow.Target(v.Target{Namespace: ns, App: app}) == nil
}

func (e *Engine) Actionable(ctx context.Context, who string, t *v.Target, after string, limit int, wait time.Duration) (map[string]any, error) {
	if limit == 0 {
		limit = 20
	}
	if limit < 1 || limit > contract.MaxPageSize || wait < 0 || wait > 30*time.Second || after != "" && (t != nil || !validWorkCursor(after)) {
		return nil, v.Err(400, "INVALID_PAGE", "use an actionable fleet cursor, a valid page size and at most 30 seconds")
	}
	if t != nil {
		if err := workflow.Target(*t); err != nil {
			return nil, err
		}
	}
	return e.waitInbox(ctx, after, wait, func(ctx context.Context) (map[string]any, error) {
		if t == nil {
			return e.inboxPage(ctx, who, "", after, limit, "actionable")
		}
		auth, err := e.readAccess(ctx, who, *t)
		if err != nil {
			return nil, err
		}
		if _, err = auth.Check(ctx, who, *t, v.Action{Type: "subscribe"}); err != nil {
			return nil, err
		}
		_, s, err := e.target(ctx, *t, false)
		if err != nil && !errors.Is(err, store.NotFound) {
			return nil, err
		}
		items := []map[string]any{}
		if work := e.actionable(ctx, auth, who, *t, &s); len(work) > 0 {
			items = append(items, map[string]any{"target": *t, "pending": work})
		}
		return map[string]any{"items": items}, nil
	})
}

// Derive actionable work from the same grants and control checks as context.
// A notification, another holder's assignment, and a possible forced
// takeover are not ordinary assignments to the caller.
func (e *Engine) actionable(ctx context.Context, auth policy.Access, who string, t v.Target, s *v.TargetState) []v.PendingWork {
	var out []v.PendingWork
	can := func(kind string) bool { _, err := auth.Check(ctx, who, t, v.Action{Type: kind}); return err == nil }
	add := func(w v.PendingWork, tool, action string) {
		w.Tool, w.Action = tool, action
		if role := contract.ToolRole(tool); role != "core" {
			w.RequiresRole = role
		}
		out = append(out, w)
	}
	r, now := s.Run, e.now()
	var choices []invocation
	for _, w := range e.pendingWork(s) {
		switch w.Type {
		case "approval":
			a := s.Approval
			if w.Status == "Pending" && a.Subject != who && !hasVoted(a.Votes, who) && can("approve") {
				add(w, "approval_review", "review")
			} else if w.Status == "Approved" && a.Subject == who && can(a.Scope) && (a.Scope != "release" || can("submit")) && a.Policy.Open(now) {
				if tool := map[string]string{"release": "release_submit", "adopt": "app_adopt", "repair": "app_repair"}[a.Scope]; tool != "" {
					add(w, tool, "apply")
				}
			}
			continue
		case "drift":
			if s.Inspection != nil && (s.Inspection.Mode == "approval" || s.Inspection.Mode == "auto") && can("repair") {
				add(w, "app_repair", "preview")
			}
			continue
		case "health":
			continue
		}
		if r == nil || r.ID != w.RunID {
			continue
		}
		if r.Repair != nil {
			if can("repair") {
				add(w, "app_repair", "preview")
			}
			continue
		}
		if choices == nil {
			var d v.Response
			e.describe(ctx, auth, who, r, &d)
			choices = e.actions(ctx, auth, who, r, d.Next)
		}
		has := func(tool, mode string) bool {
			for _, a := range choices {
				if a.Tool != tool {
					continue
				}
				if mode == "" || a.Arguments["control"] == mode || slices.Contains(a.Choices, mode) {
					return true
				}
			}
			return false
		}
		if w.Type == "resolution" {
			if has("run_control", "resolve") {
				add(w, "run_control", "resolve")
			}
			continue
		}
		if w.Type == "decision" && has("run_review", "") {
			w.Type = "review"
			add(w, "run_review", "review")
			continue
		}
		if a := r.Control.Assignment; assigned(r.Control, now) && a.Owner != who {
			if a.OfferedTo == who && has("run_coordinate", "accept") {
				w.Type = "offer"
				if w.Deadline == nil || a.Until.Before(*w.Deadline) {
					w.Deadline = &a.Until
				}
				add(w, "run_coordinate", "accept")
			}
			continue
		}
		if r.Control.Holder != who || r.Control.Assignment != nil && !assigned(r.Control, now) {
			if has("run_coordinate", "claim") {
				add(w, "run_coordinate", "claim")
			}
			continue
		}
		switch {
		case w.Type == "decision" && has("run_decide", "continue"):
			add(w, "run_decide", "decide")
		case w.Type == "decision" && has("release_rollback", ""):
			a := workflow.Latest(r, w.StepID)
			if g := e.gateReview(r, a); g == nil || g.Status != "Pending" {
				add(w, "release_rollback", "rollback")
			}
		case has("run_control", "handback"):
			add(w, "run_control", "handback")
		case has("run_control", "resume"):
			add(w, "run_control", "resume")
		case has("release_rollback", ""):
			add(w, "release_rollback", "rollback")
		}
	}
	slices.SortStableFunc(out, func(a, b v.PendingWork) int { return strings.Compare(workKey(a, t), workKey(b, t)) })
	return out
}
