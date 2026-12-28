package controller

import (
	"context"
	"errors"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

// Jobs remain writes. Their authority comes from the registered template,
// whose digest is checked again by authorizeTask before dispatch.
func requiresManagedPlan(a v.Action) bool {
	return !a.ReadOnly() && a.Type != "job" && a.Type != "rollback"
}

func releaseCommand(r *v.Run, in v.Input) error {
	if in.Action != nil && requiresManagedPlan(*in.Action) {
		return conflict(r, "MANAGED_APPLICATION", "managed releases preserve the approved plan and every verification gate")
	}
	if in.Decision == "continue" && (strings.TrimSpace(in.Reason) == "" || len(in.EvidenceRefs) == 0) {
		return conflict(r, "EVIDENCE_REQUIRED", "managed continuation requires an external reason and evidence references")
	}
	if in.Decision == "takeover" {
		return conflict(r, "GATE_REQUIRED", "take over with run_control to keep this gate open for handback")
	}
	if r.Restore != nil && r.Restore.State == v.Running && in.Control == "cancel" {
		return conflict(r, "ROLLBACK_ACTIVE", "pause or take over recovery instead of abandoning the restore cursor")
	}
	if r.Release.Incident != nil && r.Restore == nil && (in.Decision == "continue" || in.Control == "resume" || in.Control == "handback") {
		return conflict(r, "CIRCUIT_OPEN", "the release was stopped by a risk policy. Restore the previous version")
	}
	return nil
}

func checkHistoricalRestore(app *v.ApplicationState, source *v.Run) error {
	if app == nil || source.Release == nil {
		return conflict(source, "MANAGED_APPLICATION", "restore a release of this registered application")
	}
	if app.RecoveryRun != "" && app.RecoveryRun != source.ID {
		return conflict(source, "RECOVERY_REQUIRED", "another recovery is pending")
	}
	if app.RecoveryRun == "" {
		if app.Stable == nil || app.Stable.RunID != source.ID || source.Release.PromotedAt == nil {
			return conflict(source, "STALE_RELEASE", "only the current stable release can be reversed")
		}
		if source.Release.Stable == nil {
			return conflict(source, "NO_PREVIOUS_VERSION", "bootstrap has no previous stable version")
		}
	}
	return nil
}

func prepareHistoricalRestore(state *v.TargetState, r, source *v.Run) error {
	app := state.Application
	if err := checkHistoricalRestore(app, source); err != nil {
		return err
	}
	rel := clone(*source.Release)
	rel.Parent, rel.PromotedAt, rel.RestoredAt = app.LastRelease, nil, nil
	rel.Protection = nil
	rel.FinalOutcome = nil
	rel.RollbackLimits = state.RollbackLimits
	rel.Generation, rel.Result = app.Generation, "Restoring"
	app.LastRelease = r.ID
	r.Release = &rel
	return nil
}

// Commit the stable pointer only after the final decision, grace period
// and live resource verification, in the same write as the run result.
func commitRelease(before *v.Run, state *v.TargetState) error {
	r := state.Run
	if r == nil || r.Release == nil || before != nil && before.ID == r.ID && before.Finished() {
		return nil
	}
	rel, app := r.Release, state.Application
	if !r.Finished() {
		return nil
	}
	if app == nil || app.LastRelease != r.ID {
		return errors.New("inconsistent release head")
	}
	if rel.Result == "Adopted" {
		if !r.Finished() || r.State != v.Completed || app.Stable == nil || app.Stable.Adopted == nil || app.Stable.RunID != r.ID || rel.PromotedAt != nil || rel.Stable != nil || r.Restore != nil {
			return errors.New("inconsistent adoption")
		}
		return nil
	}
	app.RecoveryRun = ""
	switch {
	case r.State == v.Completed && r.Restore == nil:
		if rel.Incident != nil || !approvedRelease(r) || app.Generation != rel.Generation || r.EndedAt == nil {
			return errors.New("incomplete release reached promotion")
		}
		app.Previous, app.Stable = app.Stable, &rel.Candidate
		app.TopologyDigest = rel.TopologyDigest
		rel.PromotedAt, rel.Result = r.EndedAt, "Promoted"
		r.Event(*r.EndedAt, r.Subject, "promoted", "", rel.Candidate.Version)
	case r.State == v.Completed && r.Restore != nil && r.Restore.State == v.Completed:
		rel.Result, rel.RestoredAt = "Restored", r.EndedAt
		if app.Stable != nil && app.Stable.RunID == rel.Candidate.RunID {
			app.Previous = app.Stable
			app.Stable = rel.Stable
			if app.Stable == nil {
				app.TopologyDigest = ""
			}
		}
		restored := "unreleased"
		if app.Stable != nil {
			restored = app.Stable.Version
		}
		r.Event(*r.EndedAt, r.Restore.Actor, "restored", "", restored)
	default:
		rel.Result = "NotPromoted"
		if r.Restore != nil || len(workflow.RestoreOrder(r)) > 0 {
			app.RecoveryRun = r.ID
			rel.Result = "RecoveryRequired"
		}
	}
	app.Generation++
	rel.Protection = nil
	return nil
}

// Authorizing one traffic step and declaring the business outcome are
// separate acts. Neither an approval vote nor a resource check is a decision.
func continued(a *v.Attempt) bool {
	return a != nil && !a.Manual && a.UndoOf == "" && a.Type == "decision" && a.State == v.Succeeded &&
		a.Decision == "continue" && a.DecidedBy != "" && strings.TrimSpace(a.DecisionReason) != "" && len(a.EvidenceRefs) > 0 &&
		(a.BusinessVerdict == "" || a.BusinessVerdict == "Passed")
}

func approvedRelease(r *v.Run) bool {
	if len(r.Plan.Steps) == 0 {
		return false
	}
	for _, s := range r.Plan.Steps {
		a := workflow.Latest(r, s.ID)
		if a == nil || a.State != v.Succeeded {
			return false
		}
		if s.Action.Type == "decision" && !continued(a) {
			return false
		}
	}
	return continued(workflow.Latest(r, "review100"))
}

func (e *Engine) checkReleaseTask(ctx context.Context, auth policy.Access, t *executor.Task) error {
	if t.Undo != nil {
		return nil
	}
	if t.Release == nil {
		if !requiresManagedPlan(t.Action) {
			return nil
		}
		_, err := e.DB.Get(ctx, store.Applications, applicationName(t.Target))
		if errors.Is(err, store.NotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return v.Err(409, "MANAGED_APPLICATION", "target now requires a managed release")
	}
	if !t.Action.ReadOnly() {
		_, digest, err := e.appSpec(ctx, t.Target)
		if err != nil || digest != t.Release.ApplicationDigest {
			return v.Err(409, "APP_STALE", "application definition changed during release")
		}
		if err = e.forwardApproval(ctx, auth, t.Target, t.Actor, t.Release.ApprovalPolicy, t.Release.Approval); err != nil {
			return err
		}
		if _, err = auth.Check(ctx, t.Actor, t.Target, v.Action{Type: "release"}); err != nil {
			return err
		}
	}
	return nil
}

// Re-read the actual resources at the final boundary. Verification failures
// must not publish a head that the cluster is not serving.
func (e *Engine) verifyRelease(ctx context.Context, r *v.Run, now time.Time) error {
	if r.Release == nil || r.State != v.Completed || !r.Finished() {
		return nil
	}
	rel := r.Release
	var err error
	app, digest, err := e.appSpec(ctx, r.Target)
	if err == nil && (workflow.Topology(app) != rel.TopologyDigest || r.Restore == nil && digest != rel.ApplicationDigest) {
		err = v.Err(409, "APP_STALE", "application definition changed during release")
	}
	if err == nil {
		err = e.Driver.Verify(ctx, r)
	}
	if err == nil {
		expected := &rel.Candidate
		if r.Restore != nil {
			expected = rel.Stable
		}
		if expected != nil {
			d, ok := e.Driver.(applicationDriver)
			if !ok {
				return errors.New("missing lifecycle executor")
			}
			err = d.CheckStable(ctx, app, *expected)
		}
	}
	if err == nil && r.Restore == nil && !approvedRelease(r) {
		err = v.Err(409, "GATE_REQUIRED", "promotion gates are incomplete")
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if r.Restore != nil {
		r.Restore.State = v.Failed
		workflow.End(r, v.Failed, now)
		r.Event(now, r.Restore.Actor, "restoreVerificationFailed", "", safe(err))
	} else {
		r.EndedAt = nil
		e.trip(r, now, "verifyStable", "PROMOTION_BLOCKED", safe(err))
	}
	return nil
}
