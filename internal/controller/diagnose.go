package controller

import (
	"context"
	"errors"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

func waitingSteps(r *v.Run) []attemptFact {
	steps := []attemptFact{}
	for _, a := range r.Steps {
		if a.State == v.Waiting && a.Type == "decision" {
			f := fact(a)
			steps = append(steps, f)
		}
	}
	return steps
}

func releaseSummary(r *v.Run) map[string]any {
	out := map[string]any{"runId": r.ID, "runState": r.State, "finished": r.Finished(), "revision": r.Revision, "control": r.Control, "submittedBy": r.Subject}
	if r.ExternalTaskID != "" {
		out["externalTaskId"] = r.ExternalTaskID
	}
	if x := r.Release; x != nil {
		out["version"], out["result"] = x.Candidate.Version, x.Result
		if x.Incident != nil {
			incident := *x.Incident
			out["incident"] = incident
		}
		if x.Protection != nil {
			out["protection"] = x.Protection
		}
	}
	if r.Restore != nil {
		out["rollback"] = r.Restore
	}
	return out
}

// Diagnose is read-only. Return bounded observations and authorized actions.
func (e *Engine) Diagnose(ctx context.Context, who string, t v.Target) (map[string]any, error) {
	if err := workflow.Target(t); err != nil {
		return nil, err
	}
	auth, err := e.readAccess(ctx, who, t)
	if err != nil {
		return nil, err
	}
	_, s, err := e.target(ctx, t, false)
	if err != nil && !errors.Is(err, store.NotFound) {
		return nil, err
	}
	spec, digest, err := e.appSpec(ctx, t)
	return e.diagnose(ctx, who, t, auth, s, spec, digest, err)
}
func (e *Engine) diagnose(ctx context.Context, who string, t v.Target, auth policy.Access, s v.TargetState, spec v.Application, digest string, err error) (map[string]any, error) {
	out := map[string]any{"target": t, "checkedAt": e.now(), "latestSequence": s.Feed.Sequence}
	targetArgs := map[string]any{"namespace": t.Namespace, "app": t.App}
	issues := []diagnosis{}
	actions := []invocation{}
	add := func(code, why, tool string) {
		issues = append(issues, diagnosis{Code: code, Recovery: why})
		if tool != "" {
			args := targetArgs
			if tool == "app_repair" {
				args = map[string]any{"mode": "preview", "target": t}
			}
			actions = append(actions, invocation{Tool: tool, Arguments: args})
		}
	}
	if r := s.Run; r != nil {
		run := releaseSummary(r)
		run["outcome"] = deliveryOutcome(r, e.now())
		run["cursor"], run["waiting"], run["blockingOperations"] = cursor(r), waitingSteps(r), r.Blockers()
		run["recentEvents"] = r.History[max(0, len(r.History)-5):]
		run["reviews"] = e.gateReviews(r)
		out["run"] = run
		issues = append(issues, e.explain(r)...)
		var d v.Response
		e.describe(ctx, auth, who, r, &d)
		actions = append(actions, e.actions(ctx, auth, who, r, d.Next)...)
	}
	if a := s.Approval; a != nil {
		status := approvalStatus(a, e.now())
		out["approvalStatus"] = map[string]any{"status": status, "proposal": a}
		if status == "Pending" {
			add("APPROVAL_PENDING", "Check independent votes and expiry before issuing a managed change.", "approval_get")
		}
	}
	if s.Application != nil {
		out["application"] = s.Application
		if id := s.Application.RecoveryRun; id != "" {
			add("RECOVERY_REQUIRED", "Inspect the recovery run and outstanding effects. Do not submit a new version.", "")
			actions = append(actions, invocation{Tool: "run_context", Arguments: map[string]any{"runId": id}})
		}
	}
	if s.CapacityWarning {
		add("CAPACITY_WARNING", "Review protected versions and storage capacity.", "retention_status")
	}
	if _, allowed := auth.Check(ctx, who, t, v.Action{Type: "delivery"}); allowed == nil {
		q, p := &s.Feed.Webhook, &s.Feed.Incidents
		out["delivery"] = map[string]any{"pending": q.Pending + p.Pending, "deadCount": q.DeadCount + p.DeadCount, "lastError": q.Delivery.LastError, "incidentLastError": p.Delivery.LastError}
		for _, entry := range []struct {
			lane  string
			queue *v.WebhookState
		}{{"incident", p}, {"standard", q}} {
			if entry.queue.DeadCount != 0 || entry.queue.Delivery.LastError != "" {
				add("DELIVERY_DEGRADED", "Check "+entry.lane+" delivery and confirm receiver deduplication before retrying.", "")
				actions = append(actions, invocation{Tool: "webhook_status", Arguments: map[string]any{"namespace": t.Namespace, "app": t.App, "lane": entry.lane}})
			}
		}
	}
	if errors.Is(err, store.NotFound) && s.Application == nil {
		out["managed"] = false
	} else if err != nil {
		add("DECLARATION_UNAVAILABLE", "Check the application declaration and authorization.", "app_inspect")
	} else {
		out["managed"] = true
		view, _, err := e.inspect(ctx, who, spec, digest, &s)
		out["inspection"] = view
		switch {
		case err != nil:
			add("OBSERVATION_UNAVAILABLE", "Refresh the live deployment, service and routing evidence.", "app_inspect")
		case view.Status == "Drifted" || view.Status == "Unhealthy":
			add("STABLE_DRIFT", "Inspect the current repair preview and the blocked reason. Recheck health after any repair.", "app_repair")
		case view.Blocked == "NO_STABLE_VERSION":
			add("NO_STABLE_VERSION", "Check the catalog or inspect an adoption baseline.", "app_inspect")
		}
		if s.Application != nil && s.Application.Stable != nil {
			if inspectable(&s) == "" {
				a := application{spec: spec, digest: digest, state: *s.Application}
				report, err := e.checkArtifacts(ctx, a, "")
				if err != nil {
					add("READINESS_UNKNOWN", "Recheck registry access, versioned configuration and rollback snapshots.", "rollback_readiness")
				} else {
					out["readiness"] = report
					if !report.Ready {
						add("ARTIFACT_UNAVAILABLE", "Check each image and config status before relying on a fresh pull.", "rollback_readiness")
					}
				}
			} else if s.Readiness != nil && s.Readiness.Generation == s.Application.Generation {
				out["lastReadiness"] = s.Readiness
			}
		}
	}
	out["issues"], out["actions"] = issues, markRoles(actions)
	if _, err = e.readAccess(ctx, who, t); err != nil {
		return nil, err
	}
	return out, nil
}
