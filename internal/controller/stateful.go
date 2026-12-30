package controller

import (
	"cmp"
	"strings"

	v "agentcd/api/v1alpha1"
	ct "agentcd/internal/contract"
	"agentcd/internal/workflow"
)

// isForwardOnly reports whether a release carries forwardOnly (irreversible data) semantics.
// Hard invariant: forwardOnly releases NEVER auto-rollback on breach or timeout (always freeze/pause)
// and block destructive image rollback.
func isForwardOnly(rel *v.ReleaseRecord) bool {
	if rel == nil {
		return false
	}
	if rel.DataCompatibility == v.DataCompatibilityForwardOnly || rel.RollbackScope == v.RollbackScopeFreezeOnlyDataIrreversible {
		return true
	}
	return rel.DataCompatibility == "" && ct.OneOf(rel.WorkloadKind, v.WorkloadStatefulSet, v.WorkloadCustomResource)
}

func enforceForwardOnlyNoRollback(r *v.Run) {
	fail(r != nil && r.Release != nil && isForwardOnly(r.Release), 409, v.CodeForwardOnlyRollback, "forwardOnly workload forbids rollback; freeze the rollout and remediate manually with backup snapshots or roll-forward")
}

func appDefaultSlot(app v.Application) v.Slot {
	if len(app.Slots) > 0 {
		return app.Slots[0]
	}
	return v.Slot{Deployment: app.WorkloadName(), Track: cmp.Or(strings.ToLower(app.EffectiveWorkloadKind()), "primary")}
}

func appIdleSlot(app v.Application, st v.ApplicationState) v.Slot {
	if len(app.Slots) >= 2 {
		return ct.Pick(st.Stable != nil && st.Stable.Slot == app.Slots[0], app.Slots[1], app.Slots[0])
	}
	return appDefaultSlot(app)
}

func releaseResourceLabel(rel *v.ReleaseRecord) string {
	if rel == nil {
		return ""
	}
	name := rel.Candidate.Slot.Deployment
	switch rel.WorkloadKind {
	case v.WorkloadStatefulSet:
		return "StatefulSet/" + name
	case v.WorkloadDaemonSet:
		return "DaemonSet/" + name
	case v.WorkloadCustomResource:
		return "CustomResource/" + name
	default:
		return "Deployment/" + name
	}
}

// finalDecisionStepID returns the last decision step ID in r.Plan (e.g. review100,
// reviewPartition-0, reviewWave-N), ensuring multi-stage StatefulSet and DaemonSet
// rollouts commit promotion only when every gate including the final gate is continued.
func finalDecisionStepID(r *v.Run) string {
	if r == nil {
		return ""
	}
	for i := len(r.Plan.Steps) - 1; i >= 0; i-- {
		if r.Plan.Steps[i].Action.Type == "decision" {
			return r.Plan.Steps[i].ID
		}
	}
	return ""
}

func isFinalDecisionStep(r *v.Run, stepID string) bool {
	last := finalDecisionStepID(r)
	if last == "" {
		return stepID == "review100"
	}
	return stepID == last
}

// hookStageOfStep delegates to workflow.HookStageOfStep (which handles all standard
// stages plus per-partition hook_postPartition_<p> steps).
func hookStageOfStep(stepID string) (string, bool) {
	if stage, ok := workflow.HookStageOfStep(stepID); ok {
		return stage, true
	}
	if stepID == "hook_postPartition" || strings.HasPrefix(stepID, "hook_postPartition_") || strings.HasPrefix(stepID, "hook_postPartition-") {
		return "postPartition", true
	}
	return "", false
}

func hookStageOfAttempt(a v.Attempt) (string, bool) {
	if a.UndoOf == "hook:postRollback" {
		return "postRollback", true
	}
	if a.Manual || a.UndoOf != "" {
		return "", false
	}
	return hookStageOfStep(a.StepID)
}

func isHookAttempt(a v.Attempt) bool {
	_, ok := hookStageOfAttempt(a)
	return ok
}

func isWorkloadStageReadyStep(actType string) bool {
	return ct.OneOf(actType, "endpoints", "routeReady", "statefulReady", "crReady", "daemonWave")
}

func stableReadiness(plan v.Plan, rel *v.ReleaseRecord, name string) v.Action {
	stable := rel.Stable
	switch rel.WorkloadKind {
	case v.WorkloadStatefulSet:
		return v.Action{Type: "statefulReady", Name: name, Image: stable.Image, Replicas: new(stable.Replicas), Partition: new(0)}
	case v.WorkloadCustomResource:
		for _, step := range plan.Steps {
			if a := step.Action; a.Type == "crReady" && a.Name == name {
				a.Image = stable.Image
				return a
			}
		}
		ct.Check(v.Err(409, "INVALID_PLAN", "missing rollback CustomResource readiness conditions"))
	case v.WorkloadDaemonSet:
		for _, step := range plan.Steps {
			if a := step.Action; a.Type == "daemonPatch" && a.Name == name {
				return v.Action{Type: "ready", ResourceKind: "DaemonSet", Name: name, Container: a.Container}
			}
		}
		ct.Check(v.Err(409, "INVALID_PLAN", "missing rollback DaemonSet template"))
	}
	return v.Action{Type: "ready", Name: name}
}

func isWorkloadProgressStep(a *v.Attempt) bool {
	return a.Type == "traffic" || a.StepID == "switch" || strings.HasPrefix(a.StepID, "switch-") ||
		ct.OneOf(a.Type, "statefulPatch", "statefulPartition", "crPatch", "daemonPatch", "daemonWave")
}

// adoptionPrimaryIndex locates the primary workload resource in an Adoption snapshot
// (Deployment, StatefulSet, DaemonSet, or Operator CustomResource).
func adoptionPrimaryIndex(orig *v.Adoption, workloadKind string) int {
	if orig == nil {
		return -1
	}
	if workloadKind == v.WorkloadCustomResource {
		if len(orig.Resources) > 0 {
			return 0
		}
		return -1
	}
	for i, b := range orig.Resources {
		if ct.OneOf(b.Resource.Kind, "Deployment", "StatefulSet", "DaemonSet") {
			return i
		}
	}
	for i, b := range orig.Resources {
		if !ct.OneOf(b.Resource.Kind, "Service", "ConfigMap", "HTTPRoute", "PersistentVolumeClaim") {
			return i
		}
	}
	return -1
}

// adoptionActionForResource returns the policy Action required to verify adoption
// authority over a live workload or infrastructure resource.
func adoptionActionForResource(app v.Application, ref v.VersionRef, b v.Baseline) (v.Action, bool) {
	if s := app.Autoscaling; s != nil && s.Resource() == b.Resource {
		return s.Retarget(ref.Slot.Deployment), true
	}
	k := b.Resource.Kind
	if app.Workload != nil && app.Workload.Kind == v.WorkloadCustomResource && k == app.Workload.ResourceKind {
		return v.Action{Type: "crPatch", Name: b.Resource.Name, APIVersion: app.Workload.APIVersion, ResourceKind: app.Workload.ResourceKind, Image: ref.Image, ManagedFields: app.Workload.ManagedFields}, true
	}
	switch k {
	case "Deployment":
		return v.Action{Type: "deploy", Name: b.Resource.Name, Image: ref.Image, Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: app.Secret}, true
	case "StatefulSet":
		return v.Action{Type: "statefulPatch", Name: b.Resource.Name, Image: ref.Image, Replicas: &ref.Replicas, ConfigMap: ref.ConfigMap, Secret: app.Secret}, true
	case "DaemonSet":
		return v.Action{Type: "daemonPatch", Name: b.Resource.Name, Image: ref.Image, ConfigMap: ref.ConfigMap, Secret: app.Secret}, true
	case "Service":
		return v.Action{Type: "service", Name: b.Resource.Name}, true
	case "ConfigMap":
		return v.Action{Type: "config", Name: b.Resource.Name}, true
	case "HTTPRoute":
		if app.Route == nil {
			return v.Action{}, false
		}
		return v.Action{Type: "traffic", Name: b.Resource.Name, Host: app.Route.Host, Traffic: &v.Traffic{StableService: app.PrimaryService(), CandidateService: app.PreviewService, Gateway: app.Route.Gateway, Percent: new(0)}}, true
	default:
		return v.Action{}, false
	}
}

func markAppUsedResources(app v.Application, used map[v.Resource]bool) {
	ct.Each(app.Slots, func(slot v.Slot) { used[v.Resource{Kind: "Deployment", Name: slot.Deployment}] = true })
	ct.Each(app.EffectiveServices(), func(svc v.ServiceSpec) {
		ct.PutIf(used, svc.Name != "", v.Resource{Kind: "Service", Name: svc.Name}, true)
	})
	ct.PutIf(used, app.PreviewService != "", v.Resource{Kind: "Service", Name: app.PreviewService}, true)
	ct.PutIf(used, app.Route != nil, v.Resource{Kind: "HTTPRoute", Name: ct.Deref(app.Route).Name}, true)
	if w := app.Workload; w != nil {
		name := app.WorkloadName()
		switch w.Kind {
		case v.WorkloadStatefulSet:
			used[v.Resource{Kind: "StatefulSet", Name: name}] = true
			ct.PutIf(used, w.ServiceName != "", v.Resource{Kind: "Service", Name: w.ServiceName}, true)
		case v.WorkloadDaemonSet:
			used[v.Resource{Kind: "DaemonSet", Name: name}] = true
		case v.WorkloadCustomResource:
			ct.PutIf(used, w.ResourceKind != "", v.Resource{Kind: w.ResourceKind, Name: name}, true)
		}
	}
}

// isRestorableRun checks whether a completed write attempt can be restored
// under workflow rollback rules, respecting forwardOnly safety.
func isRestorableRun(r *v.Run) bool {
	if r == nil || workflow.IsForwardOnly(r) || (r.Release != nil && isForwardOnly(r.Release)) {
		return false
	}
	return workflow.HasRestorableWrite(r)
}

// resolveHookOnFailureForStage computes the failure action for postPromote and postPartition hooks,
// guaranteeing that forwardOnly workloads NEVER escalate to automatic rollback.
func resolveHookOnFailureForStage(r *v.Run, a *v.Attempt) {
	if r == nil || r.Release == nil || r.Release.Hooks == nil || a.Manual || a.UndoOf != "" || a.State != v.Failed {
		return
	}
	stage, ok := hookStageOfStep(a.StepID)
	if !ok || !ct.OneOf(stage, "postPromote", "postPartition") {
		return
	}
	if ct.OneOf(a.Code, "TEMPLATE_CHANGED", "FORBIDDEN", "APP_STALE", "WINDOW_CLOSED", "RESOURCE_DRIFT", "APPROVAL_STALE", "STATE_LIMIT") {
		a.OnFailure = "pause"
		return
	}
	spec, ok := r.Release.Hooks.Specs[stage]
	if !ok {
		return
	}
	outcome := "Failed"
	if a.Job != nil && a.Job.Hook != nil && a.Job.Hook.Outcome != "" {
		outcome = a.Job.Hook.Outcome
	} else if a.Code == "TIMEOUT" || a.Code == "HOOK_TIMEOUT" {
		outcome = "Timeout"
	} else if ct.OneOf(a.Code, "HOOK_INCONCLUSIVE", "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT") {
		outcome = "Inconclusive"
	}
	defaultPolicy := ct.Pick(stage == "postPartition", "pause", "review")
	var chosen string
	switch outcome {
	case "Inconclusive":
		chosen = cmp.Or(spec.OnInconclusive, defaultPolicy)
	case "Timeout":
		chosen = cmp.Or(spec.OnTimeout, spec.OnInconclusive, defaultPolicy)
	default:
		chosen = cmp.Or(spec.OnFailure, defaultPolicy)
	}
	if chosen == "block" || isForwardOnly(r.Release) && chosen == "rollback" {
		chosen = "pause"
	}
	a.OnFailure = chosen
}

// buildPartitionHookSummaries collects hook summaries including multiple postPartition steps.
func appendPostPartitionSummaries(r *v.Run, spec v.PinnedHook, out []hookSummary) []hookSummary {
	found := false
	for _, s := range r.Plan.Steps {
		if st, ok := hookStageOfStep(s.ID); !ok || st != "postPartition" {
			continue
		}
		found = true
		hs := hookSummary{Stage: "postPartition", StepID: s.ID, Template: spec.Template, TemplateDigest: spec.TemplateDigest, State: "Pending"}
		if spec.Skipped != "" {
			hs.State, hs.Code = "Skipped", "HOOK_SKIPPED_BOOTSTRAP"
			out = append(out, hs)
			continue
		}
		if a := workflow.Latest(r, s.ID); a != nil {
			populateHookSummary(&hs, a)
		}
		out = append(out, hs)
	}
	if !found {
		hs := hookSummary{Stage: "postPartition", StepID: "hook_postPartition", Template: spec.Template, TemplateDigest: spec.TemplateDigest, State: ct.Pick(spec.Skipped != "", "Skipped", "Pending")}
		if spec.Skipped != "" {
			hs.Code = "HOOK_SKIPPED_BOOTSTRAP"
		}
		out = append(out, hs)
	}
	return out
}

func populateHookSummary(hs *hookSummary, a *v.Attempt) {
	started := a.StartedAt
	hs.OperationID, hs.State, hs.Code, hs.StartedAt, hs.EndedAt = a.ID, a.State, a.Code, &started, a.EndedAt
	if a.Job != nil {
		hs.JobName, hs.JobUID, hs.Pod, hs.ExitCode = a.Job.Name, a.Job.UID, a.Job.Pod, a.Job.ExitCode
		if a.Job.Hook != nil {
			hs.Outcome, hs.Code, hs.Summary, hs.Metrics, hs.Baseline, hs.EvidenceRefs = a.Job.Hook.Outcome, cmp.Or(a.Job.Hook.Code, a.Code), a.Job.Hook.Summary, a.Job.Hook.Metrics, a.Job.Hook.Baseline, a.Job.Hook.EvidenceRefs
		}
	}
	if hs.Outcome == "" {
		switch {
		case a.State == v.Succeeded:
			hs.Outcome = "Passed"
		case a.Code == "HOOK_TIMEOUT" || a.Code == "TIMEOUT":
			hs.Outcome = "Timeout"
		case ct.OneOf(a.Code, "HOOK_INCONCLUSIVE", "INVALID_HOOK_OUTPUT", "STALE_HOOK_RESULT"):
			hs.Outcome = "Inconclusive"
		case a.State == v.Failed:
			hs.Outcome = "Failed"
		case a.State == v.Unknown:
			hs.Outcome = "Unknown"
		}
	}
}
