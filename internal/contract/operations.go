package contract

import (
	"slices"
	"strings"
)

// Operations is shared by the HTTP route registration, CLI and MCP tool catalog.
type Operation struct {
	Name        string
	Method      string
	Path        string
	Kind        string
	Description string
}

var Operations = []Operation{
	{"app_inspect", "GET", "/v1/apps/{namespace}/{app}", "", "Inspect a registered app, versions, caller grants, live resources, drift and diagnosis. Use view=summary, permissions, live or diagnosis for a smaller result."},
	{"app_adopt", "POST", "/v1/apps/adopt", "adopt", "Preview a live application baseline with mode=preview. Confirm it with mode=apply, releaseVersion, previewDigest and reason. Never writes during preview."},
	{"app_repair", "POST", "/v1/apps/repair", "repair", "Use mode=preview to check drift and see a repair. To apply the exact diff send mode=apply with previewDigest, reason and required approvals. Verify health afterwards."},
	{"release_rollback", "POST", "/v1/releases/rollback", "rollback", "Reverse the current promotion with target and sourceRunId, or recover a run with runId, baseRevision and controlEpoch. Include stepId and iteration to answer a waiting decision by rolling back."},
	{"run_watch", "GET", "/v1/runs/{runId}/watch", "", "Wait for until=action (decision or intervention), decision, intervention, finished or change (default). Always wakes on completion. Set waitSeconds (1-30) to long poll, otherwise return immediately. Keep the returned cursor. Reload run_context on CURSOR_EXPIRED."},
	{"run_context", "GET", "/v1/runs/{runId}/context", "", "Read current state or wait 1-30 seconds for until=action, decision, intervention, finished or change. Keep the cursor. Use stageReadyAt, configured weight and versions to check external telemetry. Only act on current actions. Use view=full for audit history."},
	{"agent_inbox", "GET", "/v1/inbox", "", "Use view=actionable for your tasks ordered by urgency, optionally waitSeconds. Pending shows open work independent of acknowledgments. Filter by namespace and app together. Use after for fleet pages. In events, omit after for a target checkpoint page. Explicit target after replays history."},
	{"operation_submit", "POST", "/v1/operations", "operation", "Submit one typed operation on a target or with runId, baseRevision and controlEpoch during takeover. Jobs take only a registered template name."},
	{"app_list", "GET", "/v1/apps", "", "Start here. Discover registered applications visible to this identity, their lifecycle and current stable versions."},
	{"approval_get", "GET", "/v1/apps/{namespace}/{app}/approval", "", "Inspect the current policy, UTC window, exact proposed change, requester, review votes, expiry and approvalDigest. A review does not execute this change."},
	{"approval_request", "POST", "/v1/approvals", "propose", "Request independent review of a release, repair or adoption. Bind the previewDigest, reason and evidenceRefs. Supply releaseVersion for release and adopt. Use approval_get to check status."},
	{"approval_review", "POST", "/v1/approvals/reviews", "review", "Approve or reject the exact proposal with a reason. Must be a distinct reviewer. Only the requester can withdraw. Recheck approval_get before submitting the approved operation."},
	{"run_review", "POST", "/v1/runs/{runId}/reviews", "vote", "Independently approve or reject a waiting gate with its current approvalDigest and your external evidenceRefs. Does not advance the gate or extend its deadline."},
	{"inbox_ack", "POST", "/v1/inbox/ack", "inboxAck", "Acknowledge the processed checkpoint page cursor from agent_inbox events. Never advance from a history replay. Include its subscription and reconcileDigest if present. Never acknowledge incomplete snapshots."},
	{"webhook_status", "GET", "/v1/apps/{namespace}/{app}/webhook", "", "Select lane=standard (default) or incident. Inspect pending deliveries, oldest age, current route fingerprint, dead letters and replay progress. Page with after=next. Requires delivery."},
	{"webhook_control", "POST", "/v1/webhooks/control", "delivery", "Choose the same lane as webhook_status. Isolate the exact pending eventId, replay dead letters to the same route (optionally one eventId), or migrate matching backlog to the configured route. Supply reason and exact fromRoute and toRoute fingerprints for replay or migrate. Check webhook_status for completion."},
	{"event_subscribe", "POST", "/v1/events/subscribe", "subscribe", "Create a named, caller-owned subscription for one target. Optional eventTypes filters. cursor defaults to start (earliest retained), or use latest or a prior event ID."},
	{"event_unsubscribe", "POST", "/v1/events/unsubscribe", "unsubscribe", "Delete your subscription and checkpoint. Use _inbox to retire the default inbox checkpoint. The shared event history is unchanged."},
	{"retention_status", "GET", "/v1/apps/{namespace}/{app}/retention", "", "Inspect effective retention limits, active versions, protected references, capacity warnings, archive counts and event delivery backlog."},
	{"archive_list", "GET", "/v1/apps/{namespace}/{app}/archives", "", "Page through compact run summaries (category=runs) or archived immutable pins (category=pins). An archived pin requires explicit registration to reactivate."},
	{"rollback_readiness", "GET", "/v1/apps/{namespace}/{app}/rollback-readiness", "", "Verify the current stable image, executable rollback source, versioned configuration and optionally a proposed releaseVersion by digest. Inspect checks, rollbackReady and rollbackReason. This does not execute a rollback."},
	{"artifact_list", "GET", "/v1/apps/{namespace}/{app}/artifacts", "", "Read the immutable image catalog, origin, registration time and latest sync status. A registered artifact is not an approved deployment."},
	{"artifact_register", "POST", "/v1/artifacts", "register", "Register a CI artifact using target, releaseVersion and an authorized repository@sha256:digest. This only records a pin, never deploys it. Existing versions cannot be overwritten."},
	{"app_control", "POST", "/v1/apps/control", "manage", "Set an idle application to active, suspended or archived with the current appDigest and reason. Does not delete workloads."},
	{"release_history", "GET", "/v1/apps/{namespace}/{app}/releases", "", "List releases newest first, including promotion, rollback, incidents and recovery. Pass next as after."},
	{"release_plan", "GET", "/v1/apps/{namespace}/{app}/plan", "", "Read-only. Give a releaseVersion from app_inspect. Review allowed, findings, slot, steps and release.risk including decision deadlines and failure actions. Submit with the returned previewDigest."},
	{"release_submit", "POST", "/v1/releases", "release", "Start a registered version with target, releaseVersion and previewDigest. For evidence mode include reason and evidenceRefs. Supply the consumed-once approvalDigest for independent or dual review. Answer each gate before its deadline. Query business data externally. Wait for finished, then verify the outcome."},

	{"run_decide", "POST", "/v1/runs/{runId}/decisions", "decide", "Answer one waiting stepId and iteration. Managed continuation requires reason and evidenceRefs. Only supply businessVerdict=Passed if explicitly declaring a pass. Omission leaves the business result unevaluated. Wait via run_context or use release_rollback. Use the choices in run_context."},
	{"run_coordinate", "POST", "/v1/runs/{runId}/coordination", "coordinate", "Claim an idle decision or suspended run, renew, offer it to an exact assignee, accept, withdraw the offer or release your claim. Requires the latest controlEpoch, baseRevision and reason. The recipient must independently qualify. Claim leases never extend gate deadlines."},
	{"run_control", "POST", "/v1/runs/{runId}/control", "control", "Pause, resume, take over, renew, hand back, cancel or resolve an unknown result with explicit evidence."},
	{"run_revision", "GET", "/v1/runs/{runId}/revisions/{revision}", "", "Read an immutable version of a plan."},
	{"request_get", "GET", "/v1/requests/{requestId}", "", "Use requestId for its receipt. Without it, search your own view=unresolved or recent by externalTaskId, namespace and app, newest first. Match digest before replay. Never retry with a new ID."},
	{"target_get", "GET", "/v1/targets/{namespace}/{app}", "", "Inspect live Kubernetes resources, endpoints, Pods and drift."},
	{"run_list", "GET", "/v1/runs", "", "List readable runs. Supply namespace and app together, optionally after and limit."},
	{"request_list", "GET", "/v1/requests", "", "List this identity's eligible requests for manual recovery. No implicit replay."},
	{"request_local", "LOCAL", "", "", "List local request IDs and digests for this verified identity and cluster. Contains no credentials or command bodies."},
	{"identity_get", "GET", "/v1/whoami", "", "Read the authenticated subject and cluster. Use view=permissions to discover eligible role extensions."},
}

// CommandFields keeps server-side admission aligned with the published
// operation schema, including commands recovered without an HTTP request.
func CommandFields(kind string) []string {
	for _, op := range Operations {
		if kind != "" && kind == op.Kind {
			return inputs[op.Name].names()
		}
	}
	return nil
}

var normalizeOperation = strings.NewReplacer(" ", "_", "-", "_")

func Lookup(name string) (Operation, bool) {
	name = normalizeOperation.Replace(name)
	for _, op := range Operations {
		if op.Name == name {
			return op, true
		}
	}
	return Operation{}, false
}

// request_get also supports discovery via the collection route (request_list).
// Its HTTP item endpoint only accepts the path parameter.
func (op Operation) httpFields() []string {
	if op.Name == "request_get" {
		return []string{"requestId"}
	}
	return inputs[op.Name].names()
}

// QueryFields returns the query arguments of a read route, excluding its path parameters.
func (op Operation) QueryFields() []string {
	if op.Method != "GET" {
		return nil
	}
	fields := op.httpFields()
	return slices.DeleteFunc(fields, func(name string) bool { return strings.Contains(op.Path, "{"+name+"}") })
}
