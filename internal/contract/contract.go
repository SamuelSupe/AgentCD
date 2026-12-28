// Package contract defines transport-neutral tool names, typed inputs and
// discovery schemas. Business validation remains authoritative on the server.
package contract

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"

	v "agentcd/api/v1alpha1"
	"github.com/google/jsonschema-go/jsonschema"
)

const (
	MaxPageSize         = 100
	ExternalTaskPattern = `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$`
)

type (
	Identity struct {
		Extensions   []string `json:"extensions,omitempty"`
		Subject      string   `json:"subject"`
		Cluster      string   `json:"cluster"`
		RequestIDTag string   `json:"requestIdTag,omitempty"`
	}
	Args struct {
		Until string `json:"until,omitempty"`
		v.Input
		View        string `json:"view,omitempty"`
		SourceRunID string `json:"sourceRunId,omitempty"`
		Category    string `json:"category,omitempty"`
		WaitSeconds int    `json:"waitSeconds,omitempty"`
		RequestID   string `json:"requestId,omitempty"`
		Namespace   string `json:"namespace,omitempty"`
		App         string `json:"app,omitempty"`
		Limit       int    `json:"limit,omitempty"`
		After       string `json:"after,omitempty"`
		Revision    int    `json:"revision,omitempty"`
	}
	Operation struct{ Name, Method, Path, Kind, Description string }
	opSpec    struct {
		Operation
		role, grant, required, optional string
	}
	opInfo struct {
		spec                      opSpec
		names, req, grants        []string
		allowedSet                map[string]bool
		allowedMask, requiredMask uint64
	}
	pooledDec struct {
		br  bytes.Reader
		dec *jsontext.Decoder
	}
	chk struct {
		bad bool
		msg string
	}
)

var (
	catalog = []opSpec{
		{Operation{"app_inspect", "GET", "/v1/apps/{namespace}/{app}", "", "Inspect a registered app, versions, caller grants, live resources, drift and diagnosis. Use view=summary, permissions, live or diagnosis for a smaller result."}, "core", "", "namespace app", "view"},
		{Operation{"app_adopt", "POST", "/v1/apps/adopt", "adopt", "Preview a live application baseline with mode=preview. Confirm it with mode=apply, releaseVersion, previewDigest and reason. Never writes during preview."}, "onboarding", "adopt", "target mode", "releaseVersion previewDigest reason requestId approvalDigest evidenceRefs"},
		{Operation{"app_repair", "POST", "/v1/apps/repair", "repair", "Use mode=preview to check drift and see a repair. To apply the exact diff send mode=apply with previewDigest, reason and required approvals. Verify health afterwards."}, "governance", "repair", "target mode", "previewDigest reason requestId approvalDigest evidenceRefs"},
		{Operation{"release_rollback", "POST", "/v1/releases/rollback", "rollback", "Reverse the current promotion with target and sourceRunId, or recover a run with runId, baseRevision and controlEpoch. Include stepId and iteration to answer a waiting decision by rolling back."}, "core", "", "", "target sourceRunId externalTaskId runId baseRevision controlEpoch stepId iteration requestId reason evidenceRefs businessVerdict cancelActive"},
		{Operation{"run_watch", "GET", "/v1/runs/{runId}/watch", "", "Wait for until=action (decision or intervention), decision, intervention, finished or change (default). Always wakes on completion. Set waitSeconds (1-30) to long poll, otherwise return immediately. Keep the returned cursor. Reload run_context on CURSOR_EXPIRED."}, "diagnostics", "read", "runId", "cursor waitSeconds until"},
		{Operation{"run_context", "GET", "/v1/runs/{runId}/context", "", "Read current state or wait 1-30 seconds for until=action, decision, intervention, finished or change. Keep the cursor. Use stageReadyAt, configured weight and versions to check external telemetry. Only act on current actions. Use view=full for audit history."}, "core", "", "runId", "view cursor waitSeconds until"},
		{Operation{"agent_inbox", "GET", "/v1/inbox", "", "Use view=actionable for your tasks ordered by urgency, optionally waitSeconds. Pending shows open work independent of acknowledgments. Filter by namespace and app together. Use after for fleet pages. In events, omit after for a target checkpoint page. Explicit target after replays history."}, "core", "", "", "namespace app after limit waitSeconds subscription view"},
		{Operation{"operation_submit", "POST", "/v1/operations", "operation", "Submit one typed operation on a target or with runId, baseRevision and controlEpoch during takeover. Jobs take only a registered template name."}, "core", "", "action", "target runId baseRevision controlEpoch timeoutSeconds requestId externalTaskId reason evidenceRefs"},
		{Operation{"app_list", "GET", "/v1/apps", "", "Start here. Discover registered applications visible to this identity, their lifecycle and current stable versions."}, "core", "", "", "after limit"},
		{Operation{"approval_get", "GET", "/v1/apps/{namespace}/{app}/approval", "", "Inspect the current policy, UTC window, exact proposed change, requester, review votes, expiry and approvalDigest. A review does not execute this change."}, "approval", "approve propose", "namespace app", ""},
		{Operation{"approval_request", "POST", "/v1/approvals", "propose", "Request independent review of a release, repair or adoption. Bind the previewDigest, reason and evidenceRefs. Supply releaseVersion for release and adopt. Use approval_get to check status."}, "approval", "propose", "target mode previewDigest reason evidenceRefs", "releaseVersion requestId"},
		{Operation{"approval_review", "POST", "/v1/approvals/reviews", "review", "Approve or reject the exact proposal with a reason. Must be a distinct reviewer. Only the requester can withdraw. Recheck approval_get before submitting the approved operation."}, "approval", "approve propose", "target mode approvalDigest reason", "requestId"},
		{Operation{"run_review", "POST", "/v1/runs/{runId}/reviews", "vote", "Independently approve or reject a waiting gate with its current approvalDigest and your external evidenceRefs. Does not advance the gate or extend its deadline."}, "approval", "approve", "runId baseRevision controlEpoch stepId iteration approvalDigest mode reason evidenceRefs", "requestId"},
		{Operation{"inbox_ack", "POST", "/v1/inbox/ack", "inboxAck", "Acknowledge the processed checkpoint page cursor from agent_inbox events. Never advance from a history replay. Include its subscription and reconcileDigest if present. Never acknowledge incomplete snapshots."}, "core", "", "target cursor", "requestId subscription reconcileDigest"},
		{Operation{"webhook_status", "GET", "/v1/apps/{namespace}/{app}/webhook", "", "Select lane=standard (default) or incident. Inspect pending deliveries, oldest age, current route fingerprint, dead letters and replay progress. Page with after=next. Requires delivery."}, "operations", "delivery", "namespace app", "lane after limit"},
		{Operation{"webhook_control", "POST", "/v1/webhooks/control", "delivery", "Choose the same lane as webhook_status. Isolate the exact pending eventId, replay dead letters to the same route (optionally one eventId), or migrate matching backlog to the configured route. Supply reason and exact fromRoute and toRoute fingerprints for replay or migrate. Check webhook_status for completion."}, "operations", "delivery", "target mode reason", "lane eventId fromRoute toRoute requestId"},
		{Operation{"event_subscribe", "POST", "/v1/events/subscribe", "subscribe", "Create a named, caller-owned subscription for one target. Optional eventTypes filters. cursor defaults to start (earliest retained), or use latest or a prior event ID."}, "operations", "subscribe", "target subscription", "eventTypes cursor requestId"},
		{Operation{"event_unsubscribe", "POST", "/v1/events/unsubscribe", "unsubscribe", "Delete your subscription and checkpoint. Use _inbox to retire the default inbox checkpoint. The shared event history is unchanged."}, "operations", "subscribe", "target subscription", "requestId"},
		{Operation{"retention_status", "GET", "/v1/apps/{namespace}/{app}/retention", "", "Inspect effective retention limits, active versions, protected references, capacity warnings, archive counts and event delivery backlog."}, "operations", "read", "namespace app", ""},
		{Operation{"archive_list", "GET", "/v1/apps/{namespace}/{app}/archives", "", "Page through compact run summaries (category=runs) or archived immutable pins (category=pins). An archived pin requires explicit registration to reactivate."}, "operations", "read", "namespace app category", "after limit"},
		{Operation{"rollback_readiness", "GET", "/v1/apps/{namespace}/{app}/rollback-readiness", "", "Verify the current stable image, executable rollback source, versioned configuration and optionally a proposed releaseVersion by digest. Inspect checks, rollbackReady and rollbackReason. This does not execute a rollback."}, "operations", "read", "namespace app", "releaseVersion"},
		{Operation{"artifact_list", "GET", "/v1/apps/{namespace}/{app}/artifacts", "", "Read the immutable image catalog, origin, registration time and latest sync status. A registered artifact is not an approved deployment."}, "core", "", "namespace app", "after limit"},
		{Operation{"artifact_register", "POST", "/v1/artifacts", "register", "Register a CI artifact using target, releaseVersion and an authorized repository@sha256:digest. This only records a pin, never deploys it. Existing versions cannot be overwritten."}, "artifacts", "register", "target releaseVersion image", "requestId"},
		{Operation{"app_control", "POST", "/v1/apps/control", "manage", "Set an idle application to active, suspended or archived with the current appDigest and reason. Does not delete workloads."}, "management", "manage", "target mode appDigest reason", "requestId"},
		{Operation{"release_history", "GET", "/v1/apps/{namespace}/{app}/releases", "", "List releases newest first, including promotion, rollback, incidents and recovery. Pass next as after."}, "core", "", "namespace app", "after limit"},
		{Operation{"release_plan", "GET", "/v1/apps/{namespace}/{app}/plan", "", "Read-only. Give a releaseVersion from app_inspect. Review allowed, findings, slot, steps and release.risk including decision deadlines and failure actions. Submit with the returned previewDigest."}, "core", "", "namespace app releaseVersion", ""},
		{Operation{"release_submit", "POST", "/v1/releases", "release", "Start a registered version with target, releaseVersion and previewDigest. For evidence mode include reason and evidenceRefs. Supply the consumed-once approvalDigest for independent or dual review. Answer each gate before its deadline. Query business data externally. Wait for finished, then verify the outcome."}, "core", "", "target releaseVersion previewDigest", "requestId externalTaskId approvalDigest evidenceRefs reason"},
		{Operation{"run_decide", "POST", "/v1/runs/{runId}/decisions", "decide", "Answer one waiting stepId and iteration. Managed continuation requires reason and evidenceRefs. Only supply businessVerdict=Passed if explicitly declaring a pass. Omission leaves the business result unevaluated. Wait via run_context or use release_rollback. Use the choices in run_context."}, "core", "", "runId baseRevision controlEpoch stepId iteration decision", "leaseSeconds requestId reason evidenceRefs businessVerdict"},
		{Operation{"run_coordinate", "POST", "/v1/runs/{runId}/coordination", "coordinate", "Claim an idle decision or suspended run, renew, offer it to an exact assignee, accept, withdraw the offer or release your claim. Requires the latest controlEpoch, baseRevision and reason. The recipient must independently qualify. Claim leases never extend gate deadlines."}, "collaboration", "coordinate", "runId baseRevision controlEpoch mode reason", "assignee leaseSeconds requestId"},
		{Operation{"run_control", "POST", "/v1/runs/{runId}/control", "control", "Pause, resume, take over, renew, hand back, cancel or resolve an unknown result with explicit evidence."}, "core", "", "runId baseRevision controlEpoch control", "requestId leaseSeconds resumeAt cancelActive operationId resolution evidence reason evidenceRefs"},
		{Operation{"run_revision", "GET", "/v1/runs/{runId}/revisions/{revision}", "", "Read an immutable version of a plan."}, "diagnostics", "read", "runId revision", ""},
		{Operation{"request_get", "GET", "/v1/requests/{requestId}", "", "Use requestId for its receipt. Without it, search your own view=unresolved or recent by externalTaskId, namespace and app, newest first. Match digest before replay. Never retry with a new ID."}, "core", "", "", "requestId view namespace app limit after externalTaskId"},
		{Operation{"target_get", "GET", "/v1/targets/{namespace}/{app}", "", "Inspect live Kubernetes resources, endpoints, Pods and drift."}, "diagnostics", "read", "namespace app", ""},
		{Operation{"run_list", "GET", "/v1/runs", "", "List readable runs. Supply namespace and app together, optionally after and limit."}, "diagnostics", "read", "", "namespace app limit after externalTaskId"},
		{Operation{"request_list", "GET", "/v1/requests", "", "List this identity's eligible requests for manual recovery. No implicit replay."}, "diagnostics", "read", "", "namespace app limit after view externalTaskId"},
		{Operation{"request_local", "LOCAL", "", "", "List local request IDs and digests for this verified identity and cluster. Contains no credentials or command bodies."}, "diagnostics", "read", "", "limit after"},
		{Operation{"identity_get", "GET", "/v1/whoami", "", "Read the authenticated subject and cluster. Use view=permissions to discover eligible role extensions."}, "core", "", "", "view"},
	}
	Operations         = make([]Operation, len(catalog))
	opIndex            = make(map[string]*opInfo, len(catalog))
	kindInfo           = map[string]*opInfo{}
	normalizeOperation = strings.NewReplacer(" ", "_", "-", "_")
	argBitNames        = strings.Fields("externalTaskId lane approvalDigest assignee reconcileDigest eventId fromRoute toRoute subscription eventTypes cursor image releaseVersion mode appDigest businessVerdict previewDigest reason evidenceRefs target action runId baseRevision controlEpoch stepId iteration decision control leaseSeconds resumeAt cancelActive operationId resolution evidence timeoutSeconds until view sourceRunId category waitSeconds requestId namespace app limit after revision")
	replySchemas       sync.Map
	decPool            = sync.Pool{New: func() any { p := new(pooledDec); p.dec = jsontext.NewDecoder(&p.br); return p }}
)

func init() {
	bitsByName := make(map[string]uint, len(argBitNames))
	for i, n := range argBitNames {
		bitsByName[n] = uint(i)
	}
	for i, s := range catalog {
		Operations[i] = s.Operation
		info := &opInfo{spec: s, names: strings.Fields(s.required + " " + s.optional), req: strings.Fields(s.required), grants: strings.Fields(s.grant), allowedSet: map[string]bool{}}
		for _, n := range info.names {
			info.allowedSet[n], info.allowedMask = true, info.allowedMask|1<<bitsByName[n]
		}
		for _, n := range info.req {
			info.requiredMask |= 1 << bitsByName[n]
		}
		opIndex[s.Name] = info
		if s.Kind != "" {
			kindInfo[s.Kind] = info
		}
	}
}

func Strict(data []byte, out any) error {
	return jsonv2.Unmarshal(data, out, jsonv2.RejectUnknownMembers(true))
}
func oneOf(s string, vals ...string) bool { return slices.Contains(vals, s) }
func blank(s string) bool                 { return strings.TrimSpace(s) == "" }
func Core(name string) bool               { return infoOf(opIndex, name).spec.role == "core" }
func ValidUntil(s string) bool {
	return oneOf(s, "", "change", "decision", "intervention", "action", "finished")
}
func NestedTarget(op Operation) bool {
	return oneOf(op.Kind, "register", "adopt", "repair", "inboxAck", "propose", "review", "delivery", "subscribe", "unsubscribe", "rollback", "manage")
}
func CommandFields(kind string) []string { return slices.Clone(infoOf(kindInfo, kind).names) }
func ToolRole(name string) string        { return infoOf(opIndex, name).spec.role }
func (op Operation) Preview(a Args) bool {
	return (op.Kind == "adopt" || op.Kind == "repair") && a.Mode == "preview"
}
func b2u(ok bool, bit uint) uint64 {
	if ok {
		return 1 << bit
	}
	return 0
}
func inputMask(in *v.Input) uint64 {
	return b2u(in.ExternalTaskID != "", 0) | b2u(in.Lane != "", 1) | b2u(in.ApprovalDigest != "", 2) | b2u(in.Assignee != "", 3) | b2u(in.ReconcileDigest != "", 4) | b2u(in.EventID != "", 5) | b2u(in.FromRoute != "", 6) | b2u(in.ToRoute != "", 7) | b2u(in.Subscription != "", 8) | b2u(len(in.EventTypes) > 0, 9) | b2u(in.Cursor != "", 10) | b2u(in.Image != "", 11) | b2u(in.ReleaseVersion != "", 12) | b2u(in.Mode != "", 13) | b2u(in.AppDigest != "", 14) | b2u(in.BusinessVerdict != "", 15) | b2u(in.PreviewDigest != "", 16) | b2u(in.Reason != "", 17) | b2u(len(in.EvidenceRefs) > 0, 18) | b2u(in.Target != nil, 19) | b2u(in.Action != nil, 20) | b2u(in.RunID != "", 21) | b2u(in.BaseRevision != 0, 22) | b2u(in.Epoch != 0, 23) | b2u(in.StepID != "", 24) | b2u(in.Iteration != 0, 25) | b2u(in.Decision != "", 26) | b2u(in.Control != "", 27) | b2u(in.LeaseSeconds != 0, 28) | b2u(in.ResumeAt != nil, 29) | b2u(in.CancelActive, 30) | b2u(in.OperationID != "", 31) | b2u(in.Resolution != "", 32) | b2u(in.Evidence != "", 33) | b2u(in.Timeout != 0, 34)
}
func argsMask(a *Args) uint64 {
	return inputMask(&a.Input) | b2u(a.Until != "", 35) | b2u(a.View != "", 36) | b2u(a.SourceRunID != "", 37) | b2u(a.Category != "", 38) | b2u(a.WaitSeconds != 0, 39) | b2u(a.RequestID != "", 40) | b2u(a.Namespace != "", 41) | b2u(a.App != "", 42) | b2u(a.Limit != 0, 43) | b2u(a.After != "", 44) | b2u(a.Revision != 0, 45)
}
func infoOf(m map[string]*opInfo, k string) *opInfo {
	if i := m[k]; i != nil {
		return i
	}
	return &opInfo{}
}
func Lookup(name string) (Operation, bool) {
	info := opIndex[normalizeOperation.Replace(name)]
	return infoOf(opIndex, normalizeOperation.Replace(name)).spec.Operation, info != nil
}
func EligibleTools(grants map[string]bool) (names []string) {
	for _, s := range catalog {
		if s.role != "core" && slices.ContainsFunc(opIndex[s.Name].grants, func(a string) bool { return grants[a] || grants["*"] }) {
			names = append(names, s.Name)
		}
	}
	slices.Sort(names)
	return names
}
func Catalog(roles string) (out []Operation, err error) {
	sel := map[string]bool{}
	for role := range strings.SplitSeq(roles, ",") {
		if role != "" && !oneOf(role, "approval", "collaboration", "operations", "diagnostics", "onboarding", "management", "artifacts", "governance", "all") {
			return nil, v.Err(400, "INVALID_ROLE", "expected approval, collaboration, operations, diagnostics, onboarding, management, artifacts, governance or all")
		}
		sel[role] = true
	}
	for _, s := range catalog {
		if s.role == "core" || s.role != "" && (sel["all"] || sel[s.role]) {
			out = append(out, s.Operation)
		}
	}
	return out, nil
}
func (op Operation) httpFields() []string {
	if op.Name == "request_get" {
		return []string{"requestId"}
	}
	return slices.Clone(infoOf(opIndex, op.Name).names)
}
func (op Operation) QueryFields() []string {
	if op.Method != "GET" {
		return nil
	}
	return slices.DeleteFunc(op.httpFields(), func(name string) bool { return strings.Contains(op.Path, "{"+name+"}") })
}
func (op Operation) Command(a Args) v.Command {
	cmd := v.Command{Kind: op.Kind, Input: a.Input}
	if op.Name == "release_rollback" {
		if a.SourceRunID != "" {
			cmd.Kind, cmd.Input.Action = "operation", &v.Action{Type: "rollback", SourceRunID: a.SourceRunID}
		} else if a.StepID != "" {
			cmd.Kind, cmd.Input.Decision = "decide", "rollback"
		} else {
			cmd.Kind, cmd.Input.Control = "control", "rollback"
		}
	}
	return cmd
}
func Number(name, value string) (int, error) {
	sp, ok := map[string]struct {
		max       int64
		code, msg string
	}{"waitSeconds": {30, "INVALID_WAIT", "waitSeconds must be in 1..30"}, "limit": {MaxPageSize, "INVALID_PAGE", "limit must be in 1..100"}, "revision": {1<<31 - 1, "INVALID_REVISION", "revision must be a positive integer"}}[name]
	if !ok {
		return 0, v.Err(400, "INVALID_ARGUMENT", "unknown numeric option")
	}
	if n, err := strconv.ParseInt(value, 10, 32); err == nil && n >= 1 && n <= sp.max {
		return int(n), nil
	}
	return 0, v.Err(400, sp.code, "%s", sp.msg)
}
func scanObject(dec *jsontext.Decoder, fn func(string) error) error {
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != '{' {
		return io.ErrUnexpectedEOF
	}
	for dec.PeekKind() != '}' {
		kt, err := dec.ReadToken()
		if err == nil {
			err = fn(kt.String())
		}
		if err != nil {
			return err
		}
	}
	_, err := dec.ReadToken()
	return err
}
func (op Operation) Decode(data []byte, args *Args) error {
	if Strict(data, args) != nil {
		return v.Err(400, "INVALID_JSON", "expected a JSON argument object with known fields")
	}
	pd := decPool.Get().(*pooledDec)
	pd.br.Reset(data)
	pd.dec.Reset(&pd.br)
	defer func() { pd.br.Reset(nil); decPool.Put(pd) }()
	dec, allowed := pd.dec, infoOf(opIndex, op.Name).allowedSet
	err := scanObject(dec, func(name string) error {
		switch {
		case !allowed[name]:
			return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", name)
		case name == "action" && args.Action != nil && args.Action.Type == "job":
			return scanObject(dec, func(f string) error {
				if f != "type" && f != "template" {
					return v.Err(422, "INVALID_PLAN", "a Job accepts only its registered template name")
				}
				return dec.SkipValue()
			})
		case name == "limit" || name == "revision" || name == "waitSeconds":
			val, err := dec.ReadValue()
			if err == nil {
				_, err = Number(name, string(val))
			}
			return err
		case dec.SkipValue() != nil:
			return io.ErrUnexpectedEOF
		case name == "externalTaskId" && args.ExternalTaskID == "":
			return v.Err(400, "INVALID_ARGUMENT", "empty externalTaskId")
		case name == "requestId" && args.RequestID == "":
			return v.Err(400, "REQUEST_ID_INVALID", "omit requestId to generate an ID, or supply a nonempty ID")
		}
		return nil
	})
	if err == nil {
		if _, err = dec.ReadToken(); err == io.EOF {
			return nil
		}
	}
	if _, ok := err.(*v.Error); ok {
		return err
	}
	return v.Err(400, "INVALID_JSON", "expected a JSON argument object with known fields")
}
func check(status int, code string, cs ...chk) error {
	for _, c := range cs {
		if c.bad {
			return v.Err(status, code, "%s", c.msg)
		}
	}
	return nil
}
func (op Operation) Validate(a Args) error {
	info := opIndex[op.Name]
	switch {
	case info == nil:
		return v.Err(400, "UNKNOWN_OPERATION", "unrecognized operation")
	case a.WaitSeconds != 0 && (a.WaitSeconds < 1 || a.WaitSeconds > 30):
		return v.Err(400, "INVALID_WAIT", "waitSeconds must be in 1..30")
	case a.Limit != 0 && (a.Limit < 1 || a.Limit > MaxPageSize):
		return v.Err(400, "INVALID_PAGE", "limit must be in 1..100")
	case a.Revision != 0 && a.Revision < 1:
		return v.Err(400, "INVALID_REVISION", "revision must be a positive integer")
	}
	present := argsMask(&a)
	if extra := present &^ info.allowedMask; extra != 0 {
		return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", argBitNames[bits.TrailingZeros64(extra)])
	}
	if missing := info.requiredMask &^ present; missing != 0 {
		return v.Err(400, "INVALID_ARGUMENT", "missing %s", argBitNames[bits.TrailingZeros64(missing)])
	}
	return check(400, "INVALID_ARGUMENT",
		chk{a.ExternalTaskID != "" && a.RunID != "", "existing runs retain their externalTaskId"},
		chk{op.Name == "release_rollback" && a.SourceRunID != "" && (a.Target == nil || a.RunID != "" || a.Epoch != 0 || a.BaseRevision != 0 || a.StepID != "" || a.Iteration != 0 || a.BusinessVerdict != "" || a.CancelActive), "historical rollback requires target and sourceRunId only, plus optional notes"},
		chk{op.Name == "release_rollback" && a.SourceRunID == "" && (a.RunID == "" || a.Target != nil || a.BaseRevision <= 0 || a.Epoch <= 0 || (a.StepID == "") != (a.Iteration == 0) || a.Iteration < 0 || a.StepID != "" && a.CancelActive || a.StepID == "" && a.BusinessVerdict != ""), "supply runId, baseRevision and controlEpoch, with stepId and iteration for a gate"},
		chk{oneOf(op.Name, "operation_submit", "run_control", "run_decide") && (a.Control == "rollback" || a.Decision == "rollback" || a.Action != nil && a.Action.Type == "rollback"), "use release_rollback"},
		chk{(op.Name == "app_repair" || op.Name == "app_adopt") && op.Preview(a) && (a.RequestID != "" || a.PreviewDigest != "" || a.ApprovalDigest != "" || a.Reason != "" || len(a.EvidenceRefs) > 0), "preview does not accept confirmation or request fields"},
		chk{(op.Name == "app_repair" || op.Name == "app_adopt") && !op.Preview(a) && (a.Mode != "apply" || a.PreviewDigest == "" || blank(a.Reason) || op.Kind == "adopt" && a.ReleaseVersion == ""), "apply requires mode, previewDigest, reason and the adoption version when adopting"},
		chk{op.Name == "identity_get" && a.View != "" && a.View != "permissions", "unknown identity view"},
		chk{op.Name == "app_inspect" && !oneOf(a.View, "", "all", "summary", "live", "permissions", "diagnosis"), "unknown application view"},
		chk{(op.Name == "run_watch" || op.Name == "run_context") && !ValidUntil(a.Until), "unknown watch condition"},
		chk{op.Name == "run_context" && a.View != "" && a.View != "summary" && a.View != "full", "unknown context view"},
		chk{op.Name == "request_get" && a.RequestID != "" && (a.ExternalTaskID != "" || a.View != "" || a.Namespace != "" || a.App != "" || a.Limit != 0 || a.After != ""), "use requestId alone for the exact receipt"},
		chk{(op.Name == "request_get" && a.RequestID == "" || op.Name == "request_list") && (!(a.View == "recent" || a.View == "unresolved" || op.Name == "request_list" && a.View == "") || (a.Namespace == "") != (a.App == "")), "supply requestId or view=unresolved|recent with optional namespace and app"},
		chk{op.Name == "agent_inbox" && (!oneOf(a.View, "", "events", "pending", "actionable") || (a.View == "actionable" || a.View == "pending") && (a.Subscription != "" || a.Namespace != "" && a.After != "" || a.View == "pending" && a.WaitSeconds != 0)), "invalid inbox view, pagination, subscription or wait"},
		chk{op.Name == "agent_inbox" && (a.Namespace == "") != (a.App == ""), "namespace and app must be supplied together"},
	)
}
func isAlnum(c byte, lower bool) bool {
	return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || !lower && c >= 'A' && c <= 'Z'
}
func allBytes(s string, ok func(byte) bool) bool {
	for i := range len(s) {
		if !ok(s[i]) {
			return false
		}
	}
	return true
}
func isIdent(s string, max int, lower bool, extra string) bool {
	return len(s) > 0 && len(s) <= max && (!lower || s[len(s)-1] != '-') && isAlnum(s[0], lower) && allBytes(s[1:], func(c byte) bool { return isAlnum(c, lower) || strings.IndexByte(extra, c) >= 0 })
}
func isHex64(s string) bool {
	return len(s) == 64 && allBytes(s, func(c byte) bool { return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' })
}
func isPinnedImage(s string) bool {
	p, d, ok := strings.Cut(s, "@sha256:")
	return ok && len(p) > 0 && isHex64(d) && allBytes(p, func(c byte) bool { return isAlnum(c, false) || strings.IndexByte("./_:-", c) >= 0 })
}

// ValidateCommand checks server-side command admission and payload rules.
func ValidateCommand(c v.Command) error {
	info := kindInfo[c.Kind]
	if info == nil {
		return v.Err(422, "INVALID_PLAN", "unknown command")
	}
	if extra := inputMask(&c.Input) &^ info.allowedMask; extra != 0 {
		return v.Err(422, "INVALID_PLAN", "unexpected field %s for %s", argBitNames[bits.TrailingZeros64(extra)], c.Kind)
	}
	in, badRef, badEv := c.Input, false, false
	for _, ref := range in.EvidenceRefs {
		badRef = badRef || len(ref) > 256 || blank(ref) || strings.ContainsAny(ref, "\r\n\x00")
	}
	for i, k := range in.EventTypes {
		badEv = badEv || !slices.Contains(v.EventTypes, k) || slices.Contains(in.EventTypes[:i], k)
	}
	okDeliv := in.Mode == "isolate" && in.EventID != "" && in.FromRoute == "" && in.ToRoute == "" || (in.Mode == "replay" || in.Mode == "migrate") && isHex64(in.FromRoute) && isHex64(in.ToRoute) && (in.Mode == "replay" && in.FromRoute == in.ToRoute || in.Mode == "migrate" && in.FromRoute != in.ToRoute && in.EventID == "")
	return check(422, "INVALID_PLAN",
		chk{badRef, "expected a nonempty single-line evidence reference of at most 256 bytes"},
		chk{in.ExternalTaskID != "" && (!isIdent(in.ExternalTaskID, 128, false, "_.:/-") || in.RunID != "" || c.Kind != "release" && c.Kind != "operation"), "externalTaskId requires a new release or independent operation and a valid 1..128 character ID"},
		chk{len(in.Reason) > 512 || len(in.EvidenceRefs) > 8 || len(in.EvidenceRefs) > 0 && v.Size(in.EvidenceRefs) > 1024, "decision notes exceed 512 bytes or 8 evidence references (1024 bytes)"},
		chk{in.ApprovalDigest != "" && !isHex64(in.ApprovalDigest), "invalid approvalDigest"},
		chk{oneOf(c.Kind, "propose", "review", "vote") && blank(in.Reason), "a review requires a reason"},
		chk{c.Kind == "propose" && (!oneOf(in.Mode, "release", "repair", "adopt") || !isHex64(in.PreviewDigest) || len(in.EvidenceRefs) == 0 || in.Mode == "repair" && in.ReleaseVersion != "" || in.Mode != "repair" && !isIdent(in.ReleaseVersion, 63, false, "_.-")), "supply release, repair or adopt with previewDigest, evidenceRefs and releaseVersion except for repair"},
		chk{(c.Kind == "review" || c.Kind == "vote") && (!isHex64(in.ApprovalDigest) || in.Mode != "reject" && in.Mode != "approve" && !(c.Kind == "review" && in.Mode == "withdraw")), "review the exact approvalDigest with approve, reject or a proposal withdrawal"},
		chk{c.Kind == "vote" && (in.BaseRevision < 1 || in.Epoch < 1 || in.RunID == "" || in.StepID == "" || in.Iteration < 1 || len(in.EvidenceRefs) == 0), "review requires current run, epoch, revision, step, iteration and external evidence reference"},
		chk{c.Kind == "coordinate" && (in.RunID == "" || in.BaseRevision < 1 || in.Epoch < 1 || blank(in.Reason) || !oneOf(in.Mode, "claim", "renew", "offer", "accept", "withdraw", "release")), "run coordination requires current run, revision, epoch, mode and reason"},
		chk{c.Kind == "coordinate" && in.Mode == "offer" && (len(in.Assignee) > 253 || blank(in.Assignee) || strings.ContainsAny(in.Assignee, " \r\n\t\x00")), "offer requires the exact recipient identity"},
		chk{c.Kind == "coordinate" && in.Mode != "offer" && in.Assignee != "", "assignee only applies to offer"},
		chk{c.Kind == "coordinate" && in.LeaseSeconds != 0 && (in.LeaseSeconds < 5 || in.LeaseSeconds > 3600 || !oneOf(in.Mode, "claim", "renew", "accept")), "claim, renew or accept may set a 5..3600 second lease"},
		chk{c.Kind == "delivery" && !oneOf(in.Lane, "", "standard", "incident"), "lane must be standard or incident"},
		chk{c.Kind == "delivery" && (blank(in.Reason) || len(in.EventID) > 80), "a delivery change requires a reason and a valid event ID if supplied"},
		chk{c.Kind == "delivery" && !okDeliv, "use isolate with the current eventId, replay with matching route fingerprints, or migrate with distinct old and new fingerprints"},
		chk{(c.Kind == "subscribe" || c.Kind == "unsubscribe") && ((!(c.Kind == "unsubscribe" && in.Subscription == "_inbox") && !isIdent(in.Subscription, 63, true, "-")) || len(in.Cursor) > 80), "supply a valid subscription name and optional starting cursor"},
		chk{(c.Kind == "subscribe" || c.Kind == "unsubscribe") && badEv, "invalid or repeated event type"},
		chk{c.Kind == "inboxAck" && (in.Cursor == "" || len(in.Cursor) > 80 || in.Subscription != "" && !isIdent(in.Subscription, 63, true, "-") || in.ReconcileDigest != "" && !isHex64(in.ReconcileDigest)), "supply the target cursor from agent_inbox and any required reconciliation digest"},
		chk{c.Kind == "repair" && (!isHex64(in.PreviewDigest) || blank(in.Reason)), "repair requires previewDigest and reason"},
		chk{c.Kind == "adopt" && (!isIdent(in.ReleaseVersion, 63, false, "_.-") || !isHex64(in.PreviewDigest) || blank(in.Reason)), "adoption requires releaseVersion, previewDigest and reason"},
		chk{c.Kind == "register" && (!isIdent(in.ReleaseVersion, 63, false, "_.-") || len(in.Image) > 326 || !isPinnedImage(in.Image)), "registration requires releaseVersion and an image pinned by SHA-256"},
		chk{c.Kind == "release" && (!isIdent(in.ReleaseVersion, 63, false, "_.-") || !isHex64(in.PreviewDigest)), "release requires a catalog releaseVersion and previewDigest"},
		chk{c.Kind == "manage" && (!oneOf(in.Mode, "active", "suspended", "archived") || !isHex64(in.AppDigest) || blank(in.Reason)), "manage requires mode, current appDigest and reason"},
		chk{c.Kind == "operation" && (in.Action == nil || in.Timeout < 0 || in.Timeout > 86400), "operation requires an action and valid timeoutSeconds"},
		chk{c.Kind == "operation" && in.RunID == "" && (in.Epoch != 0 || in.BaseRevision != 0), "a new operation has no prior control or revision"},
		chk{c.Kind == "operation" && in.Action != nil && in.Action.Type == "rollback" && (in.RunID == "") == (in.Action.SourceRunID == ""), "use either the current runId or an explicit sourceRunId"},
		chk{c.Kind == "operation" && in.Action != nil && in.Action.Type == "rollback" && in.Action.SourceRunID != "" && !isIdent(in.Action.SourceRunID, 63, true, "-"), "invalid sourceRunId"},
		chk{c.Kind == "operation" && in.RunID != "" && in.Action != nil && oneOf(in.Action.Type, "decision", "wait"), "a delegated operation must be executable"},
		chk{c.Kind == "control" && !oneOf(in.Control, "pause", "resume", "takeover", "renew", "handback", "cancel", "rollback", "resolve"), "unknown control action"},
		chk{c.Kind == "control" && in.ResumeAt != nil && !oneOf(in.Control, "handback", "resume"), "resumeAt only applies to handback or resume"},
		chk{c.Kind == "control" && in.CancelActive && !oneOf(in.Control, "takeover", "pause", "cancel", "handback", "rollback"), "cancelActive is not valid here"},
		chk{c.Kind == "control" && (in.OperationID != "" || in.Resolution != "" || in.Evidence != "") && in.Control != "resolve", "evidence only applies to resolve"},
		chk{c.Kind == "decide" && (in.StepID == "" || in.Iteration < 1 || !oneOf(in.Decision, "continue", "takeover", "rollback", "stop")), "decision requires stepId, iteration and continue, takeover, rollback or stop"},
		chk{in.BusinessVerdict != "" && (!oneOf(in.BusinessVerdict, "Passed", "Failed", "Inconclusive") || blank(in.Reason) || len(in.EvidenceRefs) == 0 || in.Decision == ""), "a businessVerdict requires Passed, Failed or Inconclusive, a reason, evidenceRefs and a final decision"},
		chk{in.BusinessVerdict != "" && ((in.Decision == "continue") != (in.BusinessVerdict == "Passed") || in.Decision == "takeover"), "when declaring a verdict use Passed for continue, Failed or Inconclusive for rollback or stop"},
		chk{c.Kind != "coordinate" && (in.LeaseSeconds < 0 || in.LeaseSeconds > 86400), "leaseSeconds must be in 1..86400"},
		chk{c.Kind != "coordinate" && in.LeaseSeconds != 0 && in.Control != "renew" && in.Control != "takeover" && in.Decision != "takeover", "leaseSeconds not applicable"},
	)
}
func (op Operation) ValidateReply(raw json.RawMessage, args Args, mutationID string) error {
	compile, _ := replySchemas.LoadOrStore(op.Name, sync.OnceValues(func() (*jsonschema.Resolved, error) {
		var s jsonschema.Schema
		data, err := json.Marshal(op.successSchema())
		if err == nil && json.Unmarshal(data, &s) == nil {
			return s.Resolve(nil)
		}
		return nil, err
	}))
	shape, err := compile.(func() (*jsonschema.Resolved, error))()
	var val map[string]any
	if err == nil && json.Unmarshal(raw, &val) == nil {
		err = shape.Validate(val)
	} else if err == nil {
		err = json.Unmarshal(raw, &val)
	}
	if err != nil {
		return err
	}
	expectedID := map[bool]string{false: mutationID, true: args.RequestID}[op.Name == "request_get"]
	switch {
	case expectedID != "" && val["requestId"] != expectedID || op.Name == "request_get" && expectedID == "" && val["items"] == nil || op.Preview(args) && val["allowed"] == nil:
		return errors.New("reply does not identify the requested operation")
	case args.RunID != "" && (mutationID != "" || op.Name == "run_context" || op.Name == "run_watch") && val["runId"] != args.RunID:
		return errors.New("reply identifies another run")
	}
	return nil
}
