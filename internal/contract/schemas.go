package contract

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	v "agentcd/api/v1alpha1"
)

type (
	schema    = map[string]any
	schemaSet struct{ in, out, succ map[string]schema }
)

func js(raw string) (m schema) { _ = json.Unmarshal([]byte(raw), &m); return m }
func of[T any]() schema        { return infer(reflect.TypeFor[T]()) }
func arrayOf(s schema) schema  { return schema{"type": "array", "items": s} }
func required(f string) schema { return schema{"required": strings.Fields(f)} }
func receiptFields() schema {
	return js(`{"required":["requestId","runId","expiresAt","replayed","commandState"],"allOf":[{"if":{"properties":{"commandState":{"const":"Applied"}},"required":["commandState"]},"then":{"required":["cursor","controlEpoch","runState","finished","outcome"]}}]}`)
}
func commandProperties() schema {
	return props("archived:b leaseUntil:t replayed:b finished:b outcome:out rollbackLimits:rl runId:t externalTaskId:t requestId:t expiresAt:t operationId:t cursor:t runState:t appliedRevision:i controlEpoch:i controlMode:e(Managed|Delegated|Draining|Suspended) commandState:e(Pending|Applied)")
}
func errorShape() schema {
	e, _ := buildNamed("err")
	return schema{"type": "object", "required": []string{"error"}, "properties": schema{"error": e}, "additionalProperties": false}
}
func (op Operation) Schema() schema { return cachedOr(cachedSchemas().in, op.Name, op.buildSchema) }
func (op Operation) successSchema() schema {
	return cachedOr(cachedSchemas().succ, op.Name, op.buildSuccessSchema)
}
func (op Operation) OutputSchema() schema {
	return cachedOr(cachedSchemas().out, op.Name, func() schema {
		return schema{"type": "object", "oneOf": []schema{op.buildSuccessSchema(), errorShape()}}
	})
}
func OpenAPI(version string) map[string]any {
	b := maps.Clone(openAPIBase())
	b["info"] = schema{"title": "AgentCD", "version": version}
	return b
}
func cachedOr(m map[string]schema, k string, fb func() schema) schema {
	if s, ok := m[k]; ok {
		return s
	}
	return fb()
}
func objects(req string, p schema) schema {
	s := schema{"type": "object"}
	if req != "" {
		s["required"] = strings.Fields(req)
	}
	if len(p) > 0 {
		s["properties"] = p
	}
	return s
}

var (
	argsPropsOnce = sync.OnceValue(func() schema { return of[Args]()["properties"].(schema) })
	cachedSchemas = sync.OnceValue(func() schemaSet {
		s, errS := schemaSet{make(map[string]schema, len(Operations)), make(map[string]schema, len(Operations)), make(map[string]schema, len(Operations))}, errorShape()
		for _, op := range Operations {
			ok := op.buildSuccessSchema()
			s.in[op.Name], s.succ[op.Name], s.out[op.Name] = op.buildSchema(), ok, schema{"type": "object", "oneOf": []schema{ok, errS}}
		}
		return s
	})
	openAPIBase = sync.OnceValue(buildOpenAPIBase)
	refTypes    = func() map[string]reflect.Type {
		m := map[string]reflect.Type{}
		for _, x := range []any{v.Target{}, v.Protection{}, v.ArtifactPolicy{}, v.ApprovalPolicy{}, v.Approval{}, v.PatrolPolicy{}, v.Retention{}, v.JobEffect{}, v.EventDelivery{}, v.DeliveryEvent{}, v.DeadLetter{}, v.Redrive{}, v.RouteTransfer{}, v.GateReview{}, v.Finding{}, v.PendingWork{}, v.AdoptionCandidate{}, v.TemplateRisk{}, v.Registration{}} {
			m[reflect.TypeOf(x).Name()] = reflect.TypeOf(x)
		}
		return m
	}()
	primSchemas = map[string]schema{
		"s": {"type": "string"}, "i": {"type": "integer"}, "b": {"type": "boolean"}, "o": {"type": "object"}, "t": {"type": "string", "minLength": 1}, "n": {"type": "integer", "minimum": 0}, "d": {"type": "string", "format": "date-time"},
		"as": {"type": "array", "items": schema{"type": "string"}}, "at": {"type": "array", "items": schema{"type": "string", "minLength": 1}}, "ao": {"type": "array", "items": schema{"type": "object"}},
		"hex": {"type": "string", "pattern": "^[0-9a-f]{64}$"}, "ver": {"type": "string", "pattern": "^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$"}, "pct": {"type": "integer", "minimum": 0, "maximum": 100},
	}
	fieldOverlay = func() map[string]schema {
		m := map[string]schema{"percentages": {"maxItems": 7, "items": schema{"type": "integer", "minimum": 0, "maximum": 100}}}
		for k, val := range js(`{"needs":{"type":["array","null"],"description":"Omit to depend on the previous step. [] starts an independent branch. Each dependency must be earlier in the plan."},"percent":{"minimum":0,"maximum":100},"minReady":{"minimum":1,"maximum":10000},"drainSeconds":{"minimum":1,"maximum":240},"strategy":{"enum":["blueGreen","canary"]},"previewDigest":{"pattern":"^[0-9a-f]{64}$"},"approvalDigest":{"pattern":"^[0-9a-f]{64}$"},"reconcileDigest":{"pattern":"^[0-9a-f]{64}$"},"cursor":{"description":"Opaque cursor from the same run. Reload run_context on expiration."},"waitSeconds":{"minimum":1,"maximum":30},"reason":{"maxLength":512},"limit":{"minimum":1,"maximum":100},"revision":{"minimum":1},"iteration":{"minimum":1},"baseRevision":{"minimum":1},"controlEpoch":{"minimum":1},"seconds":{"minimum":1,"maximum":86400},"leaseSeconds":{"minimum":1,"maximum":86400},"timeoutSeconds":{"minimum":1,"maximum":86400},"port":{"minimum":1,"maximum":65535},"replicas":{"minimum":0,"maximum":10000},"resumeAt":{"description":"Exact stepId and iteration. Use $end with iteration 1 after all branches finish, or rollback with cursor + 1 during a restore."},"externalTaskId":{"pattern":"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$","description":"External correlation key. Does not replace requestId."},"requestId":{"pattern":"^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$","description":"UTC timestamp YYYYMMDDThhmmssZ and unique suffix, separated by a hyphen. Saved before sending. Reuse after any ambiguous response."},"control":{"enum":["pause","resume","takeover","renew","handback","cancel","resolve"]},"businessVerdict":{"enum":["Passed","Failed","Inconclusive"],"description":"Caller assessment of this decision, with reason and evidenceRefs. Never derived from runState."},"decision":{"enum":["continue","takeover","stop"]},"resolution":{"enum":["Succeeded","Failed"]},"template":{"description":"Name of an administrator-registered Job template for this target."},"evidence":{"minLength":4,"maxLength":512,"description":"Reference to confirmed external completion evidence, without credentials."}}`) {
			m[k] = val.(schema)
		}
		return m
	}()
	opInput = map[string][3]string{
		"identity_get": {"view:e(permissions)"}, "app_inspect": {"view:e(all|summary|permissions|live|diagnosis)"}, "run_watch": {"until:e(change|action|decision|intervention|finished)"}, "run_context": {"until:e(change|action|decision|intervention|finished) view:e(summary|full)"},
		"archive_list": {"category:e(pins|runs)"}, "webhook_status": {"lane:e(standard|incident)"}, "app_control": {"mode:e(active|suspended|archived) appDigest:hex"}, "release_plan": {"releaseVersion:ver"}, "release_submit": {"releaseVersion:ver"},
		"approval_review": {"mode:e(approve|reject|withdraw)"}, "run_review": {"mode:e(approve|reject)"},
		"webhook_control":   {"lane:e(standard|incident) mode:e(replay|isolate|migrate) fromRoute:hex toRoute:hex", `{"eventId":{"type":"string","minLength":1,"maxLength":80}}`, `{"allOf":[{"if":{"properties":{"mode":{"const":"isolate"}},"required":["mode"]},"then":{"required":["eventId"]}},{"if":{"properties":{"mode":{"const":"migrate"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}},{"if":{"properties":{"mode":{"const":"replay"}},"required":["mode"]},"then":{"required":["fromRoute","toRoute"]}}]}`},
		"artifact_register": {"releaseVersion:ver", `{"image":{"type":"string","pattern":"^[A-Za-z0-9./_:-]+@sha256:[0-9a-f]{64}$","maxLength":326}}`},
		"approval_request":  {"mode:e(release|repair|adopt)", "", `{"allOf":[{"if":{"properties":{"mode":{"const":"release"}},"required":["mode"]},"then":{"required":["releaseVersion"]}},{"if":{"properties":{"mode":{"const":"adopt"}},"required":["mode"]},"then":{"required":["releaseVersion"]}}]}`},
		"run_coordinate":    {"mode:e(claim|renew|offer|accept|withdraw|release)", `{"leaseSeconds":{"type":"integer","minimum":5,"maximum":3600}}`, `{"allOf":[{"if":{"properties":{"mode":{"const":"offer"}},"required":["mode"]},"then":{"required":["assignee"]}}]}`},
		"run_control":       {"", "", `{"allOf":[{"if":{"properties":{"control":{"const":"resolve"}},"required":["control"]},"then":{"required":["operationId","resolution","evidence"]}},{"if":{"properties":{"control":{"const":"handback"}},"required":["control"]},"then":{"required":["resumeAt"]}},{"if":{"properties":{"control":{"const":"resume"}},"required":["control"]},"then":{"required":["resumeAt"]}}]}`},
		"release_rollback":  {"businessVerdict:e(Failed|Inconclusive)", "", `{"dependentRequired":{"businessVerdict":["reason","evidenceRefs"]},"oneOf":[{"required":["target","sourceRunId"],"propertyNames":{"type":"string","enum":["target","sourceRunId","externalTaskId","requestId","reason","evidenceRefs"]}},{"required":["runId","baseRevision","controlEpoch"],"propertyNames":{"type":"string","enum":["runId","baseRevision","controlEpoch","requestId","reason","evidenceRefs","cancelActive"]}},{"required":["runId","baseRevision","controlEpoch","stepId","iteration"],"propertyNames":{"type":"string","enum":["runId","baseRevision","controlEpoch","stepId","iteration","requestId","reason","evidenceRefs","businessVerdict"]}}]}`},
		"app_adopt":         {"mode:e(preview|apply) releaseVersion:ver", "", `{"allOf":[{"if":{"properties":{"mode":{"const":"apply"}},"required":["mode"]},"then":{"required":["previewDigest","reason","releaseVersion"]}},{"if":{"properties":{"mode":{"const":"preview"}}},"then":{"propertyNames":{"type":"string","enum":["target","mode","releaseVersion"]}}}]}`},
		"app_repair":        {"mode:e(preview|apply)", "", `{"allOf":[{"if":{"properties":{"mode":{"const":"apply"}},"required":["mode"]},"then":{"required":["previewDigest","reason"]}},{"if":{"properties":{"mode":{"const":"preview"}}},"then":{"propertyNames":{"type":"string","enum":["target","mode"]}}}]}`},
		"inbox_ack":         {"", `{"cursor":{"type":"string","description":"Per-target cursor returned by agent_inbox."}}`},
		"event_subscribe":   {"", `{"cursor":{"type":"string","description":"start, latest or an event ID from this target."},"subscription":{"type":"string","maxLength":63,"description":"Caller-owned DNS label within this application."}}`},
		"event_unsubscribe": {"", `{"subscription":{"type":"string","maxLength":63,"description":"Caller-owned name, or _inbox to retire this identity's default inbox checkpoint."}}`},
		"operation_submit":  {"", "", `{"oneOf":[{"required":["target"],"not":{"anyOf":[{"required":["runId"]},{"required":["baseRevision"]},{"required":["controlEpoch"]}]}},{"required":["runId","baseRevision","controlEpoch"],"not":{"required":["externalTaskId"]}}]}`},
		"run_decide":        {"", "", `{"dependentRequired":{"businessVerdict":["reason","evidenceRefs"]},"allOf":[{"if":{"properties":{"decision":{"const":"continue"}}},"then":{"properties":{"businessVerdict":{"const":"Passed"}}},"else":{"properties":{"businessVerdict":{"type":"string","enum":["Failed","Inconclusive"]}}}},{"if":{"properties":{"decision":{"const":"takeover"}}},"then":{"not":{"required":["businessVerdict"]}}}]}`},
		"agent_inbox":       {"view:e(events|pending|actionable)", "", `{"dependentRequired":{"namespace":["app"],"app":["namespace"]},"allOf":[{"if":{"required":["view"],"properties":{"view":{"const":"pending"}}},"then":{"propertyNames":{"type":"string","enum":["namespace","app","after","limit","view"]},"not":{"required":["namespace","after"]}}},{"if":{"type":"object","required":["view"],"properties":{"view":{"const":"actionable"}}},"then":{"not":{"anyOf":[{"required":["subscription"]},{"required":["namespace","after"]}]}}}]}`},
		"request_get":       {"view:e(unresolved|recent)", "", `{"dependentRequired":{"namespace":["app"],"app":["namespace"]},"oneOf":[{"required":["requestId"],"propertyNames":{"type":"string","enum":["requestId"]}},{"required":["view"],"not":{"required":["requestId"]}}]}`},
		"request_list":      {"view:e(unresolved|recent)", "", `{"dependentRequired":{"namespace":["app"],"app":["namespace"]}}`},
		"run_list":          {"", "", `{"dependentRequired":{"namespace":["app"],"app":["namespace"]}}`},
	}
	opOutput = map[string][3]string{
		"release_history":  {"target state items", "truncated:b next:s target:Target items:[runId,runState,candidate,result,createdAt;outcome:out]"},
		"request_list":     {"items", "items:req next:t"},
		"request_local":    {"items skipped", "next:s skipped:n items:[requestId,operation,digest,subjectFingerprint,cluster,server,createdAt]"},
		"run_list":         {"items", "next:s items:[runId,target,state,createdAt]"},
		"identity_get":     {"subject cluster", "extensions:as cluster:s subject:s requestIdTag:s"},
		"run_revision":     {"runId revision author plan", "plan:o"},
		"target_get":       {"target live", "target:o live:o drift:err allowedActions:as"},
		"approval_get":     {"target status required policy windowOpen", "target:Target required:i windowOpen:b canReview:b canWithdraw:b policy:ApprovalPolicy proposal:Approval status:e(None|Pending|Approved|Rejected|Withdrawn|Consumed|Expired)"},
		"artifact_list":    {"target total inactivePins items", "target:Target total:i inactivePins:i next:s items:[version,image,replicas,artifactDigest,origin;version:s image:s artifactDigest:s replicas:i runId:s registeredAt:s origin:e(declaration|registry|ci)] sync:o(;checkedAt:s matched:i scanned:i more:b added:i rejected:i error:s)"},
		"webhook_status":   {"target lane route items pending deadCount delivery", "target:Target route:s next:s maxAttempts:i maxPendingSeconds:i oldestSeconds:i pending:i deadCount:i incidentPending:i incidentDeadCount:i lane:e(standard|incident) items:[]DeadLetter head:DeliveryEvent delivery:EventDelivery replay:Redrive migration:RouteTransfer"},
		"app_inspect":      {"target", "target:Target state:o appDigest:s windowOpen:b canSubscribe:b rollbackLimits:rl canAdoptPlan:b canRegister:b application:o live:o stableVerified:b canPlan:b grants:as actions:act protection:Protection artifactPolicy:ArtifactPolicy approval:ApprovalPolicy adoptionCandidates:[]AdoptionCandidate patrol:PatrolPolicy retention:Retention lastReadiness:o(target,checkedAt,ready,rollbackReady) lastInspection:o(target,status,health,checkedAt,mode,differences,allowed) approvalStatus:o(;status:s proposal:o) issues:[code,recovery] rules:[;jobTemplates:[name,purpose,requireEvidence,effect;effect:JobEffect]] diagnosis:o(target,checkedAt,actions,issues;actions:[tool,arguments] issues:[code,recovery]) rollbackScope:e(ManagedKubernetesOnly)", `{"oneOf":[{"required":["state","appDigest","strategy","nextSlot","windowOpen"]},{"required":["checkedAt","latestSequence","actions","issues"]}]}`},
		"run_watch":        {"runId runState cursor controlEpoch appliedRevision finished reason timedOut changed attempts events", "appliedRevision:i controlEpoch:i finished:b archived:b changed:b timedOut:b runId:t runState:t cursor:t outcome:out externalTaskId:t reason:e(unchanged|timeout|change|decision|intervention|finished) control:o(mode,epoch;holder:t epoch:i leaseUntil:t reason:t mode:e(Managed|Draining|Delegated|Suspended) assignment:o(owner,until,status,reason)) attempts:[operationId,stepId,type,state,iteration,attempt;effect:JobEffect] events:[event,at,subject]", `{"allOf":[{"if":{"properties":{"changed":{"const":true}}},"then":{"required":["outcome","control"]}},{"if":{"properties":{"finished":{"const":true}}},"then":{"required":["outcome"]}}]}`},
		"run_context":      {"runId target runState cursor controlEpoch appliedRevision control finished archived issues actions blockingOperations outcome caller submittedBy", "appliedRevision:i controlEpoch:i finished:b archived:b changed:b timedOut:b runId:t runState:t cursor:t outcome:out externalTaskId:t reason:e(unchanged|timeout|change|decision|intervention|finished) control:o(mode,epoch;holder:t epoch:i leaseUntil:t reason:t mode:e(Managed|Draining|Delegated|Suspended) assignment:o(owner,until,status,reason)) attempts:[operationId,stepId,type,state,iteration,attempt;effect:JobEffect] target:Target rollbackLimits:rl blockingOperations:at remainingSteps:at actions:act cluster:s stageReadyAt:d routeAcceptedAt:d decisionDeadline:d reviews:[]GateReview stage:e(bootstrap|canary|blueGreen) repair:o(preview,policyVersion,actor,deadline) recentEvents:[event,at,subject] remaining:[stepId,type] issues:[code,recovery] assessmentHistory:[stepId,iteration,reportedBy,at,verdict,reason,evidenceRefs;verdict:e(Passed|Failed|Inconclusive)] run:o(runId,target,runState,control,steps,plan;plan:o(steps) control:o(mode,epoch) release:o(candidate,result,strategy) steps:[stepId,operationId,type,state,iteration,attempt;state:e(Ready|Started|Waiting|Succeeded|Failed|Unknown|Cancelled) job:o(name,template,interpreter,scriptDigest,image,identity)]) release:relC configuredTrafficPercent:pct", `{"oneOf":[{"required":["remainingSteps"]},{"required":["run","remaining","recentEvents","appliedChanges","attempts","assessmentHistory"]}],"allOf":[{"if":{"type":"object","required":["release"],"properties":{"actions":{"contains":{"type":"object","required":["choices"],"properties":{"choices":{"contains":{"const":"continue"}}}}}}},"then":{"type":"object","required":["actions"],"properties":{"actions":{"type":"array","items":{"if":{"type":"object","required":["choices"],"properties":{"choices":{"contains":{"const":"continue"}}}},"then":{"type":"object","required":["choiceInputs"],"properties":{"choiceInputs":{"type":"object","required":["continue"],"properties":{"continue":{"type":"object","required":["required"],"properties":{"required":{"const":["reason","evidenceRefs"]}}}}}}}}}}}}]}`},
		"release_plan":     {"target plan release allowed impacts findings rollbackScope", "target:Target allowed:b previewDigest:s baselines:ao optionalTemplateRisks:[]TemplateRisk findings:[]Finding impacts:[stepId,type,effect,recovery] plan:o(steps;steps:[stepId,action;action:o(type)]) rollbackScope:e(ManagedKubernetesOnly) release:relP", `{"if":{"properties":{"allowed":{"const":true}}},"then":{"required":["previewDigest"]}}`},
		"app_list":         {"items", "next:s items:al"},
		"agent_inbox":      {"items", "next:s items:ib"},
		"retention_status": {"target policy warning stateBytes stateLimit versions events history", "target:Target warning:b stateBytes:n stateLimit:n policy:Retention events:o(;floor:n latestSequence:n retained:n subscriptions:n webhookPending:n deadLetters:n delivery:EventDelivery incidentDelivery:EventDelivery) history:o(;runs:n archived:n truncated:b) versions:vers"},
		"archive_list":     {"target category items", "target:Target next:s category:e(pins|runs) items:arch"},
	}
	namedShapes = map[string][3]string{
		"err":  {"o:code message status retryable", "code:t message:s status:i retryable:b requestId:t"},
		"rl":   {"a:type reversibility count runId operationId template status receiptRecorded", ""},
		"req":  {"a:requestId target runId kind digest state createdAt expiresAt", "requestId:t runId:t target:Target kind:t digest:t state:e(Pending|Applied|Rejected)"},
		"al":   {"a:target", "target:Target error:err", `{"oneOf":[{"required":["state","appDigest","strategy","nextSlot"]},{"required":["error"]}]}`},
		"ib":   {"a:target", "target:Target cursor:s subscription:s reconciliation:o reconcileDigest:s latestSequence:i floor:i acknowledged:i error:err events:[]DeliveryEvent pending:[]PendingWork", `{"oneOf":[{"required":["events","cursor","acknowledged","latestSequence","floor"]},{"required":["pending"]},{"required":["error"]}],"dependentRequired":{"reconciliation":["reconcileDigest"],"reconcileDigest":["reconciliation"]}}`},
		"vers": {"o:", "declared:n registered:n limit:n remaining:n archivedIdentities:n", `{"properties":{"protected":{"type":["array","null"],"items":{"type":"string"}}}}`},
		"act":  {"a:tool arguments", "tool:t arguments:o required:at choices:at available:b requiresRole:e(approval|collaboration|operations|diagnostics|onboarding|management|artifacts|governance)", `{"properties":{"choiceInputs":{"type":"object","additionalProperties":{"type":"object","required":["required"],"properties":{"required":{"type":"array","items":{"type":"string","minLength":1}}}}}},"allOf":[{"if":{"properties":{"tool":{"const":"run_decide"}},"required":["tool"]},"then":{"required":["choices","required","choiceInputs"]}}]}`},
		"rel":  {"o:", "approvalPolicy:ApprovalPolicy approval:o(id,status,scope,approvalDigest,subject,deadline) artifactPolicy:ArtifactPolicy protection:Protection incident:o rollbackLimits:rl candidate:o(version;version:t) stable:o(version;version:t) strategy:e(blueGreen|canary) result:e(InProgress|Blocked|Restoring|Adopted|Promoted|Restored|RecoveryRequired|NotPromoted)", `{"properties":{"risk":{"type":"object","properties":{"onBreach":{"type":"string","enum":["rollback","pause"]},"onDecisionTimeout":{"type":"string","enum":["rollback","pause"]},"decisionTimeoutSeconds":{"type":"integer","minimum":1,"maximum":86400}}}}}`},
	}
	kindTypes = map[reflect.Kind]string{reflect.Int: "integer", reflect.Int64: "integer", reflect.Bool: "boolean"}
)

func buildNamed(k string) (schema, bool) {
	switch k {
	case "out":
		out := of[v.DeliveryOutcome]()
		maps.Copy(out["properties"].(schema), props("resourceVerification:e(Passed|NotVerified) verdictSource:e(ExternalAgent) businessVerdict:e(Passed|Failed|Inconclusive|NotEvaluated) deliveryOutcome:e(InProgress|Promoted|Adopted|Blocked|Restoring|Restored|NotPromoted|RecoveryRequired|Repaired|Completed|Failed|Cancelled) recovery:e(NotRequired|Required|Running|Succeeded|Failed|Cancelled)"))
		out["allOf"] = js(`{"a":[{"if":{"properties":{"deliveryOutcome":{"const":"Promoted"}},"required":["deliveryOutcome"]},"then":{"required":["stableVersion","requestedVersion"]}}]}`)["a"]
		return out, true
	case "relP", "relC":
		s, _ := buildNamed("rel")
		s["required"] = strings.Fields(map[string]string{"relP": "candidate risk strategy", "relC": "candidate result strategy"}[k])
		return s, true
	case "arch":
		return arrayOf(schema{"oneOf": []schema{objects("runId digest kind runState endedAt", props("runId:s kind:s digest:s runState:s endedAt:s release:rel")), of[v.Registration]()}}), true
	}
	def, ok := namedShapes[k]
	if !ok {
		return nil, false
	}
	s := objects(def[0][2:], props(def[1]))
	if def[2] != "" {
		ex := js(def[2])
		if ep, has := ex["properties"].(schema); has {
			maps.Copy(s["properties"].(schema), ep)
			delete(ex, "properties")
		}
		maps.Copy(s, ex)
	}
	if def[0][0] == 'a' {
		return arrayOf(s), true
	}
	return s, true
}
func parseType(k string) schema {
	if s, ok := primSchemas[k]; ok {
		return maps.Clone(s)
	}
	if s, ok := buildNamed(k); ok {
		return s
	}
	switch {
	case strings.HasPrefix(k, "e("):
		return schema{"type": "string", "enum": strings.Split(k[2:len(k)-1], "|")}
	case strings.HasPrefix(k, "o("):
		req, decl, _ := strings.Cut(k[2:len(k)-1], ";")
		return objects(strings.ReplaceAll(req, ",", " "), props(decl))
	case strings.HasPrefix(k, "[]"):
		return arrayOf(infer(refTypes[k[2:]]))
	case strings.HasPrefix(k, "["):
		req, decl, _ := strings.Cut(k[1:len(k)-1], ";")
		return arrayOf(objects(strings.ReplaceAll(req, ",", " "), props(decl)))
	}
	return infer(refTypes[k])
}
func props(decl string) schema {
	m, depth, start := schema{}, 0, 0
	for i := 0; i <= len(decl); i++ {
		if i == len(decl) || decl[i] == ' ' && depth == 0 {
			if k, kind, ok := strings.Cut(decl[start:i], ":"); ok {
				m[k] = parseType(kind)
			}
			start = i + 1
		} else if decl[i] == '(' || decl[i] == '[' {
			depth++
		} else if decl[i] == ')' || decl[i] == ']' {
			depth--
		}
	}
	return m
}
func buildOpenAPIBase() schema {
	paths, jBody := schema{}, func(desc string, s schema) schema {
		return schema{"description": desc, "content": schema{"application/json": schema{"schema": s}}}
	}
	for _, op := range Operations {
		if op.Method == "LOCAL" {
			continue
		}
		spec := op.buildSchema()
		p, req, params := spec["properties"].(schema), []string(nil), []schema(nil)
		req, _ = spec["required"].([]string)
		for _, name := range op.httpFields() {
			where, wire := "", name
			if strings.Contains(op.Path, "{"+name+"}") {
				where = "path"
			} else if op.Method == "GET" {
				where = "query"
			} else if name == "requestId" {
				where, wire = "header", "Idempotency-Key"
			} else {
				continue
			}
			params = append(params, schema{"in": where, "name": wire, "required": where == "path" || where == "header" && op.Kind != "adopt" && op.Kind != "repair" || slices.Contains(req, name), "schema": p[name]})
			delete(p, name)
			req = slices.DeleteFunc(req, func(f string) bool { return f == name })
		}
		if delete(spec, "required"); len(req) > 0 {
			spec["required"] = req
		}
		shape := op.buildSuccessSchema()
		if op.Name == "request_get" {
			delete(shape, "oneOf")
			maps.Copy(shape, receiptFields())
		}
		responses := schema{"200": jBody("Observed state or the result of a replay", shape), "default": jBody("Structured command or transport error", schema{"$ref": "#/components/schemas/Error"})}
		method := schema{"operationId": op.Name, "description": op.Description, "responses": responses}
		if len(params) > 0 {
			method["parameters"] = params
		}
		if op.Method == "POST" || op.Method == "PATCH" {
			method["requestBody"] = schema{"required": true, "content": schema{"application/json": schema{"schema": spec}}}
		}
		if op.Kind != "" {
			acc := shape
			if op.Kind == "repair" || op.Kind == "adopt" {
				acc = maps.Clone(shape)
				delete(acc, "oneOf")
				maps.Copy(acc, receiptFields())
			}
			r202 := jBody("Persisted request. Check runState and commandState before advancing.", acc)
			r202["headers"], responses["202"] = schema{"Location": schema{"schema": schema{"type": "string"}}}, r202
		}
		if paths[op.Path] == nil {
			paths[op.Path] = schema{}
		}
		paths[op.Path].(schema)[strings.ToLower(op.Method)] = method
	}
	base := js(`{"openapi":"3.1.0","security":[{"agentToken":[]}],"components":{"securitySchemes":{"agentToken":{"type":"http","scheme":"bearer","description":"Kubernetes token for the configured AgentCD audience"}}}}`)
	base["paths"], base["components"].(schema)["schemas"] = paths, schema{"Error": errorShape()}
	return base
}
func infer(t reflect.Type) schema {
	if t.PkgPath() == "time" && t.Name() == "Time" {
		return schema{"type": "string", "format": "date-time"}
	}
	switch t.Kind() {
	case reflect.Pointer:
		return infer(t.Elem())
	case reflect.Map:
		return schema{"type": "object", "additionalProperties": infer(t.Elem())}
	case reflect.Slice:
		return arrayOf(infer(t.Elem()))
	case reflect.Struct:
		p, req := schema{}, []string(nil)
		for i := range t.NumField() {
			if f := t.Field(i); f.Anonymous {
				maps.Copy(p, infer(f.Type)["properties"].(schema))
			} else if name, flags, _ := strings.Cut(f.Tag.Get("json"), ","); name != "-" && name != "" {
				item := schema{"type": "object", "description": "Plan active when this request encountered a revision conflict."}
				if name != "currentPlan" {
					item = infer(f.Type)
					maps.Copy(item, fieldOverlay[name])
					if name == "evidenceRefs" {
						item["maxItems"], item["items"].(schema)["maxLength"] = 8, 256
					}
				}
				p[name] = item
				if flags != "omitzero" && flags != "omitempty" && name != "needs" {
					req = append(req, name)
				}
			}
		}
		res := objects("", p)
		res["additionalProperties"] = false
		if len(req) > 0 {
			res["required"] = req
		}
		if t == reflect.TypeFor[v.Action]() {
			var variants []schema
			var names []string
			for _, name := range slices.Sorted(maps.Keys(v.Actions)) {
				if name == "rollback" {
					continue
				}
				names = append(names, name)
				af := v.Actions[name]
				vnt := schema{"properties": schema{"type": schema{"const": name}}, "propertyNames": schema{"enum": strings.Fields("type " + af.Required + " " + af.Optional)}}
				if af.Required != "" {
					vnt["required"] = strings.Fields(af.Required)
				}
				if name == "drain" {
					maps.Copy(vnt["properties"].(schema), js(`{"track":{"type":"string","enum":["stable","candidate"]},"seconds":{"type":"integer","minimum":1,"maximum":240}}`))
				}
				if name == "configure" {
					vnt["anyOf"] = []schema{required("configMap"), required("secret")}
				}
				variants = append(variants, vnt)
			}
			res["oneOf"], p["type"].(schema)["enum"] = variants, names
			delete(p, "sourceRunId")
		}
		return res
	default:
		if typ := kindTypes[t.Kind()]; typ != "" {
			return schema{"type": typ}
		}
		return schema{"type": "string"}
	}
}
func (op Operation) buildSchema() schema {
	all, info, p := argsPropsOnce(), infoOf(opIndex, op.Name), schema{}
	for _, field := range info.names {
		p[field] = all[field]
	}
	res := objects("", p)
	res["additionalProperties"] = false
	if len(info.req) > 0 {
		res["required"] = slices.Clone(info.req)
	}
	cfg := opInput[op.Name]
	maps.Copy(p, props(cfg[0]))
	if cfg[1] != "" {
		maps.Copy(p, js(cfg[1]))
	}
	if op.Name == "event_subscribe" {
		p["eventTypes"] = schema{"type": "array", "items": schema{"type": "string", "enum": v.EventTypes}, "uniqueItems": true, "maxItems": len(v.EventTypes)}
	}
	if cfg[2] != "" {
		maps.Copy(res, js(cfg[2]))
	}
	return res
}
func (op Operation) buildSuccessSchema() schema {
	out := op.successBody()
	out["not"] = required("error")
	return out
}
func (op Operation) successBody() schema {
	if def, ok := opOutput[op.Name]; ok {
		out := objects(def[0], props(def[1]))
		if def[2] != "" {
			maps.Copy(out, js(def[2]))
		}
		return out
	}
	if op.Name == "rollback_readiness" {
		return objects("target mode checkedAt generation checks ready rollbackReady rollbackScope", of[v.Readiness]()["properties"].(schema))
	}
	p := commandProperties()
	switch op.Name {
	case "app_adopt", "app_repair":
		prev := "target stable appDigest allowed"
		if op.Name == "app_adopt" {
			maps.Copy(p, props("appDigest:s allowed:b previewDigest:s stable:o(version,image,replicas,artifactDigest,slot,runId)"))
		} else {
			prev = "target status health checkedAt mode differences allowed"
			maps.Copy(p, of[v.Inspection]()["properties"].(schema))
		}
		p["target"] = of[v.Target]()
		pr := required(prev)
		pr["if"], pr["then"] = schema{"properties": schema{"allowed": schema{"const": true}}}, required("previewDigest")
		return schema{"type": "object", "properties": p, "oneOf": []schema{pr, receiptFields()}}
	case "request_get":
		p["items"], _ = buildNamed("req")
		p["next"] = schema{"type": "string", "minLength": 1}
		return schema{"type": "object", "properties": p, "oneOf": []schema{receiptFields(), required("items")}}
	}
	out := receiptFields()
	out["type"], out["properties"] = "object", p
	return out
}
