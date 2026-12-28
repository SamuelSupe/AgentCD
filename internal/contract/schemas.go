package contract

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	v "agentcd/api/v1alpha1"
)

type schema = map[string]any
type schemaSet struct{ in, out, succ map[string]schema }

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
	refTypes    = map[string]reflect.Type{}
	primSchemas = map[string]schema{
		"s": {"type": "string"}, "i": {"type": "integer"}, "b": {"type": "boolean"}, "o": {"type": "object"},
		"t": {"type": "string", "minLength": 1}, "n": {"type": "integer", "minimum": 0},
		"d": {"type": "string", "format": "date-time"}, "as": {"type": "array", "items": schema{"type": "string"}},
		"at": {"type": "array", "items": schema{"type": "string", "minLength": 1}}, "ao": {"type": "array", "items": schema{"type": "object"}},
		"hex": {"type": "string", "pattern": "^[0-9a-f]{64}$"}, "ver": {"type": "string", "pattern": "^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$"},
	}
)

func init() {
	for _, x := range []any{
		v.Target{}, v.Protection{}, v.ArtifactPolicy{}, v.ApprovalPolicy{}, v.Approval{}, v.PatrolPolicy{},
		v.Retention{}, v.JobEffect{}, v.EventDelivery{}, v.DeliveryEvent{}, v.DeadLetter{}, v.Redrive{},
		v.RouteTransfer{}, v.GateReview{}, v.Finding{}, v.PendingWork{}, v.AdoptionCandidate{}, v.TemplateRisk{}, v.Registration{},
	} {
		t := reflect.TypeOf(x)
		refTypes[t.Name()] = t
	}
}

func (op Operation) Schema() schema {
	if s, ok := cachedSchemas().in[op.Name]; ok {
		return s
	}
	return op.buildSchema()
}
func (op Operation) OutputSchema() schema {
	if s, ok := cachedSchemas().out[op.Name]; ok {
		return s
	}
	return schema{"type": "object", "oneOf": []schema{op.buildSuccessSchema(), errorShape()}}
}
func (op Operation) successSchema() schema {
	if s, ok := cachedSchemas().succ[op.Name]; ok {
		return s
	}
	return op.buildSuccessSchema()
}
func OpenAPI(version string) map[string]any {
	b := openAPIBase()
	return schema{"openapi": b["openapi"], "info": schema{"title": "AgentCD", "version": version}, "paths": b["paths"], "security": b["security"], "components": b["components"]}
}

func buildOpenAPIBase() schema {
	paths := schema{}
	jsonBody := func(desc string, s schema) schema {
		return schema{"description": desc, "content": schema{"application/json": schema{"schema": s}}}
	}
	for _, op := range Operations {
		if op.Method == "LOCAL" {
			continue
		}
		spec := op.buildSchema()
		p := spec["properties"].(schema)
		req, _ := spec["required"].([]string)
		var params []schema
		for _, name := range op.httpFields() {
			where, wire := "", name
			switch {
			case strings.Contains(op.Path, "{"+name+"}"):
				where = "path"
			case op.Method == "GET":
				where = "query"
			case name == "requestId":
				where, wire = "header", "Idempotency-Key"
			default:
				continue
			}
			params = append(params, schema{"in": where, "name": wire, "required": where == "path" || where == "header" && op.Kind != "adopt" && op.Kind != "repair" || slices.Contains(req, name), "schema": p[name]})
			delete(p, name)
			req = slices.DeleteFunc(req, func(f string) bool { return f == name })
		}
		if len(req) == 0 {
			delete(spec, "required")
		} else {
			spec["required"] = req
		}
		shape := op.buildSuccessSchema()
		if op.Name == "request_get" {
			delete(shape, "oneOf")
			maps.Copy(shape, receiptFields())
		}
		responses := schema{"200": jsonBody("Observed state or the result of a replay", shape), "default": jsonBody("Structured command or transport error", schema{"$ref": "#/components/schemas/Error"})}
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
			r202 := jsonBody("Persisted request. Check runState and commandState before advancing.", acc)
			r202["headers"] = schema{"Location": schema{"schema": schema{"type": "string"}}}
			responses["202"] = r202
		}
		if paths[op.Path] == nil {
			paths[op.Path] = schema{}
		}
		paths[op.Path].(schema)[strings.ToLower(op.Method)] = method
	}
	return schema{
		"openapi": "3.1.0", "paths": paths, "security": []schema{{"agentToken": []string{}}},
		"components": schema{"securitySchemes": schema{"agentToken": schema{"type": "http", "scheme": "bearer", "description": "Kubernetes token for the configured AgentCD audience"}}, "schemas": schema{"Error": errorShape()}},
	}
}

func of[T any]() schema                { return infer(reflect.TypeFor[T]()) }
func arrayOf(items schema) schema      { return schema{"type": "array", "items": items} }
func enumerated(opts ...string) schema { return schema{"type": "string", "enum": opts} }
func required(fields string) schema    { return schema{"required": strings.Fields(fields)} }
func ifProp(k, val string, then schema) schema {
	return schema{"if": schema{"properties": schema{k: schema{"const": val}}}, "then": then}
}
func requireWhen(key, value string, fields ...string) schema {
	return schema{"if": schema{"properties": schema{key: schema{"const": value}}, "required": []string{key}}, "then": schema{"required": fields}}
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

func splitTop(s string) (out []string) {
	depth, start := 0, -1
	for i := range len(s) {
		if c := s[i]; c == '(' || c == '[' {
			depth++
		} else if c == ')' || c == ']' {
			depth--
		} else if depth == 0 && c == ' ' {
			if start >= 0 {
				out, start = append(out, s[start:i]), -1
			}
			continue
		}
		if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		out = append(out, s[start:])
	}
	return out
}

func parseType(kind string) schema {
	if s, ok := primSchemas[kind]; ok {
		return maps.Clone(s)
	}
	switch kind {
	case "err":
		return errorProp()
	case "out":
		return outcomeShape()
	case "rl":
		return arrayOf(objects("type reversibility count runId operationId template status receiptRecorded", nil))
	case "act":
		return actionableShape()
	case "req":
		return requestRows()
	case "rel":
		return releaseShape()
	}
	switch {
	case strings.HasPrefix(kind, "e("):
		return enumerated(strings.Split(kind[2:len(kind)-1], "|")...)
	case strings.HasPrefix(kind, "o("):
		req, decl, _ := strings.Cut(kind[2:len(kind)-1], ";")
		return objects(strings.ReplaceAll(req, ",", " "), props(decl))
	case strings.HasPrefix(kind, "[]"):
		return arrayOf(infer(refTypes[kind[2:]]))
	case strings.HasPrefix(kind, "["):
		req, decl, _ := strings.Cut(kind[1:len(kind)-1], ";")
		return arrayOf(objects(strings.ReplaceAll(req, ",", " "), props(decl)))
	}
	return infer(refTypes[kind])
}

func props(decl string, extra ...schema) schema {
	m := schema{}
	for _, pair := range splitTop(decl) {
		k, kind, _ := strings.Cut(pair, ":")
		m[k] = parseType(kind)
	}
	for _, e := range extra {
		maps.Copy(m, e)
	}
	return m
}

var fieldOverlay = map[string]schema{
	"needs":   {"type": []string{"array", "null"}, "description": "Omit to depend on the previous step. [] starts an independent branch. Each dependency must be earlier in the plan."},
	"percent": {"minimum": 0, "maximum": 100}, "minReady": {"minimum": 1, "maximum": 10000}, "drainSeconds": {"minimum": 1, "maximum": 240},
	"percentages": {"maxItems": 7, "items": schema{"type": "integer", "minimum": 0, "maximum": 100}},
	"strategy":    {"enum": []string{"blueGreen", "canary"}}, "previewDigest": {"pattern": "^[0-9a-f]{64}$"}, "approvalDigest": {"pattern": "^[0-9a-f]{64}$"}, "reconcileDigest": {"pattern": "^[0-9a-f]{64}$"},
	"cursor": {"description": "Opaque cursor from the same run. Reload run_context on expiration."}, "waitSeconds": {"minimum": 1, "maximum": 30}, "reason": {"maxLength": 512}, "limit": {"minimum": 1, "maximum": MaxPageSize},
	"revision": {"minimum": 1}, "iteration": {"minimum": 1}, "baseRevision": {"minimum": 1}, "controlEpoch": {"minimum": 1},
	"seconds": {"minimum": 1, "maximum": 86400}, "leaseSeconds": {"minimum": 1, "maximum": 86400}, "timeoutSeconds": {"minimum": 1, "maximum": 86400},
	"port": {"minimum": 1, "maximum": 65535}, "replicas": {"minimum": 0, "maximum": 10000},
	"resumeAt":        {"description": "Exact stepId and iteration. Use $end with iteration 1 after all branches finish, or rollback with cursor + 1 during a restore."},
	"externalTaskId":  {"pattern": ExternalTaskPattern, "description": "External correlation key. Does not replace requestId."},
	"requestId":       {"pattern": "^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$", "description": "UTC timestamp YYYYMMDDThhmmssZ and unique suffix, separated by a hyphen. Saved before sending. Reuse after any ambiguous response."},
	"control":         {"enum": []string{"pause", "resume", "takeover", "renew", "handback", "cancel", "resolve"}},
	"businessVerdict": {"enum": []string{"Passed", "Failed", "Inconclusive"}, "description": "Caller assessment of this decision, with reason and evidenceRefs. Never derived from runState."},
	"decision":        {"enum": []string{"continue", "takeover", "stop"}}, "resolution": {"enum": []string{"Succeeded", "Failed"}},
	"template": {"description": "Name of an administrator-registered Job template for this target."},
	"evidence": {"minLength": 4, "maxLength": 512, "description": "Reference to confirmed external completion evidence, without credentials."},
}

func infer(t reflect.Type) schema {
	if t.PkgPath() == "time" && t.Name() == "Time" {
		return schema{"type": "string", "format": "date-time"}
	}
	if t.Kind() == reflect.Pointer {
		return infer(t.Elem())
	}
	switch t.Kind() {
	case reflect.Struct:
		p, req := schema{}, []string(nil)
		for i := range t.NumField() {
			f := t.Field(i)
			if f.Anonymous {
				maps.Copy(p, infer(f.Type)["properties"].(schema))
				continue
			}
			if name, flags, _ := strings.Cut(f.Tag.Get("json"), ","); name != "-" && name != "" {
				var item schema
				if name == "currentPlan" {
					item = schema{"type": "object", "description": "Plan active when this request encountered a revision conflict."}
				} else {
					item = infer(f.Type)
					if ov, ok := fieldOverlay[name]; ok {
						maps.Copy(item, ov)
					}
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
		res := schema{"type": "object", "properties": p, "additionalProperties": false}
		if len(req) > 0 {
			res["required"] = req
		}
		if t == reflect.TypeFor[v.Action]() {
			actionShape(res)
		}
		return res
	case reflect.Map:
		return schema{"type": "object", "additionalProperties": infer(t.Elem())}
	case reflect.Slice:
		return arrayOf(infer(t.Elem()))
	case reflect.Int, reflect.Int64:
		return schema{"type": "integer"}
	case reflect.Bool:
		return schema{"type": "boolean"}
	default:
		return schema{"type": "string"}
	}
}

func actionShape(res schema) {
	var variants []schema
	var names []string
	for _, name := range slices.Sorted(maps.Keys(v.Actions)) {
		if name == "rollback" {
			continue
		}
		names = append(names, name)
		af := v.Actions[name]
		variant := schema{"properties": schema{"type": schema{"const": name}}, "propertyNames": schema{"enum": strings.Fields("type " + af.Required + " " + af.Optional)}}
		if af.Required != "" {
			variant["required"] = strings.Fields(af.Required)
		}
		if name == "drain" {
			vp := variant["properties"].(schema)
			vp["track"], vp["seconds"] = enumerated("stable", "candidate"), schema{"type": "integer", "minimum": 1, "maximum": 240}
		}
		if name == "configure" {
			variant["anyOf"] = []schema{required("configMap"), required("secret")}
		}
		variants = append(variants, variant)
	}
	res["oneOf"] = variants
	p := res["properties"].(schema)
	delete(p, "sourceRunId")
	p["type"].(schema)["enum"] = names
}

var opPropOverrides = map[string]string{
	"identity_get": "view:e(permissions)", "app_inspect": "view:e(all|summary|permissions|live|diagnosis)",
	"run_watch": "until:e(change|action|decision|intervention|finished)", "run_context": "until:e(change|action|decision|intervention|finished) view:e(summary|full)",
	"archive_list": "category:e(pins|runs)", "webhook_status": "lane:e(standard|incident)",
	"webhook_control": "lane:e(standard|incident) mode:e(replay|isolate|migrate) fromRoute:hex toRoute:hex",
	"app_control":     "mode:e(active|suspended|archived) appDigest:hex", "release_plan": "releaseVersion:ver", "release_submit": "releaseVersion:ver",
	"artifact_register": "releaseVersion:ver", "approval_request": "mode:e(release|repair|adopt)",
	"approval_review": "mode:e(approve|reject|withdraw)", "run_review": "mode:e(approve|reject)",
	"run_coordinate": "mode:e(claim|renew|offer|accept|withdraw|release)", "release_rollback": "businessVerdict:e(Failed|Inconclusive)",
	"app_adopt": "mode:e(preview|apply) releaseVersion:ver", "app_repair": "mode:e(preview|apply)",
	"agent_inbox": "view:e(events|pending|actionable)", "request_get": "view:e(unresolved|recent)", "request_list": "view:e(unresolved|recent)",
}
var opReqWhen = map[string][][3]string{
	"webhook_control":  {{"mode", "isolate", "eventId"}, {"mode", "migrate", "fromRoute toRoute"}, {"mode", "replay", "fromRoute toRoute"}},
	"approval_request": {{"mode", "release", "releaseVersion"}, {"mode", "adopt", "releaseVersion"}},
	"run_coordinate":   {{"mode", "offer", "assignee"}},
	"run_control":      {{"control", "resolve", "operationId resolution evidence"}, {"control", "handback", "resumeAt"}, {"control", "resume", "resumeAt"}},
}

var opExtraProps = map[string]schema{
	"inbox_ack":         {"cursor": schema{"type": "string", "description": "Per-target cursor returned by agent_inbox."}},
	"webhook_control":   {"eventId": schema{"type": "string", "minLength": 1, "maxLength": 80}},
	"artifact_register": {"image": schema{"type": "string", "pattern": "^[A-Za-z0-9./_:-]+@sha256:[0-9a-f]{64}$", "maxLength": 326}},
	"run_coordinate":    {"leaseSeconds": schema{"type": "integer", "minimum": 5, "maximum": 3600}},
	"event_subscribe": {
		"eventTypes":   schema{"type": "array", "items": enumerated(v.EventTypes...), "uniqueItems": true, "maxItems": len(v.EventTypes)},
		"cursor":       schema{"type": "string", "description": "start, latest or an event ID from this target."},
		"subscription": schema{"type": "string", "maxLength": 63, "description": "Caller-owned DNS label within this application."},
	},
	"event_unsubscribe": {"subscription": schema{"type": "string", "maxLength": 63, "description": "Caller-owned name, or _inbox to retire this identity's default inbox checkpoint."}},
}

func (op Operation) buildSchema() schema {
	all, info, p := argsPropsOnce(), opIndex[op.Name], schema{}
	if info != nil {
		for _, field := range info.names {
			p[field] = all[field]
		}
	}
	res := schema{"type": "object", "properties": p, "additionalProperties": false}
	if info != nil && len(info.req) > 0 {
		res["required"] = slices.Clone(info.req)
	}
	if ov := opPropOverrides[op.Name]; ov != "" {
		maps.Copy(p, props(ov))
	}
	maps.Copy(p, opExtraProps[op.Name])
	if rws := opReqWhen[op.Name]; len(rws) > 0 {
		var allOf []schema
		for _, rw := range rws {
			allOf = append(allOf, requireWhen(rw[0], rw[1], strings.Fields(rw[2])...))
		}
		res["allOf"] = allOf
	}
	switch op.Name {
	case "release_rollback":
		res["dependentRequired"] = schema{"businessVerdict": []string{"reason", "evidenceRefs"}}
		res["oneOf"] = []schema{
			{"required": []string{"target", "sourceRunId"}, "propertyNames": enumerated("target", "sourceRunId", "externalTaskId", "requestId", "reason", "evidenceRefs")},
			{"required": []string{"runId", "baseRevision", "controlEpoch"}, "propertyNames": enumerated("runId", "baseRevision", "controlEpoch", "requestId", "reason", "evidenceRefs", "cancelActive")},
			{"required": []string{"runId", "baseRevision", "controlEpoch", "stepId", "iteration"}, "propertyNames": enumerated("runId", "baseRevision", "controlEpoch", "stepId", "iteration", "requestId", "reason", "evidenceRefs", "businessVerdict")},
		}
	case "app_adopt", "app_repair":
		preview, confirm := []string{"target", "mode"}, []string{"previewDigest", "reason"}
		if op.Name == "app_adopt" {
			preview, confirm = append(preview, "releaseVersion"), append(confirm, "releaseVersion")
		}
		res["allOf"] = []schema{requireWhen("mode", "apply", confirm...), ifProp("mode", "preview", schema{"propertyNames": enumerated(preview...)})}
	case "operation_submit":
		res["oneOf"] = []schema{{"required": []string{"target"}, "not": schema{"anyOf": []schema{required("runId"), required("baseRevision"), required("controlEpoch")}}}, {"required": []string{"runId", "baseRevision", "controlEpoch"}, "not": required("externalTaskId")}}
	case "run_decide":
		res["dependentRequired"] = schema{"businessVerdict": []string{"reason", "evidenceRefs"}}
		cont := ifProp("decision", "continue", schema{"properties": schema{"businessVerdict": schema{"const": "Passed"}}})
		cont["else"] = schema{"properties": schema{"businessVerdict": enumerated("Failed", "Inconclusive")}}
		res["allOf"] = []schema{cont, ifProp("decision", "takeover", schema{"not": required("businessVerdict")})}
	case "agent_inbox", "request_get", "request_list", "run_list":
		if op.Name == "agent_inbox" {
			res["allOf"] = []schema{
				{"if": schema{"required": []string{"view"}, "properties": schema{"view": schema{"const": "pending"}}}, "then": schema{"propertyNames": enumerated("namespace", "app", "after", "limit", "view"), "not": required("namespace after")}},
				{"if": objects("view", schema{"view": schema{"const": "actionable"}}), "then": schema{"not": schema{"anyOf": []schema{required("subscription"), required("namespace after")}}}},
			}
		} else if op.Name == "request_get" {
			res["oneOf"] = []schema{{"required": []string{"requestId"}, "propertyNames": enumerated("requestId")}, {"required": []string{"view"}, "not": required("requestId")}}
		}
		res["dependentRequired"] = schema{"namespace": []string{"app"}, "app": []string{"namespace"}}
	}
	return res
}

func errorProp() schema {
	return objects("code message status retryable", props("code:t message:s status:i retryable:b requestId:t"))
}
func errorShape() schema {
	return schema{"type": "object", "required": []string{"error"}, "properties": schema{"error": errorProp()}, "additionalProperties": false}
}
func outcomeShape() schema {
	out := of[v.DeliveryOutcome]()
	maps.Copy(out["properties"].(schema), props("resourceVerification:e(Passed|NotVerified) verdictSource:e(ExternalAgent) businessVerdict:e(Passed|Failed|Inconclusive|NotEvaluated) deliveryOutcome:e(InProgress|Promoted|Adopted|Blocked|Restoring|Restored|NotPromoted|RecoveryRequired|Repaired|Completed|Failed|Cancelled) recovery:e(NotRequired|Required|Running|Succeeded|Failed|Cancelled)"))
	out["allOf"] = []schema{requireWhen("deliveryOutcome", "Promoted", "stableVersion", "requestedVersion")}
	return out
}
func releaseShape() schema {
	return objects("", props("approvalPolicy:ApprovalPolicy approval:o(id,status,scope,approvalDigest,subject,deadline) artifactPolicy:ArtifactPolicy protection:Protection incident:o rollbackLimits:rl candidate:o(version;version:t) stable:o(version;version:t) strategy:e(blueGreen|canary) result:e(InProgress|Blocked|Restoring|Adopted|Promoted|Restored|RecoveryRequired|NotPromoted)", schema{
		"risk": objects("", props("onBreach:e(rollback|pause) onDecisionTimeout:e(rollback|pause)", schema{"decisionTimeoutSeconds": schema{"type": "integer", "minimum": 1, "maximum": 86400}})),
	}))
}
func actionableShape() schema {
	out := objects("tool arguments", props("tool:t arguments:o required:at choices:at available:b requiresRole:e(approval|collaboration|operations|diagnostics|onboarding|management|artifacts|governance)", schema{"choiceInputs": schema{"type": "object", "additionalProperties": objects("required", props("required:at"))}}))
	out["allOf"] = []schema{requireWhen("tool", "run_decide", "choices", "required", "choiceInputs")}
	return arrayOf(out)
}
func commandProperties() schema {
	return props("archived:b leaseUntil:t replayed:b finished:b outcome:out rollbackLimits:rl runId:t externalTaskId:t requestId:t expiresAt:t operationId:t cursor:t runState:t appliedRevision:i controlEpoch:i controlMode:e(Managed|Delegated|Draining|Suspended) commandState:e(Pending|Applied)")
}
func receiptFields() schema {
	s := required("requestId runId expiresAt replayed commandState")
	s["allOf"] = []schema{requireWhen("commandState", "Applied", "cursor", "controlEpoch", "runState", "finished", "outcome")}
	return s
}
func previewFields(f string) schema {
	out := required(f)
	out["if"], out["then"] = schema{"properties": schema{"allowed": schema{"const": true}}}, required("previewDigest")
	return out
}
func requestRows() schema {
	return arrayOf(objects("requestId target runId kind digest state createdAt expiresAt", props("requestId:t runId:t target:Target kind:t digest:t state:e(Pending|Applied|Rejected)")))
}

var simpleOutputs = map[string][2]string{
	"release_history": {"target state items", "truncated:b next:s target:Target items:[runId,runState,candidate,result,createdAt;outcome:out]"},
	"request_list":    {"items", "items:req next:t"},
	"request_local":   {"items skipped", "next:s skipped:n items:[requestId,operation,digest,subjectFingerprint,cluster,server,createdAt]"},
	"run_list":        {"items", "next:s items:[runId,target,state,createdAt]"},
	"identity_get":    {"subject cluster", "extensions:as cluster:s subject:s requestIdTag:s"},
	"run_revision":    {"runId revision author plan", "plan:o"},
	"target_get":      {"target live", "target:o live:o drift:err allowedActions:as"},
	"approval_get":    {"target status required policy windowOpen", "target:Target required:i windowOpen:b canReview:b canWithdraw:b policy:ApprovalPolicy proposal:Approval status:e(None|Pending|Approved|Rejected|Withdrawn|Consumed|Expired)"},
	"artifact_list":   {"target total inactivePins items", "target:Target total:i inactivePins:i next:s items:[version,image,replicas,artifactDigest,origin;version:s image:s artifactDigest:s replicas:i runId:s registeredAt:s origin:e(declaration|registry|ci)] sync:o(;checkedAt:s matched:i scanned:i more:b added:i rejected:i error:s)"},
	"webhook_status":  {"target lane route items pending deadCount delivery", "target:Target route:s next:s maxAttempts:i maxPendingSeconds:i oldestSeconds:i pending:i deadCount:i incidentPending:i incidentDeadCount:i lane:e(standard|incident) items:[]DeadLetter head:DeliveryEvent delivery:EventDelivery replay:Redrive migration:RouteTransfer"},
}

func (op Operation) buildSuccessSchema() schema {
	out := op.successBody()
	out["not"] = required("error")
	return out
}
func (op Operation) successBody() schema {
	if def, ok := simpleOutputs[op.Name]; ok {
		return objects(def[0], props(def[1]))
	}
	switch op.Name {
	case "app_inspect":
		out := objects("target", props("target:Target state:o appDigest:s windowOpen:b canSubscribe:b rollbackLimits:rl canAdoptPlan:b canRegister:b application:o live:o stableVerified:b canPlan:b grants:as actions:act protection:Protection artifactPolicy:ArtifactPolicy approval:ApprovalPolicy adoptionCandidates:[]AdoptionCandidate patrol:PatrolPolicy retention:Retention lastReadiness:o(target,checkedAt,ready,rollbackReady) lastInspection:o(target,status,health,checkedAt,mode,differences,allowed) approvalStatus:o(;status:s proposal:o) issues:[code,recovery] rules:[;jobTemplates:[name,purpose,requireEvidence,effect;effect:JobEffect]] diagnosis:o(target,checkedAt,actions,issues;actions:[tool,arguments] issues:[code,recovery])", schema{"rollbackScope": enumerated(v.RollbackScope)}))
		out["oneOf"] = []schema{required("state appDigest strategy nextSlot windowOpen"), required("checkedAt latestSequence actions issues")}
		return out
	case "app_adopt", "app_repair":
		p, preview := commandProperties(), "target stable appDigest allowed"
		if op.Name == "app_adopt" {
			maps.Copy(p, props("appDigest:s allowed:b previewDigest:s stable:o(version,image,replicas,artifactDigest,slot,runId)"))
		} else {
			preview = "target status health checkedAt mode differences allowed"
			ins := of[v.Inspection]()["properties"].(schema)
			maps.Copy(ins, p)
			p = ins
		}
		p["target"] = of[v.Target]()
		return schema{"type": "object", "properties": p, "oneOf": []schema{previewFields(preview), receiptFields()}}
	case "release_plan":
		rel := releaseShape()
		rel["required"] = strings.Fields("candidate risk strategy")
		out := previewFields("target plan release allowed impacts findings rollbackScope")
		out["type"], out["properties"] = "object", props("target:Target allowed:b previewDigest:s baselines:ao optionalTemplateRisks:[]TemplateRisk findings:[]Finding impacts:[stepId,type,effect,recovery] plan:o(steps;steps:[stepId,action;action:o(type)])", schema{"release": rel, "rollbackScope": enumerated(v.RollbackScope)})
		return out
	case "run_context", "run_watch":
		p := props("appliedRevision:i controlEpoch:i finished:b archived:b changed:b timedOut:b runId:t runState:t cursor:t outcome:out externalTaskId:t reason:e(unchanged|timeout|change|decision|intervention|finished) control:o(mode,epoch;holder:t epoch:i leaseUntil:t reason:t mode:e(Managed|Draining|Delegated|Suspended) assignment:o(owner,until,status,reason)) attempts:[operationId,stepId,type,state,iteration,attempt;effect:JobEffect]")
		if op.Name == "run_watch" {
			p["events"] = arrayOf(objects("event at subject", nil))
			out := objects("runId runState cursor controlEpoch appliedRevision finished reason timedOut changed attempts events", p)
			out["allOf"] = []schema{{"if": schema{"properties": schema{"changed": schema{"const": true}}}, "then": required("outcome control")}, {"if": schema{"properties": schema{"finished": schema{"const": true}}}, "then": required("outcome")}}
			return out
		}
		rel := releaseShape()
		rel["required"] = strings.Fields("candidate result strategy")
		maps.Copy(p, props("target:Target rollbackLimits:rl blockingOperations:at remainingSteps:at actions:act cluster:s stageReadyAt:d routeAcceptedAt:d decisionDeadline:d reviews:[]GateReview stage:e(bootstrap|canary|blueGreen) repair:o(preview,policyVersion,actor,deadline) recentEvents:[event,at,subject] remaining:[stepId,type] issues:[code,recovery] assessmentHistory:[stepId,iteration,reportedBy,at,verdict,reason,evidenceRefs;verdict:e(Passed|Failed|Inconclusive)] run:o(runId,target,runState,control,steps,plan;plan:o(steps) control:o(mode,epoch) release:o(candidate,result,strategy) steps:[stepId,operationId,type,state,iteration,attempt;state:e(Ready|Started|Waiting|Succeeded|Failed|Unknown|Cancelled) job:o(name,template,interpreter,scriptDigest,image,identity)])", schema{"release": rel, "configuredTrafficPercent": schema{"type": "integer", "minimum": 0, "maximum": 100}}))
		out := objects("runId target runState cursor controlEpoch appliedRevision control finished archived issues actions blockingOperations outcome caller submittedBy", p)
		out["oneOf"] = []schema{required("remainingSteps"), required("run remaining recentEvents appliedChanges attempts assessmentHistory")}
		cont := objects("choices", schema{"choices": schema{"contains": schema{"const": "continue"}}})
		rule := objects("required", schema{"required": schema{"const": []string{"reason", "evidenceRefs"}}})
		out["allOf"] = []schema{{"if": objects("release", schema{"actions": schema{"contains": cont}}), "then": objects("actions", schema{"actions": arrayOf(schema{"if": cont, "then": objects("choiceInputs", schema{"choiceInputs": objects("continue", schema{"continue": rule})})})})}}
		return out
	case "agent_inbox":
		item := objects("target", props("target:Target cursor:s subscription:s reconciliation:o reconcileDigest:s latestSequence:i floor:i acknowledged:i error:err events:[]DeliveryEvent pending:[]PendingWork"))
		item["oneOf"] = []schema{required("events cursor acknowledged latestSequence floor"), required("pending"), required("error")}
		item["dependentRequired"] = schema{"reconciliation": []string{"reconcileDigest"}, "reconcileDigest": []string{"reconciliation"}}
		return objects("items", props("next:s", schema{"items": arrayOf(item)}))
	case "app_list":
		row := objects("target", props("target:Target error:err"))
		row["oneOf"] = []schema{required("state appDigest strategy nextSlot"), required("error")}
		return objects("items", props("next:s", schema{"items": arrayOf(row)}))
	case "request_get":
		p := commandProperties()
		p["items"], p["next"] = requestRows(), schema{"type": "string", "minLength": 1}
		return schema{"type": "object", "properties": p, "oneOf": []schema{receiptFields(), required("items")}}
	case "rollback_readiness":
		return objects("target mode checkedAt generation checks ready rollbackReady rollbackScope", of[v.Readiness]()["properties"].(schema))
	case "retention_status":
		return objects("target policy warning stateBytes stateLimit versions events history", props("target:Target warning:b stateBytes:n stateLimit:n policy:Retention events:o(;floor:n latestSequence:n retained:n subscriptions:n webhookPending:n deadLetters:n delivery:EventDelivery incidentDelivery:EventDelivery) history:o(;runs:n archived:n truncated:b)", schema{
			"versions": objects("", props("declared:n registered:n limit:n remaining:n archivedIdentities:n", schema{"protected": schema{"type": []string{"array", "null"}, "items": schema{"type": "string"}}})),
		}))
	case "archive_list":
		return objects("target category items", props("target:Target next:s category:e(pins|runs)", schema{"items": arrayOf(schema{"oneOf": []schema{objects("runId digest kind runState endedAt", props("runId:s kind:s digest:s runState:s endedAt:s release:rel")), of[v.Registration]()}})}))
	default:
		out := receiptFields()
		out["type"], out["properties"] = "object", commandProperties()
		return out
	}
}
