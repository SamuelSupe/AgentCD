package contract

import (
	"maps"
	"reflect"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
)

func actionShape(result schema) {
	variants := []schema{}
	var names []string
	for _, name := range slices.Sorted(maps.Keys(v.Actions)) {
		if name == "rollback" {
			continue
		}
		names = append(names, name)
		fields := v.Actions[name]
		variant := schema{
			"properties":    schema{"type": schema{"const": name}},
			"propertyNames": schema{"enum": strings.Fields("type " + fields.Required + " " + fields.Optional)},
		}
		if fields.Required != "" {
			variant["required"] = strings.Fields(fields.Required)
		}
		if name == "drain" {
			variant["properties"].(schema)["track"] = enumerated("stable", "candidate")
			variant["properties"].(schema)["seconds"] = schema{"type": "integer", "minimum": 1, "maximum": 240}
		}
		if name == "configure" {
			variant["anyOf"] = []schema{{"required": []string{"configMap"}}, {"required": []string{"secret"}}}
		}
		variants = append(variants, variant)
	}
	result["oneOf"] = variants
	props := result["properties"].(schema)
	delete(props, "sourceRunId")
	props["type"].(schema)["enum"] = names
}

func requireWhen(key, value string, fields ...string) schema {
	return schema{"if": schema{"properties": schema{key: schema{"const": value}}, "required": []string{key}}, "then": schema{"required": fields}}
}

func inputShape(op Operation, result schema) {
	switch op.Name {
	case "identity_get":
		result["properties"].(schema)["view"] = enumerated("permissions")
	case "app_inspect":
		result["properties"].(schema)["view"] = enumerated("all", "summary", "permissions", "live", "diagnosis")
	case "run_watch":
		result["properties"].(schema)["until"] = enumerated("change", "action", "decision", "intervention", "finished")
	case "run_context":
		result["properties"].(schema)["until"] = enumerated("change", "action", "decision", "intervention", "finished")
		result["properties"].(schema)["view"] = enumerated("summary", "full")
	case "release_rollback":
		result["properties"].(schema)["businessVerdict"] = enumerated("Failed", "Inconclusive")
		result["dependentRequired"] = schema{"businessVerdict": []string{"reason", "evidenceRefs"}}
		result["oneOf"] = []schema{
			{"required": []string{"target", "sourceRunId"}, "propertyNames": enumerated("target", "sourceRunId", "externalTaskId", "requestId", "reason", "evidenceRefs")},
			{"required": []string{"runId", "baseRevision", "controlEpoch"}, "propertyNames": enumerated("runId", "baseRevision", "controlEpoch", "requestId", "reason", "evidenceRefs", "cancelActive")},
			{"required": []string{"runId", "baseRevision", "controlEpoch", "stepId", "iteration"}, "propertyNames": enumerated("runId", "baseRevision", "controlEpoch", "stepId", "iteration", "requestId", "reason", "evidenceRefs", "businessVerdict")},
		}
	case "app_adopt", "app_repair":
		props := result["properties"].(schema)
		props["mode"] = enumerated("preview", "apply")
		preview := []string{"target", "mode"}
		confirm := []string{"previewDigest", "reason"}
		if op.Name == "app_adopt" {
			preview = append(preview, "releaseVersion")
			confirm = append(confirm, "releaseVersion")
			props["releaseVersion"] = schema{"type": "string", "pattern": "^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$"}
		}
		result["allOf"] = []schema{requireWhen("mode", "apply", confirm...), {"if": schema{"properties": schema{"mode": schema{"const": "preview"}}}, "then": schema{"propertyNames": enumerated(preview...)}}}
	case "archive_list":
		result["properties"].(schema)["category"] = enumerated("pins", "runs")
	case "event_subscribe", "event_unsubscribe":
		props := result["properties"].(schema)
		props["subscription"] = schema{"type": "string", "maxLength": 63, "description": "Caller-owned DNS label within this application."}
		if op.Name == "event_unsubscribe" {
			props["subscription"].(schema)["description"] = "Caller-owned name, or _inbox to retire this identity's default inbox checkpoint."
		}
		if op.Name == "event_subscribe" {
			props["eventTypes"] = schema{"type": "array", "items": enumerated(v.EventTypes...), "uniqueItems": true, "maxItems": len(v.EventTypes)}
			props["cursor"] = schema{"type": "string", "description": "start, latest or an event ID from this target."}

		}
	case "inbox_ack":
		result["properties"].(schema)["cursor"] = schema{"type": "string", "description": "Per-target cursor returned by agent_inbox."}
	case "webhook_status":
		result["properties"].(schema)["lane"] = enumerated("standard", "incident")
	case "webhook_control":
		result["properties"].(schema)["lane"] = enumerated("standard", "incident")
		props := result["properties"].(schema)
		props["mode"] = enumerated("replay", "isolate", "migrate")
		for _, name := range []string{"fromRoute", "toRoute"} {
			props[name] = schema{"type": "string", "pattern": "^[0-9a-f]{64}$"}
		}
		props["eventId"] = schema{"type": "string", "minLength": 1, "maxLength": 80}
		result["allOf"] = []schema{requireWhen("mode", "isolate", "eventId"), requireWhen("mode", "migrate", "fromRoute", "toRoute"), requireWhen("mode", "replay", "fromRoute", "toRoute")}
	case "app_control":
		props := result["properties"].(schema)
		props["mode"] = enumerated("active", "suspended", "archived")
		props["appDigest"] = schema{"type": "string", "pattern": "^[0-9a-f]{64}$"}
	case "artifact_register":
		result["properties"].(schema)["image"] = schema{"type": "string", "pattern": "^[A-Za-z0-9./_:-]+@sha256:[0-9a-f]{64}$", "maxLength": 326}
		fallthrough
	case "release_plan", "release_submit":
		result["properties"].(schema)["releaseVersion"] = schema{"type": "string", "pattern": "^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$"}
	case "operation_submit":
		result["oneOf"] = []schema{
			{"required": []string{"target"}, "not": schema{"anyOf": []schema{{"required": []string{"runId"}}, {"required": []string{"baseRevision"}}, {"required": []string{"controlEpoch"}}}}},
			{"required": []string{"runId", "baseRevision", "controlEpoch"}, "not": required("externalTaskId")},
		}
	case "run_decide":
		result["allOf"] = []schema{
			{"if": schema{"properties": schema{"decision": schema{"const": "continue"}}}, "then": schema{"properties": schema{"businessVerdict": schema{"const": "Passed"}}}, "else": schema{"properties": schema{"businessVerdict": enumerated("Failed", "Inconclusive")}}},
			{"if": schema{"properties": schema{"decision": schema{"const": "takeover"}}}, "then": schema{"not": required("businessVerdict")}},
		}
		result["dependentRequired"] = schema{"businessVerdict": []string{"reason", "evidenceRefs"}}
	case "approval_request":
		result["properties"].(schema)["mode"] = enumerated("release", "repair", "adopt")
		result["allOf"] = []schema{requireWhen("mode", "release", "releaseVersion"), requireWhen("mode", "adopt", "releaseVersion")}
	case "approval_review":
		result["properties"].(schema)["mode"] = enumerated("approve", "reject", "withdraw")
	case "run_review":
		result["properties"].(schema)["mode"] = enumerated("approve", "reject")
	case "run_coordinate":
		props := result["properties"].(schema)
		props["mode"] = enumerated("claim", "renew", "offer", "accept", "withdraw", "release")
		props["leaseSeconds"] = schema{"type": "integer", "minimum": 5, "maximum": 3600}
		result["allOf"] = []schema{requireWhen("mode", "offer", "assignee")}
	case "run_control":
		result["allOf"] = []schema{
			requireWhen("control", "resolve", "operationId", "resolution", "evidence"),
			requireWhen("control", "handback", "resumeAt"), requireWhen("control", "resume", "resumeAt"),
		}
	case "agent_inbox":
		result["properties"].(schema)["view"] = enumerated("events", "pending", "actionable")
		result["allOf"] = []schema{{"if": schema{"required": []string{"view"}, "properties": schema{"view": schema{"const": "pending"}}}, "then": schema{"propertyNames": enumerated("namespace", "app", "after", "limit", "view"), "not": schema{"required": []string{"namespace", "after"}}}}}
		result["allOf"] = append(result["allOf"].([]schema), schema{"if": objects("view", schema{"view": schema{"const": "actionable"}}), "then": schema{"not": schema{"anyOf": []schema{required("subscription"), required("namespace after")}}}})
		fallthrough
	case "request_get", "request_list", "run_list":
		if op.Name == "request_get" || op.Name == "request_list" {
			result["properties"].(schema)["view"] = enumerated("unresolved", "recent")
			if op.Name == "request_get" {
				result["oneOf"] = []schema{{"required": []string{"requestId"}, "propertyNames": enumerated("requestId")}, {"required": []string{"view"}, "not": schema{"required": []string{"requestId"}}}}
			}
		}
		result["dependentRequired"] = schema{"namespace": []string{"app"}, "app": []string{"namespace"}}
	}
}

func enumerated(options ...string) schema { return schema{"type": "string", "enum": options} }

func protectionShape() schema { return infer(reflect.TypeOf(v.Protection{})) }

func releaseShape() schema {
	seconds := schema{"type": "integer", "minimum": 1, "maximum": 86400}
	action := enumerated("rollback", "pause")
	return schema{"type": "object", "properties": schema{
		"approvalPolicy": infer(reflect.TypeOf(v.ApprovalPolicy{})), "approval": objects("id status scope approvalDigest subject deadline", nil),
		"artifactPolicy": infer(reflect.TypeOf(v.ArtifactPolicy{})),
		"risk": schema{"type": "object", "properties": schema{
			"onBreach": action, "onDecisionTimeout": action,
			"decisionTimeoutSeconds": seconds,
		}},
		"protection": protectionShape(), "incident": schema{"type": "object"},
		"rollbackLimits": rollbackLimitsShape(),
		"candidate":      objects("version", schema{"version": textField()}), "stable": objects("version", schema{"version": textField()}),
		"strategy": enumerated("blueGreen", "canary"),
		"result":   enumerated("InProgress", "Blocked", "Restoring", "Adopted", "Promoted", "Restored", "RecoveryRequired", "NotPromoted"),
	}}
}

func rollbackLimitsShape() schema {
	return arrayOf(objects("type reversibility count runId operationId template status receiptRecorded", nil))
}
func controlShape() schema {
	return objects("mode epoch", schema{"assignment": objects("owner until status reason", nil), "mode": enumerated(v.Managed, v.Draining, v.Delegated, v.Suspended), "holder": textField(), "epoch": schema{"type": "integer"}, "leaseUntil": textField(), "reason": textField()})
}

// Full detail repeats the same release, control, and repair found on the
// parent context. Define their complete shapes once, at the parent level.
func executionShape() schema {
	step := objects("stepId operationId type state iteration attempt", schema{
		"state": enumerated(v.Ready, v.Started, v.Waiting, v.Succeeded, v.Failed, v.Unknown, v.Cancelled),
		"job":   objects("name template interpreter scriptDigest image identity", nil)})
	return objects("runId target runState control steps plan", schema{"steps": arrayOf(step), "plan": objects("steps", nil), "control": objects("mode epoch", nil), "release": objects("candidate result strategy", nil)})
}
