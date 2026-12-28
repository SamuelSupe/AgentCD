package contract

import (
	"maps"
	"reflect"
	"strings"

	v "agentcd/api/v1alpha1"
)

// MCP represents failures in structuredContent. HTTP already routes them
// through the non-success status codes and advertises success separately.
func (op Operation) OutputSchema() schema {
	return schema{"type": "object", "oneOf": []schema{op.successSchema(), errorShape()}}
}

func errorShape() schema {
	failure := objects("code message status retryable", schema{"code": textField(), "message": schema{"type": "string"}, "status": schema{"type": "integer"}, "retryable": schema{"type": "boolean"}, "requestId": textField()})
	return schema{"type": "object", "required": []string{"error"}, "properties": schema{"error": failure}, "additionalProperties": false}
}

func targetShape() schema { return infer(reflect.TypeOf(v.Target{})) }

func (op Operation) successSchema() schema {
	out := op.successBody()
	out["not"] = required("error")
	return out
}

func (op Operation) successBody() schema {
	props := schema{}
	switch op.Name {
	case "app_inspect":
		return inspectionOutput()
	case "app_adopt", "app_repair":
		return previewOutput(op.Name == "app_adopt")
	case "release_plan":
		return planOutput()
	case "run_context", "run_watch":
		return runOutput(op.Name == "run_watch")
	case "agent_inbox":
		return inboxOutput()
	case "app_list":
		row := objects("target", schema{"target": targetShape(), "error": errorShape()["properties"].(schema)["error"]})
		row["oneOf"] = []schema{required("state appDigest strategy nextSlot"), required("error")}
		props["items"] = arrayOf(row)

		props["next"] = schema{"type": "string"}
		return objects("items", props)
	case "release_history":
		props["truncated"] = schema{"type": "boolean"}
		props["next"] = schema{"type": "string"}
		props["target"] = targetShape()
		props["items"] = arrayOf(objects("runId runState candidate result createdAt", schema{"outcome": outcomeShape()}))
		return objects("target state items", props)
	case "request_list":
		return objects("items", schema{"items": requestRows(), "next": textField()})
	case "request_get":
		props = commandProperties()
		props["items"], props["next"] = requestRows(), textField()
		return schema{"type": "object", "properties": props, "oneOf": []schema{receiptFields(), required("items")}}
	case "request_local":
		props["next"] = schema{"type": "string"}
		props["skipped"] = schema{"type": "integer", "minimum": 0}
		props["items"] = arrayOf(objects("requestId operation digest subjectFingerprint cluster server createdAt", nil))
		return objects("items skipped", props)
	case "run_list":
		return objects("items", schema{"items": arrayOf(objects("runId target state createdAt", nil)), "next": schema{"type": "string"}})
	case "identity_get":
		props["extensions"] = schema{"type": "array", "items": schema{"type": "string"}}
		props["cluster"] = schema{"type": "string"}
		props["subject"] = schema{"type": "string"}
		props["requestIdTag"] = schema{"type": "string"}
		return objects("subject cluster", props)
	case "run_revision":
		props["plan"] = schema{"type": "object"}
		return objects("runId revision author plan", props)
	case "target_get":
		props["target"] = schema{"type": "object"}
		props["live"] = schema{"type": "object"}
		props["drift"] = errorShape()["properties"].(schema)["error"]
		props["allowedActions"] = schema{"type": "array", "items": schema{"type": "string"}}
		return objects("target live", props)
	case "rollback_readiness":
		props = infer(reflect.TypeOf(v.Readiness{}))["properties"].(schema)
		return objects("target mode checkedAt generation checks ready rollbackReady rollbackScope", props)
	case "approval_get":
		props["target"] = targetShape()
		props["policy"] = infer(reflect.TypeOf(v.ApprovalPolicy{}))
		props["proposal"] = infer(reflect.TypeOf(v.Approval{}))
		props["status"] = enumerated("None", "Pending", "Approved", "Rejected", "Withdrawn", "Consumed", "Expired")
		props["required"] = schema{"type": "integer"}
		for _, key := range []string{"windowOpen", "canReview", "canWithdraw"} {
			props[key] = schema{"type": "boolean"}
		}
		return objects("target status required policy windowOpen", props)
	case "artifact_list":
		return artifactOutput()
	case "webhook_status":
		return webhookOutput()
	case "retention_status":
		return retentionOutput()
	case "archive_list":
		return archiveOutput()
	default:
		out := receiptFields()
		out["type"], out["properties"] = "object", commandProperties()
		return out
	}
}

func inspectionOutput() schema {
	props := schema{}
	props["protection"] = protectionShape()
	props["state"] = schema{"type": "object"}
	props["appDigest"] = schema{"type": "string"}
	props["artifactPolicy"] = infer(reflect.TypeOf(v.ArtifactPolicy{}))
	props["approval"] = infer(reflect.TypeOf(v.ApprovalPolicy{}))
	props["windowOpen"] = schema{"type": "boolean"}
	props["lastReadiness"] = objects("target checkedAt ready rollbackReady", nil)
	props["lastInspection"] = objects("target status health checkedAt mode differences allowed", nil)
	props["adoptionCandidates"] = infer(reflect.TypeOf([]v.AdoptionCandidate{}))
	props["canSubscribe"] = schema{"type": "boolean"}
	props["rollbackScope"] = enumerated(v.RollbackScope)
	props["rollbackLimits"] = rollbackLimitsShape()
	props["rules"] = arrayOf(schema{"type": "object", "properties": schema{"jobTemplates": arrayOf(objects("name purpose requireEvidence effect", schema{"effect": infer(reflect.TypeOf(v.JobEffect{}))}))}})
	props["patrol"] = infer(reflect.TypeOf(v.PatrolPolicy{}))
	props["retention"] = infer(reflect.TypeOf(v.Retention{}))
	props["canAdoptPlan"], props["canRegister"] = schema{"type": "boolean"}, schema{"type": "boolean"}
	props["approvalStatus"] = schema{"type": "object", "properties": schema{
		"status": schema{"type": "string"}, "proposal": schema{"type": "object"},
	}}
	props["application"] = schema{"type": "object"}
	props["live"] = schema{"type": "object"}
	props["stableVerified"] = schema{"type": "boolean"}
	props["canPlan"] = schema{"type": "boolean"}
	props["grants"] = schema{"type": "array", "items": schema{"type": "string"}}
	out := objects("target", props)
	props["target"] = targetShape()
	props["actions"] = actionableShape()
	props["issues"] = arrayOf(objects("code recovery", nil))
	props["diagnosis"] = objects("target checkedAt actions issues", schema{"actions": arrayOf(objects("tool arguments", nil)), "issues": props["issues"]})
	out["oneOf"] = []schema{required("state appDigest strategy nextSlot windowOpen"), required("checkedAt latestSequence actions issues")}
	return out
}

func previewOutput(adopt bool) schema {
	props := commandProperties()
	preview := "target stable appDigest allowed"
	if adopt {
		props["stable"] = objects("version image replicas artifactDigest slot runId", nil)
		props["appDigest"] = schema{"type": "string"}
		props["allowed"] = schema{"type": "boolean"}
		props["previewDigest"] = schema{"type": "string"}
	} else {
		preview = "target status health checkedAt mode differences allowed"
		inspection := infer(reflect.TypeOf(v.Inspection{}))["properties"].(schema)
		maps.Copy(inspection, props)
		props = inspection
	}
	props["target"] = targetShape()
	return schema{"type": "object", "properties": props, "oneOf": []schema{previewFields(preview), receiptFields()}}
}

func planOutput() schema {
	release := releaseShape()
	release["required"] = strings.Fields("candidate risk strategy")
	props := schema{
		"release": release, "target": targetShape(),
		"allowed": schema{"type": "boolean"}, "previewDigest": schema{"type": "string"},
		"baselines":             arrayOf(schema{"type": "object"}),
		"rollbackScope":         enumerated(v.RollbackScope),
		"optionalTemplateRisks": infer(reflect.TypeOf([]v.TemplateRisk{})),
		"plan":                  objects("steps", schema{"steps": arrayOf(objects("stepId action", schema{"action": objects("type", nil)}))}),
		"findings":              arrayOf(infer(reflect.TypeOf(v.Finding{}))),
		"impacts":               arrayOf(objects("stepId type effect recovery", nil)),
	}
	out := previewFields("target plan release allowed impacts findings rollbackScope")
	out["type"], out["properties"] = "object", props
	return out
}

func runOutput(watch bool) schema {
	props := schema{}
	for _, k := range []string{"appliedRevision", "controlEpoch"} {
		props[k] = schema{"type": "integer"}
	}
	props["finished"], props["archived"] = schema{"type": "boolean"}, schema{"type": "boolean"}
	props["control"] = controlShape()

	props["changed"], props["timedOut"] = schema{"type": "boolean"}, schema{"type": "boolean"}
	props["reason"] = enumerated("unchanged", "timeout", "change", "decision", "intervention", "finished")
	for _, key := range []string{"runId", "runState", "cursor"} {
		props[key] = textField()
	}
	props["outcome"] = outcomeShape()
	props["externalTaskId"] = textField()

	props["attempts"] = arrayOf(objects("operationId stepId type state iteration attempt", schema{"effect": infer(reflect.TypeOf(v.JobEffect{}))}))

	if watch {
		out := objects("runId runState cursor controlEpoch appliedRevision finished reason timedOut changed attempts events", props)
		props["events"] = arrayOf(objects("event at subject", nil))
		out["allOf"] = []schema{{"if": schema{"properties": schema{"changed": schema{"const": true}}}, "then": required("outcome control")}, {"if": schema{"properties": schema{"finished": schema{"const": true}}}, "then": required("outcome")}}
		return out
	}
	out := objects("runId target runState cursor controlEpoch appliedRevision control finished archived issues actions blockingOperations outcome caller submittedBy", props)
	props["target"] = targetShape()
	props["run"] = executionShape()
	props["assessmentHistory"] = assessmentShape()
	props["rollbackLimits"] = rollbackLimitsShape()
	props["repair"] = objects("preview policyVersion actor deadline", nil)
	props["release"] = releaseShape()
	props["reviews"] = arrayOf(infer(reflect.TypeOf(v.GateReview{})))
	props["blockingOperations"] = arrayOf(textField())
	props["recentEvents"] = arrayOf(objects("event at subject", nil))
	props["remaining"] = arrayOf(objects("stepId type", nil))
	props["remainingSteps"] = arrayOf(textField())
	props["issues"] = arrayOf(objects("code recovery", nil))
	props["actions"] = actionableShape()
	props["cluster"] = schema{"type": "string"}
	props["stage"] = enumerated("bootstrap", "canary", "blueGreen")
	props["configuredTrafficPercent"] = schema{"type": "integer", "minimum": 0, "maximum": 100}
	for _, name := range []string{"stageReadyAt", "routeAcceptedAt", "decisionDeadline"} {
		props[name] = schema{"type": "string", "format": "date-time"}
	}
	props["release"].(schema)["required"] = strings.Fields("candidate result strategy")
	out["oneOf"] = []schema{required("remainingSteps"), required("run remaining recentEvents appliedChanges attempts assessmentHistory")}
	out["allOf"] = []schema{managedContinuation()}
	return out
}

func inboxOutput() schema {
	item := objects("target", schema{
		"target": targetShape(), "events": arrayOf(infer(reflect.TypeOf(v.DeliveryEvent{}))), "pending": infer(reflect.TypeOf([]v.PendingWork{})),
		"cursor": schema{"type": "string"}, "subscription": schema{"type": "string"}, "reconciliation": schema{"type": "object"}, "reconcileDigest": schema{"type": "string"},
		"latestSequence": schema{"type": "integer"}, "floor": schema{"type": "integer"}, "acknowledged": schema{"type": "integer"}, "error": errorShape()["properties"].(schema)["error"],
	})
	item["oneOf"] = []schema{required("events cursor acknowledged latestSequence floor"), required("pending"), required("error")}
	item["dependentRequired"] = schema{"reconciliation": []string{"reconcileDigest"}, "reconcileDigest": []string{"reconciliation"}}
	return objects("items", schema{"items": arrayOf(item), "next": schema{"type": "string"}})
}

func artifactOutput() schema {
	props := schema{}
	props["target"] = targetShape()
	props["total"], props["inactivePins"] = schema{"type": "integer"}, schema{"type": "integer"}
	props["items"] = schema{"type": "array", "items": schema{"type": "object", "properties": schema{
		"version": schema{"type": "string"}, "image": schema{"type": "string"}, "artifactDigest": schema{"type": "string"}, "replicas": schema{"type": "integer"},
		"origin": enumerated("declaration", "registry", "ci"), "runId": schema{"type": "string"}, "registeredAt": schema{"type": "string"},
	}}}
	props["sync"] = schema{"type": "object", "properties": schema{
		"checkedAt": schema{"type": "string"}, "matched": schema{"type": "integer"}, "scanned": schema{"type": "integer"}, "more": schema{"type": "boolean"}, "added": schema{"type": "integer"}, "rejected": schema{"type": "integer"}, "error": schema{"type": "string"},
	}}
	props["next"] = schema{"type": "string"}
	props["items"].(schema)["items"].(schema)["required"] = strings.Fields("version image replicas artifactDigest origin")
	return objects("target total inactivePins items", props)
}

func webhookOutput() schema {
	props := schema{}
	props["lane"] = enumerated("standard", "incident")
	props["target"] = targetShape()
	props["route"], props["next"] = schema{"type": "string"}, schema{"type": "string"}
	for _, k := range []string{"maxAttempts", "maxPendingSeconds", "oldestSeconds", "pending", "deadCount", "incidentPending", "incidentDeadCount"} {
		props[k] = schema{"type": "integer"}
	}
	props["items"] = schema{"type": "array", "items": infer(reflect.TypeOf(v.DeadLetter{}))}
	props["head"] = infer(reflect.TypeOf(v.DeliveryEvent{}))
	props["delivery"] = infer(reflect.TypeOf(v.EventDelivery{}))
	props["replay"] = infer(reflect.TypeOf(v.Redrive{}))
	props["migration"] = infer(reflect.TypeOf(v.RouteTransfer{}))
	return objects("target lane route items pending deadCount delivery", props)
}

func retentionOutput() schema {
	props := schema{}
	props["policy"] = infer(reflect.TypeOf(v.Retention{}))
	num := schema{"type": "integer", "minimum": 0}
	props["target"] = targetShape()
	props["warning"] = schema{"type": "boolean"}
	props["stateBytes"], props["stateLimit"] = num, num
	props["versions"] = schema{"type": "object", "properties": schema{
		"declared": num, "registered": num, "limit": num, "remaining": num, "archivedIdentities": num,
		"protected": schema{"type": []string{"array", "null"}, "items": schema{"type": "string"}},
	}}
	props["events"] = schema{"type": "object", "properties": schema{
		"floor": num, "latestSequence": num, "retained": num, "subscriptions": num, "webhookPending": num, "deadLetters": num,
		"delivery": infer(reflect.TypeOf(v.EventDelivery{})), "incidentDelivery": infer(reflect.TypeOf(v.EventDelivery{})),
	}}
	props["history"] = schema{"type": "object", "properties": schema{"runs": num, "archived": num, "truncated": schema{"type": "boolean"}}}
	return objects("target policy warning stateBytes stateLimit versions events history", props)
}

func archiveOutput() schema {
	props := schema{}
	props["target"] = targetShape()
	props["category"] = enumerated("pins", "runs")
	run := schema{"type": "object", "properties": schema{
		"runId": schema{"type": "string"}, "kind": schema{"type": "string"}, "digest": schema{"type": "string"},
		"runState": schema{"type": "string"}, "endedAt": schema{"type": "string"}, "release": releaseShape(),
	}, "required": []string{"runId", "digest", "kind", "runState", "endedAt"}}
	props["items"] = schema{"type": "array", "items": schema{"oneOf": []schema{run, infer(reflect.TypeOf(v.Registration{}))}}}
	props["next"] = schema{"type": "string"}
	return objects("target category items", props)
}

func required(fields string) schema { return schema{"required": strings.Fields(fields)} }
func objects(fields string, props schema) schema {
	s := required(fields)
	s["type"] = "object"
	if len(props) > 0 {
		s["properties"] = props
	}
	return s
}

func arrayOf(items schema) schema { return schema{"type": "array", "items": items} }
func textField() schema           { return schema{"type": "string", "minLength": 1} }
func outcomeShape() schema {
	out := infer(reflect.TypeOf(v.DeliveryOutcome{}))
	props := out["properties"].(schema)
	props["resourceVerification"] = enumerated("Passed", "NotVerified")
	props["verdictSource"] = enumerated("ExternalAgent")
	props["businessVerdict"] = enumerated("Passed", "Failed", "Inconclusive", "NotEvaluated")
	props["deliveryOutcome"] = enumerated("InProgress", "Promoted", "Adopted", "Blocked", "Restoring", "Restored", "NotPromoted", "RecoveryRequired", "Repaired", v.Completed, v.Failed, v.Cancelled)
	props["recovery"] = enumerated("NotRequired", "Required", v.Running, v.Succeeded, v.Failed, v.Cancelled)
	out["allOf"] = []schema{requireWhen("deliveryOutcome", "Promoted", "stableVersion", "requestedVersion")}
	return out
}

func commandProperties() schema {
	props := schema{"archived": schema{"type": "boolean"}, "controlMode": enumerated(v.Managed, v.Delegated, v.Draining, v.Suspended), "leaseUntil": textField(), "commandState": enumerated("Pending", "Applied"), "replayed": schema{"type": "boolean"}, "finished": schema{"type": "boolean"}, "outcome": outcomeShape(),
		"rollbackLimits": rollbackLimitsShape()}
	for _, key := range []string{"runId", "externalTaskId", "requestId", "expiresAt", "operationId", "cursor", "runState"} {
		props[key] = textField()
	}
	for _, key := range []string{"appliedRevision", "controlEpoch"} {
		props[key] = schema{"type": "integer"}
	}
	return props
}

func receiptFields() schema {
	s := required("requestId runId expiresAt replayed commandState")
	s["allOf"] = []schema{requireWhen("commandState", "Applied", "cursor", "controlEpoch", "runState", "finished", "outcome")}
	return s
}

func assessmentShape() schema {
	return arrayOf(objects("stepId iteration reportedBy at verdict reason evidenceRefs", schema{"verdict": enumerated("Passed", "Failed", "Inconclusive")}))
}

func actionableShape() schema {
	fields := schema{"tool": textField(), "arguments": schema{"type": "object"}, "required": arrayOf(textField()), "choices": arrayOf(textField()), "requiresRole": enumerated("approval", "collaboration", "operations", "diagnostics", "onboarding", "management", "artifacts", "governance"), "available": schema{"type": "boolean"}}
	fields["choiceInputs"] = schema{"type": "object", "additionalProperties": objects("required", schema{"required": arrayOf(textField())})}
	out := objects("tool arguments", fields)
	out["allOf"] = []schema{requireWhen("tool", "run_decide", "choices", "required", "choiceInputs")}
	return arrayOf(out)
}

// The caller must supply its own reason and external references.
func managedContinuation() schema {
	continuing := objects("choices", schema{"choices": schema{"contains": schema{"const": "continue"}}})
	rule := objects("required", schema{"required": schema{"const": []string{"reason", "evidenceRefs"}}})
	action := objects("choiceInputs", schema{"choiceInputs": objects("continue", schema{"continue": rule})})
	return schema{"if": objects("release", schema{"actions": schema{"contains": continuing}}), "then": objects("actions", schema{"actions": arrayOf(schema{"if": continuing, "then": action})})}
}

func previewFields(fields string) schema {
	out := required(fields)
	out["if"] = schema{"properties": schema{"allowed": schema{"const": true}}}
	out["then"] = required("previewDigest")
	return out
}

func requestRows() schema {
	return arrayOf(objects("requestId target runId kind digest state createdAt expiresAt", schema{"requestId": textField(), "runId": textField(), "state": enumerated("Pending", "Applied", "Rejected"), "target": infer(reflect.TypeOf(v.Target{})), "kind": textField(), "digest": textField()}))
}
