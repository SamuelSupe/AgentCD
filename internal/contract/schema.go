// Package contract defines transport-neutral tool names, typed inputs and
// discovery schemas. Business validation remains authoritative on the server.
package contract

import (
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	v "agentcd/api/v1alpha1"
	kjson "sigs.k8s.io/json"
)

func Strict(data []byte, out any) error {
	faults, err := kjson.UnmarshalStrict(data, out)
	if err != nil {
		return err
	}
	if len(faults) > 0 {
		return errors.Join(faults...)
	}
	return nil
}

type Identity struct {
	Extensions   []string `json:"extensions,omitempty"`
	Subject      string   `json:"subject"`
	Cluster      string   `json:"cluster"`
	RequestIDTag string   `json:"requestIdTag,omitempty"`
}

const ExternalTaskPattern = `^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$`

type Args struct {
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
type fields struct{ required, optional string }

func (f fields) names() []string {
	return strings.Fields(f.required + " " + f.optional)
}

var inputs = map[string]fields{
	"app_inspect":        {"namespace app", "view"},
	"app_adopt":          {"target mode", "releaseVersion previewDigest reason requestId approvalDigest evidenceRefs"},
	"app_repair":         {"target mode", "previewDigest reason requestId approvalDigest evidenceRefs"},
	"release_rollback":   {"", "target sourceRunId externalTaskId runId baseRevision controlEpoch stepId iteration requestId reason evidenceRefs businessVerdict cancelActive"},
	"run_watch":          {"runId", "cursor waitSeconds until"},
	"run_context":        {"runId", "view cursor waitSeconds until"},
	"agent_inbox":        {"", "namespace app after limit waitSeconds subscription view"},
	"operation_submit":   {"action", "target runId baseRevision controlEpoch timeoutSeconds requestId externalTaskId reason evidenceRefs"},
	"app_list":           {"", "after limit"},
	"approval_get":       {"namespace app", ""},
	"approval_request":   {"target mode previewDigest reason evidenceRefs", "releaseVersion requestId"},
	"approval_review":    {"target mode approvalDigest reason", "requestId"},
	"run_review":         {"runId baseRevision controlEpoch stepId iteration approvalDigest mode reason evidenceRefs", "requestId"},
	"inbox_ack":          {"target cursor", "requestId subscription reconcileDigest"},
	"webhook_status":     {"namespace app", "lane after limit"},
	"webhook_control":    {"target mode reason", "lane eventId fromRoute toRoute requestId"},
	"event_subscribe":    {"target subscription", "eventTypes cursor requestId"},
	"event_unsubscribe":  {"target subscription", "requestId"},
	"retention_status":   {"namespace app", ""},
	"archive_list":       {"namespace app category", "after limit"},
	"rollback_readiness": {"namespace app", "releaseVersion"},
	"artifact_list":      {"namespace app", "after limit"},
	"artifact_register":  {"target releaseVersion image", "requestId"},
	"app_control":        {"target mode appDigest reason", "requestId"},
	"release_history":    {"namespace app", "after limit"},
	"release_plan":       {"namespace app releaseVersion", ""},
	"release_submit":     {"target releaseVersion previewDigest", "requestId externalTaskId approvalDigest evidenceRefs reason"},

	"run_decide":     {"runId baseRevision controlEpoch stepId iteration decision", "leaseSeconds requestId reason evidenceRefs businessVerdict"},
	"run_coordinate": {"runId baseRevision controlEpoch mode reason", "assignee leaseSeconds requestId"},
	"run_control":    {"runId baseRevision controlEpoch control", "requestId leaseSeconds resumeAt cancelActive operationId resolution evidence reason evidenceRefs"},
	"run_revision":   {"runId revision", ""},
	"request_get":    {"", "requestId view namespace app limit after externalTaskId"},
	"run_list":       {"", "namespace app limit after externalTaskId"},
	"request_list":   {"", "namespace app limit after view externalTaskId"},
	"target_get":     {"namespace app", ""},
	"identity_get":   {"", "view"},
	"request_local":  {"", "limit after"},
}

func (op Operation) Validate(args Args) error {
	in, exists := inputs[op.Name]
	if !exists {
		return v.Err(400, "UNKNOWN_OPERATION", "unrecognized operation")
	}
	raw, _ := json.Marshal(args)
	var supplied map[string]json.RawMessage
	if err := json.Unmarshal(raw, &supplied); err != nil {
		return err
	}
	for name, n := range map[string]int64{"waitSeconds": int64(args.WaitSeconds), "limit": int64(args.Limit), "revision": int64(args.Revision)} {
		if n != 0 {
			if _, err := Number(name, strconv.FormatInt(n, 10)); err != nil {
				return err
			}
		}
	}
	allowed := in.names()
	for name := range supplied {
		if !slices.Contains(allowed, name) {
			return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", name)
		}
	}
	for _, name := range strings.Fields(in.required) {
		if _, ok := supplied[name]; !ok {
			return v.Err(400, "INVALID_ARGUMENT", "missing %s", name)
		}
	}
	return op.validateMode(args)
}

type schema = map[string]any

// Field names carry AgentCD-specific constraints in addition to the Go type.
func inferField(name string, t reflect.Type) schema {
	if name == "currentPlan" {
		return schema{"type": "object", "description": "Plan active when this request encountered a revision conflict."}
	}
	item := infer(t)
	switch name {
	case "needs":
		item["type"] = []string{"array", "null"}
		item["description"] = "Omit to depend on the previous step. [] starts an independent branch. Each dependency must be earlier in the plan."
	case "percent":
		item["minimum"], item["maximum"] = 0, 100
	case "percentages":
		item["maxItems"] = 8
		item["items"] = schema{"type": "integer", "minimum": 0, "maximum": 100}
	case "minReady":
		item["minimum"], item["maximum"] = 1, 10000
	case "drainSeconds":
		item["minimum"], item["maximum"] = 1, 240
	case "strategy":
		item = enumerated("blueGreen", "canary")
	case "previewDigest", "approvalDigest", "reconcileDigest":
		item["pattern"] = "^[0-9a-f]{64}$"
	case "cursor":
		item["description"] = "Opaque cursor from the same run. Reload run_context on expiration."
	case "waitSeconds":
		item["minimum"], item["maximum"] = 1, 30
	case "reason":
		item["maxLength"] = 512
	case "evidenceRefs":
		item["maxItems"] = 8
		item["items"].(schema)["maxLength"] = 256
	case "limit":
		item["minimum"], item["maximum"] = 1, MaxPageSize
	case "revision", "iteration", "baseRevision", "controlEpoch":
		item["minimum"] = 1
	case "seconds", "leaseSeconds", "timeoutSeconds":
		item["minimum"], item["maximum"] = 1, 86400
	case "port":
		item["minimum"], item["maximum"] = 1, 65535
	case "replicas":
		item["minimum"], item["maximum"] = 0, 10000
	case "resumeAt":
		item["description"] = "Exact stepId and iteration. Use $end with iteration 1 after all branches finish, or rollback with cursor + 1 during a restore."
	case "externalTaskId":
		item["pattern"] = ExternalTaskPattern
		item["description"] = "External correlation key. Does not replace requestId."
	case "requestId":
		item["pattern"] = "^[0-9]{8}T[0-9]{6}Z-[A-Za-z0-9][a-zA-Z0-9._-]{0,95}$"
		item["description"] = "UTC timestamp YYYYMMDDThhmmssZ and unique suffix, separated by a hyphen. Saved before sending. Reuse after any ambiguous response."
	case "control":
		item["enum"] = []string{"pause", "resume", "takeover", "renew", "handback", "cancel", "resolve"}
	case "businessVerdict":
		item = enumerated("Passed", "Failed", "Inconclusive")
		item["description"] = "Caller assessment of this decision, with reason and evidenceRefs. Never derived from runState."
	case "decision":
		item["enum"] = []string{"continue", "takeover", "stop"}
	case "resolution":
		item["enum"] = []string{"Succeeded", "Failed"}
	case "template":
		item["description"] = "Name of an administrator-registered Job template for this target."
	case "evidence":
		item["minLength"], item["maxLength"] = 4, 512
		item["description"] = "Reference to confirmed external completion evidence, without credentials."
	}
	return item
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
		properties := schema{}
		var required []string
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.Anonymous {
				maps.Copy(properties, infer(f.Type)["properties"].(schema))
				continue
			}
			name, flags, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "-" || name == "" {
				continue
			}
			properties[name] = inferField(name, f.Type)
			if flags != "omitzero" && flags != "omitempty" && name != "needs" {
				required = append(required, name)
			}
		}
		result := schema{"type": "object", "properties": properties, "additionalProperties": false}
		if len(required) > 0 {
			result["required"] = required
		}
		if t == reflect.TypeOf(v.Action{}) {
			actionShape(result)
		}
		return result
	case reflect.Map:
		return schema{"type": "object", "additionalProperties": infer(t.Elem())}
	case reflect.Slice:
		return schema{"type": "array", "items": infer(t.Elem())}
	case reflect.Int, reflect.Int64:
		return schema{"type": "integer"}
	case reflect.Bool:
		return schema{"type": "boolean"}
	default:
		return schema{"type": "string"}
	}
}
func (op Operation) Schema() schema {
	all := infer(reflect.TypeOf(Args{}))["properties"].(schema)
	in := inputs[op.Name]
	props := schema{}
	for _, field := range in.names() {
		props[field] = all[field]
	}
	result := schema{"type": "object", "properties": props, "additionalProperties": false}
	if in.required != "" {
		result["required"] = strings.Fields(in.required)
	}
	inputShape(op, result)
	return result
}
