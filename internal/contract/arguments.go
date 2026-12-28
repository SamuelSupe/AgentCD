package contract

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	v "agentcd/api/v1alpha1"
)

const (
	MaxPageSize = 100
)

// Number distinguishes an absent option (the caller's default) from a
// supplied zero, a malformed value or a number outside the API contract.
func Number(name, value string) (int, error) {
	n, err := strconv.ParseInt(value, 10, 32)
	switch name {
	case "waitSeconds":
		if err != nil || n < 1 || n > 30 {
			return 0, v.Err(400, "INVALID_WAIT", "waitSeconds must be in 1..30")
		}
	case "limit":
		if err != nil || n < 1 || n > MaxPageSize {
			return 0, v.Err(400, "INVALID_PAGE", "limit must be in 1..%d", MaxPageSize)
		}
	case "revision":
		if err != nil || n < 1 {
			return 0, v.Err(400, "INVALID_REVISION", "revision must be a positive integer")
		}
	default:
		return 0, v.Err(400, "INVALID_ARGUMENT", "unknown numeric option")
	}
	return int(n), nil
}

// Decode preserves presence while validating zero-valued arguments. Flags
// and positional parameters are merged afterwards by the CLI.
func (op Operation) Decode(data []byte, args *Args) error {
	var raw map[string]json.RawMessage
	if Strict(data, args) != nil || json.Unmarshal(data, &raw) != nil || raw == nil {
		return v.Err(400, "INVALID_JSON", "expected a JSON argument object with known fields")
	}
	in := inputs[op.Name]
	allowed := in.names()
	for name, value := range raw {
		if !slices.Contains(allowed, name) {
			return v.Err(400, "INVALID_ARGUMENT", "unexpected field %s", name)
		}
		switch name {
		case "action":
			if args.Action != nil && args.Action.Type == "job" {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(value, &fields); err != nil {
					return v.Err(400, "INVALID_JSON", "expected a Job action")
				}
				for field := range fields {
					if field != "type" && field != "template" {
						return v.Err(422, "INVALID_PLAN", "a Job accepts only its registered template name")
					}
				}
			}
		case "limit", "revision", "waitSeconds":
			if _, err := Number(name, string(value)); err != nil {
				return err
			}
		case "externalTaskId":
			if args.ExternalTaskID == "" {
				return v.Err(400, "INVALID_ARGUMENT", "empty externalTaskId")
			}
		case "requestId":
			if args.RequestID == "" {
				return v.Err(400, "REQUEST_ID_INVALID", "omit requestId to generate an ID, or supply a nonempty ID")
			}
		}
	}
	return nil
}

func (op Operation) Preview(args Args) bool {
	return (op.Kind == "adopt" || op.Kind == "repair") && args.Mode == "preview"
}

// Command translates the one public rollback tool into the existing authorization
// paths. The persisted command and the client journal must hash the same value.
func (op Operation) Command(args Args) v.Command {
	cmd := v.Command{Kind: op.Kind, Input: args.Input}
	if op.Name == "release_rollback" {
		switch {
		case args.SourceRunID != "":
			cmd.Kind = "operation"
			cmd.Input.Action = &v.Action{Type: "rollback", SourceRunID: args.SourceRunID}
		case args.StepID != "":
			cmd.Kind = "decide"
			cmd.Input.Decision = "rollback"
		default:
			cmd.Kind = "control"
			cmd.Input.Control = "rollback"
		}
	}
	return cmd
}

func ValidUntil(s string) bool {
	return slices.Contains([]string{"", "change", "decision", "intervention", "action", "finished"}, s)
}

func (op Operation) validateMode(a Args) error {
	invalid := func(message string) error { return v.Err(400, "INVALID_ARGUMENT", "%s", message) }
	if a.ExternalTaskID != "" && a.RunID != "" {
		return invalid("existing runs retain their externalTaskId")
	}
	switch op.Name {
	case "release_rollback":
		if a.SourceRunID != "" {
			if a.Target == nil || a.RunID != "" || a.Epoch != 0 || a.BaseRevision != 0 || a.StepID != "" || a.Iteration != 0 || a.BusinessVerdict != "" || a.CancelActive {
				return invalid("historical rollback requires target and sourceRunId only, plus optional notes")
			}
		} else if a.RunID == "" || a.Target != nil || a.BaseRevision <= 0 || a.Epoch <= 0 || (a.StepID == "") != (a.Iteration == 0) || a.Iteration < 0 || (a.StepID != "" && a.CancelActive) || (a.StepID == "" && a.BusinessVerdict != "") {
			return invalid("supply runId, baseRevision and controlEpoch, with stepId and iteration for a gate")
		}
	case "operation_submit", "run_control", "run_decide":
		if a.Control == "rollback" || a.Decision == "rollback" || a.Action != nil && a.Action.Type == "rollback" {
			return invalid("use release_rollback")
		}
	case "app_repair", "app_adopt":
		if op.Preview(a) {
			if a.RequestID != "" || a.PreviewDigest != "" || a.ApprovalDigest != "" || a.Reason != "" || len(a.EvidenceRefs) > 0 {
				return invalid("preview does not accept confirmation or request fields")
			}
		} else if a.Mode != "apply" || a.PreviewDigest == "" || strings.TrimSpace(a.Reason) == "" || (op.Kind == "adopt" && a.ReleaseVersion == "") {
			return invalid("apply requires mode, previewDigest, reason and the adoption version when adopting")
		}
	case "identity_get":
		if a.View != "" && a.View != "permissions" {
			return invalid("unknown identity view")
		}
	case "app_inspect":
		if !slices.Contains([]string{"", "all", "summary", "live", "permissions", "diagnosis"}, a.View) {
			return invalid("unknown application view")
		}
	case "run_watch":
		if !ValidUntil(a.Until) {
			return invalid("unknown watch condition")
		}
	case "run_context":
		if !ValidUntil(a.Until) {
			return invalid("unknown watch condition")
		}
		if !slices.Contains([]string{"", "summary", "full"}, a.View) {
			return invalid("unknown context view")
		}
	case "request_get", "request_list":
		if op.Name == "request_get" && a.RequestID != "" {
			if a.ExternalTaskID != "" || a.View != "" || a.Namespace != "" || a.App != "" || a.Limit != 0 || a.After != "" {
				return invalid("use requestId alone for the exact receipt")
			}
		} else if !(a.View == "recent" || a.View == "unresolved" || op.Name == "request_list" && a.View == "") || (a.Namespace == "") != (a.App == "") {
			return invalid("supply requestId or view=unresolved|recent with optional namespace and app")
		}
	case "agent_inbox":
		if !slices.Contains([]string{"", "events", "pending", "actionable"}, a.View) || (a.View == "actionable" || a.View == "pending") && (a.Subscription != "" || a.Namespace != "" && a.After != "" || a.View == "pending" && a.WaitSeconds != 0) {
			return invalid("invalid inbox view, pagination, subscription or wait")
		}
		if (a.Namespace == "") != (a.App == "") {
			return invalid("namespace and app must be supplied together")
		}
	}
	return nil
}
