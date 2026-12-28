package controller

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
	"agentcd/internal/workflow"
)

var externalTaskPattern = regexp.MustCompile(contract.ExternalTaskPattern)
var previewPattern = regexp.MustCompile("^[0-9a-f]{64}$")

func validateCommandFields(c v.Command) error {
	fields := contract.CommandFields(c.Kind)
	if len(fields) == 0 {
		return workflow.Invalid("unknown command")
	}
	raw, _ := json.Marshal(c.Input)
	var values map[string]json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil {
		return workflow.Invalid("invalid input")
	}
	for k := range values {
		if !slices.Contains(fields, k) {
			return workflow.Invalid("unexpected field %s for %s", k, c.Kind)
		}
	}
	in := c.Input
	if in.ExternalTaskID != "" && (!externalTaskPattern.MatchString(in.ExternalTaskID) || in.RunID != "" || c.Kind != "release" && c.Kind != "operation") {
		return workflow.Invalid("externalTaskId requires a new release or independent operation and a valid 1..128 character ID")
	}
	if len(in.Reason) > 512 || len(in.EvidenceRefs) > 8 || v.Size(in.EvidenceRefs) > 1024 {
		return workflow.Invalid("decision notes exceed 512 bytes or 8 evidence references (1024 bytes)")
	}
	for _, ref := range in.EvidenceRefs {
		if len(ref) > 256 || strings.TrimSpace(ref) == "" || strings.ContainsAny(ref, "\r\n\x00") {
			return workflow.Invalid("expected a nonempty single-line evidence reference of at most 256 bytes")
		}
	}
	if in.ApprovalDigest != "" && !previewPattern.MatchString(in.ApprovalDigest) {
		return workflow.Invalid("invalid approvalDigest")
	}
	return nil
}

func validateCommand(c v.Command) error {
	if err := validateCommandFields(c); err != nil {
		return err
	}
	in := c.Input
	switch c.Kind {
	case "propose", "review", "vote":
		return validateReview(c)
	case "coordinate":
		return validateCoordination(in)
	case "inboxAck":
		if in.Cursor == "" || len(in.Cursor) > 80 || in.Subscription != "" && !workflow.Name(in.Subscription) || in.ReconcileDigest != "" && !previewPattern.MatchString(in.ReconcileDigest) {
			return workflow.Invalid("supply the target cursor from agent_inbox and any required reconciliation digest")
		}
	case "delivery":
		return validateDelivery(in)
	case "subscribe", "unsubscribe":
		retireInbox := c.Kind == "unsubscribe" && in.Subscription == inboxName
		if (!retireInbox && !workflow.Name(in.Subscription)) || len(in.Cursor) > 80 {
			return workflow.Invalid("supply a valid subscription name and optional starting cursor")
		}
		for i, kind := range in.EventTypes {
			if !slices.Contains(v.EventTypes, kind) || slices.Contains(in.EventTypes[:i], kind) {
				return workflow.Invalid("invalid or repeated event type")
			}
		}
	case "repair":
		if !previewPattern.MatchString(in.PreviewDigest) || strings.TrimSpace(in.Reason) == "" {
			return workflow.Invalid("repair requires previewDigest and reason")
		}
	case "adopt":
		if !workflow.Version(in.ReleaseVersion) || !previewPattern.MatchString(in.PreviewDigest) || strings.TrimSpace(in.Reason) == "" {
			return workflow.Invalid("adoption requires releaseVersion, previewDigest and reason")
		}
	case "register":
		if !workflow.Version(in.ReleaseVersion) || len(in.Image) > 326 || !policy.PinnedImage(in.Image) {
			return workflow.Invalid("registration requires releaseVersion and an image pinned by SHA-256")
		}
	case "release":
		if !workflow.Version(in.ReleaseVersion) || !previewPattern.MatchString(in.PreviewDigest) {
			return workflow.Invalid("release requires a catalog releaseVersion and previewDigest")
		}
	case "manage":
		if !slices.Contains([]string{"active", "suspended", "archived"}, in.Mode) || !previewPattern.MatchString(in.AppDigest) || strings.TrimSpace(in.Reason) == "" {
			return workflow.Invalid("manage requires mode, current appDigest and reason")
		}
	case "operation":
		if err := validateOperation(in); err != nil {
			return err
		}
	case "control":
		if err := validateControl(in); err != nil {
			return err
		}
	case "decide":
		if in.StepID == "" || in.Iteration < 1 || !slices.Contains([]string{"continue", "takeover", "rollback", "stop"}, in.Decision) {
			return workflow.Invalid("decision requires stepId, iteration and continue, takeover, rollback or stop")
		}
	}
	if in.BusinessVerdict != "" && (!slices.Contains([]string{"Passed", "Failed", "Inconclusive"}, in.BusinessVerdict) || strings.TrimSpace(in.Reason) == "" || len(in.EvidenceRefs) == 0 || in.Decision == "") {
		return workflow.Invalid("a businessVerdict requires Passed, Failed or Inconclusive, a reason, evidenceRefs and a final decision")
	}
	if in.BusinessVerdict != "" && ((in.Decision == "continue") != (in.BusinessVerdict == "Passed") || in.Decision == "takeover") {
		return workflow.Invalid("when declaring a verdict use Passed for continue, Failed or Inconclusive for rollback or stop")
	}
	if in.LeaseSeconds < 0 || in.LeaseSeconds > 86400 {
		return workflow.Invalid("leaseSeconds must be in 1..86400")
	}
	if in.LeaseSeconds != 0 && in.Control != "renew" && in.Control != "takeover" && in.Decision != "takeover" {
		return workflow.Invalid("leaseSeconds not applicable")
	}
	return nil
}

func validateOperation(in v.Input) error {
	if in.Action == nil || in.Timeout < 0 || in.Timeout > 86400 {
		return workflow.Invalid("operation requires an action and valid timeoutSeconds")
	}
	if in.RunID == "" && (in.Epoch != 0 || in.BaseRevision != 0) {
		return workflow.Invalid("a new operation has no prior control or revision")
	}
	if in.Action.Type == "rollback" {
		if (in.RunID == "") == (in.Action.SourceRunID == "") {
			return workflow.Invalid("use either the current runId or an explicit sourceRunId")
		}
		if in.Action.SourceRunID != "" && !workflow.Name(in.Action.SourceRunID) {
			return workflow.Invalid("invalid sourceRunId")
		}
	}
	if in.RunID != "" && slices.Contains([]string{"decision", "wait"}, in.Action.Type) {
		return workflow.Invalid("a delegated operation must be executable")
	}
	return nil
}

func validateControl(in v.Input) error {
	if !slices.Contains([]string{"pause", "resume", "takeover", "renew", "handback", "cancel", "rollback", "resolve"}, in.Control) {
		return workflow.Invalid("unknown control action")
	}
	if in.ResumeAt != nil && in.Control != "handback" && in.Control != "resume" {
		return workflow.Invalid("resumeAt only applies to handback or resume")
	}
	if in.CancelActive && !slices.Contains([]string{"takeover", "pause", "cancel", "handback", "rollback"}, in.Control) {
		return workflow.Invalid("cancelActive is not valid here")
	}
	if (in.OperationID != "" || in.Resolution != "" || in.Evidence != "") && in.Control != "resolve" {
		return workflow.Invalid("evidence only applies to resolve")
	}
	return nil
}
