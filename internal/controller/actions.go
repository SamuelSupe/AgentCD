package controller

import (
	"context"
	"slices"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/policy"
)

type choiceInput struct {
	Required []string `json:"required"`
}
type invocation struct {
	RequiresRole string                 `json:"requiresRole,omitempty"`
	Inputs       map[string]choiceInput `json:"choiceInputs,omitempty"`
	Tool         string                 `json:"tool"`
	Arguments    map[string]any         `json:"arguments"`
	Required     []string               `json:"required,omitempty"`
	Choices      []string               `json:"choices,omitempty"`
}

func markRoles(actions []invocation) []invocation {
	for i := range actions {
		role := contract.ToolRole(actions[i].Tool)
		if role != "core" {
			actions[i].RequiresRole = role
		}
	}
	return actions
}

func resumePositions(r *v.Run) []v.Position {
	if r.Restore != nil {
		p := v.Position{StepID: "rollback", Iteration: r.Restore.Cursor + 1}
		if checkResumePosition(r, &p) == nil {
			return []v.Position{p}
		}
		return nil
	}
	var out []v.Position
	for _, s := range r.Plan.Steps {
		p := v.Position{StepID: s.ID, Iteration: 1}
		if checkResumePosition(r, &p) == nil {
			out = append(out, p)
		}
	}
	p := v.Position{StepID: "$end", Iteration: 1}
	if checkResumePosition(r, &p) == nil {
		out = append(out, p)
	}
	return out
}

func (e *Engine) actions(ctx context.Context, auth policy.Access, who string, r *v.Run, next []string) []invocation {
	result := make([]invocation, 0, len(next))
	for _, name := range next {
		item := invocation{Tool: name}
		switch name {
		case "run_context", "app_inspect":
			continue
		case "run_review":
			for _, g := range e.gateReviews(r) {
				if g.Status != "Pending" || hasVoted(g.Votes, who) {
					continue
				}
				args := runArguments(r)
				args["stepId"], args["iteration"], args["approvalDigest"] = g.StepID, g.Iteration, g.Digest
				result = append(result, invocation{Tool: "run_review", Arguments: args, Required: []string{"mode", "reason", "evidenceRefs"}, Choices: []string{"approve", "reject"}})
			}
			continue
		case "run_coordinate":
			item.Arguments = runArguments(r)
			item.Required = []string{"mode", "reason"}
			item.Choices = coordinationChoices(r, who, e.now())
			if slices.Contains(item.Choices, "offer") {
				item.Inputs = map[string]choiceInput{"offer": {Required: []string{"assignee"}}}
			}
		case "app_repair":
			item.Arguments = map[string]any{"target": r.Target, "mode": "preview"}
		case "release_rollback":
			if slices.Contains(next, "run_decide") {
				result = e.appendDecisionActions(ctx, result, auth, who, r, name)
				continue
			}
			if r.Finished() && r.Release != nil && r.Release.PromotedAt != nil && r.Restore == nil {
				item.Arguments = map[string]any{"target": r.Target, "sourceRunId": r.ID}
			} else {
				item.Arguments = runArguments(r)
			}
		case "operation_submit":
			item.Arguments = runArguments(r)
			item.Required = []string{"action"}
		case "run_decide":
			result = e.appendDecisionActions(ctx, result, auth, who, r, name)
			continue
		case "resolve":
			for i := range r.Steps {
				a := &r.Steps[i]
				if a.State != v.Unknown {
					continue
				}
				args := controlArguments(r, name)
				args["operationId"] = a.ID
				result = append(result, invocation{Tool: "run_control", Arguments: args, Required: []string{"resolution", "evidence"}, Choices: []string{v.Succeeded, v.Failed}})
			}
			continue
		case "resume", "handback":
			for _, p := range resumePositions(r) {
				args := controlArguments(r, name)
				args["resumeAt"] = p
				result = append(result, invocation{Tool: "run_control", Arguments: args})
			}
			continue
		default:
			item.Tool = "run_control"
			item.Arguments = controlArguments(r, name)
		}
		result = append(result, item)
	}
	return markRoles(result)
}

func runArguments(r *v.Run) map[string]any {
	return map[string]any{"runId": r.ID, "baseRevision": r.Revision, "controlEpoch": r.Control.Epoch}
}

func controlArguments(r *v.Run, name string) map[string]any {
	args := runArguments(r)
	args["control"] = name
	return args
}

// Both tools must name exactly the waiting gate. Rollback has a dedicated
// entry point and needs none of the continuation-specific inputs.
func (e *Engine) appendDecisionActions(ctx context.Context, result []invocation, auth policy.Access, who string, r *v.Run, name string) []invocation {
	var alternatives []string
	if name == "run_decide" {
		for _, name := range []string{"takeover", "cancel"} {
			if r.Release != nil && name == "takeover" {
				continue
			}
			if _, err := auth.Check(ctx, who, r.Target, v.Action{Type: name}); err == nil {
				if name == "cancel" {
					name = "stop"
				}
				alternatives = append(alternatives, name)
			}
		}
	}
	for i := range r.Steps {
		a := &r.Steps[i]
		if !openDecision(a, e.now()) {
			continue
		}
		args := runArguments(r)
		args["stepId"], args["iteration"] = a.StepID, a.Iteration
		if name == "release_rollback" {
			result = append(result, invocation{Tool: name, Arguments: args})
			continue
		}
		choices := slices.Clone(alternatives)
		review := e.gateReview(r, a)
		if (review == nil || review.Status == "Approved") && (r.Release == nil || r.Release.Incident == nil && r.Release.ApprovalPolicy.Open(e.now())) {
			choices = append([]string{"continue"}, choices...)
		}
		if len(choices) == 0 {
			continue
		}
		inputs := make(map[string]choiceInput, len(choices))
		for _, choice := range choices {
			rule := choiceInput{Required: []string{}}
			if choice == "continue" && r.Release != nil {
				rule.Required = []string{"reason", "evidenceRefs"}
			}
			inputs[choice] = rule
		}
		result = append(result, invocation{Tool: name, Arguments: args, Required: []string{"decision"}, Choices: choices, Inputs: inputs})
	}
	return result
}
