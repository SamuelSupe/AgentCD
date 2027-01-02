package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/client"
	"agentcd/internal/contract"
)

const reviewHelpText = `agentctl review - human-gated dual-panel review and decision CLI

Usage:
  agentctl review list [--namespace NS --app APP] [--view actionable|pending] [--limit N] [--json]
  agentctl review show NAMESPACE/APP [--run-id RUN] [--json]
  agentctl review decide NAMESPACE/APP --continue|--freeze|--rollback [flags]

Decide Flags:
  --continue                      Approve and continue the waiting gate
  --freeze                        Immediately pause/freeze the active run (human emergency stop)
  --rollback                      Roll back the waiting gate or active run
  --run-id RUN                    Explicit run ID (auto-discovered from target if omitted)
  --step-id STEP                  Explicit waiting step ID (auto-discovered if omitted)
  --iteration N                   Explicit waiting step iteration (auto-discovered if omitted)
  --reason TEXT                   Audit reason (required for --continue; recommended for all)
  --evidence-refs REF[,REF...]    Comma-separated external evidence references
  --business-verdict VERDICT      Optional verdict: Passed (for --continue) | Failed | Inconclusive
  --confirm NAMESPACE/APP         Explicit confirmation required for forwardOnly or high-risk steps
  --request-id ID                 Optional idempotency key for safe write replay

Connection Flags:
  --server URL  --ca FILE  --token-file FILE  --state-dir DIR  --timeout DURATION

Panel 1 displays immutable Control-Plane Ground Truth; Panel 2 displays untrusted
AI Agent Advisory notes (sanitized against terminal escape injection).
`

type reviewCaller interface {
	Call(ctx context.Context, op contract.Operation, args contract.Args) (json.RawMessage, error)
}

// reviewSnapshot holds the decoded control-plane API responses used to render
// the dual-panel review view and drive decisions.
type reviewSnapshot struct {
	Target   v.Target
	Inspect  *reviewInspectDoc
	Bundle   *reviewBundleInspectDoc
	Approval *reviewApprovalDoc
	Context  *reviewContextDoc
	Now      time.Time
}

type reviewAppState struct {
	v.ApplicationState
}

func (s *reviewAppState) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if strings.HasPrefix(trimmed, `"`) {
		var mode string
		if err := json.Unmarshal(data, &mode); err != nil {
			return err
		}
		s.Mode = mode
		return nil
	}
	return json.Unmarshal(data, &s.ApplicationState)
}

type reviewInspectDoc struct {
	Target        v.Target       `json:"target"`
	State         reviewAppState `json:"state"`
	AppDigest     string         `json:"appDigest"`
	ActiveRunID   string         `json:"activeRunId"`
	RunState      string         `json:"runState"`
	WindowOpen    *bool          `json:"windowOpen"`
	RollbackScope string         `json:"rollbackScope"`
	Application   struct {
		Strategy          string `json:"strategy"`
		DataCompatibility string `json:"dataCompatibility"`
		Partitions        []int  `json:"partitions"`
		Workload          *struct {
			Kind         string `json:"kind"`
			Name         string `json:"name"`
			ServiceName  string `json:"serviceName"`
			APIVersion   string `json:"apiVersion"`
			ResourceKind string `json:"resourceKind"`
		} `json:"workload"`
		Approval struct {
			Mode         string `json:"mode"`
			RequireHuman bool   `json:"requireHuman"`
			StartUTC     string `json:"startUTC"`
			EndUTC       string `json:"endUTC"`
			TTLSeconds   int    `json:"ttlSeconds"`
		} `json:"approval"`
	} `json:"application"`
	Live map[string]any `json:"live"`
}

type reviewBundleInspectDoc struct {
	Target     v.Target         `json:"target"`
	State      v.BundleState    `json:"state"`
	SpecDigest string           `json:"specDigest"`
	WindowOpen *bool            `json:"windowOpen"`
	Approval   v.ApprovalPolicy `json:"approval"`
	Live       map[string]any   `json:"live"`
}

type reviewApprovalDoc struct {
	Target     v.Target `json:"target"`
	Status     string   `json:"status"`
	Required   int      `json:"required"`
	WindowOpen bool     `json:"windowOpen"`
	CanReview  bool     `json:"canReview"`
	Policy     struct {
		Mode         string `json:"mode"`
		RequireHuman bool   `json:"requireHuman"`
		StartUTC     string `json:"startUTC"`
		EndUTC       string `json:"endUTC"`
		TTLSeconds   int    `json:"ttlSeconds"`
	} `json:"policy"`
	Proposal *struct {
		ID                string   `json:"id"`
		Subject           string   `json:"subject"`
		SubjectIsHuman    bool     `json:"subjectIsHuman"`
		Scope             string   `json:"scope"`
		ReleaseVersion    string   `json:"releaseVersion"`
		BundleVersion     string   `json:"bundleVersion"`
		BundleDigest      string   `json:"bundleDigest"`
		OperationTemplate string   `json:"operationTemplate"`
		Image             string   `json:"image"`
		ConfigDigest      string   `json:"configDigest"`
		PreviewDigest     string   `json:"previewDigest"`
		ApprovalDigest    string   `json:"approvalDigest"`
		Status            string   `json:"status"`
		Reason            string   `json:"reason"`
		EvidenceRefs      []string `json:"evidenceRefs"`
		Deadline          string   `json:"deadline"`

		ReviewedTemplate *v.TemplateBinding `json:"reviewedTemplate"`

		Changes []struct {
			Resource string   `json:"resource"`
			Effect   string   `json:"effect"`
			UID      string   `json:"uid"`
			Fields   []string `json:"fields"`
		} `json:"changes"`
		Votes []reviewVote `json:"votes"`
	} `json:"proposal"`
}

type reviewVote struct {
	Reviewer     string   `json:"reviewer"`
	Mode         string   `json:"mode"`
	Reason       string   `json:"reason"`
	EvidenceRefs []string `json:"evidenceRefs"`
	At           string   `json:"at"`
}

type reviewAssessment struct {
	Subject        string   `json:"subject"`
	Recommendation string   `json:"recommendation"`
	Summary        string   `json:"summary"`
	EvidenceRefs   []string `json:"evidenceRefs"`
	At             string   `json:"at"`
}

type reviewGate struct {
	StepID         string             `json:"stepId"`
	Iteration      int                `json:"iteration"`
	ApprovalDigest string             `json:"approvalDigest"`
	Required       int                `json:"required"`
	Status         string             `json:"status"`
	Deadline       string             `json:"deadline"`
	Votes          []reviewVote       `json:"votes"`
	Assessments    []reviewAssessment `json:"assessments"`
}

type reviewAction struct {
	Tool      string         `json:"tool"`
	Arguments map[string]any `json:"arguments"`
	Choices   []string       `json:"choices"`
	Required  []string       `json:"required"`
	Available *bool          `json:"available"`
}

type reviewHook struct {
	Stage        string         `json:"stage"`
	StepID       string         `json:"stepId"`
	Template     string         `json:"template"`
	State        string         `json:"state"`
	Outcome      string         `json:"outcome"`
	ExitCode     *int           `json:"exitCode"`
	Code         string         `json:"code"`
	Summary      string         `json:"summary"`
	Metrics      map[string]any `json:"metrics"`
	EvidenceRefs []string       `json:"evidenceRefs"`
}

type reviewContextDoc struct {
	Cluster                  string   `json:"cluster"`
	Target                   v.Target `json:"target"`
	RunID                    string   `json:"runId"`
	RunState                 string   `json:"runState"`
	Stage                    string   `json:"stage"`
	ConfiguredTrafficPercent *int     `json:"configuredTrafficPercent"`
	StageReadyAt             string   `json:"stageReadyAt"`
	DecisionDeadline         string   `json:"decisionDeadline"`
	AppliedRevision          int      `json:"appliedRevision"`
	ControlEpoch             int64    `json:"controlEpoch"`
	Finished                 bool     `json:"finished"`
	Control                  struct {
		Mode   string `json:"mode"`
		Epoch  int64  `json:"epoch"`
		Holder string `json:"holder"`
		Reason string `json:"reason"`
	} `json:"control"`
	Release *struct {
		Strategy          string `json:"strategy"`
		Result            string `json:"result"`
		WorkloadKind      string `json:"workloadKind"`
		DataCompatibility string `json:"dataCompatibility"`
		RollbackScope     string `json:"rollbackScope"`
		ApprovalPolicy    *struct {
			Mode         string `json:"mode"`
			RequireHuman bool   `json:"requireHuman"`
			StartUTC     string `json:"startUTC"`
			EndUTC       string `json:"endUTC"`
		} `json:"approvalPolicy"`
		Candidate struct {
			Version        string `json:"version"`
			Image          string `json:"image"`
			ArtifactDigest string `json:"artifactDigest"`
			ConfigDigest   string `json:"configDigest"`
			Replicas       int    `json:"replicas"`
			Slot           struct {
				Deployment string `json:"deployment"`
				Track      string `json:"track"`
			} `json:"slot"`
		} `json:"candidate"`
		Stable *struct {
			Version        string `json:"version"`
			Image          string `json:"image"`
			ArtifactDigest string `json:"artifactDigest"`
		} `json:"stable"`
	} `json:"release"`
	Bundle         *v.BundleRecord `json:"bundle,omitempty"`
	Hooks          []reviewHook    `json:"hooks"`
	Reviews        []reviewGate    `json:"reviews"`
	Actions        []reviewAction  `json:"actions"`
	AppliedChanges []struct {
		OperationID string `json:"operationId"`
		StepID      string `json:"stepId"`
		Type        string `json:"type"`
		Resource    string `json:"resource"`
		UID         string `json:"uid"`
		Removed     bool   `json:"removed"`
	} `json:"appliedChanges"`
	Issues []struct {
		Code     string `json:"code"`
		Recovery string `json:"recovery"`
	} `json:"issues"`
	AssessmentHistory []struct {
		StepID       string   `json:"stepId"`
		Iteration    int      `json:"iteration"`
		ReportedBy   string   `json:"reportedBy"`
		At           string   `json:"at"`
		Verdict      string   `json:"verdict"`
		Reason       string   `json:"reason"`
		EvidenceRefs []string `json:"evidenceRefs"`
	} `json:"assessmentHistory"`
}

func runReview(ctx context.Context, argv []string, stdin io.Reader, out, errOut io.Writer) error {
	if len(argv) == 0 || isHelpArg(argv[0]) {
		_, err := io.WriteString(out, reviewHelpText)
		return err
	}
	sub := argv[0]
	rest := argv[1:]
	if len(rest) > 0 && isHelpArg(rest[0]) {
		_, err := io.WriteString(out, reviewHelpText)
		return err
	}
	switch sub {
	case "list":
		return runReviewList(ctx, rest, nil, out)
	case "show":
		return runReviewShow(ctx, rest, nil, out)
	case "decide":
		return runReviewDecide(ctx, rest, nil, stdin, out, errOut)
	default:
		return v.Err(400, "INVALID_ARGUMENT", "unknown review subcommand %q; expected list, show or decide", sub)
	}
}

func isHelpArg(s string) bool {
	return s == "help" || s == "-h" || s == "--help"
}

func bindClientFlags(fs *flag.FlagSet, cfg *client.Config) {
	fs.StringVar(&cfg.Server, "server", cfg.Server, "")
	fs.StringVar(&cfg.CAFile, "ca", cfg.CAFile, "")
	fs.StringVar(&cfg.TokenFile, "token-file", cfg.TokenFile, "")
	fs.StringVar(&cfg.StateDir, "state-dir", cfg.StateDir, "")
	fs.DurationVar(&cfg.Timeout, "timeout", cfg.Timeout, "")
}

func resolveReviewCaller(override reviewCaller, cfg client.Config) (reviewCaller, error) {
	if override != nil {
		return override, nil
	}
	return client.New(cfg)
}

func parseTargetArg(raw string) (v.Target, error) {
	ns, app, ok := strings.Cut(raw, "/")
	if !ok || ns == "" || app == "" || strings.Contains(app, "/") {
		return v.Target{}, v.Err(400, "INVALID_ARGUMENT", "expected TARGET as namespace/app, got %q", raw)
	}
	return v.Target{Namespace: ns, App: app}, nil
}

// sanitizeTerminal strips ALL C0/C1 control characters (including ESC 0x1b ANSI
// CSI/OSC sequences) and Unicode Bidi/BOM spoofing controls so untrusted AI text
// can NEVER spoof or overwrite Panel 1.
func sanitizeTerminal(s string, maxLen int) string {
	var b strings.Builder
	b.Grow(min(len(s), maxLen))
	n := 0
	for _, r := range s {
		if r == '\t' || r == '\n' || r == '\r' || r == 0x2028 || r == 0x2029 {
			r = ' '
		} else if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) ||
			r == 0x061c || r == 0x200e || r == 0x200f ||
			(r >= 0x202a && r <= 0x202e) || (r >= 0x2066 && r <= 0x2069) || r == 0xfeff {
			continue
		}
		if n >= maxLen {
			break
		}
		b.WriteRune(r)
		n++
	}
	return strings.TrimSpace(b.String())
}

func runReviewList(ctx context.Context, argv []string, caller reviewCaller, out io.Writer) error {
	cfg := client.Env()
	fs := flag.NewFlagSet("review list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindClientFlags(fs, &cfg)
	var ns, app, view string
	var limit int
	var asJSON bool
	fs.StringVar(&ns, "namespace", "", "")
	fs.StringVar(&app, "app", "", "")
	fs.StringVar(&view, "view", "actionable", "")
	fs.IntVar(&limit, "limit", 20, "")
	fs.BoolVar(&asJSON, "json", false, "")
	if err := fs.Parse(argv); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, werr := io.WriteString(out, reviewHelpText)
			return werr
		}
		return v.Err(400, "INVALID_ARGUMENT", "%s", err.Error())
	}
	if fs.NArg() == 1 && ns == "" && app == "" {
		t, err := parseTargetArg(fs.Arg(0))
		if err != nil {
			return err
		}
		ns, app = t.Namespace, t.App
	} else if fs.NArg() > 0 {
		return v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument")
	}
	if !contract.OneOf(view, "actionable", "pending") {
		return v.Err(400, "INVALID_ARGUMENT", "review list --view must be actionable or pending")
	}
	c, err := resolveReviewCaller(caller, cfg)
	if err != nil {
		return err
	}
	op, ok := contract.Lookup("agent_inbox")
	if !ok {
		return v.Err(500, "INTERNAL_ERROR", "agent_inbox operation unavailable")
	}
	raw, err := c.Call(ctx, op, contract.Args{Namespace: ns, App: app, View: view, Limit: limit})
	if err != nil {
		return err
	}
	if asJSON {
		_, err = out.Write(append(raw, '\n'))
		return err
	}
	return renderReviewList(out, raw, time.Now().UTC())
}

func renderReviewList(out io.Writer, raw json.RawMessage, now time.Time) error {
	var page struct {
		Items []struct {
			Target  v.Target        `json:"target"`
			Pending []v.PendingWork `json:"pending"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		return v.Err(503, "INVALID_RESPONSE", "could not decode inbox response")
	}
	var b strings.Builder
	b.WriteString("AgentCD Pending Reviews & Waiting Gates\n")
	b.WriteString(strings.Repeat("=", 78) + "\n")
	count := 0
	for _, item := range page.Items {
		for _, w := range item.Pending {
			count++
			id := cmp.Or(w.RunID, shortDigest(w.Digest), "-")
			step := cmp.Or(w.StepID, "-")
			dl := "-"
			if w.Deadline != nil {
				dl = formatRemaining(now, *w.Deadline)
			}
			fmt.Fprintf(&b, "  %-22s  %-11s  %-15s  run/digest=%-18s  step=%-18s  rem=%s\n",
				sanitizeTerminal(item.Target.String(), 40),
				sanitizeTerminal(w.Type, 16),
				sanitizeTerminal(w.Status, 20),
				sanitizeTerminal(id, 32),
				sanitizeTerminal(step, 24),
				dl,
			)
		}
	}
	if count == 0 {
		b.WriteString("  (no pending approvals or waiting gates)\n")
	} else {
		b.WriteString("\nInspect dual-panel facts & AI notes: agentctl review show <namespace/app>\n")
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func runReviewShow(ctx context.Context, argv []string, caller reviewCaller, out io.Writer) error {
	cfg := client.Env()
	pos := ""
	if len(argv) > 0 && !strings.HasPrefix(argv[0], "-") {
		pos, argv = argv[0], argv[1:]
	}
	fs := flag.NewFlagSet("review show", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindClientFlags(fs, &cfg)
	var runID string
	var asJSON bool
	fs.StringVar(&runID, "run-id", "", "")
	fs.BoolVar(&asJSON, "json", false, "")
	if err := fs.Parse(argv); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, werr := io.WriteString(out, reviewHelpText)
			return werr
		}
		return v.Err(400, "INVALID_ARGUMENT", "%s", err.Error())
	}
	if pos == "" && fs.NArg() == 1 {
		pos = fs.Arg(0)
	} else if fs.NArg() > 0 {
		return v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument")
	}
	target, err := parseTargetArg(pos)
	if err != nil {
		return err
	}
	c, err := resolveReviewCaller(caller, cfg)
	if err != nil {
		return err
	}
	snap, err := fetchReviewSnapshot(ctx, c, target, runID, time.Now().UTC())
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"target":   snap.Target,
			"inspect":  snap.Inspect,
			"bundle":   snap.Bundle,
			"approval": snap.Approval,
			"context":  snap.Context,
		})
	}
	_, err = io.WriteString(out, renderDualPanelReview(snap))
	return err
}

func fetchReviewSnapshot(ctx context.Context, c reviewCaller, target v.Target, runID string, now time.Time) (reviewSnapshot, error) {
	snap := reviewSnapshot{Target: target, Now: now}

	var appInspectErr error
	if op, ok := contract.Lookup("app_inspect"); ok {
		raw, err := c.Call(ctx, op, contract.Args{Namespace: target.Namespace, App: target.App, View: "all"})
		if err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) || fault.Status != 404 {
				return snap, err
			}
			appInspectErr = err
		} else {
			var doc reviewInspectDoc
			if uerr := json.Unmarshal(raw, &doc); uerr != nil {
				return snap, v.Err(502, "INVALID_RESPONSE", "cannot decode app_inspect response: %v", uerr)
			}
			snap.Inspect = &doc
		}
	}

	if snap.Inspect == nil {
		if op, ok := contract.Lookup("bundle_inspect"); ok {
			raw, err := c.Call(ctx, op, contract.Args{Namespace: target.Namespace, App: target.App, View: "all"})
			if err != nil {
				var fault *v.Error
				if !errors.As(err, &fault) || (fault.Status != 404 && fault.Status != 501) {
					return snap, err
				}
			} else {
				var doc reviewBundleInspectDoc
				if uerr := json.Unmarshal(raw, &doc); uerr != nil {
					return snap, v.Err(502, "INVALID_RESPONSE", "cannot decode bundle_inspect response: %v", uerr)
				}
				snap.Bundle = &doc
			}
		}
	}

	if op, ok := contract.Lookup("approval_get"); ok {
		raw, err := c.Call(ctx, op, contract.Args{Namespace: target.Namespace, App: target.App})
		if err != nil {
			var fault *v.Error
			if !errors.As(err, &fault) || fault.Status != 404 {
				return snap, err
			}
		} else {
			var doc reviewApprovalDoc
			if uerr := json.Unmarshal(raw, &doc); uerr != nil {
				return snap, v.Err(502, "INVALID_RESPONSE", "cannot decode approval_get response: %v", uerr)
			}
			snap.Approval = &doc
		}
	}

	explicitRun := runID != ""
	if runID == "" && snap.Inspect != nil && snap.Inspect.ActiveRunID != "" {
		runID = snap.Inspect.ActiveRunID
	}
	if runID == "" {
		if op, ok := contract.Lookup("agent_inbox"); ok {
			if raw, err := c.Call(ctx, op, contract.Args{Namespace: target.Namespace, App: target.App, View: "pending"}); err == nil {
				var page struct {
					Items []struct {
						Pending []v.PendingWork `json:"pending"`
					} `json:"items"`
				}
				if json.Unmarshal(raw, &page) == nil {
					for _, item := range page.Items {
						for _, w := range item.Pending {
							if w.RunID != "" && !contract.OneOf(w.Type, "drift", "health") {
								runID = w.RunID
								break
							}
						}
						if runID != "" {
							break
						}
					}
				}
			}
		}
	}
	if runID == "" {
		if op, ok := contract.Lookup("run_list"); ok {
			if raw, err := c.Call(ctx, op, contract.Args{Namespace: target.Namespace, App: target.App, Limit: 5}); err == nil {
				var page struct {
					Items []struct {
						RunID string `json:"runId"`
						State string `json:"state"`
					} `json:"items"`
				}
				if json.Unmarshal(raw, &page) == nil {
					for _, item := range page.Items {
						if item.RunID != "" && !contract.OneOf(item.State, string(v.Completed), string(v.Failed), string(v.Cancelled)) {
							runID = item.RunID
							break
						}
					}
				}
			}
		}
	}
	bundleFallbackRun := false
	if runID == "" && snap.Bundle != nil && snap.Bundle.State.LastRunID != "" {
		runID = snap.Bundle.State.LastRunID
		bundleFallbackRun = true
	}
	if runID != "" {
		if op, ok := contract.Lookup("run_context"); ok {
			raw, err := c.Call(ctx, op, contract.Args{Input: v.Input{RunID: runID}, View: "full"})
			if err != nil {
				if !bundleFallbackRun {
					return snap, err
				}
			} else {
				var doc reviewContextDoc
				if uerr := json.Unmarshal(raw, &doc); uerr != nil {
					if !bundleFallbackRun {
						return snap, v.Err(502, "INVALID_RESPONSE", "cannot decode run_context response: %v", uerr)
					}
				} else {
					if (doc.Target.Namespace != "" || doc.Target.App != "") && doc.Target != target {
						return snap, v.Err(400, "TARGET_MISMATCH", "run %s belongs to %s, not %s", doc.RunID, doc.Target.String(), target.String())
					}
					if !bundleFallbackRun || !doc.Finished {
						snap.Context = &doc
					}
				}
			}
		}
	}
	if snap.Inspect == nil && snap.Bundle == nil && snap.Approval == nil && snap.Context == nil && !explicitRun && appInspectErr != nil {
		return snap, appInspectErr
	}
	return snap, nil
}

func (s reviewSnapshot) dataCompatibility() string {
	if s.Context != nil && s.Context.Release != nil && s.Context.Release.DataCompatibility != "" {
		return s.Context.Release.DataCompatibility
	}
	if s.Inspect != nil && s.Inspect.Application.DataCompatibility != "" {
		return s.Inspect.Application.DataCompatibility
	}
	if s.workloadKind() == "StatefulSet" || s.workloadKind() == "CustomResource" {
		return "forwardOnly"
	}
	return ""
}

func (s reviewSnapshot) workloadKind() string {
	if s.Context != nil && s.Context.Release != nil && s.Context.Release.WorkloadKind != "" {
		return s.Context.Release.WorkloadKind
	}
	if s.Inspect != nil && s.Inspect.Application.Workload != nil && s.Inspect.Application.Workload.Kind != "" {
		return s.Inspect.Application.Workload.Kind
	}
	if s.Bundle != nil {
		return "ManifestBundle"
	}
	return "Deployment"
}

func (s reviewSnapshot) strategy() string {
	if s.Context != nil && s.Context.Release != nil && s.Context.Release.Strategy != "" {
		return s.Context.Release.Strategy
	}
	if s.Inspect != nil && s.Inspect.Application.Strategy != "" {
		return s.Inspect.Application.Strategy
	}
	return ""
}

func (s reviewSnapshot) waitingDecisionAction() *reviewAction {
	if s.Context == nil {
		return nil
	}
	for i := range s.Context.Actions {
		if s.Context.Actions[i].Tool == "run_decide" {
			return &s.Context.Actions[i]
		}
	}
	for i := range s.Context.Actions {
		act := &s.Context.Actions[i]
		if (act.Tool == "release_rollback" || act.Tool == "run_review") && act.Arguments["stepId"] != nil {
			return act
		}
	}
	return nil
}

func (s reviewSnapshot) waitingGate() (stepID string, iteration int) {
	if act := s.waitingDecisionAction(); act != nil {
		if st, ok := act.Arguments["stepId"].(string); ok {
			stepID = st
		}
		if n, ok := contract.ExactInt(act.Arguments["iteration"]); ok {
			iteration = n
		}
		if stepID != "" && iteration > 0 {
			return stepID, iteration
		}
	}
	if s.Context != nil {
		for _, g := range s.Context.Reviews {
			if g.StepID != "" && g.Iteration > 0 && contract.OneOf(g.Status, "Pending", "Approved", "Advisory") {
				return cmp.Or(stepID, g.StepID), cmp.Or(iteration, g.Iteration)
			}
		}
	}
	return stepID, iteration
}

func (s reviewSnapshot) highRiskReasons(action, explicitStepID string) []string {
	var reasons []string
	dc := s.dataCompatibility()
	if dc == "forwardOnly" {
		reasons = append(reasons, "dataCompatibility=forwardOnly (irreversible data; automatic image rollback forbidden)")
	}
	wk := s.workloadKind()
	if wk == "StatefulSet" || wk == "CustomResource" || wk == "DaemonSet" {
		reasons = append(reasons, "stateful/node-scoped workload kind="+wk)
	}
	if action == "rollback" {
		reasons = append(reasons, "rollback modifies live traffic/revision state")
	}
	stepID := explicitStepID
	if stepID == "" {
		stepID, _ = s.waitingGate()
	}
	if stepID == "review100" || stepID == "reviewPartition-0" || strings.HasSuffix(stepID, "-0") {
		reasons = append(reasons, "final cutover / partition-0 gate ("+sanitizeTerminal(stepID, 48)+")")
	}
	if s.Context != nil && s.Context.ConfiguredTrafficPercent != nil && *s.Context.ConfiguredTrafficPercent == 100 {
		reasons = append(reasons, "100% traffic cutover gate")
	}
	if s.Context != nil && s.Context.Bundle != nil {
		b := s.Context.Bundle
		if b.Prune {
			reasons = append(reasons, "ManifestBundle prune=true will delete removed managed objects")
		}
		hasDeferred := slices.ContainsFunc(b.Candidate.Resources, func(r v.BundleManifestDigest) bool { return r.DeferredDryRun }) ||
			(b.Summary != nil && slices.ContainsFunc(b.Summary.Diffs, func(d v.BundleResourceDiff) bool { return d.DeferredDryRun }))
		if hasDeferred {
			reasons = append(reasons, "ManifestBundle includes deferred dry-run objects whose Namespace or CRD did not exist at preview")
		}
	}
	if s.Context != nil {
		for _, h := range s.Context.Hooks {
			if h.Outcome != "" && h.Outcome != "Passed" {
				reasons = append(reasons, fmt.Sprintf("hook %s outcome=%s", sanitizeTerminal(h.Stage, 32), sanitizeTerminal(h.Outcome, 32)))
			}
		}
	}
	return reasons
}

func formatRemaining(now, deadline time.Time) string {
	d := deadline.UTC().Sub(now.UTC())
	if d <= 0 {
		return "EXPIRED (" + deadline.UTC().Format(time.RFC3339) + ")"
	}
	return fmt.Sprintf("%s remaining (until %s)", d.Truncate(time.Second), deadline.UTC().Format(time.RFC3339))
}

func formatUTCWindow(now time.Time, startUTC, endUTC string, open *bool) string {
	if startUTC == "" && endUTC == "" {
		return "unrestricted"
	}
	state := "unknown"
	if open != nil {
		if *open {
			state = "OPEN"
		} else {
			state = "CLOSED"
		}
	}
	// Compute approximate remaining time until endUTC when open.
	rem := ""
	if open != nil && *open && len(endUTC) == 5 {
		if endTod, err := time.Parse("15:04", endUTC); err == nil {
			endTime := time.Date(now.UTC().Year(), now.UTC().Month(), now.UTC().Day(), endTod.Hour(), endTod.Minute(), 0, 0, time.UTC)
			if !endTime.After(now.UTC()) {
				endTime = endTime.Add(24 * time.Hour)
			}
			rem = fmt.Sprintf(" (%s left)", endTime.Sub(now.UTC()).Truncate(time.Second))
		}
	}
	return fmt.Sprintf("%s-%s UTC [%s]%s", sanitizeTerminal(startUTC, 8), sanitizeTerminal(endUTC, 8), state, rem)
}

func shortDigest(d string) string {
	if len(d) > 16 {
		return d[:16] + "..."
	}
	return d
}

// renderDualPanelReview renders a human-readable terminal review screen that
// physically separates Panel 1 (Control-Plane Ground Truth) from Panel 2
// (AI Agent Assessment — verify independently), with ANSI escape neutralization.
func renderDualPanelReview(snap reviewSnapshot) string {
	var b strings.Builder
	hr := strings.Repeat("=", 78)
	sub := strings.Repeat("-", 78)

	b.WriteString(hr + "\n")
	b.WriteString("PANEL 1: CONTROL-PLANE GROUND TRUTH (Immutable — AI cannot modify)\n")
	b.WriteString(hr + "\n")

	cluster := "-"
	if snap.Context != nil && snap.Context.Cluster != "" {
		cluster = sanitizeTerminal(snap.Context.Cluster, 64)
	}
	fmt.Fprintf(&b, "Cluster:           %s\n", cluster)
	fmt.Fprintf(&b, "Target:            %s\n", sanitizeTerminal(snap.Target.String(), 128))
	wk := snap.workloadKind()
	if snap.Inspect != nil && snap.Inspect.Application.Workload != nil && snap.Inspect.Application.Workload.Name != "" {
		wk += "/" + sanitizeTerminal(snap.Inspect.Application.Workload.Name, 64)
	}
	fmt.Fprintf(&b, "Workload:          %s  |  Strategy: %s\n", wk, cmp.Or(sanitizeTerminal(snap.strategy(), 32), "-"))

	if dc := snap.dataCompatibility(); dc != "" {
		if dc == "forwardOnly" {
			fmt.Fprintf(&b, "DataCompatibility: [!!! FORWARD-ONLY — IRREVERSIBLE DATA; NO AUTO-ROLLBACK !!!]\n")
		} else {
			fmt.Fprintf(&b, "DataCompatibility: %s\n", sanitizeTerminal(dc, 32))
		}
	}
	if snap.Inspect != nil && snap.Inspect.RollbackScope != "" {
		fmt.Fprintf(&b, "RollbackScope:     %s\n", sanitizeTerminal(snap.Inspect.RollbackScope, 48))
	}

	// Approval policy & UTC window.
	var apMode, startUTC, endUTC string
	var reqHuman bool
	var winOpen *bool
	if snap.Approval != nil {
		apMode, reqHuman = snap.Approval.Policy.Mode, snap.Approval.Policy.RequireHuman
		startUTC, endUTC = snap.Approval.Policy.StartUTC, snap.Approval.Policy.EndUTC
		w := snap.Approval.WindowOpen
		winOpen = &w
	} else if snap.Inspect != nil {
		apMode, reqHuman = snap.Inspect.Application.Approval.Mode, snap.Inspect.Application.Approval.RequireHuman
		startUTC, endUTC = snap.Inspect.Application.Approval.StartUTC, snap.Inspect.Application.Approval.EndUTC
		winOpen = snap.Inspect.WindowOpen
	} else if snap.Bundle != nil {
		apMode, reqHuman = snap.Bundle.Approval.Mode, snap.Bundle.Approval.RequireHuman
		startUTC, endUTC = snap.Bundle.Approval.StartUTC, snap.Bundle.Approval.EndUTC
		winOpen = snap.Bundle.WindowOpen
	}
	if apMode != "" || reqHuman || startUTC != "" {
		fmt.Fprintf(&b, "Governance:        mode=%s  requireHuman=%t\n", cmp.Or(sanitizeTerminal(apMode, 24), "default"), reqHuman)
		fmt.Fprintf(&b, "UTC Window:        %s\n", formatUTCWindow(snap.Now, startUTC, endUTC, winOpen))
	}

	// Pending proposal hard facts (digests, image, resource UIDs, fields).
	if snap.Approval != nil && snap.Approval.Proposal != nil {
		p := snap.Approval.Proposal
		b.WriteString(sub + "\n")
		fmt.Fprintf(&b, "Proposal:          status=%s  scope=%s  version=%s\n",
			sanitizeTerminal(cmp.Or(p.Status, snap.Approval.Status), 24),
			sanitizeTerminal(p.Scope, 32),
			cmp.Or(sanitizeTerminal(p.ReleaseVersion, 64), sanitizeTerminal(p.BundleVersion, 64), "-"))
		if p.OperationTemplate != "" {
			fmt.Fprintf(&b, "OperationTemplate: %s\n", sanitizeTerminal(p.OperationTemplate, 64))
		}
		if p.BundleDigest != "" {
			fmt.Fprintf(&b, "Bundle Digest:     %s\n", sanitizeTerminal(p.BundleDigest, 200))
		}
		if p.Image != "" {
			fmt.Fprintf(&b, "Exact Image:       %s\n", sanitizeTerminal(p.Image, 200))
		}
		if p.PreviewDigest != "" {
			fmt.Fprintf(&b, "Preview Digest:    %s\n", sanitizeTerminal(p.PreviewDigest, 80))
		}
		if p.ApprovalDigest != "" {
			fmt.Fprintf(&b, "Approval Digest:   %s\n", sanitizeTerminal(p.ApprovalDigest, 80))
		}
		if p.ConfigDigest != "" {
			fmt.Fprintf(&b, "Config Digest:     %s\n", sanitizeTerminal(p.ConfigDigest, 80))
		}
		if tmpl := p.ReviewedTemplate; tmpl != nil && tmpl.PodTemplate != nil {
			fmt.Fprintf(&b, "Pod template:      %s\n", sanitizeTerminal(tmpl.ReviewedDigest, 80))
			if remove := tmpl.PodTemplate.Remove; remove != nil {
				fields, _ := json.Marshal(remove)
				fmt.Fprintf(&b, "Remove settings:   %s\n", sanitizeTerminal(string(fields), len(fields)))
			}
		}
		if p.Deadline != "" {
			if dl, err := time.Parse(time.RFC3339Nano, p.Deadline); err == nil {
				fmt.Fprintf(&b, "Proposal Deadline: %s\n", formatRemaining(snap.Now, dl))
			}
		}
		if len(p.Changes) > 0 {
			b.WriteString("Managed Diff / Resource UIDs:\n")
			for _, ch := range p.Changes {
				fields := ""
				if len(ch.Fields) > 0 {
					fields = " fields=[" + sanitizeTerminal(strings.Join(ch.Fields, ","), 120) + "]"
				}
				fmt.Fprintf(&b, "  - %-30s effect=%-12s uid=%s%s\n",
					sanitizeTerminal(ch.Resource, 64),
					sanitizeTerminal(ch.Effect, 24),
					cmp.Or(sanitizeTerminal(ch.UID, 64), "-"),
					fields)
			}
		}
		if len(p.Votes) > 0 {
			b.WriteString("Proposal Votes:\n")
			for _, vt := range p.Votes {
				fmt.Fprintf(&b, "  - %s: %s (at %s)\n", sanitizeTerminal(vt.Reviewer, 80), sanitizeTerminal(vt.Mode, 16), sanitizeTerminal(vt.At, 32))
			}
		}
	}

	// Active run hard facts (runId, stage, partition/wave, applied changes, hooks, gate deadline, votes).
	if snap.Context != nil {
		c := snap.Context
		b.WriteString(sub + "\n")
		fmt.Fprintf(&b, "Active Run:        %s  state=%s  stage=%s  epoch=%d  rev=%d\n",
			sanitizeTerminal(c.RunID, 64), sanitizeTerminal(c.RunState, 24),
			cmp.Or(sanitizeTerminal(c.Stage, 32), "-"), c.ControlEpoch, c.AppliedRevision)
		if c.Release != nil {
			fmt.Fprintf(&b, "Candidate:         version=%s  image=%s\n",
				sanitizeTerminal(c.Release.Candidate.Version, 64),
				sanitizeTerminal(c.Release.Candidate.Image, 200))
			if c.Release.Candidate.ArtifactDigest != "" {
				fmt.Fprintf(&b, "Artifact Digest:   %s\n", sanitizeTerminal(c.Release.Candidate.ArtifactDigest, 80))
			}
			if c.Release.Stable != nil && c.Release.Stable.Version != "" {
				fmt.Fprintf(&b, "Current Stable:    version=%s  image=%s\n",
					sanitizeTerminal(c.Release.Stable.Version, 64),
					sanitizeTerminal(c.Release.Stable.Image, 200))
			}
		}
		if c.Bundle != nil {
			fmt.Fprintf(&b, "Bundle Candidate:  version=%s  digest=%s\n",
				sanitizeTerminal(c.Bundle.Candidate.Version, 64),
				sanitizeTerminal(c.Bundle.Candidate.Digest, 200))
			if c.Bundle.Stable != nil && c.Bundle.Stable.Version != "" {
				fmt.Fprintf(&b, "Bundle Stable:     version=%s  digest=%s\n",
					sanitizeTerminal(c.Bundle.Stable.Version, 64),
					sanitizeTerminal(c.Bundle.Stable.Digest, 200))
			}
			if c.Bundle.Prune {
				b.WriteString("Bundle Prune:      ENABLED (prune=true — removed objects will be deleted)\n")
			}
			if c.Bundle.Summary != nil && len(c.Bundle.Summary.Diffs) > 0 {
				b.WriteString("Bundle Diffs:\n")
				for _, d := range c.Bundle.Summary.Diffs {
					flags := ""
					if d.DeferredDryRun {
						flags += " [DEFERRED DRY-RUN]"
					}
					if d.Op == v.BundleOpPrune {
						flags += " [PRUNE]"
					}
					fmt.Fprintf(&b, "  - [%s] %s %s/%s%s\n",
						sanitizeTerminal(d.Op, 16),
						sanitizeTerminal(d.GVK.String(), 64),
						cmp.Or(sanitizeTerminal(d.Namespace, 48), "_cluster"),
						sanitizeTerminal(d.Name, 64),
						flags)
				}
			} else if len(c.Bundle.Candidate.Resources) > 0 {
				b.WriteString("Bundle Candidate Resources:\n")
				for _, r := range c.Bundle.Candidate.Resources {
					flags := ""
					if r.DeferredDryRun {
						flags = " [DEFERRED DRY-RUN]"
					}
					fmt.Fprintf(&b, "  - %s %s/%s%s\n",
						sanitizeTerminal(r.GVK.String(), 64),
						cmp.Or(sanitizeTerminal(r.Namespace, 48), "_cluster"),
						sanitizeTerminal(r.Name, 64),
						flags)
				}
			}
		}
		if c.ConfiguredTrafficPercent != nil {
			fmt.Fprintf(&b, "Traffic / Stage:   %d%%  readyAt=%s\n", *c.ConfiguredTrafficPercent, cmp.Or(sanitizeTerminal(c.StageReadyAt, 32), "-"))
		}
		if c.DecisionDeadline != "" {
			if dl, err := time.Parse(time.RFC3339Nano, c.DecisionDeadline); err == nil {
				fmt.Fprintf(&b, "Gate Deadline:     %s\n", formatRemaining(snap.Now, dl))
			} else {
				fmt.Fprintf(&b, "Gate Deadline:     %s\n", sanitizeTerminal(c.DecisionDeadline, 40))
			}
		}
		if act := snap.waitingDecisionAction(); act != nil {
			stepID, _ := act.Arguments["stepId"].(string)
			fmt.Fprintf(&b, "Waiting Gate:      step=%s  choices=%v\n", sanitizeTerminal(stepID, 64), act.Choices)
		}
		if len(c.AppliedChanges) > 0 {
			b.WriteString("Applied Resource Changes (Verified UIDs):\n")
			for _, ch := range c.AppliedChanges {
				fmt.Fprintf(&b, "  - step=%-18s %-28s uid=%s\n",
					sanitizeTerminal(ch.StepID, 32),
					sanitizeTerminal(ch.Resource, 64),
					cmp.Or(sanitizeTerminal(ch.UID, 64), "-"))
			}
		}
		if len(c.Hooks) > 0 {
			b.WriteString("Fail-Closed Hook Snapshot Evidence (/dev/termination-log):\n")
			for _, h := range c.Hooks {
				exitStr := "-"
				if h.ExitCode != nil {
					exitStr = strconv.Itoa(*h.ExitCode)
				}
				fmt.Fprintf(&b, "  - [%s] template=%s  outcome=%s  exit=%s  summary=%s\n",
					sanitizeTerminal(h.Stage, 24),
					sanitizeTerminal(h.Template, 48),
					cmp.Or(sanitizeTerminal(h.Outcome, 24), sanitizeTerminal(h.State, 24)),
					exitStr,
					cmp.Or(sanitizeTerminal(h.Summary, 160), "-"))
				if len(h.Metrics) > 0 {
					keys := slices.Sorted(maps.Keys(h.Metrics))
					var parts []string
					for _, k := range keys {
						parts = append(parts, fmt.Sprintf("%s=%s", sanitizeTerminal(k, 32), sanitizeTerminal(fmt.Sprint(h.Metrics[k]), 64)))
					}
					fmt.Fprintf(&b, "    metrics: %s\n", strings.Join(parts, ", "))
				}
			}
		}
		for _, g := range c.Reviews {
			if len(g.Votes) > 0 {
				fmt.Fprintf(&b, "Gate Votes (%s#%d, required=%d, status=%s):\n",
					sanitizeTerminal(g.StepID, 48), g.Iteration, g.Required, sanitizeTerminal(g.Status, 24))
				for _, vt := range g.Votes {
					fmt.Fprintf(&b, "  - %s: %s (at %s)\n", sanitizeTerminal(vt.Reviewer, 80), sanitizeTerminal(vt.Mode, 16), sanitizeTerminal(vt.At, 32))
				}
			}
		}
	}

	// PANEL 2: Strictly separated AI Agent Assessment section.
	b.WriteString("\n" + hr + "\n")
	b.WriteString("PANEL 2: AI AGENT ASSESSMENT (Agent-generated — verify independently)\n")
	b.WriteString(hr + "\n")

	aiCount := 0
	if snap.Approval != nil && snap.Approval.Proposal != nil {
		p := snap.Approval.Proposal
		if p.Subject != "" || p.Reason != "" || len(p.EvidenceRefs) > 0 {
			aiCount++
			authorClass := "AI/non-human"
			if p.SubjectIsHuman {
				authorClass = "human"
			}
			fmt.Fprintf(&b, "Proposal Author:   %s (%s)\n", sanitizeTerminal(p.Subject, 128), authorClass)
			if p.Reason != "" {
				fmt.Fprintf(&b, "Author Summary:    %s\n", sanitizeTerminal(p.Reason, 400))
			}
			if len(p.EvidenceRefs) > 0 {
				fmt.Fprintf(&b, "Evidence Refs:     %s\n", sanitizeTerminal(strings.Join(p.EvidenceRefs, ", "), 300))
			}
		}
	}
	if snap.Context != nil {
		for _, g := range snap.Context.Reviews {
			for _, as := range g.Assessments {
				aiCount++
				fmt.Fprintf(&b, "\n[Gate %s#%d Assessment]\n", sanitizeTerminal(g.StepID, 48), g.Iteration)
				fmt.Fprintf(&b, "  Agent Subject:   %s\n", sanitizeTerminal(as.Subject, 128))
				fmt.Fprintf(&b, "  Recommendation:  %s\n", cmp.Or(sanitizeTerminal(as.Recommendation, 32), "-"))
				fmt.Fprintf(&b, "  Summary:         %s\n", cmp.Or(sanitizeTerminal(as.Summary, 400), "-"))
				if len(as.EvidenceRefs) > 0 {
					fmt.Fprintf(&b, "  Evidence Refs:   %s\n", sanitizeTerminal(strings.Join(as.EvidenceRefs, ", "), 300))
				}
				if as.At != "" {
					fmt.Fprintf(&b, "  Recorded At:     %s\n", sanitizeTerminal(as.At, 32))
				}
			}
		}
	}
	if aiCount == 0 {
		b.WriteString("  (no AI assessments or proposal notes recorded)\n")
	}

	b.WriteString("\n" + sub + "\n")
	fmt.Fprintf(&b, "Actions: agentctl review decide %s --continue|--freeze|--rollback\n", sanitizeTerminal(snap.Target.String(), 128))
	return b.String()
}

func runReviewDecide(ctx context.Context, argv []string, caller reviewCaller, stdin io.Reader, out, errOut io.Writer) error {
	cfg := client.Env()
	pos := ""
	if len(argv) > 0 && !strings.HasPrefix(argv[0], "-") {
		pos, argv = argv[0], argv[1:]
	}
	fs := flag.NewFlagSet("review decide", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bindClientFlags(fs, &cfg)
	var doContinue, doFreeze, doRollback bool
	var runID, stepID, reason, evidenceRaw, verdict, confirmTarget, requestID string
	var iteration int
	fs.BoolVar(&doContinue, "continue", false, "")
	fs.BoolVar(&doFreeze, "freeze", false, "")
	fs.BoolVar(&doRollback, "rollback", false, "")
	fs.StringVar(&runID, "run-id", "", "")
	fs.StringVar(&stepID, "step-id", "", "")
	fs.IntVar(&iteration, "iteration", 0, "")
	fs.StringVar(&reason, "reason", "", "")
	fs.StringVar(&evidenceRaw, "evidence-refs", "", "")
	fs.StringVar(&verdict, "business-verdict", "", "")
	fs.StringVar(&confirmTarget, "confirm", "", "")
	fs.StringVar(&requestID, "request-id", "", "")
	if err := fs.Parse(argv); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, werr := io.WriteString(out, reviewHelpText)
			return werr
		}
		return v.Err(400, "INVALID_ARGUMENT", "%s", err.Error())
	}
	if pos == "" && fs.NArg() == 1 {
		pos = fs.Arg(0)
	} else if fs.NArg() > 0 {
		return v.Err(400, "INVALID_ARGUMENT", "unexpected positional argument")
	}
	target, err := parseTargetArg(pos)
	if err != nil {
		return err
	}
	chosen := 0
	actionName := ""
	if doContinue {
		chosen++
		actionName = "continue"
	}
	if doFreeze {
		chosen++
		actionName = "freeze"
	}
	if doRollback {
		chosen++
		actionName = "rollback"
	}
	if chosen != 1 {
		return v.Err(400, "INVALID_ARGUMENT", "specify exactly one of --continue, --freeze or --rollback")
	}
	var evidenceRefs []string
	if strings.TrimSpace(evidenceRaw) != "" {
		for part := range strings.SplitSeq(evidenceRaw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				evidenceRefs = append(evidenceRefs, p)
			}
		}
	}

	c, err := resolveReviewCaller(caller, cfg)
	if err != nil {
		return err
	}
	snap, err := fetchReviewSnapshot(ctx, c, target, runID, time.Now().UTC())
	if err != nil {
		return err
	}
	if snap.Context == nil {
		return v.Err(409, "NO_ACTIVE_RUN", "no active run found for %s; pass --run-id if inspecting a specific run", target.String())
	}

	// Emergency freeze (--freeze -> run_control pause) executes immediately without friction.
	if doFreeze {
		op, ok := contract.Lookup("run_control")
		if !ok {
			return v.Err(500, "INTERNAL_ERROR", "run_control operation unavailable")
		}
		args := contract.Args{
			RequestID: requestID,
			Input: v.Input{
				RunID:        snap.Context.RunID,
				BaseRevision: snap.Context.AppliedRevision,
				Epoch:        snap.Context.ControlEpoch,
				Control:      "pause",
				CancelActive: snap.Context.RunState == string(v.Running),
				Reason:       cmp.Or(strings.TrimSpace(reason), "human emergency freeze via agentctl review"),
				EvidenceRefs: evidenceRefs,
			},
		}
		res, err := c.Call(ctx, op, args)
		if err != nil && args.CancelActive {
			var fault *v.Error
			if errors.As(err, &fault) && fault.Status == 403 && fault.Code == "FORBIDDEN" {
				args.CancelActive = false
				args.RequestID = ""
				res, err = c.Call(ctx, op, args)
			}
		}
		if err != nil {
			return err
		}
		_, err = out.Write(append(res, '\n'))
		return err
	}

	// Resolve waiting gate stepId & iteration when omitted.
	if defStep, defIter := snap.waitingGate(); defStep != "" || defIter > 0 {
		if stepID == "" {
			stepID = defStep
		}
		if iteration == 0 {
			iteration = defIter
		}
	}
	if doContinue && (stepID == "" || iteration < 1) {
		return v.Err(409, "NO_WAITING_GATE", "run %s has no waiting decision gate to continue", snap.Context.RunID)
	}
	if doContinue && strings.TrimSpace(reason) == "" {
		return v.Err(400, "INVALID_ARGUMENT", "--reason is required for --continue")
	}

	// Require explicit human confirmation for forwardOnly or high-risk steps!
	riskReasons := snap.highRiskReasons(actionName, stepID)
	if len(riskReasons) > 0 {
		if errOut != nil {
			_, _ = io.WriteString(errOut, renderDualPanelReview(snap))
			_, _ = fmt.Fprintf(errOut, "\nHIGH-RISK CONFIRMATION REQUIRED (%s on %s):\n", actionName, target.String())
			for _, r := range riskReasons {
				_, _ = fmt.Fprintf(errOut, "  ! %s\n", r)
			}
		}
		want := target.String()
		if confirmTarget != "" {
			if confirmTarget != want {
				return v.Err(400, "CONFIRMATION_MISMATCH", "--confirm must exactly match %q", want)
			}
		} else {
			if errOut != nil {
				_, _ = fmt.Fprintf(errOut, "Type %q to confirm %s (or pass --confirm %s): ", want, actionName, want)
			}
			if stdin == nil {
				return v.Err(400, "CONFIRMATION_REQUIRED", "high-risk %s on %s requires --confirm %s", actionName, want, want)
			}
			line, rerr := bufio.NewReader(stdin).ReadString('\n')
			if rerr != nil && !errors.Is(rerr, io.EOF) {
				return v.Err(400, "CONFIRMATION_REQUIRED", "failed to read confirmation: %v", rerr)
			}
			if strings.TrimSpace(line) != want {
				return v.Err(400, "CONFIRMATION_REQUIRED", "confirmation aborted; expected %q (or pass --confirm %s)", want, want)
			}
		}
	}

	if doContinue {
		op, ok := contract.Lookup("run_decide")
		if !ok {
			return v.Err(500, "INTERNAL_ERROR", "run_decide operation unavailable")
		}
		args := contract.Args{
			RequestID: requestID,
			Input: v.Input{
				RunID:           snap.Context.RunID,
				BaseRevision:    snap.Context.AppliedRevision,
				Epoch:           snap.Context.ControlEpoch,
				StepID:          stepID,
				Iteration:       iteration,
				Decision:        "continue",
				Reason:          reason,
				EvidenceRefs:    evidenceRefs,
				BusinessVerdict: verdict,
			},
		}
		res, err := c.Call(ctx, op, args)
		if err != nil {
			return err
		}
		_, err = out.Write(append(res, '\n'))
		return err
	}

	// --rollback
	op, ok := contract.Lookup("release_rollback")
	if !ok {
		return v.Err(500, "INTERNAL_ERROR", "release_rollback operation unavailable")
	}
	args := contract.Args{
		RequestID: requestID,
		Input: v.Input{
			RunID:           snap.Context.RunID,
			BaseRevision:    snap.Context.AppliedRevision,
			Epoch:           snap.Context.ControlEpoch,
			StepID:          stepID,
			Iteration:       iteration,
			Reason:          reason,
			EvidenceRefs:    evidenceRefs,
			BusinessVerdict: verdict,
		},
	}
	res, err := c.Call(ctx, op, args)
	if err != nil {
		return err
	}
	_, err = out.Write(append(res, '\n'))
	return err
}
