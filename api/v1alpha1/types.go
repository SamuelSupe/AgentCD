// Package v1alpha1 defines the shared HTTP, CLI, MCP and Kubernetes contracts.
package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

const (
	Group       = "agentcd.io"
	Version     = "v1alpha1"
	TimeLayout  = "20060102T150405Z"
	MaxCommand  = 64 << 10
	MaxPlan     = 48 << 10
	MaxAttempts = 64
	MaxSnapshot = 16 << 10
	MaxResult   = 4096
	MaxSteps    = 32

	MaxRetries   = 4
	MaxRevisions = 64
)

type Target struct {
	Namespace string `json:"namespace"`
	App       string `json:"app"`
}

func (t Target) String() string { return t.Namespace + "/" + t.App }
func (t Target) ID() string     { return "target-" + Hash(t.String())[:32] }

type Resource struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

func (r Resource) String() string { return r.Kind + "/" + r.Name }
func (r Resource) BindingName(namespace string) string {
	return "binding-" + Hash(namespace + "/" + r.String())[:40]
}

// Action is a closed set of operations. No arbitrary Kubernetes manifests are accepted.
type Action struct {
	Traffic      *Traffic          `json:"traffic,omitempty"`
	MinReady     int               `json:"minReady,omitempty"`
	DrainSeconds int               `json:"drainSeconds,omitempty"`
	SourceRunID  string            `json:"sourceRunId,omitempty"`
	Type         string            `json:"type"`
	Name         string            `json:"name,omitempty"`
	Container    string            `json:"container,omitempty"`
	Image        string            `json:"image,omitempty"`
	Replicas     *int              `json:"replicas,omitempty"`
	Port         int               `json:"port,omitempty"`
	TargetPort   int               `json:"targetPort,omitempty"`
	Track        string            `json:"track,omitempty"`
	ConfigMap    string            `json:"configMap,omitempty"`
	Secret       string            `json:"secret,omitempty"`
	Data         map[string]string `json:"data,omitempty"`
	Host         string            `json:"host,omitempty"`
	Path         string            `json:"path,omitempty"`
	Service      string            `json:"service,omitempty"`
	Class        string            `json:"class,omitempty"`
	Seconds      int               `json:"seconds,omitempty"`
	Template     string            `json:"template,omitempty"`
}

func (a Action) Resource() Resource {
	kind := ""
	switch a.Type {
	case "deploy", "image", "scale", "restart", "configure", "observe", "ready":
		kind = "Deployment"
	case "config":
		kind = "ConfigMap"
	case "service", "endpoints":
		kind = "Service"
	case "ingress":
		kind = "Ingress"
	case "traffic", "routeReady":
		kind = "HTTPRoute"
	}
	return Resource{Kind: kind, Name: a.Name}
}
func (a Action) ReadOnly() bool {
	switch a.Type {
	case "observe", "ready", "endpoints", "wait", "decision", "routeReady", "drain":
		return true
	}
	return false
}
func (a Action) Exclusive() bool {
	return a.Type == "job" || a.Type == "rollback" || a.Type == "traffic" || a.Type == "drain"
}

type Step struct {
	TemplateDigest string `json:"templateDigest,omitempty"`
	ID             string `json:"stepId"`
	// Omitted/null depends on the preceding step. [] starts an independent branch.
	Needs []string `json:"needs"`

	Action    Action   `json:"action"`
	Timeout   int      `json:"timeoutSeconds,omitempty"`
	Retries   int      `json:"retries,omitempty"`
	RetryOn   []string `json:"retryOn,omitempty"`
	Backoff   int      `json:"backoffSeconds,omitempty"`
	OnFailure string   `json:"onFailure,omitempty"`
}

type Position struct {
	StepID    string `json:"stepId"`
	Iteration int    `json:"iteration"`
}
type Plan struct {
	Protect *Availability `json:"protect,omitempty"`
	Steps   []Step        `json:"steps"`
}
type Input struct {
	ExternalTaskID  string   `json:"externalTaskId,omitempty"`
	Lane            string   `json:"lane,omitempty"`
	ApprovalDigest  string   `json:"approvalDigest,omitempty"`
	Assignee        string   `json:"assignee,omitempty"`
	ReconcileDigest string   `json:"reconcileDigest,omitempty"`
	EventID         string   `json:"eventId,omitempty"`
	FromRoute       string   `json:"fromRoute,omitempty"`
	ToRoute         string   `json:"toRoute,omitempty"`
	Subscription    string   `json:"subscription,omitempty"`
	EventTypes      []string `json:"eventTypes,omitempty"`
	Cursor          string   `json:"cursor,omitempty"`
	Image           string   `json:"image,omitempty"`
	ReleaseVersion  string   `json:"releaseVersion,omitempty"`
	Mode            string   `json:"mode,omitempty"`
	AppDigest       string   `json:"appDigest,omitempty"`
	BusinessVerdict string   `json:"businessVerdict,omitempty"`
	PreviewDigest   string   `json:"previewDigest,omitempty"`
	Reason          string   `json:"reason,omitempty"`
	EvidenceRefs    []string `json:"evidenceRefs,omitempty"`
	Target          *Target  `json:"target,omitempty"`

	Action       *Action   `json:"action,omitempty"`
	RunID        string    `json:"runId,omitempty"`
	BaseRevision int       `json:"baseRevision,omitempty"`
	Epoch        int64     `json:"controlEpoch,omitempty"`
	StepID       string    `json:"stepId,omitempty"`
	Iteration    int       `json:"iteration,omitempty"`
	Decision     string    `json:"decision,omitempty"`
	Control      string    `json:"control,omitempty"`
	LeaseSeconds int       `json:"leaseSeconds,omitempty"`
	ResumeAt     *Position `json:"resumeAt,omitempty"`

	CancelActive bool   `json:"cancelActive,omitempty"`
	OperationID  string `json:"operationId,omitempty"`
	Resolution   string `json:"resolution,omitempty"`
	Evidence     string `json:"evidence,omitempty"`
	Timeout      int    `json:"timeoutSeconds,omitempty"`
}
type Command struct {
	Kind  string `json:"kind"`
	Input Input  `json:"input"`
}
type Request struct {
	// Inherited on commands against a run. It is separate from the submitted payload and its idempotency digest.
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	TemplateDigest string         `json:"templateDigest,omitempty"`
	ArtifactProof  *ArtifactProof `json:"artifactProof,omitempty"`
	TraceParent    string         `json:"traceParent,omitempty"`
	ID             string         `json:"requestId"`
	Subject        string         `json:"subject"`
	Target         Target         `json:"target"`
	Digest         string         `json:"digest"`
	RunID          string         `json:"runId"`
	Received       time.Time      `json:"receivedAt"`
	Expires        time.Time      `json:"expiresAt"`
	Command        Command        `json:"command"`
}
type RequestState struct {
	State       string `json:"commandState"`
	OperationID string `json:"operationId,omitempty"`
	Revision    int    `json:"revision,omitempty"`
	Error       *Error `json:"error,omitempty"`
}
type Receipt struct {
	CatalogRun *Run         `json:"catalogRun,omitempty"`
	Name       string       `json:"name"`
	Result     RequestState `json:"result"`
}

type Error struct {
	CurrentPlan *Plan  `json:"currentPlan,omitempty"`
	Code        string `json:"code"`
	Message     string `json:"message"`
	Retryable   bool   `json:"retryable"`
	RequestID   string `json:"requestId,omitempty"`
	Revision    int    `json:"appliedRevision,omitempty"`
	Epoch       int64  `json:"controlEpoch,omitempty"`
	Status      int    `json:"status"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }
func Err(status int, code, format string, args ...any) *Error {
	return &Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...), Retryable: status == 503 || status == 429}
}

func digest(b []byte) string {
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}
func Hash(s string) string                  { return digest([]byte(s)) }
func Digest(v any) string                   { b, _ := json.Marshal(v); return digest(b) }
func Size(v any) int                        { b, _ := json.Marshal(v); return len(b) }
func RequestName(subject, id string) string { return "req-" + Hash(subject + "\x00" + id)[:40] }
func RevisionName(runID string, rev int, digest string) string {
	return fmt.Sprintf("%s-r%d-%s", runID, rev, digest[:12])
}
