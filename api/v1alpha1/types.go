// Package v1alpha1 defines the shared HTTP, CLI, MCP and Kubernetes contracts.
package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"
)

const (
	Group         = "agentcd.io"
	Version       = "v1alpha1"
	TimeLayout    = "20060102T150405Z"
	MaxCommand    = 64 << 10
	MaxPlan       = 48 << 10
	MaxAttempts   = 64
	MaxSnapshot   = 16 << 10
	MaxResult     = 4096
	MaxSteps      = 32
	MaxRetries    = 4
	MaxRevisions  = 64
	RollbackScope = "ManagedKubernetesOnly"
)

type ActionFields struct{ Required, Optional string }

var Actions = map[string]ActionFields{
	"deploy": {"name image replicas track port", "container configMap secret"}, "scale": {"name replicas", ""}, "image": {"name image", "container"},
	"restart": {"name", ""}, "configure": {"name", "container configMap secret"}, "config": {"name data", ""},
	"service": {"name track port", "targetPort minReady drainSeconds"}, "ingress": {"name host service port path", "class"}, "observe": {"name", ""},
	"ready": {"name", ""}, "endpoints": {"name", "minReady"}, "traffic": {"name host path port traffic", "minReady drainSeconds"},
	"routeReady": {"name", ""}, "drain": {"seconds track", ""}, "wait": {"seconds", ""},
	"decision": {"", ""}, "job": {"template", ""}, "rollback": {"", "sourceRunId"},
}
var EventTypes = []string{
	"artifact.registered", "release.waiting_decision", "operation.waiting_decision", "application.drift", "application.health_changed", "release.circuit_opened", "release.completed", "recovery.failed", "application.repaired", "application.capacity_warning",
	"application.rollback_changed", "run.assignment_changed", "approval.requested", "approval.reviewed", "run.reviewed", "operation.resolution_required", "operation.completed", "run.intervention_required", "run.lease_expired", "release.recovery_required",
}
var actionResource = map[string]string{
	"deploy": "Deployment", "image": "Deployment", "scale": "Deployment", "restart": "Deployment", "configure": "Deployment", "observe": "Deployment", "ready": "Deployment",
	"config": "ConfigMap", "service": "Service", "endpoints": "Service", "ingress": "Ingress", "traffic": "HTTPRoute", "routeReady": "HTTPRoute",
}

type Target struct {
	Namespace string `json:"namespace"`
	App       string `json:"app"`
}
type Resource struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}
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
type Step struct {
	TemplateDigest string   `json:"templateDigest,omitempty"`
	ID             string   `json:"stepId"`
	Needs          []string `json:"needs"`
	Action         Action   `json:"action"`
	Timeout        int      `json:"timeoutSeconds,omitempty"`
	Retries        int      `json:"retries,omitempty"`
	RetryOn        []string `json:"retryOn,omitempty"`
	Backoff        int      `json:"backoffSeconds,omitempty"`
	OnFailure      string   `json:"onFailure,omitempty"`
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
	ExternalTaskID  string    `json:"externalTaskId,omitempty"`
	Lane            string    `json:"lane,omitempty"`
	ApprovalDigest  string    `json:"approvalDigest,omitempty"`
	Assignee        string    `json:"assignee,omitempty"`
	ReconcileDigest string    `json:"reconcileDigest,omitempty"`
	EventID         string    `json:"eventId,omitempty"`
	FromRoute       string    `json:"fromRoute,omitempty"`
	ToRoute         string    `json:"toRoute,omitempty"`
	Subscription    string    `json:"subscription,omitempty"`
	EventTypes      []string  `json:"eventTypes,omitempty"`
	Cursor          string    `json:"cursor,omitempty"`
	Image           string    `json:"image,omitempty"`
	ReleaseVersion  string    `json:"releaseVersion,omitempty"`
	Mode            string    `json:"mode,omitempty"`
	AppDigest       string    `json:"appDigest,omitempty"`
	BusinessVerdict string    `json:"businessVerdict,omitempty"`
	PreviewDigest   string    `json:"previewDigest,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	EvidenceRefs    []string  `json:"evidenceRefs,omitempty"`
	Target          *Target   `json:"target,omitempty"`
	Action          *Action   `json:"action,omitempty"`
	RunID           string    `json:"runId,omitempty"`
	BaseRevision    int       `json:"baseRevision,omitempty"`
	Epoch           int64     `json:"controlEpoch,omitempty"`
	StepID          string    `json:"stepId,omitempty"`
	Iteration       int       `json:"iteration,omitempty"`
	Decision        string    `json:"decision,omitempty"`
	Control         string    `json:"control,omitempty"`
	LeaseSeconds    int       `json:"leaseSeconds,omitempty"`
	ResumeAt        *Position `json:"resumeAt,omitempty"`
	CancelActive    bool      `json:"cancelActive,omitempty"`
	OperationID     string    `json:"operationId,omitempty"`
	Resolution      string    `json:"resolution,omitempty"`
	Evidence        string    `json:"evidence,omitempty"`
	Timeout         int       `json:"timeoutSeconds,omitempty"`
}
type Command struct {
	Kind  string `json:"kind"`
	Input Input  `json:"input"`
}
type Request struct {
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
type Policy struct {
	Rules []Rule `json:"rules"`
}
type TrafficGate struct {
	AfterPercent int `json:"afterPercent"`
}
type TrafficLimits struct {
	StableService    string       `json:"stableService"`
	CandidateService string       `json:"candidateService"`
	MaxPercent       int          `json:"maxPercent"`
	Header           *HeaderMatch `json:"header,omitempty"`
	Gate             *TrafficGate `json:"gate,omitempty"`
}
type Rule struct {
	TrafficLimits *TrafficLimits      `json:"trafficLimits,omitempty"`
	Subjects      []string            `json:"subjects"`
	Namespaces    []string            `json:"namespaces"`
	Apps          []string            `json:"apps"`
	Actions       []string            `json:"actions"`
	Resources     map[string][]string `json:"resources,omitempty"`
	Images        []string            `json:"images,omitempty"`
	Hosts         []string            `json:"hosts,omitempty"`
	MaxReplicas   int                 `json:"maxReplicas,omitempty"`
	Jobs          []JobTemplate       `json:"jobs,omitempty"`
}
type JobTemplate struct {
	Effect          *JobEffect `json:"effect,omitempty"`
	Name            string     `json:"name"`
	Purpose         string     `json:"purpose"`
	Image           string     `json:"image"`
	ServiceAccount  string     `json:"serviceAccount"`
	Interpreter     string     `json:"interpreter"`
	Script          string     `json:"script"`
	Direct          bool       `json:"direct,omitempty"`
	BoundTarget     *Target    `json:"boundTarget,omitempty"`
	RequireEvidence bool       `json:"requireEvidence,omitempty"`
}
type GatewayRoute struct {
	Name    string `json:"name"`
	Gateway string `json:"gateway"`
	Host    string `json:"host"`
	Path    string `json:"path"`
}
type Traffic struct {
	Gateway          string       `json:"gateway"`
	StableService    string       `json:"stableService"`
	CandidateService string       `json:"candidateService"`
	Header           *HeaderMatch `json:"header,omitempty"`
	Percent          *int         `json:"percent"`
}
type HeaderMatch struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}
type Availability struct {
	Service  string `json:"service"`
	MinReady int    `json:"minReady"`
}
type Drain struct {
	Seconds int `json:"seconds"`
}
type Finding struct {
	StepID   string `json:"stepId,omitempty"`
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}
type Impact struct {
	ImageDigest      string   `json:"imageDigest,omitempty"`
	ConfigDigest     string   `json:"configDigest,omitempty"`
	StepID           string   `json:"stepId"`
	Type             string   `json:"type"`
	Resource         string   `json:"resource,omitempty"`
	UID              string   `json:"uid,omitempty"`
	Effect           string   `json:"effect"`
	Recovery         string   `json:"recovery"`
	Before           Patch    `json:"before,omitempty"`
	After            Patch    `json:"after,omitempty"`
	AffectedServices []string `json:"affectedServices,omitempty"`
	PolicyVersion    string   `json:"policyVersion,omitempty"`
}
type Baseline struct {
	Resource Resource `json:"resource"`
	UID      string   `json:"uid,omitempty"`
	Digest   string   `json:"digest,omitempty"`
}
type Preview struct {
	TemplateRisks []TemplateRisk `json:"optionalTemplateRisks,omitempty"`
	RollbackScope string         `json:"rollbackScope"`
	Release       *ReleaseRecord `json:"release,omitempty"`
	Baselines     []Baseline     `json:"baselines,omitempty"`
	Target        Target         `json:"target"`
	Plan          Plan           `json:"plan"`
	Allowed       bool           `json:"allowed"`
	PreviewDigest string         `json:"previewDigest,omitempty"`
	Impacts       []Impact       `json:"impacts"`
	Findings      []Finding      `json:"findings"`
}
type Application struct {
	Approval       ApprovalPolicy  `json:"approval,omitzero"`
	ArtifactPolicy ArtifactPolicy  `json:"artifactPolicy,omitzero"`
	Retention      Retention       `json:"retention,omitzero"`
	Patrol         PatrolPolicy    `json:"patrol,omitzero"`
	ServicePort    int             `json:"servicePort,omitempty"`
	Target         Target          `json:"target"`
	Strategy       string          `json:"strategy"`
	Slots          []Slot          `json:"slots"`
	Service        string          `json:"service"`
	PreviewService string          `json:"previewService"`
	Container      string          `json:"container"`
	Port           int             `json:"port"`
	Secret         string          `json:"secret,omitempty"`
	Route          *GatewayRoute   `json:"route,omitempty"`
	Percentages    []int           `json:"percentages,omitempty"`
	MinReady       int             `json:"minReady"`
	DrainSeconds   int             `json:"drainSeconds"`
	ArtifactSource *ArtifactSource `json:"artifactSource,omitempty"`
	Versions       []Artifact      `json:"versions"`
	Risk           RiskPolicy      `json:"risk"`
}
type Slot struct {
	Deployment string `json:"deployment"`
	Track      string `json:"track"`
}
type Artifact struct {
	Version   string            `json:"version"`
	Image     string            `json:"image"`
	Replicas  int               `json:"replicas"`
	ConfigMap string            `json:"configMap,omitempty"`
	Config    map[string]string `json:"config,omitempty"`
}
type ArtifactSource struct {
	Repository string            `json:"repository"`
	TagPattern string            `json:"tagPattern"`
	Replicas   int               `json:"replicas"`
	ConfigMap  string            `json:"configMap,omitempty"`
	Config     map[string]string `json:"config,omitempty"`
}
type Registration struct {
	ConfigMap      string    `json:"configMap,omitempty"`
	Version        string    `json:"version"`
	Digest         string    `json:"digest"`
	ArtifactDigest string    `json:"artifactDigest"`
	Origin         string    `json:"origin"`
	At             time.Time `json:"registeredAt"`
	RunID          string    `json:"runId,omitempty"`
}
type RiskPolicy struct {
	OnBreach               string `json:"onBreach"`
	DecisionTimeoutSeconds int    `json:"decisionTimeoutSeconds"`
	OnDecisionTimeout      string `json:"onDecisionTimeout"`
	MaxStepPercent         int    `json:"maxStepPercent"`
	MaxReplicas            int    `json:"maxReplicas"`
	MaxScaleDelta          int    `json:"maxScaleDelta"`
	MaxChangedResources    int    `json:"maxChangedResources"`
}
type Adoption struct {
	Resources             []Baseline `json:"resources"`
	ServiceSelectorDigest string     `json:"serviceSelectorDigest"`
}
type AdoptionCandidate struct {
	Slot             Slot     `json:"slot"`
	UID              string   `json:"uid"`
	Image            string   `json:"image"`
	Replicas         int      `json:"replicas"`
	Ready            bool     `json:"ready"`
	MatchingVersions []string `json:"matchingVersions"`
}
type AdoptPlan struct {
	Target        Target     `json:"target"`
	Stable        VersionRef `json:"stable"`
	AppDigest     string     `json:"appDigest"`
	PreviewDigest string     `json:"previewDigest,omitempty"`
	Allowed       bool       `json:"allowed"`
}
type OriginalBackend struct {
	DeploymentUID  string `json:"deploymentUid"`
	SelectorDigest string `json:"selectorDigest"`
}
type VersionRef struct {
	Adopted        *Adoption `json:"adopted,omitempty"`
	Version        string    `json:"version"`
	Image          string    `json:"image"`
	Replicas       int       `json:"replicas"`
	ConfigMap      string    `json:"configMap,omitempty"`
	ConfigDigest   string    `json:"configDigest,omitempty"`
	ArtifactDigest string    `json:"artifactDigest"`
	Slot           Slot      `json:"slot"`
	RunID          string    `json:"runId"`
}
type ApplicationState struct {
	Mode           string      `json:"mode"`
	Generation     int64       `json:"generation"`
	Stable         *VersionRef `json:"stable,omitempty"`
	Previous       *VersionRef `json:"previous,omitempty"`
	RecoveryRun    string      `json:"recoveryRunId,omitempty"`
	TopologyDigest string      `json:"topologyDigest,omitempty"`
	LastRelease    string      `json:"lastReleaseId,omitempty"`
}
type ReleaseRecord struct {
	FinalOutcome      *DeliveryOutcome `json:"finalOutcome,omitempty"`
	RollbackLimits    []RollbackLimit  `json:"rollbackLimits,omitempty"`
	ApprovalPolicy    ApprovalPolicy   `json:"approvalPolicy,omitzero"`
	Approval          *Approval        `json:"approval,omitempty"`
	ArtifactPolicy    ArtifactPolicy   `json:"artifactPolicy,omitzero"`
	Parent            string           `json:"previousReleaseId,omitempty"`
	PromotedAt        *time.Time       `json:"promotedAt,omitempty"`
	RestoredAt        *time.Time       `json:"restoredAt,omitempty"`
	ApplicationDigest string           `json:"applicationDigest"`
	TopologyDigest    string           `json:"topologyDigest"`
	Generation        int64            `json:"baseGeneration"`
	Strategy          string           `json:"strategy"`
	Stable            *VersionRef      `json:"stable,omitempty"`
	Candidate         VersionRef       `json:"candidate"`
	Risk              RiskPolicy       `json:"risk"`
	Result            string           `json:"result,omitempty"`
	Incident          *Incident        `json:"incident,omitempty"`
	Protection        *Protection      `json:"protection,omitempty"`
}
type Protection struct {
	Phase     string    `json:"phase"`
	StepID    string    `json:"stepId"`
	StartedAt time.Time `json:"startedAt"`
	Deadline  time.Time `json:"deadline"`
}
type Incident struct {
	At     time.Time `json:"at"`
	StepID string    `json:"stepId"`
	Code   string    `json:"code"`
	Action string    `json:"action"`
	Reason string    `json:"reason"`
}
type ApprovalPolicy struct {
	Mode       string `json:"mode,omitempty"`
	TTLSeconds int    `json:"ttlSeconds,omitempty"`
	StartUTC   string `json:"startUTC,omitempty"`
	EndUTC     string `json:"endUTC,omitempty"`
}
type Vote struct {
	EvidenceRefs  []string  `json:"evidenceRefs,omitempty"`
	Reviewer      string    `json:"reviewer"`
	Mode          string    `json:"mode"`
	Reason        string    `json:"reason"`
	PolicyVersion string    `json:"policyVersion"`
	At            time.Time `json:"at"`
}
type ChangeSummary struct {
	Resource string   `json:"resource"`
	Effect   string   `json:"effect"`
	UID      string   `json:"uid,omitempty"`
	Fields   []string `json:"fields,omitempty"`
}
type Proposal struct {
	ID             string          `json:"id"`
	Target         Target          `json:"target"`
	Scope          string          `json:"scope"`
	Subject        string          `json:"subject"`
	PolicyVersion  string          `json:"policyVersion"`
	ReleaseVersion string          `json:"releaseVersion,omitempty"`
	PreviewDigest  string          `json:"previewDigest"`
	EvidenceRefs   []string        `json:"evidenceRefs"`
	Reason         string          `json:"reason"`
	Image          string          `json:"image,omitempty"`
	ConfigDigest   string          `json:"configDigest,omitempty"`
	Changes        []ChangeSummary `json:"changes"`
	Policy         ApprovalPolicy  `json:"policy"`
	CreatedAt      time.Time       `json:"createdAt"`
	Deadline       time.Time       `json:"deadline"`
}
type Approval struct {
	Proposal
	Digest     string `json:"approvalDigest"`
	Status     string `json:"status"`
	Votes      []Vote `json:"votes,omitempty"`
	ConsumedBy string `json:"consumedBy,omitempty"`
}
type GateReview struct {
	StepID    string     `json:"stepId"`
	Iteration int        `json:"iteration"`
	Digest    string     `json:"approvalDigest"`
	Required  int        `json:"required"`
	Votes     []Vote     `json:"votes,omitempty"`
	Status    string     `json:"status"`
	Deadline  *time.Time `json:"deadline,omitempty"`
}
type ArtifactPolicy struct {
	Mode            string `json:"mode,omitempty"`
	IntervalSeconds int    `json:"intervalSeconds,omitempty"`
}
type ArtifactCheck struct {
	Role         string `json:"role"`
	Version      string `json:"version"`
	Image        string `json:"image"`
	ConfigMap    string `json:"configMap,omitempty"`
	ImageStatus  string `json:"imageStatus"`
	ConfigStatus string `json:"configStatus"`
	SourceRunID  string `json:"sourceRunId,omitempty"`
	Ready        bool   `json:"ready"`
}
type Readiness struct {
	RollbackScope  string          `json:"rollbackScope"`
	RollbackLimits []RollbackLimit `json:"rollbackLimits,omitempty"`
	Target         Target          `json:"target"`
	Mode           string          `json:"mode"`
	CheckedAt      time.Time       `json:"checkedAt"`
	Generation     int64           `json:"generation"`
	Checks         []ArtifactCheck `json:"checks"`
	Ready          bool            `json:"ready"`
	RollbackReady  bool            `json:"rollbackReady"`
	RollbackReason string          `json:"rollbackReason,omitempty"`
}
type ArtifactProof struct {
	Key       string    `json:"key"`
	CheckedAt time.Time `json:"checkedAt"`
}
type JobEffect struct {
	Type          string `json:"type"`
	Reversibility string `json:"reversibility"`
	Verification  string `json:"verification"`
	Instructions  string `json:"instructions,omitempty"`
}
type TemplateRisk struct {
	Template string    `json:"template"`
	Effect   JobEffect `json:"effect"`
}
type RollbackLimit struct {
	Type            string `json:"type"`
	Reversibility   string `json:"reversibility"`
	Count           int64  `json:"count"`
	RunID           string `json:"runId"`
	OperationID     string `json:"operationId"`
	Template        string `json:"template"`
	Status          string `json:"status"`
	ReceiptRecorded bool   `json:"receiptRecorded"`
}
type DeliveryOutcome struct {
	ExternalTaskID         string `json:"externalTaskId,omitempty"`
	PreviousVersion        string `json:"previousVersion,omitempty"`
	DurationSeconds        int64  `json:"durationSeconds"`
	ResourceVerification   string `json:"resourceVerification"`
	BusinessVerdict        string `json:"businessVerdict"`
	VerdictSource          string `json:"verdictSource,omitempty"`
	DeliveryOutcome        string `json:"deliveryOutcome"`
	RequestedVersion       string `json:"requestedVersion,omitempty"`
	StableVersion          string `json:"stableVersion,omitempty"`
	Recovery               string `json:"recovery"`
	RequiresAction         bool   `json:"requiresAction"`
	Circuit                string `json:"circuit,omitempty"`
	RollbackScope          string `json:"rollbackScope,omitempty"`
	ExternalReviewRequired bool   `json:"externalReviewRequired,omitempty"`
}

func (t Target) String() string   { return t.Namespace + "/" + t.App }
func (t Target) ID() string       { return "target-" + Hash(t.String())[:32] }
func (r Resource) String() string { return r.Kind + "/" + r.Name }
func (r Resource) BindingName(namespace string) string {
	return "binding-" + Hash(namespace + "/" + r.String())[:40]
}
func (a Action) Resource() Resource { return Resource{Kind: actionResource[a.Type], Name: a.Name} }
func (a Action) ReadOnly() bool {
	return a.Type == "observe" || a.Type == "ready" || a.Type == "endpoints" || a.Type == "wait" || a.Type == "decision" || a.Type == "routeReady" || a.Type == "drain"
}
func (a Action) Exclusive() bool {
	return a.Type == "job" || a.Type == "rollback" || a.Type == "traffic" || a.Type == "drain"
}
func (e *Error) Error() string { return e.Code + ": " + e.Message }
func (a Application) PublicPort() int {
	if a.ServicePort != 0 {
		return a.ServicePort
	}
	return a.Port
}
func (p ApprovalPolicy) Required() int { return map[string]int{"independent": 1, "dual": 2}[p.Mode] }
func (p ApprovalPolicy) Open(now time.Time) bool {
	if p.StartUTC == "" && p.EndUTC == "" {
		return true
	}
	at := now.UTC().Format("15:04")
	if p.StartUTC > p.EndUTC {
		return at >= p.StartUTC || at < p.EndUTC
	}
	return at >= p.StartUTC && at < p.EndUTC
}
func (p *Preview) Add(step, severity, code, message string) {
	p.Findings = append(p.Findings, Finding{StepID: step, Severity: severity, Code: code, Message: message})
	if severity == "block" {
		p.Allowed = false
	}
}
func Err(status int, code, format string, args ...any) *Error {
	return &Error{Status: status, Code: code, Message: fmt.Sprintf(format, args...), Retryable: status == 503 || status == 429}
}
func digest(b []byte) string                { d := sha256.Sum256(b); return hex.EncodeToString(d[:]) }
func Hash(s string) string                  { return digest([]byte(s)) }
func Digest(v any) string                   { b, _ := json.Marshal(v); return digest(b) }
func Size(v any) int                        { b, _ := json.Marshal(v); return len(b) }
func RequestName(subject, id string) string { return "req-" + Hash(subject + "\x00" + id)[:40] }
func RevisionName(runID string, rev int, d string) string {
	return fmt.Sprintf("%s-r%d-%s", runID, rev, d[:12])
}

func jsonNum(x any) (int64, float64, bool, bool) {
	switch v := x.(type) {
	case int:
		return int64(v), 0, true, true
	case int64:
		return v, 0, true, true
	case int32:
		return int64(v), 0, true, true
	case uint:
		return int64(v), float64(v), uint64(v) <= math.MaxInt64, true
	case uint64:
		return int64(v), float64(v), v <= math.MaxInt64, true
	case uint32:
		return int64(v), 0, true, true
	case float64:
		return 0, v, false, true
	case float32:
		return 0, float64(v), false, true
	case json.Number:
		if n, err := strconv.ParseInt(string(v), 10, 64); err == nil {
			return n, 0, true, true
		}
		if fv, err := strconv.ParseFloat(string(v), 64); err == nil {
			return 0, fv, false, true
		}
	}
	return 0, 0, false, false
}
func intEqFloat(i int64, f float64) bool {
	return !math.IsNaN(f) && math.Trunc(f) == f && f >= -9223372036854775808.0 && f < 9223372036854775808.0 && int64(f) == i
}
func isJSONNull(x any) bool {
	switch v := x.(type) {
	case nil:
		return true
	case Patch:
		return v == nil
	case map[string]any:
		return v == nil
	case map[string]string:
		return v == nil
	case []any:
		return v == nil
	case []string:
		return v == nil
	case []int:
		return v == nil
	}
	return false
}

// JSONEqual compares two values by semantic JSON representation without marshaling common types.
func JSONEqual(a, b any) bool {
	if isJSONNull(a) || isJSONNull(b) {
		return isJSONNull(a) && isJSONNull(b)
	}
	if p, ok := a.(Patch); ok {
		a = map[string]any(p)
	}
	if p, ok := b.(Patch); ok {
		b = map[string]any(p)
	}
	switch x := a.(type) {
	case string:
		y, ok := b.(string)
		return ok && x == y
	case bool:
		y, ok := b.(bool)
		return ok && x == y
	case map[string]any:
		if y, ok := b.(map[string]any); ok {
			return maps.EqualFunc(x, y, JSONEqual)
		}
		y, ok := b.(map[string]string)
		return ok && maps.EqualFunc(y, x, func(s string, v any) bool { vs, ok := v.(string); return ok && s == vs })
	case map[string]string:
		if y, ok := b.(map[string]string); ok {
			return maps.Equal(x, y)
		}
		_, ok := b.(map[string]any)
		return ok && JSONEqual(b, a)
	case []any:
		if y, ok := b.([]any); ok {
			return slices.EqualFunc(x, y, JSONEqual)
		}
		if y, ok := b.([]string); ok {
			return slices.EqualFunc(x, y, func(a any, b string) bool { s, ok := a.(string); return ok && s == b })
		}
		y, ok := b.([]int)
		return ok && slices.EqualFunc(x, y, func(a any, b int) bool {
			i, f, isInt, ok := jsonNum(a)
			return ok && (isInt && i == int64(b) || !isInt && intEqFloat(int64(b), f))
		})
	case []string:
		if y, ok := b.([]string); ok {
			return slices.Equal(x, y)
		}
		_, ok := b.([]any)
		return ok && JSONEqual(b, a)
	case []int:
		if y, ok := b.([]int); ok {
			return slices.Equal(x, y)
		}
		_, ok := b.([]any)
		return ok && JSONEqual(b, a)
	}
	i1, f1, int1, ok1 := jsonNum(a)
	i2, f2, int2, ok2 := jsonNum(b)
	if ok1 && ok2 {
		return int1 && int2 && i1 == i2 || int1 && !int2 && intEqFloat(i1, f2) || !int1 && int2 && intEqFloat(i2, f1) || !int1 && !int2 && f1 == f2
	}
	return !ok1 && !ok2 && Digest(a) == Digest(b)
}
