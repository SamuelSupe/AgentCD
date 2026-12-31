package v1alpha1

import (
	"context"
	"slices"
	"strings"
	"time"
)

const (
	// RollbackScope constants (RollbackScope in types.go remains ManagedKubernetesOnly).
	RollbackScopeManagedKubernetesOnly      = "ManagedKubernetesOnly"
	RollbackScopeInPlaceCompatibleOnly      = "InPlaceCompatibleOnly"
	RollbackScopeFreezeOnlyDataIrreversible = "FreezeOnlyDataIrreversible"

	// DataCompatibility values for stateful workloads.
	DataCompatibilityForwardOnly        = "forwardOnly"
	DataCompatibilityBackwardCompatible = "backwardCompatible"

	// Workload kind values for DeliveryApplication.spec.workload.kind.
	WorkloadDeployment     = "Deployment"
	WorkloadStatefulSet    = "StatefulSet"
	WorkloadCustomResource = "CustomResource"
	WorkloadDaemonSet      = "DaemonSet"

	// Delivery strategy values.
	StrategyBlueGreen = "blueGreen"
	StrategyCanary    = "canary"
	StrategyPartition = "partition"
	StrategyOperator  = "operator"
	StrategyWave      = "wave"

	// Human-vs-agent principal classes.
	PrincipalClassHuman          = "human"
	PrincipalClassServiceAccount = "serviceAccount"
	PrincipalClassAgent          = "agent"
	ServiceAccountPrefix         = "system:serviceaccount:"

	// Bounded limits for stateful delivery and AI copilot assessments.
	MaxAssessmentsPerGate     = 4
	MaxAssessmentSummary      = 512
	MaxFailedWaveNodes        = 16
	MaxStatefulPartitions     = 6
	MaxDaemonWaves            = 5
	MaxCRManagedFields        = 8
	RecommendationProceed     = "proceed"
	RecommendationPause       = "pause"
	RecommendationRollback    = "rollback"
	RecommendationInvestigate = "investigate"

	// Error codes for human governance and stateful/bundle safety.
	CodeHumanApprovalRequired = "HUMAN_APPROVAL_REQUIRED"
	CodeOwnershipConflict     = "OWNERSHIP_CONFLICT"
	CodeForwardOnlyRollback   = "FORWARD_ONLY_NO_ROLLBACK"
	CodeProtectedResource     = "PROTECTED_RESOURCE"
	CodeUnsupportedResource   = "UNSUPPORTED_RESOURCE"
)

// ExtendedActions declares field contracts for controller-generated stateful,
// operator, daemonset, and manifest-bundle workflow steps. Kept separate from
// Actions so standalone operation_submit cannot invoke internal plan-only steps.
var ExtendedActions = map[string]ActionFields{
	RetargetAutoscaler:  {Required: "name resourceKind scaleTarget", Optional: "minReady"},
	"statefulPatch":     {Required: "name image replicas", Optional: "container configMap secret partition"},
	"statefulPartition": {Required: "name partition", Optional: ""},
	"statefulReady":     {Required: "name partition", Optional: "image replicas"},
	"crPatch":           {Required: "name apiVersion resourceKind image", Optional: "managedFields data fields"},
	"crReady":           {Required: "name apiVersion resourceKind", Optional: "image readiness"},
	"daemonPatch":       {Required: "name image", Optional: "container configMap secret"},
	"daemonWave":        {Required: "name wave", Optional: "image"},
	"bundleApply":       {Required: "name bundleVersion bundleDigest", Optional: "prune"},
}

// ActionSpec looks up an action definition across standard Actions and ExtendedActions.
func ActionSpec(kind string) (ActionFields, bool) {
	if f, ok := Actions[kind]; ok {
		return f, true
	}
	f, ok := ExtendedActions[kind]
	return f, ok
}

// WorkloadSpec configures the workload type managed by a DeliveryApplication.
// An omitted WorkloadSpec (or empty Kind) defaults to Deployment (v1.1.6 behavior).
type WorkloadSpec struct {
	Kind          string             `json:"kind"`
	Name          string             `json:"name,omitempty"`
	ServiceName   string             `json:"serviceName,omitempty"`
	APIVersion    string             `json:"apiVersion,omitempty"`
	ResourceKind  string             `json:"resourceKind,omitempty"`
	ManagedFields *ManagedFieldsSpec `json:"managedFields,omitempty"`
	Readiness     *CRReadinessSpec   `json:"readiness,omitempty"`
}

// ManagedFieldRule declares one additional whitelisted .spec.* write path
// owned via Server-Side Apply on an Operator-managed CustomResource.
type ManagedFieldRule struct {
	Path string `json:"path"`
	Type string `json:"type,omitempty"` // "scalar" (default) or "map"
}

// ManagedFieldsSpec lists the explicit field paths owned via Server-Side Apply
// on an Operator-managed CustomResource. Exactly one of ImagePath or VersionPath
// must be set; ConfigPath and Fields declare additional bounded .spec.* paths.
type ManagedFieldsSpec struct {
	ImagePath   string             `json:"imagePath,omitempty"`
	VersionPath string             `json:"versionPath,omitempty"`
	ConfigPath  string             `json:"configPath,omitempty"`
	Fields      []ManagedFieldRule `json:"fields,omitempty"`
}

// PrimaryPath returns the primary version or image write path.
func (m ManagedFieldsSpec) PrimaryPath() string {
	if m.ImagePath != "" {
		return m.ImagePath
	}
	return m.VersionPath
}

// MapPaths returns every map-typed managed .spec.* path (ConfigPath plus map-typed Fields).
func (m ManagedFieldsSpec) MapPaths() []string {
	var out []string
	if m.ConfigPath != "" {
		out = append(out, m.ConfigPath)
	}
	for _, f := range m.Fields {
		if f.Type == "map" {
			out = append(out, f.Path)
		}
	}
	return out
}

// CRReadinessSpec defines .status convergence assertions for an Operator CustomResource.
type CRReadinessSpec struct {
	ImagePath  string        `json:"imagePath,omitempty"`
	Conditions []CRCondition `json:"conditions,omitempty"`
}

// CRCondition asserts an exact string value at a .status field path.
type CRCondition struct {
	Path   string `json:"path"`
	Equals string `json:"equals"`
}

// DaemonWaveSpec configures one node rollout wave for an OnDelete DaemonSet.
type DaemonWaveSpec struct {
	Name           string            `json:"name,omitempty"`
	NodeSelector   map[string]string `json:"nodeSelector,omitempty"`
	Percent        int               `json:"percent,omitempty"`
	MaxUnavailable int               `json:"maxUnavailable,omitempty"`
}

// DaemonWaveSummary keeps DaemonSet wave progress compact within the 780 KiB state budget.
type DaemonWaveSummary struct {
	Wave        string   `json:"wave,omitempty"`
	TargetNodes int      `json:"targetNodes"`
	Upgraded    int      `json:"upgraded"`
	FailedNodes []string `json:"failedNodes,omitempty"`
}

// Assessment is a bounded, non-binding diagnostic note recorded by
// run_review(mode="assess"). It never counts as an approval vote, never
// advances workflow state, and never extends a gate deadline.
type Assessment struct {
	Subject        string    `json:"subject"`
	Recommendation string    `json:"recommendation,omitempty"`
	Summary        string    `json:"summary"`
	EvidenceRefs   []string  `json:"evidenceRefs,omitempty"`
	At             time.Time `json:"at"`
}

// EffectiveWorkloadKind returns Deployment when Workload is omitted for v1.1.6 compatibility.
func (a Application) EffectiveWorkloadKind() string {
	if a.Workload == nil || a.Workload.Kind == "" {
		return WorkloadDeployment
	}
	return a.Workload.Kind
}

// IsStateful reports whether the application manages a StatefulSet or Operator CustomResource.
func (a Application) IsStateful() bool {
	k := a.EffectiveWorkloadKind()
	return k == WorkloadStatefulSet || k == WorkloadCustomResource
}

// IsDaemonSet reports whether the application manages a DaemonSet.
func (a Application) IsDaemonSet() bool {
	return a.EffectiveWorkloadKind() == WorkloadDaemonSet
}

// WorkloadName returns the explicit workload name, falling back to Target.App.
func (a Application) WorkloadName() string {
	if a.Workload != nil && a.Workload.Name != "" {
		return a.Workload.Name
	}
	return a.Target.App
}

// EffectiveDataCompatibility returns the declared compatibility or forwardOnly for stateful workloads.
func (a Application) EffectiveDataCompatibility() string {
	if a.DataCompatibility != "" {
		return a.DataCompatibility
	}
	if a.IsStateful() {
		return DataCompatibilityForwardOnly
	}
	return ""
}

// EffectiveRollbackScope derives the rollback scope from workload kind and dataCompatibility.
func (a Application) EffectiveRollbackScope() string {
	if a.IsStateful() {
		if a.EffectiveDataCompatibility() == DataCompatibilityBackwardCompatible {
			return RollbackScopeInPlaceCompatibleOnly
		}
		return RollbackScopeFreezeOnlyDataIrreversible
	}
	return RollbackScopeManagedKubernetesOnly
}

// Principal describes the authenticated caller propagated from transport to controller/policy.
type Principal struct {
	Subject        string   `json:"subject"`
	Groups         []string `json:"groups,omitempty"`
	IsHuman        bool     `json:"isHuman"`
	PrincipalClass string   `json:"principalClass"`
}

// HumanPolicy matches trusted human OIDC/SSO username prefixes or groups.
// Hard security invariant: any username starting with "system:serviceaccount:"
// (case-insensitive), "system:anonymous", or empty is ALWAYS non-human regardless of config.
type HumanPolicy struct {
	Prefixes []string
	Groups   []string
}

// IsServiceAccountSubject reports whether subject is a Kubernetes ServiceAccount.
func IsServiceAccountSubject(subject string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(subject)), ServiceAccountPrefix)
}

// IsNonHumanSubject reports whether subject is empty, anonymous, or a ServiceAccount.
func IsNonHumanSubject(subject string) bool {
	s := strings.TrimSpace(subject)
	return s == "" || strings.EqualFold(s, "system:anonymous") || IsServiceAccountSubject(s)
}

func isServiceAccountGroup(group string) bool {
	g := strings.ToLower(strings.TrimSpace(group))
	return g == "system:serviceaccounts" || strings.HasPrefix(g, "system:serviceaccounts:")
}

func hasServiceAccountGroup(groups []string) bool {
	return slices.ContainsFunc(groups, isServiceAccountGroup)
}

// ParseCSVList splits a comma-separated list, trimming whitespace and dropping empty items.
func ParseCSVList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// IsHuman evaluates whether (username, groups) represents a verified human principal.
func (p HumanPolicy) IsHuman(username string, groups []string) bool {
	u := strings.TrimSpace(username)
	if IsNonHumanSubject(u) || hasServiceAccountGroup(groups) {
		return false
	}
	for _, pref := range p.Prefixes {
		if pref != "" && strings.HasPrefix(u, pref) {
			return true
		}
	}
	for _, g := range p.Groups {
		if g != "" && !isServiceAccountGroup(g) && slices.Contains(groups, g) {
			return true
		}
	}
	return false
}

// Classify computes the caller's Principal with its IsHuman flag and PrincipalClass.
func (p HumanPolicy) Classify(username string, groups []string) Principal {
	copied := slices.Clone(groups)
	if IsServiceAccountSubject(username) || hasServiceAccountGroup(copied) {
		return Principal{Subject: username, Groups: copied, IsHuman: false, PrincipalClass: PrincipalClassServiceAccount}
	}
	if IsNonHumanSubject(username) {
		return Principal{Subject: username, Groups: copied, IsHuman: false, PrincipalClass: PrincipalClassAgent}
	}
	if p.IsHuman(username, copied) {
		return Principal{Subject: username, Groups: copied, IsHuman: true, PrincipalClass: PrincipalClassHuman}
	}
	return Principal{Subject: username, Groups: copied, IsHuman: false, PrincipalClass: PrincipalClassAgent}
}

func sanitizePrincipal(p Principal) Principal {
	p.Groups = slices.Clone(p.Groups)
	if IsServiceAccountSubject(p.Subject) || hasServiceAccountGroup(p.Groups) {
		p.IsHuman = false
		p.PrincipalClass = PrincipalClassServiceAccount
	} else if IsNonHumanSubject(p.Subject) {
		p.IsHuman = false
		p.PrincipalClass = PrincipalClassAgent
	}
	return p
}

type principalCtxKey struct{}

// WithPrincipal attaches an authenticated Principal to ctx, re-enforcing non-human invariants.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalCtxKey{}, sanitizePrincipal(p))
}

// PrincipalFromContext retrieves the authenticated Principal attached to ctx, if present.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(principalCtxKey{}).(Principal)
	if !ok {
		return Principal{}, false
	}
	return sanitizePrincipal(p), true
}

// ContextIsHuman reports whether ctx holds a verified human Principal matching subject.
func ContextIsHuman(ctx context.Context, subject string) bool {
	if subject != "" && IsNonHumanSubject(subject) {
		return false
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok || !p.IsHuman || IsNonHumanSubject(p.Subject) || hasServiceAccountGroup(p.Groups) {
		return false
	}
	return subject == "" || p.Subject == subject
}
