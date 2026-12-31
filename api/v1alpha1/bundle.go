package v1alpha1

import (
	"slices"
	"strings"
	"time"
)

const (
	MaxBundleResources   = 64
	MaxBundleNamespaces  = 16
	MaxBundleAllowedGVKs = 32

	PrunePolicyNever  = "never"
	PrunePolicyManual = "manual"

	BundleOpCreate    = "create"
	BundleOpUpdate    = "update"
	BundleOpUnchanged = "unchanged"
	BundleOpPrune     = "prune"

	CodeBundleUnhealthy = "BUNDLE_UNHEALTHY"
)

// ProtectedBundleKinds are hard-protected from deletion across ManifestBundle
// apply, prune, and rollback operations.
var ProtectedBundleKinds = []string{
	"PersistentVolumeClaim",
	"PersistentVolume",
	"Namespace",
	"CustomResourceDefinition",
}

// IsProtectedBundleKind reports whether kind can never be deleted by ManifestBundle.
func IsProtectedBundleKind(kind string) bool {
	k := strings.TrimSpace(kind)
	return slices.ContainsFunc(ProtectedBundleKinds, func(p string) bool {
		return strings.EqualFold(k, p)
	})
}

// IsForbiddenBundleGVK reports whether gvk is hard-banned for ManifestBundle writes.
// Any wildcard ("*", including partial wildcards) and plaintext v1/Secret are forbidden by code invariant.
func IsForbiddenBundleGVK(gvk GVK) bool {
	g, ver, k := strings.TrimSpace(gvk.Group), strings.TrimSpace(gvk.Version), strings.TrimSpace(gvk.Kind)
	if strings.Contains(g, "*") || strings.Contains(ver, "*") || strings.Contains(k, "*") {
		return true
	}
	return g == "" && (ver == "" || strings.EqualFold(ver, "v1")) && strings.EqualFold(k, "Secret")
}

// GVK identifies a Kubernetes Group/Version/Kind in a ManifestBundle allowlist or diff.
type GVK struct {
	Group   string `json:"group"`
	Version string `json:"version"`
	Kind    string `json:"kind"`
}

func (g GVK) String() string {
	if g.Group == "" {
		return g.Version + "/" + g.Kind
	}
	return g.Group + "/" + g.Version + "/" + g.Kind
}

// BundleSource specifies the OCI repository and tag filter for immutable manifest bundles.
type BundleSource struct {
	Repository string `json:"repository"`
	TagPattern string `json:"tagPattern"`
}

// BundleScope defines the explicit namespace and GVK allowlist for a ManifestBundle.
type BundleScope struct {
	Namespaces  []string `json:"namespaces"`
	AllowedGVKs []GVK    `json:"allowedGVKs"`
}

// BundleHealthCheck adds status assertions for one object in the pinned bundle.
type BundleHealthCheck struct {
	GVK        GVK           `json:"gvk"`
	Namespace  string        `json:"namespace,omitempty"`
	Name       string        `json:"name"`
	Conditions []CRCondition `json:"conditions"`
}

// ManifestBundle declares a set of CI-rendered infrastructure manifests delivered via SSA.
type ManifestBundle struct {
	Target         Target              `json:"target"`
	Labels         map[string]string   `json:"labels,omitempty"`
	Source         BundleSource        `json:"source"`
	Scope          BundleScope         `json:"scope"`
	PrunePolicy    string              `json:"prunePolicy,omitempty"`
	WaitReady      bool                `json:"waitReady,omitempty"`
	TimeoutSeconds int                 `json:"timeoutSeconds,omitempty"`
	HealthChecks   []BundleHealthCheck `json:"healthChecks,omitempty"`
	Patrol         PatrolPolicy        `json:"patrol,omitzero"`
	Approval       ApprovalPolicy      `json:"approval,omitzero"`
	Retention      Retention           `json:"retention,omitzero"`
}

// FieldManager returns the dedicated Server-Side Apply fieldManager for this bundle.
func (b ManifestBundle) FieldManager() string {
	return "agentcd.io/bundle:" + b.Target.Namespace + "." + b.Target.App
}

// EffectivePrunePolicy returns PrunePolicyNever when omitted.
func (b ManifestBundle) EffectivePrunePolicy() string {
	if b.PrunePolicy == "" {
		return PrunePolicyNever
	}
	return b.PrunePolicy
}

// BundleResourceDiff records one object's Server-Side Apply preview or applied diff.
// Raw manifest bodies are never persisted in ReleaseTarget.status.
type BundleResourceDiff struct {
	GVK            GVK    `json:"gvk"`
	Namespace      string `json:"namespace,omitempty"`
	Name           string `json:"name"`
	UID            string `json:"uid,omitempty"`
	BeforeDigest   string `json:"beforeDigest,omitempty"`
	AfterDigest    string `json:"afterDigest,omitempty"`
	DeferredDryRun bool   `json:"deferredDryRun,omitempty"` // The reviewed digest covers the manifest until its Namespace or CRD exists.
	Op             string `json:"op"`
}

// BundleManifestDigest is the compact persisted inventory entry for a managed bundle object.
type BundleManifestDigest struct {
	GVK            GVK    `json:"gvk"`
	Namespace      string `json:"namespace,omitempty"`
	Name           string `json:"name"`
	UID            string `json:"uid,omitempty"`
	Digest         string `json:"digest"`
	Created        bool   `json:"created,omitempty"`
	BeforeDigest   string `json:"beforeDigest,omitempty"` // Reviewed preimage until the candidate is applied.
	DeferredDryRun bool   `json:"deferredDryRun,omitempty"`
}

// BundleVersionRef identifies a promoted or adopted immutable OCI manifest bundle version.
type BundleVersionRef struct {
	Version        string                 `json:"version"`
	Digest         string                 `json:"digest"`
	ArtifactDigest string                 `json:"artifactDigest,omitempty"`
	RunID          string                 `json:"runId,omitempty"`
	AppliedAt      *time.Time             `json:"appliedAt,omitempty"`
	Resources      []BundleManifestDigest `json:"resources,omitempty"`
}

// BundleSummary summarizes the outcome of a ManifestBundle apply or rollback step.
type BundleSummary struct {
	Version       string               `json:"version"`
	Digest        string               `json:"digest"`
	ResourceCount int                  `json:"resourceCount"`
	Created       int                  `json:"created,omitempty"`
	Updated       int                  `json:"updated,omitempty"`
	Unchanged     int                  `json:"unchanged,omitempty"`
	Pruned        int                  `json:"pruned,omitempty"`
	Ready         int                  `json:"ready,omitempty"`
	Pending       string               `json:"pending,omitempty"`
	Diffs         []BundleResourceDiff `json:"diffs,omitempty"`
}

// BundleRecord captures immutable ManifestBundle delivery metadata on a WorkflowRun.
type BundleRecord struct {
	BundleSpecDigest string            `json:"bundleSpecDigest"`
	PreviewDigest    string            `json:"previewDigest,omitempty"`
	Generation       int64             `json:"baseGeneration"`
	Stable           *BundleVersionRef `json:"stable,omitempty"`
	Candidate        BundleVersionRef  `json:"candidate"`
	Prune            bool              `json:"prune,omitempty"`
	ApprovalPolicy   ApprovalPolicy    `json:"approvalPolicy,omitzero"`
	Approval         *Approval         `json:"approval,omitempty"`
	Summary          *BundleSummary    `json:"summary,omitempty"`
	Result           string            `json:"result,omitempty"`
	FinalOutcome     *DeliveryOutcome  `json:"finalOutcome,omitempty"`
	Parent           string            `json:"previousRunId,omitempty"`
	AppliedAt        *time.Time        `json:"appliedAt,omitempty"`
	RestoredAt       *time.Time        `json:"restoredAt,omitempty"`
}

// BundleState stores compact current and previous bundle versions on ReleaseTarget.status.
type BundleState struct {
	Mode       string            `json:"mode"`
	Generation int64             `json:"generation"`
	Stable     *BundleVersionRef `json:"stable,omitempty"`
	Previous   *BundleVersionRef `json:"previous,omitempty"`
	LastRunID  string            `json:"lastRunId,omitempty"`
}

// BundlePreview is the read-only SSA dryRun=All preview for bundle_plan,
// bundle_adopt(mode=preview), and bundle_repair(mode=preview).
type BundlePreview struct {
	Target         Target                `json:"target"`
	Mode           string                `json:"mode,omitempty"`
	BundleVersion  string                `json:"bundleVersion,omitempty"`
	BundleDigest   string                `json:"bundleDigest,omitempty"`
	SpecDigest     string                `json:"specDigest,omitempty"`
	Allowed        bool                  `json:"allowed"`
	PreviewDigest  string                `json:"previewDigest,omitempty"`
	Diffs          []BundleResourceDiff  `json:"diffs"`
	PruneList      []BundleResourceDiff  `json:"pruneList,omitempty"`
	WaitReady      bool                  `json:"waitReady,omitempty"`
	TimeoutSeconds int                   `json:"timeoutSeconds,omitempty"`
	HealthChecks   []BundleHealthCheck   `json:"healthChecks,omitempty"`
	Findings       []Finding             `json:"findings"`
	Notifications  *NotificationCoverage `json:"notifications,omitempty"`
}

// Add appends a finding and blocks the preview when severity is "block".
func (p *BundlePreview) Add(severity, code, message string) {
	p.Findings = append(p.Findings, Finding{Severity: severity, Code: code, Message: message})
	p.Allowed = p.Allowed && severity != "block"
}
