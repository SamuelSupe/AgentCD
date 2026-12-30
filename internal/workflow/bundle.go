package workflow

import (
	"cmp"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

var clusterScopedBundleGroups = map[string]string{
	"Namespace": "", "Node": "", "PersistentVolume": "",
	"CustomResourceDefinition": "apiextensions.k8s.io",
	"ClusterRole":              "rbac.authorization.k8s.io",
	"ClusterRoleBinding":       "rbac.authorization.k8s.io",
	"PriorityClass":            "scheduling.k8s.io",
	"StorageClass":             "storage.k8s.io",
	"IngressClass":             "networking.k8s.io",
	"ClusterSecretStore":       "external-secrets.io",
}

// ValidBundleDigestRef reports whether s is a pinned sha256 digest or repository@sha256:digest.
func ValidBundleDigestRef(s string) bool {
	if SHA256Digest(s) {
		return true
	}
	repo, pin, ok := strings.Cut(s, "@")
	return ok && Repository(repo) && SHA256Digest(pin)
}

// CanBundleDelete reports whether ManifestBundle is permitted to delete kind.
// PersistentVolumeClaim, PersistentVolume, Namespace, and CustomResourceDefinition
// are hard-protected and can NEVER be deleted.
func CanBundleDelete(kind string) bool {
	return !v.IsProtectedBundleKind(kind)
}

// ValidateAllowedGVKs validates an explicit ManifestBundle GVK allowlist.
// Hard invariants: 1..MaxBundleAllowedGVKs entries, no wildcards ("*"),
// no plaintext v1/Secret, and no duplicate GVK entries.
func ValidateAllowedGVKs(gvks []v.GVK) error {
	if outRange(len(gvks), 1, v.MaxBundleAllowedGVKs) {
		return Invalid("allowedGVKs must contain 1..%d explicit entries", v.MaxBundleAllowedGVKs)
	}
	seen := make(map[v.GVK]bool, len(gvks))
	for _, gvk := range gvks {
		if v.IsForbiddenBundleGVK(gvk) {
			return v.Err(422, v.CodeUnsupportedResource, "ManifestBundle forbids wildcard or v1/Secret in allowedGVKs (%s)", gvk)
		}
		if gvk.Group != "" && !Subdomain(gvk.Group) || !Name(gvk.Version) || !ValidK8sKind(gvk.Kind) {
			return Invalid("invalid GVK %q in allowedGVKs", gvk)
		}
		if seen[gvk] {
			return Invalid("duplicate GVK %q in allowedGVKs", gvk)
		}
		seen[gvk] = true
	}
	return nil
}

// ManifestBundle validates a ManifestBundle specification against all schema and security invariants.
func ManifestBundle(b v.ManifestBundle) error {
	if err := cmp.Or(Target(b.Target), Labels(b.Labels, 32)); err != nil {
		return err
	}
	if _, err := TagFilter(b.Source.TagPattern); err != nil {
		return err
	}
	if !Repository(b.Source.Repository) {
		return Invalid("invalid ManifestBundle source.repository")
	}
	if outRange(len(b.Scope.Namespaces), 1, v.MaxBundleNamespaces) {
		return Invalid("scope.namespaces must contain 1..%d DNS labels", v.MaxBundleNamespaces)
	}
	seenNS := make(map[string]bool, len(b.Scope.Namespaces))
	for _, ns := range b.Scope.Namespaces {
		if ns == "*" || !Name(ns) || seenNS[ns] {
			return Invalid("scope.namespaces must contain unique explicit DNS labels without wildcards")
		}
		seenNS[ns] = true
	}
	if err := ValidateAllowedGVKs(b.Scope.AllowedGVKs); err != nil {
		return err
	}
	if len(b.HealthChecks) > v.MaxBundleResources || len(b.HealthChecks) > 0 && !b.WaitReady {
		return Invalid("healthChecks require waitReady=true and at most %d objects", v.MaxBundleResources)
	}
	seenChecks := map[string]bool{}
	for _, h := range b.HealthChecks {
		if err := ValidateBundleObject(b, h.GVK, h.Namespace, h.Name); err != nil {
			return err
		}
		if err := validateBundleConditions(h.Conditions); err != nil {
			return err
		}
		key := h.GVK.String() + "/" + h.Namespace + "/" + h.Name
		if seenChecks[key] {
			return Invalid("duplicate bundle health check for %s", key)
		}
		seenChecks[key] = true
	}
	a := b.Approval
	r, p := EffectiveRetention(b.Retention), EffectivePatrol(b.Patrol)
	return check(
		rule{outRange(b.TimeoutSeconds, 0, 86400), "ManifestBundle timeoutSeconds must be in 1..86400 when set"},
		rule{!c.OneOf(b.PrunePolicy, "", v.PrunePolicyNever, v.PrunePolicyManual), "prunePolicy must be never or manual"},
		rule{!c.OneOf(a.Mode, "", "autonomous", "evidence", "independent", "dual") || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400) || !validUTCWindow(a, a.Mode == "dual"), "invalid ManifestBundle approval policy"},
		rule{!c.OneOf(p.Mode, "ignore", "notify", "approval") || outRange(p.IntervalSeconds, 5, 86400) || outRange(p.GraceSeconds, 5, 86400), "ManifestBundle patrol.mode must be ignore, notify or approval (auto selfHeal is forbidden)"},
		rule{outRange(r.KeepVersions, 1, MaxVersions) || outRange(r.VersionDays, 0, 3650) || outRange(r.WarnPercent, 1, 100) || outRange(r.KeepRuns, 1, 10000) || outRange(r.HistoryDays, 1, 3650) || outRange(r.ArchiveDays, r.HistoryDays, 3650), "invalid ManifestBundle retention policy"},
	)
}

func validateBundleConditions(conditions []v.CRCondition) error {
	if outRange(len(conditions), 1, 16) {
		return Invalid("Bundle healthChecks require 1..16 conditions per object")
	}
	seen := map[string]bool{}
	for _, cond := range conditions {
		path := cond.Path
		// Allow a named Kubernetes condition in addition to scalar status paths.
		if rest, ok := strings.CutPrefix(path, ".status.conditions[type="); ok {
			name, suffix, found := strings.Cut(rest, "].")
			if !found || strings.Contains(name, ".") || !ValidCRFieldPath(".status."+name, ".status.") || len(path) > 256 {
				return Invalid("invalid Bundle condition selector %q", path)
			}
			path = ".status." + suffix
		}
		if seen[cond.Path] || !ValidCRFieldPath(path, ".status.") || outRange(len(cond.Equals), 1, 256) || strings.ContainsAny(cond.Equals, "\x00\r\n") {
			return Invalid("invalid or duplicate Bundle condition %q", cond.Path)
		}
		seen[cond.Path] = true
	}
	return nil
}

// BundleSpecDigest returns the deterministic digest of a ManifestBundle spec.
func BundleSpecDigest(b v.ManifestBundle) string {
	return v.Digest(b)
}

// BundleAllowsGVK reports whether gvk is explicitly permitted by b.Scope.AllowedGVKs
// while hard-enforcing the ban on wildcards and plaintext v1/Secret.
func BundleAllowsGVK(b v.ManifestBundle, gvk v.GVK) bool {
	if v.IsForbiddenBundleGVK(gvk) {
		return false
	}
	return slices.Contains(b.Scope.AllowedGVKs, gvk)
}

// BundleAllowsNamespace checks declaration scope. A custom kind has no
// intrinsic scope. The executor resolves its exact GVK before reads or writes.
func BundleAllowsNamespace(b v.ManifestBundle, gvk v.GVK, ns string) bool {
	if group, known := clusterScopedBundleGroups[gvk.Kind]; known && group == gvk.Group {
		return ns == ""
	}
	if ns != "" {
		return slices.Contains(b.Scope.Namespaces, ns)
	}
	return !c.OneOf(gvk.Group, "", "apps", "batch", "policy", "autoscaling", "rbac.authorization.k8s.io", "networking.k8s.io")
}

func validBundleObjectName(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 253 && !strings.ContainsAny(name, " \t\r\n/\\\x00") && name != "." && name != ".."
}

// ValidateBundleObject verifies one Kubernetes object against b's security boundaries.
func ValidateBundleObject(b v.ManifestBundle, gvk v.GVK, namespace, name string) error {
	if v.IsForbiddenBundleGVK(gvk) {
		return v.Err(403, v.CodeUnsupportedResource, "ManifestBundle forbids writing %s", gvk)
	}
	if !BundleAllowsGVK(b, gvk) {
		return v.Err(403, v.CodeUnsupportedResource, "GVK %s is not in ManifestBundle allowedGVKs", gvk)
	}
	if !validBundleObjectName(name) {
		return Invalid("invalid bundle object name %q", name)
	}
	if !BundleAllowsNamespace(b, gvk, namespace) {
		return v.Err(403, v.CodeUnsupportedResource, "namespace %q is outside ManifestBundle scope for %s/%s", namespace, gvk.Kind, name)
	}
	if gvk.Group == "" && strings.EqualFold(gvk.Kind, "Namespace") && !slices.Contains(b.Scope.Namespaces, name) {
		return v.Err(403, v.CodeUnsupportedResource, "Namespace %q is outside ManifestBundle scope.namespaces", name)
	}
	return nil
}

// ValidateBundleDelete checks whether pruning/deleting an object is permitted.
// Protected kinds (PVC, PV, Namespace, CRD) are ALWAYS rejected regardless of prunePolicy,
// and deletions must stay strictly within allowedGVKs, scope.namespaces, and valid names.
func ValidateBundleDelete(b v.ManifestBundle, gvk v.GVK, namespace, name string) error {
	if !CanBundleDelete(gvk.Kind) {
		return v.Err(403, v.CodeProtectedResource, "kind %s is protected and can never be deleted by ManifestBundle", gvk.Kind)
	}
	if v.IsForbiddenBundleGVK(gvk) {
		return v.Err(403, v.CodeUnsupportedResource, "ManifestBundle forbids operations on %s", gvk)
	}
	if !BundleAllowsGVK(b, gvk) {
		return v.Err(403, v.CodeUnsupportedResource, "GVK %s is not in ManifestBundle allowedGVKs", gvk)
	}
	if !validBundleObjectName(name) {
		return Invalid("invalid bundle object name %q", name)
	}
	if !BundleAllowsNamespace(b, gvk, namespace) {
		return v.Err(403, v.CodeUnsupportedResource, "namespace %q is outside ManifestBundle scope for %s/%s", namespace, gvk.Kind, name)
	}
	if b.EffectivePrunePolicy() != v.PrunePolicyManual {
		return v.Err(403, v.CodeProtectedResource, "prunePolicy=%s forbids deleting %s/%s in namespace %q", b.EffectivePrunePolicy(), gvk.Kind, name, namespace)
	}
	return nil
}

// BundlePlan builds a compact workflow Plan with one logical bundleApply step
// plus an optional post-apply review gate.
func BundlePlan(b v.ManifestBundle, version, digest string, prune, reviewGate bool) (p v.Plan, err error) {
	if err = ManifestBundle(b); err != nil {
		return p, err
	}
	if err = check(
		rule{!Version(version), "invalid bundleVersion"},
		rule{!ValidBundleDigestRef(digest), "bundleDigest must be a pinned sha256 digest"},
		rule{prune && b.EffectivePrunePolicy() != v.PrunePolicyManual, "prune=true requires prunePolicy=manual"},
		rule{prune && (!b.Approval.RequireHuman || !c.OneOf(b.Approval.Mode, "independent", "dual")), "prune=true requires independent or dual approval with requireHuman=true"},
	); err != nil {
		return p, err
	}
	p.Steps = append(p.Steps, v.Step{
		ID:      "bundleApply",
		Timeout: b.TimeoutSeconds,
		Action: v.Action{
			Type:          "bundleApply",
			Name:          b.Target.App,
			BundleVersion: version,
			BundleDigest:  digest,
			Prune:         prune,
		},
		OnFailure: "pause",
	})
	if reviewGate {
		p.Steps = append(p.Steps, v.Step{
			ID:        "reviewBundle",
			Action:    v.Action{Type: "decision"},
			Timeout:   cmp.Or(b.Approval.TTLSeconds, 1800),
			OnFailure: "pause",
		})
	}
	return p, Plan(p)
}

// BundleRollbackPlan builds a single reverse bundleApply step targeting a previous
// immutable bundle digest with prune disabled.
func BundleRollbackPlan(b v.ManifestBundle, version, digest string) (v.Plan, error) {
	return BundlePlan(b, version, digest, false, false)
}
