package workflow

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

func validImageRef(s string) bool {
	return matchBytes(s, 512, cAlnum, cAlnum|cUnd|cDot|cSlash|cColon|cAt|cDash)
}

// ValidK8sKind reports whether s is a syntactically valid Kubernetes Kind identifier.
func ValidK8sKind(s string) bool {
	if outRange(len(s), 1, 63) || ascii[s[0]]&cUp == 0 {
		return false
	}
	for i := 1; i < len(s); i++ {
		if ascii[s[i]]&cAlnum == 0 {
			return false
		}
	}
	return true
}

// ValidCRAPIVersion reports whether s is a valid CustomResource group/version (non-core).
func ValidCRAPIVersion(s string) bool {
	group, ver, ok := strings.Cut(s, "/")
	return ok && group != "" && Subdomain(group) && Name(ver)
}

// ValidAPIVersion reports whether s is a valid Kubernetes apiVersion ("v1" or "group/version").
func ValidAPIVersion(s string) bool {
	if group, ver, ok := strings.Cut(s, "/"); ok {
		return group != "" && Subdomain(group) && Name(ver)
	}
	return Name(s)
}

// ValidCRFieldPath validates a dot-separated field path starting with prefix (".spec." or ".status.").
func ValidCRFieldPath(path, prefix string) bool {
	if len(path) <= len(prefix) || len(path) > 256 || !strings.HasPrefix(path, prefix) {
		return false
	}
	rest := path[len(prefix):]
	for seg := range strings.SplitSeq(rest, ".") {
		if outRange(len(seg), 1, 63) || ascii[seg[0]]&cAlpha == 0 {
			return false
		}
		for i := 1; i < len(seg); i++ {
			if ascii[seg[i]]&(cAlnum|cDash|cUnd) == 0 {
				return false
			}
		}
	}
	return true
}

func crPathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+".") || strings.HasPrefix(b, a+".")
}

// ValidateManagedFields checks CustomResource SSA field allowlist paths.
func ValidateManagedFields(m v.ManagedFieldsSpec) error {
	if (m.ImagePath == "") == (m.VersionPath == "") {
		return Invalid("managedFields must declare exactly one of imagePath or versionPath")
	}
	primary := m.PrimaryPath()
	if !ValidCRFieldPath(primary, ".spec.") {
		return Invalid("managedFields primary path must be a valid .spec.* field path")
	}
	paths := []string{primary}
	if m.ConfigPath != "" {
		if !ValidCRFieldPath(m.ConfigPath, ".spec.") {
			return Invalid("managedFields.configPath must be a valid .spec.* field path")
		}
		if crPathsOverlap(primary, m.ConfigPath) {
			return Invalid("managedFields primary path and configPath must be distinct non-overlapping paths")
		}
		paths = append(paths, m.ConfigPath)
	}
	if len(paths)+len(m.Fields) > v.MaxCRManagedFields {
		return Invalid("managedFields may declare at most %d total .spec.* paths", v.MaxCRManagedFields)
	}
	for _, f := range m.Fields {
		if !ValidCRFieldPath(f.Path, ".spec.") {
			return Invalid("managedFields.fields path %q must be a valid .spec.* field path", f.Path)
		}
		if f.Type != "" && f.Type != "scalar" && f.Type != "map" {
			return Invalid("managedFields.fields type %q must be scalar or map", f.Type)
		}
		for _, prev := range paths {
			if crPathsOverlap(f.Path, prev) {
				return Invalid("managedFields path %q overlaps with %q", f.Path, prev)
			}
		}
		paths = append(paths, f.Path)
	}
	return nil
}

func validCRScalar(val any) bool {
	switch x := val.(type) {
	case string:
		return len(x) <= 512 && !strings.ContainsAny(x, "\x00\r\n")
	case bool, int, int64:
		return true
	case float64:
		return !math.IsNaN(x) && !math.IsInf(x, 0)
	default:
		return false
	}
}

// ValidateCRFieldValues validates artifact or action values against declared managedFields.fields rules.
func ValidateCRFieldValues(m v.ManagedFieldsSpec, fields map[string]any) error {
	if len(fields) == 0 {
		return nil
	}
	if v.Size(fields) > 8192 {
		return Invalid("CustomResource fields exceed 8192 bytes")
	}
	rules := make(map[string]string, len(m.Fields))
	for _, f := range m.Fields {
		rules[f.Path] = cmp.Or(f.Type, "scalar")
	}
	for path, val := range fields {
		typ, ok := rules[path]
		if !ok {
			return Invalid("CustomResource field %q is not declared in managedFields.fields", path)
		}
		if typ == "map" {
			switch mval := val.(type) {
			case map[string]string:
				if len(mval) == 0 {
					return Invalid("CustomResource map field %q must be non-empty", path)
				}
				for k, sv := range mval {
					if len(k) == 0 || len(k) > 253 || strings.ContainsAny(k, "\x00\r\n") || !validCRScalar(sv) {
						return Invalid("invalid map entry %q in CustomResource field %q", k, path)
					}
				}
			case map[string]any:
				if len(mval) == 0 {
					return Invalid("CustomResource map field %q must be non-empty", path)
				}
				for k, sv := range mval {
					if len(k) == 0 || len(k) > 253 || strings.ContainsAny(k, "\x00\r\n") || !validCRScalar(sv) {
						return Invalid("invalid map entry %q in CustomResource field %q", k, path)
					}
				}
			default:
				return Invalid("CustomResource map field %q must be a flat object", path)
			}
		} else if !validCRScalar(val) {
			return Invalid("CustomResource scalar field %q requires a scalar value", path)
		}
	}
	return nil
}

// Named conditions are read-only selectors. Keep the write-path grammar
// limited to literal fields.
func validConditionPath(path string) bool {
	if rest, ok := strings.CutPrefix(path, ".status.conditions[type="); ok {
		name, suffix, found := strings.Cut(rest, "].")
		if !found || len(path) > 256 || !LabelKey(name) {
			return false
		}
		path = ".status." + suffix
	}
	return ValidCRFieldPath(path, ".status.")
}

// ValidateCRReadiness checks CustomResource .status convergence assertions.
func ValidateCRReadiness(r v.CRReadinessSpec) error {
	if r.ImagePath != "" && !ValidCRFieldPath(r.ImagePath, ".status.") {
		return Invalid("readiness.imagePath must be a valid .status.* field path")
	}
	if outRange(len(r.Conditions), 1, 16) {
		return Invalid("readiness.conditions must contain 1..16 status assertions")
	}
	seen := make(map[string]bool, len(r.Conditions))
	for _, cond := range r.Conditions {
		if !validConditionPath(cond.Path) || seen[cond.Path] {
			return Invalid("readiness condition path %q must be a unique valid .status.* path", cond.Path)
		}
		if outRange(len(cond.Equals), 1, 256) || strings.ContainsAny(cond.Equals, "\x00\r\n") {
			return Invalid("readiness condition %q requires a non-empty single-line equals value", cond.Path)
		}
		seen[cond.Path] = true
	}
	return nil
}

// ValidateDaemonWave checks one OnDelete DaemonSet wave configuration.
func ValidateDaemonWave(w v.DaemonWaveSpec) error {
	if w.Name != "" && !Name(w.Name) {
		return Invalid("wave name %q must be a DNS label", w.Name)
	}
	if outRange(w.MaxUnavailable, 1, 1000) {
		return Invalid("wave maxUnavailable must be in 1..1000")
	}
	if outRange(w.Percent, 0, 100) {
		return Invalid("wave percent must be in 0..100")
	}
	if len(w.NodeSelector) == 0 && w.Percent == 0 {
		return Invalid("wave must specify nodeSelector or percent in 1..100")
	}
	if len(w.NodeSelector) > 0 {
		if err := Labels(w.NodeSelector, 16); err != nil {
			return err
		}
	}
	return nil
}

func validUTCWindow(a v.ApprovalPolicy, required bool) bool {
	if a.StartUTC == "" && a.EndUTC == "" {
		return !required
	}
	if a.StartUTC == a.EndUTC {
		return false
	}
	for _, s := range []string{a.StartUTC, a.EndUTC} {
		if len(s) != 5 {
			return false
		}
		if _, err := time.Parse("15:04", s); err != nil {
			return false
		}
	}
	return true
}

func validateStatefulGovernance(app v.Application) error {
	a, p, r := app.Approval, app.ArtifactPolicy, EffectiveRisk(app)
	compat := app.EffectiveDataCompatibility()
	if err := check(
		rule{!c.OneOf(app.DataCompatibility, "", v.DataCompatibilityForwardOnly, v.DataCompatibilityBackwardCompatible), "dataCompatibility must be forwardOnly or backwardCompatible"},
		rule{!c.OneOf(a.Mode, "independent", "dual"), "stateful workloads require approval.mode independent or dual"},
		rule{!a.RequireHuman, "stateful workloads require approval.requireHuman=true"},
		rule{!validUTCWindow(a, true), "stateful workloads require a valid UTC maintenance window (startUTC and endUTC)"},
		rule{a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400), "approval.ttlSeconds must be in 30..86400"},
		rule{!c.OneOf(p.Mode, "", "monitor", "enforce") || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "invalid artifactPolicy"},
		rule{outRange(r.DecisionTimeoutSeconds, 1, 86400), "risk.decisionTimeoutSeconds must be in 1..86400"},
		rule{!c.OneOf(r.OnBreach, "pause", "rollback") || !c.OneOf(r.OnDecisionTimeout, "pause", "rollback"), "risk.onBreach and risk.onDecisionTimeout must be pause or rollback"},
		rule{compat == v.DataCompatibilityForwardOnly && (r.OnBreach == "rollback" || r.OnDecisionTimeout == "rollback"), "forwardOnly workloads cannot use rollback for onBreach or onDecisionTimeout (must be pause)"},
		rule{r.MaxStepPercent != 0 && outRange(r.MaxStepPercent, 1, 100) || r.MaxReplicas != 0 && outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || r.MaxChangedResources != 0 && outRange(r.MaxChangedResources, 1, v.MaxSteps), "invalid risk limits"},
	); err != nil {
		return err
	}
	return nil
}

func validateExtendedHooks(app v.Application, allowPostPartition bool) error {
	if app.Hooks.Empty() {
		return nil
	}
	risk := EffectiveRisk(app)
	forwardOnly := app.EffectiveDataCompatibility() == v.DataCompatibilityForwardOnly
	for _, stage := range HookStages {
		hs := app.Hooks.Spec(stage)
		if hs == nil {
			continue
		}
		eff := EffectiveHook(stage, hs)
		if err := check(
			rule{!Name(hs.Template), fmt.Sprintf("hook %s requires a valid template name", stage)},
			rule{hs.TimeoutSeconds != 0 && outRange(hs.TimeoutSeconds, 5, 3600), fmt.Sprintf("hook %s timeoutSeconds must be in 5..3600", stage)},
		); err != nil {
			return err
		}
		switch stage {
		case "preDeploy":
			if err := check(rule{!c.OneOf(hs.OnFailure, "", "block") || !c.OneOf(hs.OnInconclusive, "", "block") || !c.OneOf(hs.OnTimeout, "", "block"), "hook preDeploy only allows block failure policies"}); err != nil {
				return err
			}
		case "postDeploy", "prePromote":
			return Invalid("hook %s is only valid for Deployment workloads", stage)
		case "postPartition":
			if !allowPostPartition {
				return Invalid("hook postPartition is only valid for StatefulSet partition strategy")
			}
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "pause", "block") || !c.OneOf(hs.OnInconclusive, "", "pause", "block") || !c.OneOf(hs.OnTimeout, "", "pause", "block"), "hook postPartition allows only pause or block failure policies"},
			); err != nil {
				return err
			}
		case "postPromote":
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "review", "rollback", "pause") || !c.OneOf(hs.OnInconclusive, "", "review", "pause", "rollback") || !c.OneOf(hs.OnTimeout, "", "review", "pause", "rollback"), "postPromote hook allows only review, pause or rollback policies"},
				rule{forwardOnly && (hs.OnFailure == "rollback" || hs.OnInconclusive == "rollback" || hs.OnTimeout == "rollback"), "forwardOnly workloads cannot configure postPromote hook to rollback"},
				rule{eff.TimeoutSeconds >= risk.DecisionTimeoutSeconds, "postPromote timeoutSeconds must be strictly less than risk.decisionTimeoutSeconds"},
			); err != nil {
				return err
			}
		case "postRollback":
			if err := check(
				rule{!c.OneOf(hs.OnFailure, "", "recoveryRequired") || !c.OneOf(hs.OnInconclusive, "", "recoveryRequired") || !c.OneOf(hs.OnTimeout, "", "recoveryRequired"), "postRollback hook only allows recoveryRequired failure policies"},
				rule{hs.RunOnBootstrap, "postRollback hook cannot run on bootstrap releases"},
			); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateExtendedSource(app v.Application, requireReplicas bool, minReplicas int) error {
	s := app.ArtifactSource
	if s == nil {
		return nil
	}
	if _, err := TagFilter(s.TagPattern); err != nil {
		return err
	}
	maxRep := app.Risk.MaxReplicas
	if maxRep == 0 {
		maxRep = 10000
	}
	if err := check(
		rule{!Repository(s.Repository), "invalid artifactSource repository"},
		rule{requireReplicas && outRange(s.Replicas, max(1, minReplicas), maxRep) || !requireReplicas && outRange(s.Replicas, 0, maxRep), "invalid artifactSource replicas"},
		rule{configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}"), "invalid artifactSource configMap"},
	); err != nil || s.ConfigMap == "" {
		return err
	}
	return Action(v.Action{Type: "config", Name: strings.ReplaceAll(s.ConfigMap, "{version}", "v1"), Data: s.Config})
}

func validateStatefulApplication(app v.Application) error {
	wl := app.Workload
	if err := cmp.Or(
		Target(app.Target),
		Labels(app.Labels, 32),
		Maintenance(app),
		validateStatefulGovernance(app),
		check(
			rule{app.Strategy != v.StrategyPartition, "StatefulSet workload requires strategy=partition"},
			rule{wl == nil || wl.Name != "" && !Name(wl.Name) || wl.ServiceName != "" && !Name(wl.ServiceName), "invalid StatefulSet workload name or serviceName"},
			rule{wl != nil && (wl.APIVersion != "" || wl.ResourceKind != "" || wl.ManagedFields != nil || wl.Readiness != nil), "StatefulSet workload cannot set CustomResource fields"},
			rule{!Name(app.Container) || app.Secret != "" && !Name(app.Secret), "StatefulSet requires a valid container name"},
			rule{len(app.Slots) > 0 || app.Route != nil || len(app.Percentages) > 0 || len(app.Waves) > 0 || app.IdleSlot != nil || app.Rebaseline != nil || app.TemplateReconciliation != nil, "StatefulSet cannot configure Deployment or DaemonSet fields"},
			rule{app.MinReady < 0 || app.MinReady > 10000 || app.DrainSeconds != 0 && outRange(app.DrainSeconds, 1, 240), "invalid minReady or drainSeconds"},
			rule{len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid version catalog"},
		),
	); err != nil {
		return err
	}
	if outRange(len(app.Partitions), 2, v.MaxStatefulPartitions) || app.Partitions[len(app.Partitions)-1] != 0 {
		return Invalid("StatefulSet partitions must have 2..%d strictly descending stages ending at 0", v.MaxStatefulPartitions)
	}
	for i, p := range app.Partitions {
		if outRange(p, 0, 10000) || i > 0 && p >= app.Partitions[i-1] {
			return Invalid("StatefulSet partitions must be strictly descending non-negative integers ending at 0")
		}
	}
	if err := validateExtendedHooks(app, true); err != nil {
		return err
	}
	// Verify step budget stays strictly within MaxSteps (32).
	stepBudget := 1 // statefulPatch
	if app.Hooks != nil && app.Hooks.PreDeploy != nil {
		stepBudget++
	}
	if configured(app) {
		stepBudget++
	}
	perPart := 3 // partition-p, statefulReady-p, reviewPartition-p
	if app.Hooks != nil && app.Hooks.PostPartition != nil {
		perPart = 4
	}
	stepBudget += perPart * len(app.Partitions)
	if app.Hooks != nil && app.Hooks.PostPromote != nil {
		stepBudget++
	}
	if stepBudget > v.MaxSteps {
		return Invalid("StatefulSet partitions and hooks require %d steps, limit is %d", stepBudget, v.MaxSteps)
	}

	minRep := max(app.MinReady, app.Partitions[0]+1)
	if err := validateExtendedSource(app, true, minRep); err != nil {
		return err
	}
	maxRep := app.Risk.MaxReplicas
	if maxRep == 0 {
		maxRep = 10000
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		hasCfg := art.ConfigMap != "" || len(art.Config) > 0
		if err := cmp.Or(check(
			rule{len(art.Fields) > 0, "artifact fields are only supported for CustomResource workloads"},
			rule{!Version(art.Version) || versions[art.Version] || !validImageRef(art.Image) || app.ArtifactPolicy.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
			rule{outRange(art.Replicas, minRep, maxRep), fmt.Sprintf("artifact %q replicas (%d) must be in %d..%d (> first partition %d)", art.Version, art.Replicas, minRep, maxRep, app.Partitions[0])},
			rule{(art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), "all versions must consistently declare or omit configMap"},
			rule{hasCfg && configs[art.ConfigMap], "use a distinct immutable ConfigMap per version"},
		), c.Pick(hasCfg, func() error { return Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}) }, func() error { return nil })()); err != nil {
			return err
		}
		versions[art.Version], configs[art.ConfigMap] = true, hasCfg
	}
	return nil
}

func validateOperatorApplication(app v.Application) error {
	wl := app.Workload
	if err := cmp.Or(
		Target(app.Target),
		Labels(app.Labels, 32),
		Maintenance(app),
		validateStatefulGovernance(app),
		check(
			rule{app.Strategy != v.StrategyOperator, "CustomResource workload requires strategy=operator"},
			rule{wl == nil || wl.Name != "" && !Name(wl.Name) || wl.ServiceName != "", "invalid CustomResource workload name"},
			rule{wl == nil || !ValidCRAPIVersion(wl.APIVersion) || !ValidK8sKind(wl.ResourceKind) || strings.EqualFold(wl.ResourceKind, "Secret") || v.IsProtectedBundleKind(wl.ResourceKind), "CustomResource requires valid group/version apiVersion and non-Secret, non-protected resourceKind"},
			rule{wl == nil || wl.ManagedFields == nil || wl.Readiness == nil, "CustomResource requires managedFields and readiness"},
			rule{wl != nil && wl.ManagedFields != nil && wl.ManagedFields.VersionPath != "" && app.ArtifactPolicy.Mode != "", "CustomResource versionPath does not support artifactPolicy (OCI digest verification requires imagePath)"},
			rule{app.ArtifactSource != nil && (app.ArtifactSource.ConfigMap != "" || len(app.ArtifactSource.Config) > 0), "CustomResource artifactSource supports image-only registration; declare inline settings on a static version"},
			rule{app.Container != "" && !Name(app.Container) || app.Secret != "" && !Name(app.Secret), "invalid container or secret name"},
			rule{len(app.Slots) > 0 || app.Route != nil || len(app.Percentages) > 0 || len(app.Partitions) > 0 || len(app.Waves) > 0 || app.IdleSlot != nil || app.Rebaseline != nil || app.TemplateReconciliation != nil, "CustomResource cannot configure Deployment, StatefulSet or DaemonSet fields"},
			rule{len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid version catalog"},
		),
	); err != nil {
		return err
	}
	if err := cmp.Or(ValidateManagedFields(*wl.ManagedFields), ValidateCRReadiness(*wl.Readiness), validateExtendedHooks(app, false), validateExtendedSource(app, false, 0)); err != nil {
		return err
	}
	versions := map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		enforcePinned := wl.ManagedFields.ImagePath != "" && app.ArtifactPolicy.Mode == "enforce"
		if err := cmp.Or(check(
			rule{!Version(art.Version) || versions[art.Version] || !validImageRef(art.Image) || enforcePinned && (!Repository(repo) || !SHA256Digest(digest)), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
			rule{art.ConfigMap != "", "CustomResource versions use inline config or fields with managedFields rather than configMap"},
			rule{len(art.Config) > 0 && (wl.ManagedFields.ConfigPath == "" || v.Size(art.Config) > 8192), "CustomResource version config requires managedFields.configPath and <= 8192 bytes"},
		), ValidateCRFieldValues(*wl.ManagedFields, art.Fields)); err != nil {
			return err
		}
		versions[art.Version] = true
	}
	return nil
}

func validateDaemonSetApplication(app v.Application) error {
	wl := app.Workload
	a, p, r := app.Approval, app.ArtifactPolicy, EffectiveRisk(app)
	if err := cmp.Or(
		Target(app.Target),
		Labels(app.Labels, 32),
		Maintenance(app),
		check(
			rule{app.Strategy != v.StrategyWave, "DaemonSet workload requires strategy=wave"},
			rule{wl == nil || wl.Name != "" && !Name(wl.Name), "invalid DaemonSet workload name"},
			rule{wl != nil && (wl.ServiceName != "" || wl.APIVersion != "" || wl.ResourceKind != "" || wl.ManagedFields != nil || wl.Readiness != nil), "DaemonSet cannot set StatefulSet or CustomResource fields"},
			rule{!Name(app.Container) || app.Secret != "" && !Name(app.Secret), "DaemonSet requires a valid container name"},
			rule{len(app.Slots) > 0 || app.Route != nil || len(app.Percentages) > 0 || len(app.Partitions) > 0 || app.DataCompatibility != "" || app.IdleSlot != nil || app.Rebaseline != nil || app.TemplateReconciliation != nil, "DaemonSet cannot configure Deployment or StatefulSet fields"},
			rule{!c.OneOf(a.Mode, "", "autonomous", "evidence", "independent", "dual") || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400) || !validUTCWindow(a, a.Mode == "dual"), "invalid approval policy"},
			rule{!c.OneOf(p.Mode, "", "monitor", "enforce") || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "invalid artifactPolicy"},
			rule{outRange(r.DecisionTimeoutSeconds, 1, 86400) || !c.OneOf(r.OnBreach, "pause", "rollback") || !c.OneOf(r.OnDecisionTimeout, "pause", "rollback"), "invalid risk policy"},
			rule{r.MaxStepPercent != 0 && outRange(r.MaxStepPercent, 1, 100) || r.MaxReplicas != 0 && outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || r.MaxChangedResources != 0 && outRange(r.MaxChangedResources, 1, v.MaxSteps), "invalid risk limits"},
			rule{outRange(len(app.Waves), 1, v.MaxDaemonWaves), fmt.Sprintf("DaemonSet waves must contain 1..%d entries", v.MaxDaemonWaves)},
			rule{len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid version catalog"},
		),
	); err != nil {
		return err
	}
	seenNames := map[string]bool{}
	lastPct := 0
	hasPctWave := false
	for _, w := range app.Waves {
		if err := ValidateDaemonWave(w); err != nil {
			return err
		}
		if w.Name != "" {
			if seenNames[w.Name] {
				return Invalid("duplicate DaemonSet wave name %q", w.Name)
			}
			seenNames[w.Name] = true
		}
		if len(w.NodeSelector) == 0 && w.Percent > 0 {
			if w.Percent <= lastPct {
				return Invalid("DaemonSet percentage waves must be strictly increasing")
			}
			lastPct = w.Percent
			hasPctWave = true
		}
	}
	if hasPctWave && lastPct != 100 {
		return Invalid("DaemonSet percentage waves must end at 100%%")
	}
	if err := cmp.Or(validateExtendedHooks(app, false), validateExtendedSource(app, false, 0)); err != nil {
		return err
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		hasCfg := art.ConfigMap != "" || len(art.Config) > 0
		if err := cmp.Or(check(
			rule{len(art.Fields) > 0, "artifact fields are only supported for CustomResource workloads"},
			rule{!Version(art.Version) || versions[art.Version] || !validImageRef(art.Image) || app.ArtifactPolicy.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
			rule{(art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), "all versions must consistently declare or omit configMap"},
			rule{hasCfg && configs[art.ConfigMap], "use a distinct immutable ConfigMap per version"},
		), c.Pick(hasCfg, func() error { return Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}) }, func() error { return nil })()); err != nil {
			return err
		}
		versions[art.Version], configs[art.ConfigMap] = true, hasCfg
	}
	return nil
}

func statefulTopology(app v.Application) string {
	return v.Digest([]any{app.Target, app.Workload, app.Strategy, app.Partitions, app.Waves, app.Container, app.Secret, app.EffectiveDataCompatibility(), configured(app)})
}

func decisionOnFailure(app v.Application, bootstrap bool) string {
	if bootstrap || app.EffectiveDataCompatibility() == v.DataCompatibilityForwardOnly {
		return "pause"
	}
	risk := EffectiveRisk(app)
	if risk.OnDecisionTimeout == "rollback" {
		return ""
	}
	return "pause"
}

// StatefulPartitionPlan builds the workflow Plan for an ordinal-partitioned StatefulSet rollout.
// Template writes lock partition=replicas so 0 Pods restart until explicit partition steps advance.
func StatefulPartitionPlan(app v.Application, art v.Artifact, bootstrap, reuse bool) (p v.Plan, err error) {
	if err = validateStatefulApplication(app); err != nil {
		return p, err
	}
	minRep := max(app.MinReady, app.Partitions[0]+1)
	if err = check(
		rule{!validImageRef(art.Image), "invalid artifact image"},
		rule{outRange(art.Replicas, minRep, cmp.Or(app.Risk.MaxReplicas, 10000)), "artifact replicas must exceed first partition and stay within maxReplicas"},
	); err != nil {
		return p, err
	}
	risk, wlName, replicas := EffectiveRisk(app), app.WorkloadName(), art.Replicas
	if hs := app.Hooks.Spec("preDeploy"); hs != nil && (!bootstrap || hs.RunOnBootstrap) {
		eff := EffectiveHook("preDeploy", hs)
		p.Steps = append(p.Steps, v.Step{
			ID:        HookStepID("preDeploy"),
			Action:    v.Action{Type: "job", Template: eff.Template},
			Timeout:   eff.TimeoutSeconds,
			OnFailure: "pause",
		})
	}
	if art.ConfigMap != "" && !reuse {
		p.Steps = append(p.Steps, v.Step{
			ID:        "config",
			Action:    v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config},
			OnFailure: "pause",
		})
	}
	// Lock partition=replicas during template write so 0 Pods restart immediately.
	p.Steps = append(p.Steps, v.Step{
		ID: "statefulPatch",
		Action: v.Action{
			Type:      "statefulPatch",
			Name:      wlName,
			Container: app.Container,
			Image:     art.Image,
			Replicas:  new(replicas),
			Partition: new(replicas),
			ConfigMap: art.ConfigMap,
			Secret:    app.Secret,
		},
		OnFailure: "pause",
	})
	postPart := app.Hooks.Spec("postPartition")
	postPromote := app.Hooks.Spec("postPromote")
	decFail := decisionOnFailure(app, bootstrap)
	for i, part := range app.Partitions {
		p.Steps = append(p.Steps,
			v.Step{
				ID:        fmt.Sprintf("partition-%d", part),
				Action:    v.Action{Type: "statefulPartition", Name: wlName, Partition: new(part)},
				OnFailure: "pause",
			},
			v.Step{
				ID:        fmt.Sprintf("statefulReady-%d", part),
				Action:    v.Action{Type: "statefulReady", Name: wlName, Partition: new(part), Image: art.Image, Replicas: new(replicas)},
				OnFailure: "pause",
			},
		)
		if postPart != nil && (!bootstrap || postPart.RunOnBootstrap) {
			eff := EffectiveHook("postPartition", postPart)
			onFail := eff.OnFailure
			if onFail == "block" {
				onFail = "pause"
			}
			p.Steps = append(p.Steps, v.Step{
				ID:        PostPartitionHookStepID(part),
				Action:    v.Action{Type: "job", Template: eff.Template},
				Timeout:   eff.TimeoutSeconds,
				OnFailure: onFail,
			})
		}
		if i == len(app.Partitions)-1 && postPromote != nil && (!bootstrap || postPromote.RunOnBootstrap) {
			eff := EffectiveHook("postPromote", postPromote)
			onFail := eff.OnFailure
			if app.EffectiveDataCompatibility() == v.DataCompatibilityForwardOnly && onFail == "rollback" {
				onFail = "pause"
			}
			p.Steps = append(p.Steps, v.Step{
				ID:        HookStepID("postPromote"),
				Action:    v.Action{Type: "job", Template: eff.Template},
				Timeout:   eff.TimeoutSeconds,
				OnFailure: onFail,
			})
		}
		p.Steps = append(p.Steps, v.Step{
			ID:        fmt.Sprintf("reviewPartition-%d", part),
			Action:    v.Action{Type: "decision"},
			Timeout:   risk.DecisionTimeoutSeconds,
			OnFailure: decFail,
		})
	}
	return p, Plan(p)
}

// OperatorPlan builds the workflow Plan for an Operator-managed CustomResource upgrade.
func OperatorPlan(app v.Application, art v.Artifact, bootstrap bool) (p v.Plan, err error) {
	if err = validateOperatorApplication(app); err != nil {
		return p, err
	}
	if err = cmp.Or(check(
		rule{!validImageRef(art.Image), "invalid artifact image"},
		rule{len(art.Config) > 0 && (app.Workload.ManagedFields.ConfigPath == "" || v.Size(art.Config) > 8192), "invalid CustomResource config"},
	), ValidateCRFieldValues(*app.Workload.ManagedFields, art.Fields)); err != nil {
		return p, err
	}
	wl, risk, wlName := app.Workload, EffectiveRisk(app), app.WorkloadName()
	if hs := app.Hooks.Spec("preDeploy"); hs != nil && (!bootstrap || hs.RunOnBootstrap) {
		eff := EffectiveHook("preDeploy", hs)
		p.Steps = append(p.Steps, v.Step{
			ID:        HookStepID("preDeploy"),
			Action:    v.Action{Type: "job", Template: eff.Template},
			Timeout:   eff.TimeoutSeconds,
			OnFailure: "pause",
		})
	}
	mfCopy := *wl.ManagedFields
	mfCopy.Fields = slices.Clone(wl.ManagedFields.Fields)
	readyCopy := *wl.Readiness
	readyCopy.Conditions = slices.Clone(wl.Readiness.Conditions)
	p.Steps = append(p.Steps,
		v.Step{
			ID: "crPatch",
			Action: v.Action{
				Type:          "crPatch",
				Name:          wlName,
				APIVersion:    wl.APIVersion,
				ResourceKind:  wl.ResourceKind,
				Image:         art.Image,
				ManagedFields: &mfCopy,
				Data:          maps.Clone(art.Config),
				Fields:        cloneCRFields(art.Fields),
			},
			OnFailure: "pause",
		},
		v.Step{
			ID: "crReady",
			Action: v.Action{
				Type:         "crReady",
				Name:         wlName,
				APIVersion:   wl.APIVersion,
				ResourceKind: wl.ResourceKind,
				Image:        art.Image,
				Readiness:    &readyCopy,
			},
			OnFailure: "pause",
		},
	)
	if hs := app.Hooks.Spec("postPromote"); hs != nil && (!bootstrap || hs.RunOnBootstrap) {
		eff := EffectiveHook("postPromote", hs)
		onFail := eff.OnFailure
		if app.EffectiveDataCompatibility() == v.DataCompatibilityForwardOnly && onFail == "rollback" {
			onFail = "pause"
		}
		p.Steps = append(p.Steps, v.Step{
			ID:        HookStepID("postPromote"),
			Action:    v.Action{Type: "job", Template: eff.Template},
			Timeout:   eff.TimeoutSeconds,
			OnFailure: onFail,
		})
	}
	p.Steps = append(p.Steps, v.Step{
		ID:        "review100",
		Action:    v.Action{Type: "decision"},
		Timeout:   risk.DecisionTimeoutSeconds,
		OnFailure: decisionOnFailure(app, bootstrap),
	})
	return p, Plan(p)
}

// DaemonWavePlan builds the workflow Plan for an OnDelete wave-rolled DaemonSet.
func DaemonWavePlan(app v.Application, art v.Artifact, bootstrap, reuse bool) (p v.Plan, err error) {
	if err = validateDaemonSetApplication(app); err != nil {
		return p, err
	}
	if err = check(rule{!validImageRef(art.Image), "invalid artifact image"}); err != nil {
		return p, err
	}
	risk, wlName := EffectiveRisk(app), app.WorkloadName()
	if hs := app.Hooks.Spec("preDeploy"); hs != nil && (!bootstrap || hs.RunOnBootstrap) {
		eff := EffectiveHook("preDeploy", hs)
		p.Steps = append(p.Steps, v.Step{
			ID:        HookStepID("preDeploy"),
			Action:    v.Action{Type: "job", Template: eff.Template},
			Timeout:   eff.TimeoutSeconds,
			OnFailure: "pause",
		})
	}
	if art.ConfigMap != "" && !reuse {
		p.Steps = append(p.Steps, v.Step{
			ID:        "config",
			Action:    v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config},
			OnFailure: "pause",
		})
	}
	p.Steps = append(p.Steps, v.Step{
		ID: "daemonPatch",
		Action: v.Action{
			Type:      "daemonPatch",
			Name:      wlName,
			Container: app.Container,
			Image:     art.Image,
			ConfigMap: art.ConfigMap,
			Secret:    app.Secret,
		},
		OnFailure: "pause",
	})
	decFail := decisionOnFailure(app, bootstrap)
	postPromote := app.Hooks.Spec("postPromote")
	for i, w := range app.Waves {
		wc := w
		wc.NodeSelector = maps.Clone(w.NodeSelector)
		if wc.Name == "" {
			wc.Name = fmt.Sprintf("wave-%d", i+1)
		}
		p.Steps = append(p.Steps, v.Step{
			ID:        fmt.Sprintf("daemonWave-%d", i+1),
			Action:    v.Action{Type: "daemonWave", Name: wlName, Image: art.Image, Wave: &wc},
			OnFailure: "pause",
		})
		if i == len(app.Waves)-1 && postPromote != nil && (!bootstrap || postPromote.RunOnBootstrap) {
			eff := EffectiveHook("postPromote", postPromote)
			p.Steps = append(p.Steps, v.Step{
				ID:        HookStepID("postPromote"),
				Action:    v.Action{Type: "job", Template: eff.Template},
				Timeout:   eff.TimeoutSeconds,
				OnFailure: eff.OnFailure,
			})
		}
		p.Steps = append(p.Steps, v.Step{
			ID:        fmt.Sprintf("reviewWave-%d", i+1),
			Action:    v.Action{Type: "decision"},
			Timeout:   risk.DecisionTimeoutSeconds,
			OnFailure: decFail,
		})
	}
	return p, Plan(p)
}

// IsForwardOnly reports whether r is governed by forwardOnly data compatibility,
// which permanently forbids automatic rollback and allows only freezing.
func IsForwardOnly(r *v.Run) bool {
	if r == nil || r.Release == nil {
		return false
	}
	if r.Release.DataCompatibility == v.DataCompatibilityForwardOnly ||
		r.Release.RollbackScope == v.RollbackScopeFreezeOnlyDataIrreversible {
		return true
	}
	return r.Release.DataCompatibility == "" && (r.Release.WorkloadKind == v.WorkloadStatefulSet || r.Release.WorkloadKind == v.WorkloadCustomResource)
}

func statefulOrBundleRestoreOrder(r *v.Run) ([]string, bool) {
	var kind string
	if r.Bundle != nil {
		kind = "ManifestBundle"
	} else if r.Release != nil && r.Release.WorkloadKind != "" && r.Release.WorkloadKind != v.WorkloadDeployment {
		kind = r.Release.WorkloadKind
	}
	if kind == "" {
		for i := range r.Steps {
			a := &r.Steps[i]
			if a.UndoOf != "" || a.State != v.Succeeded || a.Change == nil {
				continue
			}
			switch a.Type {
			case "statefulPatch", "statefulPartition":
				kind = v.WorkloadStatefulSet
			case "crPatch":
				kind = v.WorkloadCustomResource
			case "daemonPatch", "daemonWave":
				kind = v.WorkloadDaemonSet
			case "bundleApply":
				kind = "ManifestBundle"
			}
			if kind != "" {
				break
			}
		}
	}
	if kind == "" {
		return nil, false
	}

	var preCfg, createdCfg, primary, waves []string
	var lastBundle string
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		// OnDelete Pods may already have been replaced before a dispatched
		// wave failed or was cancelled. Restoring the template alone leaves them running.
		partialWave := kind == v.WorkloadDaemonSet && a.Type == "daemonWave" && a.Sent && c.OneOf(a.State, v.Failed, v.Cancelled)
		if a.UndoOf != "" || a.Change == nil || a.State != v.Succeeded && !partialWave {
			continue
		}
		switch kind {
		case v.WorkloadStatefulSet:
			switch {
			case a.Type == "statefulPatch":
				primary = append(primary, a.ID)
			case a.Type == "statefulPartition":
				waves = append(waves, a.ID) // already in reverse chronological partition order
			case a.Change.Resource.Kind == "ConfigMap" && !a.Change.Created:
				preCfg = append(preCfg, a.ID)
			case a.Change.Resource.Kind == "ConfigMap" && a.Change.Created:
				createdCfg = append(createdCfg, a.ID)
			}
		case v.WorkloadCustomResource:
			if a.Type == "crPatch" {
				primary = append(primary, a.ID)
			}
		case v.WorkloadDaemonSet:
			switch {
			case a.Type == "daemonPatch":
				primary = append(primary, a.ID)
			case a.Type == "daemonWave":
				waves = append(waves, a.ID) // reverse order of affected waves
			case a.Change.Resource.Kind == "ConfigMap" && !a.Change.Created:
				preCfg = append(preCfg, a.ID)
			case a.Change.Resource.Kind == "ConfigMap" && a.Change.Created:
				createdCfg = append(createdCfg, a.ID)
			}
		case "ManifestBundle":
			if a.Type == "bundleApply" && lastBundle == "" {
				lastBundle = a.ID
			}
		}
	}

	if kind == "ManifestBundle" {
		if lastBundle == "" {
			return nil, true
		}
		return []string{lastBundle}, true
	}
	var out []string
	out = append(out, preCfg...)
	if kind == v.WorkloadStatefulSet {
		// Unwind statefulPartition changes in reverse order (p -> ... -> replicas) so
		// live partition matches statefulPatch.After before undoing statefulPatch (image -> v1, partition -> 0).
		out = append(out, waves...)
		out = append(out, primary...)
	} else {
		// DaemonSet restores template (daemonPatch) before rolling affected waves back;
		// CustomResource restores crPatch directly.
		out = append(out, primary...)
		out = append(out, waves...)
	}
	// Updating the template/spec only starts reconciliation. Keep the
	// candidate configuration until the restored workload is ready.
	if len(primary) > 0 && r.Release != nil && r.Release.Stable != nil {
		out = append(out, "readyStable:"+r.Release.Stable.Slot.Deployment)
	}
	out = append(out, createdCfg...)
	return out, true
}

func cloneCRFields(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, val := range in {
		switch m := val.(type) {
		case map[string]string:
			out[k] = maps.Clone(m)
		case map[string]any:
			out[k] = maps.Clone(m)
		default:
			out[k] = val
		}
	}
	return out
}
