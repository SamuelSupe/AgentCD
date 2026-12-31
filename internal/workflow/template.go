package workflow

import (
	"path"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
)

// Only public, canonical paths can appear in the reviewed declaration.
// Query strings, interpolation and alternate encodings aren't supported.
func templatePath(s string) bool {
	return matchBytes(s, 256, cSlash, cSlash|cAlnum|cDash|cDot|cUnd) && path.Clean(s) == s
}

func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a+"/", b+"/") || strings.HasPrefix(b+"/", a+"/")
}

// ValidateTemplatePolicy restricts declarations to fields safe to include in a review.
func ValidateTemplatePolicy(app v.Application) error {
	p := app.TemplateReconciliation
	if p == nil {
		return nil
	}
	if p.Telemetry != nil && len(p.ReadonlySecretMounts) > 0 {
		return Invalid("declare either readonlySecretMounts or legacy telemetry, not both")
	}
	mounts := p.EffectiveSecretMounts()
	if len(mounts) == 0 && p.StartupProbe == nil && p.ExecStartupProbe == nil && p.ReviewedDigest == "" {
		return Invalid("declare a reviewedDigest, readonlySecretMounts, startupProbe, execStartupProbe or telemetry mount for template reconciliation")
	}
	if len(mounts) > v.MaxReadonlySecretMounts {
		return Invalid("readonlySecretMounts may declare at most %d mounts", v.MaxReadonlySecretMounts)
	}
	if p.ReviewedDigest != "" {
		if !SHA256Digest(p.ReviewedDigest) {
			return Invalid("declare a reviewed sha256 digest for reviewedDigest")
		}
		if p.StartupProbe != nil || p.ExecStartupProbe != nil {
			return Invalid("reviewedDigest cannot be combined with startupProbe or execStartupProbe")
		}
	}
	if x := p.ExecStartupProbe; x != nil && (p.StartupProbe != nil || !SHA256Digest(x.Digest)) {
		return Invalid("declare a reviewed sha256 digest for execStartupProbe and omit the HTTP startupProbe")
	}
	if h := p.StartupProbe; h != nil {
		if !templatePath(h.Path) || !slices.ContainsFunc(app.EffectivePorts(), func(port v.PortSpec) bool { return h.Port == port.ContainerPort }) ||
			outRange(h.InitialDelaySeconds, 0, 86400) || outRange(h.PeriodSeconds, 0, 86400) || outRange(h.TimeoutSeconds, 0, 86400) || outRange(h.FailureThreshold, 0, 86400) {
			return Invalid("use a public HTTP startup probe path, a declared container port and valid timing values")
		}
	}
	seenVols := make(map[string]bool, len(mounts))
	seenSecrets := make(map[string]bool, len(mounts))
	seenPaths := make([]string, 0, len(mounts))
	for _, m := range mounts {
		if !Name(m.VolumeName) || !Subdomain(m.SecretName) || !templatePath(m.MountPath) || m.MountPath == "/" {
			return Invalid("use a named volume, Secret and canonical non-root mount path for read-only Secret mounts")
		}
		if m.DefaultMode != nil && !ValidSecretMountMode(*m.DefaultMode) {
			return Invalid("use a restrictive read-only Secret mount defaultMode between 0400 and 0644 without execute or group/other write bits")
		}
		if m.ItemsDigest != "" && !SHA256Digest(m.ItemsDigest) {
			return Invalid("declare a reviewed sha256 digest for Secret mount itemsDigest")
		}
		if seenVols[m.VolumeName] || seenSecrets[m.SecretName] {
			return Invalid("readonlySecretMounts must use distinct volumeName and secretName values")
		}
		for _, prev := range seenPaths {
			if pathsOverlap(m.MountPath, prev) {
				return Invalid("readonlySecretMounts must use non-overlapping mountPath values")
			}
		}
		seenVols[m.VolumeName] = true
		seenSecrets[m.SecretName] = true
		seenPaths = append(seenPaths, m.MountPath)
	}
	return nil
}
