package workflow

import (
	"path"
	"slices"

	v "agentcd/api/v1alpha1"
	c "agentcd/internal/contract"
)

// Only public, canonical paths can appear in the reviewed declaration.
// Query strings, interpolation and alternate encodings aren't supported.
func templatePath(s string) bool {
	return matchBytes(s, 256, cSlash, cSlash|cAlnum|cDash|cDot|cUnd) && path.Clean(s) == s
}

// ValidateTemplatePolicy restricts declarations to fields safe to include in a review.
func ValidateTemplatePolicy(app v.Application) error {
	p := app.TemplateReconciliation
	if p == nil {
		return nil
	}
	if p.Telemetry == nil && !p.HasStartupProbe() {
		return Invalid("declare a startup probe or telemetry mount for template reconciliation")
	}
	if d := p.ExecStartupProbeDigest; d != "" && (p.StartupProbe != nil || !c.IsHex64(d)) {
		return Invalid("use a single HTTP startupProbe or a lowercase SHA-256 execStartupProbeDigest")
	}
	if h := p.StartupProbe; h != nil {
		if !templatePath(h.Path) || !slices.ContainsFunc(app.EffectivePorts(), func(port v.PortSpec) bool { return h.Port == port.ContainerPort }) ||
			outRange(h.InitialDelaySeconds, 0, 86400) || outRange(h.PeriodSeconds, 0, 86400) || outRange(h.TimeoutSeconds, 0, 86400) || outRange(h.FailureThreshold, 0, 86400) {
			return Invalid("use a public HTTP startup probe path, a declared container port and valid timing values")
		}
	}
	if m := p.Telemetry; m != nil {
		if !Name(m.VolumeName) || !Subdomain(m.SecretName) || !templatePath(m.MountPath) || m.MountPath == "/" {
			return Invalid("use a named telemetry volume, Secret and canonical non-root mount path")
		}
	}
	return nil
}
