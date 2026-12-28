package workflow

import (
	"regexp"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
)

var versionID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)

func Version(s string) bool { return versionID.MatchString(s) }

// Freeze defaults before preview, so discovery and the submitted release
// agree on timeout actions even if the operator later edits the application.
func EffectiveRisk(app v.Application) v.RiskPolicy {
	r := app.Risk
	if r.DecisionTimeoutSeconds == 0 {
		r.DecisionTimeoutSeconds = 300
	}
	if r.OnDecisionTimeout == "" {
		r.OnDecisionTimeout = r.OnBreach
	}
	return r
}

func Application(app v.Application) error {
	a := app.Approval
	if !slices.Contains([]string{"", "autonomous", "evidence", "independent", "dual"}, a.Mode) || a.TTLSeconds != 0 && (a.TTLSeconds < 30 || a.TTLSeconds > 86400) {
		return Invalid("invalid approval mode or ttlSeconds")
	}
	if a.StartUTC != "" || a.EndUTC != "" || a.Mode == "dual" {
		for _, s := range []string{a.StartUTC, a.EndUTC} {
			if _, err := time.Parse("15:04", s); err != nil || len(s) != 5 || a.StartUTC == a.EndUTC {
				return Invalid("use distinct daily approval window bounds in UTC HH:MM")
			}
		}
	}
	p := app.ArtifactPolicy
	if p.Mode != "" && p.Mode != "monitor" && p.Mode != "enforce" || p.IntervalSeconds != 0 && (p.Mode == "" || p.IntervalSeconds < 5 || p.IntervalSeconds > 86400) {
		return Invalid("artifactPolicy requires monitor or enforce and an optional 5..86400 second check interval")
	}
	if err := Maintenance(app); err != nil {
		return err
	}
	if Target(app.Target) != nil || !Name(app.Container) || !Name(app.Service) || !Name(app.PreviewService) || app.Service == app.PreviewService || app.Port < 1 || app.Port > 65535 || app.PublicPort() < 1 || app.PublicPort() > 65535 {
		return Invalid("invalid target, container, Service names or port")
	}
	if len(app.Slots) != 2 || app.Slots[0].Deployment == app.Slots[1].Deployment || app.Slots[0].Track == app.Slots[1].Track {
		return Invalid("exactly two distinct Deployment and track pairs are required")
	}
	for _, s := range app.Slots {
		if !Name(s.Deployment) || !Name(s.Track) {
			return Invalid("invalid application slot")
		}
	}
	if app.MinReady < 1 || app.DrainSeconds < 1 || app.DrainSeconds > 240 {
		return Invalid("require positive readiness and 1..240 seconds drain grace")
	}
	if err := validateStrategy(app); err != nil {
		return err
	}
	r := EffectiveRisk(app)
	if r.DecisionTimeoutSeconds < 1 || r.DecisionTimeoutSeconds > 86400 {
		return Invalid("decisionTimeoutSeconds must be in 1..86400")
	}
	if r.OnDecisionTimeout != "rollback" && r.OnDecisionTimeout != "pause" {
		return Invalid("onDecisionTimeout must be rollback or pause")
	}
	if (r.OnBreach != "rollback" && r.OnBreach != "pause") || r.MaxStepPercent < 1 || r.MaxStepPercent > 100 || r.MaxReplicas < 1 || r.MaxReplicas > 10000 || r.MaxScaleDelta < 0 || r.MaxScaleDelta > 10000 || r.MaxChangedResources < 1 || r.MaxChangedResources > v.MaxSteps {
		return Invalid("invalid application risk limits")
	}
	if s := app.ArtifactSource; s != nil {
		if err := ValidateSource(app, s); err != nil {
			return err
		}
	}
	if (len(app.Versions) == 0 && app.ArtifactSource == nil) || len(app.Versions) > 2*MaxVersions {
		return Invalid("supply authorized versions or an artifact source within the catalog limits")
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		if !Version(art.Version) || versions[art.Version] || art.Replicas < app.MinReady {
			return Invalid("invalid or duplicate artifact %q", art.Version)
		}
		if p.Mode == "enforce" {
			repo, digest, _ := strings.Cut(art.Image, "@")
			if !Repository(repo) || !SHA256Digest(digest) {
				return Invalid("enforce requires repository@sha256 pins for every version")
			}
		}
		versions[art.Version] = true
		if err := Action(deployVersion(app, app.Slots[0], art)); err != nil {
			return err
		}
		if art.ConfigMap != "" || len(art.Config) > 0 {
			if configs[art.ConfigMap] {
				return Invalid("use a distinct immutable ConfigMap per version")
			}
			configs[art.ConfigMap] = true
			if err := Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}); err != nil {
				return err
			}
		}
		if (art.ConfigMap == "") != (app.Versions[0].ConfigMap == "") {
			return Invalid("use versioned configuration for all artifacts or for none")
		}
	}
	return nil
}

func Topology(app v.Application) string {
	return v.Digest([]any{app.Target, app.Strategy, app.Slots, app.Service, app.PreviewService, app.Container, app.Port, app.PublicPort(), app.Route, app.Secret, configured(app)})
}
