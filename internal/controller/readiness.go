package controller

import (
	"context"
	"errors"
	"slices"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type configVerifier interface {
	VerifyConfig(context.Context, v.Target, v.VersionRef) string
}

func (e *Engine) RollbackReadiness(ctx context.Context, who string, t v.Target, version string) (v.Readiness, error) {
	a, err := e.application(ctx, who, t)
	if err != nil {
		return v.Readiness{}, err
	}
	if version != "" && !workflow.Version(version) {
		return v.Readiness{}, workflow.Invalid("invalid releaseVersion")
	}
	return e.checkArtifacts(ctx, a, version)
}

func (a application) artifact(version string) *v.Artifact {
	i := slices.IndexFunc(a.spec.Versions, func(x v.Artifact) bool { return x.Version == version })
	if i < 0 {
		return nil
	}
	return &a.spec.Versions[i]
}

// A live check never trusts the previous catalog row as a rollback plan.
// Inspect the original promotion and require both complete run snapshots.
func (e *Engine) checkArtifacts(ctx context.Context, a application, version string) (v.Readiness, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	t := a.spec.Target
	report := v.Readiness{RollbackScope: v.RollbackScope, RollbackLimits: a.limits, Target: t, Mode: a.spec.ArtifactPolicy.Mode, CheckedAt: e.now(), Generation: a.state.Generation, Ready: true, Checks: []v.ArtifactCheck{}}
	if report.Mode == "" {
		report.Mode = "manual"
	}
	inspected := map[string]string{}
	check := func(role string, ref v.VersionRef, art *v.Artifact) bool {
		x := v.ArtifactCheck{Role: role, Version: ref.Version, Image: ref.Image, SourceRunID: ref.RunID, ConfigMap: ref.ConfigMap, ConfigStatus: "NotRequired"}
		code, ok := inspected[ref.Image]
		if !ok {
			code = e.Registry.CheckImage(ctx, t, ref.Image)
			inspected[ref.Image] = code
		}
		x.ImageStatus = code
		if code == "" {
			x.ImageStatus = "Available"
		}
		if ref.ConfigMap != "" {
			switch d := e.Driver.(type) {
			case applicationDriver:
				if art != nil {
					ok, err := d.ReuseConfig(ctx, t, *art)
					switch {
					case err != nil:
						x.ConfigStatus = "CONFIG_CONFLICT"
					case ok:
						x.ConfigStatus = "Available"
					default:
						x.ConfigStatus = "CreateFromPlan"
					}
				} else if verifier, ok := e.Driver.(configVerifier); ok {
					x.ConfigStatus = verifier.VerifyConfig(ctx, t, ref)
				} else {
					x.ConfigStatus = "CONFIG_UNVERIFIED"
				}
			default:
				x.ConfigStatus = "CONFIG_UNVERIFIED"
			}
		}
		x.Ready = code == "" && (x.ConfigStatus == "NotRequired" || x.ConfigStatus == "Available" || x.ConfigStatus == "CreateFromPlan")
		report.Ready = report.Ready && x.Ready
		report.Checks = append(report.Checks, x)
		return x.Ready
	}
	if version != "" {
		art := a.artifact(version)
		if art == nil {
			return report, v.Err(404, "VERSION_NOT_FOUND", "unknown releaseVersion")
		}
		check("candidate", v.VersionRef{Version: art.Version, Image: art.Image, ConfigMap: art.ConfigMap}, art)
	}
	stable := a.state.Stable
	switch {
	case stable == nil:
		report.RollbackReason = "NO_STABLE_VERSION"
		if version == "" {
			report.Ready = false
		}
	default:
		check("stable", *stable, nil)
		source, err := e.runAt(ctx, t, stable.RunID)
		switch {
		case err != nil || source.Release == nil || v.Digest(source.Release.Candidate) != v.Digest(*stable):
			report.RollbackReason = "SOURCE_UNAVAILABLE"
			report.Ready = false
		case source.Release.Stable == nil:
			report.RollbackReason = "NO_PREVIOUS_VERSION"
		default:
			ref := *source.Release.Stable
			past, err := e.archivedRun(ctx, t, ref.RunID)
			artifacts := check("rollback", ref, nil)
			switch {
			case err != nil || past.Release == nil || v.Digest(past.Release.Candidate) != v.Digest(ref):
				report.RollbackReason = "ROLLBACK_EXPIRED"
				report.Ready = false
			case !source.Finished() || source.Restore != nil || source.Release.PromotedAt == nil || len(workflow.RestoreOrder(source)) == 0 || len(source.Blockers()) > 0:
				report.RollbackReason = "NO_EXECUTABLE_SNAPSHOT"
				report.Ready = false
			case !artifacts:
				report.RollbackReason = "ROLLBACK_ARTIFACT_UNAVAILABLE"
			default:
				report.RollbackReady = true
			}
		}
	}
	if a.state.RecoveryRun != "" || a.busy() {
		report.RollbackReady = false
		report.RollbackReason = "TARGET_BUSY"
		if a.state.RecoveryRun != "" {
			report.RollbackReason = "RECOVERY_REQUIRED"
		}
	}
	return report, nil
}

func readinessError(report v.Readiness) error {
	for _, x := range report.Checks {
		if x.ImageStatus != "Available" {
			return v.Err(409, x.ImageStatus, "%s image for %s is not verified", x.Role, x.Version)
		}
		if !x.Ready {
			return v.Err(409, x.ConfigStatus, "%s config for %s is not verified", x.Role, x.Version)
		}
	}
	if !report.Ready {
		return v.Err(409, "ROLLBACK_NOT_READY", "verify the rollback chain: %s", report.RollbackReason)
	}
	return nil
}

func (a application) proofKey(version string) string {
	return v.Digest([]any{a.appDigest(), a.artifact(version)})
}

// Probe before taking the scheduler lock. Only a short-lived server-created
// proof goes into the request. A replay of an applied command needs no probe.
func (e *Engine) artifactProof(ctx context.Context, who, name string, c v.Command) (*v.ArtifactProof, error) {
	in := c.Input
	if c.Kind != "release" && c.Kind != "repair" && c.Kind != "adopt" || in.Target == nil || validateCommand(c) != nil {
		return nil, nil
	}
	if _, err := e.DB.Get(ctx, store.Requests, name); !errors.Is(err, store.NotFound) {
		return nil, nil
	}
	t := *in.Target
	if workflow.Target(t) != nil {
		return nil, nil
	}
	spec, _, err := e.appSpec(ctx, t)
	if err != nil || spec.ArtifactPolicy.Mode != "enforce" {
		return nil, nil
	}
	if _, err = e.authorize(ctx, who, t, c.Kind); err != nil {
		return nil, err
	}
	a, err := e.application(ctx, who, t)
	if err != nil {
		return nil, err
	}
	if a.busy() {
		return nil, v.Err(409, "TARGET_BUSY", "application is busy")
	}
	if c.Kind == "release" {
		report, err := e.checkArtifacts(ctx, a, in.ReleaseVersion)
		if err != nil {
			return nil, err
		}
		if err = readinessError(report); err != nil {
			return nil, err
		}
	} else {
		// Never withhold a repair because a *different* version was lost.
		image := ""
		if c.Kind == "repair" && a.state.Stable != nil {
			image = a.state.Stable.Image
		}
		if c.Kind == "adopt" && a.artifact(in.ReleaseVersion) != nil {
			image = a.artifact(in.ReleaseVersion).Image
		}
		if image == "" {
			return nil, v.Err(409, "VERSION_UNAVAILABLE", "no matching version to verify")
		}
		probe, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if code := e.Registry.CheckImage(probe, t, image); code != "" {
			return nil, v.Err(409, code, "unable to verify the intended image")
		}
	}
	return &v.ArtifactProof{Key: a.proofKey(in.ReleaseVersion), CheckedAt: e.now()}, nil
}

func (e *Engine) checkProof(a application, req v.Request) error {
	if a.spec.ArtifactPolicy.Mode != "enforce" {
		return nil
	}
	p := req.ArtifactProof
	if p == nil || p.Key != a.proofKey(req.Command.Input.ReleaseVersion) {
		return v.Err(409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
	}
	return checkProofTime(p, e.now())
}

// Non-enforcing applications have no proof. For enforcing applications the
// key is checked against the live catalog before the expensive site checks.
func checkProofTime(p *v.ArtifactProof, now time.Time) error {
	if p != nil && (p.CheckedAt.After(now) || now.Sub(p.CheckedAt) > 30*time.Second) {
		return v.Err(409, "ARTIFACT_CHECK_STALE", "request a fresh preview and verify availability again")
	}
	return nil
}

// A slow registry cannot stretch the control loop or hold the admission lock.
// The head and declaration are compared again before publishing the check.
func (e *Engine) monitorReadiness(ctx context.Context, t v.Target) error {
	spec, digest, err := e.appSpec(ctx, t)
	if err != nil {
		return err
	}
	if spec.ArtifactPolicy.Mode == "" {
		return nil
	}
	a := application{spec: spec, digest: digest}
	if err = e.loadApplicationState(ctx, &a, store.TargetIndex{}); err != nil {
		return err
	}
	if a.state.Stable == nil || a.state.Mode != "active" || a.busy() {
		return nil
	}
	report, err := e.checkArtifacts(ctx, a, "")
	if err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err = e.stillLeader(ctx); err != nil {
		return err
	}
	row, s, err := e.target(ctx, t, false)
	if err != nil {
		return err
	}
	if s.Application == nil || v.Digest(*s.Application) != v.Digest(a.state) || !slices.Equal(s.RollbackLimits, a.limits) || s.Run != nil && !s.Run.Finished() {
		return nil
	}
	_, latest, err := e.appSpec(ctx, t)
	if err != nil || latest != a.digest {
		return err
	}
	old := s.Readiness
	s.Readiness = &report
	prior := s.Feed.Sequence
	if old == nil || old.Generation != report.Generation || old.RollbackReason != report.RollbackReason || old.Ready != report.Ready || v.Digest(old.Checks) != v.Digest(report.Checks) {
		status := "Unavailable"
		if report.RollbackReady && report.Ready {
			status = "Ready"
		} else if report.Ready {
			status = "NoPreviousVersion"
		}
		if err = e.emit(ctx, t, &s.Feed, v.DeliveryEvent{Type: "application.rollback_changed", RunID: a.state.Stable.RunID, Version: a.state.Stable.Version, Status: status, Code: report.RollbackReason}); err != nil {
			return err
		}
	}
	_, err = e.updateTarget(ctx, row, s, prior)
	return err
}
