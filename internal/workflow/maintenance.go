package workflow

import v "agentcd/api/v1alpha1"

func EffectiveRetention(p v.Retention) v.Retention {
	if p.KeepVersions == 0 {
		p.KeepVersions = 256
	}
	if p.WarnPercent == 0 {
		p.WarnPercent = 80
	}
	if p.KeepRuns == 0 {
		p.KeepRuns = 50
	}
	if p.HistoryDays == 0 {
		p.HistoryDays = 30
	}
	if p.ArchiveDays == 0 {
		p.ArchiveDays = max(365, p.HistoryDays)
	}
	return p
}

func EffectivePatrol(p v.PatrolPolicy) v.PatrolPolicy {
	if p.Mode == "" {
		p.Mode = "notify"
	}
	if p.IntervalSeconds == 0 {
		p.IntervalSeconds = 60
	}
	if p.GraceSeconds == 0 {
		p.GraceSeconds = 120
	}
	return p
}

func Maintenance(app v.Application) error {
	r := EffectiveRetention(app.Retention)
	if r.KeepVersions < 1 || r.KeepVersions > MaxVersions || r.VersionDays < 0 || r.VersionDays > 3650 || r.WarnPercent < 1 || r.WarnPercent > 100 ||
		r.KeepRuns < 1 || r.KeepRuns > 10000 || r.HistoryDays < 1 || r.HistoryDays > 3650 || r.ArchiveDays < r.HistoryDays || r.ArchiveDays > 3650 {
		return Invalid("invalid retention limits or archiveDays shorter than historyDays")
	}
	p := EffectivePatrol(app.Patrol)
	switch p.Mode {
	case "ignore", "notify", "approval", "auto":
	default:
		return Invalid("patrol mode must be ignore, notify, approval or auto")
	}
	if p.IntervalSeconds < 5 || p.IntervalSeconds > 86400 || p.GraceSeconds < 5 || p.GraceSeconds > 86400 {
		return Invalid("patrol interval and grace must be in 5..86400 seconds")
	}
	return nil
}

// StableActions is the complete allowlist for a repair. It contains no
// deletion, creation, promotion or arbitrary Agent-supplied patch.
func StableActions(app v.Application, ref v.VersionRef) []v.Action {
	dep := deployVersion(app, ref.Slot, v.Artifact{Image: ref.Image, Replicas: ref.Replicas, ConfigMap: ref.ConfigMap})
	actions := []v.Action{dep, {Type: "service", Name: app.Service, Track: ref.Slot.Track, Port: app.PublicPort(), TargetPort: app.Port}}
	if app.Route != nil {
		actions = append(actions, officialRoute(app))
	}
	return actions
}
