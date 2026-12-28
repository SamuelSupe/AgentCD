// Package workflow contains pure scheduling and transition rules.
package workflow

import (
	"cmp"
	"fmt"
	"math/bits"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
)

const (
	MaxParallel, MaxAttemptHistory, MaxVersions                           = 8, v.MaxAttempts + 32, 1024
	fName, fImage, fReplicas, fPort, fTrack                               = uint32(1 << 4), uint32(1 << 6), uint32(1 << 7), uint32(1 << 8), uint32(1 << 10)
	cLow, cUp, cDig, cHex, cDash, cDot, cUnd, cSlash, cColon, cAt, cPrint = uint16(1 << 0), uint16(1 << 1), uint16(1 << 2), uint16(1 << 3), uint16(1 << 4), uint16(1 << 5), uint16(1 << 6), uint16(1 << 7), uint16(1 << 8), uint16(1 << 9), uint16(1 << 10)
	cLoAn, cAlpha, cAlnum                                                 = cLow | cDig, cLow | cUp, cLow | cUp | cDig
)

type (
	rule struct {
		bad bool
		msg string
	}
	ArtifactTemplate struct {
		source *v.ArtifactSource
		filter *regexp.Regexp
	}
)

var (
	ascii         [256]uint16
	tagCache      sync.Map
	tagCount      atomic.Int32
	fieldNames    = strings.Fields("traffic minReady drainSeconds sourceRunId name container image replicas port targetPort track configMap secret data host path service class seconds template")
	actionAllowed = map[string]uint32{}
)

func init() {
	for c := ' '; c <= '~'; c++ {
		ascii[c] = cPrint | pick(c >= 'a' && c <= 'z', cLow, 0) | pick(c >= 'A' && c <= 'Z', cUp, 0) | pick(c >= '0' && c <= '9', cDig|cHex, 0) | pick(c >= 'a' && c <= 'f', cHex, 0)
	}
	for i, c := range []byte("-._/:@") {
		ascii[c] |= 1 << (4 + i)
	}
	for kind, spec := range v.Actions {
		actionAllowed[kind] = 0
		for _, f := range strings.Fields(spec.Required + " " + spec.Optional) {
			actionAllowed[kind] |= 1 << slices.Index(fieldNames, f)
		}
	}
}
func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func Invalid(format string, args ...any) *v.Error { return v.Err(422, "INVALID_PLAN", format, args...) }
func outRange(n, lo, hi int) bool                 { return n < lo || n > hi }
func check(rules ...rule) error {
	for _, r := range rules {
		if r.bad {
			return Invalid("%s", r.msg)
		}
	}
	return nil
}
func matchBytes(s string, maxLen int, first, rest uint16) bool {
	ok := len(s) > 0 && len(s) <= maxLen && ascii[s[0]]&first != 0
	for i := 1; ok && i < len(s); i++ {
		ok = ascii[s[i]]&rest != 0
	}
	return ok
}
func isDNS(s string, maxLen int, dots bool) bool {
	ok := len(s) > 0 && len(s) <= maxLen && ascii[s[0]]&cLoAn != 0 && ascii[s[len(s)-1]]&cLoAn != 0
	for i := 1; ok && i < len(s)-1; i++ {
		c := s[i]
		ok = c == '.' && dots && s[i-1] != '.' && s[i-1] != '-' && s[i+1] != '-' || ascii[c]&(cLoAn|cDash) != 0
	}
	return ok
}
func Name(s string) bool { return isDNS(s, 63, false) }
func Target(t v.Target) error {
	return check(rule{!Name(t.Namespace) || !Name(t.App), "namespace and app must be DNS labels"})
}
func Version(s string) bool { return matchBytes(s, 63, cAlnum, cAlnum|cUnd|cDot|cDash) }
func SHA256Digest(s string) bool {
	return len(s) == 71 && strings.HasPrefix(s, "sha256:") && matchBytes(s[7:], 64, cHex, cHex)
}
func Repository(s string) bool {
	host, name, ok := strings.Cut(s, "/")
	ok = ok && len(s) <= 255 && len(name) > 0 && ascii[name[0]]&cLoAn != 0 && ascii[name[len(name)-1]]&cLoAn != 0
	for i := 1; ok && i < len(name)-1; i++ {
		c := name[i]
		ok = ascii[c]&(cLoAn|cSlash|cDot|cUnd|cDash) != 0 && (ascii[c]&cLoAn != 0 || ascii[name[i-1]]&cLoAn != 0 || c == name[i-1] && (c == '-' || c == '_' && (i <= 1 || name[i-2] != '_')))
	}
	hostname, port, hasPort := strings.Cut(host, ":")
	n, err := strconv.ParseUint(pick(hasPort, port, "1"), 10, 16)
	return ok && isDNS(hostname, 253, true) && (hasPort && err == nil && n > 0 && port[0] != '0' || !hasPort && (strings.Contains(hostname, ".") || hostname == "localhost"))
}
func TagFilter(pattern string) (*regexp.Regexp, error) {
	if outRange(len(pattern), 1, 256) {
		return nil, Invalid("tagPattern must have 1..256 bytes")
	} else if re, ok := tagCache.Load(pattern); ok {
		return re.(*regexp.Regexp), nil
	} else if re, err := regexp.Compile("^(?:" + pattern + ")$"); err != nil {
		return nil, Invalid("invalid artifact tagPattern")
	} else {
		if tagCount.Add(1)&255 == 0 {
			tagCache.Clear()
		}
		tagCache.Store(pattern, re)
		return re, nil
	}
}
func Action(a v.Action) error {
	allowed, ok := actionAllowed[a.Type]
	if !ok {
		return Invalid("unsupported action %q", a.Type)
	}
	var present uint32
	for i, set := range [...]bool{a.Traffic != nil, a.MinReady != 0, a.DrainSeconds != 0, a.SourceRunID != "", a.Name != "", a.Container != "", a.Image != "", a.Replicas != nil, a.Port != 0, a.TargetPort != 0, a.Track != "", a.ConfigMap != "", a.Secret != "", len(a.Data) > 0, a.Host != "", a.Path != "", a.Service != "", a.Class != "", a.Seconds != 0, a.Template != ""} {
		present |= pick(set, uint32(1)<<i, 0)
	}
	if bad := present &^ allowed; bad != 0 {
		return Invalid("%s does not accept %s", a.Type, fieldNames[bits.TrailingZeros32(bad)])
	}
	badCfg := a.Type == "config" && (len(a.Data) == 0 || v.Size(a.Data) > 8192)
	for k := range pick(a.Type == "config" && !badCfg, a.Data, nil) {
		badCfg = badCfg || k == "." || k == ".." || !matchBytes(k, 253, cAlnum|cDash|cUnd|cDot, cAlnum|cDash|cUnd|cDot)
	}
	tr := a.Traffic
	return check(
		rule{badCfg, "invalid config data or key"},
		rule{allowed&fName != 0 && !Name(a.Name) || a.Container != "" && !Name(a.Container) || a.ConfigMap != "" && !Name(a.ConfigMap) || a.Secret != "" && !Name(a.Secret) || a.Class != "" && !Name(a.Class), "invalid resource, reference or container name"},
		rule{allowed&fImage != 0 && !matchBytes(a.Image, 512, cAlnum, cAlnum|cUnd|cDot|cSlash|cColon|cAt|cDash) || allowed&fTrack != 0 && !Name(a.Track), "image or track is required"},
		rule{outRange(a.TargetPort, 0, 65535) || allowed&fPort != 0 && outRange(a.Port, 1, 65535) || allowed&fReplicas != 0 && (a.Replicas == nil || outRange(*a.Replicas, 0, 10000)) || outRange(a.MinReady, 0, 10000) || outRange(a.DrainSeconds, 0, 240), "invalid port, replicas, minReady or drainSeconds"},
		rule{a.Type == "traffic" && (tr == nil || tr.Percent == nil || outRange(*tr.Percent, 0, 100) || !Name(tr.Gateway) || !Name(tr.StableService) || !Name(tr.CandidateService) || tr.StableService == tr.CandidateService || !isDNS(a.Host, 253, true) || len(a.Path) > 512 || !strings.HasPrefix(a.Path, "/") || strings.ContainsAny(a.Path, "?# \r\n") || strings.Contains(a.Path, "//") || tr.Header != nil && (!matchBytes(tr.Header.Name, 63, cAlpha, cAlnum|cDash) || !matchBytes(tr.Header.Value, 128, cPrint, cPrint) || strings.TrimSpace(tr.Header.Value) != tr.Header.Value || slices.Contains([]string{"host", "authorization", "cookie", "proxy-authorization"}, strings.ToLower(tr.Header.Name)))), "invalid traffic route or header"},
		rule{a.Type == "drain" && (outRange(a.Seconds, 1, 240) || a.Track != "stable" && a.Track != "candidate") || a.Type == "wait" && outRange(a.Seconds, 1, 86400), "invalid wait or drain duration/track"},
		rule{a.Type == "configure" && a.ConfigMap == "" && a.Secret == "" || a.Type == "job" && !Name(a.Template), "missing configure reference or job template"},
		rule{a.Type == "ingress" && (!Name(a.Service) || !isDNS(a.Host, 253, true) || !strings.HasPrefix(a.Path, "/") || len(a.Path) > 512), "invalid service, host or path"},
	)
}
func Needs(plan v.Plan, i int) []string {
	if plan.Steps[i].Needs == nil && i > 0 {
		return []string{plan.Steps[i-1].ID}
	}
	return plan.Steps[i].Needs
}
func Index(p v.Plan, id string) int {
	return slices.IndexFunc(p.Steps, func(s v.Step) bool { return s.ID == id })
}
func Plan(plan v.Plan) error {
	if err := check(rule{plan.Protect != nil && (!Name(plan.Protect.Service) || outRange(plan.Protect.MinReady, 1, 10000)), "protect requires a Service name and minReady in 1..10000"}, rule{v.Size(plan) > v.MaxPlan || outRange(len(plan.Steps), 1, v.MaxSteps), "plan size or step count out of range"}); err != nil {
		return err
	}
	seen, total := map[string]bool{}, 0
	for i, s := range plan.Steps {
		deps, okDeps, dup := map[string]bool{}, true, seen[s.ID]
		for _, d := range Needs(plan, i) {
			okDeps, deps[d] = okDeps && seen[d] && !deps[d], true
		}
		seen[s.ID], total = true, total+1+s.Retries
		if err := cmp.Or(check(
			rule{dup || !matchBytes(s.ID, 48, cAlpha, cAlnum|cUnd|cDash) || !okDeps, "invalid step ID or dependencies"},
			rule{outRange(s.Retries, 0, v.MaxRetries) || outRange(s.Backoff, 0, 3600) || outRange(s.Timeout, 0, 86400) || !slices.Contains([]string{"", "stop", "pause", "rollback"}, s.OnFailure) || s.Action.SourceRunID != "" || len(s.RetryOn) > 0 && s.Retries == 0 || s.Action.Type == "rollback" && i != len(plan.Steps)-1 || slices.ContainsFunc(s.RetryOn, func(c string) bool {
				return !slices.Contains([]string{"NOT_FOUND", "TIMEOUT", "EXECUTOR_UNAVAILABLE", "JOB_FAILED"}, c)
			}), "invalid step configuration"},
		), Action(s.Action)); err != nil {
			return Invalid("step %s: %s", s.ID, err)
		}
	}
	return check(rule{total > v.MaxAttempts, fmt.Sprintf("plan permits %d attempts, limit is %d", total, v.MaxAttempts)})
}
func CheckResume(r *v.Run, pos *v.Position) error {
	if pos == nil || pos.Iteration != 1 {
		return Invalid("resumeAt must identify a valid step and iteration")
	} else if pos.StepID == "$end" {
		return check(rule{slices.ContainsFunc(r.Plan.Steps, func(s v.Step) bool { return !Done(Latest(r, s.ID)) }), "cannot finish with remaining steps"})
	}
	i, a := Index(r.Plan, pos.StepID), Latest(r, pos.StepID)
	return check(
		rule{i < 0, "resumeAt must identify a valid step and iteration"},
		rule{i >= 0 && slices.ContainsFunc(Needs(r.Plan, i), func(id string) bool { return Index(r.Plan, id) < 0 || !Done(Latest(r, id)) }), "resumeAt has unmet dependencies"},
		rule{a != nil && (!(a.State == v.Waiting || a.State == v.Ready || a.RetryAt != nil || a.State == v.Failed && a.Evidence != "" && a.OnFailure != "pause") || a.Iteration != pos.Iteration), "resume position is already executed or unreachable"},
	)
}
func EffectiveRisk(app v.Application) v.RiskPolicy {
	r := app.Risk
	r.DecisionTimeoutSeconds, r.OnDecisionTimeout = cmp.Or(r.DecisionTimeoutSeconds, 300), cmp.Or(r.OnDecisionTimeout, r.OnBreach)
	return r
}
func EffectiveRetention(p v.Retention) v.Retention {
	p.KeepVersions, p.WarnPercent, p.KeepRuns, p.HistoryDays = cmp.Or(p.KeepVersions, 256), cmp.Or(p.WarnPercent, 80), cmp.Or(p.KeepRuns, 50), cmp.Or(p.HistoryDays, 30)
	p.ArchiveDays = cmp.Or(p.ArchiveDays, max(365, p.HistoryDays))
	return p
}
func EffectivePatrol(p v.PatrolPolicy) v.PatrolPolicy {
	p.Mode, p.IntervalSeconds, p.GraceSeconds = cmp.Or(p.Mode, "notify"), cmp.Or(p.IntervalSeconds, 60), cmp.Or(p.GraceSeconds, 120)
	return p
}
func Maintenance(app v.Application) error {
	r, p := EffectiveRetention(app.Retention), EffectivePatrol(app.Patrol)
	return check(rule{outRange(r.KeepVersions, 1, MaxVersions) || outRange(r.VersionDays, 0, 3650) || outRange(r.WarnPercent, 1, 100) || outRange(r.KeepRuns, 1, 10000) || outRange(r.HistoryDays, 1, 3650) || outRange(r.ArchiveDays, r.HistoryDays, 3650) || !slices.Contains([]string{"ignore", "notify", "approval", "auto"}, p.Mode) || outRange(p.IntervalSeconds, 5, 86400) || outRange(p.GraceSeconds, 5, 86400), "invalid retention or patrol policy"})
}
func configured(app v.Application) bool {
	return len(app.Versions) > 0 && app.Versions[0].ConfigMap != "" || len(app.Versions) == 0 && app.ArtifactSource != nil && app.ArtifactSource.ConfigMap != ""
}
func ValidateSource(app v.Application, s *v.ArtifactSource) error {
	if s == nil {
		return nil
	} else if _, reErr := TagFilter(s.TagPattern); reErr != nil {
		return reErr
	} else if err := check(rule{!Repository(s.Repository) || outRange(s.Replicas, app.MinReady, app.Risk.MaxReplicas) || configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}"), "invalid artifactSource"}); err != nil || s.ConfigMap == "" {
		return err
	}
	return Action(v.Action{Type: "config", Name: strings.ReplaceAll(s.ConfigMap, "{version}", "v1"), Data: s.Config})
}
func Template(s *v.ArtifactSource) (ArtifactTemplate, error) {
	if s == nil {
		return ArtifactTemplate{}, v.Err(409, "NO_ARTIFACT_SOURCE", "configure artifactSource on the application")
	}
	re, err := TagFilter(s.TagPattern)
	return ArtifactTemplate{s, re}, err
}
func (t ArtifactTemplate) Expand(version, digest string) (v.Artifact, error) {
	if s := t.source; s == nil || t.filter == nil || !Version(version) || !t.filter.MatchString(version) || !SHA256Digest(digest) {
		return v.Artifact{}, v.Err(422, "ARTIFACT_REJECTED", "version must match tagPattern and have a SHA-256 digest")
	} else {
		art := v.Artifact{Version: version, Image: s.Repository + "@" + digest, Replicas: s.Replicas, ConfigMap: strings.ReplaceAll(s.ConfigMap, "{version}", version)}
		if s.Config != nil {
			art.Config = make(map[string]string, len(s.Config))
			for k, val := range s.Config {
				art.Config[k] = strings.ReplaceAll(val, "{version}", version)
			}
		}
		if art.ConfigMap != "" {
			return art, Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
		}
		return art, nil
	}
}
func validateStrategy(app v.Application) error {
	if app.Strategy != "canary" {
		return check(rule{app.Strategy != "blueGreen" || app.Route != nil || len(app.Percentages) > 0, "choose blueGreen with a Service or canary with an HTTPRoute"})
	}
	ok := app.Route != nil && !outRange(len(app.Percentages), 1, 7) && app.Percentages[len(app.Percentages)-1] == 100
	for i, w := range app.Percentages {
		ok = ok && w > 0 && w <= 100 && (i == 0 || w > app.Percentages[i-1])
	}
	if !ok {
		return Invalid("canary requires a Gateway route and 1..7 increasing stages ending at 100")
	}
	return Action(officialRoute(app))
}
func Application(app v.Application) error {
	a, p, r := app.Approval, app.ArtifactPolicy, EffectiveRisk(app)
	badWin := (a.StartUTC != "" || a.EndUTC != "" || a.Mode == "dual") && (a.StartUTC == a.EndUTC || slices.ContainsFunc([]string{a.StartUTC, a.EndUTC}, func(s string) bool {
		_, err := time.Parse("15:04", s)
		return err != nil || len(s) != 5
	}))
	if err := cmp.Or(check(
		rule{!slices.Contains([]string{"", "autonomous", "evidence", "independent", "dual"}, a.Mode) || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400) || badWin || p.Mode != "" && p.Mode != "monitor" && p.Mode != "enforce" || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "invalid approval or artifactPolicy"},
		rule{Target(app.Target) != nil || !Name(app.Container) || !Name(app.Service) || !Name(app.PreviewService) || app.Service == app.PreviewService || outRange(app.Port, 1, 65535) || outRange(app.PublicPort(), 1, 65535) || len(app.Slots) != 2 || app.Slots[0].Deployment == app.Slots[1].Deployment || app.Slots[0].Track == app.Slots[1].Track || !Name(app.Slots[0].Deployment) || !Name(app.Slots[0].Track) || !Name(app.Slots[1].Deployment) || !Name(app.Slots[1].Track), "invalid target, container, Service, port or slots"},
		rule{app.MinReady < 1 || outRange(app.DrainSeconds, 1, 240) || outRange(r.DecisionTimeoutSeconds, 1, 86400) || r.OnDecisionTimeout != "rollback" && r.OnDecisionTimeout != "pause" || r.OnBreach != "rollback" && r.OnBreach != "pause" || outRange(r.MaxStepPercent, 1, 100) || outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || outRange(r.MaxChangedResources, 1, v.MaxSteps) || len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid readiness, drain, risk limits or version catalog"},
	), Maintenance(app), validateStrategy(app), ValidateSource(app, app.ArtifactSource)); err != nil {
		return err
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		hasCfg := art.ConfigMap != "" || len(art.Config) > 0
		if err := cmp.Or(check(
			rule{!Version(art.Version) || versions[art.Version] || art.Replicas < app.MinReady || p.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)) || (art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
			rule{hasCfg && configs[art.ConfigMap], "use a distinct immutable ConfigMap per version"},
		), Action(deployVersion(app, app.Slots[0], art)), pick(hasCfg, Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}), nil)); err != nil {
			return err
		}
		versions[art.Version], configs[art.ConfigMap] = true, hasCfg
	}
	return nil
}
func Topology(app v.Application) string {
	return v.Digest([]any{app.Target, app.Strategy, app.Slots, app.Service, app.PreviewService, app.Container, app.Port, app.PublicPort(), app.Route, app.Secret, configured(app)})
}
func deployVersion(app v.Application, slot v.Slot, art v.Artifact) v.Action {
	return v.Action{Type: "deploy", Name: slot.Deployment, Container: app.Container, Track: slot.Track, Port: app.Port, Image: art.Image, Replicas: &art.Replicas, ConfigMap: art.ConfigMap, Secret: app.Secret}
}
func officialRoute(app v.Application) v.Action {
	zero := 0
	return v.Action{Type: "traffic", Name: app.Route.Name, Host: app.Route.Host, Path: app.Route.Path, Port: app.PublicPort(), MinReady: app.MinReady, Traffic: &v.Traffic{StableService: app.Service, CandidateService: app.PreviewService, Gateway: app.Route.Gateway, Percent: &zero}}
}
func StableActions(app v.Application, ref v.VersionRef) []v.Action {
	actions := []v.Action{deployVersion(app, ref.Slot, v.Artifact{Image: ref.Image, Replicas: ref.Replicas, ConfigMap: ref.ConfigMap}), {Type: "service", Name: app.Service, Track: ref.Slot.Track, Port: app.PublicPort(), TargetPort: app.Port}}
	if app.Route != nil {
		actions = append(actions, officialRoute(app))
	}
	return actions
}
func ApplicationPlan(app v.Application, art v.Artifact, slot v.Slot, bootstrap, reuse bool) (p v.Plan, err error) {
	if err = cmp.Or(validateStrategy(app), check(rule{art.Replicas < app.MinReady, "candidate replicas are below minReady"})); err != nil {
		return p, err
	}
	risk := EffectiveRisk(app)
	add := func(ok bool, id string, a v.Action) {
		if ok {
			p.Steps = append(p.Steps, v.Step{ID: id, Action: a, OnFailure: pick(!bootstrap && a.Type == "decision", "", "pause"), Timeout: pick(a.Type == "decision", risk.DecisionTimeoutSeconds, pick(a.Type == "drain", a.Seconds+30, 0))})
		}
	}
	addSvc := func(id, epID, name string, drain bool) {
		add(true, id, v.Action{Type: "service", Name: name, Port: app.PublicPort(), TargetPort: pick(app.PublicPort() != app.Port, app.Port, 0), Track: slot.Track, MinReady: app.MinReady, DrainSeconds: pick(drain, app.DrainSeconds, 0)})
		add(true, epID, v.Action{Type: "endpoints", Name: name, MinReady: app.MinReady})
	}
	addRoute := func(id, accID string, w int, drain bool) {
		rt := officialRoute(app)
		rt.Traffic.Percent, rt.DrainSeconds = &w, pick(drain, app.DrainSeconds, 0)
		add(true, id, rt)
		add(true, accID, v.Action{Type: "routeReady", Name: app.Route.Name})
	}
	add(art.ConfigMap != "" && !reuse, "config", v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
	add(true, "candidate", deployVersion(app, slot, art))
	add(true, "ready", v.Action{Type: "ready", Name: slot.Deployment})
	if !bootstrap {
		p.Protect = &v.Availability{Service: app.Service, MinReady: app.MinReady}
		addSvc("previewService", "backends", app.PreviewService, false)
	}
	if !bootstrap && app.Strategy == "canary" {
		for _, w := range app.Percentages {
			suf := strconv.Itoa(w)
			addRoute("traffic"+suf, "accepted"+suf, w, true)
			add(true, "review"+suf, v.Action{Type: "decision"})
		}
		addSvc("promote", "promotedBackends", app.Service, false)
		addRoute("officialRoute", "officialAccepted", 0, true)
	} else {
		addSvc("switch", "routed", app.Service, !bootstrap)
		if bootstrap && app.Route != nil {
			addRoute("officialRoute", "accepted", 0, false)
		}
		add(true, "review100", v.Action{Type: "decision"})
	}
	add(!bootstrap, "drain", v.Action{Type: "drain", Track: "stable", Seconds: app.DrainSeconds})
	return p, Plan(p)
}
func Latest(r *v.Run, step string) *v.Attempt {
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; !a.Manual && a.UndoOf == "" && a.StepID == step {
			return a
		}
	}
	return nil
}
func Done(a *v.Attempt) bool { return a != nil && a.State == v.Succeeded }
func stepDeadline(step v.Step, now time.Time) *time.Time {
	if t := cmp.Or(step.Timeout, pick(step.Action.Type == "decision" || step.Action.Type == "wait", 0, pick(step.Action.Type == "drain", step.Action.Seconds+30, pick(step.Action.Type == "job" || step.Action.Type == "ready" || step.Action.Type == "routeReady" || step.Action.Type == "endpoints", 300, 30)))); t > 0 {
		d := now.Add(time.Duration(t) * time.Second)
		return &d
	}
	return nil
}
func Start(r *v.Run, step v.Step, it, number, rev int, actor string, now time.Time) v.Attempt {
	return v.Attempt{Operation: v.Operation{ID: "op-" + v.Hash(fmt.Sprintf("%s/%s/%d/%d", r.ID, step.ID, it, number))[:36], Type: step.Action.Type, TemplateDigest: step.TemplateDigest, State: pick(step.Action.Type == "decision" || step.Action.Type == "wait", v.Waiting, v.Started), StartedAt: now, Deadline: stepDeadline(step, now)}, StepID: step.ID, Iteration: it, Number: number, Revision: rev, Epoch: r.Control.Epoch, Actor: actor, OnFailure: step.OnFailure}
}
func Finish(a *v.Attempt, step v.Step, now time.Time) {
	a.EndedAt, a.RetryAt = &now, nil
	if a.State == v.Failed {
		a.Retryable = a.Retryable && len(step.RetryOn) == 0 || len(step.RetryOn) > 0 && slices.Contains(step.RetryOn, a.Code) && (a.Retryable || a.Job != nil && a.Job.Stopped && !a.Job.RequireEvidence && (a.Code == "JOB_FAILED" || a.Code == "TIMEOUT"))
		if a.Retryable && a.Number <= step.Retries {
			retryAt := now.Add(time.Duration(max(1, step.Backoff)) * time.Second << (a.Number - 1))
			a.RetryAt = &retryAt
		}
	}
}
func End(r *v.Run, state string, now time.Time) {
	r.State, r.EndedAt = state, &now
	for i := range r.Steps {
		if a := &r.Steps[i]; a.State == v.Waiting || a.State == v.Ready {
			a.State, a.EndedAt = v.Cancelled, &now
		}
	}
}
func Advance(r *v.Run, now time.Time, lookup func(*v.Attempt) v.Step) bool {
	if r.Finished() || r.Control.Mode != v.Managed || r.Restore != nil {
		return false
	}
	n, nonManaged := len(r.Plan.Steps), false
	var latest [v.MaxSteps]*v.Attempt
	var actBuf [MaxParallel]*v.Attempt
	activeOps := actBuf[:0]
	for i := len(r.Steps) - 1; i >= 0; i-- {
		a := &r.Steps[i]
		if a.State == v.Started || a.State == v.Unknown {
			nonManaged, activeOps = nonManaged || a.Manual || a.UndoOf != "", append(activeOps, a)
		}
		if !a.Manual && a.UndoOf == "" {
			j := i
			if i >= n || r.Plan.Steps[i].ID != a.StepID {
				j = Index(r.Plan, a.StepID)
			}
			if j >= 0 && latest[j] == nil {
				latest[j] = a
			}
		}
	}
	changed, active, complete, waiting, timed, stop := false, 0, 0, false, false, (*v.Attempt)(nil)
	for _, a := range latest[:n] {
		if a == nil {
			continue
		}
		if a.State == v.Waiting {
			pinned := lookup(a)
			if due := a.StartedAt.Add(time.Duration(pinned.Action.Seconds) * time.Second); a.Type == "wait" && !now.Before(due) && (a.Deadline == nil || !due.After(*a.Deadline)) {
				a.State, changed = v.Succeeded, true
				Finish(a, pinned, now)
			} else if a.Deadline != nil && !now.Before(*a.Deadline) {
				a.State, a.Code, a.Retryable, changed = v.Failed, "TIMEOUT", true, true
				Finish(a, pinned, now)
			}
		}
		if a.State == v.Unknown {
			r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "operation result unknown: "+a.ID, v.Paused
			return true
		}
		timed, waiting = timed || a.State == v.Waiting && a.Type != "decision" || a.RetryAt != nil, waiting || a.State == v.Waiting && a.Type == "decision"
		complete, active, stop = complete+pick(Done(a), 1, 0), active+pick(a.State == v.Started, 1, 0), pick(stop == nil && (a.State == v.Failed || a.State == v.Cancelled) && a.RetryAt == nil, a, stop)
	}
	if stop != nil && active != 0 {
		return changed
	} else if stop != nil && stop.OnFailure == "pause" {
		r.State, r.Control.Mode, r.Control.Reason = v.Paused, v.Suspended, "step failed: "+stop.StepID
		return true
	} else if stop != nil && stop.OnFailure == "rollback" {
		Drain(r, "rollback", r.Control.Holder, "step failed: "+stop.StepID)
		return true
	} else if stop != nil || complete == n {
		End(r, pick(stop != nil, v.Failed, v.Completed), now)
		return true
	}
	if active < MaxParallel {
		var actSliceBuf [MaxParallel]v.Action
		activeActs := actSliceBuf[:0]
		for _, a := range pick(!nonManaged, activeOps, nil) {
			activeActs = append(activeActs, lookup(a).Action)
		}
		for i, s := range r.Plan.Steps {
			if s.Needs == nil && i > 0 && !Done(latest[i-1]) || s.Needs != nil && slices.ContainsFunc(s.Needs, func(id string) bool {
				j := Index(r.Plan, id)
				return j < 0 || !Done(latest[j])
			}) {
				continue
			}
			cur, rev, it, num, actor := latest[i], r.Revision, 1, 1, r.Control.Holder
			if cur != nil {
				if Done(cur) || cur.State != v.Ready && (cur.RetryAt == nil || now.Before(*cur.RetryAt)) {
					continue
				}
				rev, it, num, s = pick(cur.State == v.Ready, r.Revision, cur.Revision), pick(cur.State == v.Ready, 1, cur.Iteration), pick(cur.State == v.Ready, 1, cur.Number+1), lookup(cur)
			}
			if act := s.Action; act.Type != "wait" && act.Type != "decision" && (nonManaged || slices.ContainsFunc(activeActs, func(o v.Action) bool {
				return act.Exclusive() || o.Exclusive() || act.Resource() == o.Resource() && (!act.ReadOnly() || !o.ReadOnly())
			})) {
				continue
			}
			if cur != nil && cur.State == v.Ready {
				cur.Actor, cur.Epoch, cur.State, cur.StartedAt, cur.Deadline, r.State = actor, r.Control.Epoch, v.Started, now, stepDeadline(s, now), v.Running
			} else if len(r.Steps) >= MaxAttemptHistory {
				r.Control.Mode, r.Control.Reason, r.State = v.Suspended, "attempt history limit", v.Paused
			} else {
				a := Start(r, s, it, num, rev, actor, now)
				if a.Type == "rollback" && a.State == v.Started {
					a.State, a.EndedAt = v.Succeeded, &now
					Drain(r, "rollback", actor, "workflow requested rollback")
				}
				r.Steps, r.State = append(r.Steps, a), v.Running
			}
			return true
		}
	}
	state := pick(waiting && active == 0 && !timed, v.WaitingDecision, v.Running)
	r.State, changed = state, changed || r.State != state
	return changed
}
func Drain(r *v.Run, to, actor, reason string) {
	r.Control.Mode, r.Control.LeaseUntil, r.Control.Reason, r.Control.Handoff = v.Draining, nil, reason, &v.Handoff{To: to, Subject: actor, Revision: r.Revision, Reason: reason}
}
func RouteReadiness(r *v.Run, stepID string) (checks []v.Attempt) {
	parents, seen := map[string]bool{stepID: true}, map[string]bool{}
	for i := Index(r.Plan, stepID); i >= 0; i-- {
		for _, dep := range pick(parents[r.Plan.Steps[i].ID], Needs(r.Plan, i), nil) {
			parents[dep] = true
		}
	}
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; a.State == v.Succeeded {
			if a.Change != nil && a.Change.Resource.Kind == "Deployment" {
				seen[a.Change.Resource.Name] = true
			}
			if name, _ := a.Result["name"].(string); a.Type == "ready" && parents[a.StepID] && Latest(r, a.StepID) == a && !seen[name] {
				checks, seen[name] = append(checks, *a), true
			}
		}
	}
	return checks
}
func HasRestorableWrite(r *v.Run) bool {
	return r != nil && slices.ContainsFunc(r.Steps, func(a v.Attempt) bool {
		return a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil && (a.Change.Resource.Kind == "ConfigMap" || a.Change.Resource.Kind == "Deployment" || a.Change.Resource.Kind == "HTTPRoute" || a.Change.Resource.Kind == "Service" || a.Change.Resource.Kind == "Ingress")
	})
}
func RestoreOrder(r *v.Run) (result []string) {
	ops, created, candidate, routed, promoted := []*v.Operation(nil), map[string]bool{}, map[string]bool{}, map[string]bool{}, ""
	for i := len(r.Steps) - 1; i >= 0; i-- {
		if a := &r.Steps[i]; a.UndoOf == "" && a.State == v.Succeeded && a.Change != nil {
			ops = append(ops, &a.Operation)
			if c := a.Change; c.Resource.Kind == "Deployment" {
				created[c.UID], candidate[c.UID] = created[c.UID] || c.Created, candidate[c.UID] || r.Plan.Protect != nil && a.Type == "deploy"
			}
		}
	}
	if a := Latest(r, "promote"); r.Release != nil && r.Release.Strategy == "canary" && Done(a) && a.Change != nil && !a.Change.Created {
		promoted, result = a.ID, append(result, a.ID, "endpoints:"+a.ID)
	}
	for i, kind := range []string{"ConfigMap", "Deployment", "HTTPRoute", "Service", "Ingress", "Deployment", "HTTPRoute", "Ingress", "Service", "Deployment"} {
		checked, ready := map[string]bool{}, []string(nil)
		for _, op := range ops {
			if c := op.Change; c.Resource.Kind != kind {
				continue
			} else if (i == 1 || i == 5) && !c.Created && candidate[c.UID] == (i == 5) {
				result = append(result, op.ID)
				if !created[c.UID] && !checked[c.UID] {
					checked[c.UID], ready = true, append(ready, "ready:"+op.ID)
				}
			} else if i > 5 && c.Created {
				result = append(result, op.ID)
			} else if i < 5 && i != 1 && op.ID != promoted && (!c.Created || kind == "ConfigMap") && (kind != "HTTPRoute" || !routed[c.UID]) {
				routed[c.UID], result = routed[c.UID] || kind == "HTTPRoute", append(result, op.ID)
				if c.Drain != nil {
					result = append(result, "drain:"+op.ID)
				}
			}
		}
		result = append(result, ready...)
	}
	return result
}
func RouteUndo(r *v.Run, op *v.Operation) (*v.Change, error) {
	if op == nil || op.Change == nil {
		return nil, Invalid("missing route change")
	} else if undo := *op.Change; undo.Resource.Kind != "HTTPRoute" || undo.Created {
		return &undo, nil
	} else {
		var first, last *v.Change
		for i := range r.Steps {
			if a, c := &r.Steps[i], r.Steps[i].Change; a.UndoOf == "" && c != nil && a.State == v.Succeeded && c.Resource == undo.Resource && c.UID == undo.UID {
				if last != nil && !v.JSONEqual(last.After, c.Before) {
					return nil, v.Err(409, "RESOURCE_DRIFT", "non-contiguous HTTPRoute history")
				}
				first, last = pick(first == nil && !c.Created, c, first), c
				if a.ID == op.ID {
					break
				}
			}
		}
		if first == nil {
			return nil, Invalid("unknown route preimage")
		}
		undo.Before = first.Before
		return &undo, nil
	}
}
