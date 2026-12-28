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
	MaxVersions                              = 1024
	fName, fImage, fReplicas, fPort, fTrack  = uint32(1 << 4), uint32(1 << 6), uint32(1 << 7), uint32(1 << 8), uint32(1 << 10)
	cLow, cUp, cDig, cHex, cDash, cDot, cUnd = uint16(1 << 0), uint16(1 << 1), uint16(1 << 2), uint16(1 << 3), uint16(1 << 4), uint16(1 << 5), uint16(1 << 6)
	cSlash, cColon, cAt, cPrint              = uint16(1 << 7), uint16(1 << 8), uint16(1 << 9), uint16(1 << 10)
	cLoAn, cAlpha, cAlnum                    = cLow | cDig, cLow | cUp, cLow | cUp | cDig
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
	ascii      [256]uint16
	tagCache   sync.Map
	tagCount   atomic.Int32
	fieldNames = [...]string{
		"traffic", "minReady", "drainSeconds", "sourceRunId", "name", "container", "image", "replicas",
		"port", "targetPort", "track", "configMap", "secret", "data", "host", "path", "service", "class", "seconds", "template",
	}
	actionAllowed = map[string]uint32{}
)

func init() {
	for c := ' '; c <= '~'; c++ {
		ascii[c] = cPrint | pick(c >= 'a' && c <= 'z', cLow, 0) | pick(c >= 'A' && c <= 'Z', cUp, 0) | pick(c >= '0' && c <= '9', cDig|cHex, 0) | pick(c >= 'a' && c <= 'f', cHex, 0)
	}
	ascii['-'], ascii['.'], ascii['_'], ascii['/'], ascii[':'], ascii['@'] = ascii['-']|cDash, ascii['.']|cDot, ascii['_']|cUnd, ascii['/']|cSlash, ascii[':']|cColon, ascii['@']|cAt
	bit := map[string]uint32{}
	for i, name := range fieldNames {
		bit[name] = 1 << i
	}
	for kind, spec := range v.Actions {
		var mask uint32
		for _, f := range strings.Fields(spec.Required + " " + spec.Optional) {
			mask |= bit[f]
		}
		actionAllowed[kind] = mask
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
	if len(s) == 0 || len(s) > maxLen || ascii[s[0]]&first == 0 {
		return false
	}
	for i := 1; i < len(s); i++ {
		if ascii[s[i]]&rest == 0 {
			return false
		}
	}
	return true
}
func isDNS(s string, maxLen int, dots bool) bool {
	if len(s) == 0 || len(s) > maxLen || ascii[s[0]]&cLoAn == 0 || ascii[s[len(s)-1]]&cLoAn == 0 {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		if c := s[i]; c == '.' && dots {
			if s[i-1] == '.' || s[i-1] == '-' || s[i+1] == '-' {
				return false
			}
		} else if ascii[c]&(cLoAn|cDash) == 0 {
			return false
		}
	}
	return true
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
	if !ok || len(s) > 255 || len(name) == 0 || ascii[name[0]]&cLoAn == 0 || ascii[name[len(name)-1]]&cLoAn == 0 {
		return false
	}
	for i := 1; i < len(name)-1; i++ {
		if c := name[i]; ascii[c]&(cLoAn|cSlash|cDot|cUnd|cDash) == 0 || ascii[c]&cLoAn == 0 && ascii[name[i-1]]&cLoAn == 0 && (c != name[i-1] || c != '-' && (c != '_' || i > 1 && name[i-2] == '_')) {
			return false
		}
	}
	hostname, port, hasPort := strings.Cut(host, ":")
	if !isDNS(hostname, 253, true) || !hasPort && !strings.Contains(hostname, ".") && hostname != "localhost" {
		return false
	}
	if !hasPort {
		return true
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0 && port[0] != '0'
}
func TagFilter(pattern string) (*regexp.Regexp, error) {
	if outRange(len(pattern), 1, 256) {
		return nil, Invalid("tagPattern must have 1..256 bytes")
	}
	if re, ok := tagCache.Load(pattern); ok {
		return re.(*regexp.Regexp), nil
	}
	re, err := regexp.Compile("^(?:" + pattern + ")$")
	if err != nil {
		return nil, Invalid("invalid artifact tagPattern")
	}
	if tagCount.Add(1) > 256 {
		tagCache.Clear()
		tagCount.Store(1)
	}
	tagCache.Store(pattern, re)
	return re, nil
}
func Action(a v.Action) error {
	allowed, ok := actionAllowed[a.Type]
	if !ok {
		return Invalid("unsupported action %q", a.Type)
	}
	var present uint32
	for i, set := range [...]bool{
		a.Traffic != nil, a.MinReady != 0, a.DrainSeconds != 0, a.SourceRunID != "", a.Name != "", a.Container != "",
		a.Image != "", a.Replicas != nil, a.Port != 0, a.TargetPort != 0, a.Track != "", a.ConfigMap != "",
		a.Secret != "", len(a.Data) > 0, a.Host != "", a.Path != "", a.Service != "", a.Class != "", a.Seconds != 0, a.Template != "",
	} {
		if set {
			present |= 1 << i
		}
	}
	if bad := present &^ allowed; bad != 0 {
		return Invalid("%s does not accept %s", a.Type, fieldNames[bits.TrailingZeros32(bad)])
	}
	if allowed&fName != 0 && !Name(a.Name) {
		return Invalid("invalid resource name for %s", a.Type)
	}
	if err := check(
		rule{a.Container != "" && !Name(a.Container) || a.ConfigMap != "" && !Name(a.ConfigMap) || a.Secret != "" && !Name(a.Secret) || a.Class != "" && !Name(a.Class), "invalid reference or container name"},
		rule{allowed&fImage != 0 && !matchBytes(a.Image, 512, cAlnum, cAlnum|cUnd|cDot|cSlash|cColon|cAt|cDash), "image is required"},
		rule{outRange(a.TargetPort, 0, 65535) || allowed&fPort != 0 && outRange(a.Port, 1, 65535) || allowed&fReplicas != 0 && (a.Replicas == nil || outRange(*a.Replicas, 0, 10000)) || outRange(a.MinReady, 0, 10000) || outRange(a.DrainSeconds, 0, 240), "invalid port, replicas, minReady or drainSeconds"},
		rule{allowed&fTrack != 0 && !Name(a.Track), "track is required"},
	); err != nil {
		return err
	}
	switch a.Type {
	case "traffic":
		tr := a.Traffic
		return check(
			rule{tr == nil || tr.Percent == nil || outRange(*tr.Percent, 0, 100) || !Name(tr.Gateway) || !Name(tr.StableService) || !Name(tr.CandidateService) || tr.StableService == tr.CandidateService, "traffic requires a gateway, distinct same-namespace Services and an explicit percent in 0..100"},
			rule{!isDNS(a.Host, 253, true) || len(a.Path) > 512 || !strings.HasPrefix(a.Path, "/") || strings.ContainsAny(a.Path, "?# \r\n") || strings.Contains(a.Path, "//"), "traffic requires a DNS host and an absolute path prefix"},
			rule{tr != nil && tr.Header != nil && (!matchBytes(tr.Header.Name, 63, cAlpha, cAlnum|cDash) || !matchBytes(tr.Header.Value, 128, cPrint, cPrint) || strings.TrimSpace(tr.Header.Value) != tr.Header.Value || slices.Contains([]string{"host", "authorization", "cookie", "proxy-authorization"}, strings.ToLower(tr.Header.Name))), "use a non-sensitive, exact application routing header and value"},
		)
	case "config":
		if len(a.Data) == 0 || v.Size(a.Data) > 8192 {
			return Invalid("config requires 1..8192 bytes of non-sensitive data")
		}
		for k := range a.Data {
			if k == "." || k == ".." || !matchBytes(k, 253, cAlnum|cDash|cUnd|cDot, cAlnum|cDash|cUnd|cDot) {
				return Invalid("invalid configuration key %q", k)
			}
		}
	default:
		return check(
			rule{a.Type == "drain" && (outRange(a.Seconds, 1, 240) || a.Track != "stable" && a.Track != "candidate") || a.Type == "wait" && outRange(a.Seconds, 1, 86400), "invalid wait or drain duration/track"},
			rule{a.Type == "configure" && a.ConfigMap == "" && a.Secret == "" || a.Type == "job" && !Name(a.Template), "missing configure reference or job template"},
			rule{a.Type == "ingress" && (!Name(a.Service) || !isDNS(a.Host, 253, true) || !strings.HasPrefix(a.Path, "/") || len(a.Path) > 512), "invalid service, host or path"},
		)
	}
	return nil
}
func Needs(plan v.Plan, i int) []string {
	if s := plan.Steps[i]; s.Needs == nil && i > 0 {
		return []string{plan.Steps[i-1].ID}
	} else {
		return s.Needs
	}
}
func Index(plan v.Plan, id string) int {
	return slices.IndexFunc(plan.Steps, func(s v.Step) bool { return s.ID == id })
}
func Plan(plan v.Plan) error {
	cost, err := steps(plan)
	return cmp.Or(check(
		rule{plan.Protect != nil && (!Name(plan.Protect.Service) || outRange(plan.Protect.MinReady, 1, 10000)), "protect requires a Service name and minReady in 1..10000"},
		rule{v.Size(plan) > v.MaxPlan, fmt.Sprintf("plan exceeds %d bytes", v.MaxPlan)},
	), err, check(rule{cost > v.MaxAttempts, fmt.Sprintf("plan permits %d attempts, limit is %d", cost, v.MaxAttempts)}))
}
func steps(plan v.Plan) (int, error) {
	if outRange(len(plan.Steps), 1, v.MaxSteps) {
		return 0, Invalid("plan requires 1..%d steps", v.MaxSteps)
	}
	seen, total := map[string]bool{}, 0
	for i, s := range plan.Steps {
		if !matchBytes(s.ID, 48, cAlpha, cAlnum|cUnd|cDash) || seen[s.ID] {
			return 0, Invalid("invalid or duplicate step %q", s.ID)
		}
		deps := map[string]bool{}
		for _, d := range Needs(plan, i) {
			if !seen[d] || deps[d] {
				return 0, Invalid("step %s requires distinct earlier dependencies, got %s", s.ID, d)
			}
			deps[d] = true
		}
		seen[s.ID] = true
		if err := cmp.Or(check(
			rule{outRange(s.Retries, 0, v.MaxRetries) || outRange(s.Backoff, 0, 3600) || outRange(s.Timeout, 0, 86400) || !slices.Contains([]string{"", "stop", "pause", "rollback"}, s.OnFailure) || s.Action.SourceRunID != "" || len(s.RetryOn) > 0 && s.Retries == 0 || s.Action.Type == "rollback" && i != len(plan.Steps)-1 || slices.ContainsFunc(s.RetryOn, func(c string) bool {
				return !slices.Contains([]string{"NOT_FOUND", "TIMEOUT", "EXECUTOR_UNAVAILABLE", "JOB_FAILED"}, c)
			}), "invalid step configuration in " + s.ID},
		), Action(s.Action)); err != nil {
			return 0, Invalid("step %s: %s", s.ID, err)
		}
		total += 1 + s.Retries
	}
	return total, nil
}
func CheckResume(r *v.Run, pos *v.Position) error {
	if pos == nil || pos.Iteration != 1 {
		return Invalid("resumeAt must identify a valid step and iteration")
	}
	if pos.StepID == "$end" {
		return check(rule{slices.ContainsFunc(r.Plan.Steps, func(s v.Step) bool { return !Done(Latest(r, s.ID)) }), "cannot finish with remaining steps"})
	}
	i, a := Index(r.Plan, pos.StepID), Latest(r, pos.StepID)
	return check(
		rule{i < 0, "resumeAt must identify a valid step and iteration"},
		rule{i >= 0 && slices.ContainsFunc(Needs(r.Plan, i), func(id string) bool { return Index(r.Plan, id) < 0 || !Done(Latest(r, id)) }), "resumeAt has unmet dependencies"},
		rule{a != nil && (!(a.State == v.Waiting || a.State == v.Ready || a.RetryAt != nil || a.State == v.Failed && a.Evidence != "" && a.OnFailure != "pause") || a.Iteration != pos.Iteration), fmt.Sprintf("resume position %v is already executed or unreachable", *pos)},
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
	return check(rule{
		outRange(r.KeepVersions, 1, MaxVersions) || outRange(r.VersionDays, 0, 3650) || outRange(r.WarnPercent, 1, 100) || outRange(r.KeepRuns, 1, 10000) || outRange(r.HistoryDays, 1, 3650) || outRange(r.ArchiveDays, r.HistoryDays, 3650) ||
			!slices.Contains([]string{"ignore", "notify", "approval", "auto"}, p.Mode) || outRange(p.IntervalSeconds, 5, 86400) || outRange(p.GraceSeconds, 5, 86400),
		"invalid retention or patrol policy",
	})
}
func configured(app v.Application) bool {
	return len(app.Versions) > 0 && app.Versions[0].ConfigMap != "" || len(app.Versions) == 0 && app.ArtifactSource != nil && app.ArtifactSource.ConfigMap != ""
}
func ValidateSource(app v.Application, s *v.ArtifactSource) error {
	_, reErr := TagFilter(s.TagPattern)
	if err := cmp.Or(check(
		rule{!Repository(s.Repository) || outRange(s.Replicas, app.MinReady, app.Risk.MaxReplicas) || configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}"), "invalid artifactSource"},
	), reErr); err != nil || s.ConfigMap == "" {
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
	s := t.source
	if s == nil || t.filter == nil || !Version(version) || !t.filter.MatchString(version) || !SHA256Digest(digest) {
		return v.Artifact{}, v.Err(422, "ARTIFACT_REJECTED", "version must match tagPattern and have a SHA-256 digest")
	}
	exp := func(raw string) string { return strings.ReplaceAll(raw, "{version}", version) }
	art := v.Artifact{Version: version, Image: s.Repository + "@" + digest, Replicas: s.Replicas, ConfigMap: exp(s.ConfigMap)}
	if s.Config != nil {
		art.Config = make(map[string]string, len(s.Config))
		for k, val := range s.Config {
			art.Config[k] = exp(val)
		}
	}
	if art.ConfigMap != "" {
		return art, Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
	}
	return art, nil
}
func validateStrategy(app v.Application) error {
	if app.Strategy != "canary" {
		return check(rule{app.Strategy != "blueGreen" || app.Route != nil || len(app.Percentages) > 0, "choose blueGreen with a Service or canary with an HTTPRoute"})
	}
	if app.Route == nil || outRange(len(app.Percentages), 1, 7) || app.Percentages[len(app.Percentages)-1] != 100 {
		return Invalid("canary requires a Gateway route and 1..7 stages ending at 100")
	}
	for i, w := range app.Percentages {
		if w <= 0 || w > 100 || i > 0 && w <= app.Percentages[i-1] {
			return Invalid("canary stages must increase in 1..100")
		}
	}
	return Action(officialRoute(app))
}
func Application(app v.Application) error {
	a, p, r := app.Approval, app.ArtifactPolicy, EffectiveRisk(app)
	badWin := (a.StartUTC != "" || a.EndUTC != "" || a.Mode == "dual") && (a.StartUTC == a.EndUTC || slices.ContainsFunc([]string{a.StartUTC, a.EndUTC}, func(s string) bool {
		_, err := time.Parse("15:04", s)
		return err != nil || len(s) != 5
	}))
	if err := cmp.Or(
		check(
			rule{!slices.Contains([]string{"", "autonomous", "evidence", "independent", "dual"}, a.Mode) || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400) || badWin || p.Mode != "" && p.Mode != "monitor" && p.Mode != "enforce" || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "invalid approval or artifactPolicy"},
			rule{Target(app.Target) != nil || !Name(app.Container) || !Name(app.Service) || !Name(app.PreviewService) || app.Service == app.PreviewService || outRange(app.Port, 1, 65535) || outRange(app.PublicPort(), 1, 65535) || len(app.Slots) != 2 || app.Slots[0].Deployment == app.Slots[1].Deployment || app.Slots[0].Track == app.Slots[1].Track || !Name(app.Slots[0].Deployment) || !Name(app.Slots[0].Track) || !Name(app.Slots[1].Deployment) || !Name(app.Slots[1].Track), "invalid target, container, Service, port or slots"},
			rule{app.MinReady < 1 || outRange(app.DrainSeconds, 1, 240) || outRange(r.DecisionTimeoutSeconds, 1, 86400) || r.OnDecisionTimeout != "rollback" && r.OnDecisionTimeout != "pause" || r.OnBreach != "rollback" && r.OnBreach != "pause" || outRange(r.MaxStepPercent, 1, 100) || outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || outRange(r.MaxChangedResources, 1, v.MaxSteps) || len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "invalid readiness, drain, risk limits or version catalog"},
		),
		Maintenance(app), validateStrategy(app),
	); err != nil {
		return err
	}
	if app.ArtifactSource != nil {
		if err := ValidateSource(app, app.ArtifactSource); err != nil {
			return err
		}
	}
	versions, configs := map[string]bool{}, map[string]bool{}
	for _, art := range app.Versions {
		repo, digest, _ := strings.Cut(art.Image, "@")
		if err := cmp.Or(check(
			rule{!Version(art.Version) || versions[art.Version] || art.Replicas < app.MinReady || p.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)) || (art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
		), Action(deployVersion(app, app.Slots[0], art))); err != nil {
			return err
		}
		versions[art.Version] = true
		if art.ConfigMap != "" || len(art.Config) > 0 {
			if err := cmp.Or(check(rule{configs[art.ConfigMap], "use a distinct immutable ConfigMap per version"}), Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})); err != nil {
				return err
			}
			configs[art.ConfigMap] = true
		}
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
	actions := []v.Action{
		deployVersion(app, ref.Slot, v.Artifact{Image: ref.Image, Replicas: ref.Replicas, ConfigMap: ref.ConfigMap}),
		{Type: "service", Name: app.Service, Track: ref.Slot.Track, Port: app.PublicPort(), TargetPort: app.Port},
	}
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
	add := func(id string, a v.Action) {
		p.Steps = append(p.Steps, v.Step{
			ID: id, Action: a, OnFailure: pick(!bootstrap && a.Type == "decision", "", "pause"),
			Timeout: pick(a.Type == "decision", risk.DecisionTimeoutSeconds, pick(a.Type == "drain", a.Seconds+30, 0)),
		})
	}
	addSvc := func(id, epID, name string, drain bool) {
		add(id, v.Action{Type: "service", Name: name, Port: app.PublicPort(), TargetPort: pick(app.PublicPort() != app.Port, app.Port, 0), Track: slot.Track, MinReady: app.MinReady, DrainSeconds: pick(drain, app.DrainSeconds, 0)})
		add(epID, v.Action{Type: "endpoints", Name: name, MinReady: app.MinReady})
	}
	addRoute := func(id, accID string, w int, drain bool) {
		rt := officialRoute(app)
		rt.Traffic.Percent, rt.DrainSeconds = &w, pick(drain, app.DrainSeconds, 0)
		add(id, rt)
		add(accID, v.Action{Type: "routeReady", Name: app.Route.Name})
	}
	if !bootstrap {
		p.Protect = &v.Availability{Service: app.Service, MinReady: app.MinReady}
	}
	if art.ConfigMap != "" && !reuse {
		add("config", v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config})
	}
	add("candidate", deployVersion(app, slot, art))
	add("ready", v.Action{Type: "ready", Name: slot.Deployment})
	if bootstrap {
		addSvc("switch", "routed", app.Service, false)
		if app.Route != nil {
			addRoute("officialRoute", "accepted", 0, false)
		}
		add("review100", v.Action{Type: "decision"})
		return p, Plan(p)
	}
	addSvc("previewService", "backends", app.PreviewService, false)
	if app.Strategy == "canary" {
		for _, w := range app.Percentages {
			suf := strconv.Itoa(w)
			addRoute("traffic"+suf, "accepted"+suf, w, true)
			add("review"+suf, v.Action{Type: "decision"})
		}
		addSvc("promote", "promotedBackends", app.Service, false)
		addRoute("officialRoute", "officialAccepted", 0, true)
	} else {
		addSvc("switch", "routed", app.Service, true)
		add("review100", v.Action{Type: "decision"})
	}
	add("drain", v.Action{Type: "drain", Track: "stable", Seconds: app.DrainSeconds})
	return p, Plan(p)
}
