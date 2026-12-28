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

const MaxVersions = 1024

func Invalid(format string, args ...any) *v.Error { return v.Err(422, "INVALID_PLAN", format, args...) }
func isLowAlnum(c byte) bool                      { return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' }
func isAlpha(c byte) bool                         { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isAlnum(c byte) bool                         { return isAlpha(c) || c >= '0' && c <= '9' }
func isHex(c byte) bool                           { return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' }
func outRange(n, lo, hi int) bool                 { return n < lo || n > hi }

func isDNS(s string, maxLen int, dots bool) bool {
	if len(s) == 0 || len(s) > maxLen || !isLowAlnum(s[0]) || !isLowAlnum(s[len(s)-1]) {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		if c := s[i]; c == '.' && dots {
			if s[i-1] == '.' || s[i-1] == '-' || s[i+1] == '-' {
				return false
			}
		} else if !isLowAlnum(c) && c != '-' {
			return false
		}
	}
	return true
}
func isASCII(s string, maxLen int, first, rest func(byte) bool) bool {
	if len(s) == 0 || len(s) > maxLen || !first(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !rest(s[i]) {
			return false
		}
	}
	return true
}
func Name(s string) bool { return isDNS(s, 63, false) }
func Target(t v.Target) error {
	return check(rule{!Name(t.Namespace) || !Name(t.App), "namespace and app must be DNS labels"})
}
func Version(s string) bool {
	return isASCII(s, 63, isAlnum, func(c byte) bool { return isAlnum(c) || c == '_' || c == '.' || c == '-' })
}
func SHA256Digest(s string) bool {
	return len(s) == 71 && strings.HasPrefix(s, "sha256:") && isASCII(s[7:], 64, isHex, isHex)
}
func Repository(s string) bool {
	host, name, ok := strings.Cut(s, "/")
	if !ok || len(s) > 255 || len(name) == 0 {
		return false
	}
	for i := 0; i < len(name); {
		if !isLowAlnum(name[i]) {
			return false
		}
		for i < len(name) && isLowAlnum(name[i]) {
			i++
		}
		if i == len(name) {
			break
		}
		switch name[i] {
		case '/', '.':
			i++
		case '_':
			if i++; i < len(name) && name[i] == '_' {
				i++
			}
		case '-':
			for i < len(name) && name[i] == '-' {
				i++
			}
		default:
			return false
		}
		if i == len(name) {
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

var (
	tagCache sync.Map
	tagCount atomic.Int32
)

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

const fName, fImage, fReplicas, fPort, fTrack uint32 = 1 << 4, 1 << 6, 1 << 7, 1 << 8, 1 << 10

var (
	fieldNames = [...]string{
		"traffic", "minReady", "drainSeconds", "sourceRunId", "name", "container", "image", "replicas",
		"port", "targetPort", "track", "configMap", "secret", "data", "host", "path", "service", "class", "seconds", "template",
	}
	actionAllowed = func() map[string]uint32 {
		bit, out := map[string]uint32{}, make(map[string]uint32, len(v.Actions))
		for i, name := range fieldNames {
			bit[name] = 1 << i
		}
		for kind, spec := range v.Actions {
			var mask uint32
			for _, f := range strings.Fields(spec.Required + " " + spec.Optional) {
				mask |= bit[f]
			}
			out[kind] = mask
		}
		return out
	}()
)

type rule struct {
	bad bool
	msg string
}

func check(rules ...rule) error {
	for _, r := range rules {
		if r.bad {
			return Invalid("%s", r.msg)
		}
	}
	return nil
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
		rule{allowed&fImage != 0 && !isASCII(a.Image, 512, isAlnum, func(c byte) bool { return isAlnum(c) || strings.IndexByte("_./:@-", c) >= 0 }), "image is required"},
		rule{outRange(a.TargetPort, 0, 65535), "invalid targetPort"},
		rule{allowed&fPort != 0 && outRange(a.Port, 1, 65535), "port must be in 1..65535"},
		rule{allowed&fReplicas != 0 && (a.Replicas == nil || outRange(*a.Replicas, 0, 10000)), "replicas must be in 0..10000"},
		rule{outRange(a.MinReady, 0, 10000) || outRange(a.DrainSeconds, 0, 240), "invalid minReady or drainSeconds"},
		rule{allowed&fTrack != 0 && !Name(a.Track), "track is required"},
	); err != nil {
		return err
	}
	switch a.Type {
	case "traffic":
		tr, isPrint := a.Traffic, func(c byte) bool { return c >= ' ' && c <= '~' }
		return check(
			rule{tr == nil || tr.Percent == nil || outRange(*tr.Percent, 0, 100) || !Name(tr.Gateway) || !Name(tr.StableService) || !Name(tr.CandidateService) || tr.StableService == tr.CandidateService, "traffic requires a gateway, distinct same-namespace Services and an explicit percent in 0..100"},
			rule{!isDNS(a.Host, 253, true) || len(a.Path) > 512 || !strings.HasPrefix(a.Path, "/") || strings.ContainsAny(a.Path, "?# \r\n") || strings.Contains(a.Path, "//"), "traffic requires a DNS host and an absolute path prefix"},
			rule{tr != nil && tr.Header != nil && (!isASCII(tr.Header.Name, 63, isAlpha, func(c byte) bool { return isAlnum(c) || c == '-' }) || !isASCII(tr.Header.Value, 128, isPrint, isPrint) || strings.TrimSpace(tr.Header.Value) != tr.Header.Value || slices.Contains([]string{"host", "authorization", "cookie", "proxy-authorization"}, strings.ToLower(tr.Header.Name))), "use a non-sensitive, exact application routing header and value"},
		)
	case "config":
		if len(a.Data) == 0 || v.Size(a.Data) > 8192 {
			return Invalid("config requires 1..8192 bytes of non-sensitive data")
		}
		isKey := func(c byte) bool { return isAlnum(c) || c == '-' || c == '_' || c == '.' }
		for k := range a.Data {
			if k == "." || k == ".." || !isASCII(k, 253, isKey, isKey) {
				return Invalid("invalid configuration key %q", k)
			}
		}
	default:
		return check(
			rule{a.Type == "drain" && (outRange(a.Seconds, 1, 240) || a.Track != "stable" && a.Track != "candidate"), "drain requires 1..240 seconds, a stable or candidate track"},
			rule{a.Type == "configure" && a.ConfigMap == "" && a.Secret == "", "configure requires a configMap or secret reference"},
			rule{a.Type == "ingress" && (!Name(a.Service) || !isDNS(a.Host, 253, true) || !strings.HasPrefix(a.Path, "/") || len(a.Path) > 512), "invalid service, host or path"},
			rule{a.Type == "wait" && outRange(a.Seconds, 1, 86400), "wait must be in 1..86400 seconds"},
			rule{a.Type == "job" && !Name(a.Template), "job requires a registered template name"},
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
	if err := check(
		rule{plan.Protect != nil && (!Name(plan.Protect.Service) || outRange(plan.Protect.MinReady, 1, 10000)), "protect requires a Service name and minReady in 1..10000"},
		rule{v.Size(plan) > v.MaxPlan, fmt.Sprintf("plan exceeds %d bytes", v.MaxPlan)},
	); err != nil {
		return err
	}
	cost, err := steps(plan)
	return cmp.Or(err, check(rule{cost > v.MaxAttempts, fmt.Sprintf("plan permits %d attempts, limit is %d", cost, v.MaxAttempts)}))
}
func steps(plan v.Plan) (int, error) {
	if outRange(len(plan.Steps), 1, v.MaxSteps) {
		return 0, Invalid("plan requires 1..%d steps", v.MaxSteps)
	}
	seen, total := map[string]bool{}, 0
	for i, s := range plan.Steps {
		if !isASCII(s.ID, 48, isAlpha, func(c byte) bool { return isAlnum(c) || c == '_' || c == '-' }) || seen[s.ID] {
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
		if err := check(
			rule{outRange(s.Retries, 0, v.MaxRetries) || outRange(s.Backoff, 0, 3600) || outRange(s.Timeout, 0, 86400), "step " + s.ID + " exceeds retry, backoff or timeout limit"},
			rule{!slices.Contains([]string{"", "stop", "pause", "rollback"}, s.OnFailure), "invalid onFailure in " + s.ID},
			rule{s.Action.SourceRunID != "", "historical rollback requires a standalone operation"},
			rule{len(s.RetryOn) > 0 && s.Retries == 0, "step " + s.ID + " retryOn requires retries"},
			rule{slices.ContainsFunc(s.RetryOn, func(c string) bool {
				return !slices.Contains([]string{"NOT_FOUND", "TIMEOUT", "EXECUTOR_UNAVAILABLE", "JOB_FAILED"}, c)
			}), "unsupported retry condition"},
			rule{s.Action.Type == "rollback" && i != len(plan.Steps)-1, "rollback must be the final step"},
		); err != nil {
			return 0, err
		}
		if err := Action(s.Action); err != nil {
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
	i := Index(r.Plan, pos.StepID)
	a := Latest(r, pos.StepID)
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
	return check(
		rule{outRange(r.KeepVersions, 1, MaxVersions) || outRange(r.VersionDays, 0, 3650) || outRange(r.WarnPercent, 1, 100) || outRange(r.KeepRuns, 1, 10000) || outRange(r.HistoryDays, 1, 3650) || outRange(r.ArchiveDays, r.HistoryDays, 3650), "invalid retention limits or archiveDays shorter than historyDays"},
		rule{!slices.Contains([]string{"ignore", "notify", "approval", "auto"}, p.Mode), "patrol mode must be ignore, notify, approval or auto"},
		rule{outRange(p.IntervalSeconds, 5, 86400) || outRange(p.GraceSeconds, 5, 86400), "patrol interval and grace must be in 5..86400 seconds"},
	)
}
func configured(app v.Application) bool {
	if len(app.Versions) > 0 {
		return app.Versions[0].ConfigMap != ""
	}
	return app.ArtifactSource != nil && app.ArtifactSource.ConfigMap != ""
}
func ValidateSource(app v.Application, s *v.ArtifactSource) error {
	if err := check(
		rule{!Repository(s.Repository) || outRange(s.Replicas, app.MinReady, app.Risk.MaxReplicas), "artifactSource requires an explicit registry/repository and replicas within application limits"},
		rule{configured(app) != (s.ConfigMap != "") || len(s.Config) > 0 && s.ConfigMap == "" || s.ConfigMap != "" && !strings.Contains(s.ConfigMap, "{version}"), "artifactSource must use the same configuration mode and a unique {version} ConfigMap"},
	); err != nil {
		return err
	}
	if _, err := TagFilter(s.TagPattern); err != nil {
		return err
	}
	if s.ConfigMap != "" {
		return Action(v.Action{Type: "config", Name: strings.ReplaceAll(s.ConfigMap, "{version}", "v1"), Data: s.Config})
	}
	return nil
}

type ArtifactTemplate struct {
	source *v.ArtifactSource
	filter *regexp.Regexp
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
	if err := check(
		rule{app.Route == nil || outRange(len(app.Percentages), 1, 7) || app.Percentages[len(app.Percentages)-1] != 100, "canary requires a Gateway route and 1..7 stages ending at 100"},
	); err != nil {
		return err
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
			rule{!slices.Contains([]string{"", "autonomous", "evidence", "independent", "dual"}, a.Mode) || a.TTLSeconds != 0 && outRange(a.TTLSeconds, 30, 86400), "invalid approval mode or ttlSeconds"},
			rule{badWin, "use distinct daily approval window bounds in UTC HH:MM"},
			rule{p.Mode != "" && p.Mode != "monitor" && p.Mode != "enforce" || p.IntervalSeconds != 0 && (p.Mode == "" || outRange(p.IntervalSeconds, 5, 86400)), "artifactPolicy requires monitor or enforce and an optional 5..86400 second check interval"},
			rule{Target(app.Target) != nil || !Name(app.Container) || !Name(app.Service) || !Name(app.PreviewService) || app.Service == app.PreviewService || outRange(app.Port, 1, 65535) || outRange(app.PublicPort(), 1, 65535), "invalid target, container, Service names or port"},
			rule{len(app.Slots) != 2 || app.Slots[0].Deployment == app.Slots[1].Deployment || app.Slots[0].Track == app.Slots[1].Track || !Name(app.Slots[0].Deployment) || !Name(app.Slots[0].Track) || !Name(app.Slots[1].Deployment) || !Name(app.Slots[1].Track), "exactly two distinct valid Deployment and track pairs are required"},
			rule{app.MinReady < 1 || outRange(app.DrainSeconds, 1, 240), "require positive readiness and 1..240 seconds drain grace"},
			rule{outRange(r.DecisionTimeoutSeconds, 1, 86400) || r.OnDecisionTimeout != "rollback" && r.OnDecisionTimeout != "pause" || r.OnBreach != "rollback" && r.OnBreach != "pause" || outRange(r.MaxStepPercent, 1, 100) || outRange(r.MaxReplicas, 1, 10000) || outRange(r.MaxScaleDelta, 0, 10000) || outRange(r.MaxChangedResources, 1, v.MaxSteps), "invalid application risk limits"},
			rule{len(app.Versions) == 0 && app.ArtifactSource == nil || len(app.Versions) > 2*MaxVersions, "supply authorized versions or an artifact source within the catalog limits"},
		),
		Maintenance(app),
		validateStrategy(app),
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
		if err := cmp.Or(
			check(
				rule{!Version(art.Version) || versions[art.Version] || art.Replicas < app.MinReady, fmt.Sprintf("invalid or duplicate artifact %q", art.Version)},
				rule{p.Mode == "enforce" && (!Repository(repo) || !SHA256Digest(digest)), "enforce requires repository@sha256 pins for every version"},
				rule{(art.ConfigMap == "") != (app.Versions[0].ConfigMap == ""), "use versioned configuration for all artifacts or for none"},
			),
			Action(deployVersion(app, app.Slots[0], art)),
		); err != nil {
			return err
		}
		versions[art.Version] = true
		if art.ConfigMap != "" || len(art.Config) > 0 {
			if configs[art.ConfigMap] {
				return Invalid("use a distinct immutable ConfigMap per version")
			}
			configs[art.ConfigMap] = true
			if err := Action(v.Action{Type: "config", Name: art.ConfigMap, Data: art.Config}); err != nil {
				return err
			}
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
		s := v.Step{ID: id, Action: a, OnFailure: "pause"}
		if a.Type == "decision" {
			s.Timeout = risk.DecisionTimeoutSeconds
			if !bootstrap {
				s.OnFailure = ""
			}
		} else if a.Type == "drain" {
			s.Timeout = a.Seconds + 30
		}
		p.Steps = append(p.Steps, s)
	}
	addSvc := func(id, epID, name string, drain bool) {
		a := v.Action{Type: "service", Name: name, Port: app.PublicPort(), Track: slot.Track, MinReady: app.MinReady}
		if app.PublicPort() != app.Port {
			a.TargetPort = app.Port
		}
		if drain {
			a.DrainSeconds = app.DrainSeconds
		}
		add(id, a)
		add(epID, v.Action{Type: "endpoints", Name: name, MinReady: app.MinReady})
	}
	addRoute := func(id, accID string, w int, drain bool) {
		rt := officialRoute(app)
		rt.Traffic.Percent = &w
		if drain {
			rt.DrainSeconds = app.DrainSeconds
		}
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
	} else {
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
	}
	return p, Plan(p)
}
