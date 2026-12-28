// Package workflow contains pure scheduling and transition rules. It never
// calls Kubernetes and never infers business quality from execution results.
package workflow

import (
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"

	v "agentcd/api/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func Invalid(format string, args ...any) *v.Error { return v.Err(422, "INVALID_PLAN", format, args...) }
func Name(s string) bool                          { return len(validation.IsDNS1123Label(s)) == 0 }
func Target(t v.Target) error {
	if !Name(t.Namespace) || !Name(t.App) {
		return Invalid("namespace and app must be DNS labels")
	}
	return nil
}

var stepName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,47}$`)
var imageName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_./:@-]{0,511}$`)

type actionField struct {
	index int
	name  string
}

type actionShape struct {
	allowed  []string
	excluded []actionField
}

// Compile the same closed field sets that agents discover, once. Every
// optional Action field uses omitempty, including its two map fields.
var actionShapes = func() map[string]actionShape {
	typ := reflect.TypeFor[v.Action]()
	shapes := make(map[string]actionShape, len(v.Actions))
	for kind, names := range v.Actions {
		shape := actionShape{allowed: strings.Fields(names.Required + " " + names.Optional)}
		for i := range typ.NumField() {
			name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			if name != "type" && !slices.Contains(shape.allowed, name) {
				shape.excluded = append(shape.excluded, actionField{i, name})
			}
		}
		shapes[kind] = shape
	}
	return shapes
}()

func Action(a v.Action) error {
	shape, ok := actionShapes[a.Type]
	if !ok {
		return Invalid("unsupported action %q", a.Type)
	}
	value := reflect.ValueOf(&a).Elem()
	for _, field := range shape.excluded {
		f := value.Field(field.index)
		if f.Kind() == reflect.Map && f.Len() == 0 {
			continue
		}
		if !f.IsZero() {
			return Invalid("%s does not accept %s", a.Type, field.name)
		}
	}
	allowed := shape.allowed
	if slices.Contains(allowed, "name") && !Name(a.Name) {
		return Invalid("invalid resource name for %s", a.Type)
	}
	for _, s := range []string{a.Container, a.ConfigMap, a.Secret, a.Class} {
		if s != "" && !Name(s) {
			return Invalid("invalid reference or container name")
		}
	}
	if slices.Contains(allowed, "image") && !imageName.MatchString(a.Image) {
		return Invalid("image is required")
	}
	if a.TargetPort < 0 || a.TargetPort > 65535 {
		return Invalid("invalid targetPort")
	}
	if slices.Contains(allowed, "port") && (a.Port < 1 || a.Port > 65535) {
		return Invalid("port must be in 1..65535")
	}
	if slices.Contains(allowed, "replicas") && (a.Replicas == nil || *a.Replicas < 0 || *a.Replicas > 10000) {
		return Invalid("replicas must be in 0..10000")
	}
	if err := checkDelivery(a); err != nil {
		return err
	}
	if slices.Contains(allowed, "track") && !Name(a.Track) {
		return Invalid("track is required")
	}
	switch a.Type {
	case "configure":
		if a.ConfigMap == "" && a.Secret == "" {
			return Invalid("configure requires a configMap or secret reference")
		}
	case "config":
		if len(a.Data) == 0 || v.Size(a.Data) > 8192 {
			return Invalid("config requires 1..8192 bytes of non-sensitive data")
		}
		for k := range a.Data {
			if len(validation.IsConfigMapKey(k)) > 0 {
				return Invalid("invalid configuration key %q", k)
			}
		}
	case "ingress":
		if !Name(a.Service) || len(validation.IsDNS1123Subdomain(a.Host)) != 0 || !strings.HasPrefix(a.Path, "/") || len(a.Path) > 512 {
			return Invalid("invalid service, host or path")
		}
	case "wait":
		if a.Seconds <= 0 || a.Seconds > 86400 {
			return Invalid("wait must be in 1..86400 seconds")
		}
	case "job":
		if !Name(a.Template) {
			return Invalid("job requires a registered template name")
		}
	}
	return nil
}

func Needs(plan v.Plan, i int) []string {
	s := plan.Steps[i]
	if s.Needs == nil && i > 0 {
		return []string{plan.Steps[i-1].ID}
	}
	return s.Needs
}
func Index(plan v.Plan, id string) int {
	for i, s := range plan.Steps {
		if s.ID == id {
			return i
		}
	}
	return -1
}
func validPosition(plan v.Plan, pos *v.Position) bool {
	if pos == nil {
		return false
	}
	i := Index(plan, pos.StepID)
	return i >= 0 && pos.Iteration == 1
}
func Plan(plan v.Plan) error {
	if p := plan.Protect; p != nil && (!Name(p.Service) || p.MinReady < 1 || p.MinReady > 10000) {
		return Invalid("protect requires a Service name and minReady in 1..10000")
	}
	if v.Size(plan) > v.MaxPlan {
		return Invalid("plan exceeds %d bytes", v.MaxPlan)
	}
	cost, err := steps(plan)
	if err != nil {
		return err
	}
	if cost > v.MaxAttempts {
		return Invalid("plan permits %d attempts, limit is %d", cost, v.MaxAttempts)
	}
	return nil
}
func steps(plan v.Plan) (int, error) {
	if len(plan.Steps) == 0 || len(plan.Steps) > v.MaxSteps {
		return 0, Invalid("plan requires 1..%d steps", v.MaxSteps)
	}
	seen := map[string]bool{}
	total := 0
	for i, s := range plan.Steps {
		if !stepName.MatchString(s.ID) || seen[s.ID] {
			return 0, Invalid("invalid or duplicate step %q", s.ID)
		}
		needs := Needs(plan, i)
		deps := map[string]bool{}
		for _, d := range needs {
			if !seen[d] || deps[d] {
				return 0, Invalid("step %s requires distinct earlier dependencies, got %s", s.ID, d)
			}
			deps[d] = true
		}
		seen[s.ID] = true
		if s.Retries < 0 || s.Retries > v.MaxRetries || s.Backoff < 0 || s.Backoff > 3600 || s.Timeout < 0 || s.Timeout > 86400 {
			return 0, Invalid("step %s exceeds retry, backoff or timeout limit", s.ID)
		}
		if !slices.Contains([]string{"", "stop", "pause", "rollback"}, s.OnFailure) {
			return 0, Invalid("invalid onFailure in %s", s.ID)
		}
		if err := Action(s.Action); err != nil {
			return 0, Invalid("step %s: %s", s.ID, err)
		}
		if s.Action.SourceRunID != "" {
			return 0, Invalid("historical rollback requires a standalone operation")
		}
		if len(s.RetryOn) > 0 && s.Retries == 0 {
			return 0, Invalid("step %s retryOn requires retries", s.ID)
		}
		for _, code := range s.RetryOn {
			if !slices.Contains([]string{"NOT_FOUND", "TIMEOUT", "EXECUTOR_UNAVAILABLE", "JOB_FAILED"}, code) {
				return 0, Invalid("unsupported retry condition %s", code)
			}
		}
		if s.Action.Type == "rollback" && i != len(plan.Steps)-1 {
			return 0, Invalid("rollback must be the final step")
		}
		total += 1 + s.Retries
	}
	return total, nil
}

func CheckResume(r *v.Run, pos *v.Position) error {
	closing := pos != nil && pos.StepID == "$end" && pos.Iteration == 1
	if !closing && !validPosition(r.Plan, pos) {
		return Invalid("resumeAt must identify a valid step and iteration")
	}
	if closing {
		for _, step := range r.Plan.Steps {
			if !Done(Latest(r, step.ID)) {
				return Invalid("cannot finish with remaining step %s", step.ID)
			}
		}
		return nil
	}
	i := Index(r.Plan, pos.StepID)
	a := Latest(r, pos.StepID)
	if !dependenciesDone(r, i) {
		return Invalid("resumeAt has unmet dependencies")
	}
	if a != nil && (a.State == v.Waiting || a.State == v.Ready || a.RetryAt != nil) && a.Iteration == pos.Iteration {
		return nil
	}
	// A confirmed failure resumes failure handling, never the failed write.
	if a != nil && a.Iteration == pos.Iteration && a.State == v.Failed && a.Evidence != "" && a.OnFailure != "pause" {
		return nil
	}
	if a != nil {
		return Invalid("resume position %s is already executed or unreachable", fmt.Sprint(*pos))
	}
	return nil
}
