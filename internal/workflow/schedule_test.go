package workflow

import (
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func run(steps ...v.Step) *v.Run {
	return &v.Run{ID: "run-a", Revision: 1, Plan: v.Plan{Steps: steps}, Control: v.Control{Mode: v.Managed, Epoch: 1, Holder: "owner"}}
}

func TestWriteExclusionAndIndependentBranch(t *testing.T) {
	x, y := 2, 4
	r := run(
		v.Step{ID: "first", Action: v.Action{Type: "scale", Name: "a", Replicas: &x}},
		v.Step{ID: "same", Needs: []string{}, Action: v.Action{Type: "scale", Name: "a", Replicas: &y}},
		v.Step{ID: "other", Needs: []string{}, Action: v.Action{Type: "scale", Name: "b", Replicas: &x}},
		v.Step{ID: "gate", Needs: []string{}, Action: v.Action{Type: "decision"}},
		v.Step{ID: "join", Needs: []string{"same", "other", "gate"}, Action: v.Action{Type: "observe", Name: "a"}},
	)
	now := time.Now()
	lookup := func(a *v.Attempt) v.Step { return r.Plan.Steps[Index(r.Plan, a.StepID)] }
	for range 8 {
		Advance(r, now, lookup)
	}
	if len(r.Steps) != 3 || Latest(r, "same") != nil || Latest(r, "other") == nil || Latest(r, "gate").State != v.Waiting || r.State != v.Running {
		t.Fatalf("incorrect parallel dispatch: %+v", r.Steps)
	}
	Latest(r, "first").State = v.Succeeded
	Advance(r, now, lookup)
	if Latest(r, "same") == nil || Latest(r, "join") != nil {
		t.Fatal("write lock was not released correctly")
	}
	Latest(r, "same").State = v.Succeeded
	Latest(r, "other").State = v.Succeeded
	Advance(r, now, lookup)
	if r.State != v.WaitingDecision {
		t.Fatal("waiting gate lost")
	}
	Latest(r, "gate").State = v.Succeeded
	Advance(r, now, lookup)
	if Latest(r, "join") == nil {
		t.Fatal("join never became runnable")
	}
}

func TestNoNewWritesWhileDraining(t *testing.T) {
	for _, mode := range []string{v.Draining, v.Suspended, v.Delegated} {
		r := run(v.Step{ID: "mutate", Action: v.Action{Type: "restart", Name: "api"}})
		r.Control.Mode = mode
		if Advance(r, time.Now(), nil) || len(r.Steps) != 0 {
			t.Fatalf("unexpected start in %s", mode)
		}
	}
}
func TestTimerDeadlineAndRetryAreAbsolute(t *testing.T) {
	s := v.Step{ID: "delay", Timeout: 2, Retries: 1, Backoff: 5, Action: v.Action{Type: "wait", Seconds: 5}}
	r := run(s)
	lookup := func(a *v.Attempt) v.Step { return s }
	now := time.Unix(10, 0)
	Advance(r, now, lookup)
	Advance(r, now.Add(3*time.Second), lookup)
	if r.Steps[0].State != v.Failed || r.Steps[0].Code != "TIMEOUT" || r.Steps[0].RetryAt == nil {
		t.Fatal("missed timeout")
	}
	if err := CheckResume(r, &v.Position{StepID: "delay", Iteration: 1}); err != nil {
		t.Fatalf("cannot hand back a waiting retry: %v", err)
	}
	Advance(r, now.Add(7*time.Second), lookup)
	if len(r.Steps) != 1 {
		t.Fatal("retry started too early")
	}
	Advance(r, now.Add(8*time.Second), lookup)
	if len(r.Steps) != 2 || r.Steps[1].Number != 2 || r.Steps[1].ID == r.Steps[0].ID {
		t.Fatal("retry did not allocate a fresh operation")
	}
	Advance(r, now.Add(12*time.Second), lookup)
	if r.State != v.Failed {
		t.Fatal("exhausted retries must stop")
	}
	s.Timeout = 10
	r = run(s)
	Advance(r, now, lookup)
	// The service was down past both timestamps. The timer matured first.
	Advance(r, now.Add(30*time.Second), lookup)
	if r.State != v.Completed {
		t.Fatal("successful timer restarted or timed out after recovery")
	}
}
func TestWaitingDecisionDoesNotHideIndependentTimer(t *testing.T) {
	gate := v.Step{ID: "gate", Action: v.Action{Type: "decision"}}
	delay := v.Step{ID: "delay", Needs: []string{}, Timeout: 5, Action: v.Action{Type: "wait", Seconds: 5}}
	r := run(gate, delay)
	lookup := func(a *v.Attempt) v.Step { return r.Plan.Steps[Index(r.Plan, a.StepID)] }
	now := time.Unix(100, 0)
	Advance(r, now, lookup)
	Advance(r, now, lookup)
	Advance(r, now.Add(4*time.Second), lookup)
	if r.State != v.Running {
		t.Fatalf("timer was parked as %s", r.State)
	}
	// An elapsed timer wins when its due time is exactly its deadline.
	Advance(r, now.Add(5*time.Second), lookup)
	if r.State != v.WaitingDecision || !Done(Latest(r, "delay")) {
		t.Fatalf("state=%s, attempts=%+v", r.State, r.Steps)
	}
}

func TestResumeRespectsUnfinishedDependencies(t *testing.T) {
	r := run(v.Step{ID: "check", Action: v.Action{Type: "decision"}}, v.Step{ID: "deploy", Action: v.Action{Type: "restart", Name: "orders"}})
	now := time.Now()
	r.Steps = []v.Attempt{Start(r, r.Plan.Steps[0], 1, 1, 1, "agent", now)}
	if CheckResume(r, &v.Position{StepID: "$end", Iteration: 1}) == nil || CheckResume(r, &v.Position{StepID: "deploy", Iteration: 1}) == nil {
		t.Fatal("resume bypassed the open gate")
	}
	r.Steps[0].State = v.Succeeded
	if err := CheckResume(r, &v.Position{StepID: "deploy", Iteration: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceObservationWaitsForSelectorWrite(t *testing.T) {
	r := run(
		v.Step{ID: "route", Action: v.Action{Type: "service", Name: "orders", Track: "next", Port: 8080}},
		v.Step{ID: "backend", Needs: []string{}, Action: v.Action{Type: "endpoints", Name: "orders"}},
	)
	lookup := func(a *v.Attempt) v.Step { return r.Plan.Steps[Index(r.Plan, a.StepID)] }
	now := time.Now()
	Advance(r, now, lookup)
	Advance(r, now, lookup)
	if Latest(r, "backend") != nil {
		t.Fatal("observed the service before its in-flight write finished")
	}
	Latest(r, "route").State = v.Succeeded
	Advance(r, now, lookup)
	if Latest(r, "backend") == nil {
		t.Fatal("service observation was not released")
	}
}

func TestActionOptionalFields(t *testing.T) {
	zero := 0
	for _, a := range []v.Action{
		{Type: "scale", Name: "api", Replicas: &zero},
		{Type: "observe", Name: "api", Data: map[string]string{}},
	} {
		if err := Action(a); err != nil {
			t.Errorf("rejected valid %s: %v", a.Type, err)
		}
	}
	for _, a := range []v.Action{
		{Type: "observe", Name: "api", Replicas: &zero},
		{Type: "restart", Name: "api", Data: map[string]string{"X": "1"}},
		{Type: "decision", Track: "green"},
		{Type: "job", Template: "health", Image: "untrusted"},
	} {
		if err := Action(a); err == nil {
			t.Errorf("accepted unrelated fields for %s", a.Type)
		}
	}
}
