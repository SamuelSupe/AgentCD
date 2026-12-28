package controller

import (
	"fmt"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
)

func TestPromotionRequiresSameRouteAndExternalDecision(t *testing.T) {
	now := origin
	e := testEngine(t, memory(), &driver{}, &now)
	route := v.Resource{Kind: "HTTPRoute", Name: "orders"}
	stage := v.Patch{"weight": 5}
	prior := now.Add(-time.Minute)
	r := &v.Run{ID: "run-stage", Release: &v.ReleaseRecord{}, Target: target, Revision: 1, Control: v.Control{Epoch: 1}, Steps: []v.Attempt{
		{Operation: v.Operation{ID: "first", Type: "traffic", Sent: true, State: v.Succeeded, EndedAt: &prior, Change: &v.Change{Resource: route, UID: "1", After: stage}}},
		{Operation: v.Operation{ID: "decision", Type: "decision", State: v.Succeeded}, Decision: "continue", DecidedBy: "agent", DecisionReason: "Change authorized", EvidenceRefs: []string{"ticket:ref"}},
		{Operation: v.Operation{ID: "promote", Type: "traffic", State: v.Started}},
	}}
	rec, state, err := e.target(t.Context(), target, true)
	if err != nil {
		t.Fatal(err)
	}
	state.Run = r
	if _, err = e.save(t.Context(), rec, &state); err != nil {
		t.Fatal(err)
	}
	pct := 50
	task := &executor.Task{Target: target, Action: v.Action{Type: "traffic", Name: route.Name, Traffic: &v.Traffic{Percent: &pct}}, Op: r.Steps[2].Operation}
	gate := &v.TrafficGate{AfterPercent: 5}
	// Exercise both sides of Prepare. A typed nil must never reach the worker.
	if err := e.trafficGate(t.Context(), task, gate); err != nil {
		t.Fatal(err)
	}
	task.Op.Change = &v.Change{Resource: route, UID: "1", Before: stage}
	if err := e.trafficGate(t.Context(), task, gate); err != nil {
		t.Fatal(err)
	}
	task.Op.Change.Before = v.Patch{"weight": 7}
	checkError(t, e.trafficGate(t.Context(), task, gate), "RESOURCE_DRIFT")
	task.Op.Change.Before = stage
	task.Op.Change.UID = "replacement"
	checkError(t, e.trafficGate(t.Context(), task, gate), "RESOURCE_DRIFT")
	task.Op.Change = nil
	row, state, err := e.target(t.Context(), target, false)
	if err != nil {
		t.Fatal(err)
	}
	state.Run.Steps[1].BusinessVerdict = "Inconclusive"
	if _, err = e.save(t.Context(), row, &state); err != nil {
		t.Fatal(err)
	}
	checkError(t, e.trafficGate(t.Context(), task, gate), "GATE_REQUIRED")
}

func TestInterruptedRouteHistoryEndsRollback(t *testing.T) {
	now := origin
	d := &driver{}
	e := testEngine(t, memory(), d, &now)
	gate := applyCommand(t, e, key(now, "review"), once(v.Action{Type: "decision"}))
	ticks(t, e, 2)
	row, state, err := e.target(t.Context(), target, false)
	if err != nil {
		t.Fatal(err)
	}
	r := state.Run
	for i, pair := range [][2]int{{0, 5}, {7, 25}} {
		c := &v.Change{Resource: v.Resource{Kind: "HTTPRoute", Name: "orders"}, UID: "route", Before: v.Patch{"weight": pair[0]}, After: v.Patch{"weight": pair[1]}}
		r.Steps = append(r.Steps, v.Attempt{StepID: fmt.Sprint("manual", i), Manual: true, Revision: 1, Operation: v.Operation{ID: fmt.Sprint("op-", i), Type: "traffic", State: v.Succeeded, Sent: true, Change: c}})
	}
	if _, err = e.save(t.Context(), row, &state); err != nil {
		t.Fatal(err)
	}
	applyCommand(t, e, key(now, "rollback"), v.Command{Kind: "control", Input: v.Input{Control: "rollback", RunID: gate.RunID, BaseRevision: 1, Epoch: 1}})
	ticks(t, e, 7)
	result, err := e.Run(t.Context(), "agent", gate.RunID)
	if err != nil {
		t.Fatal(err)
	}
	last := result.Run.Steps[len(result.Run.Steps)-1]
	if result.RunState != v.Failed || result.Run.Restore.State != v.Failed || last.Code != "RESOURCE_DRIFT" || last.Sent || d.dispatches != 0 {
		t.Fatal(result.RunState, last, d.dispatches)
	}
}
