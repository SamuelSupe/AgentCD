package controller

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
)

type invPropPolicy struct {
	mu   sync.RWMutex
	deny map[[2]string]bool
}

func newInvPropPolicy() *invPropPolicy {
	return &invPropPolicy{deny: map[[2]string]bool{}}
}

func (p *invPropPolicy) setDeny(who, act string, denied bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if denied {
		p.deny[[2]string{who, act}] = true
	} else {
		delete(p.deny, [2]string{who, act})
	}
}

func (p *invPropPolicy) Check(_ context.Context, who string, _ v.Target, a v.Action) (policy.Grant, error) {
	p.mu.RLock()
	denied := p.deny[[2]string{who, a.Type}]
	p.mu.RUnlock()
	if denied {
		return policy.Grant{}, v.Err(403, "FORBIDDEN", "denied %s:%s", who, a.Type)
	}
	return policy.Grant{Version: "pol-v1"}, nil
}

type invPropDriver struct {
	appDriver
	mu        sync.Mutex
	onPrepare func(ctx context.Context, task *executor.Task) error
	onExecute func(ctx context.Context, task *executor.Task, recovering bool)
	onObserve func() (v.Inspection, error)
}

func (d *invPropDriver) Prepare(ctx context.Context, task *executor.Task) error {
	d.mu.Lock()
	fn := d.onPrepare
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, task)
	}
	return nil
}

func (d *invPropDriver) Execute(ctx context.Context, task *executor.Task, recovering bool) {
	d.mu.Lock()
	fn := d.onExecute
	d.mu.Unlock()
	if fn != nil {
		fn(ctx, task, recovering)
		return
	}
	d.appDriver.Execute(ctx, task, recovering)
}

func (d *invPropDriver) ObserveStable(context.Context, v.Application, v.VersionRef) (v.Inspection, error) {
	d.mu.Lock()
	fn := d.onObserve
	d.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return v.Inspection{Status: "Healthy", Health: "Healthy", Differences: []v.Difference{}}, nil
}

func (d *invPropDriver) RepairStable(context.Context, v.Application, v.VersionRef, v.Inspection, string, func() error) (*v.Inspection, error) {
	return nil, nil
}

type invPropHook struct {
	mu      sync.Mutex
	route   string
	enabled bool
	failMsg string
}

func (h *invPropHook) Matches(v.Target, string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.enabled
}

func (h *invPropHook) Route() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.route
}

func (h *invPropHook) DeliverEvent(context.Context, string, v.Target, v.DeliveryEvent) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.failMsg
}

func (h *invPropHook) MaxAttempts() int { return 2 }

func invPropBlueGreenApp(mode string, ttlSeconds, decTimeout int) v.Application {
	app := managedApp()
	app.Strategy = "blueGreen"
	app.Route = nil
	app.Percentages = nil
	app.Risk.MaxStepPercent = 100
	app.Risk.DecisionTimeoutSeconds = decTimeout
	app.Risk.OnDecisionTimeout = "pause"
	app.Risk.OnBreach = "pause"
	app.Approval = v.ApprovalPolicy{
		Mode:       mode,
		TTLSeconds: ttlSeconds,
		StartUTC:   "00:00",
		EndUTC:     "23:59",
	}
	return app
}

// TestProperty_CE5_RollbackResumeRefreshesDeadline verifies CE-5 (INV-SM-RESUME-DEADLINE rollback):
// For randomized pause durations Delta in [301s, 24h] on paused v.Ready rollback attempts,
// advanceRestore refreshes StartedAt == resumeTime and Deadline == resumeTime + 300s so
// rollback executes cleanly and succeeds without TIMEOUT.
func TestProperty_CE5_RollbackResumeRefreshesDeadline(t *testing.T) {
	rng := rand.New(rand.NewPCG(5051, 2026))
	deltas := []time.Duration{
		301 * time.Second,
		600 * time.Second,
		time.Hour,
		12 * time.Hour,
		24 * time.Hour,
	}
	for range 20 {
		deltas = append(deltas, time.Duration(301+rng.IntN(86400-301))*time.Second)
	}

	for trial, delta := range deltas {
		ctx, now, db := t.Context(), origin, memory()
		var clockMu sync.Mutex
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advanceClock := func(d time.Duration) time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			now = now.Add(d)
			return now
		}

		rbPrepHit := make(chan struct{}, 1)
		releasePrep := make(chan struct{})
		var observedStart, observedDL time.Time
		var rbExecuted int
		rep := 3

		drv := &invPropDriver{
			onPrepare: func(_ context.Context, task *executor.Task) error {
				if task.Undo != nil {
					select {
					case rbPrepHit <- struct{}{}:
					default:
					}
					<-releasePrep
					task.Op.Change = &v.Change{
						Resource: task.Undo.Resource,
						UID:      task.Undo.UID,
						Before:   task.Undo.After,
						After:    task.Undo.Before,
						Marker:   task.Op.ID,
					}
					return nil
				}
				task.Op.Change = &v.Change{
					Resource: v.Resource{Kind: "Deployment", Name: "orders"},
					UID:      "dep-uid-1",
					Before:   v.Patch{"replicas": int64(2)},
					After:    v.Patch{"replicas": int64(3)},
					Marker:   task.Op.ID,
				}
				return nil
			},
			onExecute: func(_ context.Context, task *executor.Task, _ bool) {
				if task.Undo != nil {
					rbExecuted++
					observedStart = task.Op.StartedAt
					if task.Op.Deadline != nil {
						observedDL = *task.Op.Deadline
					}
				}
				executor.Succeed(&task.Op, map[string]any{"ok": true})
			},
		}

		e := New(db, newInvPropPolicy(), drv)
		e.Clock = getNow
		if err := e.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		e.Ready.Store(true)

		// 1. Run a forward mutating operation to completion so rollback has a recorded write.
		res, err := e.Submit(ctx, "alice", key(getNow(), fmt.Sprintf("fwd-%d", trial)), once(v.Action{Type: "scale", Name: "orders", Replicas: &rep}))
		if err != nil {
			t.Fatalf("trial %d forward submit: %v", trial, err)
		}
		ticks(t, e, 3)
		res, err = e.Run(ctx, "alice", res.RunID)
		if err != nil || !res.Run.Finished() || res.RunState != v.Completed {
			t.Fatalf("trial %d forward not completed: %v %+v", trial, err, res.Run)
		}

		// 2. Initiate rollback and freeze the rollback attempt in Prepare (Sent == false).
		res, err = e.Submit(ctx, "alice", key(getNow(), fmt.Sprintf("rb-%d", trial)), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, Control: "rollback"},
		})
		if err != nil {
			t.Fatalf("trial %d rollback submit: %v", trial, err)
		}
		e.Tick(ctx) // completes rollback handoff + starts rollback attempt
		e.Tick(ctx) // spawns rollback worker
		<-rbPrepHit

		// 3. Pause while rollback attempt is still unsent -> freezeAttempt sets v.Ready.
		advanceClock(time.Second)
		res, _ = e.Run(ctx, "alice", res.RunID)
		if _, err := e.Submit(ctx, "alice", key(getNow(), fmt.Sprintf("pause-%d", trial)), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, Control: "pause"},
		}); err != nil {
			t.Fatalf("trial %d pause: %v", trial, err)
		}
		close(releasePrep)
		e.workers.Wait()
		ticks(t, e, 2)

		paused, err := e.Run(ctx, "alice", res.RunID)
		if err != nil {
			t.Fatalf("trial %d read paused: %v", trial, err)
		}
		rbStep := lastStep(paused.Run.Steps, func(a *v.Attempt) bool { return a.UndoOf != "" })
		if paused.Run.Control.Mode != v.Suspended || rbStep == nil || rbStep.State != v.Ready {
			t.Fatalf("trial %d: expected Suspended with Ready rollback step, got mode=%s step=%+v", trial, paused.Run.Control.Mode, rbStep)
		}

		// 4. Advance clock by Delta in [301s, 24h] (past original 300s rollback deadline) and resume!
		resumeTime := advanceClock(delta)
		drv.mu.Lock()
		drv.onPrepare = func(_ context.Context, task *executor.Task) error {
			if task.Undo != nil {
				task.Op.Change = &v.Change{
					Resource: task.Undo.Resource,
					UID:      task.Undo.UID,
					Before:   task.Undo.After,
					After:    task.Undo.Before,
					Marker:   task.Op.ID,
				}
			}
			return nil
		}
		drv.mu.Unlock()

		if _, err := e.Submit(ctx, "alice", key(getNow(), fmt.Sprintf("resume-%d", trial)), v.Command{
			Kind: "control",
			Input: v.Input{
				RunID: res.RunID, BaseRevision: paused.Revision, Epoch: paused.Epoch,
				Control: "resume", ResumeAt: &v.Position{StepID: "rollback", Iteration: 1},
			},
		}); err != nil {
			t.Fatalf("trial %d resume: %v", trial, err)
		}
		ticks(t, e, 4)

		done, err := e.Run(ctx, "alice", res.RunID)
		if err != nil {
			t.Fatalf("trial %d read done: %v", trial, err)
		}
		if rbExecuted != 1 || done.Run.Restore == nil || done.Run.Restore.State != v.Completed || done.RunState != v.Completed {
			t.Fatalf("CE-5 rollback violation trial %d (delta=%v): executed=%d restore=%+v state=%s steps=%+v",
				trial, delta, rbExecuted, done.Run.Restore, done.RunState, done.Run.Steps)
		}
		if !observedStart.Equal(resumeTime) || !observedDL.Equal(resumeTime.Add(300*time.Second)) {
			t.Fatalf("CE-5 rollback deadline not refreshed trial %d (delta=%v): start=%v dl=%v want start=%v dl=%v",
				trial, delta, observedStart, observedDL, resumeTime, resumeTime.Add(300*time.Second))
		}
	}
}

// TestProperty_CE6_SoDNoReviewerBecomesHolder verifies CE-6 (INV-AUTH-SOD-TAKEOVER):
// Across randomized subject permutations, ApprovalPolicy.Mode in {independent, dual},
// and randomized takeover/handback/resume/coordinate sequences, NO proposal reviewer
// in r.Release.Approval.Votes can EVER become r.Control.Holder of a forward release
// (always rejected with 403 SELF_APPROVAL).
func TestProperty_CE6_SoDNoReviewerBecomesHolder(t *testing.T) {
	rng := rand.New(rand.NewPCG(6061, 2026))
	subjects := []string{"alice", "bob", "charlie", "dave"}

	for _, mode := range []string{"independent", "dual"} {
		for trial := range 12 {
			ctx, now, db := t.Context(), origin, memory()
			perm := append([]string(nil), subjects...)
			rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
			proposer, rev1, rev2, operator := perm[0], perm[1], perm[2], perm[3]
			reviewers := []string{rev1}
			if mode == "dual" {
				reviewers = []string{rev1, rev2}
			}

			app := invPropBlueGreenApp(mode, 600, 600)
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

			e := testEngine(t, db, &invPropDriver{}, &now)
			e.Policy = newInvPropPolicy()

			plan, err := e.ReleasePlan(ctx, proposer, target, "v1")
			if err != nil || !plan.Allowed {
				t.Fatalf("mode=%s trial=%d plan: %v %+v", mode, trial, err, plan.Findings)
			}
			prop, err := e.Submit(ctx, proposer, key(now, "prop"), v.Command{
				Kind:  "propose",
				Input: v.Input{Target: &target, Mode: "release", ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, Reason: "ship", EvidenceRefs: []string{"ci/1"}},
			})
			if err != nil {
				t.Fatalf("propose: %v", err)
			}
			for i, rev := range reviewers {
				if _, err := e.Submit(ctx, rev, key(now, fmt.Sprintf("rev-%d", i)), v.Command{
					Kind:  "review",
					Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "lgtm"},
				}); err != nil {
					t.Fatalf("review by %s: %v", rev, err)
				}
			}
			rel, err := e.Submit(ctx, proposer, key(now, "sub"), v.Command{
				Kind:  "release",
				Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest},
			})
			if err != nil {
				t.Fatalf("submit release: %v", err)
			}
			ticks(t, e, 10) // advance to review100 (WaitingDecision)

			assertSoD := func(step string) *v.Run {
				t.Helper()
				cur, err := e.Run(ctx, proposer, rel.RunID)
				if err != nil {
					t.Fatalf("%s: read run: %v", step, err)
				}
				r := cur.Run
				if r.Restore == nil && r.Release != nil && r.Release.Approval != nil {
					if hasVoted(r.Release.Approval.Votes, r.Control.Holder) {
						t.Fatalf("CE-6 SoD VIOLATION (%s, mode=%s, trial=%d): proposal reviewer %q became Holder!",
							step, mode, trial, r.Control.Holder)
					}
				}
				return r
			}

			seq := 0
			nextKey := func(p string) string {
				seq++
				return key(now, fmt.Sprintf("%s-%d", p, seq))
			}

			// Run 12 randomized adversarial takeover/coordinate/handback/resume steps!
			for step := range 12 {
				r := assertSoD(fmt.Sprintf("before-%d", step))
				if r.Finished() {
					break
				}
				rev := reviewers[rng.IntN(len(reviewers))]
				switch rng.IntN(6) {
				case 0: // Proposal reviewer attempts run_control(takeover) -> MUST fail 403 SELF_APPROVAL!
					_, err := e.Submit(ctx, rev, nextKey("rev-take"), v.Command{
						Kind:  "control",
						Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Control: "takeover"},
					})
					checkError(t, err, "SELF_APPROVAL")
				case 1: // Proposal reviewer attempts run_coordinate(claim) -> MUST fail SELF_APPROVAL (or ASSIGNMENT_CHANGED if already claimed)!
					_, err := e.Submit(ctx, rev, nextKey("rev-claim"), v.Command{
						Kind:  "coordinate",
						Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Mode: "claim", Reason: "steal"},
					})
					if err == nil {
						t.Fatalf("CE-6 VIOLATION: reviewer %s claimed run via coordinate", rev)
					}
					var fault *v.Error
					if !isCode(err, &fault, "SELF_APPROVAL", "ASSIGNMENT_CHANGED") {
						t.Fatalf("unexpected error for reviewer claim: %v", err)
					}
				case 2: // Independent operator takes over -> succeeds if not already Delegated to operator.
					if !(r.Control.Mode == v.Delegated && r.Control.Holder == operator) {
						if _, err := e.Submit(ctx, operator, nextKey("op-take"), v.Command{
							Kind:  "control",
							Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Control: "takeover"},
						}); err != nil {
							t.Fatalf("operator takeover failed: %v", err)
						}
						ticks(t, e, 2)
					}
				case 3: // Current holder hands back or resumes (returns to Managed).
					switch r.Control.Mode {
					case v.Delegated:
						if _, err := e.Submit(ctx, r.Control.Holder, nextKey("hb"), v.Command{
							Kind: "control",
							Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch,
								Control: "handback", ResumeAt: &v.Position{StepID: "review100", Iteration: 1}},
						}); err != nil {
							t.Fatalf("handback failed: %v", err)
						}
						ticks(t, e, 2)
					case v.Suspended:
						if r.Control.Assignment == nil || assigned(r.Control, now) && r.Control.Assignment.Owner == r.Control.Holder {
							if _, err := e.Submit(ctx, r.Control.Holder, nextKey("res"), v.Command{
								Kind: "control",
								Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch,
									Control: "resume", ResumeAt: &v.Position{StepID: "review100", Iteration: 1}},
							}); err != nil {
								t.Fatalf("resume failed: %v", err)
							}
							ticks(t, e, 2)
						}
					case v.Managed:
						if r.Control.Assignment == nil || assigned(r.Control, now) && r.Control.Assignment.Owner == r.Control.Holder {
							if _, err := e.Submit(ctx, r.Control.Holder, nextKey("pause"), v.Command{
								Kind:  "control",
								Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Control: "pause"},
							}); err != nil {
								t.Fatalf("pause failed: %v", err)
							}
							ticks(t, e, 2)
						}
					}
				case 4: // Holder claims via coordinate and tries to offer to proposal reviewer -> MUST fail 403 ASSIGNEE_INELIGIBLE!
					if r.Control.Mode == v.Managed && r.State == v.WaitingDecision && !assigned(r.Control, now) {
						cr, err := e.Submit(ctx, r.Control.Holder, nextKey("claim"), v.Command{
							Kind:  "coordinate",
							Input: v.Input{RunID: r.ID, BaseRevision: r.Revision, Epoch: r.Control.Epoch, Mode: "claim", LeaseSeconds: 30, Reason: "coord"},
						})
						if err != nil {
							t.Fatalf("holder claim failed: %v", err)
						}
						_, offerErr := e.Submit(ctx, cr.Run.Control.Holder, nextKey("offer-rev"), v.Command{
							Kind:  "coordinate",
							Input: v.Input{RunID: r.ID, BaseRevision: cr.Revision, Epoch: cr.Epoch, Mode: "offer", Assignee: rev, Reason: "handoff to reviewer"},
						})
						checkError(t, offerErr, "ASSIGNEE_INELIGIBLE")
						// Release claim so subsequent transitions stay clean.
						_, _ = e.Submit(ctx, cr.Run.Control.Holder, nextKey("rel-claim"), v.Command{
							Kind:  "coordinate",
							Input: v.Input{RunID: r.ID, BaseRevision: cr.Revision, Epoch: cr.Epoch, Mode: "release", Reason: "done"},
						})
					}
				case 5: // Direct runHandoff defense-in-depth check: even if a Handoff pointed at rev, runHandoff rejects SELF_APPROVAL!
					cp := clone(*r)
					cp.Control.Mode = v.Draining
					cp.Control.Handoff = &v.Handoff{To: v.Delegated, Subject: rev, Revision: cp.Revision, Required: []string{"control", "takeover"}}
					if err := e.completeHandoff(ctx, &cp, now); err == nil {
						t.Fatalf("CE-6 VIOLATION: completeHandoff accepted proposal reviewer %s", rev)
					} else {
						checkError(t, err, "SELF_APPROVAL")
					}
				}
				assertSoD(fmt.Sprintf("after-%d", step))
			}
		}
	}
}

func isCode(err error, dst **v.Error, codes ...string) bool {
	if err == nil {
		return false
	}
	f := errClient(err)
	if f == nil {
		return false
	}
	*dst = f
	return slices.Contains(codes, f.Code)
}

// TestProperty_CE7_ContinueClearsAssignmentNoLockout verifies CE-7 (INV-CTRL-COORD-LOCKOUT):
// Over randomized gate leaseSeconds in [1..60] and elapsed times > leaseSeconds after
// run_decide(continue) while r.State == Running, r.Control.Assignment is cleared on
// continue and the active Holder can ALWAYS pause or cancel while Running.
func TestProperty_CE7_ContinueClearsAssignmentNoLockout(t *testing.T) {
	rng := rand.New(rand.NewPCG(7071, 2026))

	for trial := range 40 {
		ctx, now, db := t.Context(), origin, memory()
		var clockMu sync.Mutex
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		step2Started := make(chan struct{}, 1)
		releaseStep2 := make(chan struct{})
		drv := &invPropDriver{
			onExecute: func(_ context.Context, task *executor.Task, _ bool) {
				if task.Action.Type == "ready" {
					select {
					case step2Started <- struct{}{}:
					default:
					}
					<-releaseStep2
				}
				executor.Succeed(&task.Op, map[string]any{"ready": true})
			},
		}
		e := New(db, newInvPropPolicy(), drv)
		e.Clock = getNow
		if err := e.Recover(ctx); err != nil {
			t.Fatal(err)
		}
		e.Ready.Store(true)

		plan := v.Plan{Steps: []v.Step{
			{ID: "gate", Action: v.Action{Type: "decision"}},
			{ID: "work", Action: v.Action{Type: "ready", Name: "orders"}},
		}}
		res := seedPlan(t, e, key(getNow(), fmt.Sprintf("seed-%d", trial)), target, plan)
		ticks(t, e, 2)
		res, _ = e.Run(ctx, "agent", res.RunID)

		// Cover full [1..60]: 1..4 are rejected by ValidateCommand (minimum 5) and tested via
		// direct seeded assignment, while 5..60 go through full e.Submit(coordinate, claim).
		leaseSec := 1 + rng.IntN(60)
		if trial < 4 {
			leaseSec = trial + 1
		}
		if leaseSec < 5 {
			_, err := e.Submit(ctx, "agent", key(getNow(), "bad-lease"), v.Command{
				Kind:  "coordinate",
				Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, Mode: "claim", LeaseSeconds: leaseSec, Reason: "short"},
			})
			checkError(t, err, "INVALID_PLAN")
			// Seed short Assignment directly on TargetState to still verify continue clears it.
			row, st, err := e.target(ctx, target, false)
			if err != nil {
				t.Fatal(err)
			}
			st.Run.Control.Assignment = &v.Assignment{Owner: "agent", Status: "Claimed", Until: getNow().Add(time.Duration(leaseSec) * time.Second), Reason: "short"}
			row, err = e.save(ctx, row, &st)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = e.project(ctx, row, &st); err != nil {
				t.Fatal(err)
			}
			res, _ = e.Run(ctx, "agent", res.RunID)
		} else {
			var err error
			res, err = e.Submit(ctx, "agent", key(getNow(), "claim"), v.Command{
				Kind:  "coordinate",
				Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, Mode: "claim", LeaseSeconds: leaseSec, Reason: "gate owner"},
			})
			if err != nil {
				t.Fatalf("trial %d claim(lease=%d): %v", trial, leaseSec, err)
			}
		}
		if res.Run.Control.Assignment == nil {
			t.Fatalf("trial %d: expected non-nil Assignment before continue", trial)
		}

		// Continue the gate -> Assignment MUST be cleared immediately!
		res, err := e.Submit(ctx, "agent", key(getNow(), "cont"), v.Command{
			Kind:  "decide",
			Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, StepID: "gate", Iteration: 1, Decision: "continue"},
		})
		if err != nil {
			t.Fatalf("trial %d continue: %v", trial, err)
		}
		if res.Run.Control.Assignment != nil || res.RunState != v.Running {
			t.Fatalf("CE-7 VIOLATION trial %d: Assignment=%+v state=%s after continue, want nil/Running",
				trial, res.Run.Control.Assignment, res.RunState)
		}

		e.Tick(ctx)
		<-step2Started

		// Advance time strictly past original leaseSec while step 2 is Running.
		elapsed := time.Duration(leaseSec+1+rng.IntN(600)) * time.Second
		clockMu.Lock()
		now = now.Add(elapsed)
		clockMu.Unlock()

		ctrl := "pause"
		if trial%2 == 1 {
			ctrl = "cancel"
		}
		res, _ = e.Run(ctx, "agent", res.RunID)
		_, ctrlErr := e.Submit(ctx, "agent", key(getNow(), ctrl), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: res.RunID, BaseRevision: res.Revision, Epoch: res.Epoch, Control: ctrl},
		})
		close(releaseStep2)
		e.workers.Wait()
		if ctrlErr != nil {
			t.Fatalf("CE-7 VIOLATION trial %d (lease=%ds, elapsed=%v): Holder locked out of %s while Running: %v",
				trial, leaseSec, elapsed, ctrl, ctrlErr)
		}
		ticks(t, e, 2)
		finalRes, _ := e.Run(ctx, "agent", res.RunID)
		if ctrl == "pause" && finalRes.Run.Control.Mode != v.Suspended {
			t.Fatalf("trial %d: expected Suspended after pause, got %s", trial, finalRes.Run.Control.Mode)
		}
		if ctrl == "cancel" && finalRes.RunState != v.Cancelled {
			t.Fatalf("trial %d: expected Cancelled after cancel, got %s", trial, finalRes.RunState)
		}
	}
}

// TestProperty_CE8_ExpiredGateVoteRefreshAndStickyReject verifies CE-8 (INV-AUTH-GATE-REFRESH)
// AND BUG-11 (sticky gate rejection):
// Over randomized TTLSeconds < DecisionTimeoutSeconds and elapsed times t in (TTL, Deadline),
// describe/actions still advertise run_review and fresh independent votes reset expired votes
// to reach "Approved" before Deadline — while "Rejected" stays sticky and non-refreshable!
func TestProperty_CE8_ExpiredGateVoteRefreshAndStickyReject(t *testing.T) {
	rng := rand.New(rand.NewPCG(8081, 2026))

	launchToGate := func(t *testing.T, mode string, ttl, decTimeout int) (*Engine, *time.Time, v.Response) {
		t.Helper()
		ctx, now, db := t.Context(), origin, memory()
		app := invPropBlueGreenApp(mode, ttl, decTimeout)
		fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
		e := testEngine(t, db, &invPropDriver{}, &now)
		e.Policy = newInvPropPolicy()

		plan, err := e.ReleasePlan(ctx, "alice", target, "v1")
		if err != nil || !plan.Allowed {
			t.Fatalf("plan: %v %+v", err, plan.Findings)
		}
		prop, err := e.Submit(ctx, "alice", key(now, "prop"), v.Command{
			Kind:  "propose",
			Input: v.Input{Target: &target, Mode: "release", ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, Reason: "ship", EvidenceRefs: []string{"ci/1"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		propRevs := []string{"bob"}
		if mode == "dual" {
			propRevs = []string{"bob", "charlie"}
		}
		for _, r := range propRevs {
			if _, err := e.Submit(ctx, r, key(now, "rev-"+r), v.Command{
				Kind:  "review",
				Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "ok"},
			}); err != nil {
				t.Fatal(err)
			}
		}
		rel, err := e.Submit(ctx, "alice", key(now, "rel"), v.Command{
			Kind:  "release",
			Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest},
		})
		if err != nil {
			t.Fatal(err)
		}
		ticks(t, e, 10)
		rel, err = e.Run(ctx, "alice", rel.RunID)
		if err != nil {
			t.Fatal(err)
		}
		return e, &now, rel
	}

	// Part A: Expired vote TTL < Deadline -> refreshable via run_review!
	for trial := range 20 {
		ctx := t.Context()
		mode := "independent"
		if trial%2 == 1 {
			mode = "dual"
		}
		ttl := 30 + rng.IntN(271)                       // [30..300]
		decTimeout := ttl + 60 + rng.IntN(1741)         // [ttl+60 .. ttl+1800]
		elapsed := ttl + 1 + rng.IntN(decTimeout-ttl-5) // strictly in (ttl, decTimeout)

		e, now, rel := launchToGate(t, mode, ttl, decTimeout)
		g0 := e.gateReviews(rel.Run)[0]

		// Cast initial vote at t0.
		if _, err := e.Submit(ctx, "bob", key(*now, "vote-0"), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
				StepID: g0.StepID, Iteration: g0.Iteration, ApprovalDigest: g0.Digest,
				Mode: "approve", Reason: "initial", EvidenceRefs: []string{"m/0"},
			},
		}); err != nil {
			t.Fatalf("trial %d initial vote: %v", trial, err)
		}

		// Advance clock past TTLSeconds while remaining strictly before Deadline.
		*now = now.Add(time.Duration(elapsed) * time.Second)
		rel, _ = e.Run(ctx, "alice", rel.RunID)
		gExp := e.gateReviews(rel.Run)[0]
		if gExp.Status != "Expired" || !now.Before(*gExp.Deadline) {
			t.Fatalf("trial %d: expected Expired before Deadline, got status=%s now=%v dl=%v", trial, gExp.Status, *now, gExp.Deadline)
		}

		// Verify describe/actions STILL advertise run_review to independent reviewer "dave"!
		var desc v.Response
		e.describe(ctx, e.Policy, "dave", rel.Run, &desc)
		acts := e.actions(ctx, e.Policy, "dave", rel.Run, desc.Next)
		if !slices.Contains(desc.Next, "run_review") || !slices.ContainsFunc(acts, func(a invocation) bool { return a.Tool == "run_review" }) {
			t.Fatalf("CE-8 VIOLATION trial %d: describe/actions stopped advertising run_review on Expired gate before Deadline (next=%v)", trial, desc.Next)
		}

		// Fresh vote #1 (even by "bob" whose earlier vote expired!) resets expired Votes and succeeds!
		refreshRevs := []string{"bob"}
		if mode == "dual" {
			refreshRevs = []string{"bob", "dave"}
		}
		for i, rev := range refreshRevs {
			if _, err := e.Submit(ctx, rev, key(*now, fmt.Sprintf("fresh-%d", i)), v.Command{
				Kind: "vote",
				Input: v.Input{
					RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
					StepID: gExp.StepID, Iteration: gExp.Iteration, ApprovalDigest: gExp.Digest,
					Mode: "approve", Reason: "refreshed", EvidenceRefs: []string{"m/1"},
				},
			}); err != nil {
				t.Fatalf("CE-8 VIOLATION trial %d (mode=%s, ttl=%d, elapsed=%d, dl=%d): fresh vote by %s failed: %v",
					trial, mode, ttl, elapsed, decTimeout, rev, err)
			}
		}

		rel, _ = e.Run(ctx, "alice", rel.RunID)
		gFresh := e.gateReviews(rel.Run)[0]
		if gFresh.Status != "Approved" || len(gFresh.Votes) != len(refreshRevs) || !gFresh.Votes[0].At.Equal(*now) {
			t.Fatalf("trial %d: expected Approved with %d fresh votes at %v, got %+v", trial, len(refreshRevs), *now, gFresh)
		}
		// Continuing after refresh succeeds!
		if _, err := e.Submit(ctx, "alice", key(*now, "continue"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
				StepID: gFresh.StepID, Iteration: gFresh.Iteration,
				Decision: "continue", Reason: "approved", EvidenceRefs: []string{"m/1"}, BusinessVerdict: "Passed",
			},
		}); err != nil {
			t.Fatalf("trial %d continue after refresh failed: %v", trial, err)
		}
	}

	// Part B (BUG-11): "Rejected" gate MUST stay sticky and non-refreshable even after TTL AND epoch change!
	for trial := range 10 {
		ctx := t.Context()
		mode := "independent"
		if trial%2 == 1 {
			mode = "dual"
		}
		ttl := 30 + rng.IntN(120)
		decTimeout := ttl + 300
		e, now, rel := launchToGate(t, mode, ttl, decTimeout)
		g0 := e.gateReviews(rel.Run)[0]

		if _, err := e.Submit(ctx, "bob", key(*now, "reject"), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
				StepID: g0.StepID, Iteration: g0.Iteration, ApprovalDigest: g0.Digest,
				Mode: "reject", Reason: "regression detected", EvidenceRefs: []string{"err/1"},
			},
		}); err != nil {
			t.Fatalf("trial %d reject: %v", trial, err)
		}

		// Advance past TTLSeconds AND bump Epoch via coordinate(claim) to test digest rotation!
		*now = now.Add(time.Duration(ttl+15) * time.Second)
		rel, _ = e.Run(ctx, "alice", rel.RunID)
		rel, err := e.Submit(ctx, "alice", key(*now, "coord-bump"), v.Command{
			Kind:  "coordinate",
			Input: v.Input{RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch, Mode: "claim", LeaseSeconds: 60, Reason: "check"},
		})
		if err != nil {
			t.Fatalf("trial %d coordinate: %v", trial, err)
		}
		gSticky := e.gateReviews(rel.Run)[0]
		if gSticky.Status != "Rejected" {
			t.Fatalf("BUG-11 VIOLATION trial %d: Rejected gate became %q after TTL + epoch bump!", trial, gSticky.Status)
		}
		var desc v.Response
		e.describe(ctx, e.Policy, "dave", rel.Run, &desc)
		if slices.Contains(desc.Next, "run_review") {
			t.Fatalf("BUG-11 VIOLATION trial %d: describe advertised run_review on sticky Rejected gate", trial)
		}
		_, voteErr := e.Submit(ctx, "dave", key(*now, "retry-approve"), v.Command{
			Kind: "vote",
			Input: v.Input{
				RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
				StepID: gSticky.StepID, Iteration: gSticky.Iteration, ApprovalDigest: gSticky.Digest,
				Mode: "approve", Reason: "override attempt", EvidenceRefs: []string{"m/2"},
			},
		})
		checkError(t, voteErr, "APPROVAL_STALE")
		_, contErr := e.Submit(ctx, "alice", key(*now, "cont-rejected"), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: rel.RunID, BaseRevision: rel.Revision, Epoch: rel.Epoch,
				StepID: gSticky.StepID, Iteration: gSticky.Iteration,
				Decision: "continue", Reason: "force", EvidenceRefs: []string{"m/2"}, BusinessVerdict: "Passed",
			},
		})
		checkError(t, contErr, "APPROVAL_REQUIRED")
	}
}

// TestProperty_CE10_DrainingUnknownAdminTakeoverAndResolve verifies CE-10 (INV-CTRL-DRAIN-DEADLOCK):
// Across non-expiry Draining handoffs (cancel, pause, takeover) blocked by v.Unknown where the
// original holder/handoff subject loses resolve, an independent admin with
// {read, control, takeover, replace, resolve} (and not violating SoD) can ALWAYS take over
// and resolve the blocker.
func TestProperty_CE10_DrainingUnknownAdminTakeoverAndResolve(t *testing.T) {
	rng := rand.New(rand.NewPCG(1010, 2026))
	controls := []string{"cancel", "pause", "takeover"}
	resolutions := []string{v.Failed, v.Succeeded}

	for trial := range 30 {
		ctx, now, db := t.Context(), origin, memory()
		pol := newInvPropPolicy()
		drv := &invPropDriver{
			onExecute: func(_ context.Context, task *executor.Task, _ bool) {
				executor.Unknown(&task.Op, "ambiguous transport failure")
			},
		}
		e := testEngine(t, db, drv, &now)
		e.Policy = pol

		// Mix standalone operations (20 trials) and approved managed releases (10 trials for SoD check).
		var runRes v.Response
		var proposalReviewer string
		if trial < 10 {
			proposalReviewer = "rev"
			app := invPropBlueGreenApp("independent", 600, 600)
			fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
			plan, err := e.ReleasePlan(ctx, "alice", target, "v1")
			if err != nil || !plan.Allowed {
				t.Fatalf("trial %d plan: %v", trial, err)
			}
			prop, err := e.Submit(ctx, "alice", key(now, "prop"), v.Command{
				Kind:  "propose",
				Input: v.Input{Target: &target, Mode: "release", ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, Reason: "ship", EvidenceRefs: []string{"ci/1"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.Submit(ctx, proposalReviewer, key(now, "rev"), v.Command{
				Kind:  "review",
				Input: v.Input{Target: &target, Mode: "approve", ApprovalDigest: prop.Run.Approval.Digest, Reason: "ok"},
			}); err != nil {
				t.Fatal(err)
			}
			var err2 error
			runRes, err2 = e.Submit(ctx, "alice", key(now, "rel"), v.Command{
				Kind:  "release",
				Input: v.Input{Target: &target, ReleaseVersion: "v1", PreviewDigest: plan.PreviewDigest, ApprovalDigest: prop.Run.Approval.Digest},
			})
			if err2 != nil {
				t.Fatal(err2)
			}
		} else {
			var err error
			runRes, err = e.Submit(ctx, "alice", key(now, "op"), once(v.Action{Type: "restart", Name: "orders"}))
			if err != nil {
				t.Fatal(err)
			}
		}
		ticks(t, e, 2)
		runRes, _ = e.Run(ctx, "alice", runRes.RunID)
		opID := runRes.Run.Steps[0].ID
		if runRes.Run.Steps[0].State != v.Unknown {
			t.Fatalf("trial %d: expected Unknown step, got %s", trial, runRes.Run.Steps[0].State)
		}

		// Enter a non-expiry Draining handoff (cancel, pause, or takeover by bob).
		handoffCtrl := controls[trial%len(controls)]
		handoffActor := "alice"
		if handoffCtrl == "takeover" {
			handoffActor = "bob"
		}
		drainRes, err := e.Submit(ctx, handoffActor, key(now, "drain"), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: runRes.RunID, BaseRevision: runRes.Revision, Epoch: runRes.Epoch, Control: handoffCtrl},
		})
		if err != nil {
			t.Fatalf("trial %d enter draining (%s): %v", trial, handoffCtrl, err)
		}
		if drainRes.Run.Control.Mode != v.Draining {
			t.Fatalf("trial %d: expected Draining, got %s", trial, drainRes.Run.Control.Mode)
		}

		// Original holder AND handoff subject lose resolve permission!
		pol.setDeny("alice", "resolve", true)
		pol.setDeny("bob", "resolve", true)

		// Verify under-privileged caller (missing replace or resolve) cannot take over!
		if trial%2 == 0 {
			pol.setDeny("weak", "replace", true)
		} else {
			pol.setDeny("weak", "resolve", true)
		}
		_, weakErr := e.Submit(ctx, "weak", key(now, "weak-take"), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: drainRes.RunID, BaseRevision: drainRes.Revision, Epoch: drainRes.Epoch, Control: "takeover"},
		})
		checkError(t, weakErr, "FORBIDDEN")

		// On managed release trials, verify proposal reviewer is STILL blocked by CE-6 SELF_APPROVAL!
		if proposalReviewer != "" {
			_, sodErr := e.Submit(ctx, proposalReviewer, key(now, "rev-take"), v.Command{
				Kind:  "control",
				Input: v.Input{RunID: drainRes.RunID, BaseRevision: drainRes.Revision, Epoch: drainRes.Epoch, Control: "takeover"},
			})
			checkError(t, sodErr, "SELF_APPROVAL")
		}

		// Independent admin with full {read, control, takeover, replace, resolve}:
		// describe/actions must advertise takeover.
		var desc v.Response
		e.describe(ctx, e.Policy, "admin", drainRes.Run, &desc)
		if !slices.Contains(desc.Next, "takeover") {
			t.Fatalf("CE-10 VIOLATION trial %d (%s): describe did not advertise takeover to admin (next=%v)", trial, handoffCtrl, desc.Next)
		}

		// Admin takes over the stuck Draining handoff -> MUST SUCCEED!
		takeRes, err := e.Submit(ctx, "admin", key(now, "admin-take"), v.Command{
			Kind:  "control",
			Input: v.Input{RunID: drainRes.RunID, BaseRevision: drainRes.Revision, Epoch: drainRes.Epoch, Control: "takeover"},
		})
		if err != nil {
			t.Fatalf("CE-10 VIOLATION trial %d (%s): admin takeover failed: %v", trial, handoffCtrl, err)
		}

		// Admin resolves the Unknown blocker -> MUST SUCCEED!
		resolution := resolutions[rng.IntN(len(resolutions))]
		if _, err := e.Submit(ctx, "admin", key(now, "admin-resolve"), v.Command{
			Kind: "control",
			Input: v.Input{
				RunID: takeRes.RunID, BaseRevision: takeRes.Revision, Epoch: takeRes.Epoch,
				Control: "resolve", OperationID: opID, Resolution: resolution, Evidence: "verified live cluster state",
			},
		}); err != nil {
			t.Fatalf("CE-10 VIOLATION trial %d (%s, res=%s): admin resolve failed: %v", trial, handoffCtrl, resolution, err)
		}

		// Tick completes handoff cleanly with zero blockers and leaves Draining!
		ticks(t, e, 2)
		after, err := e.Run(ctx, "admin", takeRes.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if len(after.Run.Blockers()) != 0 || after.Run.Control.Mode == v.Draining {
			t.Fatalf("CE-10 VIOLATION trial %d: still blocked/draining after admin resolve: mode=%s blockers=%v",
				trial, after.Run.Control.Mode, after.Run.Blockers())
		}
		if after.Run.Release != nil && resolution == v.Failed {
			// On a managed release, confirming step failure triggers guardRelease -> circuit breaker (Suspended).
			if after.Run.Release.Incident == nil || after.Run.Release.Incident.Code != "STEP_FAILED" || after.Run.Control.Mode != v.Suspended {
				t.Fatalf("trial %d: expected circuit breaker Suspended after Failed resolution, got mode=%s incident=%+v",
					trial, after.Run.Control.Mode, after.Run.Release.Incident)
			}
			// Admin can still take over cleanly from Suspended (target is NOT wedged).
			if _, err := e.Submit(ctx, "admin", key(now, "admin-post-circuit"), v.Command{
				Kind:  "control",
				Input: v.Input{RunID: after.RunID, BaseRevision: after.Revision, Epoch: after.Epoch, Control: "takeover"},
			}); err != nil {
				t.Fatalf("trial %d: admin takeover after circuit breaker failed: %v", trial, err)
			}
			ticks(t, e, 2)
		} else if after.Run.Control.Mode != v.Delegated || after.Run.Control.Holder != "admin" {
			t.Fatalf("trial %d: expected Delegated/admin/0-blockers, got mode=%s holder=%s blockers=%v",
				trial, after.Run.Control.Mode, after.Run.Control.Holder, after.Run.Blockers())
		}
	}
}

// TestProperty_CE11_PatrolDRTagConsistency verifies CE-11 (INV-RET-DR-TAG-CONSISTENCY):
// Across randomized (RestoreFloor, view.CheckedAt, e.now()) spanning RestoreFloor + maxIDSkew
// in both directions (including exact boundary and sub-second truncation), Patrol auto-repair
// request IDs ALWAYS match tagAt(CheckedAt.Truncate(time.Second)) and NEVER fail with
// 410 REQUEST_ID_EXPIRED.
func TestProperty_CE11_PatrolDRTagConsistency(t *testing.T) {
	rng := rand.New(rand.NewPCG(1111, 2026))
	baseFloor := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	type timingCase struct {
		zeroFloor bool
		checkedAt time.Duration // offset from baseFloor
		submitLag time.Duration // e.now() - checkedAt during ObserveStable
	}
	cases := []timingCase{
		// Exact CE-11 boundary crossings:
		{false, maxIDSkew - 2*time.Second, 4 * time.Second},
		{false, maxIDSkew, 1 * time.Second},
		{false, maxIDSkew, 0},
		{false, maxIDSkew + 500*time.Millisecond, 2 * time.Second}, // truncates to maxIDSkew!
		{false, maxIDSkew + time.Second, 0},
		{false, maxIDSkew - time.Millisecond, 10 * time.Millisecond},
		{false, 2 * time.Minute, 10 * time.Second},
		{false, 8 * time.Minute, 10 * time.Second},
		{true, 4 * time.Minute, 5 * time.Second},
	}
	for range 31 {
		// Random offsets in [2m, 8m] spanning maxIDSkew (5m) + random ObserveStable latency [0s, 12s].
		off := time.Duration(120_000+rng.IntN(360_000)) * time.Millisecond
		lag := time.Duration(rng.IntN(12_000)) * time.Millisecond
		cases = append(cases, timingCase{false, off, lag})
	}

	for trial, tc := range cases {
		ctx, db := t.Context(), memory()
		var now time.Time
		app := invPropBlueGreenApp("", 0, 300)
		app.Approval = v.ApprovalPolicy{} // autonomous for auto patrol
		app.Patrol = v.PatrolPolicy{Mode: "auto", IntervalSeconds: 10, GraceSeconds: 5}
		fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)

		stable := &v.VersionRef{
			Version: "v1", Image: app.Versions[0].Image, Replicas: app.Versions[0].Replicas,
			ArtifactDigest: v.Digest(app.Versions[0]), Slot: app.Slots[0], RunID: "run-v1",
		}
		diff := v.Difference{
			Resource: v.Resource{Kind: "Deployment", Name: "first"}, UID: "d1",
			Field: "image", Expected: stable.Image, Actual: "shop:drifted",
			Fingerprint: "fp1", Repairable: true,
		}

		checkedAt := baseFloor.Add(tc.checkedAt)
		submitNow := checkedAt.Add(tc.submitLag)
		calls := 0
		drv := &invPropDriver{
			onObserve: func() (v.Inspection, error) {
				calls++
				if calls == 2 {
					now = submitNow
				}
				return v.Inspection{Status: "Drifted", Health: "Healthy", Differences: []v.Difference{diff}}, nil
			},
		}

		now = checkedAt.Add(-20 * time.Second)
		e := testEngine(t, db, drv, &now)
		e.Policy = newInvPropPolicy()
		if !tc.zeroFloor {
			e.RestoreFloor = baseFloor
		}

		// Seed active stable TargetState with exact TopologyDigest.
		fixtureRecord(t, db, store.Targets, target.ID(), target, v.TargetState{
			Application: &v.ApplicationState{Mode: "active", Generation: 1, Stable: stable, TopologyDigest: workflow.Topology(app)},
		})

		// Patrol #1 records initial drift (Since = checkedAt - 20s).
		if err := e.Patrol(ctx, target); err != nil {
			t.Fatalf("trial %d patrol #1: %v", trial, err)
		}

		// Patrol #2 starts at checkedAt (> Since + 5s grace) and finishes ObserveStable at submitNow.
		now = checkedAt
		if err := e.Patrol(ctx, target); err != nil {
			t.Fatalf("CE-11 VIOLATION trial %d (zeroFloor=%v, checkedAt=+%v, lag=%v): Patrol auto-repair failed: %v",
				trial, tc.zeroFloor, tc.checkedAt, tc.submitLag, err)
		}

		// Verify persisted repair request ID matches tagAt(CheckedAt.Truncate(time.Second))!
		rows, err := db.List(ctx, store.Requests)
		if err != nil || len(rows) != 1 {
			t.Fatalf("trial %d: expected 1 auto-repair request, got %d (err=%v)", trial, len(rows), err)
		}
		reqRow := decSpec[v.Request](rows[0])
		// e.now() truncates to milliseconds, matching view.CheckedAt.
		expectedCheckedAt := checkedAt.UTC().Truncate(time.Millisecond)
		wantPrefix := fmt.Sprintf("%s-%srepair-", expectedCheckedAt.Format(v.TimeLayout), e.tagAt(expectedCheckedAt.Truncate(time.Second)))
		if !strings.HasPrefix(reqRow.ID, wantPrefix) {
			t.Fatalf("CE-11 VIOLATION trial %d: request ID %q missing expected prefix %q", trial, reqRow.ID, wantPrefix)
		}
		if _, err := e.validNewID(ctx, reqRow.ID, submitNow.UTC().Truncate(time.Millisecond)); err != nil {
			t.Fatalf("CE-11 VIOLATION trial %d: validNewID rejected %q at submitNow=%v: %v", trial, reqRow.ID, submitNow, err)
		}
	}
}

// TestProperty_Proved_EventLogDeadLetterTrimCompact runs >= 3,500 randomized live Engine
// transitions (emit, deliver, fail/retry, quarantine, isolate, replay, trim, compact)
// verifying INV-EVT-CONTIGUOUS, INV-EVT-NO-PREMATURE-TRIM, INV-EVT-PENDING-ACK-BIJECTION,
// and INV-EVT-DEAD-ORDERED-AND-BOUNDED (including BUG-22 dead-letter page cap & TTL eviction)
// hold after EVERY SINGLE transition.
func TestProperty_Proved_EventLogDeadLetterTrimCompact(t *testing.T) {
	ctx, now, db := t.Context(), origin, memory()
	route := v.Hash("https://hook.example/events")
	hook := &invPropHook{route: route, enabled: true}
	e := testEngine(t, db, &invPropDriver{}, &now)
	e.Policy = newInvPropPolicy()
	e.EventHook = hook

	app := invPropBlueGreenApp("", 0, 300)
	app.Approval = v.ApprovalPolicy{}
	app.Retention = v.Retention{HistoryDays: 1, ArchiveDays: 1}
	fixtureRecord(t, db, store.Applications, applicationName(target), app, nil)
	if _, _, err := e.target(ctx, target, true); err != nil {
		t.Fatal(err)
	}

	checkFast := func(step string, log *v.EventLog) {
		t.Helper()
		// 1. INV-EVT-CONTIGUOUS
		if log.Floor+int64(len(log.Pages)*pageEntries+len(log.Tail)) != log.Sequence {
			t.Fatalf("%s: sequence mismatch floor=%d pages=%d tail=%d seq=%d",
				step, log.Floor, len(log.Pages), len(log.Tail), log.Sequence)
		}
		if len(log.Tail) >= pageEntries {
			t.Fatalf("%s: unsealed tail len=%d >= %d", step, len(log.Tail), pageEntries)
		}
		tailStart := log.Floor + int64(len(log.Pages)*pageEntries)
		for i, ev := range log.Tail {
			if ev.Sequence != tailStart+int64(i+1) {
				t.Fatalf("%s: tail[%d] seq=%d want %d", step, i, ev.Sequence, tailStart+int64(i+1))
			}
		}

		// 2. INV-EVT-NO-PREMATURE-TRIM
		if min(log.Webhook.Delivery.Ack, log.Incidents.Delivery.Ack) < log.Floor {
			t.Fatalf("%s: trimmed past unacked event: floor=%d stdAck=%d incAck=%d",
				step, log.Floor, log.Webhook.Delivery.Ack, log.Incidents.Delivery.Ack)
		}
		if log.Webhook.Pending == 0 && log.Incidents.Pending == 0 && log.Sequence-log.Floor >= retainedEvents+pageEntries {
			t.Fatalf("%s: caught-up log failed to trim: seq=%d floor=%d", step, log.Sequence, log.Floor)
		}

		for lane := range laneCount {
			q := lane.state(log)
			// 3. INV-EVT-PENDING-ACK-BIJECTION (fast structural check)
			if q.Pending < 0 || q.Delivery.Ack > log.Sequence || (q.Pending == 0) != (q.Delivery.Ack == log.Sequence) {
				t.Fatalf("%s lane %d: pending=%d ack=%d seq=%d", step, lane, q.Pending, q.Delivery.Ack, log.Sequence)
			}
			// 4. INV-EVT-DEAD-ORDERED-AND-BOUNDED (including BUG-22 vMaxDeadPages cap)
			if len(q.Pages) > vMaxDeadPages {
				t.Fatalf("%s lane %d: BUG-22 dead pages %d exceeded vMaxDeadPages=%d", step, lane, len(q.Pages), vMaxDeadPages)
			}
			if len(q.Tail) >= pageEntries {
				t.Fatalf("%s lane %d: unsealed dead tail len=%d", step, lane, len(q.Tail))
			}
			if q.DeadCount < int64(len(q.Tail)) || q.DeadCount > int64(len(q.Pages)*pageEntries+len(q.Tail)) {
				t.Fatalf("%s lane %d: deadCount=%d inconsistent with pages=%d tail=%d", step, lane, q.DeadCount, len(q.Pages), len(q.Tail))
			}
			var prevEnd int64
			for i, pg := range q.Pages {
				if pg.End <= prevEnd || pg.End > q.Delivery.Ack {
					t.Fatalf("%s lane %d: dead page[%d] End=%d out of order (prev=%d, ack=%d)", step, lane, i, pg.End, prevEnd, q.Delivery.Ack)
				}
				prevEnd = pg.End
			}
			for i, dl := range q.Tail {
				if dl.Event.Sequence <= prevEnd || dl.Event.Sequence > q.Delivery.Ack {
					t.Fatalf("%s lane %d: dead tail[%d] seq=%d out of order (prev=%d, ack=%d)", step, lane, i, dl.Event.Sequence, prevEnd, q.Delivery.Ack)
				}
				prevEnd = dl.Event.Sequence
			}
		}
	}

	checkDeep := func(step string, log *v.EventLog) {
		t.Helper()
		checkFast(step, log)
		var pending [laneCount]int64
		var prevSeq = log.Floor
		if err := e.visitEvents(ctx, target, log, log.Floor, func(ev v.DeliveryEvent) bool {
			if ev.Sequence != prevSeq+1 {
				t.Fatalf("%s: event gap got %d want %d", step, ev.Sequence, prevSeq+1)
			}
			prevSeq = ev.Sequence
			if ev.Hook != "" {
				l := eventLane(ev)
				if ev.Sequence > l.state(log).Delivery.Ack {
					pending[l]++
				}
			}
			return true
		}); err != nil {
			t.Fatalf("%s: visitEvents: %v", step, err)
		}
		if prevSeq != log.Sequence {
			t.Fatalf("%s: visitEvents ended at %d, want %d", step, prevSeq, log.Sequence)
		}
		for lane := range laneCount {
			q := lane.state(log)
			if pending[lane] != q.Pending {
				t.Fatalf("%s lane %d: exact pending=%d != recorded %d", step, lane, pending[lane], q.Pending)
			}
			var prevDead, deadSeen int64
			if err := e.visitDead(ctx, target, q, 0, func(d v.DeadLetter) bool {
				if d.Event.Sequence <= prevDead || d.Event.Sequence > q.Delivery.Ack {
					t.Fatalf("%s lane %d: dead seq %d invalid (prev=%d ack=%d)", step, lane, d.Event.Sequence, prevDead, q.Delivery.Ack)
				}
				prevDead = d.Event.Sequence
				deadSeen++
				return true
			}); err != nil {
				t.Fatalf("%s lane %d: visitDead: %v", step, lane, err)
			}
			if deadSeen != q.DeadCount {
				t.Fatalf("%s lane %d: deadSeen=%d != DeadCount=%d", step, lane, deadSeen, q.DeadCount)
			}
		}
	}

	// Phase 1: 3,200 randomized live Engine transitions crossing live trimming (Floor > 0).
	rng := rand.New(rand.NewPCG(4242, 2026))
	eventTypes := []string{"release.completed", "application.drift", "release.circuit_opened", "recovery.failed"}
	reqSeq := 0
	row, st, err := e.target(ctx, target, false)
	if err != nil {
		t.Fatal(err)
	}
	dirty, dirtyPrior := false, st.Feed.Sequence
	flush := func(step string) {
		if !dirty {
			return
		}
		var uerr error
		row, uerr = e.updateTarget(ctx, row, st, dirtyPrior)
		if uerr != nil {
			t.Fatalf("%s updateTarget: %v", step, uerr)
		}
		dirty, dirtyPrior = false, st.Feed.Sequence
	}
	reload := func(step string) {
		var terr error
		row, st, terr = e.target(ctx, target, false)
		if terr != nil {
			t.Fatalf("%s target: %v", step, terr)
		}
		dirty, dirtyPrior = false, st.Feed.Sequence
	}

	for step := range 3200 {
		now = now.Add(time.Second)
		op := rng.IntN(30)
		compacted := false
		switch {
		case op < 22: // Emit event (~2,340 events > retainedEvents+pageEntries=2,112)
			hook.mu.Lock()
			hook.enabled = rng.IntN(5) != 0
			hook.mu.Unlock()
			if err := e.emit(ctx, target, &st.Feed, v.DeliveryEvent{Type: eventTypes[rng.IntN(len(eventTypes))]}); err != nil {
				t.Fatalf("step %d emit: %v", step, err)
			}
			dirty = true
		case op < 29: // Drive deliverEvent (live success, retryable failure, quarantine, or replay step)
			flush(fmt.Sprintf("step-%d-deliver", step))
			lane := deliveryLane(rng.IntN(2))
			hook.mu.Lock()
			hook.enabled = true
			if rng.IntN(4) == 0 {
				hook.failMsg = "HTTP_503"
			} else {
				hook.failMsg = ""
			}
			hook.mu.Unlock()
			if rt := lane.state(&st.Feed).Delivery.RetryAt; rt.After(now) {
				now = rt
			}
			if _, err := e.deliverEvent(ctx, target, lane); err != nil {
				t.Fatalf("step %d deliverEvent: %v", step, err)
			}
			reload(fmt.Sprintf("step-%d-deliver", step))
		default: // Operator delivery control: isolate head OR start replay
			flush(fmt.Sprintf("step-%d-ctrl", step))
			lane := deliveryLane(rng.IntN(2))
			laneName := "standard"
			if lane == incidentLane {
				laneName = "incident"
			}
			q := lane.state(&st.Feed)
			reqSeq++
			if q.Pending > 0 && rng.IntN(2) == 0 {
				head := e.nextHook(ctx, target, &st.Feed, q.Delivery.Ack, lane)
				if head.ID != "" {
					_, _ = e.Submit(ctx, "ops", key(now, fmt.Sprintf("iso-%d", reqSeq)), v.Command{
						Kind:  "delivery",
						Input: v.Input{Target: &target, Lane: laneName, Mode: "isolate", EventID: head.ID, Reason: "poison"},
					})
					reload(fmt.Sprintf("step-%d-iso", step))
				}
			} else if q.DeadCount > 0 && (q.Replay == nil || q.Replay.Done) {
				_, _ = e.Submit(ctx, "ops", key(now, fmt.Sprintf("rep-%d", reqSeq)), v.Command{
					Kind:  "delivery",
					Input: v.Input{Target: &target, Lane: laneName, Mode: "replay", FromRoute: route, ToRoute: route, Reason: "redrive"},
				})
				reload(fmt.Sprintf("step-%d-rep", step))
			}
		}
		if step > 0 && step%800 == 0 {
			flush(fmt.Sprintf("step-%d-compact", step))
			if err := e.Compact(ctx); err != nil {
				t.Fatalf("step %d Compact: %v", step, err)
			}
			reload(fmt.Sprintf("step-%d-compact", step))
			compacted = true
		}

		if step%400 == 0 || compacted {
			checkDeep(fmt.Sprintf("phase1-step-%d", step), &st.Feed)
		} else {
			checkFast(fmt.Sprintf("phase1-step-%d", step), &st.Feed)
		}
	}
	flush("phase1-end")

	// Drain remaining live pending so live trimming is guaranteed to have executed.
	hook.mu.Lock()
	hook.enabled = true
	hook.failMsg = ""
	hook.mu.Unlock()
	for lane := range laneCount {
		for st.Feed.Webhook.Pending > 0 && lane == standardLane || st.Feed.Incidents.Pending > 0 && lane == incidentLane {
			q := lane.state(&st.Feed)
			item := e.nextHook(ctx, target, &st.Feed, q.Delivery.Ack, lane)
			if item.ID == "" {
				break
			}
			e.advanceDelivery(ctx, target, &st.Feed, item)
			checkFast("phase1-drain", &st.Feed)
		}
	}
	row, err = e.updateTarget(ctx, row, st, st.Feed.Sequence)
	if err != nil {
		t.Fatalf("phase1-drain updateTarget: %v", err)
	}
	checkDeep("phase1-final", &st.Feed)
	if st.Feed.Floor == 0 {
		t.Fatalf("expected live trimEvents to advance Floor > 0, got seq=%d floor=%d", st.Feed.Sequence, st.Feed.Floor)
	}

	// Phase 2 (BUG-22): Stress dead-letter page cap (> vMaxDeadPages=32) AND Compact TTL eviction!
	// Push 34 full pages (34*64 + 7 = 2,183 items) into standard dead-letter log.
	reload("phase2-start")
	priorSeq := st.Feed.Sequence
	hook.mu.Lock()
	hook.enabled = true
	hook.mu.Unlock()
	const burst = (vMaxDeadPages+2)*pageEntries + 7
	for i := range burst {
		now = now.Add(time.Second)
		if err := e.emit(ctx, target, &st.Feed, v.DeliveryEvent{Type: "application.drift"}); err != nil {
			t.Fatalf("burst emit %d: %v", i, err)
		}
		q := standardLane.state(&st.Feed)
		item := e.nextHook(ctx, target, &st.Feed, q.Delivery.Ack, standardLane)
		if err := e.quarantine(ctx, target, q, v.DeadLetter{Event: item, Attempts: 2, Error: "HTTP_500", FailedAt: now}); err != nil {
			t.Fatalf("burst quarantine %d: %v", i, err)
		}
		e.advanceDelivery(ctx, target, &st.Feed, item)
		checkFast(fmt.Sprintf("phase2-burst-%d", i), &st.Feed)
	}
	if _, err := e.updateTarget(ctx, row, st, priorSeq); err != nil {
		t.Fatalf("phase2 updateTarget: %v", err)
	}
	checkDeep("phase2-post-burst", &st.Feed)
	if len(st.Feed.Webhook.Pages) != vMaxDeadPages {
		t.Fatalf("BUG-22 cap violated: len(Pages)=%d, want exactly vMaxDeadPages=%d", len(st.Feed.Webhook.Pages), vMaxDeadPages)
	}

	// Start a replay so Compact MUST NOT evict dead pages while replay is active.
	reqSeq++
	if _, err := e.Submit(ctx, "ops", key(now, fmt.Sprintf("rep-hold-%d", reqSeq)), v.Command{
		Kind:  "delivery",
		Input: v.Input{Target: &target, Lane: "standard", Mode: "replay", FromRoute: route, ToRoute: route, Reason: "hold replay"},
	}); err != nil {
		t.Fatalf("start replay before compact: %v", err)
	}
	now = now.Add(48 * time.Hour) // past ArchiveDays=1
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact during active replay: %v", err)
	}
	_, stHold, _ := e.target(ctx, target, false)
	if len(stHold.Feed.Webhook.Pages) != vMaxDeadPages {
		t.Fatalf("BUG-22 violation: Compact evicted dead pages while replay was active (%d != %d)", len(stHold.Feed.Webhook.Pages), vMaxDeadPages)
	}
	checkDeep("phase2-compact-during-replay", &stHold.Feed)

	// Mark replay done and run Compact -> ALL expired dead pages (older than ArchiveDays=1) must be evicted!
	row, stHold, _ = e.target(ctx, target, false)
	stHold.Feed.Webhook.Replay.Done = true
	if _, err := e.updateTarget(ctx, row, stHold, stHold.Feed.Sequence); err != nil {
		t.Fatal(err)
	}
	if err := e.Compact(ctx); err != nil {
		t.Fatalf("Compact after replay done: %v", err)
	}
	_, stEvicted, _ := e.target(ctx, target, false)
	checkDeep("phase2-post-ttl-evict", &stEvicted.Feed)
	if len(stEvicted.Feed.Webhook.Pages) != 0 || stEvicted.Feed.Webhook.DeadCount != int64(len(stEvicted.Feed.Webhook.Tail)) {
		t.Fatalf("BUG-22 TTL eviction failed: pages=%d deadCount=%d tail=%d",
			len(stEvicted.Feed.Webhook.Pages), stEvicted.Feed.Webhook.DeadCount, len(stEvicted.Feed.Webhook.Tail))
	}
}
