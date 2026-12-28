package executor

import (
	"context"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

func (k *Kubernetes) readEndpoints(ctx context.Context, t *Task) {
	r := t.Action.Resource()
	svc, err := k.get(ctx, t.Target, r)
	if err != nil {
		Fail(&t.Op, err)
		return
	}
	facts, err := k.endpoints(ctx, t.Target, svc)
	if err != nil {
		Fail(&t.Op, err)
		return
	}
	for t.Action.MinReady > 0 {
		err = k.readyService(ctx, t.Target, svc, t.Action.MinReady)
		if err == nil {
			break
		}
		if fault, ok := err.(*v.Error); !ok || fault.Code != "BACKENDS_CONVERGING" && fault.Code != "INSUFFICIENT_BACKENDS" {
			Fail(&t.Op, err)
			return
		}
		if !until(ctx, 250*time.Millisecond) {
			Fail(&t.Op, ctx.Err())
			t.Op.Result = facts
			return
		}
		current, err := k.get(ctx, t.Target, r)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
		if current.GetUID() != svc.GetUID() || v.Digest(field(current, "spec", "selector")) != v.Digest(field(svc, "spec", "selector")) {
			Fail(&t.Op, drift(r, "Service changed during endpoint verification"))
			return
		}
		facts, err = k.endpoints(ctx, t.Target, current)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
	}
	Succeed(&t.Op, facts)
}

func (k *Kubernetes) readDeployment(ctx context.Context, t *Task) {
	r := t.Action.Resource()
	for {
		o, err := k.get(ctx, t.Target, r)
		if err != nil {
			Fail(&t.Op, err)
			return
		}
		if t.Op.ObservedUID != "" && string(o.GetUID()) != t.Op.ObservedUID {
			Fail(&t.Op, drift(r, "UID changed during readiness observation"))
			return
		}
		if t.Expected != nil {
			for key, expected := range managedFields(t.Expected) {
				if key.resource == r {
					if err = verifyFields(o, key, expected); err != nil {
						Fail(&t.Op, err)
						return
					}
				}
			}
		}
		result := deploymentFacts(o)
		if t.Expected != nil && t.Expected.Restore != nil {
			delete(result, "containers")
		} else if t.Action.Type == "ready" && v.Size(result) > v.MaxResult {
			delete(result, "containers")
			result["containersOmitted"] = true
		}
		if t.Action.Type != "ready" || result["ready"] == true {
			Succeed(&t.Op, result)
			return
		}
		if !until(ctx, 500*time.Millisecond) {
			Fail(&t.Op, ctx.Err())
			t.Op.Result = result
			return
		}
	}
}

// A decision or a restart may separate a successful ready step from its
// dependent route change. Recheck the exact Deployment generation at the write.
func (k *Kubernetes) verifyReadiness(ctx context.Context, expected *v.Run) error {
	for _, gate := range expected.Steps {
		name, _ := gate.Result["name"].(string)
		uid, _ := gate.Result["uid"].(string)
		r := v.Resource{Kind: "Deployment", Name: name}
		if name == "" || uid == "" || gate.Result["generation"] == nil {
			return drift(r, "missing readiness evidence for "+gate.StepID)
		}
		o, err := k.get(ctx, expected.Target, r)
		if apierrors.IsNotFound(err) {
			return drift(r, "workload missing after readiness check")
		}
		if err != nil {
			return err
		}
		if string(o.GetUID()) != uid || v.Digest(o.GetGeneration()) != v.Digest(gate.Result["generation"]) || deploymentFacts(o)["ready"] != true {
			return drift(r, "workload changed or lost readiness after "+gate.StepID)
		}
	}
	return nil
}
