package executor

import (
	"context"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func TestDrainRequiresUninterruptedGrace(t *testing.T) {
	k := &Kubernetes{}
	task := &Task{Action: v.Action{Type: "drain", Track: "stable", Seconds: 1}}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Millisecond)
	defer cancel()
	k.drain(ctx, task)
	if task.Op.State != v.Failed {
		t.Fatal("interrupted grace period succeeded", task.Op)
	}
	task.Op = v.Operation{}
	begin := time.Now()
	k.drain(t.Context(), task)
	if task.Op.State != v.Succeeded || time.Since(begin) < time.Second || task.Op.Result["method"] != "gracePeriod" || task.Op.Result["verifiedRoute"] != false {
		t.Fatal("did not wait the full grace period or overstated verification", task.Op)
	}
}
