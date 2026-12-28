package executor

import (
	"context"
	"math"
	"time"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
)

func (k *Kubernetes) jobObject(t *Task) *obj {
	j := t.Grant.Job
	labels := M{appLabel: t.Target.App, "agentcd.io/script": t.Op.ID}
	duration := int64(300)
	if t.Op.Deadline != nil {
		duration = int64(math.Ceil(time.Until(*t.Op.Deadline).Seconds()))
		if duration <= 0 {
			return nil
		}
	}
	spec := M{
		"backoffLimit": int64(0), "completions": int64(1), "parallelism": int64(1),
		"activeDeadlineSeconds": duration,
		"template": M{
			"metadata": M{"labels": labels},
			"spec": M{
				"serviceAccountName": j.ServiceAccount, "automountServiceAccountToken": j.Direct,
				"restartPolicy": "Never", "terminationGracePeriodSeconds": int64(10),
				"enableServiceLinks": false,
				"securityContext":    M{"runAsNonRoot": true, "runAsUser": int64(65532), "runAsGroup": int64(65532), "seccompProfile": M{"type": "RuntimeDefault"}},
				"containers": []any{M{
					"name": "script", "image": j.Image, "imagePullPolicy": "IfNotPresent",
					"command": []any{j.Interpreter, "-c", j.Script},
					"env": []any{
						M{"name": "AGENTCD_OPERATION_ID", "value": t.Op.ID},
						M{"name": "AGENTCD_APP", "value": t.Target.App},
						M{"name": "AGENTCD_NAMESPACE", "value": t.Target.Namespace},
						M{"name": "HOME", "value": "/tmp"},
					},
					"securityContext": M{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": M{"drop": []any{"ALL"}}},
					"resources":       M{"limits": M{"cpu": "500m", "memory": "256Mi", "ephemeral-storage": "64Mi"}, "requests": M{"cpu": "10m", "memory": "16Mi"}},
					"volumeMounts":    []any{M{"name": "tmp", "mountPath": "/tmp"}},
				}},
				"volumes": []any{M{"name": "tmp", "emptyDir": M{"sizeLimit": "32Mi"}}},
			},
		},
	}
	if k.JobTTL > 0 {
		spec["ttlSecondsAfterFinished"] = int64(k.JobTTL)
	}
	o := &obj{Object: M{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": M{"name": t.Op.Job.Name, "namespace": t.Target.Namespace, "labels": labels},
		"spec":     spec,
	}}
	setMarker(o, t.Op.ID)
	return o
}

func jobTerminal(o *obj) string {
	conditions, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
	for _, c := range conditions {
		cond, _ := c.(M)
		if cond["status"] != "True" {
			continue
		}
		switch cond["type"] {
		case "Complete":
			return v.Succeeded
		case "Failed":
			if cond["reason"] == "DeadlineExceeded" {
				return "Timeout"
			}
			return v.Failed
		}
	}
	return ""
}

func (k *Kubernetes) jobPods(ctx context.Context, t v.Target, name, uid string) ([]obj, error) {
	l, err := k.client(t, "Pod").List(ctx, metav1.ListOptions{LabelSelector: "batch.kubernetes.io/job-name=" + name})
	if err != nil {
		return nil, err
	}
	var out []obj
	for i := range l.Items {
		if owner(&l.Items[i], "Job") == uid {
			out = append(out, l.Items[i])
		}
	}
	return out, nil
}
func allStopped(pods []obj) bool {
	for i := range pods {
		switch textAt(&pods[i], "status", "phase") {
		case "Failed", "Succeeded":
		default:
			return false
		}
	}
	return true
}

// A Job can have multiple Pods even with backoffLimit zero. Keep a
// deterministic Pod and its own exit code together, independent of list order.
func podStatus(j *v.JobStatus, pods []obj) {
	if len(pods) == 0 {
		return
	}
	chosen := &pods[0]
	for i := 1; i < len(pods); i++ {
		next := &pods[i]
		a, b := next.GetCreationTimestamp(), chosen.GetCreationTimestamp()
		if a.After(b.Time) || (a.Equal(&b) && next.GetName() > chosen.GetName()) {
			chosen = next
		}
	}
	if j.PodUID != string(chosen.GetUID()) {
		j.ExitCode = nil
	}
	j.Pod = chosen.GetName()
	j.PodUID = string(chosen.GetUID())
	statuses, _, _ := unstructured.NestedSlice(chosen.Object, "status", "containerStatuses")
	for _, c := range statuses {
		container, _ := c.(M)
		if container["name"] != "script" {
			continue
		}
		if code, ok, _ := unstructured.NestedInt64(container, "state", "terminated", "exitCode"); ok {
			n := int(code)
			j.ExitCode = &n
		}
	}
}

func finishJob(op *v.Operation) {
	j := op.Job
	if j.RequireEvidence {
		Unknown(op, "Job stopped, external effects require an authorized completion receipt")
		op.Code = "EVIDENCE_REQUIRED"
		op.Result = M{"jobState": j.Terminal}
		return
	}
	switch {
	case j.Terminal == v.Succeeded:
		Succeed(op, M{"job": j.Name, "podsObserved": j.PodsObserved})
	case j.CancelRequested && j.Terminal == "Timeout":
		op.State, op.Code, op.Message = v.Cancelled, "CANCELLED", "Job terminated after cancellation"
	case j.Terminal == "Timeout":
		op.State, op.Code, op.Message = v.Failed, "TIMEOUT", "Job exceeded its deadline"
	case j.Terminal == v.Failed:
		op.State, op.Code, op.Message = v.Failed, "JOB_FAILED", "Kubernetes Job reported failure"
	default:
		Unknown(op, "incomplete Job terminal evidence")
	}
}

func stoppedJob(o *obj, pods []obj) bool {
	return jobTerminal(o) != "" && integer(o, "status", "active") == 0 && integer(o, "status", "terminating") == 0 && allStopped(pods)
}

// Continue observing after an ambiguous Create. A lost response must
// never trigger a second dispatch or be interpreted as a failed Job.
func (k *Kubernetes) createJob(ctx context.Context, jobs dynamic.ResourceInterface, t *Task) bool {
	payload := k.jobObject(t)
	if payload == nil {
		t.Op.Sent, t.Op.Job = false, nil
		Fail(&t.Op, context.DeadlineExceeded)
		return false
	}
	// Stop a queued Create at the deadline. The request may already
	// have reached the server, so keep observing on the worker context.
	createCtx := ctx
	if t.Op.Deadline != nil {
		var cancel context.CancelFunc
		createCtx, cancel = context.WithDeadline(ctx, *t.Op.Deadline)
		defer cancel()
	}
	o, err := jobs.Create(createCtx, payload, metav1.CreateOptions{FieldManager: "agentcd"})
	if err == nil {
		t.Op.Job.UID = string(o.GetUID())
	} else if definitive(err) && !apierrors.IsAlreadyExists(err) {
		Fail(&t.Op, err)
		return false
	}
	return true
}

func recordJobStatus(j *v.JobStatus, o *obj, pods []obj) time.Time {
	podStatus(j, pods)
	observed := time.Now().UTC()
	now := observed.Truncate(time.Second)
	if j.LastObserved == nil || now.Sub(*j.LastObserved) >= 5*time.Second {
		j.LastObserved = &now
	}
	j.Stopped = stoppedJob(o, pods)
	if j.Stopped {
		j.LastObserved = &now
		j.Terminal = jobTerminal(o)
		j.PodsObserved = len(pods)
	}
	return observed
}

func requestJobStop(ctx context.Context, jobs dynamic.ResourceInterface, j *v.JobStatus, o *obj) {
	// Let the Job controller terminate and account for all Pods. An
	// acknowledged spec update is not terminal evidence.
	if integer(o, "spec", "activeDeadlineSeconds") == 1 {
		return
	}
	_ = unstructured.SetNestedField(o.Object, int64(1), "spec", "activeDeadlineSeconds")
	_, err := jobs.Update(ctx, o, metav1.UpdateOptions{})
	switch {
	case err == nil:
		j.CancelError = ""
	case apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err):
		j.CancelError = "deadline update denied, waiting for terminal evidence"
	default:
		j.CancelError = "deadline update not confirmed, will retry"
	}
}

func (k *Kubernetes) job(ctx context.Context, t *Task, recovering bool) {
	j := t.Op.Job
	if j == nil {
		Unknown(&t.Op, "missing persisted Job identity")
		return
	}
	// The final checkpoint can outlive both Job and Pods after TTL cleanup.
	if recovering && j.Stopped && j.UID != "" && j.Terminal != "" {
		finishJob(&t.Op)
		return
	}
	jobs := k.client(t.Target, "Job")
	if !recovering && !k.createJob(ctx, jobs, t) {
		return
	}
	var failures int
	for ctx.Err() == nil {
		o, err := jobs.Get(ctx, j.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			Unknown(&t.Op, "Job not found, terminal evidence unavailable")
			return
		}
		var pods []obj
		failure := "Job observation interrupted"
		if err == nil {
			if !matchesJob(o, t) {
				Unknown(&t.Op, "Job name was reused or operation marker differs")
				return
			}
			j.UID = string(o.GetUID())
			pods, err = k.jobPods(ctx, t.Target, j.Name, j.UID)
			failure = "cannot verify Job Pod termination"
		}
		if err != nil {
			failures++
			if t.ProbeOnly || failures >= 6 {
				Unknown(&t.Op, failure)
				return
			}
			if !until(ctx, time.Second) {
				return
			}
			continue
		}
		failures = 0
		observed := recordJobStatus(j, o, pods)
		cancel := false
		if !t.ProbeOnly {
			cancel, err = t.Checkpoint(t.Op)
			if err != nil {
				return
			}
		} else if !j.Stopped {
			return
		}
		if j.Stopped {
			finishJob(&t.Op)
			return
		}
		deadline := t.Op.Deadline != nil && !observed.Before(*t.Op.Deadline)
		if cancel || deadline || j.CancelRequested {
			if cancel && !j.CancelRequested {
				j.CancelRequested = true
				if _, err := t.Checkpoint(t.Op); err != nil {
					return
				}
			}
			requestJobStop(ctx, jobs, j, o)
		}
		if !until(ctx, 700*time.Millisecond) {
			return
		}
	}
}

func matchesJob(o *obj, t *Task) bool {
	j := t.Op.Job
	if j == nil || j.Template != t.Action.Template || o.GetUID() == "" || token(o) != t.Op.ID || (j.UID != "" && string(o.GetUID()) != j.UID) || o.GetLabels()["agentcd.io/script"] != t.Op.ID || o.GetLabels()[appLabel] != t.Target.App {
		return false
	}
	if field(o, "spec", "template", "spec", "automountServiceAccountToken") != j.Direct || textAt(o, "spec", "template", "spec", "serviceAccountName") != j.Identity {
		return false
	}
	containers, _ := field(o, "spec", "template", "spec", "containers").([]any)
	for _, value := range containers {
		c, _ := value.(M)
		if c["name"] != "script" {
			continue
		}
		command, _ := c["command"].([]any)
		args, _ := c["args"].([]any)
		if len(args) != 0 || c["image"] != j.Image || len(command) != 3 || command[0] != j.Interpreter || command[1] != "-c" {
			return false
		}
		script, _ := command[2].(string)
		return v.Hash(script) == j.ScriptDigest
	}
	return false
}
