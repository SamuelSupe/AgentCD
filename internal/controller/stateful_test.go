package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/executor"
	"agentcd/internal/policy"
	"agentcd/internal/store"
	"agentcd/internal/workflow"
	jsonpatch "gopkg.in/evanphx/json-patch.v4"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// statefulKubeCluster is a lightweight in-process Kubernetes API server supporting
// StatefulSets (+ partition-aware Pods + read-only PVCs), Operator CRs (SSA PATCH),
// DaemonSets (+ Nodes + OnDelete Pod replacement), batch/v1 Jobs (lifecycle hooks),
// ConfigMaps, Services, and multi-namespace/cluster-scoped ManifestBundle objects.
type statefulKubeCluster struct {
	t   *testing.T
	mu  sync.Mutex
	seq int

	// namespace (or "_cluster") -> resource plural -> name -> object
	objs map[string]map[string]map[string]M

	// Programmable hook job outcomes (indexed by stage name -> call count)
	hookCalls     map[string]int
	onHookJob     func(stage string, call int, env map[string]string) hookJobOutcome
	deletedKinds  []string
	secretTouches int
	staleStatus   bool

	srv    *httptest.Server
	client dynamic.Interface
}

func newStatefulKubeCluster(t *testing.T) *statefulKubeCluster {
	t.Helper()
	c := &statefulKubeCluster{
		t:         t,
		objs:      map[string]map[string]map[string]M{},
		hookCalls: map[string]int{},
	}
	c.srv = httptest.NewServer(http.HandlerFunc(c.handle))
	t.Cleanup(c.srv.Close)
	cl, err := dynamic.NewForConfig(&rest.Config{Host: c.srv.URL, QPS: 1000, Burst: 1000})
	if err != nil {
		t.Fatal(err)
	}
	c.client = cl
	return c
}

func (c *statefulKubeCluster) delayGenerationOnce() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.staleStatus = true
}

func (c *statefulKubeCluster) putObj(ns, plural, name string, obj M) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ns == "" {
		ns = "_cluster"
	}
	if c.objs[ns] == nil {
		c.objs[ns] = map[string]map[string]M{}
	}
	if c.objs[ns][plural] == nil {
		c.objs[ns][plural] = map[string]M{}
	}
	c.objs[ns][plural][name] = clone(obj)
}

func (c *statefulKubeCluster) getObj(ns, plural, name string) M {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ns == "" {
		ns = "_cluster"
	}
	if c.objs[ns] == nil || c.objs[ns][plural] == nil {
		return nil
	}
	o, ok := c.objs[ns][plural][name]
	if !ok {
		return nil
	}
	return clone(o)
}

func parseKubePath(p string) (ns, plural, name string) {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	if idx := slices.Index(parts, "namespaces"); idx >= 0 && idx+2 < len(parts) {
		ns = parts[idx+1]
		plural = parts[idx+2]
		if idx+3 < len(parts) {
			name = parts[idx+3]
		}
		return ns, plural, name
	}
	// Cluster-scoped: /api/v1/<plural>[/<name>] or /apis/<group>/<ver>/<plural>[/<name>]
	if len(parts) >= 3 && parts[0] == "api" {
		plural = parts[2]
		if len(parts) >= 4 {
			name = parts[3]
		}
		return "_cluster", plural, name
	}
	if len(parts) >= 4 && parts[0] == "apis" {
		plural = parts[3]
		if len(parts) >= 5 {
			name = parts[4]
		}
		return "_cluster", plural, name
	}
	return "", "", ""
}

func deepMergeSSA(dst, patch M) M {
	out := clone(dst)
	if out == nil {
		out = M{}
	}
	for k, pv := range patch {
		if pm, ok := pv.(M); ok {
			dm, _ := out[k].(M)
			out[k] = deepMergeSSA(dm, pm)
		} else {
			out[k] = clone(pv)
		}
	}
	return out
}

func matchLabelSel(obj M, sel string) bool {
	if sel == "" {
		return true
	}
	meta, _ := obj["metadata"].(M)
	lbls, _ := meta["labels"].(M)
	for _, part := range strings.Split(sel, ",") {
		k, val, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		if lbls == nil || fmt.Sprint(lbls[k]) != val {
			return false
		}
	}
	return true
}

func (c *statefulKubeCluster) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	ns, plural, name := parseKubePath(r.URL.Path)
	if plural == "" {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if plural == "secrets" {
		c.secretTouches++
	}
	if c.objs[ns] == nil {
		c.objs[ns] = map[string]map[string]M{}
	}
	if c.objs[ns][plural] == nil {
		c.objs[ns][plural] = map[string]M{}
	}
	dryRun := r.URL.Query().Get("dryRun") == "All"

	if name == "" {
		switch r.Method {
		case http.MethodGet:
			sel := r.URL.Query().Get("labelSelector")
			fieldName := ""
			if fs := r.URL.Query().Get("fieldSelector"); strings.HasPrefix(fs, "metadata.name=") {
				fieldName = strings.TrimPrefix(fs, "metadata.name=")
			}
			var items []M
			for k, o := range c.objs[ns][plural] {
				if fieldName != "" && k != fieldName {
					continue
				}
				if !matchLabelSel(o, sel) {
					continue
				}
				items = append(items, o)
			}
			_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "List", "items": items})
		case http.MethodPost:
			var body M
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			meta := body["metadata"].(M)
			oname, _ := meta["name"].(string)
			if _, exists := c.objs[ns][plural][oname]; exists {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}`))
				return
			}
			c.seq++
			meta["uid"] = fmt.Sprintf("uid-%s-%d", oname, c.seq)
			meta["resourceVersion"] = fmt.Sprint(c.seq)
			meta["generation"] = int64(1)
			if !dryRun {
				c.objs[ns][plural][oname] = body
				if plural == "jobs" {
					c.reconcileJobLocked(ns, oname, body)
				}
			}
			_ = json.NewEncoder(w).Encode(body)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
		return
	}

	switch r.Method {
	case http.MethodGet:
		o, ok := c.objs[ns][plural][name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		if c.staleStatus && (plural == "statefulsets" || plural == "daemonsets" || plural == "clusters") {
			// The first observation after a restore can still reflect the
			// preceding generation even though the PUT or PATCH succeeded.
			st := o["status"].(M)
			generation := st["observedGeneration"]
			st["observedGeneration"] = 0
			defer func() { st["observedGeneration"], c.staleStatus = generation, false }()
		}
		_ = json.NewEncoder(w).Encode(o)
	case http.MethodPut:
		var body M
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		prev, ok := c.objs[ns][plural][name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		c.seq++
		meta := body["metadata"].(M)
		pmeta := prev["metadata"].(M)
		meta["uid"] = pmeta["uid"]
		meta["resourceVersion"] = fmt.Sprint(c.seq)
		gen := int64(1)
		if g, ok := pmeta["generation"].(float64); ok {
			gen = int64(g) + 1
		} else if g, ok := pmeta["generation"].(int64); ok {
			gen = g + 1
		}
		meta["generation"] = gen
		if !dryRun {
			c.objs[ns][plural][name] = body
			switch plural {
			case "statefulsets":
				c.reconcileStatefulSetLocked(ns, name, body)
			case "daemonsets":
				c.reconcileDaemonSetLocked(ns, name, body)
			}
		}
		_ = json.NewEncoder(w).Encode(body)
	case http.MethodPatch:
		if r.Header.Get("Content-Type") == "application/json-patch+json" {
			// Kubernetes converts the POST manager's ownership to Apply via JSON Patch.
			var patch jsonpatch.Patch
			old, err := json.Marshal(c.objs[ns][plural][name])
			if err != nil || json.NewDecoder(r.Body).Decode(&patch) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, err := patch.Apply(old)
			var obj M
			if err != nil || json.Unmarshal(data, &obj) != nil {
				w.WriteHeader(http.StatusConflict)
				return
			}
			if !dryRun {
				c.objs[ns][plural][name] = obj
			}
			_ = json.NewEncoder(w).Encode(obj)
			return
		}
		var patch M
		if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		prev, exists := c.objs[ns][plural][name]
		merged := deepMergeSSA(prev, patch)
		meta, _ := merged["metadata"].(M)
		if meta == nil {
			meta = M{}
			merged["metadata"] = meta
		}
		meta["name"] = name
		if ns != "_cluster" {
			meta["namespace"] = ns
		}
		if exists {
			pmeta := prev["metadata"].(M)
			meta["uid"] = pmeta["uid"]
			gen := int64(1)
			if g, ok := pmeta["generation"].(float64); ok {
				gen = int64(g) + 1
			} else if g, ok := pmeta["generation"].(int64); ok {
				gen = g + 1
			}
			meta["generation"] = gen
		} else {
			meta["uid"] = fmt.Sprintf("uid-%s-%d", name, c.seq+1)
			meta["generation"] = int64(1)
		}
		if !dryRun {
			c.seq++
			meta["resourceVersion"] = fmt.Sprint(c.seq)
			c.objs[ns][plural][name] = merged
			if plural == "clusters" {
				c.reconcileCNPGClusterLocked(merged)
			}
		}
		_ = json.NewEncoder(w).Encode(merged)
	case http.MethodDelete:
		o, ok := c.objs[ns][plural][name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		c.deletedKinds = append(c.deletedKinds, fmt.Sprint(o["kind"]))
		if !dryRun {
			delete(c.objs[ns][plural], name)
			if plural == "pods" {
				c.replaceDeletedDaemonPodLocked(ns, o)
			}
		}
		_ = json.NewEncoder(w).Encode(M{"apiVersion": "v1", "kind": "Status", "status": "Success"})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (c *statefulKubeCluster) reconcileStatefulSetLocked(ns, name string, sts M) {
	spec := sts["spec"].(M)
	meta := sts["metadata"].(M)
	stsUID := fmt.Sprint(meta["uid"])
	gen := int64(1)
	if g, ok := meta["generation"].(int64); ok {
		gen = g
	} else if g, ok := meta["generation"].(float64); ok {
		gen = int64(g)
	}
	replicas := int(spec["replicas"].(float64))
	part := 0
	if us, ok := spec["updateStrategy"].(M); ok {
		if ru, ok := us["rollingUpdate"].(M); ok {
			if p, ok := ru["partition"].(float64); ok {
				part = int(p)
			}
		}
	}
	tmpl := spec["template"].(M)
	tspec := tmpl["spec"].(M)
	ctrs := tspec["containers"].([]any)
	img := ctrs[0].(M)["image"].(string)
	st, _ := sts["status"].(M)
	if st == nil {
		st = M{}
		sts["status"] = st
	}
	curRev := fmt.Sprint(st["currentRevision"])
	if curRev == "" || curRev == "<nil>" {
		curRev = name + "-rev-1"
	}
	updRev := name + "-rev-" + v.Hash(img)[:8]
	st["observedGeneration"] = gen
	st["replicas"] = int64(replicas)
	st["readyReplicas"] = int64(replicas)
	st["updateRevision"] = updRev

	if c.objs[ns]["pods"] == nil {
		c.objs[ns]["pods"] = map[string]M{}
	}
	updatedCount := 0
	for i := range replicas {
		pname := fmt.Sprintf("%s-%d", name, i)
		existing := c.objs[ns]["pods"][pname]
		podRev := curRev
		podImg := img
		if existing != nil {
			podRev = fmt.Sprint(existing["metadata"].(M)["labels"].(M)["controller-revision-hash"])
			podImg = existing["spec"].(M)["containers"].([]any)[0].(M)["image"].(string)
		}
		if i >= part {
			podRev = updRev
			podImg = img
		}
		if podRev == updRev {
			updatedCount++
		}
		c.objs[ns]["pods"][pname] = makeStsPod(ns, pname, name, stsUID, podRev, podImg, true)
	}
	if part == 0 {
		st["currentRevision"] = updRev
		st["currentReplicas"] = int64(replicas)
	} else {
		st["currentRevision"] = curRev
		st["currentReplicas"] = int64(replicas - updatedCount)
	}
	st["updatedReplicas"] = int64(updatedCount)
}

func (c *statefulKubeCluster) reconcileCNPGClusterLocked(cr M) {
	meta := cr["metadata"].(M)
	spec, _ := cr["spec"].(M)
	st, _ := cr["status"].(M)
	if st == nil {
		st = M{}
		cr["status"] = st
	}
	st["observedGeneration"] = meta["generation"]
	if img, ok := spec["imageName"].(string); ok {
		st["image"] = img
	}
	st["phase"] = "Cluster in healthy state"
	st["conditions"] = []any{M{"type": "Ready", "status": "True"}}
}

func (c *statefulKubeCluster) reconcileDaemonSetLocked(ns, name string, ds M) {
	meta := ds["metadata"].(M)
	spec := ds["spec"].(M)
	ctrs := spec["template"].(M)["spec"].(M)["containers"].([]any)
	img := ctrs[0].(M)["image"].(string)
	st, _ := ds["status"].(M)
	if st == nil {
		st = M{}
		ds["status"] = st
	}
	st["observedGeneration"] = meta["generation"]
	st["updateRevision"] = name + "-rev-" + v.Hash(img)[:8]
	// OnDelete does NOT restart existing Pods until deleted!
}

func (c *statefulKubeCluster) replaceDeletedDaemonPodLocked(ns string, oldPod M) {
	meta, _ := oldPod["metadata"].(M)
	owners, _ := meta["ownerReferences"].([]any)
	if len(owners) == 0 {
		return
	}
	ow, _ := owners[0].(M)
	if ow["kind"] != "DaemonSet" {
		return
	}
	dsName := fmt.Sprint(ow["name"])
	ds := c.objs[ns]["daemonsets"][dsName]
	if ds == nil {
		return
	}
	dsUID := fmt.Sprint(ds["metadata"].(M)["uid"])
	node := fmt.Sprint(oldPod["spec"].(M)["nodeName"])
	ctrs := ds["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)
	img := ctrs[0].(M)["image"].(string)
	updRev := fmt.Sprint(ds["status"].(M)["updateRevision"])
	c.seq++
	newName := fmt.Sprintf("%s-%s-%d", dsName, node, c.seq)
	c.objs[ns]["pods"][newName] = makeDsPod(ns, newName, dsName, dsUID, node, updRev, img, true)

	// Recompute DaemonSet status counts.
	desired, updated, ready := 0, 0, 0
	for _, p := range c.objs[ns]["pods"] {
		pm := p["metadata"].(M)
		if ows, _ := pm["ownerReferences"].([]any); len(ows) > 0 && fmt.Sprint(ows[0].(M)["uid"]) == dsUID {
			desired++
			ready++
			if fmt.Sprint(pm["labels"].(M)["controller-revision-hash"]) == updRev {
				updated++
			}
		}
	}
	st := ds["status"].(M)
	st["desiredNumberScheduled"] = int64(desired)
	st["currentNumberScheduled"] = int64(desired)
	st["updatedNumberScheduled"] = int64(updated)
	st["numberReady"] = int64(ready)
	st["numberUnavailable"] = int64(0)
}

func (c *statefulKubeCluster) reconcileJobLocked(ns, name string, job M) {
	spec := job["spec"].(M)
	tmpl := spec["template"].(M)
	ctrs := tmpl["spec"].(M)["containers"].([]any)
	env := map[string]string{}
	if envList, ok := ctrs[0].(M)["env"].([]any); ok {
		for _, raw := range envList {
			em := raw.(M)
			env[fmt.Sprint(em["name"])] = fmt.Sprint(em["value"])
		}
	}
	stage := env["AGENTCD_HOOK_STAGE"]
	c.hookCalls[stage]++
	out := hookJobOutcome{
		exitCode: 0,
		termMsg:  fmt.Sprintf(`{"status":"passed","runId":%q,"stage":%q,"attemptId":%q,"summary":"replication lag 2ms","metrics":{"lag_ms":2.0},"evidenceRefs":["prom/lag-ok"]}`, env["AGENTCD_RUN_ID"], stage, env["AGENTCD_ATTEMPT_ID"]),
	}
	if c.onHookJob != nil {
		out = c.onHookJob(stage, c.hookCalls[stage], env)
	}
	c.seq++
	podName := name + "-pod"
	podPhase := "Succeeded"
	jobCond := M{"type": "Complete", "status": "True"}
	if out.exitCode != 0 {
		podPhase = "Failed"
		jobCond = M{"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}
	}
	job["status"] = M{"conditions": []any{jobCond}}
	if c.objs[ns]["pods"] == nil {
		c.objs[ns]["pods"] = map[string]M{}
	}
	c.objs[ns]["pods"][podName] = M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": podName, "namespace": ns, "uid": fmt.Sprintf("pod-uid-%d", c.seq),
			"creationTimestamp": "2026-01-01T10:00:01Z",
			"labels":            M{"batch.kubernetes.io/job-name": name, "job-name": name},
			"ownerReferences":   []any{M{"kind": "Job", "name": name, "uid": job["metadata"].(M)["uid"], "controller": true}},
		},
		"status": M{
			"phase": podPhase,
			"containerStatuses": []any{M{
				"name": "script",
				"state": M{"terminated": M{
					"exitCode": out.exitCode,
					"message":  out.termMsg,
				}},
			}},
		},
	}
}

func makeStsObj(ns, name, uidStr, img string, replicas, partition int) M {
	rev := name + "-rev-" + v.Hash(img)[:8]
	return M{
		"apiVersion": "apps/v1", "kind": "StatefulSet",
		"metadata": M{"name": name, "namespace": ns, "uid": uidStr, "resourceVersion": "1", "generation": int64(1)},
		"spec": M{
			"serviceName":    name + "-headless",
			"replicas":       int64(replicas),
			"selector":       M{"matchLabels": M{"app": name}},
			"updateStrategy": M{"type": "RollingUpdate", "rollingUpdate": M{"partition": int64(partition)}},
			"template": M{
				"metadata": M{"labels": M{"app": name}},
				"spec":     M{"containers": []any{M{"name": "db", "image": img}}},
			},
			"volumeClaimTemplates": []any{M{
				"metadata": M{"name": "data"},
				"spec":     M{"accessModes": []any{"ReadWriteOnce"}, "resources": M{"requests": M{"storage": "100Gi"}}},
			}},
		},
		"status": M{
			"observedGeneration": int64(1),
			"replicas":           int64(replicas),
			"readyReplicas":      int64(replicas),
			"currentReplicas":    int64(replicas),
			"updatedReplicas":    int64(replicas),
			"currentRevision":    rev,
			"updateRevision":     rev,
		},
	}
}

func makeStsPod(ns, pname, stsName, stsUID, rev, img string, ready bool) M {
	condStatus := "True"
	if !ready {
		condStatus = "False"
	}
	return M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": pname, "namespace": ns, "uid": "uid-" + pname + "-" + rev,
			"labels":          M{"app": stsName, "controller-revision-hash": rev},
			"ownerReferences": []any{M{"kind": "StatefulSet", "name": stsName, "uid": stsUID, "controller": true}},
		},
		"spec": M{"containers": []any{M{"name": "db", "image": img}}},
		"status": M{
			"phase":             "Running",
			"conditions":        []any{M{"type": "Ready", "status": condStatus}},
			"containerStatuses": []any{M{"name": "db", "ready": ready, "image": img, "imageID": img, "state": M{"running": M{}}}},
		},
	}
}

func makeDsObj(ns, name, uidStr, img, strategy string, nodes int) M {
	rev := name + "-rev-" + v.Hash(img)[:8]
	return M{
		"apiVersion": "apps/v1", "kind": "DaemonSet",
		"metadata": M{"name": name, "namespace": ns, "uid": uidStr, "resourceVersion": "1", "generation": int64(1)},
		"spec": M{
			"selector":       M{"matchLabels": M{"app": name}},
			"updateStrategy": M{"type": strategy},
			"template": M{
				"metadata": M{"labels": M{"app": name}},
				"spec":     M{"containers": []any{M{"name": "agent", "image": img}}},
			},
		},
		"status": M{
			"observedGeneration":     int64(1),
			"desiredNumberScheduled": int64(nodes),
			"currentNumberScheduled": int64(nodes),
			"updatedNumberScheduled": int64(nodes),
			"numberReady":            int64(nodes),
			"numberUnavailable":      int64(0),
			"updateRevision":         rev,
		},
	}
}

func makeDsPod(ns, pname, dsName, dsUID, node, rev, img string, ready bool) M {
	condStatus := "True"
	if !ready {
		condStatus = "False"
	}
	return M{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": M{
			"name": pname, "namespace": ns, "uid": "uid-" + pname,
			"labels":          M{"app": dsName, "controller-revision-hash": rev},
			"ownerReferences": []any{M{"kind": "DaemonSet", "name": dsName, "uid": dsUID, "controller": true}},
		},
		"spec": M{"nodeName": node, "containers": []any{M{"name": "agent", "image": img}}},
		"status": M{
			"phase":             "Running",
			"conditions":        []any{M{"type": "Ready", "status": condStatus}},
			"containerStatuses": []any{M{"name": "agent", "ready": ready, "image": img, "imageID": img, "state": M{"running": M{}}}},
		},
	}
}

func statefulPolicy(t *testing.T, db store.Store, tgt v.Target, ai string, humans []string, resources map[string][]string, jobs []v.JobTemplate) *policy.Engine {
	t.Helper()
	humanActions := append(slices.Clone(allPermActions),
		"deploy", "ready", "service", "endpoints", "drain", "image", "scale", "config", "configure",
		"observe", "decision", "job", "statefulPatch", "statefulPartition", "statefulReady",
		"crPatch", "crReady", "daemonPatch", "daemonWave",
	)
	pol := v.Policy{
		Rules: []v.Rule{
			{
				Subjects:   []string{ai},
				Namespaces: []string{tgt.Namespace},
				Apps:       []string{tgt.App},
				Actions:    []string{"read", "subscribe", "propose", "assess", "job"},
				Jobs:       jobs,
			},
			{
				Subjects:    humans,
				Namespaces:  []string{tgt.Namespace},
				Apps:        []string{tgt.App},
				Actions:     humanActions,
				Images:      []string{"*"},
				MaxReplicas: 20,
				Resources:   resources,
				Jobs:        jobs,
			},
		},
	}
	fixtureRecord(t, db, store.Policies, "stateful-pol-"+tgt.App, pol, nil)
	return &policy.Engine{DB: db}
}

func seedStatefulSetCluster(c *statefulKubeCluster, ns, name, uidStr, img string, replicas int) {
	sts := makeStsObj(ns, name, uidStr, img, replicas, 0)
	rev := sts["status"].(M)["currentRevision"].(string)
	c.putObj(ns, "statefulsets", name, sts)
	c.putObj(ns, "services", name+"-headless", M{
		"apiVersion": "v1", "kind": "Service",
		"metadata": M{"name": name + "-headless", "namespace": ns, "uid": "svc-" + name + "-headless"},
		"spec":     M{"clusterIP": "None", "selector": M{"app": name}},
	})
	for i := range replicas {
		pname := fmt.Sprintf("%s-%d", name, i)
		c.putObj(ns, "pods", pname, makeStsPod(ns, pname, name, uidStr, rev, img, true))
		c.putObj(ns, "persistentvolumeclaims", fmt.Sprintf("data-%s", pname), M{
			"apiVersion": "v1", "kind": "PersistentVolumeClaim",
			"metadata": M{"name": fmt.Sprintf("data-%s", pname), "namespace": ns, "uid": "pvc-" + pname, "labels": M{"app": name}},
			"status":   M{"phase": "Bound"},
		})
	}
}

func TestStatefulSetImpactHonorsExplicitLimits(t *testing.T) {
	app := v.Application{
		Workload: &v.WorkloadSpec{Kind: v.WorkloadStatefulSet},
		Strategy: v.StrategyPartition,
		Versions: []v.Artifact{{ConfigMap: "config-v2"}},
	}
	preview := func() v.Preview {
		p := v.Preview{
			Allowed: true,
			Release: &v.ReleaseRecord{Candidate: v.VersionRef{Replicas: 3}, Risk: workflow.EffectiveRisk(app)},
			Impacts: []v.Impact{
				{Resource: "StatefulSet/redis", Effect: "update"},
				{Resource: "StatefulSet/redis", Effect: "update"},
				{Resource: "ConfigMap/config-v2", Effect: "create"},
			},
		}
		checkImpact(&p, app)
		return p
	}
	if p := preview(); !p.Allowed {
		t.Fatalf("default limits blocked a workload and its versioned ConfigMap: %+v", p.Findings)
	}
	app.Risk.MaxChangedResources, app.Risk.MaxReplicas = 1, 2
	p := preview()
	for _, code := range []string{"BLAST_RADIUS", "REPLICA_LIMIT"} {
		if p.Allowed || !slices.ContainsFunc(p.Findings, func(f v.Finding) bool { return f.Code == code }) {
			t.Fatalf("explicit limit %s ignored: %+v", code, p.Findings)
		}
	}
}

func TestStatefulSetPartitionRolloutPostPartitionHookAndForwardOnlyFreeze(t *testing.T) {
	imgV1 := "registry.example.org/db/pg@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/db/pg@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	hookImg := "docker.io/library/busybox@sha256:73aaf090f3d85aa34ee199857f03fa3a95c8ede2ffd4cc2cdb5b94e566b11662"
	lagHook := v.JobTemplate{Name: "check-lag", Purpose: "check", Image: hookImg, Interpreter: "/bin/sh", ServiceAccount: "default", Script: "echo ok"}
	tgt := v.Target{Namespace: "data", App: "pg-main"}
	ai := "system:serviceaccount:ops:ai-dba"
	alice := "oidc:alice@corp.io"

	setup := func(t *testing.T) (*Engine, *statefulKubeCluster, *time.Time, *[]string) {
		t.Helper()
		now := origin
		db := memory()
		kc := newStatefulKubeCluster(t)
		seedStatefulSetCluster(kc, "data", "pg-main", "sts-uid-1", imgV1, 4)
		sts := kc.getObj("data", "statefulsets", "pg-main")
		template := sts["spec"].(M)["template"].(M)["spec"].(M)
		template["containers"] = append(template["containers"].([]any), M{"name": "logging", "image": "logging:v1"})
		kc.putObj("data", "statefulsets", "pg-main", sts)

		app := v.Application{
			Target: tgt,
			Workload: &v.WorkloadSpec{
				Kind:        v.WorkloadStatefulSet,
				Name:        "pg-main",
				ServiceName: "pg-main-headless",
			},
			Container:         "db",
			Strategy:          v.StrategyPartition,
			Partitions:        []int{3, 1, 0},
			DataCompatibility: v.DataCompatibilityForwardOnly,
			Approval:          v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
			Hooks: &v.ReleaseHooks{
				PostPartition: &v.HookSpec{Template: "check-lag", TimeoutSeconds: 60, OnFailure: "pause"},
			},
			Risk: v.RiskPolicy{DecisionTimeoutSeconds: 600, OnBreach: "pause", OnDecisionTimeout: "pause"},
			Versions: []v.Artifact{
				{Version: "v16.1", Image: imgV1, Replicas: 4},
				{Version: "v16.2", Image: imgV2, Replicas: 4},
			},
		}
		fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)
		pol := statefulPolicy(t, db, tgt, ai, []string{alice}, map[string][]string{"StatefulSet": {"pg-main"}, "Service": {"pg-main-headless"}}, []v.JobTemplate{lagHook})
		drv := &executor.Kubernetes{Client: kc.client, DB: db, Clock: func() time.Time { return now }, PollInterval: 5 * time.Millisecond}
		e := New(db, pol, drv)
		e.Clock = func() time.Time { return now }
		e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
		var notices []string
		e.Notice = func(runID string) { notices = append(notices, runID) }
		if err := e.Recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		e.Ready.Store(true)

		// Adopt v16.1 zero-downtime first.
		hctx := humanCtx(t.Context(), alice, "dba")
		ap, err := e.AdoptionPlan(hctx, alice, tgt, "v16.1")
		if err != nil || !ap.Allowed {
			t.Fatalf("StatefulSet AdoptionPlan failed: %v", err)
		}
		adoptProp, err := e.Submit(t.Context(), ai, key(now, "adopt-prop"), v.Command{
			Kind:  "propose",
			Input: v.Input{Target: &tgt, Mode: "adopt", ReleaseVersion: "v16.1", PreviewDigest: ap.PreviewDigest, Reason: "adopt live pg", EvidenceRefs: []string{"inv/1"}},
		})
		if err != nil {
			t.Fatalf("adopt propose failed: %v", err)
		}
		if _, err := e.Submit(hctx, alice, key(now, "adopt-apply"), v.Command{
			Kind:  "adopt",
			Input: v.Input{Target: &tgt, ReleaseVersion: "v16.1", PreviewDigest: ap.PreviewDigest, ApprovalDigest: adoptProp.Run.Approval.Digest, Reason: "confirm adopt"},
		}); err != nil {
			t.Fatalf("adopt apply failed: %v", err)
		}
		return e, kc, &now, &notices
	}

	launchV2 := func(t *testing.T, e *Engine, now *time.Time) v.Response {
		t.Helper()
		ctx := t.Context()
		hctx := humanCtx(ctx, alice, "dba")
		plan, err := e.ReleasePlan(ctx, ai, tgt, "v16.2")
		if err != nil || !plan.Allowed {
			t.Fatalf("AI StatefulSet ReleasePlan failed: %v %+v", err, plan.Findings)
		}
		prop, err := e.Submit(ctx, ai, key(*now, "sts-prop"), v.Command{
			Kind: "propose",
			Input: v.Input{
				Target: &tgt, Mode: "release", ReleaseVersion: "v16.2",
				PreviewDigest: plan.PreviewDigest, Reason: "minor pg upgrade", EvidenceRefs: []string{"chg/1"},
			},
		})
		if err != nil {
			t.Fatalf("AI propose failed: %v", err)
		}
		started, err := e.Submit(hctx, alice, key(*now, "sts-submit"), v.Command{
			Kind: "release",
			Input: v.Input{
				Target: &tgt, ReleaseVersion: "v16.2", PreviewDigest: plan.PreviewDigest,
				ApprovalDigest: prop.Run.Approval.Digest, Reason: "Alice launches partition rollout",
			},
		})
		if err != nil {
			t.Fatalf("human release_submit failed: %v", err)
		}
		return started
	}

	rollout := func(t *testing.T, fault string) {
		e, kc, now, _ := setup(t)
		ctx := t.Context()
		hctx := humanCtx(ctx, alice, "dba")
		started := launchV2(t, e, now)
		changePodImage := func(image string) {
			pod := kc.getObj("data", "pods", "pg-main-0")
			pod["spec"].(M)["containers"].([]any)[0].(M)["image"] = image
			kc.putObj("data", "pods", "pg-main-0", pod)
		}
		changeRuntime := func(image string) {
			pod := kc.getObj("data", "pods", "pg-main-0")
			status := pod["status"].(M)["containerStatuses"].([]any)[0].(M)
			status["image"], status["imageID"] = image, image
			kc.putObj("data", "pods", "pg-main-0", pod)
		}

		for _, part := range []int{3, 1, 0} {
			ticks(t, e, 12)
			cur, err := e.Run(hctx, alice, started.RunID)
			if err != nil || cur.RunState != v.WaitingDecision {
				t.Fatalf("partition %d expected WaitingDecision, got err=%v state=%s", part, err, cur.RunState)
			}
			wantStep := fmt.Sprintf("reviewPartition-%d", part)
			g := e.gateReviews(cur.Run)[0]
			if g.StepID != wantStep {
				t.Fatalf("expected gate %s, got %s", wantStep, g.StepID)
			}
			// A Ready Pod may keep its revision label even if its image changes.
			if part == 3 || part == 0 {
				want, wrong := imgV1, imgV2
				if part == 0 {
					want, wrong = imgV2, imgV1
				}
				changePodImage(wrong)
				checkError(t, e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run), "NOT_READY")
				changePodImage(want)
				changeRuntime(wrong)
				checkError(t, e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run), "NOT_READY")
				changeRuntime(want)
			}
			// Verify postPartition hook evidence is bound in run_context.hooks!
			rc, err := e.Context(hctx, alice, cur.RunID, "full")
			if err != nil {
				t.Fatal(err)
			}
			hooks := rc["hooks"].([]hookSummary)
			wantHookStep := fmt.Sprintf("hook_postPartition_%d", part)
			foundHook := slices.ContainsFunc(hooks, func(h hookSummary) bool {
				return h.Stage == "postPartition" && h.StepID == wantHookStep && h.Outcome == "Passed" && h.Metrics["lag_ms"] == 2.0
			})
			if !foundHook {
				t.Fatalf("missing postPartition hook evidence for %s: %+v", wantHookStep, hooks)
			}

			// AI posts non-binding assessment; human decides in 1 step.
			if _, err := e.Submit(ctx, ai, key(*now, fmt.Sprintf("assess-%d", part)), v.Command{
				Kind: "vote",
				Input: v.Input{
					RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
					StepID: g.StepID, Iteration: g.Iteration, ApprovalDigest: g.Digest,
					Mode: "assess", Recommendation: v.RecommendationProceed,
					Reason: "lag healthy", Summary: fmt.Sprintf("partition %d lag 2ms", part), EvidenceRefs: []string{"prom/lag"},
				},
			}); err != nil {
				t.Fatalf("assess partition %d failed: %v", part, err)
			}
			if _, err := e.Submit(hctx, alice, key(*now, fmt.Sprintf("decide-%d", part)), v.Command{
				Kind: "decide",
				Input: v.Input{
					RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
					StepID: g.StepID, Iteration: g.Iteration,
					Decision: "continue", Reason: fmt.Sprintf("partition %d verified", part),
					EvidenceRefs: []string{"prom/lag"}, BusinessVerdict: "Passed",
				},
			}); err != nil {
				t.Fatalf("decide partition %d failed: %v", part, err)
			}
			if part == 3 && (fault == "template" || fault == "not-ready" || fault == "replaced-pvc") {
				switch fault {
				case "template":
					sts := kc.getObj("data", "statefulsets", "pg-main")
					sts["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["image"] = imgV1
					kc.putObj("data", "statefulsets", "pg-main", sts)
				case "replaced-pvc":
					pod := kc.getObj("data", "pods", "pg-main-3")
					pod["metadata"].(M)["uid"] = "new-pod"
					kc.putObj("data", "pods", "pg-main-3", pod)
					if err := e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run); err != nil {
						t.Fatalf("healthy replacement Pod blocked with unchanged PVC: %v", err)
					}
					pvc := kc.getObj("data", "persistentvolumeclaims", "data-pg-main-3")
					pvc["metadata"].(M)["uid"] = "new-pvc"
					kc.putObj("data", "persistentvolumeclaims", "data-pg-main-3", pvc)
					checkError(t, e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run), "RESOURCE_DRIFT")
				case "not-ready":
					pod := kc.getObj("data", "pods", "pg-main-3")
					pod["status"].(M)["conditions"].([]any)[0].(M)["status"] = "False"
					kc.putObj("data", "pods", "pg-main-3", pod)
				}
				ticks(t, e, 4)
				sts := kc.getObj("data", "statefulsets", "pg-main")
				partition := sts["spec"].(M)["updateStrategy"].(M)["rollingUpdate"].(M)["partition"]
				cur, err := e.Run(hctx, alice, started.RunID)
				if err != nil || cur.RunState != v.Paused || partition != float64(3) {
					t.Fatalf("expanded after gate evidence changed: partition=%v state=%v err=%v", partition, cur.RunState, err)
				}
				return
			}
		}

		if fault == "spec" {
			changePodImage(imgV1)
		} else if fault == "runtime" {
			changeRuntime(imgV1)
		}
		ticks(t, e, 10)
		final, err := e.Context(hctx, alice, started.RunID, "full")
		if err != nil {
			t.Fatal(err)
		}
		if fault != "" {
			if out := final["outcome"].(v.DeliveryOutcome); out.Circuit != "PROMOTION_BLOCKED" || out.StableVersion != "v16.1" {
				t.Fatalf("promoted with a stale StatefulSet Pod: %+v", out)
			}
			return
		}
		if out := final["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Promoted" || out.StableVersion != "v16.2" {
			t.Fatalf("expected Promoted v16.2, got %+v", out)
		}
		if kc.hookCalls["postPartition"] != 3 {
			t.Fatalf("expected 3 postPartition hook calls, got %d", kc.hookCalls["postPartition"])
		}
		if slices.Contains(kc.deletedKinds, "PersistentVolumeClaim") {
			t.Fatalf("PVC MUST NEVER BE DELETED, deleted=%v", kc.deletedKinds)
		}

		// Historical rollback of forwardOnly release MUST be blocked with 409 FORWARD_ONLY_NO_ROLLBACK!
		_, err = e.Submit(hctx, alice, key(*now, "fwd-hist-rb"), v.Command{
			Kind:  "operation",
			Input: v.Input{Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: started.RunID}},
		})
		checkError(t, err, v.CodeForwardOnlyRollback)

		// The promoted version no longer carries the adoption record. Its
		// own identity proof must protect patrol and the next release.
		pvc := kc.getObj("data", "persistentvolumeclaims", "data-pg-main-2")
		pvc["metadata"].(M)["uid"] = "another-pvc"
		kc.putObj("data", "persistentvolumeclaims", "data-pg-main-2", pvc)
		if obs, err := e.Inspect(hctx, alice, tgt); err != nil || obs.Status != "Drifted" || obs.ObservedVersion != "" || !slices.ContainsFunc(obs.Differences, func(d v.Difference) bool { return d.Field == "pvcIdentity" && !d.Repairable }) {
			t.Fatalf("PVC drift after promotion was not reported: %+v, %v", obs, err)
		}
		_, err = e.ReleasePlan(ctx, ai, tgt, "v16.1")
		checkError(t, err, "RESOURCE_DRIFT")
	}
	t.Run("full-partition-rollout-postPartition-hooks-and-forwardOnly-historical-rollback-block", func(t *testing.T) { rollout(t, "") })
	for _, fault := range []string{"spec", "runtime", "template", "not-ready", "replaced-pvc"} {
		t.Run("drift-after-vote-"+fault, func(t *testing.T) { rollout(t, fault) })
	}

	t.Run("forwardOnly-timeout-always-freezes-never-rollbacks", func(t *testing.T) {
		e, kc, now, notices := setup(t)
		ctx := t.Context()
		hctx := humanCtx(ctx, alice, "dba")
		started := launchV2(t, e, now)
		ticks(t, e, 12)

		cur, _ := e.Run(hctx, alice, started.RunID)
		if cur.RunState != v.WaitingDecision {
			t.Fatalf("expected WaitingDecision, got %s", cur.RunState)
		}
		// Advance clock past decisionDeadline (600s) -> MUST freeze/pause (NEVER auto-rollback!) and trigger incident notice.
		*now = now.Add(605 * time.Second)
		ticks(t, e, 5)

		frozen, err := e.Run(hctx, alice, started.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if frozen.Run.Release.Incident == nil || frozen.Run.Release.Incident.Action != "pause" || frozen.Run.Release.Incident.Code != "DECISION_TIMEOUT" {
			t.Fatalf("expected forwardOnly timeout freeze incident, got %+v", frozen.Run.Release.Incident)
		}
		if frozen.Run.Restore != nil || frozen.Run.Control.Mode != v.Suspended || frozen.RunState != v.Paused {
			t.Fatalf("forwardOnly timeout MUST NOT auto-rollback; state=%s mode=%s restore=%+v", frozen.RunState, frozen.Run.Control.Mode, frozen.Run.Restore)
		}
		if !slices.Contains(*notices, started.RunID) {
			t.Fatalf("expected incident notice for %s, got %v", started.RunID, *notices)
		}
		// Explicit rollback via run_control MUST be rejected with 409 FORWARD_ONLY_NO_ROLLBACK!
		_, err = e.Submit(hctx, alice, key(*now, "fwd-ctrl-rb"), v.Command{
			Kind: "control",
			Input: v.Input{
				RunID: frozen.RunID, BaseRevision: frozen.Revision, Epoch: frozen.Epoch,
				Control: "rollback", Reason: "try rollback",
			},
		})
		checkError(t, err, v.CodeForwardOnlyRollback)
		if slices.Contains(kc.deletedKinds, "PersistentVolumeClaim") {
			t.Fatalf("PVC deleted: %v", kc.deletedKinds)
		}
	})

	t.Run("forwardOnly-postPartition-hook-failure-freezes-never-rollbacks", func(t *testing.T) {
		e2, kc2, now2, notices2 := setup(t)
		kc2.onHookJob = func(stage string, _ int, env map[string]string) hookJobOutcome {
			return hookJobOutcome{
				exitCode: 1,
				termMsg:  fmt.Sprintf(`{"status":"failed","runId":%q,"stage":%q,"attemptId":%q,"code":"LAG_HIGH","summary":"lag 120s exceeds threshold"}`, env["AGENTCD_RUN_ID"], stage, env["AGENTCD_ATTEMPT_ID"]),
			}
		}
		hctx := humanCtx(t.Context(), alice, "dba")
		started := launchV2(t, e2, now2)
		ticks(t, e2, 12)

		frozen, _ := e2.Run(hctx, alice, started.RunID)
		if frozen.Run.Release.Incident == nil || frozen.Run.Release.Incident.Action != "pause" || frozen.Run.Restore != nil || frozen.Run.Control.Mode != v.Suspended {
			t.Fatalf("expected postPartition failure freeze (no rollback), got state=%s mode=%s incident=%+v restore=%+v", frozen.RunState, frozen.Run.Control.Mode, frozen.Run.Release.Incident, frozen.Run.Restore)
		}
		if !slices.Contains(*notices2, started.RunID) {
			t.Fatalf("expected incident notice on hook failure freeze, got %v", *notices2)
		}
	})
}

func TestStatefulSetBackwardCompatibleTimeoutPauseAndExplicitRollback(t *testing.T) {
	for _, scenario := range []string{"resume-rollback", "expired-rollback", "legacy-adoption"} {
		t.Run(scenario, func(t *testing.T) { statefulRollback(t, scenario) })
	}
}

func statefulRollback(t *testing.T, scenario string) {
	expired := scenario == "expired-rollback"
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	imgV1 := "registry.example.org/cache/redis@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/cache/redis@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	tgt := v.Target{Namespace: "cache", App: "redis-ring"}
	ai := "system:serviceaccount:ops:ai-sre"
	alice := "oidc:alice@corp.io"
	seedStatefulSetCluster(kc, "cache", "redis-ring", "sts-redis-uid", imgV1, 3)

	app := v.Application{
		Target:            tgt,
		Workload:          &v.WorkloadSpec{Kind: v.WorkloadStatefulSet, Name: "redis-ring", ServiceName: "redis-ring-headless"},
		Container:         "db",
		Strategy:          v.StrategyPartition,
		Partitions:        []int{2, 0},
		DataCompatibility: v.DataCompatibilityBackwardCompatible,
		Approval:          v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
		// Omit OnDecisionTimeout/OnBreach to verify StatefulSet defaults to pause!
		Risk: v.RiskPolicy{MaxReplicas: 10, MaxScaleDelta: 3, MaxChangedResources: 8, DecisionTimeoutSeconds: 300},
		Versions: []v.Artifact{
			{Version: "v7.1", Image: imgV1, Replicas: 3},
			{Version: "v7.2", Image: imgV2, Replicas: 3},
		},
	}
	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)
	pol := statefulPolicy(t, db, tgt, ai, []string{alice}, map[string][]string{"StatefulSet": {"redis-ring"}, "Service": {"redis-ring-headless"}}, nil)
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)

	hctx := humanCtx(ctx, alice, "sre")
	ap, err := e.AdoptionPlan(hctx, alice, tgt, "v7.1")
	if err != nil {
		t.Fatal(err)
	}
	propA, _ := e.Submit(ctx, ai, key(now, "adopt-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "adopt", ReleaseVersion: "v7.1", PreviewDigest: ap.PreviewDigest, Reason: "adopt redis", EvidenceRefs: []string{"inv/1"}},
	})
	if _, err := e.Submit(hctx, alice, key(now, "adopt-apply"), v.Command{
		Kind: "adopt", Input: v.Input{Target: &tgt, ReleaseVersion: "v7.1", PreviewDigest: ap.PreviewDigest, ApprovalDigest: propA.Run.Approval.Digest, Reason: "ok"},
	}); err != nil {
		t.Fatal(err)
	}

	var proof string
	if scenario == "legacy-adoption" {
		// Simulate a completed adoption persisted before PVC identity tracking.
		rec, state, err := e.target(ctx, tgt, false)
		if err != nil {
			t.Fatal(err)
		}
		proof = state.Application.Stable.PVCIdentityDigest
		state.Application.Stable.PVCIdentityDigest = ""
		state.Run.Release.Candidate.PVCIdentityDigest = ""
		if _, err := db.Update(ctx, store.Targets, rec, state); err != nil {
			t.Fatal(err)
		}
		row, err := db.Get(ctx, store.Runs, state.Run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Update(ctx, store.Runs, row, state.Run); err != nil {
			t.Fatal(err)
		}
	}

	plan, err := e.ReleasePlan(ctx, ai, tgt, "v7.2")
	if err != nil || !plan.Allowed {
		t.Fatalf("ReleasePlan failed: %v %+v", err, plan.Findings)
	}
	propR, _ := e.Submit(ctx, ai, key(now, "rel-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "release", ReleaseVersion: "v7.2", PreviewDigest: plan.PreviewDigest, Reason: "upgrade redis", EvidenceRefs: []string{"chg/2"}},
	})
	started, err := e.Submit(hctx, alice, key(now, "rel-submit"), v.Command{
		Kind: "release", Input: v.Input{Target: &tgt, ReleaseVersion: "v7.2", PreviewDigest: plan.PreviewDigest, ApprovalDigest: propR.Run.Approval.Digest, Reason: "launch"},
	})
	if err != nil {
		t.Fatal(err)
	}
	ticks(t, e, 10)

	// Timeout on backwardCompatible StatefulSet STILL defaults to pause (freeze, NOT auto-rollback)!
	now = now.Add(305 * time.Second)
	ticks(t, e, 5)
	frozen, _ := e.Run(hctx, alice, started.RunID)
	if frozen.Run.Release.Incident == nil || frozen.Run.Release.Incident.Action != "pause" || frozen.Run.Restore != nil {
		t.Fatalf("expected backwardCompatible timeout to default to pause, got incident=%+v restore=%+v", frozen.Run.Release.Incident, frozen.Run.Restore)
	}

	// Explicit human-triggered rollback SUCCEEDS on backwardCompatible StatefulSet!
	if _, err := e.Submit(hctx, alice, key(now, "explicit-rb"), v.Command{
		Kind: "control",
		Input: v.Input{
			RunID: frozen.RunID, BaseRevision: frozen.Revision, Epoch: frozen.Epoch,
			Control: "rollback", Reason: "human decided to revert redis",
		},
	}); err != nil {
		t.Fatalf("explicit human rollback failed: %v", err)
	}
	e = restartAtDispatch(t, e, "statefulReady")
	kc.delayGenerationOnce()
	if expired {
		now = now.Add(301 * time.Second)
	}
	ticks(t, e, 15)

	final, err := e.Context(hctx, alice, started.RunID, "full")
	if err != nil {
		t.Fatal(err)
	}
	if expired {
		res, err := e.Run(hctx, alice, started.RunID)
		if err != nil || res.Run.Restore == nil || res.Run.Restore.State != v.Failed || final["outcome"].(v.DeliveryOutcome).DeliveryOutcome != "RecoveryRequired" {
			t.Fatalf("expired restore lost its original deadline: %v, %+v", err, final["outcome"])
		}
		return
	}
	if out := final["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Restored" || out.StableVersion != "v7.1" {
		t.Fatalf("expected Restored v7.1, got %+v (run=%+v)", out, final["run"])
	}
	if scenario == "legacy-adoption" {
		_, state, err := e.target(ctx, tgt, false)
		if err != nil || proof == "" || state.Application.Stable.PVCIdentityDigest != proof {
			t.Fatalf("restored legacy baseline lost the approved PVC identities: %+v, %v", state.Application, err)
		}
	}
	// Live StatefulSet must be back on imgV1 with partition=0 and ZERO PVC deletions!
	liveSts := kc.getObj("cache", "statefulsets", "redis-ring")
	liveImg := liveSts["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["image"].(string)
	livePart := int(liveSts["spec"].(M)["updateStrategy"].(M)["rollingUpdate"].(M)["partition"].(float64))
	if liveImg != imgV1 || livePart != 0 {
		t.Fatalf("expected live StatefulSet restored to %s partition=0, got img=%s partition=%d", imgV1, liveImg, livePart)
	}
	if slices.Contains(kc.deletedKinds, "PersistentVolumeClaim") {
		t.Fatalf("PVC MUST NEVER BE DELETED during rollback: %v", kc.deletedKinds)
	}
}

func TestStatefulHistoricalRestorePreservesReviewedPVCs(t *testing.T) {
	legacy := v.VersionRef{Version: "v1", Image: "redis:v1", RunID: "first", Slot: v.Slot{Deployment: "redis", Track: "statefulset"}}
	current := legacy
	current.PVCIdentityDigest = v.Digest(map[string]string{"data-redis-0": "pvc-1"})
	replaced, changed := current, current
	replaced.PVCIdentityDigest = v.Digest(map[string]string{"data-redis-0": "pvc-2"})
	changed.Image = "redis:other"
	if !sameVersionRef(legacy, current) || sameVersionRef(current, legacy) || sameVersionRef(current, replaced) || sameVersionRef(legacy, changed) {
		t.Fatal("only one-way PVC identity backfill may differ from a legacy stable version")
	}
	now := origin
	source := &v.Run{ID: legacy.RunID, Release: &v.ReleaseRecord{
		WorkloadKind: v.WorkloadStatefulSet, Candidate: legacy, PromotedAt: &now,
		Stable: &v.VersionRef{Version: "v0", RunID: "older", Slot: legacy.Slot},
	}}
	state := &v.TargetState{Application: &v.ApplicationState{Stable: &current}}
	restore := &v.Run{ID: "restore"}
	if err := prepareHistoricalRestore(state, restore, source); err != nil {
		t.Fatal(err)
	}
	if restore.Release.Stable.PVCIdentityDigest != current.PVCIdentityDigest || restore.Release.Candidate.PVCIdentityDigest != current.PVCIdentityDigest || source.Release.Stable.PVCIdentityDigest != "" {
		t.Fatal("historical restore must carry reviewed PVCs without modifying the archive")
	}
	source.Release.Stable.PVCIdentityDigest = replaced.PVCIdentityDigest
	checkError(t, prepareHistoricalRestore(state, &v.Run{ID: "bad"}, source), "HISTORY_INCOMPLETE")
}

func TestVersionedConfigPatrolMatchesStableCheck(t *testing.T) {
	for _, kind := range []string{v.WorkloadStatefulSet, v.WorkloadDaemonSet} {
		t.Run(kind, func(t *testing.T) {
			ctx, db, kc := t.Context(), memory(), newStatefulKubeCluster(t)
			drv := &executor.Kubernetes{Client: kc.client, DB: db}
			e := New(db, &policy.Engine{DB: db}, drv)
			tgt := v.Target{Namespace: "ops", App: "test"}
			app := v.Application{Target: tgt, Workload: &v.WorkloadSpec{Kind: kind, Name: tgt.App}, Patrol: v.PatrolPolicy{Mode: "notify"}}
			ref := v.VersionRef{Version: "v1", Image: "example:v1", Replicas: 1, ConfigMap: "settings", ConfigDigest: v.Digest(M{"mode": "on"})}
			var workload, pod M
			if kind == v.WorkloadStatefulSet {
				app.Container = "db"
				workload = makeStsObj(tgt.Namespace, tgt.App, "workload-1", ref.Image, 1, 0)
				pod = makeStsPod(tgt.Namespace, "test-0", tgt.App, "workload-1", workload["status"].(M)["currentRevision"].(string), ref.Image, true)
			} else {
				app.Container = "agent"
				workload = makeDsObj(tgt.Namespace, tgt.App, "workload-1", ref.Image, "OnDelete", 1)
				pod = makeDsPod(tgt.Namespace, "test-0", tgt.App, "workload-1", "node-1", workload["status"].(M)["updateRevision"].(string), ref.Image, true)
			}
			for _, obj := range []M{workload["spec"].(M)["template"].(M), pod} {
				obj["spec"].(M)["containers"].([]any)[0].(M)["envFrom"] = []any{M{"configMapRef": M{"name": ref.ConfigMap}}}
			}
			kc.putObj(tgt.Namespace, strings.ToLower(kind)+"s", tgt.App, workload)
			kc.putObj(tgt.Namespace, "pods", "test-0", pod)
			cm := v.Resource{Kind: "ConfigMap", Name: ref.ConfigMap}
			for r, uid := range map[v.Resource]string{{Kind: kind, Name: tgt.App}: "workload-1", cm: "cm-1"} {
				fixtureRecord(t, db, store.Bindings, r.BindingName(tgt.Namespace), v.Binding{Target: tgt, Resource: r}, v.BindingState{UID: uid})
			}
			st := &v.TargetState{Application: &v.ApplicationState{Mode: "active", Stable: &ref, TopologyDigest: workflow.Topology(app)}}
			for _, tc := range []struct {
				name, uid, mode, drift string
				immutable              bool
			}{
				{"missing", "", "", "presence", true},
				{"healthy", "cm-1", "on", "", true},
				{"replaced", "cm-2", "on", "ownership", true},
				{"changed", "cm-1", "off", "configDigest", true},
				{"mutable", "cm-1", "on", "immutable", false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					if tc.uid != "" {
						kc.putObj(tgt.Namespace, "configmaps", cm.Name, M{
							"apiVersion": "v1", "kind": cm.Kind,
							"metadata":  M{"namespace": tgt.Namespace, "name": cm.Name, "uid": tc.uid},
							"immutable": tc.immutable, "data": M{"mode": tc.mode},
						})
					}
					stableErr := drv.CheckStable(ctx, app, ref)
					obs, _, err := e.inspect(ctx, "observer", app, "digest", st)
					if err != nil || len(obs.Running) != 1 {
						t.Fatalf("inspect failed: %+v, %v", obs, err)
					}
					if tc.drift == "" {
						if stableErr != nil || obs.Status != "Healthy" || obs.ObservedVersion != ref.Version || obs.Running[0].Version != ref.Version {
							t.Fatalf("valid ConfigMap not accepted: %+v, %v", obs, stableErr)
						}
						return
					}
					checkError(t, stableErr, "RESOURCE_DRIFT")
					if obs.Status != "Drifted" || obs.ObservedVersion != "" || obs.Running[0].Version != "" || len(obs.Differences) != 1 || obs.Differences[0].Resource != cm || obs.Differences[0].Field != tc.drift || obs.Differences[0].Repairable {
						t.Fatalf("expected manual ConfigMap drift %s: %+v", tc.drift, obs)
					}
				})
			}
		})
	}
}

func TestOperatorCustomResourceLifecycleAdoptionAndPatrol(t *testing.T) {
	t.Run("promote-and-patrol", func(t *testing.T) { operatorLifecycle(t, "promote") })
	t.Run("drift-during-readiness-recovery", func(t *testing.T) { operatorLifecycle(t, "drift") })
	t.Run("automatic-rollback", func(t *testing.T) { operatorLifecycle(t, "rollback") })
}

func operatorLifecycle(t *testing.T, scenario string) {
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	imgV1 := "ghcr.io/cloudnative-pg/postgresql@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "ghcr.io/cloudnative-pg/postgresql@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	tgt := v.Target{Namespace: "data", App: "orders-cnpg"}
	ai := "system:serviceaccount:ops:ai-dba"
	alice := "oidc:alice@corp.io"

	kc.putObj("data", "clusters", "orders-cnpg", M{
		"apiVersion": "postgresql.cnpg.io/v1", "kind": "Cluster",
		"metadata": M{"name": "orders-cnpg", "namespace": "data", "uid": "cr-uid-1", "resourceVersion": "1", "generation": int64(1)},
		"spec": M{
			"instances":  int64(3),
			"imageName":  imgV1,
			"storage":    M{"size": "500Gi"}, // Operator-owned field MUST be preserved by SSA!
			"postgresql": M{"parameters": M{"max_connections": "200", "unmanaged": "keep"}},
		},
		"status": M{
			"observedGeneration": int64(1),
			"image":              imgV1,
			"phase":              "Cluster in healthy state",
			"health":             M{"status": "True"},
			"conditions":         []any{M{"type": "Ready", "status": "True"}},
		},
	})

	app := v.Application{
		Target: tgt,
		Workload: &v.WorkloadSpec{
			Kind:          v.WorkloadCustomResource,
			Name:          "orders-cnpg",
			APIVersion:    "postgresql.cnpg.io/v1",
			ResourceKind:  "Cluster",
			ManagedFields: &v.ManagedFieldsSpec{ImagePath: ".spec.imageName", ConfigPath: ".spec.postgresql.parameters"},
			Readiness: &v.CRReadinessSpec{
				ImagePath: ".status.image",
				Conditions: []v.CRCondition{
					{Path: ".status.phase", Equals: "Cluster in healthy state"},
					{Path: ".status.conditions[type=Ready].status", Equals: "True"},
					{Path: ".status.health.status", Equals: "True"},
				},
			},
		},
		Strategy:          v.StrategyOperator,
		DataCompatibility: v.DataCompatibilityForwardOnly,
		Approval:          v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
		Patrol:            v.PatrolPolicy{Mode: "auto", IntervalSeconds: 60, GraceSeconds: 30},
		Risk:              v.RiskPolicy{DecisionTimeoutSeconds: 600, OnBreach: "pause", OnDecisionTimeout: "pause"},
		Versions: []v.Artifact{
			{Version: "v16.1", Image: imgV1, Replicas: 1, Config: map[string]string{"max_connections": "200"}},
			{Version: "v16.2", Image: imgV2, Replicas: 1, Config: map[string]string{"max_connections": "400"}},
		},
	}
	if scenario == "rollback" {
		app.DataCompatibility = v.DataCompatibilityBackwardCompatible
		app.Risk.OnDecisionTimeout = "rollback"
	}
	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)
	pol := statefulPolicy(t, db, tgt, ai, []string{alice}, map[string][]string{"Cluster": {"orders-cnpg"}}, nil)
	gv := schema.GroupVersion{Group: "postgresql.cnpg.io", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("Cluster"), meta.RESTScopeNamespace)
	drv := &executor.Kubernetes{Client: kc.client, DB: db, Mapper: mapper, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)

	hctx := humanCtx(ctx, alice, "dba")
	// 1. Adopt live CR zero-downtime.
	params := func(o M) M { return o["spec"].(M)["postgresql"].(M)["parameters"].(M) }
	before := kc.getObj("data", "clusters", "orders-cnpg")
	params(before)["max_connections"] = "300"
	kc.putObj("data", "clusters", "orders-cnpg", before)
	_, err := e.AdoptionPlan(hctx, alice, tgt, "v16.1")
	checkError(t, err, "ARTIFACT_MISMATCH")
	params(before)["max_connections"] = "200"
	kc.putObj("data", "clusters", "orders-cnpg", before)
	ap, err := e.AdoptionPlan(hctx, alice, tgt, "v16.1")
	if err != nil || !ap.Allowed {
		t.Fatalf("CR AdoptionPlan failed: %v", err)
	}
	propA, err := e.Submit(ctx, ai, key(now, "cr-adopt-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "adopt", ReleaseVersion: "v16.1", PreviewDigest: ap.PreviewDigest, Reason: "adopt cnpg", EvidenceRefs: []string{"inv/cr"}},
	})
	if err != nil {
		t.Fatalf("CR adopt propose failed: %v", err)
	}
	if _, err := e.Submit(hctx, alice, key(now, "cr-adopt-apply"), v.Command{
		Kind: "adopt", Input: v.Input{Target: &tgt, ReleaseVersion: "v16.1", PreviewDigest: ap.PreviewDigest, ApprovalDigest: propA.Run.Approval.Digest, Reason: "confirm"},
	}); err != nil {
		t.Fatalf("CR adopt failed: %v", err)
	}

	// 2. Plan, propose, single-step human submit -> crPatch -> crReady -> review100 -> Promoted!
	plan, err := e.ReleasePlan(ctx, ai, tgt, "v16.2")
	if err != nil || !plan.Allowed {
		t.Fatalf("CR ReleasePlan failed: %v %+v", err, plan.Findings)
	}
	propR, err := e.Submit(ctx, ai, key(now, "cr-rel-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "release", ReleaseVersion: "v16.2", PreviewDigest: plan.PreviewDigest, Reason: "upgrade cnpg", EvidenceRefs: []string{"chg/cr"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	started, err := e.Submit(hctx, alice, key(now, "cr-rel-submit"), v.Command{
		Kind: "release", Input: v.Input{Target: &tgt, ReleaseVersion: "v16.2", PreviewDigest: plan.PreviewDigest, ApprovalDigest: propR.Run.Approval.Digest, Reason: "launch"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if scenario == "drift" {
		e = restartAtDispatch(t, e, "crReady")
		changed := kc.getObj("data", "clusters", "orders-cnpg")
		params(changed)["max_connections"] = "999"
		kc.putObj("data", "clusters", "orders-cnpg", changed)
		ticks(t, e, 6)
		cur, err := e.Run(hctx, alice, started.RunID)
		if err != nil || cur.RunState != v.Paused {
			t.Fatalf("expected a pause before the Operator gate: %s, %v", cur.RunState, err)
		}
		if step := workflow.Latest(cur.Run, "crReady"); step == nil || step.Code != "RESOURCE_DRIFT" {
			t.Fatalf("readiness did not verify managed fields after recovery: %+v", step)
		}
		return
	}
	ticks(t, e, 10)
	cur, _ := e.Run(hctx, alice, started.RunID)
	if cur.RunState != v.WaitingDecision {
		t.Fatalf("expected CR WaitingDecision, got %s", cur.RunState)
	}
	live := kc.getObj("data", "clusters", "orders-cnpg")
	status := live["status"].(M)
	for _, condition := range []M{status["conditions"].([]any)[0].(M), status["health"].(M)} {
		condition["observedGeneration"] = 1
		kc.putObj("data", "clusters", "orders-cnpg", live)
		checkError(t, e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run), "NOT_READY")
		condition["observedGeneration"] = live["metadata"].(M)["generation"]
		kc.putObj("data", "clusters", "orders-cnpg", live)
		if err := e.Driver.(applicationDriver).VerifyGate(ctx, cur.Run); err != nil {
			t.Fatalf("current condition rejected: %v", err)
		}
		delete(condition, "observedGeneration")
		kc.putObj("data", "clusters", "orders-cnpg", live)
	}
	if scenario == "rollback" {
		now = now.Add(605 * time.Second)
		e = restartAtDispatch(t, e, "crReady")
		kc.delayGenerationOnce()
		ticks(t, e, 12)
		final, err := e.Context(hctx, alice, started.RunID, "full")
		if err != nil {
			t.Fatal(err)
		}
		if out := final["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Restored" || out.StableVersion != "v16.1" {
			t.Fatalf("automatic Operator rollback failed: %+v", out)
		}
		cr := kc.getObj("data", "clusters", "orders-cnpg")
		if cr["spec"].(M)["imageName"] != imgV1 || params(cr)["max_connections"] != "200" || params(cr)["unmanaged"] != "keep" {
			t.Fatalf("unexpected Operator spec after rollback: %+v", cr["spec"])
		}
		return
	}
	g := e.gateReviews(cur.Run)[0]
	if _, err := e.Submit(hctx, alice, key(now, "cr-decide"), v.Command{
		Kind: "decide",
		Input: v.Input{
			RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
			StepID: g.StepID, Iteration: g.Iteration,
			Decision: "continue", Reason: "cnpg healthy", EvidenceRefs: []string{"cnpg/status"}, BusinessVerdict: "Passed",
		},
	}); err != nil {
		t.Fatalf("CR decide failed: %v", err)
	}
	ticks(t, e, 10)
	final, _ := e.Context(hctx, alice, started.RunID, "full")
	if out := final["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Promoted" || out.StableVersion != "v16.2" {
		t.Fatalf("expected Promoted v16.2, got %+v", out)
	}

	// Verify Operator-owned sibling fields (.spec.storage.size) were preserved untouched!
	liveCR := kc.getObj("data", "clusters", "orders-cnpg")
	if liveCR["spec"].(M)["storage"].(M)["size"] != "500Gi" || liveCR["spec"].(M)["imageName"] != imgV2 {
		t.Fatalf("SSA corrupted sibling CR fields: %+v", liveCR["spec"])
	}
	if params(liveCR)["max_connections"] != "400" || params(liveCR)["unmanaged"] != "keep" {
		t.Fatalf("unexpected parameters after release: %+v", params(liveCR))
	}
	params(liveCR)["unmanaged"] = "external"
	kc.putObj("data", "clusters", "orders-cnpg", liveCR)
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatal(err)
	}
	if _, st, _ := e.target(ctx, tgt, false); st.Inspection == nil || st.Inspection.Status != "Healthy" {
		t.Fatalf("unmanaged key caused drift: %+v", st.Inspection)
	}
	params(liveCR)["max_connections"] = "999"
	kc.putObj("data", "clusters", "orders-cnpg", liveCR)
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatal(err)
	}
	_, st, _ := e.target(ctx, tgt, false)
	if got := st.Inspection; got == nil || got.Status != "Drifted" || got.ObservedVersion != "" || len(got.Differences) != 1 || got.Differences[0].Field != "managedConfig" || got.Differences[0].Repairable {
		t.Fatalf("managed config drift not reported for manual intervention: %+v", got)
	}
	_, err = e.ReleasePlan(ctx, ai, tgt, "v16.1")
	checkError(t, err, "RESOURCE_DRIFT")
	params(liveCR)["max_connections"] = "400"

	// 3. Patrol on drifted CR MUST NOT auto-repair when approval.requireHuman=true!
	liveCR["spec"].(M)["imageName"] = imgV1
	liveCR["status"].(M)["image"] = imgV1
	kc.putObj("data", "clusters", "orders-cnpg", liveCR)
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatalf("Patrol failed: %v", err)
	}
	now = now.Add(35 * time.Second)
	if err := e.Patrol(ctx, tgt); err != nil {
		t.Fatalf("Patrol #2 failed: %v", err)
	}
	if _, st, _ := e.target(ctx, tgt, false); st.Inspection == nil || st.Inspection.Blocked != "APPROVAL_REQUIRED" || st.Run != nil && st.Run.Repair != nil {
		t.Fatalf("Patrol must block auto-repair when requireHuman=true; inspection=%+v run=%+v", st.Inspection, st.Run)
	} else if st.Inspection.ObservedVersion != "" {
		t.Fatalf("reported v16.1 from its image despite v16.2 parameters: %+v", st.Inspection)
	}
	params(liveCR)["max_connections"] = "200"
	kc.putObj("data", "clusters", "orders-cnpg", liveCR)
	if obs, err := e.Inspect(hctx, alice, tgt); err != nil || obs.Status != "Drifted" || obs.ObservedVersion != "v16.1" {
		t.Fatalf("failed to identify the other matching version: %+v, %v", obs, err)
	}

	// An image-only Operator source remains valid. A source that expands
	// into an unsupported ConfigMap must not create an unusable CI pin.
	updateAppSpec(t, e, tgt, func(a *v.Application) {
		a.Versions = nil
		a.ArtifactSource = &v.ArtifactSource{Repository: "ghcr.io/cloudnative-pg/postgresql", TagPattern: "^v[0-9]+$", ConfigMap: "settings-{version}", Config: map[string]string{"max_connections": "200"}}
	})
	cmd := v.Command{Kind: "register", Input: v.Input{Target: &tgt, ReleaseVersion: "v17", Image: imgV1}}
	_, err = e.Submit(ctx, alice, key(now, "cr-config-source"), cmd)
	checkError(t, err, "INVALID_PLAN")
	if _, state, err := e.target(ctx, tgt, false); err != nil || len(state.Catalog) != 0 {
		t.Fatalf("invalid source left a CI pin: %+v, %v", state.Catalog, err)
	}
	updateAppSpec(t, e, tgt, func(a *v.Application) {
		a.ArtifactSource.ConfigMap, a.ArtifactSource.Config = "", nil
	})
	if _, err := e.Submit(ctx, alice, key(now, "cr-image-source"), cmd); err != nil {
		t.Fatalf("image-only CI registration failed: %v", err)
	}
}

func TestDaemonSetWaveLifecycleAdoptionRollbackAndStateBudget(t *testing.T) {
	for _, scenario := range []string{"promote-and-rollback", "drift-after-final-vote", "lost-canary", "empty-canary"} {
		t.Run(scenario, func(t *testing.T) { daemonSetLifecycle(t, scenario) })
	}
}

func daemonSetLifecycle(t *testing.T, scenario string) {
	driftAfterVote := scenario == "drift-after-final-vote"
	ctx, now, db := t.Context(), origin, memory()
	kc := newStatefulKubeCluster(t)
	imgV1 := "registry.example.org/ops/node-agent@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	imgV2 := "registry.example.org/ops/node-agent@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	tgt := v.Target{Namespace: "ops", App: "node-agent"}
	ai := "system:serviceaccount:ops:ai-sre"
	alice := "oidc:alice@corp.io"

	ds := makeDsObj("ops", "node-agent", "ds-uid-1", imgV1, "OnDelete", 4)
	podSpec := ds["spec"].(M)["template"].(M)["spec"].(M)
	podSpec["containers"] = append(podSpec["containers"].([]any), M{"name": "sidecar", "image": imgV1})
	rev1 := ds["status"].(M)["updateRevision"].(string)
	kc.putObj("ops", "daemonsets", "node-agent", ds)
	for i := range 4 {
		n := fmt.Sprintf("worker-%d", i)
		role := "general"
		if i == 0 && scenario != "empty-canary" {
			role = "canary"
		}
		kc.putObj("_cluster", "nodes", n, M{"apiVersion": "v1", "kind": "Node", "metadata": M{"name": n, "labels": M{"role": role}}})
		kc.putObj("ops", "pods", fmt.Sprintf("node-agent-%s", n), makeDsPod("ops", fmt.Sprintf("node-agent-%s", n), "node-agent", "ds-uid-1", n, rev1, imgV1, true))
	}

	app := v.Application{
		Target:    tgt,
		Workload:  &v.WorkloadSpec{Kind: v.WorkloadDaemonSet, Name: "node-agent"},
		Container: "agent",
		Strategy:  v.StrategyWave,
		Waves: []v.DaemonWaveSpec{
			{Name: "canary", NodeSelector: map[string]string{"role": "canary"}, MaxUnavailable: 1},
			{Name: "rest", Percent: 100, MaxUnavailable: 2},
		},
		Approval: v.ApprovalPolicy{Mode: "independent", RequireHuman: true, TTLSeconds: 600, StartUTC: "00:00", EndUTC: "23:59"},
		Risk:     v.RiskPolicy{DecisionTimeoutSeconds: 600, OnBreach: "pause", OnDecisionTimeout: "pause"},
		Versions: []v.Artifact{
			{Version: "v1.0.0", Image: imgV1},
			{Version: "v2.0.0", Image: imgV2},
		},
	}
	fixtureRecord(t, db, store.Applications, applicationName(tgt), app, nil)
	pol := statefulPolicy(t, db, tgt, ai, []string{alice}, map[string][]string{"DaemonSet": {"node-agent"}}, nil)
	drv := &executor.Kubernetes{Client: kc.client, DB: db, PollInterval: 5 * time.Millisecond}
	e := New(db, pol, drv)
	e.Clock = func() time.Time { return now }
	e.Human = v.HumanPolicy{Prefixes: []string{"oidc:"}}
	if err := e.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	e.Ready.Store(true)

	hctx := humanCtx(ctx, alice, "sre")
	// 1. Adopt live DaemonSet zero-downtime.
	ap, err := e.AdoptionPlan(hctx, alice, tgt, "v1.0.0")
	if err != nil || !ap.Allowed {
		t.Fatalf("DaemonSet AdoptionPlan failed: %v", err)
	}
	propA, _ := e.Submit(ctx, ai, key(now, "ds-adopt-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "adopt", ReleaseVersion: "v1.0.0", PreviewDigest: ap.PreviewDigest, Reason: "adopt ds", EvidenceRefs: []string{"inv/ds"}},
	})
	if _, err := e.Submit(hctx, alice, key(now, "ds-adopt-apply"), v.Command{
		Kind: "adopt", Input: v.Input{Target: &tgt, ReleaseVersion: "v1.0.0", PreviewDigest: ap.PreviewDigest, ApprovalDigest: propA.Run.Approval.Digest, Reason: "ok"},
	}); err != nil {
		t.Fatalf("DaemonSet adopt failed: %v", err)
	}

	// 2. Plan, propose, submit -> daemonPatch -> daemonWave(canary) -> reviewWave-canary -> daemonWave(rest) -> reviewWave-rest -> Promoted!
	plan, err := e.ReleasePlan(ctx, ai, tgt, "v2.0.0")
	if err != nil || !plan.Allowed {
		t.Fatalf("DaemonSet ReleasePlan failed: %v %+v", err, plan.Findings)
	}
	propR, _ := e.Submit(ctx, ai, key(now, "ds-rel-prop"), v.Command{
		Kind: "propose", Input: v.Input{Target: &tgt, Mode: "release", ReleaseVersion: "v2.0.0", PreviewDigest: plan.PreviewDigest, Reason: "upgrade agent", EvidenceRefs: []string{"chg/ds"}},
	})
	started, err := e.Submit(hctx, alice, key(now, "ds-rel-submit"), v.Command{
		Kind: "release", Input: v.Input{Target: &tgt, ReleaseVersion: "v2.0.0", PreviewDigest: plan.PreviewDigest, ApprovalDigest: propR.Run.Approval.Digest, Reason: "launch"},
	})
	if err != nil {
		t.Fatal(err)
	}

	e = restartAtDispatch(t, e, "daemonWave")
	if kc.getObj("ops", "pods", "node-agent-worker-0") == nil {
		t.Fatal("startup probe replaced a Pod before worker recovery")
	}
	for i, wave := range []string{"canary", "rest"} {
		if i == 1 && scenario == "lost-canary" {
			e = restartAtDispatch(t, e, "daemonWave")
			kc.mu.Lock()
			for _, pod := range kc.objs[tgt.Namespace]["pods"] {
				if pod["spec"].(M)["nodeName"] == "worker-0" {
					pod["spec"].(M)["containers"].([]any)[0].(M)["image"] = imgV1
					pod["status"].(M)["containerStatuses"].([]any)[0].(M)["image"] = imgV1
				}
			}
			kc.mu.Unlock()
		}
		ticks(t, e, 12)
		cur, err := e.Run(hctx, alice, started.RunID)
		if scenario == "empty-canary" || i == 1 && scenario == "lost-canary" {
			if err != nil || cur.RunState != v.Paused || len(kc.deletedKinds) != i {
				t.Fatalf("expanded without a healthy canary: state=%s err=%v deletions=%v", cur.RunState, err, kc.deletedKinds)
			}
			return
		}
		if err != nil || cur.RunState != v.WaitingDecision {
			t.Fatalf("wave %s expected WaitingDecision, got err=%v state=%s", wave, err, cur.RunState)
		}
		g := e.gateReviews(cur.Run)[0]
		wantGate := fmt.Sprintf("reviewWave-%d", i+1)
		if g.StepID != wantGate {
			t.Fatalf("expected gate %s for wave %s, got %s", wantGate, wave, g.StepID)
		}
		if _, err := e.Submit(hctx, alice, key(now, "ds-decide-"+wave), v.Command{
			Kind: "decide",
			Input: v.Input{
				RunID: cur.RunID, BaseRevision: cur.Revision, Epoch: cur.Epoch,
				StepID: g.StepID, Iteration: g.Iteration,
				Decision: "continue", Reason: "wave " + wave + " healthy", EvidenceRefs: []string{"metrics/" + wave}, BusinessVerdict: "Passed",
			},
		}); err != nil {
			t.Fatalf("wave %s decide failed: %v", wave, err)
		}
	}
	if driftAfterVote {
		kc.mu.Lock()
		for _, pod := range kc.objs[tgt.Namespace]["pods"] {
			pod["spec"].(M)["containers"].([]any)[0].(M)["image"] = imgV1
			break
		}
		kc.mu.Unlock()
	}
	ticks(t, e, 10)
	final, _ := e.Context(hctx, alice, started.RunID, "full")
	if driftAfterVote {
		if out := final["outcome"].(v.DeliveryOutcome); out.Circuit != "PROMOTION_BLOCKED" || out.StableVersion != "v1.0.0" {
			t.Fatalf("promoted with a stale DaemonSet Pod: %+v", out)
		}
		return
	}
	if out := final["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Promoted" || out.StableVersion != "v2.0.0" {
		t.Fatalf("expected Promoted v2.0.0, got %+v", out)
	}

	// Verify state size stays compact well below maxState (780 KiB).
	_, st, _ := e.target(ctx, tgt, false)
	if sz := v.Size(st); sz >= maxState {
		t.Fatalf("TargetState exceeded budget: %d >= %d", sz, maxState)
	}

	// 3. Explicit human historical rollback restores DaemonSet template (v1.0.0) and replaces wave pods cleanly!
	rbRes, err := e.Submit(hctx, alice, key(now, "ds-hist-rb"), v.Command{
		Kind:  "operation",
		Input: v.Input{Target: &tgt, Action: &v.Action{Type: "rollback", SourceRunID: started.RunID}},
	})
	if err != nil {
		t.Fatalf("DaemonSet historical rollback failed: %v", err)
	}
	e = restartAtDispatch(t, e, "ready")
	kc.delayGenerationOnce()
	ticks(t, e, 15)
	rbFinal, err := e.Context(hctx, alice, rbRes.RunID, "full")
	if err != nil {
		t.Fatal(err)
	}
	if out := rbFinal["outcome"].(v.DeliveryOutcome); out.DeliveryOutcome != "Restored" || out.StableVersion != "v1.0.0" {
		t.Fatalf("expected DaemonSet Restored v1.0.0, got %+v (run=%+v)", out, rbFinal["run"])
	}
	liveDS := kc.getObj("ops", "daemonsets", "node-agent")
	liveImg := liveDS["spec"].(M)["template"].(M)["spec"].(M)["containers"].([]any)[0].(M)["image"].(string)
	if liveImg != imgV1 {
		t.Fatalf("expected live DaemonSet image restored to %s, got %s", imgV1, liveImg)
	}
	_ = strconv.Itoa(0)
}
