// Package recovery exports, verifies and restores a quiesced AgentCD namespace.
package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/leadership"
	"agentcd/internal/store"
	coordination "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const format = "agentcd.io/management-v2"

var order = []string{store.Policies, store.Applications, store.Archives, store.Revisions, store.Bindings, store.Requests, store.Runs, store.Notices, store.Targets}

type (
	failErr struct{ err error }
	record  struct {
		Name   string          `json:"name"`
		Spec   json.RawMessage `json:"spec"`
		Status json.RawMessage `json:"status,omitempty"`
	}
	Snapshot struct {
		Format     string              `json:"format"`
		Cluster    string              `json:"cluster"`
		ClusterUID string              `json:"clusterUID"`
		Namespace  string              `json:"namespace"`
		At         time.Time           `json:"createdAt"`
		Records    map[string][]record `json:"records"`
		SHA256     string              `json:"sha256"`
	}
	Summary struct {
		Cluster   string         `json:"cluster"`
		Namespace string         `json:"namespace"`
		At        time.Time      `json:"createdAt"`
		Counts    map[string]int `json:"counts"`
		SHA256    string         `json:"sha256"`
	}
	repair struct {
		kind string
		want *record
		live store.Record
	}
	management struct {
		client             kubernetes.Interface
		db                 store.Store
		cluster, namespace string
	}
)

func catch(err *error) {
	if r := recover(); r != nil {
		if f, ok := r.(failErr); ok {
			*err = f.err
		} else {
			panic(r)
		}
	}
}
func must[T any](x T, err error) T {
	if err != nil {
		panic(failErr{err})
	}
	return x
}
func ensure(ok bool, format string, args ...any) {
	if !ok {
		panic(failErr{fmt.Errorf(format, args...)})
	}
}
func (s *Snapshot) Summary() Summary {
	counts := make(map[string]int, len(s.Records))
	for k, rows := range s.Records {
		counts[k] = len(rows)
	}
	return Summary{s.Cluster, s.Namespace, s.At, counts, s.SHA256}
}
func (s Snapshot) digest() (string, error) {
	s.SHA256 = ""
	h := sha256.New()
	err := json.NewEncoder(h).Encode(s)
	return hex.EncodeToString(h.Sum(nil)), err
}
func object(raw json.RawMessage) bool {
	b := bytes.TrimSpace(raw)
	return len(b) > 1 && b[0] == '{' && json.Valid(b)
}
func (s *Snapshot) verify() (err error) {
	defer catch(&err)
	d, derr := s.digest()
	ensure(s.Format == format && !s.At.IsZero() && s.ClusterUID != "" && s.Cluster != "" && s.Namespace != "" && len(s.Records) == len(order) && len(order) == len(store.Kinds), "incomplete or unsupported management snapshot")
	ensure(derr == nil && d == s.SHA256, "snapshot SHA-256 mismatch")
	watermark := false
	for _, kind := range order {
		rows := s.Records[kind]
		ensure(rows != nil, "missing collection %s", kind)
		for i, row := range rows {
			ensure(len(validation.IsDNS1123Subdomain(row.Name)) == 0 && (i == 0 || rows[i-1].Name < row.Name) && object(row.Spec) && (len(row.Status) == 0 || object(row.Status)), "invalid or duplicate record in %s at index %d", kind, i)
			if kind == store.Targets && row.Name == "retention-cutoff" {
				var t v.TargetState
				ensure(json.Unmarshal(row.Status, &t) == nil && t.Cutoff != nil, "incomplete request cutoff")
				watermark = true
			}
		}
	}
	ensure(watermark, "snapshot is missing the request cutoff")
	return nil
}
func Load(path string) (s *Snapshot, err error) {
	defer catch(&err)
	s = &Snapshot{}
	ensure(contract.Strict(must(os.ReadFile(path)), s) == nil, "invalid snapshot JSON")
	must(0, s.verify())
	return s, nil
}
func (s *Snapshot) save(path string) (err error) {
	defer catch(&err)
	must(0, s.verify())
	dir := filepath.Dir(path)
	tmp := must(os.CreateTemp(dir, ".agentcd-snapshot-*"))
	defer os.Remove(tmp.Name())
	e1 := json.NewEncoder(tmp).Encode(s)
	if e1 == nil {
		e1 = tmp.Sync()
	}
	if e2 := tmp.Close(); e1 == nil {
		e1 = e2
	}
	must(0, e1)
	must(0, os.Link(tmp.Name(), path))
	parent := must(os.Open(dir))
	defer parent.Close()
	return parent.Sync()
}
func walkOrder(ctx context.Context, db store.Store, fn func(string, store.Record) error) error {
	for _, kind := range order {
		if err := store.Walk(ctx, db, kind, func(r store.Record) error { return fn(kind, r) }); err != nil {
			return err
		}
	}
	return nil
}
func capture(ctx context.Context, db store.Store, cluster, uid, namespace string) (s *Snapshot, err error) {
	defer catch(&err)
	s = &Snapshot{Format: format, Cluster: cluster, ClusterUID: uid, Namespace: namespace, At: time.Now().UTC(), Records: map[string][]record{}}
	for _, k := range order {
		s.Records[k] = []record{}
	}
	versions := map[string]string{}
	must(0, walkOrder(ctx, db, func(kind string, r store.Record) error {
		versions[kind+"/"+r.Name] = r.UID + "/" + r.Version
		s.Records[kind] = append(s.Records[kind], record{r.Name, r.Spec, r.Status})
		return nil
	}))
	for _, rows := range s.Records {
		slices.SortFunc(rows, func(a, b record) int { return strings.Compare(a.Name, b.Name) })
	}
	must(0, walkOrder(ctx, db, func(kind string, r store.Record) error {
		key := kind + "/" + r.Name
		ensure(versions[key] == r.UID+"/"+r.Version, "record changed during backup: %s", key)
		delete(versions, key)
		return nil
	}))
	ensure(len(versions) == 0, "record disappeared during backup")
	s.SHA256 = must(s.digest())
	must(0, s.verify())
	return s, nil
}
func same(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) {
		return true
	}
	dec := func(raw json.RawMessage) (any, error) {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var x any
		return x, d.Decode(&x)
	}
	x, e1 := dec(a)
	y, e2 := dec(b)
	return e1 == nil && e2 == nil && v.Digest(x) == v.Digest(y)
}
func (s *Snapshot) compare(ctx context.Context, db store.Store, resume bool) (plan []repair, err error) {
	defer catch(&err)
	for _, kind := range order {
		rows := s.Records[kind]
		missing := make(map[string]*record, len(rows))
		for i := range rows {
			missing[rows[i].Name] = &rows[i]
		}
		must(0, store.Walk(ctx, db, kind, func(r store.Record) error {
			want := missing[r.Name]
			ensure(want != nil && same(want.Spec, r.Spec), "refusing conflicting %s/%s", kind, r.Name)
			delete(missing, r.Name)
			if !same(want.Status, r.Status) {
				ensure(resume && len(r.Status) == 0, "refusing conflicting %s/%s", kind, r.Name)
				plan = append(plan, repair{kind, want, r})
			}
			return nil
		}))
		for i := range rows {
			if want := missing[rows[i].Name]; want != nil {
				plan = append(plan, repair{kind: kind, want: want})
			}
		}
	}
	return plan, nil
}
func (s *Snapshot) restore(ctx context.Context, db store.Store, plan []repair) (err error) {
	defer catch(&err)
	for _, a := range plan {
		live, row := a.live, a.want
		if live.Name == "" {
			live = must(db.Create(ctx, a.kind, row.Name, row.Spec))
		}
		ensure(same(live.Spec, row.Spec), "spec changed for %s/%s", a.kind, row.Name)
		if !same(live.Status, row.Status) {
			ensure(len(live.Status) == 0 && len(row.Status) > 0, "status changed for %s/%s", a.kind, row.Name)
			must(db.Update(ctx, a.kind, live, row.Status))
		}
	}
	ensure(len(must(s.compare(ctx, db, false))) == 0, "incomplete collection")
	return nil
}
func Open(cfg *rest.Config, cluster, namespace string) (m *management, err error) {
	defer catch(&err)
	return &management{must(kubernetes.NewForConfig(cfg)), must(store.NewKube(cfg, namespace)), cluster, namespace}, nil
}
func (m *management) offline(ctx context.Context) (uid string, lease *coordination.Lease, err error) {
	defer catch(&err)
	core := m.client.CoreV1()
	sys := must(core.Namespaces().Get(ctx, "kube-system", metav1.GetOptions{}))
	dep := must(m.client.AppsV1().Deployments(m.namespace).Get(ctx, "agentcd", metav1.GetOptions{}))
	ensure(dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 && dep.Status.Replicas == 0, "scale deployment/agentcd to zero and wait for shutdown")
	ensure(slices.ContainsFunc(dep.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
		return c.Name == "agentcd" && slices.Contains(c.Args, "-cluster-id="+m.cluster)
	}), "cluster ID does not match deployment/agentcd")
	ensure(len(must(core.Pods(m.namespace).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=agentcd", Limit: 1})).Items) == 0, "controller Pods still exist")
	lease = must(m.client.CoordinationV1().Leases(m.namespace).Get(ctx, leadership.Name, metav1.GetOptions{}))
	if id := lease.Spec.HolderIdentity; id != nil && *id != "" && !strings.HasPrefix(*id, leadership.Maintenance) {
		r, s := lease.Spec.RenewTime, lease.Spec.LeaseDurationSeconds
		ensure(r != nil && s != nil && !time.Now().Before(r.Add(time.Duration(*s)*time.Second)), "leader lease is still active")
	}
	return string(sys.UID), lease, nil
}
func (m *management) unchanged(ctx context.Context, uid string, before *coordination.Lease, msg string) (*coordination.Lease, error) {
	uid2, after, err := m.offline(ctx)
	if err == nil && (uid != uid2 || before.UID != after.UID || before.ResourceVersion != after.ResourceVersion) {
		err = errors.New(msg)
	}
	return after, err
}
func (m *management) Backup(ctx context.Context, path string) (out Summary, err error) {
	defer catch(&err)
	uid, lease, oerr := m.offline(ctx)
	must(0, oerr)
	ensure(lease.Spec.HolderIdentity == nil || !strings.HasPrefix(*lease.Spec.HolderIdentity, leadership.Maintenance), "finish the pending restore before backing up")
	s := must(capture(ctx, m.db, m.cluster, uid, m.namespace))
	must(m.unchanged(ctx, uid, lease, "cluster or controller lease changed during backup"))
	must(0, s.save(path))
	return s.Summary(), nil
}
func (m *management) Restore(ctx context.Context, s *Snapshot) (err error) {
	defer catch(&err)
	must(0, s.verify())
	uid, lease, oerr := m.offline(ctx)
	must(0, oerr)
	ensure(m.cluster == s.Cluster && m.namespace == s.Namespace && uid == s.ClusterUID, "backup belongs to a different cluster or namespace")
	marker, resume := leadership.Maintenance+s.SHA256, false
	if id := lease.Spec.HolderIdentity; id != nil && strings.HasPrefix(*id, leadership.Maintenance) {
		ensure(*id == marker, "another snapshot owns the incomplete restore")
		resume = true
	}
	plan := must(s.compare(ctx, m.db, resume))
	leases := m.client.CoordinationV1().Leases(m.namespace)
	lease.Spec.HolderIdentity = &marker
	held := must(leases.Update(ctx, lease, metav1.UpdateOptions{}))
	if rerr := s.restore(ctx, m.db, plan); rerr != nil {
		return fmt.Errorf("restore locked, retry this same snapshot: %w", rerr)
	}
	after := must(m.unchanged(ctx, s.ClusterUID, held, "cluster or lease changed during restore, verify before resuming"))
	after.Spec.HolderIdentity = nil
	if after.Annotations == nil {
		after.Annotations = map[string]string{}
	}
	after.Annotations[leadership.RestoredAt], after.Annotations["agentcd.io/restored-sha256"] = time.Now().UTC().Format(time.RFC3339Nano), s.SHA256
	must(leases.Update(ctx, after, metav1.UpdateOptions{}))
	return nil
}
