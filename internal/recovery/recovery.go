// Package recovery exports, verifies and restores a quiesced AgentCD namespace.
package recovery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	kjson "sigs.k8s.io/json"
)

const (
	format   = "agentcd.io/management-v3"
	formatV2 = "agentcd.io/management-v2"
)

var (
	order       = []string{store.Policies, store.NotificationPolicies, store.Applications, store.Bundles, store.Archives, store.Revisions, store.Bindings, store.Requests, store.Runs, store.Notices, store.NotificationDeliveries, store.Targets}
	orderV3Base = []string{store.Policies, store.NotificationPolicies, store.Applications, store.Archives, store.Revisions, store.Bindings, store.Requests, store.Runs, store.Notices, store.NotificationDeliveries, store.Targets}
	orderV2     = []string{store.Policies, store.Applications, store.Archives, store.Revisions, store.Bindings, store.Requests, store.Runs, store.Notices, store.Targets}
)

type (
	record struct {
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

func isObj(raw json.RawMessage) bool {
	b := strings.TrimSpace(string(raw))
	return len(b) > 1 && b[0] == '{' && json.Valid(raw)
}
func same(a, b json.RawMessage) bool {
	var x, y any
	return string(a) == string(b) || kjson.UnmarshalCaseSensitivePreserveInts(a, &x) == nil && kjson.UnmarshalCaseSensitivePreserveInts(b, &y) == nil && v.JSONEqual(x, y)
}
func (s *Snapshot) Summary() Summary {
	counts := make(map[string]int, len(s.Records))
	contract.EachMap(s.Records, func(k string, rows []record) { counts[k] = len(rows) })
	return Summary{s.Cluster, s.Namespace, s.At, counts, s.SHA256}
}
func (s Snapshot) digest() (string, error) {
	s.SHA256 = ""
	h := sha256.New()
	err := json.NewEncoder(h).Encode(s)
	return fmt.Sprintf("%x", h.Sum(nil)), err
}
func (s *Snapshot) verify() (err error) {
	defer contract.Catch(&err)
	curOrder := order
	if s.Format == formatV2 {
		curOrder = orderV2
	} else if s.Format == format && len(s.Records) == len(orderV3Base) {
		if _, hasBundles := s.Records[store.Bundles]; !hasBundles {
			curOrder = orderV3Base
		}
	}
	d, derr := s.digest()
	contract.Ensuref((s.Format == format || s.Format == formatV2) && !s.At.IsZero() && s.ClusterUID != "" && s.Cluster != "" && s.Namespace != "" && len(s.Records) == len(curOrder) && len(order) == len(store.Kinds) && derr == nil && d == s.SHA256, "incomplete, unsupported or corrupted management snapshot")
	cutoff := false
	for _, kind := range curOrder {
		rows := s.Records[kind]
		contract.Ensuref(rows != nil, "missing collection %s", kind)
		for i, row := range rows {
			contract.Ensuref(len(validation.IsDNS1123Subdomain(row.Name)) == 0 && (i == 0 || rows[i-1].Name < row.Name) && isObj(row.Spec) && (len(row.Status) == 0 || isObj(row.Status)), "invalid or duplicate record in %s at index %d", kind, i)
			if kind == store.Targets && row.Name == "retention-cutoff" {
				var t v.TargetState
				contract.Ensuref(json.Unmarshal(row.Status, &t) == nil && t.Cutoff != nil, "incomplete request cutoff")
				cutoff = true
			}
		}
	}
	contract.Ensuref(cutoff, "snapshot is missing the request cutoff")
	return nil
}
func Load(path string) (s *Snapshot, err error) {
	defer contract.Catch(&err)
	s = &Snapshot{}
	contract.Ensuref(contract.Strict(contract.Must(os.ReadFile(path)), s) == nil, "invalid snapshot JSON")
	return s, s.verify()
}
func (s *Snapshot) save(path string) (err error) {
	defer contract.Catch(&err)
	contract.Check(s.verify())
	dir := filepath.Dir(path)
	tmp := contract.Must(os.CreateTemp(dir, ".agentcd-snapshot-*"))
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	contract.Check(json.NewEncoder(tmp).Encode(s))
	contract.Check(tmp.Sync())
	contract.Check(tmp.Close())
	contract.Check(os.Link(tmp.Name(), path))
	parent := contract.Must(os.Open(dir))
	defer parent.Close()
	return parent.Sync()
}
func capture(ctx context.Context, db store.Store, cluster, uid, namespace string) (s *Snapshot, err error) {
	defer contract.Catch(&err)
	s, versions := &Snapshot{Format: format, Cluster: cluster, ClusterUID: uid, Namespace: namespace, At: time.Now().UTC(), Records: map[string][]record{}}, map[string]string{}
	for _, k := range order {
		s.Records[k] = []record{}
		contract.Check(store.Walk(ctx, db, k, func(r store.Record) error {
			versions[k+"/"+r.Name], s.Records[k] = r.UID+"/"+r.Version, append(s.Records[k], record{r.Name, r.Spec, r.Status})
			return nil
		}))
		slices.SortFunc(s.Records[k], func(a, b record) int { return strings.Compare(a.Name, b.Name) })
	}
	for _, k := range order {
		contract.Check(store.Walk(ctx, db, k, func(r store.Record) error {
			contract.Ensuref(versions[k+"/"+r.Name] == r.UID+"/"+r.Version, "record changed during backup: %s/%s", k, r.Name)
			delete(versions, k+"/"+r.Name)
			return nil
		}))
	}
	contract.Ensuref(len(versions) == 0, "record disappeared during backup")
	s.SHA256 = contract.Must(s.digest())
	return s, s.verify()
}
func (s *Snapshot) compare(ctx context.Context, db store.Store, resume bool) (plan []repair, err error) {
	defer contract.Catch(&err)
	for _, kind := range order {
		rows, missing := s.Records[kind], make(map[string]*record, len(s.Records[kind]))
		contract.EachPtr(rows, func(r *record) { missing[r.Name] = r })
		contract.Check(store.Walk(ctx, db, kind, func(r store.Record) error {
			want := missing[r.Name]
			contract.Ensuref(want != nil && same(want.Spec, r.Spec), "refusing conflicting %s/%s", kind, r.Name)
			delete(missing, r.Name)
			if !same(want.Status, r.Status) {
				contract.Ensuref(resume && len(r.Status) == 0, "refusing conflicting %s/%s", kind, r.Name)
				plan = append(plan, repair{kind, want, r})
			}
			return nil
		}))
		contract.EachPtr(rows, func(r *record) {
			contract.AddIf(&plan, missing[r.Name] != nil, repair{kind: kind, want: missing[r.Name]})
		})
	}
	return plan, nil
}
func (s *Snapshot) restore(ctx context.Context, db store.Store, plan []repair) (err error) {
	defer contract.Catch(&err)
	for _, a := range plan {
		live, row := a.live, a.want
		contract.DoIf(live.Name == "", func() { live = contract.Must(db.Create(ctx, a.kind, row.Name, row.Spec)) })
		contract.Ensuref(same(live.Spec, row.Spec), "spec changed for %s/%s", a.kind, row.Name)
		contract.DoIf(!same(live.Status, row.Status), func() {
			contract.Ensuref(len(live.Status) == 0 && len(row.Status) > 0, "status changed for %s/%s", a.kind, row.Name)
			contract.Must(db.Update(ctx, a.kind, live, row.Status))
		})
	}
	contract.Ensuref(len(contract.Must(s.compare(ctx, db, false))) == 0, "incomplete collection")
	return nil
}
func Open(cfg *rest.Config, cluster, namespace string) (m *management, err error) {
	defer contract.Catch(&err)
	return &management{contract.Must(kubernetes.NewForConfig(cfg)), contract.Must(store.NewKube(cfg, namespace)), cluster, namespace}, nil
}
func (m *management) offline(ctx context.Context) (uid string, lease *coordination.Lease) {
	core := m.client.CoreV1()
	sys, dep, matched := contract.Must(core.Namespaces().Get(ctx, "kube-system", metav1.GetOptions{})), contract.Must(m.client.AppsV1().Deployments(m.namespace).Get(ctx, "agentcd", metav1.GetOptions{})), false
	for _, c := range dep.Spec.Template.Spec.Containers {
		matched = matched || c.Name == "agentcd" && slices.Contains(c.Args, "-cluster-id="+m.cluster)
	}
	contract.Ensuref(dep.Spec.Replicas != nil && *dep.Spec.Replicas == 0 && dep.Status.Replicas == 0 && matched && len(contract.Must(core.Pods(m.namespace).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=agentcd", Limit: 1})).Items) == 0, "controller must be scaled to zero with matching cluster ID and no Pods")
	lease = contract.Must(m.client.CoordinationV1().Leases(m.namespace).Get(ctx, leadership.Name, metav1.GetOptions{}))
	if id := lease.Spec.HolderIdentity; id != nil && *id != "" && !strings.HasPrefix(*id, leadership.Maintenance) {
		r, s := lease.Spec.RenewTime, lease.Spec.LeaseDurationSeconds
		contract.Ensuref(r != nil && s != nil && *s > 0 && !time.Now().Before(r.Add(time.Duration(*s)*time.Second)), "leader lease is still active")
	}
	return string(sys.UID), lease
}
func (m *management) unchanged(ctx context.Context, uid string, before *coordination.Lease, msg string) *coordination.Lease {
	uid2, after := m.offline(ctx)
	contract.Ensuref(uid == uid2 && before.UID == after.UID && before.ResourceVersion == after.ResourceVersion, "%s", msg)
	return after
}
func (m *management) Backup(ctx context.Context, path string) (out Summary, err error) {
	defer contract.Catch(&err)
	uid, lease := m.offline(ctx)
	contract.Ensuref(lease.Spec.HolderIdentity == nil || !strings.HasPrefix(*lease.Spec.HolderIdentity, leadership.Maintenance), "finish the pending restore before backing up")
	s := contract.Must(capture(ctx, m.db, m.cluster, uid, m.namespace))
	m.unchanged(ctx, uid, lease, "cluster or controller lease changed during backup")
	return s.Summary(), s.save(path)
}
func (m *management) Restore(ctx context.Context, s *Snapshot) (err error) {
	defer contract.Catch(&err)
	contract.Check(s.verify())
	uid, lease := m.offline(ctx)
	contract.Ensuref(m.cluster == s.Cluster && m.namespace == s.Namespace && uid == s.ClusterUID, "backup belongs to a different cluster or namespace")
	marker, resume := leadership.Maintenance+s.SHA256, lease.Spec.HolderIdentity != nil && strings.HasPrefix(*lease.Spec.HolderIdentity, leadership.Maintenance)
	contract.Ensuref(!resume || *lease.Spec.HolderIdentity == marker, "another snapshot owns the incomplete restore")
	_, leases := contract.Must(s.compare(ctx, m.db, resume)), m.client.CoordinationV1().Leases(m.namespace)
	lease.Spec.HolderIdentity = &marker
	// Always bump a Lease field so resume attempts cannot succeed as a no-op
	// without advancing resourceVersion and serializing concurrent restores.
	lease.Spec.RenewTime = &metav1.MicroTime{Time: time.Now().UTC()}
	held := contract.Must(leases.Update(ctx, lease, metav1.UpdateOptions{}))
	plan := contract.Must(s.compare(ctx, m.db, resume))
	rerr := s.restore(ctx, m.db, plan)
	contract.Ensuref(rerr == nil, "restore locked, retry this same snapshot: %w", rerr)
	after := m.unchanged(ctx, s.ClusterUID, held, "cluster or lease changed during restore, verify before resuming")
	after.Spec.HolderIdentity, after.Annotations = nil, contract.Pick(after.Annotations != nil, after.Annotations, map[string]string{})
	after.Annotations[leadership.RestoredAt], after.Annotations["agentcd.io/restored-sha256"] = time.Now().UTC().Format(time.RFC3339Nano), s.SHA256
	contract.Must(leases.Update(ctx, after, metav1.UpdateOptions{}))
	return nil
}
