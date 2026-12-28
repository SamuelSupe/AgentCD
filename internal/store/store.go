// Package store provides namespaced, create-only specs and conditional status updates.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	kjson "sigs.k8s.io/json"
)

const (
	Targets, Bindings, Runs, Revisions, Requests = "releasetargets", "resourcebindings", "workflowruns", "workflowrevisions", "changerequests"
	Policies, Applications, Notices, Archives    = "releasepolicies", "deliveryapplications", "incidentnotifications", "deliveryarchives"
)

var (
	Kinds = map[string]string{
		Targets: "ReleaseTarget", Bindings: "ResourceBinding", Runs: "WorkflowRun", Revisions: "WorkflowRevision",
		Requests: "ChangeRequest", Policies: "ReleasePolicy", Applications: "DeliveryApplication", Notices: "IncidentNotification", Archives: "DeliveryArchive",
	}
	NotFound = errors.New("record not found")
	Conflict = errors.New("resource version conflict")
)

type Record struct {
	Name, Version, UID string
	Spec, Status       json.RawMessage
}
type Store interface {
	Get(context.Context, string, string) (Record, error)
	List(context.Context, string) ([]Record, error)
	Create(context.Context, string, string, any) (Record, error)
	Update(context.Context, string, Record, any) (Record, error)
	Delete(context.Context, string, Record) error
}
type TargetIndex struct {
	Versions map[string]Record
	Complete bool
}
type pollKey struct{}
type fairLimiter struct {
	flowcontrol.RateLimiter
	polls flowcontrol.RateLimiter
}
type Kube struct {
	Client    dynamic.Interface
	api       rest.Interface
	namespace string
}
type rawRef []byte
type metadata struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Version   string `json:"resourceVersion,omitempty"`
	UID       string `json:"uid,omitempty"`
	Continue  string `json:"continue,omitempty"`
}
type object struct {
	Metadata metadata `json:"metadata"`
	Spec     rawRef   `json:"spec"`
	Status   rawRef   `json:"status"`
}

func (r *rawRef) UnmarshalJSON(b []byte) error { *r = b[:len(b):len(b)]; return nil }
func (r Record) Decode(spec, status any) error {
	for _, p := range []struct {
		raw json.RawMessage
		dst any
		tag string
	}{{r.Spec, spec, "spec"}, {r.Status, status, "status"}} {
		if p.dst != nil && (p.tag == "spec" || len(p.raw) > 0) {
			if err := json.Unmarshal(p.raw, p.dst); err != nil {
				return fmt.Errorf("%s %s: %w", r.Name, p.tag, err)
			}
		}
	}
	return nil
}
func IndexTargets(ctx context.Context, db Store, names []string) TargetIndex {
	if batch, ok := db.(interface {
		TargetVersions(context.Context, []string) (TargetIndex, error)
	}); ok && len(names) >= 16 {
		if index, err := batch.TargetVersions(ctx, names); err == nil {
			return index
		}
	}
	return TargetIndex{}
}
func Walk(ctx context.Context, s Store, kind string, visit func(Record) error) error {
	if paged, ok := s.(interface {
		Walk(context.Context, string, func(Record) error) error
	}); ok {
		return paged.Walk(ctx, kind, visit)
	}
	rows, err := s.List(ctx, kind)
	for _, row := range rows {
		if err == nil {
			err = visit(row)
		}
	}
	return err
}
func Ensure(ctx context.Context, s Store, kind, name string, spec any) (Record, error) {
	r, err := s.Create(ctx, kind, name, spec)
	if !errors.Is(err, Conflict) {
		return r, err
	}
	if r, err = s.Get(ctx, kind, name); err != nil {
		return r, err
	}
	b, err := json.Marshal(spec)
	var existing, expected any
	if err == nil {
		err = kjson.UnmarshalCaseSensitivePreserveInts(r.Spec, &existing)
	}
	if err == nil {
		err = kjson.UnmarshalCaseSensitivePreserveInts(b, &expected)
	}
	if err == nil && v.Digest(existing) != v.Digest(expected) {
		err = v.Err(409, "OWNERSHIP_CONFLICT", "%s %s already has a different owner or definition", strings.TrimSuffix(kind, "s"), name)
	}
	return r, err
}
func Polling(ctx context.Context) context.Context { return context.WithValue(ctx, pollKey{}, true) }
func (l fairLimiter) Wait(ctx context.Context) error {
	if ctx.Value(pollKey{}) == true {
		if l.TryAccept() {
			return nil
		}
		if err := l.polls.Wait(ctx); err != nil {
			return err
		}
	}
	return l.RateLimiter.Wait(ctx)
}
func NewKube(cfg *rest.Config, namespace string) (Kube, error) {
	c := dynamic.ConfigFor(cfg)
	if c.RateLimiter == nil && c.QPS > 0 && c.Burst > 0 {
		c.RateLimiter = fairLimiter{flowcontrol.NewTokenBucketRateLimiter(c.QPS, c.Burst), flowcontrol.NewTokenBucketRateLimiter(c.QPS/3, max(1, c.Burst/10))}
	}
	c.GroupVersion, c.ContentType, c.AcceptContentTypes = nil, "application/json", "application/json"
	client, err := rest.UnversionedRESTClientFor(c)
	if err != nil {
		return Kube{}, err
	}
	return Kube{dynamic.New(client), client, namespace}, nil
}
func (s Kube) res(req *rest.Request, kind string) *rest.Request {
	return req.AbsPath("apis", v.Group, v.Version).Namespace(s.namespace).Resource(kind)
}
func translate(err error) error {
	switch {
	case apierrors.IsAlreadyExists(err), apierrors.IsConflict(err):
		return Conflict
	case apierrors.IsNotFound(err):
		return NotFound
	}
	return err
}
func (o object) record() (Record, error) {
	if m := o.Metadata; m.Name != "" && m.UID != "" && m.Version != "" && len(o.Spec) > 0 {
		return Record{m.Name, m.Version, m.UID, json.RawMessage(o.Spec), json.RawMessage(o.Status)}, nil
	}
	return Record{}, errors.New("incomplete Kubernetes record")
}
func readJSON(ctx context.Context, req *rest.Request, hint int, into any) error {
	rc, err := req.Stream(ctx)
	if err != nil {
		return translate(err)
	}
	defer rc.Close()
	buf := make([]byte, 0, hint)
	for {
		if len(buf) == cap(buf) {
			buf = append(make([]byte, 0, cap(buf)*2), buf...)
		}
		n, rerr := rc.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if rerr == io.EOF {
			return json.Unmarshal(buf, into)
		}
		if rerr != nil {
			return rerr
		}
	}
}
func (s Kube) readRecord(ctx context.Context, req *rest.Request, name string) (Record, error) {
	var o object
	if err := readJSON(ctx, req, 40<<10, &o); err != nil {
		return Record{}, err
	}
	if o.Metadata.Name != name {
		return Record{}, fmt.Errorf("expected record %q, received %q", name, o.Metadata.Name)
	}
	return o.record()
}
func (s Kube) Get(ctx context.Context, kind, name string) (Record, error) {
	return s.readRecord(ctx, s.res(s.api.Get(), kind).Name(name), name)
}
func (s Kube) List(ctx context.Context, kind string) (out []Record, err error) {
	return out, s.Walk(ctx, kind, func(r Record) error { out = append(out, r); return nil })
}
func (s Kube) paginate(ctx context.Context, kind, limit, accept string, maxPages, hint int, onPage func([]object, string) (bool, error)) error {
	for token, left := "", maxPages; left != 0; left-- {
		req := s.res(s.api.Get(), kind).Param("limit", limit)
		if accept != "" {
			req.SetHeader("Accept", accept)
		}
		if token != "" {
			req.Param("continue", token)
		}
		var page struct {
			Metadata metadata `json:"metadata"`
			Items    []object `json:"items"`
		}
		if err := readJSON(ctx, req, hint, &page); err != nil {
			return err
		}
		if page.Items == nil {
			return errors.New("incomplete Kubernetes list")
		}
		if stop, err := onPage(page.Items, page.Metadata.Continue); err != nil || stop || page.Metadata.Continue == "" {
			return err
		}
		if page.Metadata.Continue == token {
			return errors.New("Kubernetes list did not advance")
		}
		token = page.Metadata.Continue
	}
	return nil
}
func (s Kube) TargetVersions(ctx context.Context, names []string) (TargetIndex, error) {
	want, out, valid := make(map[string]bool, len(names)), TargetIndex{Versions: make(map[string]Record, len(names))}, true
	for _, n := range names {
		want[n] = true
	}
	if err := s.paginate(ctx, Targets, "256", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1", max(2, (len(names)+7)/8), 32<<10, func(items []object, next string) (bool, error) {
		for _, it := range items {
			if m := it.Metadata; m.Name == "" || m.UID == "" || m.Version == "" {
				valid = false
			} else if want[m.Name] {
				out.Versions[m.Name] = Record{Name: m.Name, UID: m.UID, Version: m.Version}
			}
		}
		out.Complete = next == "" && valid
		return len(out.Versions) == len(want), nil
	}); err != nil {
		return TargetIndex{}, err
	}
	return out, nil
}
func (s Kube) Walk(ctx context.Context, kind string, visit func(Record) error) error {
	limit := "100"
	if kind == Targets || kind == Runs {
		limit = "16"
	}
	return s.paginate(ctx, kind, limit, "", -1, 300<<10, func(items []object, _ string) (bool, error) {
		for _, o := range items {
			r, err := o.record()
			if err == nil {
				err = visit(r)
			}
			if err != nil {
				return true, err
			}
		}
		return false, nil
	})
}
func (s Kube) write(ctx context.Context, req *rest.Request, kind string, m metadata, spec, status any) (Record, error) {
	m.Namespace = s.namespace
	var data []byte
	var err error
	if raw, ok := status.(json.RawMessage); ok && spec == nil && len(raw) > 0 {
		if mb, merr := json.Marshal(m); merr != nil {
			err = merr
		} else {
			data = append(append(append(append(append(make([]byte, 0, len(mb)+len(raw)+96),
				`{"apiVersion":"`+v.Group+"/"+v.Version+`","kind":"`+Kinds[kind]+`","metadata":`...), mb...), `,"status":`...), raw...), '}')
		}
	} else {
		data, err = json.Marshal(struct {
			APIVersion string   `json:"apiVersion"`
			Kind       string   `json:"kind"`
			Metadata   metadata `json:"metadata"`
			Spec       any      `json:"spec,omitempty"`
			Status     any      `json:"status,omitempty"`
		}{v.Group + "/" + v.Version, Kinds[kind], m, spec, status})
	}
	if err != nil {
		return Record{}, err
	}
	return s.readRecord(ctx, req.Body(data), m.Name)
}
func (s Kube) Create(ctx context.Context, kind, name string, spec any) (Record, error) {
	return s.write(ctx, s.res(s.api.Post(), kind), kind, metadata{Name: name}, spec, nil)
}
func (s Kube) Update(ctx context.Context, kind string, old Record, status any) (Record, error) {
	if old.Version == "" || old.UID == "" {
		return Record{}, errors.New("missing precondition")
	}
	return s.write(ctx, s.res(s.api.Put(), kind).Name(old.Name).SubResource("status"), kind, metadata{Name: old.Name, Version: old.Version, UID: old.UID}, nil, status)
}
func (s Kube) Delete(ctx context.Context, kind string, old Record) error {
	if old.Version == "" || old.UID == "" {
		return errors.New("missing precondition")
	}
	uid := types.UID(old.UID)
	return translate(s.res(s.api.Delete(), kind).Name(old.Name).Body(&metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &old.Version}}).Do(ctx).Error())
}
