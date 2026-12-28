package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	v "agentcd/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

type pollKey struct{}

// Polling marks read-only progress queries. Never use it for a path holding
// the controller lock or for an admission or dispatch authorization check.
func Polling(ctx context.Context) context.Context {
	return context.WithValue(ctx, pollKey{}, true)
}

type fairLimiter struct {
	flowcontrol.RateLimiter
	polls flowcontrol.RateLimiter
}

func (l fairLimiter) Wait(ctx context.Context) error {
	if ctx.Value(pollKey{}) == true {
		// With spare capacity there is no extra queue. Once saturated, pace
		// polls before joining the shared queue. All calls still consume
		// exactly one token from the original Kubernetes request budget.
		if l.TryAccept() {
			return nil
		}
		if err := l.polls.Wait(ctx); err != nil {
			return err
		}
	}
	return l.RateLimiter.Wait(ctx)
}

type Kube struct {
	Client    dynamic.Interface
	api       rest.Interface
	namespace string
}

// NewKube shares the transport and rate limiter with the workload client.
// The store deals in JSON specs and statuses. Keep them as raw JSON instead
// of converting every attempt, plan and snapshot to and from nested maps.
func NewKube(cfg *rest.Config, namespace string) (Kube, error) {
	c := dynamic.ConfigFor(cfg)
	if c.RateLimiter == nil && c.QPS > 0 && c.Burst > 0 {
		c.RateLimiter = fairLimiter{RateLimiter: flowcontrol.NewTokenBucketRateLimiter(c.QPS, c.Burst),
			polls: flowcontrol.NewTokenBucketRateLimiter(c.QPS/3, max(1, c.Burst/10))}
	}
	c.GroupVersion = nil
	c.ContentType, c.AcceptContentTypes = "application/json", "application/json"
	client, err := rest.UnversionedRESTClientFor(c)
	if err != nil {
		return Kube{}, err
	}
	return Kube{Client: dynamic.New(client), api: client, namespace: namespace}, nil
}

func (s Kube) resource(req *rest.Request, kind string) *rest.Request {
	return req.AbsPath("apis", v.Group, v.Version).Namespace(s.namespace).Resource(kind)
}

func translate(err error) error {
	if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
		return Conflict
	}
	if apierrors.IsNotFound(err) {
		return NotFound
	}
	return err
}

type metadata struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Version   string `json:"resourceVersion,omitempty"`
	UID       string `json:"uid,omitempty"`
}

type object struct {
	Metadata metadata        `json:"metadata"`
	Spec     json.RawMessage `json:"spec"`
	Status   json.RawMessage `json:"status"`
}

func (o object) record() (Record, error) {
	m := o.Metadata
	if m.Name == "" || m.UID == "" || m.Version == "" || len(o.Spec) == 0 {
		return Record{}, errors.New("incomplete Kubernetes record")
	}
	return Record{Name: m.Name, UID: m.UID, Version: m.Version, Spec: o.Spec, Status: o.Status}, nil
}

func readResult(result rest.Result, into any) error {
	// Error decodes Kubernetes Status, including AlreadyExists and Conflict.
	if err := result.Error(); err != nil {
		return translate(err)
	}
	raw, err := result.Raw()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, into)
}

func readRecord(result rest.Result, name string) (Record, error) {
	var obj object
	if err := readResult(result, &obj); err != nil {
		return Record{}, err
	}
	if obj.Metadata.Name != name {
		return Record{}, fmt.Errorf("expected record %q, received %q", name, obj.Metadata.Name)
	}
	return obj.record()
}

func (s Kube) Get(ctx context.Context, kind, name string) (Record, error) {
	return readRecord(s.resource(s.api.Get(), kind).Name(name).Do(ctx), name)
}

func (s Kube) List(ctx context.Context, kind string) ([]Record, error) {
	var result []Record
	err := s.Walk(ctx, kind, func(r Record) error { result = append(result, r); return nil })
	return result, err
}

// Bound the scan even if the cluster contains far more historical targets
// than the requested page. Incomplete or malformed pages cannot prove absence.
func (s Kube) TargetVersions(ctx context.Context, names []string) (TargetIndex, error) {
	want := make(map[string]bool, len(names))
	for _, name := range names {
		want[name] = true
	}
	out := TargetIndex{Versions: make(map[string]Record, len(names))}
	valid := true
	token := ""
	for pages := max(2, (len(names)+7)/8); pages > 0; pages-- {
		req := s.resource(s.api.Get(), Targets).Param("limit", "256").
			SetHeader("Accept", "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1")
		if token != "" {
			req.Param("continue", token)
		}
		var page struct {
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []struct {
				Metadata metadata `json:"metadata"`
			} `json:"items"`
		}
		if err := readResult(req.Do(ctx), &page); err != nil {
			return TargetIndex{}, err
		}
		if page.Items == nil {
			return TargetIndex{}, errors.New("incomplete target metadata list")
		}
		for _, item := range page.Items {
			m := item.Metadata
			if m.Name == "" || m.UID == "" || m.Version == "" {
				valid = false
			} else if want[m.Name] {
				out.Versions[m.Name] = Record{Name: m.Name, UID: m.UID, Version: m.Version}
			}
		}
		if page.Metadata.Continue == "" {
			out.Complete = valid
			break
		}
		if len(out.Versions) == len(want) || page.Metadata.Continue == token {
			break
		}
		token = page.Metadata.Continue
	}
	return out, nil
}

func (s Kube) Walk(ctx context.Context, kind string, visit func(Record) error) error {
	limit := "100"
	if kind == Targets || kind == Runs {
		limit = "16"
	}
	token := ""
	for {
		req := s.resource(s.api.Get(), kind).Param("limit", limit)
		if token != "" {
			req.Param("continue", token)
		}
		var page struct {
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
			Items []object `json:"items"`
		}
		if err := readResult(req.Do(ctx), &page); err != nil {
			return err
		}
		if page.Items == nil {
			return errors.New("incomplete Kubernetes list")
		}
		for _, obj := range page.Items {
			row, err := obj.record()
			if err != nil {
				return err
			}
			if err = visit(row); err != nil {
				return err
			}
		}
		if page.Metadata.Continue == "" {
			return nil
		}
		if page.Metadata.Continue == token {
			return errors.New("Kubernetes list did not advance")
		}
		token = page.Metadata.Continue
	}
}

type writeObject struct {
	APIVersion string   `json:"apiVersion"`
	Kind       string   `json:"kind"`
	Metadata   metadata `json:"metadata"`
	Spec       any      `json:"spec,omitempty"`
	Status     any      `json:"status,omitempty"`
}

func (s Kube) write(ctx context.Context, req *rest.Request, kind string, obj writeObject) (Record, error) {
	obj.APIVersion = v.Group + "/" + v.Version
	obj.Kind = Kinds[kind]
	obj.Metadata.Namespace = s.namespace
	data, err := json.Marshal(obj)
	if err != nil {
		return Record{}, err
	}
	return readRecord(req.Body(data).Do(ctx), obj.Metadata.Name)
}

func (s Kube) Create(ctx context.Context, kind, name string, spec any) (Record, error) {
	req := s.resource(s.api.Post(), kind)
	return s.write(ctx, req, kind, writeObject{Metadata: metadata{Name: name}, Spec: spec})
}

func (s Kube) Update(ctx context.Context, kind string, old Record, status any) (Record, error) {
	if old.Version == "" || old.UID == "" {
		return Record{}, errors.New("missing precondition")
	}
	req := s.resource(s.api.Put(), kind).Name(old.Name).SubResource("status")
	return s.write(ctx, req, kind, writeObject{Metadata: metadata{Name: old.Name, Version: old.Version, UID: old.UID}, Status: status})
}

func (s Kube) Delete(ctx context.Context, kind string, old Record) error {
	if old.Version == "" || old.UID == "" {
		return errors.New("missing precondition")
	}
	uid := types.UID(old.UID)
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &old.Version}}
	return translate(s.resource(s.api.Delete(), kind).Name(old.Name).Body(&opts).Do(ctx).Error())
}
