// Package store provides namespaced, create-only specs and conditional status updates.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	v "agentcd/api/v1alpha1"
	kjson "sigs.k8s.io/json"
)

const (
	Targets      = "releasetargets"
	Bindings     = "resourcebindings"
	Runs         = "workflowruns"
	Revisions    = "workflowrevisions"
	Requests     = "changerequests"
	Policies     = "releasepolicies"
	Applications = "deliveryapplications"
	Notices      = "incidentnotifications"
	Archives     = "deliveryarchives"
)

var Kinds = map[string]string{
	Targets: "ReleaseTarget", Bindings: "ResourceBinding", Runs: "WorkflowRun",
	Revisions: "WorkflowRevision", Requests: "ChangeRequest", Policies: "ReleasePolicy", Applications: "DeliveryApplication",
	Notices: "IncidentNotification", Archives: "DeliveryArchive",
}
var (
	NotFound = errors.New("record not found")
	Conflict = errors.New("resource version conflict")
)

type Record struct {
	Name    string
	Version string
	UID     string
	Spec    json.RawMessage
	Status  json.RawMessage
}

func (r Record) Decode(spec, status any) error {
	if spec != nil {
		if err := json.Unmarshal(r.Spec, spec); err != nil {
			return fmt.Errorf("%s spec: %w", r.Name, err)
		}
	}
	if status != nil && len(r.Status) > 0 {
		if err := json.Unmarshal(r.Status, status); err != nil {
			return fmt.Errorf("%s status: %w", r.Name, err)
		}
	}
	return nil
}

type Store interface {
	Get(context.Context, string, string) (Record, error)
	List(context.Context, string) ([]Record, error)
	Create(context.Context, string, string, any) (Record, error)
	Update(context.Context, string, Record, any) (Record, error)
	Delete(context.Context, string, Record) error
}

// TargetIndex is a single, bounded metadata snapshot. A partial scan can
// prove that a target exists but cannot prove the absence of any target.
type TargetIndex struct {
	Versions map[string]Record
	Complete bool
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

// Walk lets large collections be visited one page at a time. Alternate
// stores may supply a snapshot via List without implementing pagination.
func Walk(ctx context.Context, s Store, kind string, visit func(Record) error) error {
	if paged, ok := s.(interface {
		Walk(context.Context, string, func(Record) error) error
	}); ok {
		return paged.Walk(ctx, kind, visit)
	}
	rows, err := s.List(ctx, kind)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err = visit(row); err != nil {
			return err
		}
	}
	return nil
}

// Ensure compares an existing immutable spec after a create race or lost response.
func Ensure(ctx context.Context, s Store, kind, name string, spec any) (Record, error) {
	r, err := s.Create(ctx, kind, name, spec)
	if !errors.Is(err, Conflict) {
		return r, err
	}
	r, err = s.Get(ctx, kind, name)
	if err != nil {
		return r, err
	}
	b, err := json.Marshal(spec)
	if err != nil {
		return r, err
	}
	var existing, expected any
	if err = kjson.UnmarshalCaseSensitivePreserveInts(r.Spec, &existing); err != nil {
		return r, err
	}
	if err = kjson.UnmarshalCaseSensitivePreserveInts(b, &expected); err != nil {
		return r, err
	}
	if v.Digest(existing) != v.Digest(expected) {
		return r, v.Err(409, "OWNERSHIP_CONFLICT", "%s %s already has a different owner or definition", strings.TrimSuffix(kind, "s"), name)
	}
	return r, nil
}
