package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/notification"
	"agentcd/internal/store"
)

type historyItem struct {
	row            store.Record
	ended          time.Time
	held, incident bool
	parent         string
	release        bool
	resources      []v.Resource
}
type bindingItem struct {
	row   store.Record
	spec  v.Binding
	state v.BindingState
}
type targetInventory struct {
	snapshot        store.Record
	runs, summaries map[string]historyItem
	pages           []store.Record
	notices         map[string]store.Record
	bindings        []bindingItem
	requests        map[string]bool
	parents         map[string]string
	pending         bool
}
type inventory struct {
	targets     map[v.Target]*targetInventory
	revisions   map[string][]store.Record
	owners      map[string]bool
	configUsers configConsumers
}

// A workload in the same namespace may still need a ConfigMap before its
// first Pod exists. A zero target means several applications reference it.
type configConsumers map[string]v.Target

func (c configConsumers) reserve(t v.Target, name string) {
	if name == "" {
		return
	}
	key := t.Namespace + "/" + name
	if old, ok := c[key]; ok && old != t {
		c[key] = v.Target{}
	} else {
		c[key] = t
	}
}
func (c configConsumers) other(t v.Target, name string) bool {
	user, ok := c[t.Namespace+"/"+name]
	return ok && user != t
}
func (c configConsumers) reserveResources(t v.Target, resources []v.Resource) {
	for _, res := range resources {
		if res.Kind == "ConfigMap" {
			c.reserve(t, res.Name)
		}
	}
}

func metadata(row store.Record) store.Record {
	row.Spec, row.Status = nil, nil
	return row
}
func (i inventory) target(t v.Target) *targetInventory {
	if i.targets[t] == nil {
		i.targets[t] = &targetInventory{runs: map[string]historyItem{}, summaries: map[string]historyItem{}, requests: map[string]bool{}, notices: map[string]store.Record{}, parents: map[string]string{}}
	}
	return i.targets[t]
}
func summaryName(id string) string { return "history-" + id }

func invalidInventory(kind string, row store.Record) error {
	return fmt.Errorf("cannot validate %s %s for retention", kind, row.Name)
}

func (i inventory) collect(kind string, row store.Record) error {
	switch kind {
	case store.Applications:
		var app v.Application
		if row.Decode(&app, nil) != nil || applicationName(app.Target) != row.Name {
			return invalidInventory(kind, row)
		}
		for _, item := range app.Versions {
			i.configUsers.reserve(app.Target, item.ConfigMap)
		}
	case store.Revisions:
		var rev v.Revision
		if row.Decode(&rev, nil) != nil || v.RevisionName(rev.RunID, rev.Number, v.Digest(rev)) != row.Name {
			return invalidInventory(kind, row)
		}
		i.revisions[rev.RunID] = append(i.revisions[rev.RunID], metadata(row))
	case store.Archives:
		return i.collectArchive(row)
	case store.Targets:
		return i.collectTarget(row)
	case store.Requests:
		return i.collectRequest(row)
	case store.Runs:
		return i.collectRun(row)
	case store.Notices:
		var n notification.Notice
		var s notification.Status
		if row.Decode(&n, &s) != nil || n.RunID != row.Name {
			return invalidInventory(kind, row)
		}
		if s.Phase == "Delivered" && s.Event.Delivered != nil {
			i.target(n.Target).notices[n.RunID] = metadata(row)
		} else {
			i.target(n.Target).requests[n.RunID] = true
		}
	case store.Bindings:
		var item bindingItem
		if row.Decode(&item.spec, &item.state) != nil || item.spec.Resource.BindingName(item.spec.Target.Namespace) != row.Name {
			return invalidInventory(kind, row)
		}
		item.row = row
		x := i.target(item.spec.Target)
		x.bindings = append(x.bindings, item)
	default:
		return errors.New("unknown retention collection")
	}
	return nil
}

func (i inventory) collectArchive(row store.Record) error {
	var a v.Archive
	if row.Decode(&a, nil) != nil {
		return invalidInventory(store.Archives, row)
	}
	x := i.target(a.Target)
	switch a.Kind {
	case "pins", "events", "dead":
		if pageName(a) != row.Name {
			return invalidInventory(store.Archives, row)
		}
		x.pages = append(x.pages, metadata(row))
	case "run":
		if a.Run == nil || summaryName(a.Run.ID) != row.Name || a.Run.Ended.IsZero() || !previewPattern.MatchString(a.Run.Digest) {
			return invalidInventory(store.Archives, row)
		}
		item := historyItem{row: metadata(row), ended: a.Run.Ended}
		if a.Run.Release != nil {
			item.release = true
			item.parent = a.Run.Release.Parent
			x.parents[a.Run.ID] = item.parent
		}
		x.summaries[a.Run.ID] = item
	default:
		return invalidInventory(store.Archives, row)
	}
	return nil
}

func (i inventory) collectTarget(row store.Record) error {
	if row.Name == watermark {
		return nil
	}
	var t v.Target
	var s struct {
		Run         *v.Run              `json:"run"`
		Application *v.ApplicationState `json:"application"`
		Catalog     []v.Registration    `json:"catalog"`
	}
	if row.Decode(&t, &s) != nil || t.ID() != row.Name {
		return invalidInventory(store.Targets, row)
	}
	if s.Run != nil {
		i.owners[s.Run.ID] = true
		i.configUsers.reserveResources(t, runResources(s.Run))
	}
	if s.Application != nil {
		for _, ref := range []*v.VersionRef{s.Application.Stable, s.Application.Previous} {
			if ref != nil {
				i.configUsers.reserve(t, ref.ConfigMap)
			}
		}
	}
	for _, pin := range s.Catalog {
		i.configUsers.reserve(t, pin.ConfigMap)
	}
	i.target(t).snapshot = metadata(row)
	return nil
}

func (i inventory) collectRequest(row store.Record) error {
	var req v.Request
	var status v.RequestState
	if row.Decode(&req, &status) != nil {
		return invalidInventory(store.Requests, row)
	}
	if status.State == "Rejected" {
		return nil
	}
	x := i.target(req.Target)
	x.requests[req.RunID] = true
	i.owners[req.RunID] = true
	if status.State != "Applied" {
		x.pending = true
		in := req.Command.Input
		if a := in.Action; a != nil {
			i.configUsers.reserve(req.Target, a.ConfigMap)
			if res := a.Resource(); res.Kind == "ConfigMap" {
				i.configUsers.reserve(req.Target, res.Name)
			}
			if a.SourceRunID != "" {
				x.requests[a.SourceRunID] = true
			}
		}
	}
	return nil
}

func (i inventory) collectRun(row store.Record) error {
	var ref v.RunRef
	var run v.Run
	if err := row.Decode(&ref, &run); err != nil || ref.ID != row.Name {
		return invalidInventory(store.Runs, row)
	}
	i.owners[ref.ID] = true
	x := i.target(ref.Target)
	item := historyItem{row: metadata(row), held: true}
	if run.ID != "" && (run.Target != ref.Target || run.ID != ref.ID || run.Subject != ref.Subject) {
		return invalidInventory(store.Runs, row)
	}
	if run.Finished() {
		item.ended = *run.EndedAt
		item.held = run.Control.Mode == v.Draining || len(run.Blockers()) != 0 || run.Restore != nil && run.Restore.State == v.Running
	}
	if rel := run.Release; rel != nil {
		item.parent, item.release = rel.Parent, true
		x.parents[ref.ID] = rel.Parent
		item.incident = rel.Incident != nil && rel.Candidate.RunID == ref.ID
	}
	if item.held && run.Restore != nil {
		x.requests[run.Restore.SourceRunID] = true
	}
	item.resources = runResources(&run)
	i.configUsers.reserveResources(ref.Target, item.resources)
	x.runs[ref.ID] = item
	return nil
}

// Keep the scan proportional to reference metadata, not to all historical
// plans, logs and snapshots. Inspect producers before consumers and recheck
// each target version before acting on the inventory.
func (e *Engine) inventory(ctx context.Context) (inventory, error) {
	i := inventory{targets: map[v.Target]*targetInventory{}, revisions: map[string][]store.Record{}, owners: map[string]bool{}, configUsers: configConsumers{}}
	for _, kind := range []string{store.Applications, store.Revisions, store.Archives, store.Targets, store.Requests, store.Runs, store.Notices, store.Bindings} {
		if err := store.Walk(ctx, e.DB, kind, func(row store.Record) error { return i.collect(kind, row) }); err != nil {
			return inventory{}, err
		}
	}
	return i, nil
}
func runResources(r *v.Run) []v.Resource {
	used := map[v.Resource]bool{}
	config := func(name string) {
		if name != "" {
			used[v.Resource{Kind: "ConfigMap", Name: name}] = true
		}
	}
	if r.Release != nil {
		config(r.Release.Candidate.ConfigMap)
		if r.Release.Stable != nil {
			config(r.Release.Stable.ConfigMap)
		}
	}
	for _, step := range r.Plan.Steps {
		a := step.Action
		config(a.ConfigMap)
		if res := a.Resource(); res.Kind != "" {
			used[res] = true
		}
	}
	for n := range r.Steps {
		change := r.Steps[n].Change
		if change == nil {
			continue
		}
		used[change.Resource] = true
		// An undo can restore an old envFrom that the current plan no longer references.
		for _, fields := range []v.Patch{change.Before, change.After} {
			sources, _ := fields["envFrom"].([]any)
			for _, entry := range sources {
				src, _ := entry.(map[string]any)
				ref, _ := src["configMapRef"].(map[string]any)
				name, _ := ref["name"].(string)
				config(name)
			}
		}
	}
	out := make([]v.Resource, 0, len(used))
	for res := range used {
		out = append(out, res)
	}
	return out
}
