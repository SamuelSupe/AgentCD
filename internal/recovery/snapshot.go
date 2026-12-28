// Package recovery exports, verifies and restores a quiesced AgentCD
// management namespace. Kubernetes identities of workloads are never remapped.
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
	"agentcd/internal/store"
	"k8s.io/apimachinery/pkg/util/validation"
)

const format = "agentcd.io/management-v2"

// Put the commit points last. Spec and status are separate Kubernetes writes.
var order = []string{store.Policies, store.Applications, store.Archives, store.Revisions, store.Bindings, store.Requests, store.Runs, store.Notices, store.Targets}

type record struct {
	Name   string          `json:"name"`
	Spec   json.RawMessage `json:"spec"`
	Status json.RawMessage `json:"status,omitempty"`
}

type Snapshot struct {
	Format     string              `json:"format"`
	Cluster    string              `json:"cluster"`
	ClusterUID string              `json:"clusterUID"`
	Namespace  string              `json:"namespace"`
	At         time.Time           `json:"createdAt"`
	Records    map[string][]record `json:"records"`
	SHA256     string              `json:"sha256"`
}

type Summary struct {
	Cluster   string         `json:"cluster"`
	Namespace string         `json:"namespace"`
	At        time.Time      `json:"createdAt"`
	Counts    map[string]int `json:"counts"`
	SHA256    string         `json:"sha256"`
}

func (s *Snapshot) Summary() Summary {
	counts := map[string]int{}
	for k, rows := range s.Records {
		counts[k] = len(rows)
	}
	return Summary{s.Cluster, s.Namespace, s.At, counts, s.SHA256}
}

func (s Snapshot) digest() (string, error) {
	s.SHA256 = ""
	h := sha256.New()
	if err := json.NewEncoder(h).Encode(s); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Snapshot) verify() error {
	if s.Format != format || s.At.IsZero() || s.ClusterUID == "" || s.Cluster == "" || s.Namespace == "" || len(s.Records) != len(order) || len(order) != len(store.Kinds) {
		return errors.New("incomplete or unsupported management snapshot")
	}
	digest, err := s.digest()
	if err != nil || digest != s.SHA256 {
		return errors.New("snapshot SHA-256 mismatch")
	}
	watermark := false
	for _, kind := range order {
		rows := s.Records[kind]
		if rows == nil {
			return fmt.Errorf("missing collection %s", kind)
		}
		for i, row := range rows {
			if len(validation.IsDNS1123Subdomain(row.Name)) != 0 || (i > 0 && rows[i-1].Name >= row.Name) || !object(row.Spec) || (len(row.Status) > 0 && !object(row.Status)) {
				return fmt.Errorf("invalid or duplicate record in %s at index %d", kind, i)
			}
			if kind == store.Targets && row.Name == "retention-cutoff" {
				var t v.TargetState
				if json.Unmarshal(row.Status, &t) != nil || t.Cutoff == nil {
					return errors.New("incomplete request cutoff")
				}
				watermark = true
			}
		}
	}
	if !watermark {
		return errors.New("snapshot is missing the request cutoff")
	}
	return nil
}

func object(raw json.RawMessage) bool {
	data := bytes.TrimSpace(raw)
	return len(data) > 1 && data[0] == '{' && json.Valid(data)
}

func Load(path string) (*Snapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Snapshot
	if contract.Strict(data, &s) != nil {
		return nil, errors.New("invalid snapshot JSON")
	}
	if err = s.verify(); err != nil {
		return nil, err
	}
	return &s, nil
}

// Publish only a complete, synced file. An existing backup is never replaced.
func (s *Snapshot) save(path string) error {
	if err := s.verify(); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".agentcd-snapshot-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = json.NewEncoder(tmp).Encode(s); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Link(tmp.Name(), path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

func capture(ctx context.Context, db store.Store, cluster, uid, namespace string) (*Snapshot, error) {
	s := &Snapshot{Format: format, Cluster: cluster, ClusterUID: uid, Namespace: namespace, At: time.Now().UTC(), Records: map[string][]record{}}
	// Never infer consistency from a list of CRDs taken at different times.
	// Check object identities and versions again after all collections have been read.
	versions := map[string]string{}
	for _, kind := range order {
		rows := []record{}
		err := store.Walk(ctx, db, kind, func(r store.Record) error {
			versions[kind+"/"+r.Name] = r.UID + "/" + r.Version
			rows = append(rows, record{r.Name, r.Spec, r.Status})
			return nil
		})
		if err != nil {
			return nil, err
		}
		slices.SortFunc(rows, func(a, b record) int { return strings.Compare(a.Name, b.Name) })
		s.Records[kind] = rows
	}
	for _, kind := range order {
		err := store.Walk(ctx, db, kind, func(r store.Record) error {
			key := kind + "/" + r.Name
			if versions[key] != r.UID+"/"+r.Version {
				return fmt.Errorf("record changed during backup: %s", key)
			}
			delete(versions, key)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(versions) > 0 {
		return nil, errors.New("record disappeared during backup")
	}
	var err error
	s.SHA256, err = s.digest()
	if err != nil {
		return nil, err
	}
	return s, s.verify()
}

func same(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) {
		return true
	}
	// API servers and JSON encoders can escape strings differently. Keep
	// integers exact and ignore key order, without coercing numbers to floats.
	decode := func(raw json.RawMessage) (any, error) {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var x any
		err := d.Decode(&x)
		return x, err
	}
	x, err := decode(a)
	if err != nil {
		return false
	}
	y, err := decode(b)
	return err == nil && v.Digest(x) == v.Digest(y)
}

// A missing object is created, while a record interrupted between create
// and status update is resumed using the exact UID and resourceVersion read.
type repair struct {
	kind string
	want *record
	live store.Record
}

func (s *Snapshot) compare(ctx context.Context, db store.Store, resume bool) ([]repair, error) {
	var plan []repair
	for _, kind := range order {
		rows := s.Records[kind]
		missing := make(map[string]*record, len(rows))
		for i := range rows {
			missing[rows[i].Name] = &rows[i]
		}
		err := store.Walk(ctx, db, kind, func(r store.Record) error {
			want := missing[r.Name]
			if want == nil || !same(want.Spec, r.Spec) {
				return fmt.Errorf("refusing conflicting %s/%s", kind, r.Name)
			}
			delete(missing, r.Name)
			if !same(want.Status, r.Status) {
				if !resume || len(r.Status) != 0 {
					return fmt.Errorf("refusing conflicting %s/%s", kind, r.Name)
				}
				plan = append(plan, repair{kind, want, r})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for i := range rows {
			if want := missing[rows[i].Name]; want != nil {
				plan = append(plan, repair{kind: kind, want: want})
			}
		}
	}
	return plan, nil
}

func (s *Snapshot) restore(ctx context.Context, db store.Store, plan []repair) error {
	for _, action := range plan {
		kind, row, live := action.kind, action.want, action.live
		if live.Name == "" {
			created, err := db.Create(ctx, kind, row.Name, row.Spec)
			if err != nil {
				return err
			}
			live = created
		}
		if !same(live.Spec, row.Spec) {
			return fmt.Errorf("spec changed for %s/%s", kind, row.Name)
		}
		if same(live.Status, row.Status) {
			continue
		}
		if len(live.Status) > 0 || len(row.Status) == 0 {
			return fmt.Errorf("status changed for %s/%s", kind, row.Name)
		}
		if _, err := db.Update(ctx, kind, live, row.Status); err != nil {
			return err
		}
	}
	// Re-read every collection under the maintenance Lease. A matching
	// object from preflight could have been removed or changed meanwhile.
	remaining, err := s.compare(ctx, db, false)
	if err != nil {
		return err
	}
	if len(remaining) != 0 {
		return fmt.Errorf("incomplete collection %s", remaining[0].kind)
	}
	return nil
}
