package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
)

const (
	maxConcurrentReads = 4
	maxManifestBatch   = 256
	pollTimeout        = 45 * time.Second
	mergeReserve       = 5 * time.Second
)

type Status struct {
	Checked  time.Time `json:"checkedAt"`
	Matched  int       `json:"matched"`
	Scanned  int       `json:"scanned"`
	More     bool      `json:"more,omitempty"`
	Added    int       `json:"added"`
	Rejected int       `json:"rejected"`
	Error    string    `json:"error,omitempty"`
}
type Poller struct {
	clients []*client
	mu      sync.RWMutex
	status  map[v.Target]Status
}
type Catalog interface {
	Source(context.Context, v.Target) (*v.ArtifactSource, error)
	SyncArtifacts(context.Context, v.Target, v.ArtifactSource, map[string]string) (int, int, error)
}

func Load(path string) (*Poller, error) {
	if path == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("cannot read registry sources")
	}
	var cfg struct {
		Sources []Source `json:"sources"`
	}
	if contract.Strict(data, &cfg) != nil || len(cfg.Sources) == 0 || len(cfg.Sources) > 1024 {
		return nil, errors.New("expected 1..1024 registry sources")
	}
	p := &Poller{status: make(map[v.Target]Status)}
	requests := make(chan struct{}, maxConcurrentReads)
	seen := map[v.Target]bool{}
	repos := map[[2]string]bool{}
	for i, s := range cfg.Sources {
		c, err := newClient(s)
		if err != nil {
			return nil, fmt.Errorf("registry source %d: %w", i, err)
		}
		key := [2]string{s.Target.String(), s.Repository}
		if repos[key] || !s.VerifyOnly && seen[s.Target] {
			return nil, errors.New("duplicate registry target or repository")
		}
		repos[key] = true
		if !s.VerifyOnly {
			seen[s.Target] = true
		}
		c.requests = requests
		p.clients = append(p.clients, c)
	}
	return p, nil
}
func (p *Poller) Status(t v.Target) (Status, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	status, ok := p.status[t]
	return status, ok
}

// One poll per target at a time, at most four active polls for the whole
// process. The leader cancels all reads before the term is released.
func (p *Poller) Run(ctx context.Context, catalog Catalog, signals *telemetry.Signals) {
	slots := make(chan struct{}, maxConcurrentReads)
	var workers sync.WaitGroup
	for _, c := range p.clients {
		if c.source.VerifyOnly {
			continue
		}
		workers.Go(func() {
			defer c.http.CloseIdleConnections()
			timer := time.NewTimer(0)
			defer timer.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
				select {
				case <-ctx.Done():
					return
				case slots <- struct{}{}:
				}
				work, cancel := context.WithTimeout(ctx, pollTimeout)
				tracing, finish := signals.Registry(work)
				status := c.poll(tracing, catalog)
				finish(status.Error, status.Added, status.Rejected)
				cancel()
				<-slots
				if ctx.Err() != nil {
					return
				}
				status.Checked = time.Now().UTC()
				p.mu.Lock()
				previous := p.status[c.source.Target]
				p.status[c.source.Target] = status
				p.mu.Unlock()
				if status.Error != "" && status.Error != previous.Error {
					slog.Warn("registry sync incomplete", "target", c.source.Target, "reason", status.Error, "rejected", status.Rejected)
				}
				timer.Reset(time.Duration(c.source.Interval) * time.Second)
			}
		})
	}
	workers.Wait()
}

func (c *client) poll(ctx context.Context, catalog Catalog) Status {
	t := c.source.Target
	// End remote reads early enough to commit verified pins. Never detach
	// the merge from the leader's cancellation or the outer poll deadline.
	reads, cancel := context.WithTimeout(ctx, pollTimeout-mergeReserve)
	defer cancel()
	src, err := catalog.Source(reads, t)
	if err != nil || src == nil || src.Repository != c.source.Repository {
		return Status{Error: "SOURCE_UNAVAILABLE"}
	}
	re, err := workflow.TagFilter(src.TagPattern)
	if err != nil {
		return Status{Error: "INVALID_FILTER"}
	}
	previous := c.nextTag
	tags, err := c.tags(reads, re)
	if err != nil {
		c.startPage, c.nextTag = "", ""
		return Status{Error: "LIST_FAILED"}
	}
	pins, status := c.resolveBatch(reads, tags)
	if ctx.Err() != nil {
		c.nextTag = previous
		return Status{Matched: len(tags), Error: "SYNC_TIMEOUT"}
	}
	added, rejected, err := catalog.SyncArtifacts(ctx, t, *src, pins)
	status.Added = added
	status.Rejected += rejected
	if rejected > 0 && status.Error != "SYNC_TIMEOUT" {
		status.Error = "REGISTRATION_REJECTED"
	}
	if err != nil {
		status.Error = "SYNC_FAILED"
		c.nextTag = previous
	} else if c.nextTag == "" {
		c.startPage = c.followingPage
	}
	status.More = c.nextTag != "" || c.followingPage != ""
	return status
}

// resolveBatch reads each tag at most once. Resume at the first interrupted
// tag so a slow registry cannot permanently starve the end of the list.
func (c *client) resolveBatch(ctx context.Context, tags []string) (map[string]string, Status) {
	slices.Sort(tags)
	status := Status{Matched: len(tags)}
	validators := make(map[string]string)
	if len(tags) > maxManifestBatch || c.followingPage != "" {
		start, _ := slices.BinarySearch(tags, c.nextTag)
		if start == len(tags) {
			start = 0
		}
		end := min(start+maxManifestBatch, len(tags))
		for i, tag := range tags {
			if i < start || i >= end {
				if prior := c.validators[tag]; prior != "" {
					validators[tag] = prior
				}
			}
		}
		if end < len(tags) {
			status.More = true
			c.nextTag = tags[end]
		} else {
			c.nextTag = ""
		}
		tags = tags[start:end]
	} else if start, _ := slices.BinarySearch(tags, c.nextTag); start > 0 && start < len(tags) {
		tags = slices.Concat(tags[start:], tags[:start])
	}
	if status.Matched <= maxManifestBatch {
		c.nextTag = ""
	}
	type result struct {
		digest            string
		reusable, checked bool
	}
	results := make([]result, len(tags))
	var next atomic.Int32
	var workers sync.WaitGroup
	resolve := func() {
		for ctx.Err() == nil {
			i := int(next.Add(1)) - 1
			if i >= len(tags) {
				return
			}
			digest, reusable, err := c.resolve(ctx, tags[i])
			results[i] = result{digest, reusable, err == nil || ctx.Err() == nil}
		}
	}
	for range min(len(tags), maxConcurrentReads) - 1 {
		workers.Go(resolve)
	}
	resolve()
	workers.Wait()

	pins := make(map[string]string, len(tags))
	for i, tag := range tags {
		r := results[i]
		switch {
		case !r.checked:
			if status.Error != "SYNC_TIMEOUT" {
				status.Error = "SYNC_TIMEOUT"
				c.nextTag = tag
			}
			if previous := c.validators[tag]; previous != "" {
				validators[tag] = previous
			}
		case r.digest == "":
			status.Rejected++
			if status.Error != "SYNC_TIMEOUT" {
				status.Error = "MANIFEST_REJECTED"
			}
		default:
			pins[tag] = r.digest
			if r.reusable {
				validators[tag] = r.digest
			}
		}
	}
	for _, r := range results {
		if r.checked {
			status.Scanned++
		}
	}
	c.validators = validators
	return pins, status
}
