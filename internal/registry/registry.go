// Package registry imports OCI image digests from administrator-bound sources.
package registry

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/telemetry"
	"agentcd/internal/workflow"
)

const (
	maxConcurrentReads, maxManifestBatch = 4, 256
	pollTimeout, mergeReserve            = 45 * time.Second, 5 * time.Second
	ociManifest                          = "application/vnd.oci.image.manifest.v1+json"
	ociIndex                             = "application/vnd.oci.image.index.v1+json"
	dockerManifest                       = "application/vnd.docker.distribution.manifest.v2+json"
	dockerList                           = "application/vnd.docker.distribution.manifest.list.v2+json"
	accept                               = ociManifest + ", " + ociIndex + ", " + dockerManifest + ", " + dockerList
)

type (
	Source struct {
		VerifyOnly  bool     `json:"verifyOnly,omitempty"`
		Target      v.Target `json:"target"`
		Repository  string   `json:"repository"`
		Interval    int      `json:"intervalSeconds"`
		CAFile      string   `json:"caFile,omitempty"`
		BearerToken string   `json:"bearerToken,omitempty"`
		Username    string   `json:"username,omitempty"`
		Password    string   `json:"password,omitempty"`
		PlainHTTP   bool     `json:"plainHTTP,omitempty"`
	}
	Status struct {
		Checked  time.Time `json:"checkedAt"`
		Matched  int       `json:"matched"`
		Scanned  int       `json:"scanned"`
		More     bool      `json:"more,omitempty"`
		Added    int       `json:"added"`
		Rejected int       `json:"rejected"`
		Error    string    `json:"error,omitempty"`
	}
	Poller struct {
		clients []*client
		mu      sync.RWMutex
		status  map[v.Target]Status
	}
	Catalog interface {
		Source(context.Context, v.Target) (*v.ArtifactSource, error)
		SyncArtifacts(context.Context, v.Target, v.ArtifactSource, map[string]string) (int, int, error)
	}
	client struct {
		source                                 Source
		base, name, nextTag, startPage, follow string
		http                                   *http.Client
		requests                               chan struct{}
		validators                             map[string]string
	}
	descriptor struct {
		Annotations map[string]string `json:"annotations,omitempty"`
		Media       string            `json:"mediaType"`
		Digest      string            `json:"digest"`
		Type        string            `json:"artifactType"`
	}
	manifest struct {
		Schema    int          `json:"schemaVersion"`
		Media     string       `json:"mediaType"`
		Type      string       `json:"artifactType"`
		Config    descriptor   `json:"config"`
		Layers    []descriptor `json:"layers"`
		Manifests []descriptor `json:"manifests"`
	}
	failErr struct{ err error }
)

var nextPage = regexp.MustCompile(`<([^>]+)>\s*;\s*rel="?next"?`)

func catch(err *error) {
	if r := recover(); r != nil {
		if f, ok := r.(failErr); ok {
			*err = f.err
		} else {
			panic(r)
		}
	}
}
func ensure(ok bool, format string, args ...any) {
	if !ok {
		panic(failErr{fmt.Errorf(format, args...)})
	}
}
func isImg(m string) bool { return m == ociManifest || m == dockerManifest }
func isIdx(m string) bool { return m == ociIndex || m == dockerList }
func matchesIfPresent(h http.Header, key, want string) bool {
	vals := h.Values(key)
	return len(vals) == 0 || len(vals) == 1 && vals[0] == want
}
func newClient(s Source) (out *client, err error) {
	defer catch(&err)
	if s.VerifyOnly && s.Interval == 0 {
		s.Interval = 60
	}
	ensure(workflow.Target(s.Target) == nil && workflow.Repository(s.Repository) && s.Interval >= 5 && s.Interval <= 86400 &&
		(s.Username == "") == (s.Password == "") && (s.Username == "" || s.BearerToken == "") && !strings.ContainsAny(s.BearerToken, "\r\n") && !strings.Contains(s.Username, ":") &&
		(!s.PlainHTTP || s.BearerToken == "" && s.Username == "" && s.CAFile == ""), "invalid registry source configuration")
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if s.CAFile != "" {
		ca, rerr := os.ReadFile(s.CAFile)
		tlsCfg.RootCAs = x509.NewCertPool()
		ensure(rerr == nil && tlsCfg.RootCAs.AppendCertsFromPEM(ca), "cannot load registry CA")
	}
	scheme := "https"
	if s.PlainHTTP {
		scheme = "http"
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig, tr.MaxIdleConnsPerHost = tlsCfg, maxConcurrentReads
	host, name, _ := strings.Cut(s.Repository, "/")
	return &client{source: s, base: scheme + "://" + host + "/v2/" + name, name: name, http: &http.Client{
		Timeout: 8 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}
func Load(path string) (p *Poller, err error) {
	if path == "" {
		return nil, nil
	}
	defer catch(&err)
	data, rerr := os.ReadFile(path)
	var cfg struct {
		Sources []Source `json:"sources"`
	}
	ensure(rerr == nil && contract.Strict(data, &cfg) == nil && len(cfg.Sources) > 0 && len(cfg.Sources) <= 1024, "expected 1..1024 readable registry sources")
	p, reqs, seen, repos := &Poller{status: map[v.Target]Status{}}, make(chan struct{}, maxConcurrentReads), map[v.Target]bool{}, map[[2]string]bool{}
	for i, s := range cfg.Sources {
		c, cerr := newClient(s)
		ensure(cerr == nil, "registry source %d: %w", i, cerr)
		key := [2]string{s.Target.String(), s.Repository}
		ensure(!repos[key] && (s.VerifyOnly || !seen[s.Target]), "duplicate registry target or repository")
		repos[key], seen[s.Target], c.requests = true, seen[s.Target] || !s.VerifyOnly, reqs
		p.clients = append(p.clients, c)
	}
	return p, nil
}
func (p *Poller) Status(t v.Target) (Status, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	s, ok := p.status[t]
	return s, ok
}
func (p *Poller) Run(ctx context.Context, catalog Catalog, signals *telemetry.Signals) {
	slots := make(chan struct{}, maxConcurrentReads)
	var wg sync.WaitGroup
	for _, c := range p.clients {
		if c.source.VerifyOnly {
			continue
		}
		wg.Go(func() {
			defer c.http.CloseIdleConnections()
			for timer := time.NewTimer(0); ; timer.Reset(time.Duration(c.source.Interval) * time.Second) {
				select {
				case <-ctx.Done():
					timer.Stop()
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
				prev := p.status[c.source.Target]
				p.status[c.source.Target] = status
				p.mu.Unlock()
				if status.Error != "" && status.Error != prev.Error {
					slog.Warn("registry sync incomplete", "target", c.source.Target, "reason", status.Error, "rejected", status.Rejected)
				}
			}
		})
	}
	wg.Wait()
}
func (p *Poller) CheckImage(ctx context.Context, t v.Target, image string) string {
	repo, pin, ok := strings.Cut(image, "@")
	if !ok || !workflow.Repository(repo) || !workflow.SHA256Digest(pin) {
		return "IMAGE_NOT_PINNED"
	}
	if p != nil {
		for _, c := range p.clients {
			if c.source.Target == t && c.source.Repository == repo {
				return c.checkManifest(ctx, pin, false, map[string]bool{})
			}
		}
	}
	return "REGISTRY_NOT_CONFIGURED"
}
func (c *client) request(ctx context.Context, method, path, media, known string) (data []byte, h http.Header, err error) {
	defer catch(&err)
	req, rerr := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	ensure(rerr == nil, "invalid registry URL")
	req.Header.Set("Accept", media)
	if known != "" {
		req.Header.Set("If-None-Match", `"`+known+`"`)
	}
	if c.source.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.source.BearerToken)
	}
	if c.source.Username != "" {
		req.SetBasicAuth(c.source.Username, c.source.Password)
	}
	if c.requests != nil {
		select {
		case c.requests <- struct{}{}:
			defer func() { <-c.requests }()
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	resp, derr := c.http.Do(req)
	ensure(derr == nil, "registry unavailable")
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && known != "" {
		ensure(matchesIfPresent(resp.Header, "ETag", req.Header.Get("If-None-Match")) && matchesIfPresent(resp.Header, "Docker-Content-Digest", known), "inconsistent registry validator")
		return nil, resp.Header, nil
	}
	ensure(resp.StatusCode == http.StatusOK, "registry HTTP %d", resp.StatusCode)
	if method == http.MethodHead {
		return nil, resp.Header, nil
	}
	const limit = 2 << 20
	data, rerr = io.ReadAll(io.LimitReader(resp.Body, limit+1))
	ensure(rerr == nil && len(data) > 0 && len(data) <= limit, "invalid or oversized registry response")
	return data, resp.Header, nil
}
func parseManifest(data []byte, h http.Header) (digest string, m manifest, err error) {
	defer catch(&err)
	ensure(json.Unmarshal(data, &m) == nil && m.Schema == 2 && m.Type == "", "expected an OCI image manifest")
	if m.Media == "" {
		m.Media, _, _ = strings.Cut(h.Get("Content-Type"), ";")
	}
	if isImg(m.Media) {
		ensure(m.Layers != nil && workflow.SHA256Digest(m.Config.Digest) && (m.Config.Media == "application/vnd.oci.image.config.v1+json" || m.Config.Media == "application/vnd.docker.container.image.v1+json") &&
			!slices.ContainsFunc(m.Layers, func(d descriptor) bool { return !workflow.SHA256Digest(d.Digest) }), "invalid image manifest")
	} else {
		ensure(isIdx(m.Media), "unsupported manifest type")
		ensure(!slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return !workflow.SHA256Digest(e.Digest) }) &&
			slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return e.Type == "" && isImg(e.Media) }), "invalid image index")
	}
	sum := sha256.Sum256(data)
	digest = "sha256:" + hex.EncodeToString(sum[:])
	ensure(matchesIfPresent(h, "Docker-Content-Digest", digest), "registry digest mismatch")
	return digest, m, nil
}
func runParallel(ctx context.Context, n int, fn func(int)) {
	var next atomic.Int32
	var wg sync.WaitGroup
	work := func() {
		for ctx.Err() == nil {
			if i := int(next.Add(1)) - 1; i < n {
				fn(i)
			} else {
				return
			}
		}
	}
	for range max(0, min(n, maxConcurrentReads)-1) {
		wg.Go(work)
	}
	work()
	wg.Wait()
}
func (c *client) checkManifest(ctx context.Context, pin string, child bool, seen map[string]bool) string {
	data, h, err := c.request(ctx, http.MethodGet, "/manifests/"+pin, accept, "")
	if err != nil {
		return "MANIFEST_UNAVAILABLE"
	}
	got, m, err := parseManifest(data, h)
	if err != nil || got != pin {
		return "MANIFEST_MISMATCH"
	}
	if isIdx(m.Media) {
		if child || len(m.Manifests) > 128 {
			return "UNSUPPORTED_IMAGE_INDEX"
		}
		images := 0
		for _, item := range m.Manifests {
			if item.Type == "" && isImg(item.Media) && item.Annotations["vnd.docker.reference.type"] != "attestation-manifest" {
				images++
				if code := c.checkManifest(ctx, item.Digest, true, seen); code != "" {
					return code
				}
			}
		}
		if images == 0 {
			return "UNSUPPORTED_IMAGE_INDEX"
		}
		return ""
	}
	var pending []string
	for _, blob := range append(m.Layers, m.Config) {
		if !seen[blob.Digest] {
			if len(seen) >= 1024 {
				return "TOO_MANY_BLOBS"
			}
			seen[blob.Digest], pending = true, append(pending, blob.Digest)
		}
	}
	checkCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var failed atomic.Bool
	runParallel(checkCtx, len(pending), func(i int) {
		if _, headers, err := c.request(checkCtx, http.MethodHead, "/blobs/"+pending[i], "application/octet-stream", ""); err != nil || !matchesIfPresent(headers, "Docker-Content-Digest", pending[i]) {
			failed.Store(true)
			cancel()
		}
	})
	if failed.Load() {
		return "BLOB_UNAVAILABLE"
	}
	return ""
}
func (c *client) tags(ctx context.Context, filter *regexp.Regexp) (tags []string, err error) {
	defer catch(&err)
	path := cmp.Or(c.startPage, "/tags/list?n=100")
	c.follow = ""
	visited, seen := map[string]bool{}, map[string]bool{}
	for range 50 {
		visited[path] = true
		data, h, rerr := c.request(ctx, http.MethodGet, path, "application/json", "")
		if rerr != nil {
			return nil, rerr
		}
		var page struct {
			Name string
			Tags []string
		}
		ensure(json.Unmarshal(data, &page) == nil && page.Name == c.name, "invalid tag page")
		for _, tag := range page.Tags {
			if workflow.Version(tag) && filter.MatchString(tag) && !seen[tag] {
				seen[tag], tags = true, append(tags, tag)
			}
		}
		link := h.Get("Link")
		if link == "" {
			return tags, nil
		}
		match := nextPage.FindStringSubmatch(link)
		ensure(len(match) == 2, "invalid registry pagination link")
		u, uerr := url.Parse(match[1])
		ensure(uerr == nil && u.Query().Get("last") != "", "invalid registry pagination cursor")
		next := "/tags/list?n=100&last=" + url.QueryEscape(u.Query().Get("last"))
		ensure(!visited[next] && len(next) <= 2048, "registry pagination stalled")
		if path = next; len(tags) >= 4096 {
			break
		}
	}
	c.follow = path
	return tags, nil
}
func (c *client) poll(ctx context.Context, catalog Catalog) Status {
	t := c.source.Target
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
	slices.Sort(tags)
	status, validators := Status{Matched: len(tags)}, map[string]string{}
	start, _ := slices.BinarySearch(tags, c.nextTag)
	c.nextTag = ""
	if len(tags) > maxManifestBatch || c.follow != "" {
		if start == len(tags) {
			start = 0
		}
		end := min(start+maxManifestBatch, len(tags))
		for i, tag := range tags {
			if (i < start || i >= end) && c.validators[tag] != "" {
				validators[tag] = c.validators[tag]
			}
		}
		if end < len(tags) {
			c.nextTag = tags[end]
		}
		tags = tags[start:end]
	} else if start > 0 && start < len(tags) {
		tags = slices.Concat(tags[start:], tags[:start])
	}
	type result struct {
		digest            string
		reusable, checked bool
	}
	results := make([]result, len(tags))
	runParallel(reads, len(tags), func(i int) {
		tag, known := tags[i], c.validators[tags[i]]
		var r result
		if workflow.Version(tag) {
			if data, h, rerr := c.request(reads, http.MethodGet, "/manifests/"+tag, accept, known); rerr == nil {
				if data == nil && known != "" {
					r.digest, r.reusable = known, true
				} else if d, _, perr := parseManifest(data, h); perr == nil {
					r.digest, r.reusable = d, len(h.Values("ETag")) == 1 && h.Get("ETag") == `"`+d+`"`
				}
			}
		}
		r.checked = r.digest != "" || reads.Err() == nil
		results[i] = r
	})
	pins := make(map[string]string, len(tags))
	for i, tag := range tags {
		if r := results[i]; !r.checked {
			if status.Error != "SYNC_TIMEOUT" {
				status.Error, c.nextTag = "SYNC_TIMEOUT", tag
			}
			if prev := c.validators[tag]; prev != "" {
				validators[tag] = prev
			}
		} else if status.Scanned++; r.digest == "" {
			status.Rejected++
			if status.Error != "SYNC_TIMEOUT" {
				status.Error = "MANIFEST_REJECTED"
			}
		} else {
			pins[tag] = r.digest
			if r.reusable {
				validators[tag] = r.digest
			}
		}
	}
	c.validators = validators
	if ctx.Err() != nil {
		c.nextTag = previous
		return Status{Matched: status.Matched, Error: "SYNC_TIMEOUT"}
	}
	added, rejected, err := catalog.SyncArtifacts(ctx, t, *src, pins)
	status.Added, status.Rejected = added, status.Rejected+rejected
	if rejected > 0 && status.Error != "SYNC_TIMEOUT" {
		status.Error = "REGISTRATION_REJECTED"
	}
	if err != nil {
		status.Error, c.nextTag = "SYNC_FAILED", previous
	} else if c.nextTag == "" {
		c.startPage = c.follow
	}
	status.More = c.nextTag != "" || c.follow != ""
	return status
}
