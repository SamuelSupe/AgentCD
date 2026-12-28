// Package registry imports OCI image digests from administrator-bound sources.
package registry

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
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
	maxConcurrentReads, maxManifestBatch, pollTimeout, mergeReserve = 4, 256, 45 * time.Second, 5 * time.Second
	ociManifest, ociIndex, dockerManifest, dockerList               = "application/vnd.oci.image.manifest.v1+json", "application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.docker.distribution.manifest.list.v2+json"
	accept                                                          = ociManifest + ", " + ociIndex + ", " + dockerManifest + ", " + dockerList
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
func pick[T any](c bool, a, b T) T {
	if c {
		return a
	}
	return b
}
func putIf[K comparable, V any](m map[K]V, c bool, k K, v V) {
	if c {
		m[k] = v
	}
}
func isImg(m string) bool { return m == ociManifest || m == dockerManifest }
func isIdx(m string) bool { return m == ociIndex || m == dockerList }
func headerOK(h http.Header, k, w string) bool {
	return len(h.Values(k)) == 0 || len(h.Values(k)) == 1 && h.Get(k) == w
}
func newClient(s Source) (out *client, err error) {
	defer catch(&err)
	s.Interval = pick(s.VerifyOnly && s.Interval == 0, 60, s.Interval)
	ensure(workflow.Target(s.Target) == nil && workflow.Repository(s.Repository) && s.Interval >= 5 && s.Interval <= 86400 && (s.Username == "") == (s.Password == "") && (s.Username == "" || s.BearerToken == "") && !strings.ContainsAny(s.BearerToken, "\r\n") && !strings.Contains(s.Username, ":") && (!s.PlainHTTP || s.BearerToken == "" && s.Username == "" && s.CAFile == ""), "invalid registry source configuration")
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig, tr.MaxIdleConnsPerHost = &tls.Config{MinVersion: tls.VersionTLS12}, maxConcurrentReads
	if s.CAFile != "" {
		ca, rerr := os.ReadFile(s.CAFile)
		tr.TLSClientConfig.RootCAs = x509.NewCertPool()
		ensure(rerr == nil && tr.TLSClientConfig.RootCAs.AppendCertsFromPEM(ca), "cannot load registry CA")
	}
	host, name, _ := strings.Cut(s.Repository, "/")
	return &client{source: s, base: pick(s.PlainHTTP, "http", "https") + "://" + host + "/v2/" + name, name: name, http: &http.Client{Timeout: 8 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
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
		key := [2]string{s.Target.String(), s.Repository}
		ensure(cerr == nil && !repos[key] && (s.VerifyOnly || !seen[s.Target]), "invalid or duplicate registry source %d", i)
		repos[key], seen[s.Target], c.requests, p.clients = true, seen[s.Target] || !s.VerifyOnly, reqs, append(p.clients, c)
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
		if !c.source.VerifyOnly {
			wg.Go(func() {
				defer c.http.CloseIdleConnections()
				timer := time.NewTimer(0)
				defer timer.Stop()
				for ; ; timer.Reset(time.Duration(c.source.Interval) * time.Second) {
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
					prev := p.status[c.source.Target]
					p.status[c.source.Target] = status
					p.mu.Unlock()
					if status.Error != "" && status.Error != prev.Error {
						slog.Warn("registry sync incomplete", "target", c.source.Target, "reason", status.Error, "rejected", status.Rejected)
					}
				}
			})
		}
	}
	wg.Wait()
}
func (p *Poller) CheckImage(ctx context.Context, t v.Target, image string) string {
	if repo, pin, ok := strings.Cut(image, "@"); !ok || !workflow.Repository(repo) || !workflow.SHA256Digest(pin) {
		return "IMAGE_NOT_PINNED"
	} else if p != nil {
		if i := slices.IndexFunc(p.clients, func(c *client) bool { return c.source.Target == t && c.source.Repository == repo }); i >= 0 {
			return p.clients[i].checkManifest(ctx, pin, false, map[string]bool{})
		}
	}
	return "REGISTRY_NOT_CONFIGURED"
}
func (c *client) request(ctx context.Context, method, path, media, known string) (data []byte, h http.Header, err error) {
	defer catch(&err)
	req, rerr := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	ensure(rerr == nil, "invalid registry URL")
	req.Header.Set("Accept", media)
	putIf(req.Header, known != "", "If-None-Match", []string{`"` + known + `"`})
	putIf(req.Header, c.source.BearerToken != "", "Authorization", []string{"Bearer " + c.source.BearerToken})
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
		ensure(headerOK(resp.Header, "ETag", req.Header.Get("If-None-Match")) && headerOK(resp.Header, "Docker-Content-Digest", known), "inconsistent registry validator")
		return nil, resp.Header, nil
	} else if ensure(resp.StatusCode == http.StatusOK, "registry HTTP %d", resp.StatusCode); method == http.MethodHead {
		return nil, resp.Header, nil
	}
	data, rerr = io.ReadAll(io.LimitReader(resp.Body, 2<<20+1))
	ensure(rerr == nil && len(data) > 0 && len(data) <= 2<<20, "invalid or oversized registry response")
	return data, resp.Header, nil
}
func parseManifest(data []byte, h http.Header) (digest string, m manifest, err error) {
	defer catch(&err)
	ensure(json.Unmarshal(data, &m) == nil && m.Schema == 2 && m.Type == "", "expected an OCI image manifest")
	ct, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	m.Media = cmp.Or(m.Media, ct)
	ensure(isImg(m.Media) && m.Layers != nil && workflow.SHA256Digest(m.Config.Digest) && (m.Config.Media == "application/vnd.oci.image.config.v1+json" || m.Config.Media == "application/vnd.docker.container.image.v1+json") && !slices.ContainsFunc(m.Layers, func(d descriptor) bool { return !workflow.SHA256Digest(d.Digest) }) ||
		isIdx(m.Media) && !slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return !workflow.SHA256Digest(e.Digest) }) && slices.ContainsFunc(m.Manifests, func(e descriptor) bool { return e.Type == "" && isImg(e.Media) }), "invalid image manifest or index")
	digest = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	ensure(headerOK(h, "Docker-Content-Digest", digest), "registry digest mismatch")
	return digest, m, nil
}
func runParallel(ctx context.Context, n int, fn func(int)) {
	var next atomic.Int32
	var wg sync.WaitGroup
	work := func() {
		for i := int(next.Add(1)) - 1; i < n && ctx.Err() == nil; i = int(next.Add(1)) - 1 {
			fn(i)
		}
	}
	for range max(0, min(n, maxConcurrentReads)-1) {
		wg.Go(work)
	}
	work()
	wg.Wait()
}
func (c *client) checkManifest(ctx context.Context, pin string, child bool, seen map[string]bool) string {
	if data, h, err := c.request(ctx, http.MethodGet, "/manifests/"+pin, accept, ""); err != nil {
		return "MANIFEST_UNAVAILABLE"
	} else if got, m, err := parseManifest(data, h); err != nil || got != pin {
		return "MANIFEST_MISMATCH"
	} else if isIdx(m.Media) {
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
		return pick(images == 0, "UNSUPPORTED_IMAGE_INDEX", "")
	} else {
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
			if _, headers, err := c.request(checkCtx, http.MethodHead, "/blobs/"+pending[i], "application/octet-stream", ""); err != nil || !headerOK(headers, "Docker-Content-Digest", pending[i]) {
				failed.Store(true)
				cancel()
			}
		})
		return pick(failed.Load(), "BLOB_UNAVAILABLE", "")
	}
}
func (c *client) tags(ctx context.Context, filter *regexp.Regexp) (tags []string, err error) {
	defer catch(&err)
	path, visited, seen := cmp.Or(c.startPage, "/tags/list?n=100"), map[string]bool{}, map[string]bool{}
	c.follow = ""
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
		if link := h.Get("Link"); link == "" {
			return tags, nil
		} else if match := nextPage.FindStringSubmatch(link); len(match) != 2 {
			ensure(false, "invalid registry pagination link")
		} else if u, uerr := url.Parse(match[1]); uerr != nil || u.Query().Get("last") == "" {
			ensure(false, "invalid registry pagination cursor")
		} else if path = "/tags/list?n=100&last=" + url.QueryEscape(u.Query().Get("last")); visited[path] || len(path) > 2048 {
			ensure(false, "registry pagination stalled")
		} else if len(tags) >= 4096 {
			break
		}
	}
	c.follow = path
	return tags, nil
}
func (c *client) poll(ctx context.Context, catalog Catalog) Status {
	t, previous := c.source.Target, c.nextTag
	reads, cancel := context.WithTimeout(ctx, pollTimeout-mergeReserve)
	defer cancel()
	src, err := catalog.Source(reads, t)
	if err != nil || src == nil || src.Repository != c.source.Repository {
		return Status{Error: "SOURCE_UNAVAILABLE"}
	} else if re, err := workflow.TagFilter(src.TagPattern); err != nil {
		return Status{Error: "INVALID_FILTER"}
	} else if tags, err := c.tags(reads, re); err != nil {
		c.startPage, c.nextTag = "", ""
		return Status{Error: "LIST_FAILED"}
	} else {
		slices.Sort(tags)
		status, validators := Status{Matched: len(tags)}, map[string]string{}
		start, _ := slices.BinarySearch(tags, c.nextTag)
		c.nextTag = ""
		if len(tags) > maxManifestBatch || c.follow != "" {
			start = pick(start == len(tags), 0, start)
			end := min(start+maxManifestBatch, len(tags))
			for i, tag := range tags {
				putIf(validators, (i < start || i >= end) && c.validators[tag] != "", tag, c.validators[tag])
			}
			if end < len(tags) {
				c.nextTag = tags[end]
			}
			tags = tags[start:end]
		} else if start > 0 && start < len(tags) {
			tags = slices.Concat(tags[start:], tags[:start])
		}
		digests, flags := make([]string, len(tags)), make([]uint8, len(tags))
		runParallel(reads, len(tags), func(i int) {
			tag, known := tags[i], c.validators[tags[i]]
			if data, h, rerr := c.request(reads, http.MethodGet, "/manifests/"+tag, accept, known); rerr == nil {
				if data == nil && known != "" {
					digests[i], flags[i] = known, 3
				} else if d, _, perr := parseManifest(data, h); perr == nil {
					digests[i], flags[i] = d, 1|pick[uint8](len(h.Values("ETag")) == 1 && h.Get("ETag") == `"`+d+`"`, 2, 0)
				}
			}
			flags[i] |= pick[uint8](digests[i] != "" || reads.Err() == nil, 1, 0)
		})
		pins := make(map[string]string, len(tags))
		for i, tag := range tags {
			if flags[i]&1 == 0 {
				status.Error, c.nextTag = "SYNC_TIMEOUT", pick(status.Error == "SYNC_TIMEOUT", c.nextTag, tag)
				putIf(validators, c.validators[tag] != "", tag, c.validators[tag])
			} else if status.Scanned++; digests[i] == "" {
				status.Rejected++
				status.Error = pick(status.Error == "SYNC_TIMEOUT", status.Error, "MANIFEST_REJECTED")
			} else {
				pins[tag] = digests[i]
				putIf(validators, flags[i]&2 != 0, tag, digests[i])
			}
		}
		c.validators = validators
		if ctx.Err() != nil {
			c.nextTag = previous
			return Status{Matched: status.Matched, Error: "SYNC_TIMEOUT"}
		}
		added, rejected, err := catalog.SyncArtifacts(ctx, t, *src, pins)
		status.Added, status.Rejected = added, status.Rejected+rejected
		if err != nil {
			status.Error, c.nextTag = "SYNC_FAILED", previous
		} else {
			status.Error, c.startPage = pick(rejected > 0 && status.Error != "SYNC_TIMEOUT", "REGISTRATION_REJECTED", status.Error), pick(c.nextTag == "", c.follow, c.startPage)
		}
		status.More = c.nextTag != "" || c.follow != ""
		return status
	}
}
