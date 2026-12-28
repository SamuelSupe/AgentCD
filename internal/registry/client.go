// Package registry imports OCI image digests from administrator-bound sources.
// Strict applications also recheck content availability before admission.
package registry

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

type Source struct {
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
type client struct {
	source   Source
	base     string
	name     string
	http     *http.Client
	requests chan struct{} // shared by all sources in the poller

	// Only the single polling loop for this target advances this state.
	validators               map[string]string
	nextTag                  string
	startPage, followingPage string
}

func newClient(s Source) (*client, error) {
	if s.VerifyOnly && s.Interval == 0 {
		s.Interval = 60
	}
	if workflow.Target(s.Target) != nil || !workflow.Repository(s.Repository) || s.Interval < 5 || s.Interval > 86400 {
		return nil, errors.New("expected a target, registry/repository and intervalSeconds between 5 and 86400")
	}
	if (s.Username == "") != (s.Password == "") || s.Username != "" && s.BearerToken != "" || strings.ContainsAny(s.BearerToken, "\r\n") || strings.Contains(s.Username, ":") {
		return nil, errors.New("invalid registry authentication settings")
	}
	scheme := "https"
	if s.PlainHTTP {
		if s.BearerToken != "" || s.Username != "" || s.CAFile != "" {
			return nil, errors.New("registry authentication and private CAs require HTTPS")
		}
		scheme = "http"
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if s.CAFile != "" {
		ca, err := os.ReadFile(s.CAFile)
		tlsConfig.RootCAs = x509.NewCertPool()
		if err != nil || !tlsConfig.RootCAs.AppendCertsFromPEM(ca) {
			return nil, errors.New("cannot load registry CA")
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	transport.MaxIdleConnsPerHost = maxConcurrentReads
	host, name, _ := strings.Cut(s.Repository, "/")
	return &client{source: s, base: scheme + "://" + host + "/v2/" + name, name: name, http: &http.Client{
		Timeout: 8 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

const (
	ociManifest    = "application/vnd.oci.image.manifest.v1+json"
	ociIndex       = "application/vnd.oci.image.index.v1+json"
	dockerManifest = "application/vnd.docker.distribution.manifest.v2+json"
	dockerList     = "application/vnd.docker.distribution.manifest.list.v2+json"
	accept         = ociManifest + ", " + ociIndex + ", " + dockerManifest + ", " + dockerList
)

// Never reduce duplicate digest or validator headers to whichever value
// happened to arrive first.
func matchesIfPresent(h http.Header, key, want string) bool {
	values := h.Values(key)
	return len(values) == 0 || len(values) == 1 && values[0] == want
}

func (c *client) get(ctx context.Context, path, media, known string) ([]byte, http.Header, error) {
	return c.request(ctx, http.MethodGet, path, media, known)
}

func (c *client) request(ctx context.Context, method, path, media, known string) ([]byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	if err != nil {
		return nil, nil, errors.New("invalid registry URL")
	}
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
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, nil, errors.New("registry unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified && known != "" {
		if !matchesIfPresent(resp.Header, "ETag", req.Header.Get("If-None-Match")) {
			return nil, nil, errors.New("inconsistent registry validator")
		}
		if !matchesIfPresent(resp.Header, "Docker-Content-Digest", known) {
			return nil, nil, errors.New("registry digest mismatch")
		}
		return nil, resp.Header, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("registry HTTP %d", resp.StatusCode)
	}
	if method == http.MethodHead {
		return nil, resp.Header, nil
	}
	const limit = 2 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	// An empty 200 is invalid for lists and manifests. Only 304 can
	// successfully return a nil body to the caller.
	if err != nil || len(data) == 0 || len(data) > limit {
		return nil, nil, errors.New("invalid or oversized registry response")
	}
	return data, resp.Header, nil
}

type descriptor struct {
	Annotations map[string]string `json:"annotations,omitempty"`
	Media       string            `json:"mediaType"`
	Digest      string            `json:"digest"`
	Type        string            `json:"artifactType"`
}

// Reuse only a digest that we previously computed from a complete, validated
// manifest and that the registry has confirmed with a conditional response.
func (c *client) resolve(ctx context.Context, tag string) (digest string, reusable bool, err error) {
	if !workflow.Version(tag) {
		return "", false, errors.New("invalid registry tag")
	}
	known := c.validators[tag]
	data, h, err := c.get(ctx, "/manifests/"+tag, accept, known)
	if err != nil {
		return "", false, err
	}
	if data == nil && known != "" {
		return known, true, nil
	}
	digest, err = manifestDigest(data, h)
	return digest, err == nil && len(h.Values("ETag")) == 1 && h.Get("ETag") == `"`+digest+`"`, err
}

type manifest struct {
	Schema    int          `json:"schemaVersion"`
	Media     string       `json:"mediaType"`
	Type      string       `json:"artifactType"`
	Config    descriptor   `json:"config"`
	Layers    []descriptor `json:"layers"`
	Manifests []descriptor `json:"manifests"`
}

func manifestDigest(data []byte, h http.Header) (string, error) {
	var m manifest
	if json.Unmarshal(data, &m) != nil || m.Schema != 2 || m.Type != "" {
		return "", errors.New("expected an OCI image manifest")
	}
	if m.Media == "" {
		m.Media, _, _ = strings.Cut(h.Get("Content-Type"), ";")
	}
	switch m.Media {
	case ociManifest, dockerManifest:
		if m.Layers == nil || !workflow.SHA256Digest(m.Config.Digest) || (m.Config.Media != "application/vnd.oci.image.config.v1+json" && m.Config.Media != "application/vnd.docker.container.image.v1+json") {
			return "", errors.New("expected an image configuration")
		}
		for _, layer := range m.Layers {
			if !workflow.SHA256Digest(layer.Digest) {
				return "", errors.New("invalid image layer digest")
			}
		}
	case ociIndex, dockerList:
		// Indexes may also contain attestations. Require at least one
		// image descriptor, without treating an attestation as a platform.
		image := false
		for _, entry := range m.Manifests {
			if !workflow.SHA256Digest(entry.Digest) {
				return "", errors.New("invalid image descriptor")
			}
			if entry.Type == "" && (entry.Media == ociManifest || entry.Media == dockerManifest) {
				image = true
			}
		}
		if !image {
			return "", errors.New("index has no image descriptor")
		}
	default:
		return "", errors.New("unsupported manifest type")
	}
	sum := sha256.Sum256(data)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	if !matchesIfPresent(h, "Docker-Content-Digest", digest) {
		return "", errors.New("registry digest mismatch")
	}
	return digest, nil
}

// Only use a registry's pagination cursor. Rebuild the next URL locally so
// neither a Link header nor a tag can redirect a credentialed request.
var nextPage = regexp.MustCompile(`<([^>]+)>\s*;\s*rel="?next"?`)

func (c *client) tags(ctx context.Context, filter *regexp.Regexp) ([]string, error) {
	path := c.startPage
	if path == "" {
		path = "/tags/list?n=100"
	}
	c.followingPage = ""
	visited := map[string]bool{}
	var tags []string
	seen := map[string]bool{}
	for range 50 {
		visited[path] = true
		data, h, err := c.get(ctx, path, "application/json", "")
		if err != nil {
			return nil, err
		}
		var page struct {
			Name string
			Tags []string
		}
		if json.Unmarshal(data, &page) != nil || page.Name != c.name {
			return nil, errors.New("invalid tag page")
		}
		for _, tag := range page.Tags {
			if workflow.Version(tag) && filter.MatchString(tag) && !seen[tag] {
				seen[tag] = true
				tags = append(tags, tag)
			}
		}
		link := h.Get("Link")
		if link == "" {
			return tags, nil
		}
		match := nextPage.FindStringSubmatch(link)
		if len(match) != 2 {
			return nil, errors.New("invalid registry pagination link")
		}
		u, err := url.Parse(match[1])
		if err != nil || u.Query().Get("last") == "" {
			return nil, errors.New("invalid registry pagination cursor")
		}
		next := "/tags/list?n=100&last=" + url.QueryEscape(u.Query().Get("last"))
		if visited[next] || len(next) > 2048 {
			return nil, errors.New("registry pagination stalled")
		}
		path = next
		if len(tags) >= 4096 {
			break
		}
	}
	// Continue a large repository in the next poll, only after resolving
	// this segment. Never turn a valid match count into a list failure.
	c.followingPage = path
	return tags, nil
}
