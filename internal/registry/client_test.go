package registry

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v "agentcd/api/v1alpha1"
)

type catalog struct {
	src  v.ArtifactSource
	pins map[string]string
}

func (c *catalog) Source(context.Context, v.Target) (*v.ArtifactSource, error) { return &c.src, nil }
func (c *catalog) SyncArtifacts(_ context.Context, _ v.Target, _ v.ArtifactSource, pins map[string]string) (int, int, error) {
	c.pins = pins
	return len(pins), 0, nil
}

const fixtureManifest = `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},"layers":[]}`

func TestImageAvailabilityDoesNotTrustTagOrMissingBlobs(t *testing.T) {
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "orders"}
	child := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(fixtureManifest)))
	index := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"%s","manifests":[{"mediaType":"%s","digest":"%s"}]}`, ociIndex, ociManifest, child)
	pin := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(index)))
	var status atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v2/team/orders/manifests/"+pin:
			fmt.Fprint(w, index)
		case r.URL.Path == "/v2/team/orders/manifests/"+child:
			fmt.Fprint(w, fixtureManifest)
		case strings.HasPrefix(r.URL.Path, "/v2/team/orders/blobs/") && r.Method == http.MethodHead:
			w.WriteHeader(int(status.Load()))
		default:
			http.Error(w, "", 404)
		}
	}))
	defer srv.Close()
	repo := strings.TrimPrefix(srv.URL, "http://") + "/team/orders"
	c, err := newClient(Source{Target: target, Repository: repo, VerifyOnly: true, PlainHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	p := &Poller{clients: []*client{c}}
	status.Store(200)
	if code := p.CheckImage(ctx, target, repo+"@"+pin); code != "" {
		t.Fatal(code)
	}
	status.Store(404)
	for suffix, want := range map[string]string{":" + child: "IMAGE_NOT_PINNED", "@" + pin: "BLOB_UNAVAILABLE", "@" + child: "BLOB_UNAVAILABLE", "@sha256:" + strings.Repeat("1", 64): "MANIFEST_UNAVAILABLE"} {
		if code := p.CheckImage(ctx, target, repo+suffix); code != want {
			t.Fatal(suffix, want, code)
		}
	}
	target.App = "foreign"
	if code := p.CheckImage(ctx, target, repo+"@"+pin); code != "REGISTRY_NOT_CONFIGURED" {
		t.Fatal(code)
	}
}

func TestPollManifestIntegrityAndTagFilter(t *testing.T) {
	const manifest = fixtureManifest
	pin := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(manifest)))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/team/orders/tags/list":
			if r.URL.Query().Get("last") == "" {
				w.Header().Set("Link", `</v2/team/orders/tags/list?n=100&last=v1>; rel="next"`)
				fmt.Fprint(w, `{"name":"team/orders","tags":["dev","latest","v1"]}`)
			} else {
				fmt.Fprint(w, `{"name":"team/orders","tags":["v1","v2","v3","v4","v5","v6-test","v7","v8"]}`)
			}
		case "/v2/team/orders/manifests/v1":
			w.Header().Set("Docker-Content-Digest", pin)
			fmt.Fprint(w, manifest)
		case "/v2/team/orders/manifests/v2":
			w.Header().Set("Docker-Content-Digest", pin)
			fmt.Fprint(w, manifest+" ")
		case "/v2/team/orders/manifests/v3":
			http.Redirect(w, r, "/wrong", 302)
		case "/v2/team/orders/manifests/v4":
			fmt.Fprint(w, `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"`+pin+`"}]}`)
		case "/v2/team/orders/manifests/v5":
			fmt.Fprint(w, `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","artifactType":"test"}`)
		case "/v2/team/orders/manifests/v7":
			fmt.Fprint(w, strings.Replace(manifest, "sha256:01", "sha256:", 1))
		case "/v2/team/orders/manifests/v8":
			fmt.Fprint(w, `{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{}]}`)
		default:
			t.Errorf("unexpected registry request %s", r.URL)
		}
	})
	srv := httptest.NewServer(handler)
	defer srv.Close()
	source := Source{Target: v.Target{Namespace: "shop", App: "orders"}, Repository: strings.TrimPrefix(srv.URL, "http://") + "/team/orders", Interval: 5, PlainHTTP: true}
	c, err := newClient(source)
	if err != nil {
		t.Fatal(err)
	}
	data := &catalog{src: v.ArtifactSource{Repository: source.Repository, TagPattern: "v[0-9]+"}}
	status := c.poll(t.Context(), data)
	if status.Matched != 7 || status.Added != 2 || status.Rejected != 5 || data.pins["v1"] != pin || data.pins["v4"] == "" {
		t.Fatal(status, data.pins)
	}
	source.Username, source.Password = "ci", "example"
	if _, err = newClient(source); err == nil {
		t.Fatal("accepted credentials over plaintext")
	}
}

func TestRegistryTLSAndRecovery(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `{"name":"shop/app","tags":[]}`)
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	source := Source{Target: v.Target{Namespace: "shop", App: "app"}, Repository: strings.TrimPrefix(srv.URL, "https://") + "/shop/app", Interval: 15, CAFile: ca, BearerToken: "fixture"}
	c, err := newClient(source)
	if err != nil {
		t.Fatal(err)
	}
	defer c.http.CloseIdleConnections()
	data := &catalog{src: v.ArtifactSource{Repository: source.Repository, TagPattern: "v[0-9]+"}}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if s := c.poll(cancelled, data); s.Error == "" || data.pins != nil {
		t.Fatalf("cancelled poll published a result %+v", s)
	}
	if s := c.poll(t.Context(), data); s.Error != "" || data.pins == nil {
		t.Fatalf("could not recover after cancelled poll %+v", s)
	}
	data.src.Repository += "-other"
	if s := c.poll(t.Context(), data); s.Error != "SOURCE_UNAVAILABLE" {
		t.Fatalf("source binding changed %+v", s)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fixtureClient(t *testing.T, rt roundTripFunc) (*client, *catalog) {
	t.Helper()
	source := Source{Target: v.Target{Namespace: "shop", App: "app"}, Repository: "registry.test/shop/app", Interval: 5}
	c, err := newClient(source)
	if err != nil {
		t.Fatal(err)
	}
	c.http.Transport = rt
	return c, &catalog{src: v.ArtifactSource{Repository: source.Repository, TagPattern: "v[0-9]+"}}
}

func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestPollKeepsVerifiedProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var tags []string
		for i := range 48 {
			tags = append(tags, fmt.Sprintf("v%02d", i))
		}
		list, _ := json.Marshal(map[string]any{"name": "shop/app", "tags": tags})
		var active atomic.Int32
		c, data := fixtureClient(t, func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/tags/list") {
				return response(200, string(list)), nil
			}
			if active.Add(1) > 4 {
				t.Error("more than four concurrent manifest reads")
			}
			defer active.Add(-1)
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-time.After(6 * time.Second):
				return response(200, fixtureManifest), nil
			}
		})
		published := map[string]bool{}
		for range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			s := c.poll(ctx, data)
			cancel()
			if s.Error != "SYNC_TIMEOUT" || s.Matched != len(tags) || s.Rejected != 0 || s.Added == 0 || active.Load() != 0 {
				t.Fatalf("expected a partial scan with completed manifests, got %+v", s)
			}
			for tag := range data.pins {
				published[tag] = true
			}
		}
		if len(published) != len(tags) {
			t.Fatalf("later tags starved: published %d of %d", len(published), len(tags))
		}
	})
}

func TestPollRevalidatesVerifiedDigests(t *testing.T) {
	original := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(fixtureManifest)))
	changed := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(fixtureManifest+" ")))
	var reply *http.Response
	var sent string
	c, data := fixtureClient(t, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/tags/list") {
			return response(200, "{\"name\":\"shop/app\",\"tags\":[\"v1\"]}"), nil
		}
		sent = r.Header.Get("If-None-Match")
		return reply, nil
	})
	quote := func(pin string) string { return "\"" + pin + "\"" }
	for i, tc := range []struct {
		code                                  int
		body, etag, header, wantSent, wantPin string
	}{
		{200, fixtureManifest, quote(original), "", "", original},
		{304, "", quote(original), original, quote(original), original},
		{200, fixtureManifest + " ", quote(changed), changed, quote(original), changed},
		{304, "", quote(original), "", quote(changed), ""},
		{304, "", quote(original), original, "", ""},
		{200, fixtureManifest, "W/" + quote(original), "", "", original},
		{200, fixtureManifest, quote(original), "", "", original},
		{304, "", quote(original), changed, quote(original), ""},
		{200, fixtureManifest, quote(changed), changed, "", ""},
		{200, fixtureManifest, quote(original), "", "", original},
		{200, "", quote(original), original, quote(original), ""},
		{200, fixtureManifest, "", "", "", original},
	} {
		reply = response(tc.code, tc.body)
		if tc.etag != "" {
			reply.Header.Set("ETag", tc.etag)
		}
		if tc.header != "" {
			reply.Header.Set("Docker-Content-Digest", tc.header)
		}
		s := c.poll(t.Context(), data)
		if sent != tc.wantSent || data.pins["v1"] != tc.wantPin || (tc.wantPin == "") != (s.Rejected == 1) {
			t.Fatalf("step %d: sent %q, published %v, status %+v", i, sent, data.pins, s)
		}
	}
}

func TestPollerBoundsReadsAndStopsOnLeadershipLoss(t *testing.T) {
	const repo = "registry.test/shop/app"
	var sources []Source
	for _, app := range []string{"a", "b", "c", "d", "e"} {
		sources = append(sources, Source{Target: v.Target{Namespace: "shop", App: app}, Repository: repo, Interval: 5})
	}
	cfg, _ := json.Marshal(map[string]any{"sources": sources})
	path := filepath.Join(t.TempDir(), "sources.json")
	if err := os.WriteFile(path, cfg, 0600); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		p, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		var active, manifests atomic.Int32
		for _, c := range p.clients {
			c.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if active.Add(1) > 4 {
					t.Error("registry request limit exceeded across targets")
				}
				defer active.Add(-1)
				if strings.HasSuffix(r.URL.Path, "/tags/list") {
					return response(200, "{\"name\":\"shop/app\",\"tags\":[\"v1\",\"v2\",\"v3\",\"v4\",\"v5\",\"v6\"]}"), nil
				}
				if manifests.Add(1) == 1 {
					return response(200, fixtureManifest), nil
				}
				<-r.Context().Done()
				return nil, r.Context().Err()
			})
		}
		data := &catalog{src: v.ArtifactSource{Repository: repo, TagPattern: "v[0-9]+"}}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			p.Run(ctx, data, nil)
			close(done)
		}()
		synctest.Wait()
		if active.Load() != 4 || manifests.Load() != 5 {
			t.Errorf("expected one successful and four blocked reads, got %d active out of %d", active.Load(), manifests.Load())
		}
		cancel()
		<-done
		if data.pins != nil || active.Load() != 0 {
			t.Errorf("published pins or leaked work after cancellation: %v, %d active", data.pins, active.Load())
		}
	})
}

func TestLargeTagListAdvancesBoundedBatches(t *testing.T) {
	tags := make([]string, 20*maxManifestBatch+7)
	for i := range tags {
		tags[i] = fmt.Sprintf("v%05d", i)
	}
	list, _ := json.Marshal(map[string]any{"name": "shop/app", "tags": tags})
	c, data := fixtureClient(t, func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/tags/list") {
			return response(200, string(list)), nil
		}
		return response(200, fixtureManifest), nil
	})
	seen := map[string]bool{}
	for i := range 21 {
		s := c.poll(t.Context(), data)
		if s.Error != "" || s.Matched != len(tags) || s.More != (i < 20) || s.Scanned > maxManifestBatch {
			t.Fatal(s)
		}
		for name := range data.pins {
			seen[name] = true
		}
	}
	if len(seen) != len(tags) {
		t.Fatalf("last tags starved: %d/%d", len(seen), len(tags))
	}
}

func TestPagedRegistryContinuesAcrossScanBoundary(t *testing.T) {
	c, data := fixtureClient(t, func(r *http.Request) (*http.Response, error) {
		if !strings.HasSuffix(r.URL.Path, "/tags/list") {
			return response(200, fixtureManifest), nil
		}
		page := 0
		if last := r.URL.Query().Get("last"); last != "" {
			if _, err := fmt.Sscanf(last, "next-%d", &page); err != nil {
				return nil, err
			}
		}
		res := response(200, fmt.Sprintf(`{"name":"shop/app","tags":["v%d","v%d"]}`, page, page))
		if page < 52 {
			res.Header.Set("Link", fmt.Sprintf(`</tags/list?last=next-%d>; rel="next"`, page+1))
		}
		return res, nil
	})
	first := c.poll(t.Context(), data)
	if !first.More || first.Error != "" || first.Matched != 50 || first.Scanned != 50 || data.pins["v49"] == "" {
		t.Fatal(first)
	}
	last := c.poll(t.Context(), data)
	if last.More || last.Error != "" || last.Matched != 3 || last.Scanned != 3 || data.pins["v52"] == "" {
		t.Fatal(last)
	}
	fresh := c.poll(t.Context(), data)
	if !fresh.More || data.pins["v0"] == "" {
		t.Fatal("failed to restart from first page", fresh)
	}
}
