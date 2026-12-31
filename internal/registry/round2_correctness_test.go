package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

func TestRound2YAMLRejectsAliasesAndDuplicateStringifiedKeys(t *testing.T) {
	// 1. Billion-laughs style YAML alias bomb must be rejected before expansion.
	bomb := `
apiVersion: v1
kind: ConfigMap
metadata:
  name: bomb
  namespace: shop
data:
  a: &a ["x","x","x","x","x","x","x","x","x","x"]
  b: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a,*a]
  c: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b,*b]
  d: &d [*c,*c,*c,*c,*c,*c,*c,*c,*c,*c]
  e: &e [*d,*d,*d,*d,*d,*d,*d,*d,*d,*d]
`
	_, err := ParseBundleManifests([]byte(bomb))
	assertErrCode(t, err, "BUNDLE_INVALID")

	// 2. Duplicate non-string vs string keys (1: vs "1": and true: vs "true":) must fail closed.
	for _, dup := range []string{
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: dup-int\n  namespace: shop\ndata:\n  1: a\n  \"1\": b\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: dup-bool\n  namespace: shop\ndata:\n  true: a\n  \"true\": b\n",
	} {
		_, err := ParseBundleManifests([]byte(dup))
		assertErrCode(t, err, "BUNDLE_INVALID")
	}

	// 3. Unquoted YAML timestamps stay verbatim and !!binary decodes cleanly.
	tsBin := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: ts-bin\n  namespace: shop\ndata:\n  releaseDate: 2026-01-01\n  bin: !!binary aGVsbG8=\n"
	objs, err := ParseBundleManifests([]byte(tsBin))
	if err != nil || len(objs) != 1 {
		t.Fatalf("ParseBundleManifests failed for timestamp/binary: err=%v len=%d", err, len(objs))
	}
	dataMap, _ := objs[0].Object.Object["data"].(map[string]any)
	if dataMap["releaseDate"] != "2026-01-01" {
		t.Fatalf("unquoted YAML timestamp mutated: got %v, want 2026-01-01", dataMap["releaseDate"])
	}
	if dataMap["bin"] != "aGVsbG8=" {
		t.Fatalf("!!binary unexpected value: got %v, want aGVsbG8=", dataMap["bin"])
	}
}

func TestRound2DockerTarGzipMediaAndLargeBundleBlob(t *testing.T) {
	rawTar := makeTar(t, []struct {
		name     string
		body     string
		typeflag byte
		linkname string
	}{
		{name: "cm.yaml", body: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: demo\n  namespace: shop\ndata:\n  k: v\n"},
	})
	tgz := makeGzip(t, rawTar)
	for _, media := range []string{
		"application/vnd.docker.image.rootfs.diff.tar.gzip",
		"application/x-tar.gz",
	} {
		docs, err := ExtractBundleLayer(media, tgz, MaxBundleDecodedBytes)
		if err != nil || len(docs) != 1 {
			t.Fatalf("ExtractBundleLayer(%q) failed: len=%d err=%v", media, len(docs), err)
		}
		objs, err := ParseBundleManifests(docs[0])
		if err != nil || len(objs) != 1 || objs[0].Name != "demo" {
			t.Fatalf("ParseBundleManifests failed for %q: objs=%+v err=%v", media, objs, err)
		}
	}

	// Verify fetchBundle supports a >2 MiB (3 MiB) YAML blob up to MaxBundleDecodedBytes (4 MiB)
	// and rejects >4 MiB with 422 BUNDLE_TOO_LARGE.
	makeBundleYAML := func(count int, valBytes int) []byte {
		var b strings.Builder
		pad := strings.Repeat("a", valBytes)
		for i := range count {
			fmt.Fprintf(&b, "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm-%02d\n  namespace: shop\ndata:\n  payload: %s\n", i, pad)
		}
		return []byte(b.String())
	}
	blob3M := makeBundleYAML(20, 150<<10) // ~3 MiB total, each manifest ~150 KiB (<256 KiB)
	blob3MDig := sha256Pin(blob3M)
	blob5M := makeBundleYAML(30, 180<<10) // >5 MiB (>4 MiB MaxBundleDecodedBytes)
	blob5MDig := sha256Pin(blob5M)

	makeManifest := func(blobDig string, size int) ([]byte, string) {
		raw, _ := json.Marshal(map[string]any{
			"schemaVersion": 2,
			"mediaType":     ociManifest,
			"artifactType":  "application/vnd.agentcd.bundle.v1+yaml",
			"layers": []map[string]any{{
				"mediaType": "application/yaml",
				"digest":    blobDig,
				"size":      size,
			}},
		})
		return raw, sha256Pin(raw)
	}
	man3M, man3MDig := makeManifest(blob3MDig, len(blob3M))
	man5M, man5MDig := makeManifest(blob5MDig, len(blob5M))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/team/infra/manifests/" + man3MDig:
			w.Header().Set("Content-Type", ociManifest)
			w.Header().Set("Docker-Content-Digest", man3MDig)
			_, _ = w.Write(man3M)
		case "/v2/team/infra/blobs/" + blob3MDig:
			w.Header().Set("Docker-Content-Digest", blob3MDig)
			_, _ = w.Write(blob3M)
		case "/v2/team/infra/manifests/" + man5MDig:
			w.Header().Set("Content-Type", ociManifest)
			w.Header().Set("Docker-Content-Digest", man5MDig)
			_, _ = w.Write(man5M)
		case "/v2/team/infra/blobs/" + blob5MDig:
			w.Header().Set("Docker-Content-Digest", blob5MDig)
			_, _ = w.Write(blob5M)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	host := strings.Replace(u.Host, "127.0.0.1", "localhost", 1)
	src := Source{
		Target: v.Target{Namespace: "shop", App: "infra"}, Repository: host + "/team/infra",
		VerifyOnly: true, PlainHTTP: true,
	}
	poller, err := NewPoller([]Source{src})
	if err != nil {
		t.Fatal(err)
	}
	b, err := poller.FetchBundle(t.Context(), v.Target{Namespace: "shop", App: "infra"}, host+"/team/infra@"+man3MDig)
	if err != nil || len(b.Objects) != 20 {
		t.Fatalf("FetchBundle 3 MiB blob failed: err=%v count=%d", err, func() int {
			if b == nil {
				return 0
			}
			return len(b.Objects)
		}())
	}
	_, err = poller.FetchBundle(t.Context(), v.Target{Namespace: "shop", App: "infra"}, host+"/team/infra@"+man5MDig)
	assertErrCode(t, err, "BUNDLE_TOO_LARGE")
}

func TestRound2ExchangeTokenCancelSafetyAndScopeIsolation(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		scope := r.URL.Query().Get("scope")
		if scope == "repository:org/app:pull" {
			started <- struct{}{}
			<-release
			_ = json.NewEncoder(w).Encode(map[string]any{"token": "scoped-tok", "expires_in": 120})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"token": "unscoped-tok", "expires_in": 120})
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	cl := &client{
		registryHost: u.Hostname(),
		registryPort: u.Port(),
		name:         "org/app",
		source:       Source{Repository: u.Host + "/org/app", PlainHTTP: true},
		http:         &http.Client{Timeout: 5 * time.Second},
		tokens:       map[string]cachedToken{},
		inflight:     map[string]*tokenCall{},
		now:          time.Now,
	}

	// 1. Unscoped token MUST NOT collide with scoped token in cache!
	unscoped, err := cl.exchangeToken(t.Context(), srv.URL+"/token", "reg", "", "")
	if err != nil || unscoped != "unscoped-tok" {
		t.Fatalf("unscoped exchange failed: tok=%q err=%v", unscoped, err)
	}

	// 2. Caller 1 initiates scoped exchange and cancels its ctx while caller 2 joins;
	// caller 2 MUST still receive "scoped-tok" cleanly without context-cancel poisoning!
	ctx1, cancel1 := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	var tok2 string
	var err1, err2 error
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err1 = cl.exchangeToken(ctx1, srv.URL+"/token", "reg", "repository:org/app:pull", "")
	}()
	<-started
	go func() {
		defer wg.Done()
		tok2, err2 = cl.exchangeToken(t.Context(), srv.URL+"/token", "reg", "repository:org/app:pull", "")
	}()
	time.Sleep(25 * time.Millisecond)
	cancel1()
	time.Sleep(25 * time.Millisecond)
	close(release)
	wg.Wait()

	if err1 == nil {
		t.Fatal("expected cancelled caller 1 to receive context.Canceled")
	}
	if err2 != nil || tok2 != "scoped-tok" {
		t.Fatalf("caller 2 poisoned by caller 1 cancellation: tok=%q err=%v", tok2, err2)
	}

	// 3. Revoked scope-less token must be evicted from defaultScopeKey immediately on refresh.
	cl2 := &client{
		registryHost: u.Hostname(),
		registryPort: u.Port(),
		name:         "org/app",
		source:       Source{Repository: u.Host + "/org/app", PlainHTTP: true},
		http:         &http.Client{Timeout: 5 * time.Second},
		tokens:       map[string]cachedToken{},
		inflight:     map[string]*tokenCall{},
		now:          time.Now,
	}
	var seq atomic.Int32
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := seq.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"token": fmt.Sprintf("tok-%d", n), "expires_in": 300})
	}))
	defer srv2.Close()
	u2, _ := url.Parse(srv2.URL)
	cl2.registryHost, cl2.registryPort = u2.Hostname(), u2.Port()
	t1, err := cl2.exchangeToken(t.Context(), srv2.URL+"/token", "reg", "", "")
	if err != nil || t1 != "tok-1" || cl2.cachedBearerToken() != "tok-1" {
		t.Fatalf("initial unscoped exchange failed: tok=%q cached=%q err=%v", t1, cl2.cachedBearerToken(), err)
	}
	t2, err := cl2.exchangeToken(t.Context(), srv2.URL+"/token", "reg", "", "tok-1")
	if err != nil || t2 != "tok-2" || cl2.cachedBearerToken() != "tok-2" {
		t.Fatalf("revoked unscoped token stuck in defaultScopeKey: tok=%q cached=%q err=%v", t2, cl2.cachedBearerToken(), err)
	}
}
