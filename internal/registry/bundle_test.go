package registry

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	v "agentcd/api/v1alpha1"
)

func sha256Pin(data []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}

func makeTar(t *testing.T, entries []struct {
	name     string
	body     string
	typeflag byte
	linkname string
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Mode:     0644,
			Size:     int64(len(e.body)),
			Typeflag: tf,
			Linkname: e.linkname,
		}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if tf == tar.TypeReg && len(e.body) > 0 {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func makeGzip(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func assertErrCode(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s, got nil", want)
	}
	var verr *v.Error
	if !errors.As(err, &verr) || verr.Code != want {
		t.Fatalf("expected error code %s, got %v", want, err)
	}
}

func TestParseBundleManifestsDeterministicOrderAndValidation(t *testing.T) {
	yamlA := `
# comment-only preamble
---
apiVersion: batch/v1
kind: CronJob
metadata:
  name: nightly-vacuum
  namespace: shop
spec:
  schedule: "0 2 * * *"
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: system:shop-reader
  namespace: shop
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: shop-reader
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: app-env
  namespace: shop
data:
  MODE: prod
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: shop-reader
  namespace: shop
rules: []
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: shop-sa
  namespace: shop
---
apiVersion: v1
kind: Namespace
metadata:
  name: shop
---
# empty trailing doc
...
`
	// Reverse document order must yield byte-for-byte identical order and digests.
	yamlB := `
apiVersion: v1
kind: Namespace
metadata:
  name: shop
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: shop-sa
  namespace: shop
---
apiVersion: v1
kind: List
items:
  - apiVersion: v1
    kind: ConfigMap
    metadata:
      namespace: shop
      name: app-env
    data:
      MODE: prod
  - apiVersion: rbac.authorization.k8s.io/v1
    kind: Role
    metadata:
      name: shop-reader
      namespace: shop
    rules: []
  - apiVersion: rbac.authorization.k8s.io/v1
    kind: RoleBinding
    metadata:
      name: system:shop-reader
      namespace: shop
    roleRef:
      apiGroup: rbac.authorization.k8s.io
      kind: Role
      name: shop-reader
  - apiVersion: batch/v1
    kind: CronJob
    metadata:
      name: nightly-vacuum
      namespace: shop
    spec:
      schedule: "0 2 * * *"
`
	objsA, err := ParseBundleManifests([]byte(yamlA))
	if err != nil {
		t.Fatalf("ParseBundleManifests(A) failed: %v", err)
	}
	objsB, err := ParseBundleManifests([]byte(yamlB))
	if err != nil {
		t.Fatalf("ParseBundleManifests(B) failed: %v", err)
	}
	wantKinds := []string{"Namespace", "ServiceAccount", "Role", "RoleBinding", "ConfigMap", "CronJob"}
	if len(objsA) != len(wantKinds) || len(objsB) != len(wantKinds) {
		t.Fatalf("got lens %d and %d, want %d", len(objsA), len(objsB), len(wantKinds))
	}
	for i := range wantKinds {
		if objsA[i].Kind != wantKinds[i] {
			t.Fatalf("index %d: got kind %s, want %s", i, objsA[i].Kind, wantKinds[i])
		}
		if objsA[i].Key() != objsB[i].Key() || objsA[i].Digest != objsB[i].Digest {
			t.Fatalf("nondeterministic output at %d: %+v vs %+v", i, objsA[i], objsB[i])
		}
		if !strings.HasPrefix(objsA[i].Digest, "sha256:") || len(objsA[i].Digest) != 71 {
			t.Fatalf("invalid object digest: %q", objsA[i].Digest)
		}
	}
}

func TestParseBundleManifestsBoundsAndRejections(t *testing.T) {
	// Exactly 64 manifests succeeds.
	var sb strings.Builder
	for i := range MaxBundleManifests {
		fmt.Fprintf(&sb, "---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm-%02d\n  namespace: shop\ndata:\n  k: v%d\n", i, i)
	}
	objs, err := ParseBundleManifests([]byte(sb.String()))
	if err != nil || len(objs) != MaxBundleManifests {
		t.Fatalf("expected 64 manifests to pass, got len=%d err=%v", len(objs), err)
	}

	// 65 manifests fails with BUNDLE_TOO_LARGE.
	sb.WriteString("---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm-64\n  namespace: shop\n")
	_, err = ParseBundleManifests([]byte(sb.String()))
	assertErrCode(t, err, "BUNDLE_TOO_LARGE")

	for _, tc := range []struct {
		name string
		raw  string
		code string
	}{
		{"empty", "\n# only comments\n---\n", "BUNDLE_EMPTY"},
		{"duplicate-object", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: shop\n---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: shop\n", "DUPLICATE_MANIFEST"},
		{"duplicate-yaml-key", "apiVersion: v1\nkind: ConfigMap\nkind: Secret\nmetadata:\n  name: a\n", "BUNDLE_INVALID"},
		{"missing-metadata", "apiVersion: v1\nkind: ConfigMap\n", "BUNDLE_INVALID"},
		{"bad-name", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: BAD_NAME\n", "BUNDLE_INVALID"},
		{"colon-in-non-rbac", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: system:cm\n", "BUNDLE_INVALID"},
		{"bad-namespace", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n  namespace: ../kube-system\n", "BUNDLE_INVALID"},
		{"bad-apiversion", "apiVersion: ../v1\nkind: ConfigMap\nmetadata:\n  name: a\n", "BUNDLE_INVALID"},
		{"bad-kind", "apiVersion: v1\nkind: configMap\nmetadata:\n  name: a\n", "BUNDLE_INVALID"},
		{"scalar-doc", "just-a-string", "BUNDLE_INVALID"},
		{"nested-list", "apiVersion: v1\nkind: List\nitems:\n  - apiVersion: v1\n    kind: List\n    items: []\n", "BUNDLE_INVALID"},
		{"empty-list", "apiVersion: v1\nkind: List\nitems: []\n", "BUNDLE_INVALID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseBundleManifests([]byte(tc.raw))
			assertErrCode(t, err, tc.code)
		})
	}
}

func TestExtractBundleLayerSecurityAndDeterminism(t *testing.T) {
	cm1 := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm-b\n  namespace: shop\n"
	cm2 := "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: sa-a\n  namespace: shop\n"

	// Tar+gzip with non-manifest files ignored and deterministic path sorting.
	tarRaw := makeTar(t, []struct {
		name, body string
		typeflag   byte
		linkname   string
	}{
		{name: "manifests/02-cm.yaml", body: cm1},
		{name: "README.md", body: "ignore me"},
		{name: "manifests/.hidden.yaml", body: "not: valid: ["},
		{name: "manifests/01-sa.yaml", body: cm2},
	})
	tgz := makeGzip(t, tarRaw)
	docs, err := ExtractBundleLayer("application/vnd.oci.image.layer.v1.tar+gzip", tgz, MaxBundleDecodedBytes)
	if err != nil || len(docs) != 2 {
		t.Fatalf("tar+gzip extraction failed: len=%d err=%v", len(docs), err)
	}
	if !strings.Contains(string(docs[0]), "sa-a") || !strings.Contains(string(docs[1]), "cm-b") {
		t.Fatalf("tar entries not sorted by path: %q then %q", docs[0], docs[1])
	}

	// Generic application/gzip wrapping tar must also unpack cleanly.
	docsGeneric, err := ExtractBundleLayer("application/gzip", tgz, MaxBundleDecodedBytes)
	if err != nil || len(docsGeneric) != 2 {
		t.Fatalf("generic gzip tar detection failed: len=%d err=%v", len(docsGeneric), err)
	}

	// Plain gzipped YAML.
	gzYAML := makeGzip(t, []byte(cm1))
	docsGZ, err := ExtractBundleLayer("application/yaml+gzip", gzYAML, MaxBundleDecodedBytes)
	if err != nil || len(docsGZ) != 1 || string(docsGZ[0]) != cm1 {
		t.Fatalf("yaml+gzip failed: docs=%v err=%v", docsGZ, err)
	}

	// Gzip bomb exceeds budget and fails with BUNDLE_TOO_LARGE.
	bomb := makeGzip(t, bytes.Repeat([]byte("a"), 128<<10))
	_, err = ExtractBundleLayer("application/yaml+gzip", bomb, 4096)
	assertErrCode(t, err, "BUNDLE_TOO_LARGE")

	// Tar traversal, absolute path, symlink, hardlink, duplicate path must fail closed.
	for _, tc := range []struct {
		name  string
		entry struct {
			name, body string
			typeflag   byte
			linkname   string
		}
	}{
		{"dotdot", struct {
			name, body string
			typeflag   byte
			linkname   string
		}{name: "../escape.yaml", body: cm1}},
		{"mid-dotdot", struct {
			name, body string
			typeflag   byte
			linkname   string
		}{name: "a/../../escape.yaml", body: cm1}},
		{"absolute", struct {
			name, body string
			typeflag   byte
			linkname   string
		}{name: "/etc/evil.yaml", body: cm1}},
		{"symlink", struct {
			name, body string
			typeflag   byte
			linkname   string
		}{name: "link.yaml", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
		{"hardlink", struct {
			name, body string
			typeflag   byte
			linkname   string
		}{name: "hlink.yaml", typeflag: tar.TypeLink, linkname: "manifests/01-sa.yaml"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badTar := makeTar(t, []struct {
				name, body string
				typeflag   byte
				linkname   string
			}{tc.entry})
			_, err := ExtractBundleLayer("application/vnd.oci.image.layer.v1.tar", badTar, MaxBundleDecodedBytes)
			assertErrCode(t, err, "BUNDLE_INVALID")
		})
	}

	// Unsupported mediaType rejected.
	_, err = ExtractBundleLayer("application/vnd.oci.image.layer.v1.tar+zstd", []byte("zstd"), MaxBundleDecodedBytes)
	assertErrCode(t, err, "BUNDLE_INVALID")
}

func TestFetchAndVerifyBundleWithAuthRedirectAndIntegrity(t *testing.T) {
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "infra"}

	layer1 := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: shop-cfg\n  namespace: shop\ndata:\n  env: prod\n")
	layer1Digest := sha256Pin(layer1)

	tarLayer := makeGzip(t, makeTar(t, []struct {
		name, body string
		typeflag   byte
		linkname   string
	}{
		{name: "01-pdb.yaml", body: "apiVersion: policy/v1\nkind: PodDisruptionBudget\nmetadata:\n  name: shop-pdb\n  namespace: shop\nspec:\n  minAvailable: 1\n"},
		{name: "00-sa.yaml", body: "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: shop-sa\n  namespace: shop\n"},
	}))
	layer2Digest := sha256Pin(tarLayer)

	ociBundleManifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     ociManifest,
		"artifactType":  "application/vnd.agentcd.manifest-bundle.v1",
		"config": map[string]any{
			"mediaType": "application/vnd.oci.empty.v1+json",
			"digest":    sha256Pin([]byte("{}")),
		},
		"layers": []map[string]any{
			{"mediaType": "application/vnd.agentcd.manifest.v1+yaml", "digest": layer1Digest},
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": layer2Digest},
		},
	})
	manifestDigest := sha256Pin(ociBundleManifest)

	var tokenHits atomic.Int32
	var storageHits atomic.Int32
	var storageAuth atomic.Value
	storageAuth.Store("")
	var corruptBlob atomic.Bool
	var corruptManifest atomic.Bool

	authSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" || r.URL.Query().Get("scope") != "repository:platform/shop-infra:pull" {
			http.Error(w, "bad token req", 400)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || u != "bundle-ci" || p != "top-secret" {
			http.Error(w, "unauthorized", 401)
			return
		}
		tokenHits.Add(1)
		fmt.Fprint(w, `{"token":"bundle-tok-1","expires_in":300}`)
	}))
	defer authSrv.Close()

	storageSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		storageHits.Add(1)
		if a := r.Header.Get("Authorization"); a != "" {
			storageAuth.Store(a)
		}
		switch r.URL.Path {
		case "/signed/layer2":
			if corruptBlob.Load() {
				_, _ = w.Write(append(slices.Clone(tarLayer), 0x00))
				return
			}
			_, _ = w.Write(tarLayer)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer storageSrv.Close()

	regSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer bundle-tok-1" {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="reg.test",scope="repository:platform/shop-infra:pull"`, authSrv.URL))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v2/platform/shop-infra/manifests/" + manifestDigest:
			w.Header().Set("Content-Type", ociManifest)
			w.Header().Set("Docker-Content-Digest", manifestDigest)
			if corruptManifest.Load() {
				_, _ = w.Write(append(slices.Clone(ociBundleManifest), ' '))
				return
			}
			_, _ = w.Write(ociBundleManifest)
		case "/v2/platform/shop-infra/blobs/" + layer1Digest:
			w.Header().Set("Docker-Content-Digest", layer1Digest)
			_, _ = w.Write(layer1)
		case "/v2/platform/shop-infra/blobs/" + layer2Digest:
			http.Redirect(w, r, storageSrv.URL+"/signed/layer2", http.StatusTemporaryRedirect)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer regSrv.Close()

	ca := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := slices.Concat(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: regSrv.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authSrv.Certificate().Raw}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: storageSrv.Certificate().Raw}),
	)
	if err := os.WriteFile(ca, pemBytes, 0600); err != nil {
		t.Fatal(err)
	}

	repo := strings.TrimPrefix(regSrv.URL, "https://") + "/platform/shop-infra"
	ref := repo + "@" + manifestDigest

	// 1. Without RedirectHosts, redirected layer2 fails closed and storageSrv is never hit.
	noRedirPoller, err := NewPoller([]Source{{
		Target: target, Repository: repo, VerifyOnly: true, CAFile: ca,
		Username: "bundle-ci", Password: "top-secret", AuthHosts: []string{"127.0.0.1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	noRedirPoller.clients[0].allowLoopback = true
	if code := noRedirPoller.VerifyBundle(ctx, target, ref); code != "BLOB_UNAVAILABLE" || storageHits.Load() != 0 {
		t.Fatalf("expected BLOB_UNAVAILABLE with 0 storage hits without RedirectHosts, got code=%s hits=%d", code, storageHits.Load())
	}

	// 2. With AuthHosts + RedirectHosts, FetchBundle verifies manifest & blobs, strips Authorization on redirect, and returns sorted objects.
	p, err := NewPoller([]Source{{
		Target: target, Repository: repo, VerifyOnly: true, CAFile: ca,
		Username: "bundle-ci", Password: "top-secret",
		AuthHosts: []string{"127.0.0.1"}, RedirectHosts: []string{"127.0.0.1"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p.clients[0].allowLoopback = true

	bundle, err := p.FetchBundle(ctx, target, ref)
	if err != nil {
		t.Fatalf("FetchBundle failed: %v", err)
	}
	if bundle.Digest != manifestDigest || bundle.ArtifactType != "application/vnd.agentcd.manifest-bundle.v1" || len(bundle.LayerDigests) != 2 {
		t.Fatalf("unexpected bundle metadata: %+v", bundle)
	}
	gotKinds := []string{bundle.Objects[0].Kind, bundle.Objects[1].Kind, bundle.Objects[2].Kind}
	wantKinds := []string{"ServiceAccount", "ConfigMap", "PodDisruptionBudget"}
	if !slices.Equal(gotKinds, wantKinds) {
		t.Fatalf("got kinds %v, want %v", gotKinds, wantKinds)
	}
	if got := storageAuth.Load().(string); got != "" {
		t.Fatalf("Authorization header leaked to redirected storage host: %q", got)
	}
	if code := p.VerifyBundle(ctx, target, ref); code != "" {
		t.Fatalf("VerifyBundle expected empty code on valid bundle, got %s", code)
	}

	// 3. Corrupted redirected blob fails SHA-256 verification.
	corruptBlob.Store(true)
	if code := p.VerifyBundle(ctx, target, ref); code != "BLOB_MISMATCH" {
		t.Fatalf("expected BLOB_MISMATCH on corrupted blob, got %s", code)
	}
	corruptBlob.Store(false)

	// 4. Corrupted manifest fails SHA-256 verification.
	corruptManifest.Store(true)
	if code := p.VerifyBundle(ctx, target, ref); code != "MANIFEST_MISMATCH" {
		t.Fatalf("expected MANIFEST_MISMATCH on corrupted manifest, got %s", code)
	}
	corruptManifest.Store(false)

	// 5. Unpinned tag & unconfigured target fail closed.
	if code := p.VerifyBundle(ctx, target, repo+":v1.0.0"); code != "BUNDLE_NOT_PINNED" {
		t.Fatalf("expected BUNDLE_NOT_PINNED, got %s", code)
	}
	if code := p.VerifyBundle(ctx, v.Target{Namespace: "shop", App: "other"}, ref); code != "REGISTRY_NOT_CONFIGURED" {
		t.Fatalf("expected REGISTRY_NOT_CONFIGURED, got %s", code)
	}
	var nilPoller *Poller
	if code := nilPoller.VerifyBundle(ctx, target, ref); code != "REGISTRY_NOT_CONFIGURED" {
		t.Fatalf("expected REGISTRY_NOT_CONFIGURED on nil poller, got %s", code)
	}
}

func TestFetchBundleBlocksSSRFRedirectAndCrossLayerViolations(t *testing.T) {
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "infra"}

	cmA := []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: dup\n  namespace: shop\n")
	cmADigest := sha256Pin(cmA)

	// 1. SSRF redirect to IMDS must be blocked even when hostname is in RedirectHosts.
	ssrfManifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     ociManifest,
		"layers":        []map[string]any{{"mediaType": "application/yaml", "digest": cmADigest}},
	})
	ssrfPin := sha256Pin(ssrfManifest)

	// 2. Cross-layer duplicate manifest must fail with DUPLICATE_MANIFEST.
	dupManifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     ociManifest,
		"layers": []map[string]any{
			{"mediaType": "application/yaml", "digest": cmADigest},
			{"mediaType": "application/yaml", "digest": cmADigest},
		},
	})
	dupPin := sha256Pin(dupManifest)

	var ssrfMode atomic.Bool
	regSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/platform/shop-infra/manifests/" + ssrfPin:
			w.Header().Set("Content-Type", ociManifest)
			_, _ = w.Write(ssrfManifest)
		case "/v2/platform/shop-infra/manifests/" + dupPin:
			w.Header().Set("Content-Type", ociManifest)
			_, _ = w.Write(dupManifest)
		case "/v2/platform/shop-infra/blobs/" + cmADigest:
			if ssrfMode.Load() {
				http.Redirect(w, r, "https://storage.example.com/blob", http.StatusFound)
				return
			}
			_, _ = w.Write(cmA)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer regSrv.Close()

	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: regSrv.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	repo := strings.TrimPrefix(regSrv.URL, "https://") + "/platform/shop-infra"
	p, err := NewPoller([]Source{{
		Target: target, Repository: repo, VerifyOnly: true, CAFile: ca,
		RedirectHosts: []string{"storage.example.com"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p.clients[0].resolver = staticResolver{
		"storage.example.com": {{IP: net.ParseIP("169.254.169.254")}},
	}

	ssrfMode.Store(true)
	if code := p.VerifyBundle(ctx, target, repo+"@"+ssrfPin); code != "BLOB_UNAVAILABLE" {
		t.Fatalf("expected SSRF blob redirect to fail with BLOB_UNAVAILABLE, got %s", code)
	}

	ssrfMode.Store(false)
	if code := p.VerifyBundle(ctx, target, repo+"@"+dupPin); code != "DUPLICATE_MANIFEST" {
		t.Fatalf("expected cross-layer duplicate to fail with DUPLICATE_MANIFEST, got %s", code)
	}
}

func TestFetchBundleFailsFastWhenDecodedBudgetExhausted(t *testing.T) {
	ctx := t.Context()
	target := v.Target{Namespace: "shop", App: "infra"}

	// Layer 1 decompresses to exactly MaxBundleDecodedBytes (4 MiB), leaving remaining == 0.
	// Layer 2 must NEVER be fetched or decompressed — FetchBundle must fail fast with BUNDLE_TOO_LARGE.
	header := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: big\n  namespace: shop\n# "
	padLen := MaxBundleDecodedBytes - len(header)
	layer1Raw := append([]byte(header), bytes.Repeat([]byte("x"), padLen)...)
	if len(layer1Raw) != MaxBundleDecodedBytes {
		t.Fatalf("unexpected layer1Raw len %d", len(layer1Raw))
	}
	layer1GZ := makeGzip(t, layer1Raw)
	layer1Digest := sha256Pin(layer1GZ)

	layer2Bomb := makeGzip(t, bytes.Repeat([]byte("z"), MaxBundleDecodedBytes))
	layer2Digest := sha256Pin(layer2Bomb)

	manifestBytes, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     ociManifest,
		"layers": []map[string]any{
			{"mediaType": "application/yaml+gzip", "digest": layer1Digest},
			{"mediaType": "application/yaml+gzip", "digest": layer2Digest},
		},
	})
	manifestPin := sha256Pin(manifestBytes)

	var layer2Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/platform/shop-infra/manifests/" + manifestPin:
			w.Header().Set("Content-Type", ociManifest)
			_, _ = w.Write(manifestBytes)
		case "/v2/platform/shop-infra/blobs/" + layer1Digest:
			_, _ = w.Write(layer1GZ)
		case "/v2/platform/shop-infra/blobs/" + layer2Digest:
			layer2Hits.Add(1)
			_, _ = w.Write(layer2Bomb)
		default:
			http.Error(w, "not found", 404)
		}
	}))
	defer srv.Close()

	repo := strings.TrimPrefix(srv.URL, "http://") + "/platform/shop-infra"
	p, err := NewPoller([]Source{{Target: target, Repository: repo, VerifyOnly: true, PlainHTTP: true}})
	if err != nil {
		t.Fatal(err)
	}
	if code := p.VerifyBundle(ctx, target, repo+"@"+manifestPin); code != "BUNDLE_TOO_LARGE" {
		t.Fatalf("expected BUNDLE_TOO_LARGE when budget hits 0, got %s", code)
	}
	if hits := layer2Hits.Load(); hits != 0 {
		t.Fatalf("expected fail-fast with 0 fetches on layer 2, got %d", hits)
	}
}

func TestParseBundleDocEndSplitAndPermutationDeterminism(t *testing.T) {
	// Documents separated only by "..." without "---" must both be parsed (never silently dropped).
	raw := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: first\n  namespace: shop\n...\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: second\n  namespace: shop\n...\n"
	objs, err := ParseBundleManifests([]byte(raw))
	if err != nil || len(objs) != 2 || objs[0].Name != "first" || objs[1].Name != "second" {
		t.Fatalf("expected both docs across '...' marker, got objs=%+v err=%v", objs, err)
	}

	// Property: 50 random permutations of 12 manifests must always yield identical keys & digests.
	docs := []string{
		"apiVersion: v1\nkind: Namespace\nmetadata:\n  name: shop\n",
		"apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: app\n  namespace: shop\n",
		"apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: app-role\n  namespace: shop\n",
		"apiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata:\n  name: app-rb\n  namespace: shop\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg-a\n  namespace: shop\n",
		"apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg-b\n  namespace: shop\n",
		"apiVersion: policy/v1\nkind: PodDisruptionBudget\nmetadata:\n  name: pdb\n  namespace: shop\n",
		"apiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata:\n  name: np\n  namespace: shop\n",
		"apiVersion: autoscaling/v2\nkind: HorizontalPodAutoscaler\nmetadata:\n  name: hpa\n  namespace: shop\n",
		"apiVersion: batch/v1\nkind: CronJob\nmetadata:\n  name: job-a\n  namespace: shop\n",
		"apiVersion: external-secrets.io/v1beta1\nkind: ExternalSecret\nmetadata:\n  name: ext\n  namespace: shop\n",
		"apiVersion: v1\nkind: Service\nmetadata:\n  name: svc\n  namespace: shop\n",
	}
	base, err := ParseBundleManifests([]byte(strings.Join(docs, "\n---\n")))
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(0x12345678, 0x9abcdef0))
	for i := range 50 {
		perm := slices.Clone(docs)
		rng.Shuffle(len(perm), func(a, b int) { perm[a], perm[b] = perm[b], perm[a] })
		got, err := ParseBundleManifests([]byte(strings.Join(perm, "\n---\n")))
		if err != nil || len(got) != len(base) {
			t.Fatalf("perm %d failed: len=%d err=%v", i, len(got), err)
		}
		for j := range base {
			if got[j].Key() != base[j].Key() || got[j].Digest != base[j].Digest {
				t.Fatalf("perm %d diverged at %d: %+v vs %+v", i, j, got[j], base[j])
			}
		}
	}
}
