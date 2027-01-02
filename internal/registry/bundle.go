package registry

import (
	"archive/tar"
	"bufio"
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path"
	"slices"
	"strings"

	yamlv3 "go.yaml.in/yaml/v3"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
	"agentcd/internal/workflow"
)

const (
	MaxBundleManifests     = 64
	MaxBundleLayers        = 64
	MaxBundleDecodedBytes  = 4 << 20
	MaxBundleManifestBytes = 256 << 10
	MaxBundleTarEntries    = 256
	bundleAccept           = ociManifest + ", " + dockerManifest
)

// BundleObject is one deterministically validated and hashed Kubernetes manifest
// extracted from an immutable OCI ManifestBundle artifact.
type BundleObject struct {
	Group      string                     `json:"group,omitempty"`
	Version    string                     `json:"version"`
	Kind       string                     `json:"kind"`
	APIVersion string                     `json:"apiVersion"`
	Namespace  string                     `json:"namespace,omitempty"`
	Name       string                     `json:"name"`
	Digest     string                     `json:"digest"`
	Object     *unstructured.Unstructured `json:"-"`
	RawJSON    []byte                     `json:"-"`
}

// GVK returns the object's Kubernetes GroupVersionKind.
func (o BundleObject) GVK() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: o.Group, Version: o.Version, Kind: o.Kind}
}

// Key returns the canonical identity key of this object within a bundle.
func (o BundleObject) Key() string { return BundleObjectKey(o) }

// Bundle is a verified, immutable OCI ManifestBundle and its extracted Kubernetes manifests.
type Bundle struct {
	Reference    string         `json:"reference"`
	Repository   string         `json:"repository"`
	Digest       string         `json:"digest"`
	ArtifactType string         `json:"artifactType,omitempty"`
	LayerDigests []string       `json:"layerDigests"`
	Objects      []BundleObject `json:"objects"`
}

// NewPoller constructs a Poller directly from validated registry Source entries.
func NewPoller(sources []Source) (p *Poller, err error) {
	defer contract.Catch(&err)
	contract.Ensuref(len(sources) > 0 && len(sources) <= 1024, "expected 1..1024 registry sources")
	p, reqs, seen, repos := &Poller{status: map[v.Target]Status{}}, make(chan struct{}, maxConcurrentReads), map[v.Target]bool{}, map[[2]string]bool{}
	for i, s := range sources {
		c, cerr := newClient(s)
		key := [2]string{s.Target.String(), s.Repository}
		contract.Ensuref(cerr == nil && !repos[key] && (s.VerifyOnly || !seen[s.Target]), "invalid or duplicate registry source %d", i)
		repos[key], seen[s.Target], c.requests, p.clients = true, seen[s.Target] || !s.VerifyOnly, reqs, append(p.clients, c)
	}
	return p, nil
}

// BundleObjectKey returns a canonical, collision-free key for a bundle object.
func BundleObjectKey(o BundleObject) string {
	return o.Group + "/" + o.Version + "/" + o.Kind + "/" + o.Namespace + "/" + o.Name
}

// CanonicalJSON marshals a Kubernetes object map into deterministic JSON and returns
// both the bytes and its sha256 digest.
func CanonicalJSON(obj map[string]any) ([]byte, string, error) {
	if obj == nil {
		return nil, "", v.Err(422, "BUNDLE_INVALID", "manifest object is empty")
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, "", v.Err(422, "BUNDLE_INVALID", "cannot encode manifest JSON: %v", err)
	}
	return raw, fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), nil
}

// FetchBundle fetches, SHA-256 verifies, extracts, and deterministically validates
// an immutable OCI ManifestBundle (repo@sha256:...) using the configured registry client.
func (p *Poller) FetchBundle(ctx context.Context, t v.Target, ref string) (*Bundle, error) {
	repo, pin, ok := strings.Cut(ref, "@")
	if !ok || !workflow.Repository(repo) || !workflow.SHA256Digest(pin) {
		return nil, v.Err(422, "BUNDLE_NOT_PINNED", "bundle reference must be pinned with @sha256:")
	}
	if p == nil {
		return nil, v.Err(409, "REGISTRY_NOT_CONFIGURED", "registry source is not configured for %s", t)
	}
	i := slices.IndexFunc(p.clients, func(c *client) bool { return c.source.Target == t && c.source.Repository == repo })
	if i < 0 {
		return nil, v.Err(409, "REGISTRY_NOT_CONFIGURED", "registry source %s is not configured for %s", repo, t)
	}
	return p.clients[i].fetchBundle(ctx, ref, repo, pin)
}

// VerifyBundle verifies an immutable OCI ManifestBundle reference and returns "" on success
// or a stable machine error code on failure.
func (p *Poller) VerifyBundle(ctx context.Context, t v.Target, ref string) string {
	_, err := p.FetchBundle(ctx, t, ref)
	if err == nil {
		return ""
	}
	var verr *v.Error
	if errors.As(err, &verr) && verr.Code != "" {
		return verr.Code
	}
	return "BUNDLE_UNAVAILABLE"
}

func parseBundleManifest(data []byte, h http.Header) (digest string, m manifest, err error) {
	if err := json.Unmarshal(data, &m); err != nil {
		return "", manifest{}, v.Err(422, "MANIFEST_MISMATCH", "invalid OCI bundle manifest JSON")
	}
	ct, _, _ := strings.Cut(h.Get("Content-Type"), ";")
	m.Media = cmp.Or(m.Media, strings.TrimSpace(ct))
	if m.Schema != 2 || !isImg(m.Media) {
		return "", manifest{}, v.Err(422, "MANIFEST_MISMATCH", "expected an OCI schemaVersion 2 manifest")
	}
	if m.Config.Digest != "" && !workflow.SHA256Digest(m.Config.Digest) {
		return "", manifest{}, v.Err(422, "MANIFEST_MISMATCH", "invalid bundle config digest")
	}
	if len(m.Layers) == 0 || len(m.Layers) > MaxBundleLayers {
		return "", manifest{}, v.Err(422, "BUNDLE_INVALID", "bundle must contain 1..%d layers", MaxBundleLayers)
	}
	for _, layer := range m.Layers {
		if !workflow.SHA256Digest(layer.Digest) {
			return "", manifest{}, v.Err(422, "MANIFEST_MISMATCH", "bundle layer missing valid sha256 digest")
		}
	}
	digest = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
	if !headerOK(h, "Docker-Content-Digest", digest) {
		return "", manifest{}, v.Err(422, "MANIFEST_MISMATCH", "registry digest header mismatch")
	}
	return digest, m, nil
}

func (c *client) fetchBundle(ctx context.Context, ref, repo, pin string) (*Bundle, error) {
	data, h, err := c.request(ctx, http.MethodGet, "/manifests/"+pin, bundleAccept, "")
	if err != nil {
		return nil, v.Err(502, "MANIFEST_UNAVAILABLE", "cannot fetch bundle manifest: %v", err)
	}
	got, m, err := parseBundleManifest(data, h)
	if err != nil {
		return nil, err
	}
	if got != pin {
		return nil, v.Err(422, "MANIFEST_MISMATCH", "bundle manifest digest mismatch")
	}

	layerDigests := make([]string, len(m.Layers))
	var rawDocs [][]byte
	remaining := int64(MaxBundleDecodedBytes)

	for i, layer := range m.Layers {
		if remaining <= 0 {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle decoded size exceeds %d bytes", MaxBundleDecodedBytes)
		}
		layerDigests[i] = layer.Digest
		media := cmp.Or(layer.Media, "application/octet-stream")
		blob, bh, berr := c.requestBounded(ctx, http.MethodGet, "/blobs/"+layer.Digest, media, "", int64(MaxBundleDecodedBytes))
		if berr != nil {
			if errors.Is(berr, errResponseTooLarge) {
				return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle layer %s exceeds %d bytes", layer.Digest, MaxBundleDecodedBytes)
			}
			return nil, v.Err(502, "BLOB_UNAVAILABLE", "cannot fetch bundle layer %s: %v", layer.Digest, berr)
		}
		gotBlob := fmt.Sprintf("sha256:%x", sha256.Sum256(blob))
		if gotBlob != layer.Digest || !headerOK(bh, "Docker-Content-Digest", layer.Digest) {
			return nil, v.Err(422, "BLOB_MISMATCH", "bundle layer %s failed sha256 verification", layer.Digest)
		}
		docs, xerr := ExtractBundleLayer(layer.Media, blob, remaining)
		if xerr != nil {
			return nil, xerr
		}
		for _, doc := range docs {
			remaining -= int64(len(doc))
			if remaining < 0 {
				return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle decoded size exceeds %d bytes", MaxBundleDecodedBytes)
			}
			rawDocs = append(rawDocs, doc)
		}
	}

	objects, err := parseBundleStreams(rawDocs)
	if err != nil {
		return nil, err
	}
	return &Bundle{
		Reference:    ref,
		Repository:   repo,
		Digest:       pin,
		ArtifactType: m.Type,
		LayerDigests: layerDigests,
		Objects:      objects,
	}, nil
}

func classifyLayerMedia(media string, data []byte) string {
	m := strings.ToLower(strings.TrimSpace(strings.Split(media, ";")[0]))
	switch {
	case strings.Contains(m, "tar+gzip"), strings.Contains(m, "tar+gz"), strings.Contains(m, "tar.gzip"), strings.Contains(m, "tar.gz"), strings.HasSuffix(m, ".tgz"), m == "application/x-tgz":
		return "tar+gzip"
	case m == "application/x-tar", m == "application/tar", strings.HasSuffix(m, ".tar"), strings.HasSuffix(m, "+tar"):
		return "tar"
	case strings.HasSuffix(m, "+gzip"), strings.HasSuffix(m, "+gz"), m == "application/gzip", m == "application/x-gzip":
		return "gzip"
	case strings.Contains(m, "yaml"), strings.Contains(m, "json"), m == "text/plain", m == "", m == "application/octet-stream":
		if (m == "" || m == "application/octet-stream") && len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b {
			return "gzip"
		}
		if (m == "" || m == "application/octet-stream") && looksLikeTar(data) {
			return "tar"
		}
		return "yaml"
	default:
		return "unsupported"
	}
}

func looksLikeTar(data []byte) bool {
	return len(data) >= 263 && (string(data[257:263]) == "ustar\x00" || string(data[257:263]) == "ustar ")
}

func gunzipBounded(blob []byte, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle decoded size limit exceeded")
	}
	gr, err := gzip.NewReader(bytes.NewReader(blob))
	if err != nil {
		return nil, v.Err(422, "BUNDLE_INVALID", "invalid gzip bundle layer")
	}
	defer gr.Close()
	out, err := io.ReadAll(io.LimitReader(gr, maxBytes+1))
	if err != nil {
		return nil, v.Err(422, "BUNDLE_INVALID", "cannot decompress gzip bundle layer")
	}
	if int64(len(out)) > maxBytes {
		return nil, v.Err(422, "BUNDLE_TOO_LARGE", "decompressed bundle layer exceeds size limit")
	}
	return out, nil
}

func untarManifestsBounded(tarBytes []byte, maxBytes int64) ([][]byte, error) {
	type tarFile struct {
		name string
		data []byte
	}
	tr := tar.NewReader(bytes.NewReader(tarBytes))
	var files []tarFile
	seenPaths := map[string]bool{}
	remaining := maxBytes
	entries := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, v.Err(422, "BUNDLE_INVALID", "corrupt tar archive in bundle layer")
		}
		entries++
		if entries > MaxBundleTarEntries {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "tar bundle layer exceeds %d entries", MaxBundleTarEntries)
		}
		rawName := hdr.Name
		if rawName == "" || strings.HasPrefix(rawName, "/") || strings.ContainsAny(rawName, "\\\x00") {
			return nil, v.Err(422, "BUNDLE_INVALID", "invalid tar entry path %q", rawName)
		}
		if slices.Contains(strings.Split(rawName, "/"), "..") {
			return nil, v.Err(422, "BUNDLE_INVALID", "tar entry escapes bundle root: %q", rawName)
		}
		switch hdr.Typeflag {
		case tar.TypeDir, tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			continue
		case tar.TypeReg, tar.TypeRegA:
		default:
			return nil, v.Err(422, "BUNDLE_INVALID", "unsupported tar entry type %q for %q", hdr.Typeflag, rawName)
		}
		clean := path.Clean(rawName)
		if clean == "." || clean == "" || strings.HasPrefix(clean, "..") {
			return nil, v.Err(422, "BUNDLE_INVALID", "invalid cleaned tar path %q", rawName)
		}
		if seenPaths[clean] {
			return nil, v.Err(422, "BUNDLE_INVALID", "duplicate tar entry %q", clean)
		}
		seenPaths[clean] = true
		base := path.Base(clean)
		ext := strings.ToLower(path.Ext(base))
		if strings.HasPrefix(base, ".") || (ext != ".yaml" && ext != ".yml" && ext != ".json") {
			continue
		}
		if hdr.Size < 0 || hdr.Size > remaining {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "tar entry %q exceeds decoded size limit", clean)
		}
		content, rerr := io.ReadAll(io.LimitReader(tr, remaining+1))
		if rerr != nil {
			return nil, v.Err(422, "BUNDLE_INVALID", "cannot read tar entry %q", clean)
		}
		if int64(len(content)) > remaining {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "tar archive exceeds decoded size limit")
		}
		remaining -= int64(len(content))
		files = append(files, tarFile{name: clean, data: content})
	}
	slices.SortFunc(files, func(a, b tarFile) int { return strings.Compare(a.name, b.name) })
	out := make([][]byte, len(files))
	for i, f := range files {
		out[i] = f.data
	}
	return out, nil
}

// ExtractBundleLayer extracts raw YAML/JSON manifest documents from one OCI layer blob,
// enforcing decompression, archive traversal, symlink, and byte-budget invariants.
func ExtractBundleLayer(mediaType string, blob []byte, maxBytes int64) ([][]byte, error) {
	if len(blob) == 0 {
		return nil, v.Err(422, "BUNDLE_INVALID", "empty bundle layer")
	}
	if maxBytes <= 0 {
		maxBytes = MaxBundleDecodedBytes
	}
	switch classifyLayerMedia(mediaType, blob) {
	case "yaml":
		if int64(len(blob)) > maxBytes {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle layer exceeds decoded size limit")
		}
		return [][]byte{blob}, nil
	case "gzip":
		raw, err := gunzipBounded(blob, maxBytes)
		if err != nil {
			return nil, err
		}
		m := strings.ToLower(strings.TrimSpace(strings.Split(mediaType, ";")[0]))
		if (m == "" || m == "application/octet-stream" || m == "application/gzip" || m == "application/x-gzip") && looksLikeTar(raw) {
			return untarManifestsBounded(raw, maxBytes)
		}
		return [][]byte{raw}, nil
	case "tar":
		return untarManifestsBounded(blob, maxBytes)
	case "tar+gzip":
		raw, err := gunzipBounded(blob, maxBytes)
		if err != nil {
			return nil, err
		}
		return untarManifestsBounded(raw, maxBytes)
	default:
		return nil, v.Err(422, "BUNDLE_INVALID", "unsupported bundle layer mediaType %q", mediaType)
	}
}

// ParseBundleManifests parses multi-document YAML or JSON into deterministically sorted,
// validated, digest-pinned Kubernetes objects (1..MaxBundleManifests, no duplicates).
func ParseBundleManifests(raw []byte) ([]BundleObject, error) {
	if int64(len(raw)) > MaxBundleDecodedBytes {
		return nil, v.Err(422, "BUNDLE_TOO_LARGE", "bundle exceeds %d bytes", MaxBundleDecodedBytes)
	}
	return parseBundleStreams([][]byte{raw})
}

func parseBundleStreams(streams [][]byte) ([]BundleObject, error) {
	var objs []BundleObject
	seen := map[string]bool{}
	totalJSON := 0

	appendObj := func(rawMap map[string]any) error {
		if len(objs) >= MaxBundleManifests {
			return v.Err(422, "BUNDLE_TOO_LARGE", "bundle exceeds maximum of %d manifests", MaxBundleManifests)
		}
		bo, err := buildBundleObject(rawMap)
		if err != nil {
			return err
		}
		if len(bo.RawJSON) > MaxBundleManifestBytes {
			return v.Err(422, "BUNDLE_TOO_LARGE", "manifest %s exceeds %d bytes", bo.Key(), MaxBundleManifestBytes)
		}
		totalJSON += len(bo.RawJSON)
		if totalJSON > MaxBundleDecodedBytes {
			return v.Err(422, "BUNDLE_TOO_LARGE", "bundle decoded manifests exceed %d bytes", MaxBundleDecodedBytes)
		}
		key := bo.Key()
		if seen[key] {
			return v.Err(422, "DUPLICATE_MANIFEST", "duplicate manifest %s in bundle", key)
		}
		seen[key] = true
		objs = append(objs, bo)
		return nil
	}

	for _, stream := range streams {
		if len(bytes.TrimSpace(stream)) == 0 {
			continue
		}
		yr := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(stream)))
		for {
			doc, err := yr.Read()
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, v.Err(422, "BUNDLE_INVALID", "invalid YAML stream: %v", err)
			}
			parts, serr := splitYAMLDocEnds(doc)
			if serr != nil {
				return nil, serr
			}
			for _, part := range parts {
				trimmed := bytes.TrimSpace(part)
				if len(trimmed) == 0 {
					continue
				}
				parsedVal, yerr := parseYAMLDocStrict(trimmed, MaxBundleDecodedBytes)
				if yerr != nil {
					return nil, yerr
				}
				if parsedVal == nil {
					continue
				}
				jb, jerr := json.Marshal(parsedVal)
				if jerr != nil {
					return nil, v.Err(422, "BUNDLE_INVALID", "invalid manifest YAML/JSON: %v", jerr)
				}
				jbTrim := bytes.TrimSpace(jb)
				if len(jbTrim) > 0 && !bytes.Equal(jbTrim, []byte("null")) {
					if len(jbTrim) > MaxBundleDecodedBytes {
						return nil, v.Err(422, "BUNDLE_TOO_LARGE", "manifest document exceeds decoded size limit")
					}
					var rawMap map[string]any
					dec := json.NewDecoder(bytes.NewReader(jbTrim))
					dec.UseNumber()
					if derr := dec.Decode(&rawMap); derr != nil || rawMap == nil {
						return nil, v.Err(422, "BUNDLE_INVALID", "each manifest document must be a Kubernetes JSON/YAML object")
					}
					if err := normalizeJSONNumbers(rawMap); err != nil {
						return nil, err
					}
					apiVer, _ := rawMap["apiVersion"].(string)
					kind, _ := rawMap["kind"].(string)
					if apiVer == "v1" && kind == "List" {
						items, ok := rawMap["items"].([]any)
						if !ok || len(items) == 0 {
							return nil, v.Err(422, "BUNDLE_INVALID", "v1/List manifest must contain a non-empty items array")
						}
						for _, item := range items {
							itemMap, ok := item.(map[string]any)
							if !ok || itemMap == nil {
								return nil, v.Err(422, "BUNDLE_INVALID", "v1/List items must be Kubernetes objects")
							}
							if itemKind, _ := itemMap["kind"].(string); itemKind == "List" {
								return nil, v.Err(422, "BUNDLE_INVALID", "nested v1/List manifests are not allowed")
							}
							if aerr := appendObj(itemMap); aerr != nil {
								return nil, aerr
							}
						}
					} else {
						if aerr := appendObj(rawMap); aerr != nil {
							return nil, aerr
						}
					}
				}
			}
			if errors.Is(err, io.EOF) {
				break
			}
		}
	}

	if len(objs) == 0 {
		return nil, v.Err(422, "BUNDLE_EMPTY", "bundle contains no Kubernetes manifests")
	}
	SortBundleObjects(objs)
	return objs, nil
}

func splitYAMLDocEnds(doc []byte) ([][]byte, error) {
	var parts [][]byte
	var cur [][]byte
	for line := range bytes.SplitSeq(doc, []byte("\n")) {
		clean := bytes.TrimSuffix(line, []byte("\r"))
		if bytes.HasPrefix(clean, []byte("...")) && (len(clean) == 3 || clean[3] == ' ' || clean[3] == '\t') {
			if rest := bytes.TrimLeft(clean[3:], " \t"); len(rest) > 0 && rest[0] != '#' {
				return nil, v.Err(422, "BUNDLE_INVALID", "unexpected content after YAML document end marker")
			}
			if len(cur) > 0 {
				parts = append(parts, bytes.Join(cur, []byte("\n")))
				cur = nil
			}
			continue
		}
		cur = append(cur, line)
	}
	if len(cur) > 0 {
		parts = append(parts, bytes.Join(cur, []byte("\n")))
	}
	return parts, nil
}

const maxBundleYAMLDepth = 128

func parseYAMLDocStrict(doc []byte, maxBytes int) (any, error) {
	var root yamlv3.Node
	if err := yamlv3.Unmarshal(doc, &root); err != nil {
		return nil, v.Err(422, "BUNDLE_INVALID", "invalid manifest YAML/JSON: %v", err)
	}
	if root.Kind == 0 {
		return nil, nil
	}
	node := &root
	if node.Kind == yamlv3.DocumentNode {
		if len(node.Content) == 0 {
			return nil, nil
		}
		node = node.Content[0]
	}
	budget := maxBytes
	return yamlNodeToJSON(node, 0, &budget)
}

func yamlNodeToJSON(n *yamlv3.Node, depth int, budget *int) (any, error) {
	if n == nil {
		return nil, nil
	}
	if depth > maxBundleYAMLDepth {
		return nil, v.Err(422, "BUNDLE_INVALID", "manifest YAML nesting exceeds maximum depth")
	}
	*budget -= 4
	if *budget < 0 {
		return nil, v.Err(422, "BUNDLE_TOO_LARGE", "manifest document exceeds decoded size limit")
	}
	switch n.Kind {
	case yamlv3.AliasNode:
		return nil, v.Err(422, "BUNDLE_INVALID", "YAML aliases are not allowed in ManifestBundle")
	case yamlv3.DocumentNode:
		if len(n.Content) == 0 {
			return nil, nil
		}
		return yamlNodeToJSON(n.Content[0], depth+1, budget)
	case yamlv3.MappingNode:
		if len(n.Content)%2 != 0 {
			return nil, v.Err(422, "BUNDLE_INVALID", "malformed YAML mapping")
		}
		m := make(map[string]any, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			kn, vn := n.Content[i], n.Content[i+1]
			if kn.Kind != yamlv3.ScalarNode || kn.Tag == "!!merge" {
				return nil, v.Err(422, "BUNDLE_INVALID", "manifest mapping keys must be plain scalars without merge keys")
			}
			keyStr, err := yamlScalarKey(kn)
			if err != nil {
				return nil, err
			}
			*budget -= len(keyStr)
			if *budget < 0 {
				return nil, v.Err(422, "BUNDLE_TOO_LARGE", "manifest document exceeds decoded size limit")
			}
			if _, exists := m[keyStr]; exists {
				return nil, v.Err(422, "BUNDLE_INVALID", "duplicate YAML mapping key %q", keyStr)
			}
			val, err := yamlNodeToJSON(vn, depth+1, budget)
			if err != nil {
				return nil, err
			}
			m[keyStr] = val
		}
		return m, nil
	case yamlv3.SequenceNode:
		arr := make([]any, len(n.Content))
		for i, item := range n.Content {
			val, err := yamlNodeToJSON(item, depth+1, budget)
			if err != nil {
				return nil, err
			}
			arr[i] = val
		}
		return arr, nil
	case yamlv3.ScalarNode:
		*budget -= len(n.Value)
		if *budget < 0 {
			return nil, v.Err(422, "BUNDLE_TOO_LARGE", "manifest document exceeds decoded size limit")
		}
		return yamlScalarValue(n)
	default:
		return nil, v.Err(422, "BUNDLE_INVALID", "unsupported YAML node kind")
	}
}

func yamlScalarKey(n *yamlv3.Node) (string, error) {
	switch n.ShortTag() {
	case "!!str":
		return n.Value, nil
	case "!!null":
		return "null", nil
	default:
		val, err := yamlScalarValue(n)
		if err != nil {
			return "", err
		}
		return fmt.Sprint(val), nil
	}
}

func yamlScalarValue(n *yamlv3.Node) (any, error) {
	switch n.ShortTag() {
	case "!!null":
		return nil, nil
	case "!!str":
		return n.Value, nil
	case "!!bool":
		var b bool
		if err := n.Decode(&b); err != nil {
			return nil, v.Err(422, "BUNDLE_INVALID", "invalid YAML boolean")
		}
		return b, nil
	case "!!int":
		var iv int64
		if err := n.Decode(&iv); err == nil {
			return iv, nil
		}
		var uv uint64
		if err := n.Decode(&uv); err == nil {
			return uv, nil
		}
		var fv float64
		if err := n.Decode(&fv); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
			return fv, nil
		}
		return nil, v.Err(422, "BUNDLE_INVALID", "invalid YAML integer")
	case "!!float":
		var fv float64
		if err := n.Decode(&fv); err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) {
			return nil, v.Err(422, "BUNDLE_INVALID", "invalid YAML float")
		}
		return fv, nil
	case "!!timestamp":
		return n.Value, nil
	case "!!binary":
		var raw string
		if err := n.Decode(&raw); err != nil {
			return nil, v.Err(422, "BUNDLE_INVALID", "invalid YAML binary value")
		}
		return []byte(raw), nil
	default:
		return nil, v.Err(422, "BUNDLE_INVALID", "unsupported YAML tag %q", n.Tag)
	}
}

func normalizeJSONNumbers(val any) error {
	switch x := val.(type) {
	case map[string]any:
		for k, v := range x {
			if n, ok := v.(json.Number); ok {
				if iv, err := n.Int64(); err == nil {
					x[k] = iv
				} else if fv, err := n.Float64(); err == nil {
					x[k] = fv
				} else {
					return fmt.Errorf("invalid JSON number %q", n)
				}
			} else if err := normalizeJSONNumbers(v); err != nil {
				return err
			}
		}
	case []any:
		for i, v := range x {
			if n, ok := v.(json.Number); ok {
				if iv, err := n.Int64(); err == nil {
					x[i] = iv
				} else if fv, err := n.Float64(); err == nil {
					x[i] = fv
				} else {
					return fmt.Errorf("invalid JSON number %q", n)
				}
			} else if err := normalizeJSONNumbers(v); err != nil {
				return err
			}
		}
	}
	return nil
}

func validK8sKind(s string) bool {
	if len(s) == 0 || len(s) > 63 || s[0] < 'A' || s[0] > 'Z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9') {
			return false
		}
	}
	return true
}

func validK8sObjectName(kind, name string) bool {
	if len(name) == 0 || len(name) > 253 {
		return false
	}
	if kind == "Role" || kind == "ClusterRole" || kind == "RoleBinding" || kind == "ClusterRoleBinding" {
		if name == "." || name == ".." {
			return false
		}
		for i := 0; i < len(name); i++ {
			ch := name[i]
			if ch <= ' ' || ch >= 0x7f || ch == '/' || ch == '%' || ch == '\\' {
				return false
			}
		}
		return true
	}
	return workflow.Subdomain(name)
}

func buildBundleObject(rawMap map[string]any) (BundleObject, error) {
	apiVersion, ok := rawMap["apiVersion"].(string)
	if !ok || strings.TrimSpace(apiVersion) == "" {
		return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "manifest missing string apiVersion")
	}
	gv, err := schema.ParseGroupVersion(apiVersion)
	if err != nil || gv.Version == "" || !workflow.Name(gv.Version) || (gv.Group != "" && !workflow.Subdomain(gv.Group)) {
		return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "invalid manifest apiVersion %q", apiVersion)
	}
	kind, ok := rawMap["kind"].(string)
	if !ok || !validK8sKind(kind) {
		return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "invalid manifest kind %q", kind)
	}
	meta, ok := rawMap["metadata"].(map[string]any)
	if !ok || meta == nil {
		return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "manifest %s/%s missing metadata object", apiVersion, kind)
	}
	name, ok := meta["name"].(string)
	if !ok || !validK8sObjectName(kind, name) {
		return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "manifest %s/%s has invalid metadata.name %q", apiVersion, kind, name)
	}
	ns := ""
	if rawNS, exists := meta["namespace"]; exists && rawNS != nil {
		nsStr, ok := rawNS.(string)
		if !ok || (nsStr != "" && !workflow.Name(nsStr)) {
			return BundleObject{}, v.Err(422, "BUNDLE_INVALID", "manifest %s/%s %q has invalid metadata.namespace", apiVersion, kind, name)
		}
		ns = nsStr
	}
	rawJSON, digest, err := CanonicalJSON(rawMap)
	if err != nil {
		return BundleObject{}, err
	}
	return BundleObject{
		Group:      gv.Group,
		Version:    gv.Version,
		Kind:       kind,
		APIVersion: apiVersion,
		Namespace:  ns,
		Name:       name,
		Digest:     digest,
		Object:     &unstructured.Unstructured{Object: rawMap},
		RawJSON:    rawJSON,
	}, nil
}

func bundleKindRank(group, kind string) int {
	switch kind {
	case "Namespace":
		return 10
	case "CustomResourceDefinition":
		return 20
	case "ResourceQuota", "LimitRange", "PriorityClass":
		return 30
	case "ServiceAccount":
		return 40
	case "ClusterRole", "Role":
		return 50
	case "ClusterRoleBinding", "RoleBinding":
		return 60
	case "ConfigMap":
		return 70
	case "ClusterSecretStore", "SecretStore":
		return 75
	case "ExternalSecret":
		return 80
	case "Service", "NetworkPolicy", "PodDisruptionBudget":
		return 90
	case "Gateway":
		return 100
	case "HTTPRoute", "Ingress":
		return 110
	case "HorizontalPodAutoscaler":
		return 120
	case "CronJob", "Job":
		return 130
	default:
		if group == "" {
			return 140
		}
		return 150
	}
}

// SortBundleObjects sorts manifests into a deterministic Kubernetes dependency order.
func SortBundleObjects(objs []BundleObject) {
	slices.SortFunc(objs, func(a, b BundleObject) int {
		if c := cmp.Compare(bundleKindRank(a.Group, a.Kind), bundleKindRank(b.Group, b.Kind)); c != 0 {
			return c
		}
		if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
			return c
		}
		if c := strings.Compare(a.Group, b.Group); c != 0 {
			return c
		}
		if c := strings.Compare(a.Version, b.Version); c != 0 {
			return c
		}
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
}
