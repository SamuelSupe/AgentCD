package registry

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/workflow"
)

// CheckImage never accepts an arbitrary endpoint, follows a redirect or
// reuses a tag validator. An empty code means all checked objects exist.
func (p *Poller) CheckImage(ctx context.Context, t v.Target, image string) string {
	repo, pin, ok := strings.Cut(image, "@")
	if !ok || !workflow.Repository(repo) || !workflow.SHA256Digest(pin) {
		return "IMAGE_NOT_PINNED"
	}
	if p != nil {
		for _, c := range p.clients {
			if c.source.Target == t && c.source.Repository == repo {
				return c.checkManifest(ctx, pin, false, make(map[string]bool))
			}
		}
	}
	return "REGISTRY_NOT_CONFIGURED"
}

func (c *client) checkManifest(ctx context.Context, pin string, child bool, seen map[string]bool) string {
	data, h, err := c.get(ctx, "/manifests/"+pin, accept, "")
	if err != nil {
		return "MANIFEST_UNAVAILABLE"
	}
	got, err := manifestDigest(data, h)
	if err != nil || got != pin {
		return "MANIFEST_MISMATCH"
	}
	var m manifest
	if json.Unmarshal(data, &m) != nil {
		return "MANIFEST_MISMATCH"
	}
	if m.Media == "" {
		m.Media, _, _ = strings.Cut(h.Get("Content-Type"), ";")
	}
	if m.Media == ociIndex || m.Media == dockerList {
		if child || len(m.Manifests) > 128 {
			return "UNSUPPORTED_IMAGE_INDEX"
		}
		images := 0
		for _, item := range m.Manifests {
			if item.Type != "" || (item.Media != ociManifest && item.Media != dockerManifest) || item.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
				continue
			}
			images++
			if code := c.checkManifest(ctx, item.Digest, true, seen); code != "" {
				return code
			}
		}
		if images == 0 {
			return "UNSUPPORTED_IMAGE_INDEX"
		}
		return ""
	}
	// The runtime verifies layer contents during the pull. Avoid downloading
	// application images into the control plane just to check availability.
	for _, blob := range append(m.Layers, m.Config) {
		if seen[blob.Digest] {
			continue
		}
		if len(seen) >= 1024 {
			return "TOO_MANY_BLOBS"
		}
		_, headers, err := c.request(ctx, http.MethodHead, "/blobs/"+blob.Digest, "application/octet-stream", "")
		if err != nil || !matchesIfPresent(headers, "Docker-Content-Digest", blob.Digest) {
			return "BLOB_UNAVAILABLE"
		}
		seen[blob.Digest] = true
	}
	return ""
}
