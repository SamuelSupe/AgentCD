package registry

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

// Measure a complete repeat scan, including tag listing and verification.
// Only manifest body bytes are counted, excluding HTTP headers and the tag list.
func BenchmarkPoll(b *testing.B) {
	const count = 32
	var tags []string
	bodies, validators := map[string]string{}, map[string]string{}
	for i := range count {
		tag := fmt.Sprintf("v%02d", i)
		tags = append(tags, tag)
		body := fmt.Sprintf(`{"schemaVersion":2,"mediaType":%q,"config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:%064x"},"layers":[],"annotations":{"fixture":%q}}`, ociManifest, i+1, strings.Repeat("x", 2048))
		bodies[tag] = body
		validators[tag] = fmt.Sprintf(`"sha256:%x"`, sha256.Sum256([]byte(body)))
	}
	list, _ := json.Marshal(map[string]any{"name": "team/app", "tags": tags})
	for _, conditional := range []bool{false, true} {
		b.Run(fmt.Sprintf("ETag=%t", conditional), func(b *testing.B) {
			var bytes, requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Path == "/v2/team/app/tags/list" {
					w.Write(list)
					return
				}
				time.Sleep(2 * time.Millisecond)
				tag := strings.TrimPrefix(r.URL.Path, "/v2/team/app/manifests/")
				w.Header().Set("Content-Type", ociManifest)
				if conditional {
					w.Header().Set("ETag", validators[tag])
					if r.Header.Get("If-None-Match") == validators[tag] {
						w.WriteHeader(http.StatusNotModified)
						return
					}
				}
				body := bodies[tag]
				bytes.Add(int64(len(body)))
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			repo := strings.TrimPrefix(server.URL, "http://") + "/team/app"
			source := Source{Target: v.Target{Namespace: "shop", App: "app"}, Repository: repo, Interval: 5, PlainHTTP: true}
			raw, _ := json.Marshal(map[string]any{"sources": []Source{source}})
			path := filepath.Join(b.TempDir(), "registry.json")
			if err := os.WriteFile(path, raw, 0600); err != nil {
				b.Fatal(err)
			}
			p, err := Load(path)
			if err != nil {
				b.Fatal(err)
			}
			c := p.clients[0]
			data := &catalog{src: v.ArtifactSource{Repository: repo, TagPattern: `v[0-9]+`}}
			poll := func() {
				if s := c.poll(b.Context(), data); s.Error != "" || s.Matched != count || len(data.pins) != count {
					b.Fatal(s)
				}
			}
			poll()
			requests.Store(0)
			bytes.Store(0)
			b.ReportAllocs()
			for b.Loop() {
				poll()
			}
			b.ReportMetric(float64(bytes.Load())/float64(b.N), "manifest-B/op")
			b.ReportMetric(float64(requests.Load())/float64(b.N), "requests/op")
		})
	}
}
