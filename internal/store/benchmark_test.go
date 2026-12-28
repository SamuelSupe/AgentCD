package store

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
	"k8s.io/client-go/rest"
)

// Real client-go transport and serialization against a local HTTP fixture.
// The handler does no admission, compression or database work.
func BenchmarkKube(b *testing.B) {
	var attempts []map[string]any
	for i := range 32 {
		attempts = append(attempts, map[string]any{
			"operationId": fmt.Sprintf("op-%d", i), "state": "Succeeded", "type": "observe",
			"result": map[string]any{"replicas": int64(3), "available": int64(3), "note": strings.Repeat("x", 1024)},
		})
	}
	status := map[string]any{"run": map[string]any{"runId": "example", "steps": attempts}}
	data, err := json.Marshal(status)
	if err != nil {
		b.Fatal(err)
	}
	const ns = "agentcd"
	object := fmt.Sprintf(`{"apiVersion":"%s/%s","kind":"ReleaseTarget","metadata":{"namespace":"agentcd","name":"example","uid":"test","resourceVersion":"7"},"spec":{"namespace":"shop","app":"example"},"status":%s}`, v.Group, v.Version, data)
	list := fmt.Sprintf(`{"apiVersion":"%s/%s","kind":"ReleaseTargetList","metadata":{},"items":[%s]}`, v.Group, v.Version, strings.Repeat(object+",", 7)+object)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "PUT" {
			_, _ = io.Copy(io.Discard, r.Body)
		}
		if strings.HasSuffix(r.URL.Path, "/"+Targets) {
			_, _ = io.WriteString(w, list)
			return
		}
		_, _ = io.WriteString(w, object)
	}))
	defer server.Close()
	db, err := NewKube(&rest.Config{Host: server.URL, QPS: -1}, ns)
	if err != nil {
		b.Fatal(err)
	}
	row, err := db.Get(b.Context(), Targets, "example")
	if err != nil || len(row.Status) == 0 {
		b.Fatal(err)
	}
	for _, name := range []string{"Get", "Update", "List8"} {
		b.Run(name, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				switch name {
				case "Get":
					r, err := db.Get(ctx, Targets, row.Name)
					if err != nil || r.Version != "7" || len(r.Status) == 0 {
						b.Fatal(err)
					}
				case "Update":
					r, err := db.Update(ctx, Targets, row, status)
					if err != nil || r.UID != "test" || len(r.Status) == 0 {
						b.Fatal(err)
					}
				case "List8":
					rows, err := db.List(ctx, Targets)
					if err != nil || len(rows) != 8 {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
