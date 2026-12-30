package policy

import (
	"encoding/json"
	"testing"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/store"
)

func TestEnvironmentApplicationFailsClosedOnMalformedSiblingPolicy(t *testing.T) {
	tmplApp := json.RawMessage(`{"target":{"namespace":"${namespace}","app":"${app}"},"strategy":"blueGreen","container":"app","port":8080,"service":"${app}","previewService":"${app}-preview","slots":[{"deployment":"${app}-blue","track":"blue"},{"deployment":"${app}-green","track":"green"}]}`)
	goodRow := acl("good", v.Rule{
		Subjects:     []string{"agent-a"},
		Namespaces:   []string{"shop"},
		Apps:         []string{"*"},
		Actions:      []string{"provision"},
		Environments: []v.EnvironmentTemplate{{Name: "web", Application: tmplApp}},
	})
	badRow := store.Record{Name: "malformed", Version: "1", Spec: json.RawMessage(`{"rules":"not-an-array"}`)}
	snap := compile(goodRow, badRow)
	if _, _, err := EnvironmentApplication(snap, "agent-a", v.Target{Namespace: "shop", App: "orders"}, "web"); err == nil {
		t.Fatal("EnvironmentApplication succeeded despite malformed sibling policy")
	}
}

func TestCheckRestoreAllowsOnDeleteStatefulSet(t *testing.T) {
	polRow := acl("p1", v.Rule{
		Subjects:   []string{"agent-a"},
		Namespaces: []string{"data"},
		Apps:       []string{"redis"},
		Actions:    []string{"rollback", "statefulPatch", "statefulPartition"},
		Resources:  map[string][]string{"StatefulSet": {"redis"}},
		Images:     []string{"registry.example.org/data/redis@sha256:*"},
	})
	snap := compile(polRow)
	ch := &v.Change{
		Resource:  v.Resource{Kind: "StatefulSet", Name: "redis"},
		Container: "redis",
		Before: v.Patch{
			"image":              "registry.example.org/data/redis@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"updateStrategyType": "OnDelete",
			"partition":          nil,
		},
		After: v.Patch{
			"image":              "registry.example.org/data/redis@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			"updateStrategyType": "RollingUpdate",
			"partition":          int64(3),
		},
	}
	if err := CheckRestore(t.Context(), snap, "agent-a", v.Target{Namespace: "data", App: "redis"}, ch); err != nil {
		t.Fatalf("CheckRestore rejected valid OnDelete StatefulSet rollback: %v", err)
	}
	// RollingUpdate with nil partition must remain rejected.
	chBad := *ch
	chBad.Before = v.Patch{
		"image":              "registry.example.org/data/redis@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"updateStrategyType": "RollingUpdate",
		"partition":          nil,
	}
	if err := CheckRestore(t.Context(), snap, "agent-a", v.Target{Namespace: "data", App: "redis"}, &chBad); err == nil {
		t.Fatal("CheckRestore unexpectedly allowed nil partition for RollingUpdate StatefulSet")
	}
}
