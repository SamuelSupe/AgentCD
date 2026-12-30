package executor

import (
	"strings"
	"testing"
)

func TestReadyPodRuntimeImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	other := "sha256:" + strings.Repeat("b", 64)
	for _, tc := range []struct {
		description, spec, reported, id string
		want                            bool
	}{
		{"normalized", "shop:v2", "docker.io/library/shop:v2", digest, true},
		{"implicit latest", "shop", "index.docker.io/library/shop:latest", digest, true},
		{"resolved tag", "shop:v2", "docker.io/library/shop@" + digest, other, true},
		{"tag and digest", "shop:v2@" + digest, "docker.io/library/shop@" + digest, other, true},
		{"runtime tag for pinned manifest", "shop@" + digest, "docker.io/library/shop:v2", other, true},
		{"alternate name for manifest", "shop@" + digest, "mirror.example/shop:alias", "mirror.example/shop@" + digest, true},
		{"platform ID", "shop@" + digest, "containerd://" + other, other, true},
		{"local image ID", "shop:v2", other, other, true},
		{"stale tag", "shop:v2", "docker.io/library/shop:v1", digest, false},
		{"different repository", "shop:v2", "other:v2", digest, false},
		{"stale digest", "shop:v2@" + digest, "shop@" + other, other, false},
		{"no reported image", "shop:v2", "", other, false},
		{"no running ID", "shop:v2", "shop:v2", "", false},
	} {
		t.Run(tc.description, func(t *testing.T) {
			if got := runtimeImageMatches(tc.spec, tc.reported, tc.id); got != tc.want {
				t.Errorf("status.image %q, imageID %q for %q: got %v", tc.reported, tc.id, tc.spec, got)
			}
		})
	}

	pod := &obj{Object: makePod("shop", "pod", "uid", "rs", "rs-uid", "node", M{}, true)}
	name := "gateway"
	image := at[string](podContainer(pod, name, "spec", "containers"), "image")
	pod.SetGeneration(7)
	status := mapAt(pod, "status")
	ready := at[[]any](status, "conditions")[0].(M)
	main := podContainer(pod, name, "status", "containerStatuses")
	check := func(want bool) {
		t.Helper()
		if got := verifyPodRuntimeImage(pod, name, image); got != want {
			t.Fatalf("runtime readiness %v, want %v for %v", got, want, status)
		}
	}
	check(true) // Kubelets that do not report observedGeneration.
	status["observedGeneration"] = int64(6)
	check(false)
	status["observedGeneration"], ready["observedGeneration"] = int64(7), int64(6)
	check(false)
	ready["observedGeneration"] = int64(7)
	check(true)
	main["started"] = false
	check(false)
	main["started"], main["ready"] = true, false
	check(false)
	main["ready"], main["state"] = true, M{"waiting": M{}}
	check(false)
	delete(status, "containerStatuses")
	check(false)
}
