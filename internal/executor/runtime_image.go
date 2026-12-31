package executor

import (
	"strings"

	c "agentcd/internal/contract"
	"agentcd/internal/workflow"
	"github.com/distribution/reference"
)

// Pod Ready and the container status can still describe the previous Pod
// spec after an in-place image update. Older kubelets omit the generations.
func verifyPodRuntimeImage(pod *obj, name, expected string) bool {
	generation := pod.GetGeneration()
	if observed := integer(pod, "status", "observedGeneration"); observed > 0 && observed < generation {
		return false
	}
	for _, raw := range sliceAt(pod, "status", "conditions") {
		cond := c.As[M](raw)
		if n := valueInt(cond["observedGeneration"]); cond["type"] == "Ready" && n > 0 && int64(n) < generation {
			return false
		}
	}
	status := podContainer(pod, name, "status", "containerStatuses")
	return status["ready"] == true && status["started"] != false && at[M](status, "state")["running"] != nil &&
		runtimeImageMatches(expected, at[string](status, "image"), at[string](status, "imageID"))
}

func explicitImageTag(ref string) string {
	beforeAt, _, _ := strings.Cut(ref, "@")
	lastSlash := strings.LastIndex(beforeAt, "/")
	if colon := strings.LastIndex(beforeAt, ":"); colon > lastSlash {
		return beforeAt[colon+1:]
	}
	return ""
}

func runtimeImageMatches(expected, image, id string) bool {
	if expected == "" || image == "" || id == "" {
		return false
	}
	if expected == image {
		return true
	}
	// The runtime may report a local image ID or a platform-specific ID.
	// Neither is necessarily the digest of the requested manifest list.
	_, local, _ := strings.Cut(image, "://")
	if workflow.SHA256Digest(image) || workflow.SHA256Digest(local) {
		return true
	}
	want, err := reference.ParseDockerRef(expected)
	if err != nil {
		return false
	}
	got, err := reference.ParseDockerRef(image)
	if err != nil {
		return false
	}
	wantDigest, pinned := want.(reference.Digested)
	gotDigest, resolved := got.(reference.Digested)
	if pinned && resolved {
		return wantDigest.Digest() == gotDigest.Digest()
	}
	if pinned && strings.HasSuffix(id, "@"+wantDigest.Digest().String()) {
		return true // The runtime chose another tag for this exact manifest.
	}
	wantTag := explicitImageTag(expected)
	if wantTag == "" {
		if wt, ok := want.(reference.Tagged); ok {
			wantTag = wt.Tag()
		}
	}
	gotTag := explicitImageTag(image)
	if gotTag == "" {
		if gt, ok := got.(reference.Tagged); ok {
			gotTag = gt.Tag()
		}
	}
	if wantTag != "" && gotTag != "" && wantTag != gotTag {
		return false
	}
	if pinned || resolved {
		return want.Name() == got.Name()
	}
	return want.String() == got.String()
}
