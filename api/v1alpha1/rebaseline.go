package v1alpha1

// RebaselinePolicy identifies the public, literal artifact pin in the main
// container. Pins maps release versions to non-secret values when they differ.
type RebaselinePolicy struct {
	VersionEnv string            `json:"versionEnv"`
	Pins       map[string]string `json:"pins,omitempty"`
}

func (p *RebaselinePolicy) Pin(version string) string {
	if p != nil && len(p.Pins) > 0 {
		return p.Pins[version]
	}
	return version
}

// ExternalPin keeps version identity after its release leaves the rollback
// window. A normal image-only release cannot reproduce this artifact.
type ExternalPin struct {
	ImageHash string `json:"imageHash"`
	Identity  string `json:"identity"`
}

type BackendReadiness struct {
	Service  string   `json:"service"`
	UID      string   `json:"uid"`
	Ready    int      `json:"ready"`
	Required int      `json:"required"`
	PodUIDs  []string `json:"podUids"`
}

type RebaselineObservation struct {
	Proposed    VersionRef         `json:"proposed"`
	Differences []Difference       `json:"differences"`
	Backends    []BackendReadiness `json:"backends"`
	LiveDigest  string             `json:"liveDigest"`
}

// RebaselinePlan is also the immutable audit snapshot. Previous is evidence
// of the superseded baseline and must never be used as a rollback target.
type RebaselinePlan struct {
	RebaselineObservation
	Target            Target     `json:"target"`
	Previous          VersionRef `json:"previous"`
	Generation        int64      `json:"generation"`
	AppDigest         string     `json:"appDigest"`
	PreviewDigest     string     `json:"previewDigest,omitempty"`
	EvidenceRefs      []string   `json:"evidenceRefs"`
	RollbackAvailable bool       `json:"rollbackAvailable"`
	Allowed           bool       `json:"allowed"`
}
