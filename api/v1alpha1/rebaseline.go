package v1alpha1

// RebaselinePolicy identifies a public literal in the main container. When
// InitContainer is set, the named loader must share the very same pin.
// Setting Managed opts into native managed releases that update the declared
// literal pin(s) in place during candidate deployment and rollback.
type RebaselinePolicy struct {
	Managed       bool              `json:"managed,omitempty"`
	VersionEnv    string            `json:"versionEnv"`
	InitContainer string            `json:"initContainer,omitempty"`
	Pins          map[string]string `json:"pins,omitempty"`
}

func (p *RebaselinePolicy) Pin(version string) string {
	if p != nil && len(p.Pins) > 0 {
		return p.Pins[version]
	}
	return version
}

// PreservesBinding allows a legacy baseline to opt in. Once verified, the
// loader and its variable must be declared again on each new confirmation.
func (p *RebaselinePolicy) PreservesBinding(ref VersionRef) bool {
	if ref.InitContainer != "" && (p == nil || p.InitContainer != ref.InitContainer) {
		return false
	}
	return ref.VersionEnv == "" || p == nil || p.VersionEnv == ref.VersionEnv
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
	TemplateChange *TemplateChange    `json:"templateChange,omitempty"`
	Proposed       VersionRef         `json:"proposed"`
	Differences    []Difference       `json:"differences"`
	Backends       []BackendReadiness `json:"backends"`
	LiveDigest     string             `json:"liveDigest"`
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
