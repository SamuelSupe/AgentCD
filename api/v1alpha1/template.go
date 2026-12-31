package v1alpha1

import "slices"

const MaxReadonlySecretMounts = 4

// ArtifactPodTemplate is a bounded overlay on a Deployment's main container.
// It never accepts raw Pod specs, arbitrary probe handlers or volume sources.
type ArtifactPodTemplate struct {
	Env                           map[string]string  `json:"env,omitempty"`
	Resources                     *TemplateResources `json:"resources,omitempty"`
	StartupProbe                  *HTTPStartupProbe  `json:"startupProbe,omitempty"`
	ReadinessProbe                *HTTPStartupProbe  `json:"readinessProbe,omitempty"`
	LivenessProbe                 *HTTPStartupProbe  `json:"livenessProbe,omitempty"`
	TerminationGracePeriodSeconds int                `json:"terminationGracePeriodSeconds,omitempty"`
	Remove                        *TemplateRemoval   `json:"remove,omitempty"`
}

// TemplateRemoval identifies previously reviewed settings to clear in both
// slots as each is reused. An omitted setting still inherits its last value.
type TemplateRemoval struct {
	Env                           []string `json:"env,omitempty"`
	Requests                      []string `json:"requests,omitempty"`
	Limits                        []string `json:"limits,omitempty"`
	StartupProbe                  bool     `json:"startupProbe,omitempty"`
	ReadinessProbe                bool     `json:"readinessProbe,omitempty"`
	LivenessProbe                 bool     `json:"livenessProbe,omitempty"`
	TerminationGracePeriodSeconds bool     `json:"terminationGracePeriodSeconds,omitempty"`
}

type TemplateResources struct {
	Requests map[string]string `json:"requests,omitempty"`
	Limits   map[string]string `json:"limits,omitempty"`
}

// TemplatePolicy explicitly names the bounded template additions or reviewed
// non-topological projection that can be confirmed on the main container.
// It does not instruct AgentCD to patch a workload.
//
// Recommended path: declare ReviewedDigest (covering resources, all probe types,
// literal env, terminationGracePeriodSeconds, minReadySeconds, and bounded
// emptyDir scratch volumes) and, when needed, ReadonlySecretMounts.
// Legacy fields StartupProbe, ExecStartupProbe, and Telemetry remain supported
// for v1alpha1 backward compatibility.
type TemplatePolicy struct {
	// Deprecated: prefer ReviewedDigest via `agentctl template-digest`.
	StartupProbe *HTTPStartupProbe `json:"startupProbe,omitempty"`
	// Deprecated: prefer ReviewedDigest via `agentctl template-digest`.
	ExecStartupProbe *ExecStartupProbe `json:"execStartupProbe,omitempty"`
	// Deprecated: single-mount alias for ReadonlySecretMounts.
	Telemetry *TelemetryMount `json:"telemetry,omitempty"`
	// ReadonlySecretMounts declares 1..4 bounded read-only immutable Secret mounts
	// on the main container (generalizing legacy Telemetry for certs, configs, etc.).
	ReadonlySecretMounts []ReadonlySecretMount `json:"readonlySecretMounts,omitempty"`
	// ReviewedDigest commits to the fail-closed non-topological Deployment projection.
	ReviewedDigest string `json:"reviewedDigest,omitempty"`
}

// EffectiveSecretMounts returns the active read-only Secret mount declarations,
// normalizing legacy Telemetry into a single-element slice when ReadonlySecretMounts is unset.
func (p TemplatePolicy) EffectiveSecretMounts() []ReadonlySecretMount {
	if len(p.ReadonlySecretMounts) > 0 {
		return p.ReadonlySecretMounts
	}
	if p.Telemetry != nil {
		return []ReadonlySecretMount{*p.Telemetry}
	}
	return nil
}

// ExecStartupProbe commits to the reviewed argument vector and probe settings.
// The command itself stays outside AgentCD requests and management records.
type ExecStartupProbe struct {
	Digest string `json:"digest"`
}

// Zero timing values refer to the Kubernetes HTTP startup probe defaults.
type HTTPStartupProbe struct {
	Path                string `json:"path"`
	Port                int    `json:"port"`
	InitialDelaySeconds int    `json:"initialDelaySeconds,omitempty"`
	TimeoutSeconds      int    `json:"timeoutSeconds,omitempty"`
	PeriodSeconds       int    `json:"periodSeconds,omitempty"`
	FailureThreshold    int    `json:"failureThreshold,omitempty"`
}

// ReadonlySecretMount declares one bounded read-only mount of an immutable Secret
// on the Deployment's main container.
type ReadonlySecretMount struct {
	VolumeName  string `json:"volumeName"`
	SecretName  string `json:"secretName"`
	MountPath   string `json:"mountPath"`
	DefaultMode *int   `json:"defaultMode,omitempty"`
	ItemsDigest string `json:"itemsDigest,omitempty"`
}

// TelemetryMount is a backward-compatible alias for ReadonlySecretMount.
type TelemetryMount = ReadonlySecretMount

// Clone returns a deep copy of the ReadonlySecretMount, detaching DefaultMode.
func (m ReadonlySecretMount) Clone() *ReadonlySecretMount {
	cp := m
	if m.DefaultMode != nil {
		mode := *m.DefaultMode
		cp.DefaultMode = &mode
	}
	return &cp
}

// Equal compares two ReadonlySecretMount values by content, including *DefaultMode.
func (m ReadonlySecretMount) Equal(other ReadonlySecretMount) bool {
	if m.VolumeName != other.VolumeName || m.SecretName != other.SecretName ||
		m.MountPath != other.MountPath || m.ItemsDigest != other.ItemsDigest {
		return false
	}
	if m.DefaultMode == nil || other.DefaultMode == nil {
		return m.DefaultMode == other.DefaultMode
	}
	return *m.DefaultMode == *other.DefaultMode
}

// CloneSecretMounts deep-copies a slice of ReadonlySecretMount values.
func CloneSecretMounts(mounts []ReadonlySecretMount) []ReadonlySecretMount {
	if len(mounts) == 0 {
		return nil
	}
	out := make([]ReadonlySecretMount, len(mounts))
	for i, m := range mounts {
		out[i] = *m.Clone()
	}
	return out
}

// EqualSecretMounts compares two ReadonlySecretMount slices in declared order.
func EqualSecretMounts(a, b []ReadonlySecretMount) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

// SecretMountBinding records verified public identity and digests for one
// ReadonlySecretMount. Secret contents are never stored.
type SecretMountBinding struct {
	VolumeName   string `json:"volumeName"`
	SecretName   string `json:"secretName"`
	SecretUID    string `json:"secretUid"`
	VolumeDigest string `json:"volumeDigest"`
	MountDigest  string `json:"mountDigest"`
}

// TemplateBinding remains part of a stable version after the declaration
// changes. It stores public configuration and identity, never Secret data.
type TemplateBinding struct {
	PodTemplate *ArtifactPodTemplate `json:"podTemplate,omitempty"`

	Policy              TemplatePolicy       `json:"policy"`
	SecretUID           string               `json:"secretUid,omitempty"`
	ProbeDigest         string               `json:"probeDigest,omitempty"`
	VolumeDigest        string               `json:"volumeDigest,omitempty"`
	MountDigest         string               `json:"mountDigest,omitempty"`
	SecretMounts        []SecretMountBinding `json:"secretMounts,omitempty"`
	ReviewedDigest      string               `json:"reviewedDigest,omitempty"`
	HasExecStartupProbe bool                 `json:"hasExecStartupProbe,omitempty"`
}

// EffectiveSecretMountBindings returns bindings for every confirmed Secret mount,
// synthesizing the single legacy Telemetry binding when SecretMounts is empty.
func (b TemplateBinding) EffectiveSecretMountBindings() []SecretMountBinding {
	if len(b.SecretMounts) > 0 {
		return b.SecretMounts
	}
	if b.Policy.Telemetry != nil {
		return []SecretMountBinding{{
			VolumeName:   b.Policy.Telemetry.VolumeName,
			SecretName:   b.Policy.Telemetry.SecretName,
			SecretUID:    b.SecretUID,
			VolumeDigest: b.VolumeDigest,
			MountDigest:  b.MountDigest,
		}}
	}
	return nil
}

// SecretMountBindingFor looks up a confirmed SecretMountBinding by volumeName.
func (b TemplateBinding) SecretMountBindingFor(volumeName string) (SecretMountBinding, bool) {
	for _, entry := range b.EffectiveSecretMountBindings() {
		if entry.VolumeName == volumeName {
			return entry, true
		}
	}
	return SecretMountBinding{}, false
}

// CloneSecretMountBindings returns a shallow copy of SecretMountBinding slices.
func CloneSecretMountBindings(in []SecretMountBinding) []SecretMountBinding {
	return slices.Clone(in)
}

type TemplateChange struct {
	PreviousDigest string `json:"previousDigest"`
	ProposedDigest string `json:"proposedDigest"`
}
