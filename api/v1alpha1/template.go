package v1alpha1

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

// TemplatePolicy explicitly names the additions that can be confirmed on
// the main container. It does not instruct AgentCD to patch a workload.
type TemplatePolicy struct {
	StartupProbe     *HTTPStartupProbe `json:"startupProbe,omitempty"`
	ExecStartupProbe *ExecStartupProbe `json:"execStartupProbe,omitempty"`
	Telemetry        *TelemetryMount   `json:"telemetry,omitempty"`
	ReviewedDigest   string            `json:"reviewedDigest,omitempty"`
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

type TelemetryMount struct {
	VolumeName  string `json:"volumeName"`
	SecretName  string `json:"secretName"`
	MountPath   string `json:"mountPath"`
	DefaultMode *int   `json:"defaultMode,omitempty"`
	ItemsDigest string `json:"itemsDigest,omitempty"`
}

// Clone returns a deep copy of the TelemetryMount, detaching DefaultMode.
func (m TelemetryMount) Clone() *TelemetryMount {
	cp := m
	if m.DefaultMode != nil {
		mode := *m.DefaultMode
		cp.DefaultMode = &mode
	}
	return &cp
}

// Equal compares two TelemetryMount values by content, including *DefaultMode.
func (m TelemetryMount) Equal(other TelemetryMount) bool {
	if m.VolumeName != other.VolumeName || m.SecretName != other.SecretName ||
		m.MountPath != other.MountPath || m.ItemsDigest != other.ItemsDigest {
		return false
	}
	if m.DefaultMode == nil || other.DefaultMode == nil {
		return m.DefaultMode == other.DefaultMode
	}
	return *m.DefaultMode == *other.DefaultMode
}

// TemplateBinding remains part of a stable version after the declaration
// changes. It stores public configuration and identity, never Secret data.
type TemplateBinding struct {
	PodTemplate *ArtifactPodTemplate `json:"podTemplate,omitempty"`

	Policy              TemplatePolicy `json:"policy"`
	SecretUID           string         `json:"secretUid,omitempty"`
	ProbeDigest         string         `json:"probeDigest,omitempty"`
	VolumeDigest        string         `json:"volumeDigest,omitempty"`
	MountDigest         string         `json:"mountDigest,omitempty"`
	ReviewedDigest      string         `json:"reviewedDigest,omitempty"`
	HasExecStartupProbe bool           `json:"hasExecStartupProbe,omitempty"`
}

type TemplateChange struct {
	PreviousDigest string `json:"previousDigest"`
	ProposedDigest string `json:"proposedDigest"`
}
