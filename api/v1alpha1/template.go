package v1alpha1

// TemplatePolicy explicitly names the additions that can be confirmed on
// the main container. It does not instruct AgentCD to patch a workload.
type TemplatePolicy struct {
	StartupProbe     *HTTPStartupProbe `json:"startupProbe,omitempty"`
	ExecStartupProbe *ExecStartupProbe `json:"execStartupProbe,omitempty"`
	Telemetry        *TelemetryMount   `json:"telemetry,omitempty"`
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
	VolumeName string `json:"volumeName"`
	SecretName string `json:"secretName"`
	MountPath  string `json:"mountPath"`
}

// TemplateBinding remains part of a stable version after the declaration
// changes. It stores public configuration and identity, never Secret data.
type TemplateBinding struct {
	Policy       TemplatePolicy `json:"policy"`
	SecretUID    string         `json:"secretUid,omitempty"`
	ProbeDigest  string         `json:"probeDigest,omitempty"`
	VolumeDigest string         `json:"volumeDigest,omitempty"`
	MountDigest  string         `json:"mountDigest,omitempty"`
}

type TemplateChange struct {
	PreviousDigest string `json:"previousDigest"`
	ProposedDigest string `json:"proposedDigest"`
}
