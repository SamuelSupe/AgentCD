package v1alpha1

import "time"

// Application is an operator-owned DeliveryApplication spec. Its name is
// namespace.app in the controller namespace. The artifact catalog is public
// to target readers and must contain no credentials.
type Application struct {
	Approval       ApprovalPolicy  `json:"approval,omitzero"`
	ArtifactPolicy ArtifactPolicy  `json:"artifactPolicy,omitzero"`
	Retention      Retention       `json:"retention,omitzero"`
	Patrol         PatrolPolicy    `json:"patrol,omitzero"`
	ServicePort    int             `json:"servicePort,omitempty"`
	Target         Target          `json:"target"`
	Strategy       string          `json:"strategy"`
	Slots          []Slot          `json:"slots"`
	Service        string          `json:"service"`
	PreviewService string          `json:"previewService"`
	Container      string          `json:"container"`
	Port           int             `json:"port"`
	Secret         string          `json:"secret,omitempty"`
	Route          *GatewayRoute   `json:"route,omitempty"`
	Percentages    []int           `json:"percentages,omitempty"`
	MinReady       int             `json:"minReady"`
	DrainSeconds   int             `json:"drainSeconds"`
	ArtifactSource *ArtifactSource `json:"artifactSource,omitempty"`
	Versions       []Artifact      `json:"versions"`
	Risk           RiskPolicy      `json:"risk"`
}
type Slot struct {
	Deployment string `json:"deployment"`
	Track      string `json:"track"`
}
type Artifact struct {
	Version   string            `json:"version"`
	Image     string            `json:"image"`
	Replicas  int               `json:"replicas"`
	ConfigMap string            `json:"configMap,omitempty"`
	Config    map[string]string `json:"config,omitempty"`
}

// ArtifactSource is an administrator-owned template. Registrars can only
// supply a version and immutable digest, never arbitrary deployment fields.
type ArtifactSource struct {
	Repository string            `json:"repository"`
	TagPattern string            `json:"tagPattern"`
	Replicas   int               `json:"replicas"`
	ConfigMap  string            `json:"configMap,omitempty"`
	Config     map[string]string `json:"config,omitempty"`
}

// Registration pins an image without duplicating the template in every row.
// A changed template cannot reinterpret an existing registration.
type Registration struct {
	ConfigMap      string    `json:"configMap,omitempty"`
	Version        string    `json:"version"`
	Digest         string    `json:"digest"`
	ArtifactDigest string    `json:"artifactDigest"`
	Origin         string    `json:"origin"`
	At             time.Time `json:"registeredAt"`
	RunID          string    `json:"runId,omitempty"`
}

type RiskPolicy struct {
	OnBreach               string `json:"onBreach"`
	DecisionTimeoutSeconds int    `json:"decisionTimeoutSeconds"`
	OnDecisionTimeout      string `json:"onDecisionTimeout"`
	MaxStepPercent         int    `json:"maxStepPercent"`
	MaxReplicas            int    `json:"maxReplicas"`
	MaxScaleDelta          int    `json:"maxScaleDelta"`
	MaxChangedResources    int    `json:"maxChangedResources"`
}

func (a Application) PublicPort() int {
	if a.ServicePort != 0 {
		return a.ServicePort
	}
	return a.Port
}

// Adoption only stores fingerprints, never a copy of a live Pod template.
type Adoption struct {
	Resources             []Baseline `json:"resources"`
	ServiceSelectorDigest string     `json:"serviceSelectorDigest"`
}

// AdoptionCandidate is an authorized observation of a declared slot. A
// matching image still needs a complete ownership, health and traffic check.
type AdoptionCandidate struct {
	Slot             Slot     `json:"slot"`
	UID              string   `json:"uid"`
	Image            string   `json:"image"`
	Replicas         int      `json:"replicas"`
	Ready            bool     `json:"ready"`
	MatchingVersions []string `json:"matchingVersions"`
}

type AdoptPlan struct {
	Target        Target     `json:"target"`
	Stable        VersionRef `json:"stable"`
	AppDigest     string     `json:"appDigest"`
	PreviewDigest string     `json:"previewDigest,omitempty"`
	Allowed       bool       `json:"allowed"`
}
type OriginalBackend struct {
	DeploymentUID  string `json:"deploymentUid"`
	SelectorDigest string `json:"selectorDigest"`
}

type VersionRef struct {
	Adopted        *Adoption `json:"adopted,omitempty"`
	Version        string    `json:"version"`
	Image          string    `json:"image"`
	Replicas       int       `json:"replicas"`
	ConfigMap      string    `json:"configMap,omitempty"`
	ConfigDigest   string    `json:"configDigest,omitempty"`
	ArtifactDigest string    `json:"artifactDigest"`
	Slot           Slot      `json:"slot"`
	RunID          string    `json:"runId"`
}
type ApplicationState struct {
	Mode           string      `json:"mode"`
	Generation     int64       `json:"generation"`
	Stable         *VersionRef `json:"stable,omitempty"`
	Previous       *VersionRef `json:"previous,omitempty"`
	RecoveryRun    string      `json:"recoveryRunId,omitempty"`
	TopologyDigest string      `json:"topologyDigest,omitempty"`
	LastRelease    string      `json:"lastReleaseId,omitempty"`
}

// ReleaseRecord is bound by the controller, never accepted from an Agent.
// The source and candidate stay fixed even after promotion or restart.
type ReleaseRecord struct {
	FinalOutcome      *DeliveryOutcome `json:"finalOutcome,omitempty"`
	RollbackLimits    []RollbackLimit  `json:"rollbackLimits,omitempty"`
	ApprovalPolicy    ApprovalPolicy   `json:"approvalPolicy,omitzero"`
	Approval          *Approval        `json:"approval,omitempty"`
	ArtifactPolicy    ArtifactPolicy   `json:"artifactPolicy,omitzero"`
	Parent            string           `json:"previousReleaseId,omitempty"`
	PromotedAt        *time.Time       `json:"promotedAt,omitempty"`
	RestoredAt        *time.Time       `json:"restoredAt,omitempty"`
	ApplicationDigest string           `json:"applicationDigest"`
	TopologyDigest    string           `json:"topologyDigest"`
	Generation        int64            `json:"baseGeneration"`
	Strategy          string           `json:"strategy"`
	Stable            *VersionRef      `json:"stable,omitempty"`
	Candidate         VersionRef       `json:"candidate"`
	Risk              RiskPolicy       `json:"risk"`
	Result            string           `json:"result,omitempty"`
	Incident          *Incident        `json:"incident,omitempty"`
	Protection        *Protection      `json:"protection,omitempty"`
}

// Protection preserves the original decision deadline through handoffs.
// A hold on public traffic outside a gate has its own bounded clock.
type Protection struct {
	Phase     string    `json:"phase"`
	StepID    string    `json:"stepId"`
	StartedAt time.Time `json:"startedAt"`
	Deadline  time.Time `json:"deadline"`
}

type Incident struct {
	At     time.Time `json:"at"`
	StepID string    `json:"stepId"`
	Code   string    `json:"code"`
	Action string    `json:"action"`
	Reason string    `json:"reason"`
}
