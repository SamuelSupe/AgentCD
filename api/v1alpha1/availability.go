package v1alpha1

import "time"

type ArtifactPolicy struct {
	Mode            string `json:"mode,omitempty"`
	IntervalSeconds int    `json:"intervalSeconds,omitempty"`
}

type ArtifactCheck struct {
	Role         string `json:"role"`
	Version      string `json:"version"`
	Image        string `json:"image"`
	ConfigMap    string `json:"configMap,omitempty"`
	ImageStatus  string `json:"imageStatus"`
	ConfigStatus string `json:"configStatus"`
	SourceRunID  string `json:"sourceRunId,omitempty"`
	Ready        bool   `json:"ready"`
}

// Rollback refers to the release the current head can actually reverse to.
// After a rollback this may differ from ApplicationState.Previous.
type Readiness struct {
	RollbackScope  string          `json:"rollbackScope"`
	RollbackLimits []RollbackLimit `json:"rollbackLimits,omitempty"`
	Target         Target          `json:"target"`
	Mode           string          `json:"mode"`
	CheckedAt      time.Time       `json:"checkedAt"`
	Generation     int64           `json:"generation"`
	Checks         []ArtifactCheck `json:"checks"`
	Ready          bool            `json:"ready"`
	RollbackReady  bool            `json:"rollbackReady"`
	RollbackReason string          `json:"rollbackReason,omitempty"`
}

type ArtifactProof struct {
	Key       string    `json:"key"`
	CheckedAt time.Time `json:"checkedAt"`
}
