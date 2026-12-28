package v1alpha1

// DeliveryOutcome describes the run at its checkpoint. StableVersion and
// resourceVerification refer to this checkpoint, never to a later live inspection.
type DeliveryOutcome struct {
	ExternalTaskID         string `json:"externalTaskId,omitempty"`
	PreviousVersion        string `json:"previousVersion,omitempty"`
	DurationSeconds        int64  `json:"durationSeconds"`
	ResourceVerification   string `json:"resourceVerification"`
	BusinessVerdict        string `json:"businessVerdict"`
	VerdictSource          string `json:"verdictSource,omitempty"`
	DeliveryOutcome        string `json:"deliveryOutcome"`
	RequestedVersion       string `json:"requestedVersion,omitempty"`
	StableVersion          string `json:"stableVersion,omitempty"`
	Recovery               string `json:"recovery"`
	RequiresAction         bool   `json:"requiresAction"`
	Circuit                string `json:"circuit,omitempty"`
	RollbackScope          string `json:"rollbackScope,omitempty"`
	ExternalReviewRequired bool   `json:"externalReviewRequired,omitempty"`
}
