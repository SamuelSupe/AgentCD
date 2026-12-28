package v1alpha1

// JobEffect is declared by the template owner. An external receipt is a
// reference verified by the authorized resolver, not by the Job exit code.
type JobEffect struct {
	Type          string `json:"type"`
	Reversibility string `json:"reversibility"`
	Verification  string `json:"verification"`
	Instructions  string `json:"instructions,omitempty"`
}

type TemplateRisk struct {
	Template string    `json:"template"`
	Effect   JobEffect `json:"effect"`
}

// RollbackLimit keeps the count and most recent operation per effect class.
// The complete evidence reference belongs to the operation's audit record.
type RollbackLimit struct {
	Type            string `json:"type"`
	Reversibility   string `json:"reversibility"`
	Count           int64  `json:"count"`
	RunID           string `json:"runId"`
	OperationID     string `json:"operationId"`
	Template        string `json:"template"`
	Status          string `json:"status"`
	ReceiptRecorded bool   `json:"receiptRecorded"`
}

const RollbackScope = "ManagedKubernetesOnly"
