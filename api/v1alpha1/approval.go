package v1alpha1

import "time"

// Policy is owned by the environment administrator. Change windows are
// daily UTC intervals, inclusive at the start and exclusive at the end.
type ApprovalPolicy struct {
	Mode       string `json:"mode,omitempty"`
	TTLSeconds int    `json:"ttlSeconds,omitempty"`
	StartUTC   string `json:"startUTC,omitempty"`
	EndUTC     string `json:"endUTC,omitempty"`
}

func (p ApprovalPolicy) Required() int {
	switch p.Mode {
	case "dual":
		return 2
	case "independent":
		return 1
	default:
		return 0
	}
}

func (p ApprovalPolicy) Open(now time.Time) bool {
	if p.StartUTC == "" && p.EndUTC == "" {
		return true
	}
	at := now.UTC().Format("15:04")
	if p.StartUTC > p.EndUTC {
		return at >= p.StartUTC || at < p.EndUTC
	}
	return at >= p.StartUTC && at < p.EndUTC
}

type Vote struct {
	EvidenceRefs  []string  `json:"evidenceRefs,omitempty"`
	Reviewer      string    `json:"reviewer"`
	Mode          string    `json:"mode"`
	Reason        string    `json:"reason"`
	PolicyVersion string    `json:"policyVersion"`
	At            time.Time `json:"at"`
}

type ChangeSummary struct {
	Resource string   `json:"resource"`
	Effect   string   `json:"effect"`
	UID      string   `json:"uid,omitempty"`
	Fields   []string `json:"fields,omitempty"`
}

// The immutable portion of an approval includes the exact preview digest,
// submitting identity, stated evidence and expiry. Votes are separate.
type Proposal struct {
	ID             string          `json:"id"`
	Target         Target          `json:"target"`
	Scope          string          `json:"scope"`
	Subject        string          `json:"subject"`
	PolicyVersion  string          `json:"policyVersion"`
	ReleaseVersion string          `json:"releaseVersion,omitempty"`
	PreviewDigest  string          `json:"previewDigest"`
	EvidenceRefs   []string        `json:"evidenceRefs"`
	Reason         string          `json:"reason"`
	Image          string          `json:"image,omitempty"`
	ConfigDigest   string          `json:"configDigest,omitempty"`
	Changes        []ChangeSummary `json:"changes"`
	Policy         ApprovalPolicy  `json:"policy"`
	CreatedAt      time.Time       `json:"createdAt"`
	Deadline       time.Time       `json:"deadline"`
}

type Approval struct {
	Proposal
	Digest     string `json:"approvalDigest"`
	Status     string `json:"status"`
	Votes      []Vote `json:"votes,omitempty"`
	ConsumedBy string `json:"consumedBy,omitempty"`
}

type GateReview struct {
	StepID    string     `json:"stepId"`
	Iteration int        `json:"iteration"`
	Digest    string     `json:"approvalDigest"`
	Required  int        `json:"required"`
	Votes     []Vote     `json:"votes,omitempty"`
	Status    string     `json:"status"`
	Deadline  *time.Time `json:"deadline,omitempty"`
}
