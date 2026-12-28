package v1alpha1

type GatewayRoute struct {
	Name    string `json:"name"`
	Gateway string `json:"gateway"`
	Host    string `json:"host"`
	Path    string `json:"path"`
}

type Traffic struct {
	Gateway          string `json:"gateway"`
	StableService    string `json:"stableService"`
	CandidateService string `json:"candidateService"`
	// A matching header takes precedence over the default percentage.
	Header  *HeaderMatch `json:"header,omitempty"`
	Percent *int         `json:"percent"`
}

type HeaderMatch struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type Availability struct {
	Service  string `json:"service"`
	MinReady int    `json:"minReady"`
}

// Drain is attached to the original route write so historical rollback
// follows the same retirement rule, even after later rollouts.
type Drain struct {
	Seconds int `json:"seconds"`
}

type Finding struct {
	StepID   string `json:"stepId,omitempty"`
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}
type Impact struct {
	ImageDigest      string   `json:"imageDigest,omitempty"`
	ConfigDigest     string   `json:"configDigest,omitempty"`
	StepID           string   `json:"stepId"`
	Type             string   `json:"type"`
	Resource         string   `json:"resource,omitempty"`
	UID              string   `json:"uid,omitempty"`
	Effect           string   `json:"effect"`
	Recovery         string   `json:"recovery"`
	Before           Patch    `json:"before,omitempty"`
	After            Patch    `json:"after,omitempty"`
	AffectedServices []string `json:"affectedServices,omitempty"`
	PolicyVersion    string   `json:"policyVersion,omitempty"`
}

// Baseline pins the object identity and desired state read by preview.
// A missing UID means that the resource must still be absent.
type Baseline struct {
	Resource Resource `json:"resource"`
	UID      string   `json:"uid,omitempty"`
	Digest   string   `json:"digest,omitempty"`
}
type Preview struct {
	TemplateRisks []TemplateRisk `json:"optionalTemplateRisks,omitempty"`
	RollbackScope string         `json:"rollbackScope"`
	Release       *ReleaseRecord `json:"release,omitempty"`
	Baselines     []Baseline     `json:"baselines,omitempty"`
	Target        Target         `json:"target"`
	Plan          Plan           `json:"plan"`
	Allowed       bool           `json:"allowed"`
	PreviewDigest string         `json:"previewDigest,omitempty"`
	Impacts       []Impact       `json:"impacts"`
	Findings      []Finding      `json:"findings"`
}

func (p *Preview) Add(step, severity, code, message string) {
	p.Findings = append(p.Findings, Finding{StepID: step, Severity: severity, Code: code, Message: message})
	if severity == "block" {
		p.Allowed = false
	}
}
