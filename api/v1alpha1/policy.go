package v1alpha1

// Each rule must authorize an entire action. Grants from different rules cannot combine
// the identity from one rule with a template from another.
type Policy struct {
	Rules []Rule `json:"rules"`
}

// TrafficGate applies to a route's default candidate weight. A higher weight
// requires an external Agent to approve the preceding stage in the same run.
type TrafficGate struct {
	AfterPercent int `json:"afterPercent"`
}

// TrafficLimits binds roles as well as names, so exchanging the two
// backend names cannot turn a small canary into a full promotion.
type TrafficLimits struct {
	StableService    string       `json:"stableService"`
	CandidateService string       `json:"candidateService"`
	MaxPercent       int          `json:"maxPercent"`
	Header           *HeaderMatch `json:"header,omitempty"`
	Gate             *TrafficGate `json:"gate,omitempty"`
}
type Rule struct {
	TrafficLimits *TrafficLimits      `json:"trafficLimits,omitempty"`
	Subjects      []string            `json:"subjects"`
	Namespaces    []string            `json:"namespaces"`
	Apps          []string            `json:"apps"`
	Actions       []string            `json:"actions"`
	Resources     map[string][]string `json:"resources,omitempty"`
	Images        []string            `json:"images,omitempty"`
	Hosts         []string            `json:"hosts,omitempty"`
	MaxReplicas   int                 `json:"maxReplicas,omitempty"`
	Jobs          []JobTemplate       `json:"jobs,omitempty"`
}

// JobTemplate is provisioned by an administrator. Only its name is an Agent input.
type JobTemplate struct {
	Effect          *JobEffect `json:"effect,omitempty"`
	Name            string     `json:"name"`
	Purpose         string     `json:"purpose"`
	Image           string     `json:"image"`
	ServiceAccount  string     `json:"serviceAccount"`
	Interpreter     string     `json:"interpreter"`
	Script          string     `json:"script"`
	Direct          bool       `json:"direct,omitempty"`
	BoundTarget     *Target    `json:"boundTarget,omitempty"`
	RequireEvidence bool       `json:"requireEvidence,omitempty"`
}
