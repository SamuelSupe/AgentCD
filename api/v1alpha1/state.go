package v1alpha1

import "time"

const (
	Managed   = "Managed"
	Delegated = "Delegated"
	Draining  = "Draining"
	Suspended = "Suspended"

	Ready     = "Ready"
	Started   = "Started"
	Waiting   = "Waiting"
	Succeeded = "Succeeded"
	Failed    = "Failed"
	Unknown   = "Unknown"

	Cancelled       = "Cancelled"
	Completed       = "Completed"
	Paused          = "Paused"
	WaitingDecision = "WaitingDecision"
	Running         = "Running"
)

type Handoff struct {
	Required     []string  `json:"requiredActions,omitempty"`
	To           string    `json:"to"`
	Subject      string    `json:"subject"`
	LeaseSeconds int       `json:"leaseSeconds,omitempty"`
	Revision     int       `json:"revision"`
	ResumeAt     *Position `json:"resumeAt,omitempty"`

	CancelActive bool   `json:"cancelActive,omitempty"`
	Reason       string `json:"reason,omitempty"`
}
type Assignment struct {
	Owner     string    `json:"owner"`
	OfferedTo string    `json:"offeredTo,omitempty"`
	Until     time.Time `json:"until"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason"`
}

type Control struct {
	Assignment    *Assignment `json:"assignment,omitempty"`
	Mode          string      `json:"mode"`
	Epoch         int64       `json:"epoch"`
	Holder        string      `json:"holder,omitempty"`
	LeaseUntil    *time.Time  `json:"leaseUntil,omitempty"`
	Handoff       *Handoff    `json:"handoff,omitempty"`
	Reason        string      `json:"reason,omitempty"`
	PolicyVersion string      `json:"policyVersion,omitempty"`
}
type Record struct {
	PolicyVersion string    `json:"policyVersion,omitempty"`
	Sequence      int64     `json:"sequence,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	EvidenceRefs  []string  `json:"evidenceRefs,omitempty"`
	At            time.Time `json:"at"`
	Subject       string    `json:"subject"`
	Event         string    `json:"event"`
	Epoch         int64     `json:"epoch"`
	Revision      int       `json:"revision"`
	RequestID     string    `json:"requestId,omitempty"`
	Detail        string    `json:"detail,omitempty"`
}

// Patch contains only managed field values. Missing Kubernetes fields have a nil value.
type Patch map[string]any
type Change struct {
	Drain           *Drain   `json:"drain,omitempty"`
	Resource        Resource `json:"resource"`
	UID             string   `json:"uid,omitempty"`
	ResourceVersion string   `json:"resourceVersion,omitempty"`
	Created         bool     `json:"created,omitempty"`
	Before          Patch    `json:"before,omitempty"`
	After           Patch    `json:"after,omitempty"`
	Container       string   `json:"container,omitempty"`
	Remove          bool     `json:"remove,omitempty"`
	CreatedDigest   string   `json:"createdDigest,omitempty"`
	// Marker identifies an observed write, including a write whose response was lost.
	Marker string `json:"marker"`
}
type Operation struct {
	TemplateDigest string         `json:"templateDigest,omitempty"`
	ObservedUID    string         `json:"observedUid,omitempty"`
	ID             string         `json:"operationId"`
	Type           string         `json:"type"`
	State          string         `json:"state"`
	StartedAt      time.Time      `json:"startedAt"`
	EndedAt        *time.Time     `json:"endedAt,omitempty"`
	Deadline       *time.Time     `json:"deadline,omitempty"`
	PolicyVersion  string         `json:"policyVersion,omitempty"`
	Sent           bool           `json:"dispatched,omitempty"`
	Change         *Change        `json:"change,omitempty"`
	Job            *JobStatus     `json:"job,omitempty"`
	Result         map[string]any `json:"result,omitempty"`
	Code           string         `json:"code,omitempty"`
	Message        string         `json:"message,omitempty"`
	Retryable      bool           `json:"retryable,omitempty"`
	Evidence       string         `json:"evidence,omitempty"`
}
type JobStatus struct {
	Effect          JobEffect  `json:"effect,omitzero"`
	Name            string     `json:"name"`
	UID             string     `json:"uid,omitempty"`
	ScriptDigest    string     `json:"scriptDigest"`
	Template        string     `json:"template"`
	Interpreter     string     `json:"interpreter"`
	Direct          bool       `json:"direct,omitempty"`
	Image           string     `json:"image"`
	Identity        string     `json:"identity"`
	Pod             string     `json:"pod,omitempty"`
	PodUID          string     `json:"podUid,omitempty"`
	ExitCode        *int       `json:"exitCode,omitempty"`
	CancelRequested bool       `json:"cancelRequested,omitempty"`
	Stopped         bool       `json:"stopped,omitempty"`
	Terminal        string     `json:"terminal,omitempty"`
	PodsObserved    int        `json:"podsObserved,omitempty"`
	CancelError     string     `json:"cancelError,omitempty"`
	RequireEvidence bool       `json:"requireEvidence,omitempty"`
	LastObserved    *time.Time `json:"lastObservedAt,omitempty"`
}
type Attempt struct {
	Review          *GateReview `json:"review,omitempty"`
	BusinessVerdict string      `json:"businessVerdict,omitempty"`
	Operation
	ChangedAt      int64      `json:"changedAtSequence,omitempty"`
	DecidedBy      string     `json:"decidedBy,omitempty"`
	DecisionReason string     `json:"decisionReason,omitempty"`
	EvidenceRefs   []string   `json:"evidenceRefs,omitempty"`
	StepID         string     `json:"stepId"`
	Iteration      int        `json:"iteration"`
	Number         int        `json:"attempt"`
	Revision       int        `json:"revision"`
	Epoch          int64      `json:"controlEpoch"`
	Actor          string     `json:"actor"`
	Manual         bool       `json:"manual,omitempty"`
	RequestName    string     `json:"requestName,omitempty"`
	UndoOf         string     `json:"undoOf,omitempty"`
	RetryAt        *time.Time `json:"retryAt,omitempty"`
	OnFailure      string     `json:"onFailure,omitempty"`
	Decision       string     `json:"decision,omitempty"`
}

type Revision struct {
	RunID  string `json:"runId"`
	Number int    `json:"revision"`
	Author string `json:"author"`
	Plan   Plan   `json:"plan"`
}
type Restore struct {
	StartedAt   time.Time `json:"startedAt,omitzero"`
	RetryOf     string    `json:"retryOf,omitempty"`
	SourceRunID string    `json:"sourceRunId,omitempty"`
	Operations  []string  `json:"operations"`
	Actor       string    `json:"actor"`
	Cursor      int       `json:"cursor"`
	State       string    `json:"state"`
}
type Run struct {
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	Approval       *Approval      `json:"approval,omitempty"`
	Repair         *Repair        `json:"repair,omitempty"`
	Release        *ReleaseRecord `json:"release,omitempty"`
	AppMode        string         `json:"appMode,omitempty"`
	Baselines      []Baseline     `json:"baselines,omitempty"`
	Sequence       int64          `json:"sequence,omitempty"`
	HistoryFloor   int64          `json:"historyFloor,omitempty"`
	Archived       bool           `json:"archived,omitempty"`
	ID             string         `json:"runId"`
	Target         Target         `json:"target"`
	Subject        string         `json:"subject"`
	State          string         `json:"runState"`
	Revision       int            `json:"appliedRevision"`
	Revisions      []string       `json:"revisions"`
	Plan           Plan           `json:"plan"`
	Control        Control        `json:"control"`
	Steps          []Attempt      `json:"steps"`
	History        []Record       `json:"history,omitempty"`
	Restore        *Restore       `json:"rollback,omitempty"`
	Created        time.Time      `json:"createdAt"`
	EndedAt        *time.Time     `json:"endedAt,omitempty"`
}

func (r *Run) Finished() bool { return r.EndedAt != nil }
func (r *Run) Find(id string) *Attempt {
	for i := range r.Steps {
		if r.Steps[i].ID == id {
			return &r.Steps[i]
		}
	}
	return nil
}
func (r *Run) Operation(id string) *Operation {
	for i := range r.Steps {
		a := &r.Steps[i]
		if a.ID == id {
			return &a.Operation
		}
	}
	return nil
}
func (r *Run) Event(now time.Time, actor, event, id, detail string) {
	if len(r.History) >= 128 {
		r.HistoryFloor = r.History[len(r.History)-128].Sequence
		r.History = r.History[len(r.History)-127:]
	}
	r.History = append(r.History, Record{Sequence: r.Sequence + 1, At: now, Subject: actor, Event: event, Epoch: r.Control.Epoch, Revision: r.Revision, RequestID: id, Detail: detail})
}
func (r *Run) Blockers() []string {
	var ids []string
	for _, a := range r.Steps {
		if a.State == Started || a.State == Unknown {
			ids = append(ids, a.ID)
		}
	}
	return ids
}

type TargetState struct {
	RollbackLimits  []RollbackLimit   `json:"rollbackLimits,omitempty"`
	Approval        *Approval         `json:"approval,omitempty"`
	Readiness       *Readiness        `json:"readiness,omitempty"`
	FailedRepair    string            `json:"failedRepair,omitempty"`
	PinHistory      PinHistory        `json:"pinHistory,omitzero"`
	Feed            EventLog          `json:"feed,omitzero"`
	Inspection      *Inspection       `json:"inspection,omitempty"`
	OpenDrift       string            `json:"openDrift,omitempty"`
	CapacityWarning bool              `json:"capacityWarning,omitempty"`
	HistoryFloor    string            `json:"historyFloor,omitempty"`
	AdoptionClaims  []Resource        `json:"adoptionClaims,omitempty"`
	Catalog         []Registration    `json:"catalog,omitempty"`
	TraceParent     string            `json:"traceParent,omitempty"`
	Application     *ApplicationState `json:"application,omitempty"`
	Run             *Run              `json:"run,omitempty"`
	Pending         *Receipt          `json:"pending,omitempty"`
	Cutoff          *time.Time        `json:"cutoff,omitempty"`
	RestoredAt      *time.Time        `json:"restoredAt,omitempty"`
}
type Binding struct {
	Target   Target   `json:"target"`
	Resource Resource `json:"resource"`
}
type BindingState struct {
	Config     *ConfigProof     `json:"config,omitempty"`
	Original   *OriginalBackend `json:"original,omitempty"`
	RetiredUID string           `json:"retiredUid,omitempty"`
	UID        string           `json:"uid,omitempty"`
}
type RunRef struct {
	ID      string `json:"runId"`
	Target  Target `json:"target"`
	Subject string `json:"subject"`
}
type Response struct {
	ExternalTaskID string           `json:"externalTaskId,omitempty"`
	Archived       bool             `json:"archived,omitempty"`
	Mode           string           `json:"controlMode,omitempty"`
	LeaseUntil     *time.Time       `json:"leaseUntil,omitempty"`
	Cursor         string           `json:"cursor,omitempty"`
	Finished       *bool            `json:"finished,omitempty"`
	Outcome        *DeliveryOutcome `json:"outcome,omitempty"`
	RollbackLimits []RollbackLimit  `json:"rollbackLimits,omitempty"`
	RequestID      string           `json:"requestId,omitempty"`
	Expires        *time.Time       `json:"expiresAt,omitempty"`
	Replayed       bool             `json:"replayed"`
	CommandState   string           `json:"commandState,omitempty"`
	OperationID    string           `json:"operationId,omitempty"`
	RunID          string           `json:"runId"`
	RunState       string           `json:"runState,omitempty"`
	Revision       int              `json:"appliedRevision,omitempty"`
	Epoch          int64            `json:"controlEpoch,omitempty"`
	Active         []string         `json:"activeSteps,omitempty"`
	Blockers       []string         `json:"blockingOperations,omitempty"`
	Next           []string         `json:"nextActions,omitempty"`
	Run            *Run             `json:"run,omitempty"`
}
