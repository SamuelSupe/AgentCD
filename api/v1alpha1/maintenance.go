package v1alpha1

import "time"

// Retention is operator-owned. A zero limit selects the documented default.
// Live and recovery references take precedence over age and count.
type Retention struct {
	KeepVersions int  `json:"keepVersions,omitempty"`
	VersionDays  int  `json:"versionDays,omitempty"`
	WarnPercent  int  `json:"warnPercent,omitempty"`
	KeepRuns     int  `json:"keepRuns,omitempty"`
	HistoryDays  int  `json:"historyDays,omitempty"`
	ArchiveDays  int  `json:"archiveDays,omitempty"`
	CleanConfigs bool `json:"cleanConfigs,omitempty"`
}

type PatrolPolicy struct {
	Mode            string `json:"mode,omitempty"`
	IntervalSeconds int    `json:"intervalSeconds,omitempty"`
	GraceSeconds    int    `json:"graceSeconds,omitempty"`
}

// PinHistory is the immutable identity ledger for versions that left the
// active catalog. Only the last partial page travels with the target.
type PinHistory struct {
	Head  string         `json:"head,omitempty"`
	Count int            `json:"count,omitempty"`
	Tail  []Registration `json:"tail,omitempty"`
}

type RunSummary struct {
	ExternalTaskID string         `json:"externalTaskId,omitempty"`
	Subject        string         `json:"subject"`
	Kind           string         `json:"kind"`
	ID             string         `json:"runId"`
	State          string         `json:"runState"`
	Created        time.Time      `json:"createdAt"`
	Ended          time.Time      `json:"endedAt"`
	Digest         string         `json:"digest"`
	Revision       int            `json:"appliedRevision"`
	Revisions      []string       `json:"revisions,omitempty"`
	Release        *ReleaseRecord `json:"release,omitempty"`
	Restore        *Restore       `json:"rollback,omitempty"`
	Configs        []string       `json:"configs,omitempty"`
}

// Archive blocks are immutable. Artifact and event pages become visible only
// when the target status references them in the same CAS as the state change.
type Archive struct {
	Dead     []DeadLetter    `json:"dead,omitempty"`
	Target   Target          `json:"target"`
	Kind     string          `json:"kind"`
	Previous string          `json:"previous,omitempty"`
	Pins     []Registration  `json:"pins,omitempty"`
	Events   []DeliveryEvent `json:"events,omitempty"`
	Run      *RunSummary     `json:"run,omitempty"`
}

type PendingWork struct {
	Available      *bool      `json:"available,omitempty"`
	Tool           string     `json:"tool,omitempty"`
	Action         string     `json:"action,omitempty"`
	RequiresRole   string     `json:"requiresRole,omitempty"`
	ExternalTaskID string     `json:"externalTaskId,omitempty"`
	Type           string     `json:"type"`
	Status         string     `json:"status"`
	RunID          string     `json:"runId,omitempty"`
	OperationID    string     `json:"operationId,omitempty"`
	StepID         string     `json:"stepId,omitempty"`
	Iteration      int        `json:"iteration,omitempty"`
	Deadline       *time.Time `json:"deadline,omitempty"`
	Code           string     `json:"code,omitempty"`
	Digest         string     `json:"digest,omitempty"`
}

type DeliveryEvent struct {
	ExternalTaskID string     `json:"externalTaskId,omitempty"`
	OperationID    string     `json:"operationId,omitempty"`
	ID             string     `json:"id"`
	Sequence       int64      `json:"sequence"`
	Type           string     `json:"type"`
	At             time.Time  `json:"at"`
	RunID          string     `json:"runId,omitempty"`
	Version        string     `json:"version,omitempty"`
	Digest         string     `json:"digest,omitempty"`
	StepID         string     `json:"stepId,omitempty"`
	Iteration      int        `json:"iteration,omitempty"`
	Deadline       *time.Time `json:"deadline,omitempty"`
	Status         string     `json:"status,omitempty"`
	Code           string     `json:"code,omitempty"`
	Hook           string     `json:"hook,omitempty"`
}

type Subscription struct {
	Subject string   `json:"subject"`
	Name    string   `json:"name"`
	Types   []string `json:"types,omitempty"`
	Ack     int64    `json:"ack"`
}
type EventDelivery struct {
	Ack       int64     `json:"ack,omitempty"`
	Attempts  int       `json:"attempts,omitempty"`
	RetryAt   time.Time `json:"retryAt,omitzero"`
	LastError string    `json:"lastError,omitempty"`
}
type EventPage struct {
	Name string `json:"name"`
	End  string `json:"end"`
}
type EventLog struct {
	Webhook       WebhookState    `json:"webhook,omitzero"`
	FloorID       string          `json:"floorId,omitempty"`
	Sequence      int64           `json:"sequence,omitempty"`
	Floor         int64           `json:"floor,omitempty"`
	Pages         []EventPage     `json:"pages,omitempty"`
	Tail          []DeliveryEvent `json:"tail,omitempty"`
	Subscriptions []Subscription  `json:"subscriptions,omitempty"`
	Incidents     WebhookState    `json:"incidents,omitzero"`
}

// A difference is a bounded fact, never a Pod spec, credential or config value.
type Difference struct {
	HealthOnly  bool     `json:"healthOnly,omitempty"`
	Fingerprint string   `json:"fingerprint,omitempty"`
	Resource    Resource `json:"resource"`
	UID         string   `json:"uid,omitempty"`
	Field       string   `json:"field"`
	Expected    string   `json:"expected"`
	Actual      string   `json:"actual"`
	Repairable  bool     `json:"repairable"`
}
type PodVersion struct {
	Version   string `json:"version,omitempty"`
	Image     string `json:"image"`
	ConfigMap string `json:"configMap,omitempty"`
	Replicas  int    `json:"replicas"`
	Ready     int    `json:"ready"`
}

type RepairStep struct {
	Resource  Resource `json:"resource"`
	Operation string   `json:"operation"`
	Fields    []string `json:"fields"`
}

type Inspection struct {
	ObservedConfig   string       `json:"observedConfigMap,omitempty"`
	ObservedReplicas *int         `json:"observedReplicas,omitempty"`
	Running          []PodVersion `json:"running,omitempty"`
	RepairSteps      []RepairStep `json:"repairSteps,omitempty"`
	Health           string       `json:"health"`
	StableImage      string       `json:"stableImage,omitempty"`
	ObservedImage    string       `json:"observedImage,omitempty"`
	ObservedVersion  string       `json:"observedVersion,omitempty"`
	Generation       int64        `json:"generation,omitempty"`
	Target           Target       `json:"target"`
	Mode             string       `json:"mode"`
	Status           string       `json:"status"`
	StableVersion    string       `json:"stableVersion,omitempty"`
	StableRunID      string       `json:"stableRunId,omitempty"`
	CheckedAt        time.Time    `json:"checkedAt"`
	Since            time.Time    `json:"since"`
	Differences      []Difference `json:"differences"`
	Allowed          bool         `json:"allowed"`
	PreviewDigest    string       `json:"previewDigest,omitempty"`
	Blocked          string       `json:"blocked,omitempty"`
}
type Repair struct {
	PolicyVersion     string     `json:"policyVersion"`
	Preview           Inspection `json:"preview"`
	Actor             string     `json:"actor"`
	ApplicationDigest string     `json:"appDigest"`
	Deadline          time.Time  `json:"deadline"`
	Error             string     `json:"error,omitempty"`
}

// EventTypes is also the closed vocabulary for subscriptions and Webhooks.
var EventTypes = []string{"artifact.registered", "release.waiting_decision", "operation.waiting_decision", "application.drift", "application.health_changed", "release.circuit_opened", "release.completed", "recovery.failed", "application.repaired", "application.capacity_warning", "application.rollback_changed", "run.assignment_changed", "approval.requested", "approval.reviewed", "run.reviewed",
	"operation.resolution_required", "operation.completed", "run.intervention_required", "run.lease_expired", "release.recovery_required",
}

// ConfigProof is recorded only from the direct creation of an immutable,
// versioned ConfigMap in an application release. A GET cannot mint proof.
type ConfigProof struct {
	RunID        string    `json:"runId"`
	Marker       string    `json:"marker"`
	Digest       string    `json:"digest"`
	Created      time.Time `json:"createdAt"`
	CleanupAfter time.Time `json:"cleanupAfter,omitzero"`
}
