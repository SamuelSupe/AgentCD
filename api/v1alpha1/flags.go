package v1alpha1

import (
	"slices"
	"strings"
	"time"
)

const (
	// Vendor-neutral Feature Flag actions.
	FlagActionEnable  = "enable"
	FlagActionDisable = "disable"
	FlagActionRollout = "rollout"
	FlagActionRestore = "restore"

	// Vendor-neutral Feature Flag off-mode semantics.
	FlagOffModeFixed      = "fixed"
	FlagOffModeSDKDefault = "sdkDefault"

	// Vendor-neutral Feature Flag operation states returned by FlagProvider adapters.
	FlagOpPending   = "Pending"
	FlagOpCommitted = "Committed"
	FlagOpRejected  = "Rejected"
	FlagOpExpired   = "Expired"
	FlagOpNoChange  = "NoChange"
	FlagOpUnknown   = "Unknown"

	MaxFlagRolloutStages = 7
)

// FlagBinding declares an administrator-bound Feature Flag attached to an Application.
// The schema is strictly vendor-neutral: Provider selects a registered adapter
// (e.g. "guance") and ConnectionRef points to control-plane-only credentials.
type FlagBinding struct {
	Name           string   `json:"name"`
	Provider       string   `json:"provider"`
	ConnectionRef  string   `json:"connectionRef"`
	Scope          string   `json:"scope"`
	Environment    string   `json:"environment"`
	FlagKey        string   `json:"flagKey"`
	RuleID         string   `json:"ruleId,omitempty"`
	TargetVariant  string   `json:"targetVariant,omitempty"`
	AllowedActions []string `json:"allowedActions,omitempty"`
}

// FlagSnapshot is the authoritative vendor-neutral state read from a FlagProvider.
type FlagSnapshot struct {
	Scope           string     `json:"scope"`
	Environment     string     `json:"environment"`
	FlagKey         string     `json:"flagKey"`
	Enabled         bool       `json:"enabled"`
	OffMode         string     `json:"offMode,omitempty"`
	Revision        string     `json:"revision"`
	ETag            string     `json:"etag"`
	RuleID          string     `json:"ruleId,omitempty"`
	TargetVariant   string     `json:"targetVariant,omitempty"`
	RulePercent     *int       `json:"rulePercent,omitempty"`
	RestorableUntil *time.Time `json:"restorableUntil,omitempty"`
	ObservedAt      time.Time  `json:"observedAt"`
}

// FlagActionRequest is the idempotent, bounded write sent to a FlagProvider.
type FlagActionRequest struct {
	RequestID       string    `json:"requestId"`
	Scope           string    `json:"scope"`
	Environment     string    `json:"environment"`
	FlagKey         string    `json:"flagKey"`
	RuleID          string    `json:"ruleId,omitempty"`
	TargetVariant   string    `json:"targetVariant,omitempty"`
	Action          string    `json:"action"`
	TargetPercent   *int      `json:"targetPercent,omitempty"`
	RestoreRevision string    `json:"restoreRevision,omitempty"`
	ExpectedETag    string    `json:"expectedEtag"`
	ExpiresAt       time.Time `json:"expiresAt"`
	Reason          string    `json:"reason,omitempty"`
}

// FlagOperationReceipt is the provider-normalized receipt for a single external write.
type FlagOperationReceipt struct {
	RequestID          string     `json:"requestId"`
	ProviderOpID       string     `json:"providerOpId,omitempty"`
	Scope              string     `json:"scope"`
	Environment        string     `json:"environment"`
	FlagKey            string     `json:"flagKey"`
	Action             string     `json:"action"`
	State              string     `json:"state"`
	Revision           string     `json:"revision,omitempty"`
	ETag               string     `json:"etag,omitempty"`
	DistributionStatus string     `json:"distributionStatus,omitempty"`
	ErrorCode          string     `json:"errorCode,omitempty"`
	RestorableUntil    *time.Time `json:"restorableUntil,omitempty"`
	ServerTime         *time.Time `json:"serverTime,omitempty"`
}

// IsTerminalFlagOpState reports whether state is an irreversible terminal provider state.
func IsTerminalFlagOpState(state string) bool {
	return state == FlagOpCommitted || state == FlagOpRejected || state == FlagOpExpired || state == FlagOpNoChange
}

// FlagWriteAttempt captures the minimal durable record for one external flag write.
type FlagWriteAttempt struct {
	RequestID          string     `json:"requestId"`
	Action             string     `json:"action"`
	TargetPercent      *int       `json:"targetPercent,omitempty"`
	RestoreRevision    string     `json:"restoreRevision,omitempty"`
	ExpectedETag       string     `json:"expectedEtag"`
	ExpiresAt          time.Time  `json:"expiresAt"`
	DispatchedAt       *time.Time `json:"dispatchedAt,omitempty"`
	State              string     `json:"state"`
	ResultRevision     string     `json:"resultRevision,omitempty"`
	ResultETag         string     `json:"resultEtag,omitempty"`
	DistributionStatus string     `json:"distributionStatus,omitempty"`
	ErrorCode          string     `json:"errorCode,omitempty"`
}

// FlagPlan is the read-only preview and immutable approval payload for flag_plan / flag_submit.
type FlagPlan struct {
	Target              Target         `json:"target"`
	Binding             FlagBinding    `json:"binding"`
	AppGeneration       int64          `json:"appGeneration"`
	AppStableVersion    string         `json:"appStableVersion,omitempty"`
	Action              string         `json:"action"`
	Stages              []int          `json:"stages,omitempty"`
	SourceRunID         string         `json:"sourceRunId,omitempty"`
	Baseline            FlagSnapshot   `json:"baseline"`
	AutoRestoreApproved bool           `json:"autoRestoreApproved,omitempty"`
	Allowed             bool           `json:"allowed"`
	PreviewDigest       string         `json:"previewDigest,omitempty"`
	Findings            []Finding      `json:"findings,omitempty"`
	ApprovalPolicy      ApprovalPolicy `json:"approvalPolicy,omitzero"`
}

// FlagRecord captures durable vendor-neutral Feature Flag execution state on a WorkflowRun.
type FlagRecord struct {
	Binding          FlagBinding        `json:"binding"`
	AppGeneration    int64              `json:"appGeneration"`
	Action           string             `json:"action"`
	Stages           []int              `json:"stages,omitempty"`
	BaselineRevision string             `json:"baselineRevision"`
	BaselineETag     string             `json:"baselineEtag"`
	RestorableUntil  *time.Time         `json:"restorableUntil,omitempty"`
	InitialEnabled   bool               `json:"initialEnabled"`
	InitialPercent   *int               `json:"initialPercent,omitempty"`
	CurrentStage     int                `json:"currentStage,omitempty"`
	VerifiedRevision string             `json:"verifiedRevision,omitempty"`
	VerifiedETag     string             `json:"verifiedEtag,omitempty"`
	VerifiedAt       *time.Time         `json:"verifiedAt,omitempty"`
	Writes           []FlagWriteAttempt `json:"writes,omitempty"`
	RestoreSourceRun string             `json:"restoreSourceRun,omitempty"`
	Result           string             `json:"result,omitempty"`
}

// ValidFlagAction reports whether action is a recognized vendor-neutral Feature Flag action.
func ValidFlagAction(action string) bool {
	return action == FlagActionEnable || action == FlagActionDisable || action == FlagActionRollout || action == FlagActionRestore
}

func validFlagDNSLabel(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		alnum := ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9'
		if !alnum && (ch != '-' || i == 0 || i == len(s)-1) {
			return false
		}
	}
	return true
}

func validFlagDNSSubdomain(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	for part := range strings.SplitSeq(s, ".") {
		if !validFlagDNSLabel(part) {
			return false
		}
	}
	return true
}

func validFlagToken(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen || strings.TrimSpace(s) != s || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || strings.ContainsRune(`/\?#%`, r) {
			return false
		}
	}
	return true
}

// ValidateFlagBinding validates the structural bounds of a vendor-neutral FlagBinding.
func ValidateFlagBinding(b FlagBinding) error {
	if !validFlagDNSLabel(b.Name) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding name must be a valid DNS label (1..63 lowercase alphanumeric or '-')")
	}
	if !validFlagToken(b.Provider, 32) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding provider must be a safe non-empty identifier (1..32 chars)")
	}
	if !validFlagDNSSubdomain(b.ConnectionRef) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding connectionRef must be a valid DNS subdomain (1..253 chars)")
	}
	if !validFlagToken(b.Scope, 128) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding scope must be a safe non-empty identifier (1..128 chars)")
	}
	if !validFlagToken(b.Environment, 64) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding environment must be a safe non-empty identifier (1..64 chars)")
	}
	if !validFlagToken(b.FlagKey, 128) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding flagKey must be a safe non-empty identifier (1..128 chars)")
	}
	if b.RuleID != "" && !validFlagToken(b.RuleID, 128) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding ruleId must be a safe identifier (<= 128 chars)")
	}
	if b.TargetVariant != "" && !validFlagToken(b.TargetVariant, 128) {
		return Err(422, "INVALID_FLAG_BINDING", "flag binding targetVariant must be a safe identifier (<= 128 chars)")
	}
	for i, act := range b.AllowedActions {
		if !ValidFlagAction(act) || slices.Contains(b.AllowedActions[:i], act) {
			return Err(422, "INVALID_FLAG_BINDING", "invalid or duplicate allowedAction %q", act)
		}
	}
	return nil
}

// ValidateFlagRolloutStages enforces monotonic, duplicate-free, bounded percentage stages.
func ValidateFlagRolloutStages(current int, stages []int) error {
	if current < 0 || current > 100 {
		return Err(422, "INVALID_FLAG_PLAN", "current percentage must be in 0..100")
	}
	if len(stages) == 0 || len(stages) > MaxFlagRolloutStages {
		return Err(422, "INVALID_FLAG_PLAN", "rollout stages must contain 1..%d entries", MaxFlagRolloutStages)
	}
	dir := 0 // +1 increasing, -1 decreasing
	prev := current
	for _, pct := range stages {
		if pct < 0 || pct > 100 || pct == prev {
			return Err(422, "INVALID_FLAG_PLAN", "rollout stages must be distinct percentages in 0..100 differing from current %d", current)
		}
		stepDir := 1
		if pct < prev {
			stepDir = -1
		}
		if dir == 0 {
			dir = stepDir
		} else if stepDir != dir {
			return Err(422, "INVALID_FLAG_PLAN", "rollout stages must be strictly monotonic")
		}
		prev = pct
	}
	return nil
}
