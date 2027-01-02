// Package flags defines the thin, vendor-neutral Provider boundary between the
// AgentCD Feature Flag workflow model and concrete external flag management
// platforms (such as Guance, LaunchDarkly, Unleash, or internal services).
//
// Controller integration is intentionally deferred until an adapter and end-to-end
// contract tests are wired; this package fixes the adapter boundary upfront so
// neither CRDs nor workflow state couple to a single vendor.
package flags

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/egress"
)

var (
	// ErrOperationNotFound indicates an authoritative provider query confirmed
	// no record exists for the queried requestId.
	ErrOperationNotFound = errors.New("flag_operation_not_found")
	// ErrPreconditionFailed indicates an ETag / revision conflict or concurrent edit.
	ErrPreconditionFailed = errors.New("flag_precondition_failed")
	// ErrProviderNotFound indicates no registered FlagProvider matches binding.Provider.
	ErrProviderNotFound = errors.New("flag_provider_not_found")
)

// Connection holds control-plane-resolved endpoint and credential material for a
// FlagProvider connection. Callers may never pass arbitrary URLs or tokens.
type Connection struct {
	Name           string
	BaseURL        string
	Token          string
	SigningSecret  string
	CAPEM          string
	UseSystemRoots bool
	Egress         egress.Policy
	Timeout        time.Duration
}

// FlagRef identifies one bound flag/rule/variant inside a provider scope.
type FlagRef struct {
	Scope         string
	Environment   string
	FlagKey       string
	RuleID        string
	TargetVariant string
}

// RefFromBinding projects a FlagBinding into a provider FlagRef.
func RefFromBinding(b v.FlagBinding) FlagRef {
	return FlagRef{
		Scope:         b.Scope,
		Environment:   b.Environment,
		FlagKey:       b.FlagKey,
		RuleID:        b.RuleID,
		TargetVariant: b.TargetVariant,
	}
}

// Provider is the minimal 3-operation boundary required by AgentCD's Feature Flag
// workflow engine. Each external platform implements only these methods; planning,
// approval, gating, idempotency, locking, and recovery live in the vendor-neutral
// control plane.
type Provider interface {
	// Type returns the canonical lowercase provider identifier (e.g. "guance").
	Type() string
	// GetFlag performs an authoritative (non-cached) read of the current flag state.
	GetFlag(ctx context.Context, conn Connection, ref FlagRef) (v.FlagSnapshot, error)
	// ApplyAction submits one conditional, idempotent write bounded by req.ExpectedETag
	// and req.ExpiresAt.
	ApplyAction(ctx context.Context, conn Connection, req v.FlagActionRequest) (v.FlagOperationReceipt, error)
	// GetOperation queries the durable receipt for a previously submitted requestId
	// during timeout/failover recovery. Returns ErrOperationNotFound on authoritative 404.
	GetOperation(ctx context.Context, conn Connection, ref FlagRef, requestID string) (v.FlagOperationReceipt, error)
}

func validFlagOpState(state string) bool {
	return state == v.FlagOpPending || state == v.FlagOpCommitted || state == v.FlagOpRejected ||
		state == v.FlagOpExpired || state == v.FlagOpNoChange || state == v.FlagOpUnknown
}

// VerifyReceipt checks that an external provider receipt matches the originally
// dispatched request identity and target before AgentCD trusts its state.
func VerifyReceipt(req v.FlagActionRequest, rec v.FlagOperationReceipt) error {
	if strings.TrimSpace(req.RequestID) == "" || strings.TrimSpace(req.Scope) == "" ||
		strings.TrimSpace(req.Environment) == "" || strings.TrimSpace(req.FlagKey) == "" ||
		!v.ValidFlagAction(req.Action) {
		return v.Err(422, "INVALID_FLAG_REQUEST", "dispatched flag action request has incomplete identity or invalid action")
	}
	if rec.RequestID != req.RequestID || rec.Scope != req.Scope ||
		rec.Environment != req.Environment || rec.FlagKey != req.FlagKey || rec.Action != req.Action {
		return v.Err(409, "FLAG_RECEIPT_MISMATCH", "provider receipt does not match dispatched request identity")
	}
	if !validFlagOpState(rec.State) {
		return v.Err(502, "INVALID_FLAG_RECEIPT", "provider receipt returned unrecognized state %q", rec.State)
	}
	return nil
}

// CanTreatNotFoundAsUncommitted implements the fail-closed recovery proof for an
// authoritative 404 response: a missing receipt proves non-execution ONLY when
// trusted provider server time has passed the request's ExpiresAt deadline while
// still inside the provider's guaranteed idempotency/receipt retention window.
func CanTreatNotFoundAsUncommitted(expiresAt, serverTime, retentionUntil time.Time) bool {
	if expiresAt.IsZero() || serverTime.IsZero() || retentionUntil.IsZero() {
		return false
	}
	return serverTime.After(expiresAt) && !serverTime.After(retentionUntil)
}

// Registry maps canonical provider names to FlagProvider adapters.
type Registry struct {
	mu        sync.RWMutex
	providers map[string]Provider
}

// NewRegistry returns an empty FlagProvider registry.
func NewRegistry() *Registry {
	return &Registry{providers: map[string]Provider{}}
}

// Register registers a provider by its normalized Type(). Duplicate or empty
// provider names are rejected.
func (r *Registry) Register(p Provider) error {
	if r == nil {
		return errors.New("flag registry must not be nil")
	}
	if p == nil {
		return errors.New("flag provider must not be nil")
	}
	name := strings.ToLower(strings.TrimSpace(p.Type()))
	if name == "" || strings.ContainsAny(name, " \t\r\n/") {
		return fmt.Errorf("invalid flag provider type %q", p.Type())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.providers == nil {
		r.providers = map[string]Provider{}
	}
	if _, exists := r.providers[name]; exists {
		return fmt.Errorf("duplicate flag provider %q", name)
	}
	r.providers[name] = p
	return nil
}

// Lookup returns the registered provider for name or ErrProviderNotFound.
func (r *Registry) Lookup(name string) (Provider, error) {
	if r == nil {
		return nil, ErrProviderNotFound
	}
	r.mu.RLock()
	p, ok := r.providers[strings.ToLower(strings.TrimSpace(name))]
	r.mu.RUnlock()
	if !ok {
		return nil, ErrProviderNotFound
	}
	return p, nil
}

// Types returns sorted registered provider names.
func (r *Registry) Types() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	out := make([]string, 0, len(r.providers))
	for k := range r.providers {
		out = append(out, k)
	}
	r.mu.RUnlock()
	slices.Sort(out)
	return out
}
