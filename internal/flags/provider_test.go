package flags

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v "agentcd/api/v1alpha1"
)

type stubProvider struct{ name string }

func (s stubProvider) Type() string { return s.name }
func (s stubProvider) GetFlag(context.Context, Connection, FlagRef) (v.FlagSnapshot, error) {
	return v.FlagSnapshot{}, nil
}
func (s stubProvider) ApplyAction(context.Context, Connection, v.FlagActionRequest) (v.FlagOperationReceipt, error) {
	return v.FlagOperationReceipt{}, nil
}
func (s stubProvider) GetOperation(context.Context, Connection, FlagRef, string) (v.FlagOperationReceipt, error) {
	return v.FlagOperationReceipt{}, ErrOperationNotFound
}

func TestRegistryAndValidation(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(stubProvider{name: "guance"}); err != nil {
		t.Fatalf("register guance: %v", err)
	}
	if err := reg.Register(stubProvider{name: "GUANCE"}); err == nil {
		t.Fatalf("expected duplicate provider registration to fail")
	}
	if err := reg.Register(stubProvider{name: "launchdarkly"}); err != nil {
		t.Fatalf("register launchdarkly: %v", err)
	}
	if got := reg.Types(); !slices.Equal(got, []string{"guance", "launchdarkly"}) {
		t.Fatalf("unexpected provider list: %v", got)
	}
	if _, err := reg.Lookup("unleash"); !errors.Is(err, ErrProviderNotFound) {
		t.Fatalf("expected ErrProviderNotFound, got %v", err)
	}

	validBinding := v.FlagBinding{
		Name:           "checkout-v2",
		Provider:       "guance",
		ConnectionRef:  "guance-prod",
		Scope:          "wksp_prod",
		Environment:    "production",
		FlagKey:        "new_checkout_flow",
		RuleID:         "rule_001",
		TargetVariant:  "enabled",
		AllowedActions: []string{v.FlagActionRollout, v.FlagActionDisable, v.FlagActionRestore},
	}
	if err := v.ValidateFlagBinding(validBinding); err != nil {
		t.Fatalf("valid binding failed: %v", err)
	}
	badBinding := validBinding
	badBinding.AllowedActions = []string{"rollout", "rollout"}
	if err := v.ValidateFlagBinding(badBinding); err == nil {
		t.Fatalf("expected duplicate allowedAction rejection")
	}

	if err := v.ValidateFlagRolloutStages(10, []int{30, 100}); err != nil {
		t.Fatalf("increasing rollout failed: %v", err)
	}
	if err := v.ValidateFlagRolloutStages(80, []int{50, 0}); err != nil {
		t.Fatalf("decreasing rollout failed: %v", err)
	}
	for _, bad := range [][]int{{}, {10}, {30, 20}, {30, 30}, {101}} {
		if err := v.ValidateFlagRolloutStages(10, bad); err == nil {
			t.Fatalf("expected rollout stages %v to fail", bad)
		}
	}
}

func TestReceiptAndNotFoundRecoveryProof(t *testing.T) {
	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	req := v.FlagActionRequest{
		RequestID:    "req-1",
		Scope:        "wksp_prod",
		Environment:  "production",
		FlagKey:      "checkout",
		Action:       v.FlagActionRollout,
		ExpectedETag: "v-108",
		ExpiresAt:    now.Add(2 * time.Minute),
	}
	rec := v.FlagOperationReceipt{
		RequestID:   "req-1",
		Scope:       "wksp_prod",
		Environment: "production",
		FlagKey:     "checkout",
		Action:      v.FlagActionRollout,
		State:       v.FlagOpCommitted,
	}
	if err := VerifyReceipt(req, rec); err != nil {
		t.Fatalf("matching receipt rejected: %v", err)
	}
	rec.FlagKey = "other"
	if err := VerifyReceipt(req, rec); err == nil {
		t.Fatalf("mismatched receipt should fail")
	}

	retUntil := now.Add(24 * time.Hour)
	if CanTreatNotFoundAsUncommitted(req.ExpiresAt, now.Add(time.Minute), retUntil) {
		t.Fatalf("404 before expiresAt must not prove non-execution")
	}
	if !CanTreatNotFoundAsUncommitted(req.ExpiresAt, now.Add(3*time.Minute), retUntil) {
		t.Fatalf("404 after expiresAt within retention window should prove non-execution")
	}
	if CanTreatNotFoundAsUncommitted(req.ExpiresAt, now.Add(25*time.Hour), retUntil) {
		t.Fatalf("404 past retention window must not prove non-execution")
	}
}
