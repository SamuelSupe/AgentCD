package flags

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound4FlagBindingAndReceiptHardening(t *testing.T) {
	base := v.FlagBinding{
		Name:          "checkout-v2",
		Provider:      "guance",
		ConnectionRef: "guance-prod",
		Scope:         "wksp_prod",
		Environment:   "production",
		FlagKey:       "new_checkout_flow",
		RuleID:        "rule_001",
		TargetVariant: "enabled",
	}
	if err := v.ValidateFlagBinding(base); err != nil {
		t.Fatalf("valid base binding failed: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*v.FlagBinding)
	}{
		{"name traversal", func(b *v.FlagBinding) { b.Name = "a/../../b" }},
		{"name uppercase", func(b *v.FlagBinding) { b.Name = "Checkout" }},
		{"provider backslash", func(b *v.FlagBinding) { b.Provider = `guance\x` }},
		{"connectionRef traversal", func(b *v.FlagBinding) { b.ConnectionRef = "../../kube-system/token" }},
		{"scope query injection", func(b *v.FlagBinding) { b.Scope = "ws?admin=1" }},
		{"environment traversal", func(b *v.FlagBinding) { b.Environment = "prod/../dev" }},
		{"flagKey slash", func(b *v.FlagBinding) { b.FlagKey = "flag/other" }},
		{"ruleId unbounded", func(b *v.FlagBinding) { b.RuleID = strings.Repeat("x", 129) }},
		{"targetVariant CRLF", func(b *v.FlagBinding) { b.TargetVariant = "v\r\nX-Injected: 1" }},
	}
	for _, tc := range cases {
		b := base
		tc.mutate(&b)
		if err := v.ValidateFlagBinding(b); err == nil {
			t.Fatalf("case %q: expected ValidateFlagBinding rejection", tc.name)
		}
	}

	// VerifyReceipt must reject empty identities, invalid actions, and unrecognized states.
	validReq := v.FlagActionRequest{
		RequestID:   "req-1",
		Scope:       "wksp_prod",
		Environment: "production",
		FlagKey:     "checkout",
		Action:      v.FlagActionRollout,
	}
	validRec := v.FlagOperationReceipt{
		RequestID:   "req-1",
		Scope:       "wksp_prod",
		Environment: "production",
		FlagKey:     "checkout",
		Action:      v.FlagActionRollout,
		State:       v.FlagOpCommitted,
	}
	if err := VerifyReceipt(validReq, validRec); err != nil {
		t.Fatalf("valid receipt rejected: %v", err)
	}
	if err := VerifyReceipt(v.FlagActionRequest{}, v.FlagOperationReceipt{}); err == nil {
		t.Fatalf("expected empty request/receipt to be rejected")
	}
	badActionReq, badActionRec := validReq, validRec
	badActionReq.Action, badActionRec.Action = "bogus", "bogus"
	if err := VerifyReceipt(badActionReq, badActionRec); err == nil {
		t.Fatalf("expected invalid action to be rejected")
	}
	for _, badState := range []string{"", "Succeeded", "UNKNOWN"} {
		rec := validRec
		rec.State = badState
		if err := VerifyReceipt(validReq, rec); err == nil {
			t.Fatalf("expected unrecognized receipt state %q to be rejected", badState)
		}
	}

	// Nil Registry and zero-value Registry must not panic on Register.
	var nilReg *Registry
	if err := nilReg.Register(stubProvider{name: "guance"}); err == nil {
		t.Fatalf("expected nil Registry.Register to return error")
	}
	var zeroReg Registry
	if err := zeroReg.Register(stubProvider{name: "guance"}); err != nil {
		t.Fatalf("zero-value Registry.Register failed: %v", err)
	}
}
