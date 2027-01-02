package contract

import (
	"encoding/json"
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestRound4ApprovalGetAcceptsPrefixedTemplateChangeDigest(t *testing.T) {
	op, ok := Lookup("approval_get")
	if !ok {
		t.Fatal("missing approval_get operation")
	}
	hex64 := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name string
		prev string
		prop string
		want bool
	}{
		{"bare hex", hex64, hex64, true},
		{"sha256 prefixed", "sha256:" + hex64, "sha256:" + hex64, true},
		{"invalid", "md5:" + hex64, "sha256:" + hex64, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := map[string]any{
				"target":     v.Target{Namespace: "shop", App: "orders"},
				"policy":     v.ApprovalPolicy{Mode: "independent", RequireHuman: true},
				"status":     "Pending",
				"required":   1,
				"windowOpen": true,
				"proposal": v.Approval{
					Proposal: v.Proposal{
						ID:             "prop-1",
						Target:         v.Target{Namespace: "shop", App: "orders"},
						Scope:          "release",
						Subject:        "system:serviceaccount:shop:ai",
						PolicyVersion:  "1",
						ReleaseVersion: "v2",
						PreviewDigest:  hex64,
						EvidenceRefs:   []string{"prom/1"},
						Reason:         "converge baseline",
						Changes:        []v.ChangeSummary{},
						Policy:         v.ApprovalPolicy{Mode: "independent", RequireHuman: true},
						BaselineTemplateTransition: &v.TemplateChange{
							PreviousDigest: tc.prev,
							ProposedDigest: tc.prop,
						},
					},
					Digest: hex64,
					Status: "Pending",
				},
			}
			raw, err := json.Marshal(reply)
			if err != nil {
				t.Fatal(err)
			}
			err = op.ValidateReply(raw, Args{Namespace: "shop", App: "orders"}, "")
			if tc.want && err != nil {
				t.Fatalf("expected approval_get reply valid, got %v", err)
			}
			if !tc.want && err == nil {
				t.Fatalf("expected approval_get reply invalid")
			}
		})
	}
}
