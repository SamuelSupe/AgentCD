package workflow

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestValidateTemplatePolicyReadonlySecretMounts(t *testing.T) {
	baseApp := func(tp *v.TemplatePolicy) v.Application {
		return v.Application{
			Target:                 v.Target{Namespace: "shop", App: "api"},
			Port:                   8080,
			TemplateReconciliation: tp,
		}
	}
	mode0440 := 0440
	digest := "sha256:" + strings.Repeat("a", 64)

	// Valid multi-mount combined with reviewedDigest.
	if err := ValidateTemplatePolicy(baseApp(&v.TemplatePolicy{
		ReviewedDigest: digest,
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "certs", SecretName: "api-tls", MountPath: "/etc/certs", DefaultMode: &mode0440},
			{VolumeName: "agent-cfg", SecretName: "api-agent", MountPath: "/etc/agent"},
		},
	})); err != nil {
		t.Fatalf("expected valid readonlySecretMounts + reviewedDigest, got %v", err)
	}

	// Reject combining legacy telemetry and readonlySecretMounts.
	if err := ValidateTemplatePolicy(baseApp(&v.TemplatePolicy{
		Telemetry: &v.TelemetryMount{VolumeName: "tel", SecretName: "s1", MountPath: "/etc/tel"},
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "certs", SecretName: "s2", MountPath: "/etc/certs"},
		},
	})); err == nil {
		t.Fatalf("expected mutual exclusion error between telemetry and readonlySecretMounts")
	}

	// Reject overlapping mount paths.
	if err := ValidateTemplatePolicy(baseApp(&v.TemplatePolicy{
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "a", SecretName: "s1", MountPath: "/etc/certs"},
			{VolumeName: "b", SecretName: "s2", MountPath: "/etc/certs/sub"},
		},
	})); err == nil {
		t.Fatalf("expected overlapping mount paths to fail")
	}

	// Reject duplicate secret names.
	if err := ValidateTemplatePolicy(baseApp(&v.TemplatePolicy{
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "a", SecretName: "shared", MountPath: "/etc/a"},
			{VolumeName: "b", SecretName: "shared", MountPath: "/etc/b"},
		},
	})); err == nil {
		t.Fatalf("expected duplicate secretName to fail")
	}

	// Reject > MaxReadonlySecretMounts.
	if err := ValidateTemplatePolicy(baseApp(&v.TemplatePolicy{
		ReadonlySecretMounts: []v.ReadonlySecretMount{
			{VolumeName: "a", SecretName: "s1", MountPath: "/etc/a"},
			{VolumeName: "b", SecretName: "s2", MountPath: "/etc/b"},
			{VolumeName: "c", SecretName: "s3", MountPath: "/etc/c"},
			{VolumeName: "d", SecretName: "s4", MountPath: "/etc/d"},
			{VolumeName: "e", SecretName: "s5", MountPath: "/etc/e"},
		},
	})); err == nil {
		t.Fatalf("expected > 4 readonlySecretMounts to fail")
	}
}
