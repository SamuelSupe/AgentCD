package v1alpha1

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestTelemetryMountEqualAndClone(t *testing.T) {
	m440a, m440b, m400 := 0440, 0440, 0400
	base := TelemetryMount{
		VolumeName:  "telemetry",
		SecretName:  "shipping-telemetry",
		MountPath:   "/etc/telemetry",
		DefaultMode: &m440a,
		ItemsDigest: "sha256:" + Hash("items"),
	}
	sameValDiffPtr := TelemetryMount{
		VolumeName:  "telemetry",
		SecretName:  "shipping-telemetry",
		MountPath:   "/etc/telemetry",
		DefaultMode: &m440b,
		ItemsDigest: "sha256:" + Hash("items"),
	}
	if !base.Equal(sameValDiffPtr) {
		t.Fatal("Equal must compare *DefaultMode by value, not pointer address")
	}
	diffMode := base
	diffMode.DefaultMode = &m400
	if base.Equal(diffMode) {
		t.Fatal("Equal must detect differing DefaultMode values")
	}
	nilMode := base
	nilMode.DefaultMode = nil
	if base.Equal(nilMode) || nilMode.Equal(base) {
		t.Fatal("Equal must distinguish nil and non-nil DefaultMode")
	}
	if !nilMode.Equal(TelemetryMount{VolumeName: "telemetry", SecretName: "shipping-telemetry", MountPath: "/etc/telemetry", ItemsDigest: base.ItemsDigest}) {
		t.Fatal("Equal must accept matching nil DefaultMode")
	}
	diffItems := base
	diffItems.ItemsDigest = "sha256:" + Hash("other")
	if base.Equal(diffItems) {
		t.Fatal("Equal must detect differing ItemsDigest")
	}

	cloned := base.Clone()
	if !base.Equal(*cloned) || cloned.DefaultMode == base.DefaultMode {
		t.Fatal("Clone must deep-copy DefaultMode pointer")
	}
	*cloned.DefaultMode = 0400
	if *base.DefaultMode != 0440 {
		t.Fatal("mutating cloned DefaultMode affected original")
	}

	legacy := TelemetryMount{VolumeName: "telemetry", SecretName: "shipping-telemetry", MountPath: "/etc/telemetry"}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "defaultMode") || strings.Contains(string(raw), "itemsDigest") {
		t.Fatalf("legacy TelemetryMount unexpectedly serialized optional fields: %s", raw)
	}
}
