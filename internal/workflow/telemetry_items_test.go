package workflow

import (
	"strings"
	"testing"

	v "agentcd/api/v1alpha1"
)

func TestValidTelemetryMode(t *testing.T) {
	allowed := map[int]bool{
		0400: true, 0404: true, 0440: true, 0444: true,
		0600: true, 0604: true, 0640: true, 0644: true,
	}
	for mode := -16; mode <= 07777; mode++ {
		if got := ValidTelemetryMode(mode); got != allowed[mode] {
			t.Fatalf("ValidTelemetryMode(%#o/%d) = %v, want %v", mode, mode, got, allowed[mode])
		}
	}
}

func TestTelemetryItemsDigest(t *testing.T) {
	items := []any{
		map[string]any{"key": "agent.yaml", "path": "agent.yaml"},
		map[string]any{"key": "tls.crt", "path": "certs/tls.crt", "mode": int64(0400)},
	}
	before := v.Digest(items)
	// Cross-implementation test vector matching docs/onboarding.md and agentctl telemetry-items-digest.
	const expected = "sha256:3f27d6dec7355691df69a983c480d8a0e00ad651c8f9672f73dc3013a9b7614e"
	got, err := TelemetryItemsDigest(items)
	if err != nil || got != expected || v.Digest(items) != before {
		t.Fatalf("unexpected digest or mutated input: got=%q err=%v", got, err)
	}

	// Int and int64 modes hash identically.
	itemsInt := []any{
		map[string]any{"key": "agent.yaml", "path": "agent.yaml"},
		map[string]any{"key": "tls.crt", "path": "certs/tls.crt", "mode": 256},
	}
	if d, err := TelemetryItemsDigest(itemsInt); err != nil || d != expected {
		t.Fatalf("int mode diverged from int64 mode: got=%q err=%v", d, err)
	}

	// Order matters, matching reviewed manifest order.
	reordered := []any{items[1], items[0]}
	if d, err := TelemetryItemsDigest(reordered); err != nil || d == expected {
		t.Fatalf("reordering items did not change digest: %q %v", d, err)
	}

	// Same key projected to two distinct canonical relative paths is valid.
	sameKey := []any{
		map[string]any{"key": "ca.crt", "path": "ca.crt"},
		map[string]any{"key": "ca.crt", "path": "certs/ca.crt", "mode": 0440},
	}
	if d, err := TelemetryItemsDigest(sameKey); err != nil || !SHA256Digest(d) {
		t.Fatalf("valid multi-path projection rejected: %q %v", d, err)
	}

	// Explicit mode differs from omitted mode.
	explicitMode := []any{
		map[string]any{"key": "agent.yaml", "path": "agent.yaml", "mode": 0644},
		map[string]any{"key": "tls.crt", "path": "certs/tls.crt", "mode": 0400},
	}
	if d, err := TelemetryItemsDigest(explicitMode); err != nil || d == expected {
		t.Fatalf("explicit item mode matched omitted mode: %q %v", d, err)
	}
}

func TestTelemetryItemsDigestRejectsUnsafeInputWithoutLeakingKeys(t *testing.T) {
	const secretKey = "private-secret-key"
	const secretPath = "private-path.conf"
	badCases := map[string]any{
		"nil":              nil,
		"not slice":        map[string]any{"key": secretKey, "path": secretPath},
		"empty":            []any{},
		"non-map item":     []any{secretKey},
		"missing key":      []any{map[string]any{"path": secretPath}},
		"missing path":     []any{map[string]any{"key": secretKey}},
		"empty key":        []any{map[string]any{"key": "", "path": secretPath}},
		"blank key":        []any{map[string]any{"key": "   ", "path": secretPath}},
		"nul key":          []any{map[string]any{"key": secretKey + "\x00x", "path": secretPath}},
		"newline key":      []any{map[string]any{"key": secretKey + "\n", "path": secretPath}},
		"invalid utf8 key": []any{map[string]any{"key": secretKey + "\xff", "path": secretPath}},
		"empty path":       []any{map[string]any{"key": secretKey, "path": ""}},
		"blank path":       []any{map[string]any{"key": secretKey, "path": "  "}},
		"abs path":         []any{map[string]any{"key": secretKey, "path": "/" + secretPath}},
		"dot path":         []any{map[string]any{"key": secretKey, "path": "."}},
		"dotdot":           []any{map[string]any{"key": secretKey, "path": ".."}},
		"traversal":        []any{map[string]any{"key": secretKey, "path": "../" + secretPath}},
		"nested traversal": []any{map[string]any{"key": secretKey, "path": "a/../" + secretPath}},
		"dotdot prefix":    []any{map[string]any{"key": secretKey, "path": "..data"}},
		"noncanonical":     []any{map[string]any{"key": secretKey, "path": "./" + secretPath}},
		"double slash":     []any{map[string]any{"key": secretKey, "path": "sub//" + secretPath}},
		"trailing slash":   []any{map[string]any{"key": secretKey, "path": "sub/"}},
		"backslash":        []any{map[string]any{"key": secretKey, "path": `sub\` + secretPath}},
		"nul path":         []any{map[string]any{"key": secretKey, "path": secretPath + "\x00"}},
		"control path":     []any{map[string]any{"key": secretKey, "path": secretPath + "\r"}},
		"duplicate path": []any{
			map[string]any{"key": secretKey, "path": secretPath},
			map[string]any{"key": "other-key", "path": secretPath},
		},
		"overlapping path": []any{
			map[string]any{"key": secretKey, "path": "sub"},
			map[string]any{"key": "other-key", "path": "sub/" + secretPath},
		},
		"extra field":  []any{map[string]any{"key": secretKey, "path": secretPath, "optional": true}},
		"mode exec":    []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0500}},
		"mode 0777":    []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0777}},
		"mode 0664":    []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0664}},
		"mode 0420":    []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0420}},
		"mode 0401":    []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0401}},
		"mode low":     []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 0200}},
		"mode neg":     []any{map[string]any{"key": secretKey, "path": secretPath, "mode": -1}},
		"mode float":   []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 288.5}},
		"mode nil":     []any{map[string]any{"key": secretKey, "path": secretPath, "mode": nil}},
		"mode string":  []any{map[string]any{"key": secretKey, "path": secretPath, "mode": "0440"}},
		"mode special": []any{map[string]any{"key": secretKey, "path": secretPath, "mode": 04400}},
	}
	for name, input := range badCases {
		d, err := TelemetryItemsDigest(input)
		if d != "" || err == nil {
			t.Errorf("%s: expected rejection, got digest=%q err=%v", name, d, err)
			continue
		}
		if strings.Contains(err.Error(), secretKey) || strings.Contains(err.Error(), secretPath) {
			t.Errorf("%s: error leaked key or path: %v", name, err)
		}
	}
}

func TestTelemetryPolicyModeAndItemsDigestValidation(t *testing.T) {
	app := hookTestBGApp(nil)
	mode := 0440
	validDigest := "sha256:" + v.Hash("reviewed-items")
	app.TemplateReconciliation = &v.TemplatePolicy{
		Telemetry: &v.TelemetryMount{
			VolumeName:  "telemetry",
			SecretName:  "shipping-telemetry",
			MountPath:   "/etc/telemetry",
			DefaultMode: &mode,
			ItemsDigest: validDigest,
		},
	}
	if err := Application(app); err != nil {
		t.Fatal(err)
	}
	for _, badMode := range []int{-1, 0, 0200, 0300, 0401, 0410, 0420, 0402, 0500, 0555, 0620, 0660, 0664, 0666, 0700, 0755, 0777, 04400} {
		m := badMode
		app.TemplateReconciliation.Telemetry.DefaultMode = &m
		if Application(app) == nil {
			t.Errorf("accepted invalid defaultMode %#o", badMode)
		}
	}
	app.TemplateReconciliation.Telemetry.DefaultMode = &mode
	for _, badDigest := range []string{v.Hash("unprefixed"), "sha256:" + strings.Repeat("A", 64), "sha256:short", "md5:" + v.Hash("x")} {
		app.TemplateReconciliation.Telemetry.ItemsDigest = badDigest
		if Application(app) == nil {
			t.Errorf("accepted invalid itemsDigest %q", badDigest)
		}
	}
}
