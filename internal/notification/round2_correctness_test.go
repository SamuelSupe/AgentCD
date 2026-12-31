package notification

import (
	"strings"
	"testing"
)

func TestRound2CleanTextStripsBidiC1AndLineSeparators(t *testing.T) {
	in := "safe\u202eEVIL\u2066\u200f\u061c\ufeff\u009b31m\u2028line2\u2029line3"
	got := cleanText(in, 200)
	for _, forbidden := range []string{"\u202e", "\u2066", "\u200f", "\u061c", "\ufeff", "\u009b", "\u2028", "\u2029"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("cleanText leaked control rune %q in %q", forbidden, got)
		}
	}
	if !strings.Contains(got, "line2 line3") {
		t.Fatalf("expected U+2028/U+2029 normalized to space, got %q", got)
	}
}
