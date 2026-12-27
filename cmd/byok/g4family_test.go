package main

import "testing"

// Gemini 4 element family (Dec 2026) — thinking support table + suffix /
// effort mapping on the standalone BYOK pipeline.
func TestGemini4ElementFamily(t *testing.T) {
	// parseModel: -xhigh suffix
	base, level, _ := parseModel("gemini-4-neon-xhigh")
	if base != "gemini-4-neon" || level != "XHIGH" {
		t.Fatalf("parseModel -xhigh: %q %q", base, level)
	}
	// -xhigh must not be eaten by the -high case
	base, level, _ = parseModel("gemini-helium-xhigh-search")
	if base != "gemini-helium" || level != "XHIGH" {
		t.Fatalf("parseModel compound: %q %q", base, level)
	}

	// effortLevel: xhigh is now native
	if got := effortLevel("xhigh"); got != "XHIGH" {
		t.Fatalf("effortLevel xhigh = %q", got)
	}

	// thinkingSupport per element model
	support := map[string][]string{
		"gemini-4-neon":     {"LOW", "MEDIUM", "HIGH", "XHIGH"},
		"gemini-4-hydrogen": {"LOW", "MEDIUM", "HIGH", "XHIGH"},
		"gemini-4-carbon":   {"LOW", "MEDIUM", "HIGH"},
		"gemini-4-argon":    {"LOW", "MEDIUM", "HIGH"},
		"gemini-helium":     {"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"},
	}
	for model, want := range support {
		got := thinkingSupport(model)
		if len(got) != len(want) {
			t.Fatalf("%s: got %v want %v", model, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v want %v", model, got, want)
			}
		}
	}

	// clampThinking: XHIGH native on neon, clamped on carbon; MINIMAL
	// rejected on neon → LOW, kept on helium.
	if got := clampThinking(thinkingSupport("gemini-4-neon"), "XHIGH"); got != "XHIGH" {
		t.Fatalf("neon XHIGH clamp: %q", got)
	}
	if got := clampThinking(thinkingSupport("gemini-4-carbon"), "XHIGH"); got != "HIGH" {
		t.Fatalf("carbon XHIGH clamp: %q", got)
	}
	if got := clampThinking(thinkingSupport("gemini-4-neon"), "MINIMAL"); got != "LOW" {
		t.Fatalf("neon MINIMAL clamp: %q", got)
	}
	if got := clampThinking(thinkingSupport("gemini-helium"), "MINIMAL"); got != "MINIMAL" {
		t.Fatalf("helium MINIMAL clamp: %q", got)
	}
}

// The element family must NEVER be sent a thinkingBudget (upstream 400),
// and G4 thinking is expressed purely as a level.
func TestGemini4ThinkingConfigNeverBudget(t *testing.T) {
	for _, model := range []string{"gemini-4-neon", "gemini-4-hydrogen", "gemini-4-carbon", "gemini-4-argon", "gemini-helium"} {
		for _, level := range []string{"", "LOW", "MEDIUM", "HIGH", "XHIGH", "MINIMAL", "OFF"} {
			tc := thinkingConfig(model, level)
			if tc == nil {
				t.Fatalf("%s %q: nil config", model, level)
			}
			if _, has := tc["thinkingBudget"]; has {
				t.Fatalf("%s %q: thinkingBudget must never be sent: %v", model, level, tc)
			}
		}
	}
	// neon -off → LOW (no MINIMAL support) with thoughts hidden
	tc := thinkingConfig("gemini-4-neon", "OFF")
	if tc["thinkingLevel"] != "LOW" {
		t.Fatalf("neon OFF → LOW: %v", tc)
	}
	if inc, _ := tc["includeThoughts"].(bool); inc {
		t.Fatalf("neon OFF should hide thoughts: %v", tc)
	}
	// helium -off → MINIMAL (its near-off level)
	tc = thinkingConfig("gemini-helium", "OFF")
	if tc["thinkingLevel"] != "MINIMAL" {
		t.Fatalf("helium OFF → MINIMAL: %v", tc)
	}
	// 2.5 still gets budgets (regression)
	tc = thinkingConfig("gemini-2.5-flash", "HIGH")
	if tc["thinkingBudget"] != -1 {
		t.Fatalf("2.5 HIGH budget regression: %v", tc)
	}
}

// validModel must accept every element-family id (they're in modelList).
func TestModelListHasElementFamily(t *testing.T) {
	for _, m := range []string{"gemini-4-neon", "gemini-4-hydrogen", "gemini-4-carbon", "gemini-4-argon", "gemini-helium"} {
		if !validModel(m) {
			t.Fatalf("modelList missing %q", m)
		}
	}
	// Still rejecting the live-probed 404s (see modelList comment).
	for _, m := range []string{"gemini-4", "gemini-enterprise-agent", "gemini-3-pro-preview"} {
		if validModel(m) {
			t.Fatalf("%q should stay out of modelList (upstream 404)", m)
		}
	}
}
