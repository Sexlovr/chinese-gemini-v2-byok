package transform

import "testing"

func TestReasoningEffortMapsToThinkingLevel(t *testing.T) {
	cases := map[string]string{
		"high":    "HIGH",
		"medium":  "MEDIUM",
		"low":     "LOW",
		"minimal": "MINIMAL",
		// xhigh is the real G4 deep tier; on 3.5-flash (no XHIGH support)
		// it clamps down to HIGH — see TestGemini4ElementFamilyThinking
		// for the unclamped neon/helium path.
		"xhigh": "HIGH",
		"HIGH":  "HIGH", // case-insensitive
	}
	for effort, want := range cases {
		_, payload, _, err := ConvertChatRequest(map[string]any{
			"model":            "gemini-3.5-flash",
			"reasoning_effort": effort,
			"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
		})
		if err != nil {
			t.Fatalf("effort %s: %v", effort, err)
		}
		gc, _ := payload["generationConfig"].(map[string]any)
		if gc == nil {
			t.Fatalf("effort %s: no generationConfig", effort)
		}
		tc, _ := gc["thinkingConfig"].(map[string]any)
		if tc == nil {
			t.Fatalf("effort %s: no thinkingConfig", effort)
		}
		if got, _ := tc["thinkingLevel"].(string); got != want {
			t.Fatalf("effort %s: thinkingLevel=%q want %q", effort, got, want)
		}
	}

	// "none" on g3 → adapted to lowest level with thoughts hidden (NONE is not a
	// valid upstream level).
	_, payloadNone, _, _ := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.5-flash",
		"reasoning_effort": "none",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tcNone := payloadNone["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tcNone["thinkingLevel"] != "MINIMAL" || tcNone["includeThoughts"] != false {
		t.Fatalf("none on g3: %+v", tcNone)
	}
}

func TestThinkingObjectMapsLevelAndBudget(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":    "gemini-2.5-flash",
		"thinking": map[string]any{"type": "enabled", "budget_tokens": float64(8192)},
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	gc := payload["generationConfig"].(map[string]any)
	tc := gc["thinkingConfig"].(map[string]any)
	if _, has := tc["thinkingLevel"]; has {
		t.Fatalf("2.5 model must not carry thinkingLevel: %v", tc)
	}
	if tc["thinkingBudget"] != 8192 {
		t.Fatalf("thinkingBudget=%v want 8192", tc["thinkingBudget"])
	}

	_, payload2, _, _ := ConvertChatRequest(map[string]any{
		"model":    "gemini-2.5-flash",
		"thinking": map[string]any{"type": "disabled"},
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tc2 := payload2["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc2["thinkingBudget"] != 0 || tc2["includeThoughts"] != false {
		t.Fatalf("disabled on 2.5: %+v", tc2)
	}

	// enabled on g3 keeps the MEDIUM level.
	_, payload3, _, _ := ConvertChatRequest(map[string]any{
		"model":    "gemini-3.1-pro-preview",
		"thinking": map[string]any{"type": "enabled"},
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tc3 := payload3["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc3["thinkingLevel"] != "MEDIUM" {
		t.Fatalf("enabled on g3: %+v", tc3)
	}
}

func TestExplicitParamsBeatSuffix(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.1-pro-preview-low", // suffix says LOW
		"reasoning_effort": "high",                       // explicit says HIGH
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["thinkingLevel"] != "HIGH" {
		t.Fatalf("explicit reasoning_effort must win, got %v", tc["thinkingLevel"])
	}
}

func TestSuffixOffNormalizedToMinimal(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":    "gemini-3.5-flash-off",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if got := tc["thinkingLevel"]; got != "MINIMAL" {
		t.Fatalf("-off suffix: thinkingLevel=%v want MINIMAL (OFF is rejected upstream)", got)
	}
}

func TestUsageIncludesReasoningTokens(t *testing.T) {
	usage := ConvertUsageRich(map[string]any{
		"promptTokenCount":     float64(10),
		"candidatesTokenCount": float64(20),
		"thoughtsTokenCount":   float64(7),
		"totalTokenCount":      float64(37),
	})
	if usage["prompt_tokens"] != 10 || usage["completion_tokens"] != 20 || usage["total_tokens"] != 37 {
		t.Fatalf("base usage wrong: %v", usage)
	}
	if usage["reasoning_tokens"] != 7 {
		t.Fatalf("reasoning_tokens missing: %v", usage)
	}
}

func TestFunctionCallHistoryGetsSentinelSignature(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model": "gemini-3.1-pro-preview",
		"messages": []any{
			map[string]any{"role": "user", "content": "call the tool"},
			map[string]any{"role": "assistant", "tool_calls": []any{
				map[string]any{
					"id":   "call_1",
					"type": "function",
					"function": map[string]any{
						"name":      "get_weather",
						"arguments": `{"city":"SF"}`,
					},
				},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	contents := payload["contents"].([]map[string]any)
	asst := contents[1]
	parts := asst["parts"].([]map[string]any)
	sigFound := false
	for _, part := range parts {
		if _, ok := part["functionCall"]; ok {
			sig, has := part["thoughtSignature"]
			if !has || sig == "" {
				t.Fatalf("functionCall part missing thoughtSignature: %+v", part)
			}
			sigFound = true
		}
	}
	if !sigFound {
		t.Fatal("no functionCall part found in assistant content")
	}
}

func TestGemini25GetsBudgetNotLevel(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":            "gemini-2.5-flash",
		"reasoning_effort": "high",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if _, has := tc["thinkingLevel"]; has {
		t.Fatalf("2.5 model must not carry thinkingLevel: %v", tc)
	}
	if tc["thinkingBudget"] != -1 {
		t.Fatalf("high effort → budget -1 (dynamic), got %v", tc["thinkingBudget"])
	}
}

func TestGemini3KeepsLevel(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.1-pro-preview",
		"reasoning_effort": "medium",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["thinkingLevel"] != "MEDIUM" {
		t.Fatalf("g3 keeps thinkingLevel, got %v", tc)
	}
	if _, has := tc["thinkingBudget"]; has {
		t.Fatalf("g3 must not carry thinkingBudget: %v", tc)
	}
}

func TestPerModelThinkingLevelClamping(t *testing.T) {
	cases := []struct {
		model, request, want string
	}{
		// gemini-3.7-flash: only LOW/MEDIUM/HIGH (no MINIMAL)
		{"gemini-3.7-flash", "MINIMAL", "LOW"},
		{"gemini-3.7-flash", "MEDIUM", "MEDIUM"},
		{"gemini-3.7-flash", "HIGH", "HIGH"},
		{"gemini-3.7-flash", "LOW", "LOW"},
		// gemini-3-pro-preview: only LOW/HIGH (no MEDIUM, no MINIMAL)
		{"gemini-3-pro-preview", "MEDIUM", "LOW"},
		{"gemini-3-pro-preview", "MINIMAL", "LOW"},
		{"gemini-3-pro-preview", "HIGH", "HIGH"},
		// gemini-3.1-flash-lite-image: only MINIMAL/HIGH
		{"gemini-3.1-flash-lite-image", "LOW", "MINIMAL"},
		{"gemini-3.1-flash-lite-image", "MEDIUM", "HIGH"}, // nearest: MEDIUM is 1 from HIGH, 2 from MINIMAL,
		{"gemini-3.1-flash-lite-image", "MINIMAL", "MINIMAL"},
		// gemini-3.5-flash: all four levels
		{"gemini-3.5-flash", "MINIMAL", "MINIMAL"},
		{"gemini-3.5-flash", "MEDIUM", "MEDIUM"},
		// NONE on g3 → clamped to MINIMAL (or nearest supported)
		{"gemini-3.7-flash", "NONE", "LOW"}, // 3.7 has no MINIMAL → LOW
		{"gemini-3.5-flash", "NONE", "MINIMAL"},
		// Gemini 4 element family (Dec 2026):
		// neon/hydrogen: LOW..XHIGH — MINIMAL rejected, XHIGH native
		{"gemini-4-neon", "MINIMAL", "LOW"},
		{"gemini-4-neon", "XHIGH", "XHIGH"},
		{"gemini-4-hydrogen", "XHIGH", "XHIGH"},
		{"gemini-4-hydrogen", "MINIMAL", "LOW"},
		// carbon/argon: cap at HIGH
		{"gemini-4-carbon", "XHIGH", "HIGH"},
		{"gemini-4-argon", "MINIMAL", "LOW"},
		// helium: the only five-level model (MINIMAL near-off through XHIGH)
		{"gemini-helium", "MINIMAL", "MINIMAL"},
		{"gemini-helium", "XHIGH", "XHIGH"},
		{"gemini-helium", "NONE", "MINIMAL"},
	}
	for _, c := range cases {
		got := clampLevelToModel(c.model, c.request)
		if got != c.want {
			t.Errorf("%s %s → %s (want %s)", c.model, c.request, got, c.want)
		}
	}
}

func TestAdaptPerModelLevel(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.7-flash",
		"reasoning_effort": "medium",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["thinkingLevel"] != "MEDIUM" {
		t.Fatalf("3.7-flash medium: %+v", tc)
	}

	// MINIMAL on 3.7-flash (unsupported) → clamped to LOW
	_, p2, _, _ := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.7-flash",
		"reasoning_effort": "minimal",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tc2 := p2["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc2["thinkingLevel"] != "LOW" {
		t.Fatalf("3.7-flash minimal should clamp to LOW: %+v", tc2)
	}

	// MEDIUM on 3-pro-preview (unsupported) → clamped to LOW
	_, p3, _, _ := ConvertChatRequest(map[string]any{
		"model":            "gemini-3-pro-preview",
		"reasoning_effort": "medium",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tc3 := p3["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc3["thinkingLevel"] != "LOW" {
		t.Fatalf("3-pro-preview medium should clamp to LOW: %+v", tc3)
	}
}

// TestGemini4ElementFamilyThinking covers the Dec 2026 Gemini 4 element
// family wire rules: thinkingBudget is rejected upstream with 400 on all of
// them (strip it, approximating intent as a level), XHIGH is native on
// neon/hydrogen/helium, carbon/argon cap at HIGH, and helium is the only
// model keeping a near-off MINIMAL.
func TestGemini4ElementFamilyThinking(t *testing.T) {
	t.Run("xhigh native on neon", func(t *testing.T) {
		_, payload, _, _ := ConvertChatRequest(map[string]any{
			"model": "gemini-4-neon", "reasoning_effort": "xhigh",
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
		if tc["thinkingLevel"] != "XHIGH" {
			t.Fatalf("neon xhigh: %+v", tc)
		}
	})

	t.Run("xhigh clamps on carbon", func(t *testing.T) {
		_, payload, _, _ := ConvertChatRequest(map[string]any{
			"model": "gemini-4-carbon", "reasoning_effort": "xhigh",
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
		if tc["thinkingLevel"] != "HIGH" {
			t.Fatalf("carbon xhigh should clamp to HIGH: %+v", tc)
		}
	})

	t.Run("helium keeps minimal", func(t *testing.T) {
		_, payload, _, _ := ConvertChatRequest(map[string]any{
			"model": "gemini-helium", "reasoning_effort": "minimal",
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
		if tc["thinkingLevel"] != "MINIMAL" {
			t.Fatalf("helium minimal: %+v", tc)
		}
	})

	t.Run("budget stripped and derived as level", func(t *testing.T) {
		_, payload, _, _ := ConvertChatRequest(map[string]any{
			"model":    "gemini-4-neon",
			"thinking": map[string]any{"type": "enabled", "budget_tokens": 32768},
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
		if _, has := tc["thinkingBudget"]; has {
			t.Fatalf("G4 must never send thinkingBudget: %+v", tc)
		}
		if tc["thinkingLevel"] != "HIGH" {
			t.Fatalf("budget 32768 should derive HIGH: %+v", tc)
		}
	})

	t.Run("neon suffix off maps to lowest supported", func(t *testing.T) {
		_, payload, _, _ := ConvertChatRequest(map[string]any{
			"model":    "gemini-4-neon-off",
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
		if tc["thinkingLevel"] != "LOW" {
			t.Fatalf("neon -off → LOW (no MINIMAL support): %+v", tc)
		}
		if inc, _ := tc["includeThoughts"].(bool); inc {
			t.Fatalf("-off should hide thoughts: %+v", tc)
		}
	})
}

func TestDefaultIncludeThoughtsOn(t *testing.T) {
	// No thinking params at all → thinkingConfig injected with
	// includeThoughts:true and NO thinkingLevel (default dynamic thinking).
	for _, model := range []string{"gemini-3.7-flash", "gemini-3.1-pro-preview", "gemini-2.5-flash"} {
		_, payload, _, err := ConvertChatRequest(map[string]any{
			"model":    model,
			"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		gc, _ := payload["generationConfig"].(map[string]any)
		if gc == nil {
			t.Fatalf("%s: no generationConfig", model)
		}
		tc, _ := gc["thinkingConfig"].(map[string]any)
		if tc == nil {
			t.Fatalf("%s: no thinkingConfig", model)
		}
		if tc["includeThoughts"] != true {
			t.Fatalf("%s: includeThoughts=%v want true", model, tc["includeThoughts"])
		}
		if _, has := tc["thinkingLevel"]; has {
			t.Fatalf("%s: thinkingLevel must stay unset (default dynamic), got %v", model, tc["thinkingLevel"])
		}
		if _, has := tc["thinkingBudget"]; has && model != "gemini-2.5-flash" {
			t.Fatalf("%s: unexpected thinkingBudget", model)
		}
	}
}

func TestDefaultIncludeThoughtsSkipsNonThinkingModels(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":    "gemma-3-27b-it",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if gc, ok := payload["generationConfig"].(map[string]any); ok {
		if _, has := gc["thinkingConfig"]; has {
			t.Fatalf("gemma must not get thinkingConfig: %+v", gc)
		}
	}
}

func TestOffSuffixStillSuppressesThoughts(t *testing.T) {
	_, payload, _, err := ConvertChatRequest(map[string]any{
		"model":    "gemini-3.7-flash-off",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["includeThoughts"] != false {
		t.Fatalf("-off: includeThoughts=%v want false", tc["includeThoughts"])
	}
}

func TestExplicitEffortKeepsThoughtsVisible(t *testing.T) {
	_, payload, _, _ := ConvertChatRequest(map[string]any{
		"model":            "gemini-3.1-pro-preview",
		"reasoning_effort": "high",
		"messages":         []any{map[string]any{"role": "user", "content": "hi"}},
	})
	tc := payload["generationConfig"].(map[string]any)["thinkingConfig"].(map[string]any)
	if tc["includeThoughts"] != true {
		t.Fatalf("explicit effort: includeThoughts=%v want true", tc["includeThoughts"])
	}
}
