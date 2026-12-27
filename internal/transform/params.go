// Package transform — params.go
//
// Recovered from the original Go binary (go-binary-service branch, "app"):
// ConvertChatRequest @0x78a620 contains the OpenAI thinking-parameter
// handling that was lost in the earlier source restoration.
//
//   - reasoning_effort string  → generationConfig.thinkingConfig.thinkingLevel
//     (effortLevels map initialized in transform.init @0x7814e9)
//   - thinking object          → thinkingLevel MEDIUM/NONE + thinkingBudget
//     ({"type":"enabled"|"disabled","budget_tokens":N} — Anthropic style)
//     @0x78c3a1..0x78c5bb, static values "MEDIUM" @0x1852410 / "NONE" @0x1852420
//
// The binary applies NO model-suffix thinking and never sends includeThoughts.
package transform

import "strings"

// EffortLevels maps lowercase OpenAI reasoning_effort values to Gemini
// thinkingLevel values. Recovered verbatim from the binary's transform.init:
//
//	"none"→"NONE" "minimal"→"MINIMAL" "low"→"LOW"
//	"medium"→"MEDIUM" "high"→"HIGH"
//
// "xhigh" now maps to the REAL "XHIGH" level (Dec 2026 Gemini 4 element
// family: neon/hydrogen/helium) instead of aliasing HIGH.
var EffortLevels = map[string]string{
	"none":    "NONE",
	"minimal": "MINIMAL",
	"low":     "LOW",
	"medium":  "MEDIUM",
	"high":    "HIGH",
	"xhigh":   "XHIGH",
}

// applyThinkingParams merges the binary's thinking-parameter handling into a
// Gemini generationConfig. Both the OpenAI `reasoning_effort` string and the
// Anthropic-style `thinking` object are honored; explicit request parameters
// take priority over anything already present (e.g. suffix-derived config).
func applyThinkingParams(oaiBody, genCfg map[string]any) {
	if genCfg == nil {
		return
	}

	// reasoning_effort → thinkingLevel
	if effort, ok := oaiBody["reasoning_effort"].(string); ok && effort != "" {
		if level, ok := EffortLevels[strings.ToLower(effort)]; ok {
			tc := ensureThinkingConfig(genCfg)
			tc["thinkingLevel"] = level
		}
	}

	// thinking: {"type":"enabled"|"disabled", "budget_tokens":N}
	if think, ok := oaiBody["thinking"].(map[string]any); ok {
		typ, _ := think["type"].(string)
		if typ == "enabled" || typ == "disabled" {
			tc := map[string]any{"thinkingLevel": "MEDIUM"}
			if typ == "disabled" {
				tc["thinkingLevel"] = "NONE"
			}
			if budget, ok := think["budget_tokens"]; ok && budget != nil {
				tc["thinkingBudget"] = budget
			}
			// Merge into any existing thinkingConfig (budget from the
			// request body wins).
			existing, _ := genCfg["thinkingConfig"].(map[string]any)
			if existing != nil {
				for k, v := range existing {
					if _, dup := tc[k]; !dup {
						tc[k] = v
					}
				}
			}
			genCfg["thinkingConfig"] = tc
		}
	}
}

func ensureThinkingConfig(genCfg map[string]any) map[string]any {
	tc, ok := genCfg["thinkingConfig"].(map[string]any)
	if !ok || tc == nil {
		tc = map[string]any{}
		genCfg["thinkingConfig"] = tc
	}
	return tc
}

// ThinkingBudgets maps thinking levels to token budgets for Gemini 2.5
// models, which don't support thinkingLevel (upstream rejects it with
// "thinking_level is not supported by this model"). Mirrors the Python
// reference _THINKING_BUDGETS (src/api/transform.py:31). -1 = dynamic.
var ThinkingBudgets = map[string]int{
	"HIGH":    -1,
	"MEDIUM":  8192,
	"LOW":     2048,
	"MINIMAL": 512,
	"NONE":    0,
}

// ModelThinkingLevels lists the thinking levels each model actually
// supports, per the official Gemini docs (ai.google.dev/gemini-api/docs/
// thinking, updated Aug 13 2026) and the Gemini 4 element-family guides
// (docs.cloud.google.com, Dec 2026). Levels NOT listed are rejected upstream
// with 400. Models absent from this table fall back to their family
// default (all four levels for gemini-3.x, budget for 2.5).
//
// Gemini 4 element family (Dec 2026):
//   - gemini-4-neon / gemini-4-hydrogen: LOW..XHIGH, default HIGH;
//     thinkingBudget and MINIMAL both return 400.
//   - gemini-4-carbon / gemini-4-argon: LOW..HIGH only (carbon defaults
//     MEDIUM); XHIGH and MINIMAL return 400.
//   - gemini-helium (newest volume tier — NOTE: no "gemini-4-" prefix on
//     the wire id): the ONLY model with five levels — MINIMAL (near-off)
//     through XHIGH; default HIGH.
//   - gemini-3.8-flash: flash lineage, MINIMAL..HIGH (XHIGH introduced
//     with the Gemini 4 family).
var ModelThinkingLevels = map[string][]string{
	"gemini-3.7-flash":            {"LOW", "MEDIUM", "HIGH"},
	"gemini-3.6-flash":            {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-3.5-flash":            {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-3.5-flash-lite":       {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-3.8-flash":            {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-3.1-pro-preview":      {"LOW", "MEDIUM", "HIGH"},
	"gemini-3.1-flash-lite-image": {"MINIMAL", "HIGH"},
	"gemini-3.1-flash-image":      {"MINIMAL", "HIGH"},
	"gemini-3-flash-preview":      {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-3-pro-preview":        {"LOW", "HIGH"},
	"gemini-3-pro-image":          {"LOW", "HIGH"},
	"gemini-3.1-flash-lite":       {"MINIMAL", "LOW", "MEDIUM", "HIGH"},
	"gemini-4-neon":               {"LOW", "MEDIUM", "HIGH", "XHIGH"},
	"gemini-4-hydrogen":           {"LOW", "MEDIUM", "HIGH", "XHIGH"},
	"gemini-4-carbon":             {"LOW", "MEDIUM", "HIGH"},
	"gemini-4-argon":              {"LOW", "MEDIUM", "HIGH"},
	"gemini-helium":               {"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"},
}

// levelOrder defines downgrade precedence when the requested level isn't
// supported by the model — step down toward less thinking. XHIGH sits at
// the top (Gemini 4 deep-reasoning tier).
var levelOrder = []string{"XHIGH", "HIGH", "MEDIUM", "LOW", "MINIMAL"}

// clampLevelToModel returns the closest supported level for the model.
// If the exact level is supported, it passes through unchanged. NONE/OFF
// maps to the lowest supported level. Other unsupported levels snap to
// the NEAREST supported level (by distance in the thinking hierarchy).
func clampLevelToModel(model, level string) string {
	allowed, ok := ModelThinkingLevels[strings.ToLower(model)]
	if !ok || len(allowed) == 0 {
		return level // unknown model — trust the family default
	}
	for _, a := range allowed {
		if a == level {
			return level // exact match
		}
	}

	// NONE/OFF → lowest supported level
	if level == "NONE" || level == "OFF" {
		return lowestLevel(allowed)
	}

	// Find the nearest supported level by distance in levelOrder.
	reqIdx := indexOf(levelOrder, level)
	best := allowed[0]
	bestDist := 99
	for _, a := range allowed {
		d := indexOf(levelOrder, a) - reqIdx
		if d < 0 {
			d = -d
		}
		if d < bestDist {
			bestDist = d
			best = a
		}
	}
	return best
}

func lowestLevel(allowed []string) string {
	best := allowed[0]
	bestIdx := -1
	for _, a := range allowed {
		idx := indexOf(levelOrder, a)
		if idx > bestIdx {
			bestIdx = idx
			best = a
		}
	}
	return best
}

func indexOf(list []string, s string) int {
	for i, v := range list {
		if v == s {
			return i
		}
	}
	return 0
}

// AdaptThinkingConfigToModel exports the model-family thinking adaptation
// for the native Gemini route (clients build generationConfig themselves).
func AdaptThinkingConfigToModel(model string, genCfg map[string]any) {
	adaptThinkingConfigToModel(model, genCfg)
}

func adaptThinkingConfigToModel(model string, genCfg map[string]any) {
	tc, ok := genCfg["thinkingConfig"].(map[string]any)
	if !ok {
		return
	}
	level, _ := tc["thinkingLevel"].(string)

	if isGemini3Family(model) {
		// Gemini 4 element family (gemini-4-*, gemini-helium): the upstream
		// REJECTS thinkingBudget with HTTP 400 — only thinkingLevel is
		// honored. Strip any budget and approximate its intent as a level.
		// The budget OVERRIDES the generic MEDIUM placeholder the thinking-
		// object mapping writes (the client's actual intent is the size).
		if isGemini4Family(model) {
			if budget, has := tc["thinkingBudget"]; has {
				delete(tc, "thinkingBudget")
				level = levelFromBudget(budget)
			}
		}
		if level == "" {
			return
		}
		// NONE is not a valid level on any model — the docs map "off"
		// behavior to MINIMAL or LOW depending on the model.
		if level == "NONE" || level == "OFF" {
			level = "MINIMAL"
			tc["includeThoughts"] = false
		}
		// Clamp to the levels this specific model supports (e.g.
		// gemini-3.7-flash rejects MINIMAL; gemini-3-pro-preview rejects
		// MEDIUM and MINIMAL; gemini-4-carbon/argon cap at HIGH;
		// gemini-4-neon/hydrogen reject MINIMAL).
		tc["thinkingLevel"] = clampLevelToModel(model, level)
		return
	}

	// Gemini 2.5 family: the anonymous Vertex endpoint rejects
	// thinkingLevel — convert to thinkingBudget.
	if budget, ok := ThinkingBudgets[level]; ok {
		delete(tc, "thinkingLevel")
		tc["thinkingBudget"] = budget
		if level == "NONE" {
			tc["includeThoughts"] = false
		}
	}
}

// isGemini4Family reports whether the model belongs to the Gemini 4 element
// family (neon / hydrogen / carbon / argon / helium). Helium is the odd one:
// its wire id has NO "gemini-4-" prefix — just "gemini-helium".
func isGemini4Family(model string) bool {
	m := strings.ToLower(model)
	return strings.HasPrefix(m, "gemini-4") || m == "gemini-helium"
}

// levelFromBudget approximates a requested budget_tokens as a thinking
// level for models that reject thinkingBudget (Gemini 4 element family).
// Boundaries mirror ThinkingBudgets' level→budget mapping.
func levelFromBudget(budget any) string {
	b := toInt(budget)
	switch {
	case b <= 2048:
		return "LOW"
	case b <= 8192:
		return "MEDIUM"
	default:
		return "HIGH"
	}
}

func isGemini3Family(model string) bool {
	m := strings.ToLower(model)
	// "gemini-3*" and "gemini-4*" prefixes, plus helium's prefix-less id.
	return strings.HasPrefix(m, "gemini-3") || strings.HasPrefix(m, "gemini-4") || m == "gemini-helium"
}

// EnsureDefaultIncludeThoughts turns on thought summaries by default.
//
// includeThoughts NEVER changes how much a model thinks — every Gemini
// 3.x model thinks by default (docs, Aug 2026: 3.1-pro defaults high,
// 3.7/3.6/3.5-flash medium, flash-lite minimal) and 2.5 thinks unless
// budget=0. includeThoughts only asks the API to RETURN that thinking
// as thought:true parts ("By default, only the final output is
// returned"). Defaulting it true makes default-thinking models emit
// reasoning_content even when the client sent no thinking param at all.
//
// An explicit includeThoughts in the request (native route) or the -off
// suffix (sets false) is preserved — this only fills in the missing key.
// Non-thinking families (gemma, imagen, veo, gemini-2.x) get no
// thinkingConfig injected.
func EnsureDefaultIncludeThoughts(model string, genCfg map[string]any) {
	if !SupportsThinkingConfig(model) {
		return
	}
	tc, ok := genCfg["thinkingConfig"].(map[string]any)
	if !ok || tc == nil {
		tc = map[string]any{}
		genCfg["thinkingConfig"] = tc
	}
	if _, has := tc["includeThoughts"]; !has {
		tc["includeThoughts"] = true
	}
}

// SupportsThinkingConfig reports whether the model accepts a
// thinkingConfig at all (Gemini 2.5+ thinking families).
func SupportsThinkingConfig(model string) bool {
	m := strings.ToLower(model)
	return isGemini3Family(model) || strings.HasPrefix(m, "gemini-2.5")
}

// normalizeThinkingConfig fixes values the upstream GraphQL endpoint rejects.
// The binary uppercases thinkingLevel inside convertToGeminiFormat
// (@0x796c4f/@0x796c9b); an invalid level like "OFF" (emitted by the old
// suffix code) produces a 400 upstream. Map it to the closest valid value.
func normalizeThinkingConfig(genCfg map[string]any) {
	tc, ok := genCfg["thinkingConfig"].(map[string]any)
	if !ok {
		return
	}
	if level, ok := tc["thinkingLevel"].(string); ok && level != "" {
		upper := strings.ToUpper(level)
		switch upper {
		case "OFF", "NO_THINK", "NOTHINK":
			// Gemini 3 rejects OFF; the closest supported minimal level.
			// Also hide thoughts — the user asked for NO thinking, so
			// includeThoughts must be false. adaptThinkingConfigToModel
			// runs AFTER this and checks for OFF/NONE, which are already
			// converted by then — set the flag HERE so it survives.
			upper = "MINIMAL"
			tc["includeThoughts"] = false
		}
		tc["thinkingLevel"] = upper
	}
	// A zero thinkingBudget is the canonical way to disable thinking on
	// Gemini 2.5 models; keep any user-supplied budget as-is.
	if budget, ok := tc["thinkingBudget"].(float64); ok && budget > 0 {
		tc["thinkingBudget"] = int(budget)
	}
}
