// Package transform — response.go
//
// Response-side helpers recovered from the original binary:
//
//   - ConvertUsage @0x79a1e0 reads promptTokenCount, candidatesTokenCount,
//     thoughtsTokenCount, toolUsePromptTokenCount, totalTokenCount,
//     promptTokensDetails/cachedContentTokenCount and emits OpenAI usage
//     including reasoning_tokens (from thoughtsTokenCount) — the restored
//     source dropped all of this.
//   - EncodeThoughtSignature @0x788e40 + the sentinel
//     "skip_thought_signature_validator" (base64-encoded) keep Gemini 3
//     function-call history valid when clients don't round-trip signatures.
//   - Tool calls carry thoughtSignature back to OpenAI clients as
//     thought_signature (mirrors src/api/oai_adapter.py:921-936).
package transform

import (
	"encoding/base64"
	"encoding/json"
	"regexp"
	"strings"
)

// ConvertUsageRich mirrors the binary's ConvertUsage: full OpenAI usage with
// reasoning token accounting.
func ConvertUsageRich(meta map[string]any) map[string]any {
	if meta == nil {
		return nil
	}
	prompt := toInt(meta["promptTokenCount"])
	completion := toInt(meta["candidatesTokenCount"])
	thoughts := toInt(meta["thoughtsTokenCount"])
	toolUse := toInt(meta["toolUsePromptTokenCount"])
	cached := 0
	if details, ok := meta["promptTokensDetails"].(map[string]any); ok {
		cached = toInt(details["cachedContentTokenCount"])
	} else {
		cached = toInt(meta["cachedContentTokenCount"])
	}
	total := toInt(meta["totalTokenCount"])
	if total == 0 {
		total = prompt + completion + thoughts + toolUse
	}

	usage := map[string]any{
		"prompt_tokens":     prompt,
		"completion_tokens": completion,
		"total_tokens":      total,
	}
	if cached > 0 {
		usage["prompt_tokens_details"] = map[string]any{"cached_tokens": cached}
	}
	if thoughts > 0 || toolUse > 0 {
		usage["completion_tokens_details"] = map[string]any{
			"reasoning_tokens": thoughts,
		}
		usage["reasoning_tokens"] = thoughts
	}
	return usage
}

func toInt(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	}
	return 0
}

// SkipThoughtSignatureSentinel is the fallback signature the binary injects
// when a client replays functionCall history without the signatures Gemini 3
// returned earlier. Base64 form is what upstream expects.
var SkipThoughtSignatureSentinel = base64.StdEncoding.EncodeToString(
	[]byte("skip_thought_signature_validator"))

// EncodeThoughtSignature returns the signature to attach to a functionCall
// part: the client-provided one when present, otherwise the sentinel.
func EncodeThoughtSignature(signature any) string {
	switch s := signature.(type) {
	case string:
		if s == "skip_thought_signature_validator" {
			return SkipThoughtSignatureSentinel
		}
		if s != "" {
			return s
		}
	case []byte:
		if len(s) > 0 {
			return string(s)
		}
	}
	return SkipThoughtSignatureSentinel
}

var geminiFnNameRe = regexp.MustCompile(`[^A-Za-z0-9_.\-]+`)

// SanitizeFunctionName normalizes an OpenAI function name to the charset
// Gemini accepts (binary's _GEMINI_FUNCTION_NAME_RE equivalent, shared with
// src/api/transform.py:_sanitize_function_name).
func SanitizeFunctionName(name string) string {
	cleaned := strings.Trim(geminiFnNameRe.ReplaceAllString(strings.TrimSpace(name), "_"), "._-")
	if len(cleaned) > 64 {
		cleaned = cleaned[:64]
	}
	if cleaned == "" {
		return "tool"
	}
	if c := cleaned[0]; !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_') {
		cleaned = "tool_" + cleaned
		if len(cleaned) > 64 {
			cleaned = cleaned[:64]
		}
	}
	return cleaned
}

// attachThoughtSignatures walks converted contents and guarantees every
// functionCall part carries a thoughtSignature (sentinel when missing).
// Without this, Gemini 3 rejects multi-turn tool histories with a 400.
// Handles both []map[string]any (built by ConvertChatRequest) and []any
// (decoded from JSON).
func attachThoughtSignatures(contents []map[string]any) {
	for _, c := range contents {
		switch parts := c["parts"].(type) {
		case []map[string]any:
			for _, part := range parts {
				signFunctionCallPart(part)
			}
		case []any:
			for _, pAny := range parts {
				if part, ok := pAny.(map[string]any); ok {
					signFunctionCallPart(part)
				}
			}
		}
	}
}

// AttachThoughtSignatures is the public entry point used by the native
// Gemini route (geminiRouteHandler) to inject the sentinel thoughtSignature
// into every replayed functionCall part. The native route decodes JSON to
// map[string]any where contents is []any of map[string]any — without this
// step Gemini 3.x rejects any multi-turn request containing a prior
// functionCall with:
//
//	"Function call is missing a thought_signature in functionCall parts.
//	 This is required for tools to work correctly..."
//
// (mirrors what the OpenAI route's ConvertChatRequest does internally).
// Mutates the payload in place.
func AttachThoughtSignatures(payload map[string]any) {
	if payload == nil {
		return
	}
	contents, ok := payload["contents"].([]any)
	if !ok {
		return
	}
	for _, cAny := range contents {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		switch parts := c["parts"].(type) {
		case []any:
			for _, pAny := range parts {
				if part, ok := pAny.(map[string]any); ok {
					signFunctionCallPart(part)
				}
			}
		case []map[string]any:
			for _, part := range parts {
				signFunctionCallPart(part)
			}
		}
	}
}

func signFunctionCallPart(part map[string]any) {
	fc, ok := part["functionCall"].(map[string]any)
	if !ok || fc == nil {
		return
	}
	switch sig := part["thoughtSignature"].(type) {
	case string:
		part["thoughtSignature"] = EncodeThoughtSignature(sig)
	default:
		part["thoughtSignature"] = SkipThoughtSignatureSentinel
	}
}
