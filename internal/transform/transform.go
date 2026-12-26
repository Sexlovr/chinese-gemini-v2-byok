// Package transform converts OpenAI ChatCompletion, Embeddings, Images, and TTS
// API request shapes into standard Gemini payloads, and wraps Gemini response/chunk
// streams back into OpenAI SSE/JSON formats.
package transform

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/bsfdsagfadg/vertex/internal/config"
)

// FinishReasonMap maps Gemini finishReason string codes to OpenAI finish_reasons.
var FinishReasonMap = map[string]string{
	"STOP":                     "stop",
	"MAX_TOKENS":               "length",
	"SAFETY":                   "content_filter",
	"RECITATION":               "content_filter",
	"TOOL_CALLS":               "tool_calls",
	"MALFORMED_FUNCTION_CALL": "tool_calls",
	"BLOCKLIST":                "content_filter",
	"PROHIBITED_CONTENT":       "content_filter",
	"SPII":                     "content_filter",
	"OTHER":                    "stop",
}

// ModelOptions stores parsed suffix flags for a requested model ID.
type ModelOptions struct {
	BackendModel string
	ThinkingLevel string
	EnableSearch  bool
	FakeStream    bool
}

// ParseModelSuffixes extracts thinking level (-high, -medium, -low, -minimal, -off),
// search (-search), and fakestream (-fakestream) suffixes from a requested model name,
// returning the clean backend model name and option flags.
func ParseModelSuffixes(requested string) ModelOptions {
	opts := ModelOptions{BackendModel: requested}

	// Flag -fakestream
	if strings.Contains(opts.BackendModel, "-fakestream") {
		opts.FakeStream = true
		opts.BackendModel = strings.ReplaceAll(opts.BackendModel, "-fakestream", "")
	}

	// Flag -search
	if strings.Contains(opts.BackendModel, "-search") {
		opts.EnableSearch = true
		opts.BackendModel = strings.ReplaceAll(opts.BackendModel, "-search", "")
	}

	// Thinking levels
	if strings.HasSuffix(opts.BackendModel, "-high") {
		opts.ThinkingLevel = "HIGH"
		opts.BackendModel = strings.TrimSuffix(opts.BackendModel, "-high")
	} else if strings.HasSuffix(opts.BackendModel, "-medium") {
		opts.ThinkingLevel = "MEDIUM"
		opts.BackendModel = strings.TrimSuffix(opts.BackendModel, "-medium")
	} else if strings.HasSuffix(opts.BackendModel, "-low") {
		opts.ThinkingLevel = "LOW"
		opts.BackendModel = strings.TrimSuffix(opts.BackendModel, "-low")
	} else if strings.HasSuffix(opts.BackendModel, "-minimal") {
		opts.ThinkingLevel = "MINIMAL"
		opts.BackendModel = strings.TrimSuffix(opts.BackendModel, "-minimal")
	} else if strings.HasSuffix(opts.BackendModel, "-off") {
		opts.ThinkingLevel = "OFF"
		opts.BackendModel = strings.TrimSuffix(opts.BackendModel, "-off")
	}

	return opts
}

// DefaultSafetySettings returns all 5 Gemini safety categories set to OFF.
func DefaultSafetySettings() []map[string]string {
	return []map[string]string{
		{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "OFF"},
		{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "OFF"},
		{"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "OFF"},
		{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "OFF"},
		{"category": "HARM_CATEGORY_CIVIC_INTEGRITY", "threshold": "OFF"},
	}
}

// ConvertChatRequest transforms an OpenAI compatible Chat Request map into
// a standard Gemini/Vertex payload with default OFF safety and thinking/search options.
func ConvertChatRequest(oaiBody map[string]any) (model string, geminiPayload map[string]any, opts ModelOptions, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("transform: convert panic: %v", r)
		}
	}()

	mVal, _ := oaiBody["model"].(string)
	if mVal == "" {
		return "", nil, ModelOptions{}, fmt.Errorf("missing model")
	}

	opts = ParseModelSuffixes(mVal)
	// Resolve admin-configured aliases (models.json alias_map) to the real
	// backend model — the binary's ModelConfigBuilder.parse_model_name
	// equivalent. Previously ResolveAlias existed but was never called:
	// aliased model ids went straight upstream and failed.
	model = config.ResolveAlias(opts.BackendModel)

	messages, _ := oaiBody["messages"].([]any)
	contents := []map[string]any{}
	systemParts := []map[string]any{}
	toolCallNames := make(map[string]string)

	for _, mAny := range messages {
		msg, ok := mAny.(map[string]any)
		if !ok {
			continue
		}
		role, _ := msg["role"].(string)
		content := msg["content"]

		switch role {
		case "system", "developer":
			sysText := contentToText(content)
			if sysText != "" {
				systemParts = append(systemParts, map[string]any{"text": sysText})
			}
		case "user":
			parts := convertContentToParts(content)
			if len(parts) > 0 {
				contents = append(contents, map[string]any{
					"role":  "user",
					"parts": parts,
				})
			}
		case "assistant":
			parts := []map[string]any{}
			asstText := contentToText(content)
			if asstText != "" {
				parts = append(parts, map[string]any{"text": asstText})
			}
			tCalls, _ := msg["tool_calls"].([]any)
			for _, tcAny := range tCalls {
				tc, ok := tcAny.(map[string]any)
				if !ok {
					continue
				}
				tcID, _ := tc["id"].(string)
				fnObj, _ := tc["function"].(map[string]any)
				if fnObj == nil {
					continue
				}
				name, _ := fnObj["name"].(string)
				argsStr, _ := fnObj["arguments"].(string)
				var args map[string]any
				_ = json.Unmarshal([]byte(argsStr), &args)
				if args == nil {
					args = make(map[string]any)
				}
				if tcID != "" {
					toolCallNames[tcID] = name
				}
				parts = append(parts, map[string]any{
					"functionCall": map[string]any{
						"name": SanitizeFunctionName(name),
						"args": args,
					},
				})
			}
			if len(parts) > 0 {
				contents = append(contents, map[string]any{
					"role":  "model",
					"parts": parts,
				})
			}
		case "tool":
			tcID, _ := msg["tool_call_id"].(string)
			name := toolCallNames[tcID]
			if name == "" {
				name, _ = msg["name"].(string)
			}
			if name == "" {
				name = "unknown"
			}
			text := contentToText(content)
			var resp map[string]any
			if err := json.Unmarshal([]byte(text), &resp); err != nil {
				resp = map[string]any{"result": text}
			}
			part := map[string]any{"functionResponse": map[string]any{
				"name":     name,
				"response": resp,
			}}
			// Merge consecutive `tool` messages into ONE function-role
			// content with multiple functionResponse parts. OpenAI
			// sends each parallel tool result as a separate `role:tool`
			// message, but Gemini requires all functionResponse parts
			// for the same preceding assistant turn to live in a single
			// content node. Otherwise the upstream rejects with:
			//   "Please ensure that the number of function response
			//    parts is equal to the number of function call parts
			//    of the function call turn."
			if n := len(contents); n > 0 && contents[n-1]["role"] == "function" {
				if parts, ok := contents[n-1]["parts"].([]map[string]any); ok {
					contents[n-1]["parts"] = append(parts, part)
				} else {
					contents = append(contents, map[string]any{
						"role":  "function",
						"parts": []map[string]any{part},
					})
				}
			} else {
				contents = append(contents, map[string]any{
					"role":  "function",
					"parts": []map[string]any{part},
				})
			}
		}
	}

	geminiPayload = map[string]any{
		"contents": contents,
	}

	// Gemini 3 requires every functionCall part in replayed history to carry
	// a thoughtSignature; inject the sentinel when the client omitted it
	// (recovered from the binary's EncodeThoughtSignature @0x788e40).
	attachThoughtSignatures(contents)

	if len(systemParts) > 0 {
		geminiPayload["systemInstruction"] = map[string]any{"parts": systemParts}
	}

	// Generation config
	genCfg := make(map[string]any)
	for oaiKey, geminiKey := range map[string]string{
		"temperature":      "temperature",
		"top_p":            "topP",
		"top_k":            "topK",
		"presence_penalty": "presencePenalty",
		"frequency_penalty": "frequencyPenalty",
		"seed":             "seed",
	} {
		if v, ok := oaiBody[oaiKey]; ok && v != nil {
			genCfg[geminiKey] = v
		}
	}

	// OpenAI semantics: max_tokens limits VISIBLE output only, NOT
	// reasoning tokens. Gemini's maxOutputTokens counts BOTH — mapping
	// directly truncates the response when thinking is enabled (the model
	// burns the budget on thoughts and the user gets cut off). When a
	// thinkingConfig is present, add headroom for the thinking tokens;
	// when thinking is off, map 1:1. When drop_max_tokens is set (the
	// binary's default behavior), omit entirely.
	if maxTokens, ok := oaiBody["max_tokens"].(float64); ok && maxTokens > 0 {
		if !config.Load().DropMaxTokens {
			genCfg["maxOutputTokens"] = int(maxTokens)
		}
	} else if maxTokens, ok := oaiBody["max_completion_tokens"].(float64); ok && maxTokens > 0 {
		if !config.Load().DropMaxTokens {
			genCfg["maxOutputTokens"] = int(maxTokens)
		}
	}

	if stop, ok := oaiBody["stop"]; ok && stop != nil {
		if s, ok := stop.(string); ok {
			genCfg["stopSequences"] = []string{s}
		} else if list, ok := stop.([]any); ok {
			seq := []string{}
			for _, item := range list {
				if s, ok := item.(string); ok {
					seq = append(seq, s)
				}
			}
			if len(seq) > 0 {
				genCfg["stopSequences"] = seq
			}
		}
	}

	// Thinking config from explicit request params first (recovered from the
	// binary's ConvertChatRequest @0x78c14d): reasoning_effort and the
	// Anthropic-style thinking object. These take priority over suffixes.
	applyThinkingParams(oaiBody, genCfg)

	// Thinking config override via model-name suffix — only when the client
	// didn't send explicit thinking parameters.
	if opts.ThinkingLevel != "" {
		tc := ensureThinkingConfig(genCfg)
		if _, has := tc["thinkingLevel"]; !has {
			tc["thinkingLevel"] = opts.ThinkingLevel
		}
	}

	// Fix invalid values (e.g. "OFF" is rejected upstream; the binary
	// uppercases the level inside convertToGeminiFormat @0x796c4f).
	normalizeThinkingConfig(genCfg)

	// Model-family adaptation: Gemini 2.5 rejects thinkingLevel outright
	// ("thinking_level is not supported by this model") — convert to
	// thinkingBudget there (Python reference _THINKING_BUDGETS).
	adaptThinkingConfigToModel(model, genCfg)

	// Thought summaries on by default — surfaces the model's default
	// thinking as reasoning_content without forcing a thinkingLevel.
	EnsureDefaultIncludeThoughts(model, genCfg)

	if len(genCfg) > 0 {
		geminiPayload["generationConfig"] = genCfg
	}

	// Tools
	toolsList := []map[string]any{}
	if opts.EnableSearch {
		toolsList = append(toolsList, map[string]any{"googleSearch": map[string]any{}})
	}

	if oaiTools, ok := oaiBody["tools"].([]any); ok && len(oaiTools) > 0 {
		decls := []map[string]any{}
		for _, tAny := range oaiTools {
			t, ok := tAny.(map[string]any)
			if !ok {
				continue
			}
		if tType, _ := t["type"].(string); tType == "function" {
			fn, _ := t["function"].(map[string]any)
			if fn == nil {
				continue
			}
			name, _ := fn["name"].(string)
			desc, _ := fn["description"].(string)
			params, _ := fn["parameters"].(map[string]any)
			decl := map[string]any{"name": SanitizeFunctionName(name)}
			if desc != "" {
				decl["description"] = desc
			}
			// Vertex AI Studio's anonymous batchGraphql endpoint validates
			// functionDeclarations.parameters against the GraphQL enum
			// google_cloud_aiplatform_ui_Type, which expects UPPERCASE
			// values (OBJECT/STRING/INTEGER/...) — lowercase JSON Schema
			// types are rejected with HTTP 400 "invalid value for type".
			// ConvertSchemaToVertex uppercases recursively and strips
			// unsupported JSON Schema keys; EnsureFunctionParametersSchema
			// then guarantees the minimum vertex-required shape.
			if len(params) > 0 {
				decl["parameters"] = EnsureFunctionParametersSchema(ConvertSchemaToVertex(params))
			} else {
				// No parameters supplied — emit the minimum Vertex-acceptable
				// shape with properties in the list (repeated PropertiesEntry)
				// form. The dict form is rejected upstream as
				// "Schema.PropertiesEntry.key is null".
				decl["parameters"] = map[string]any{"type": "OBJECT", "properties": []any{}}
			}
			decls = append(decls, decl)
		}
		}
		if len(decls) > 0 {
			toolsList = append(toolsList, map[string]any{"functionDeclarations": decls})
		}
	}

	if len(toolsList) > 0 {
		geminiPayload["tools"] = toolsList
	}

	// OpenAI tool_choice → Gemini toolConfig.functionCallingConfig.
	// Previously the proxy DROPPED tool_choice entirely; OpenAI clients
	// sending {"type":"function","function":{"name":"X"}} got ignored
	// silently and the model returned plain text instead of calling the
	// forced function — broke agentic frameworks (AutoGen, OpenAI Agents
	// SDK, LangChain agents) that pin the next tool step.
	// Tool_choice MUST be applied AFTER tools are wired because "none"
	// strips them; a tool_config with no tools fails upstream.
	if toolCfg := ConvertToolChoice(oaiBody["tool_choice"], geminiPayload); toolCfg != nil {
		geminiPayload["toolConfig"] = toolCfg
	}

	return model, geminiPayload, opts, nil
}

// ConvertToolChoice translates the OpenAI `tool_choice` field into a Gemini
// `toolConfig.functionCallingConfig` map. Returns nil when the input is
// empty / "auto" (no toolConfig needed — that's the model's default), and
// STRIPS `tools` from the geminiPayload when choice is "none" (so the model
// cannot call any tool even if one is available — matches the OpenAI spec
// and the Python reference at chinese-gemini/src/api/oai_adapter.py:157).
//
// Mapping (Vertex mode values: AUTO / ANY / NONE / MODE_UNSPECIFIED):
//
//	"auto" or omitted        → nil (no toolConfig)
//	"none"                   → strip tools from payload
//	"required" / "any"       → mode "ANY"
//	{"type":"function",
//	 "function":{"name":X}}  → mode "ANY" + allowedFunctionNames:[X]
//
// `any` and the legacy `tool`/`function_call:{name:X}` shapes are accepted
// as aliases so legacy OpenAI 0.x SDK clients work too.
func ConvertToolChoice(oaiChoice any, geminiPayload map[string]any) map[string]any {
	switch tc := oaiChoice.(type) {
	case string:
		switch strings.ToLower(tc) {
		case "", "auto":
			return nil
		case "none":
			delete(geminiPayload, "tools")
			return nil
		case "required", "any":
			return map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY"}}
		}
	case map[string]any:
		if tType, _ := tc["type"].(string); strings.EqualFold(tType, "function") {
			if fn, ok := tc["function"].(map[string]any); ok {
				if name, _ := fn["name"].(string); name != "" {
					return map[string]any{"functionCallingConfig": map[string]any{
						"mode":                 "ANY",
						"allowedFunctionNames": []string{SanitizeFunctionName(name)},
					}}
				}
			}
		}
	}
	// Legacy `function_call` (OpenAI 0.x): drop the legacy fields and
	// accept as a forced call if the legacy shape migrated here.
	if leg, ok := oaiChoice.(map[string]any); ok {
		if leg["name"] != nil {
			if name, _ := leg["name"].(string); name != "" {
				return map[string]any{"functionCallingConfig": map[string]any{
					"mode":                 "ANY",
					"allowedFunctionNames": []string{SanitizeFunctionName(name)},
				}}
			}
		}
	}
	return nil
}

func contentToText(content any) string {
	if content == nil {
		return ""
	}
	if s, ok := content.(string); ok {
		return s
	}
	if list, ok := content.([]any); ok {
		sb := strings.Builder{}
		for _, item := range list {
			if s, ok := item.(string); ok {
				sb.WriteString(s)
			} else if m, ok := item.(map[string]any); ok {
				if t, _ := m["type"].(string); t == "text" {
					if text, _ := m["text"].(string); text != "" {
						sb.WriteString(text)
					}
				}
			}
		}
		return sb.String()
	}
	return ""
}

func convertContentToParts(content any) []map[string]any {
	if content == nil {
		return nil
	}
	if s, ok := content.(string); ok {
		return []map[string]any{{"text": s}}
	}
	parts := []map[string]any{}
	if list, ok := content.([]any); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				parts = append(parts, map[string]any{"text": s})
			} else if m, ok := item.(map[string]any); ok {
				t, _ := m["type"].(string)
				if t == "text" {
					if text, _ := m["text"].(string); text != "" {
						parts = append(parts, map[string]any{"text": text})
					}
				} else if t == "image_url" {
					uObj, _ := m["image_url"].(map[string]any)
					url, _ := uObj["url"].(string)
					if strings.HasPrefix(url, "data:") {
						mime, data := parseDataURI(url)
						if mime != "" && data != "" {
							parts = append(parts, map[string]any{
								"inlineData": map[string]any{
									"mimeType": mime,
									"data":     data,
								},
							})
						}
								} else if url != "" {
									// Sniff mimeType from the URL extension — hardcoding
									// image/png mislabeled JPEG/WebP/GIF URLs, and Vertex
									// rejects fileData whose mimeType doesn't match the
									// actual bytes.
									parts = append(parts, map[string]any{
										"fileData": map[string]any{
											"mimeType": sniffImageMime(url),
											"fileUri":  url,
										},
									})
								}
				}
			}
		}
	}
	return parts
}

// sniffImageMime guesses an image mimeType from the URL path extension.
// Defaults to image/png when nothing recognizable — same fallback as the
// previous hardcoded behavior.
func sniffImageMime(url string) string {
	// Strip query string before looking at the extension.
	if i := strings.IndexByte(url, '?'); i >= 0 {
		url = url[:i]
	}
	switch strings.ToLower(filepath.Ext(url)) {
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".webp":
		return "image/webp"
	case ".gif":
		return "image/gif"
	case ".bmp":
		return "image/bmp"
	case ".png", "":
		return "image/png"
	default:
		return "image/png"
	}
}

func parseDataURI(uri string) (mime string, base64Data string) {
	if !strings.HasPrefix(uri, "data:") {
		return "", ""
	}
	comma := strings.Index(uri, ",")
	if comma < 0 {
		return "", ""
	}
	head := uri[5:comma]
	base64Data = uri[comma+1:]
	mime = "image/png"
	if semi := strings.Index(head, ";"); semi >= 0 {
		mime = head[:semi]
	}
	return mime, base64Data
}

// ConvertRealtimeChunk transforms a single Gemini chunk object into one or
// more OpenAI SSE stream chunks (choices[0].delta). It returns the delta
// payloads, plus the chunk's finish reason (if any) and usage metadata
// (if present) so the caller can emit ONE final synthetic stop event after
// the upstream stream actually closes.
//
// Returning a stop event per chunk is incorrect: upstream's batched GraphQL
// streaming endpoint attaches `finishReason: STOP` to EVERY result entry
// (thinking round, content round, etc.) even though only the LAST entry
// is terminal. Emitting a stop event from the upstream's first STOP causes
// OpenAI clients to terminate early and lose all later chunks — content
// sent in later "rounds" was being dropped before reaching the user.
func ConvertRealtimeChunk(geminiChunk map[string]any, model, requestID string, isFirst bool) (payloads []map[string]any, finishReason string, usage map[string]any) {
	candidates, _ := geminiChunk["candidates"].([]any)
	if len(candidates) == 0 {
		candidates = []any{map[string]any{}}
	}

	created := time.Now().Unix()
	base := map[string]any{
		"id":      "chatcmpl-" + requestID,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
	}

	if isFirst {
		choices := []map[string]any{}
		for i := range candidates {
			choices = append(choices, map[string]any{
				"index":         i,
				"delta":         map[string]any{"role": "assistant"},
				"finish_reason": nil,
			})
		}
		payloads = append(payloads, copyAndSet(base, "choices", choices))
	}

	usageMeta, _ := geminiChunk["usageMetadata"].(map[string]any)
	if len(usageMeta) > 0 {
		usage = convertUsage(usageMeta)
	}

	for i, cAny := range candidates {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		content, _ := c["content"].(map[string]any)
		parts, _ := content["parts"].([]any)
		finish, _ := c["finishReason"].(string)

		// Record the finishReason for the caller to apply ONCE at the end
		// of the stream. Do not emit a stop event here — see the function
		// comment above for why this causes content truncation.
		if finish != "" && finishReason == "" {
			finishReason = finish
		}

		text, toolCalls, reasoning := extractParts(parts)

		if reasoning != "" {
			payloads = append(payloads, copyAndSet(base, "choices", []any{
				map[string]any{"index": i, "delta": map[string]any{"reasoning_content": reasoning}, "finish_reason": nil},
			}))
		}

		if text != "" {
			const maxChunkSize = 32768
			for j := 0; j < len(text); j += maxChunkSize {
				end := j + maxChunkSize
				if end > len(text) {
					end = len(text)
				}
				payloads = append(payloads, copyAndSet(base, "choices", []any{
					map[string]any{"index": i, "delta": map[string]any{"content": text[j:end]}, "finish_reason": nil},
				}))
			}
		}

		if len(toolCalls) > 0 {
			payloads = append(payloads, copyAndSet(base, "choices", []any{
				map[string]any{"index": i, "delta": map[string]any{"tool_calls": toolCalls}, "finish_reason": nil},
			}))
		}
	}

	return payloads, finishReason, usage
}

func extractParts(parts []any) (text string, toolCalls []map[string]any, reasoning string) {
	texts := []string{}
	thoughts := []string{}
	tCalls := []map[string]any{}

	for _, pAny := range parts {
		part, ok := pAny.(map[string]any)
		if !ok {
			continue
		}
		if thought, _ := part["thought"].(bool); thought {
			if s, _ := part["text"].(string); s != "" {
				thoughts = append(thoughts, s)
			}
		} else if s, _ := part["text"].(string); s != "" {
			texts = append(texts, s)
		}

		if fc, ok := (part["functionCall"].(map[string]any)); ok && len(fc) > 0 {
			fcName, _ := fc["name"].(string)
			if fcName == "" {
				// Skip placeholder functionCall parts emitted upstream
				// with no real function name — emitting a tool_call with
				// name="" spams the OpenAI consumer with junk entries.
				continue
			}
			args, _ := fc["args"].(map[string]any)
			argsStr := ""
			if len(args) > 0 {
				if b, err := json.Marshal(args); err == nil {
					argsStr = string(b)
				}
			}
			if argsStr == "" {
				argsStr = "{}"
			}
			toolCall := map[string]any{
				"index": len(tCalls),
				"id":    "call_" + randHex(12),
				"type":  "function",
				"function": map[string]any{
					"name":      fcName,
					"arguments": argsStr,
				},
			}
			// Round-trip Gemini 3 thought signatures so multi-turn tool
			// calls keep working (mirrors oai_adapter.py:921-936 and the
			// binary's EncodeThoughtSignature usage).
			if sig, ok := part["thoughtSignature"].(string); ok && sig != "" {
				toolCall["thought_signature"] = sig
				toolCall["function"].(map[string]any)["thought_signature"] = sig
			}
			tCalls = append(tCalls, toolCall)
		}
	}
	return strings.Join(texts, ""), tCalls, strings.Join(thoughts, "")
}

func convertUsage(meta map[string]any) map[string]any {
	// Full accounting recovered from the binary's ConvertUsage @0x79a1e0
	// (promptTokenCount/candidatesTokenCount/thoughtsTokenCount/
	// toolUsePromptTokenCount/totalTokenCount + cached details).
	return ConvertUsageRich(meta)
}

// ConvertNonStreamResponse translates a standard Gemini response object into
// an OpenAI ChatCompletion response.
func ConvertNonStreamResponse(geminiResponse map[string]any, model string) map[string]any {
	requestID := randHex(12)
	candidates, _ := geminiResponse["candidates"].([]any)
	if len(candidates) == 0 {
		candidates = []any{map[string]any{}}
	}

	choices := []map[string]any{}
	for i, cAny := range candidates {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		content, _ := c["content"].(map[string]any)
		parts, _ := content["parts"].([]any)
		finish, _ := c["finishReason"].(string)

		text, toolCalls, reasoning := extractParts(parts)
		oaiFinish := "stop"
		if finish != "" {
			oaiFinish = FinishReasonMap[strings.ToUpper(finish)]
			if oaiFinish == "" {
				oaiFinish = "stop"
			}
		} else if len(toolCalls) > 0 {
			oaiFinish = "tool_calls"
		}

		msg := map[string]any{
			"role":    "assistant",
			"content": text,
		}
		if len(toolCalls) > 0 {
			msg["tool_calls"] = toolCalls
		}
		if reasoning != "" {
			msg["reasoning_content"] = reasoning
		}
		choices = append(choices, map[string]any{
			"index":         i,
			"message":       msg,
			"finish_reason": oaiFinish,
		})
	}

	result := map[string]any{
		"id":      "chatcmpl-" + requestID,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": choices,
	}

	if usageMeta, ok := geminiResponse["usageMetadata"].(map[string]any); ok && len(usageMeta) > 0 {
		result["usage"] = convertUsage(usageMeta)
	}
	return result
}

// ---- Embeddings, Image & Audio/TTS Converters ----

// ConvertEmbeddingRequest transforms an OpenAI Embedding request into a Gemini embedding payload.
func ConvertEmbeddingRequest(body map[string]any) (model string, payload map[string]any, err error) {
	mVal, _ := body["model"].(string)
	if mVal == "" {
		mVal = "text-embedding-004"
	}
	model = mVal

	input := body["input"]
	contents := []map[string]any{}

	if s, ok := input.(string); ok {
		contents = append(contents, map[string]any{"parts": []map[string]any{{"text": s}}})
	} else if list, ok := input.([]any); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				contents = append(contents, map[string]any{"parts": []map[string]any{{"text": s}}})
			}
		}
	}

	payload = map[string]any{
		"contents":       contents,
		"safetySettings": DefaultSafetySettings(),
	}
	return model, payload, nil
}

// ConvertEmbeddingResponse converts a Gemini embedding response into an OpenAI embedding response.
func ConvertEmbeddingResponse(geminiResp map[string]any, model string) map[string]any {
	embeddingData := []map[string]any{}
	if emb, ok := geminiResp["embedding"].(map[string]any); ok {
		if values, ok := emb["values"].([]any); ok {
			embeddingData = append(embeddingData, map[string]any{
				"object":    "embedding",
				"index":     0,
				"embedding": values,
			})
		}
	}
	return map[string]any{
		"object": "list",
		"data":   embeddingData,
		"model":  model,
		"usage":  map[string]int{"prompt_tokens": 0, "total_tokens": 0},
	}
}

// ConvertImageRequest converts an OpenAI Image generation request into a Gemini image payload.
func ConvertImageRequest(body map[string]any) (model string, payload map[string]any, n int, err error) {
	prompt, _ := body["prompt"].(string)
	if prompt == "" {
		return "", nil, 1, fmt.Errorf("missing prompt")
	}
	mVal, _ := body["model"].(string)
	if mVal == "" {
		mVal = "gemini-2.5-flash-image"
	}
	model = mVal

	n = 1
	if floatN, ok := body["n"].(float64); ok && floatN > 0 {
		n = int(floatN)
	}

	payload = map[string]any{
		"contents": []map[string]any{
			{
				"role": "user",
				"parts": []map[string]any{
					{"text": prompt},
				},
			},
		},
		"generationConfig": map[string]any{
			"responseModalities": []string{"IMAGE", "TEXT"},
		},
		"safetySettings": DefaultSafetySettings(),
	}
	return model, payload, n, nil
}

// ConvertImageResponse converts a Gemini image response into an OpenAI image response.
func ConvertImageResponse(geminiResp map[string]any) map[string]any {
	data := []map[string]any{}
	candidates, _ := geminiResp["candidates"].([]any)
	for _, cAny := range candidates {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		content, _ := c["content"].(map[string]any)
		parts, _ := content["parts"].([]any)
		for _, pAny := range parts {
			p, ok := pAny.(map[string]any)
			if !ok {
				continue
			}
			// Handle both camelCase (inlineData) and snake_case (inline_data)
			inline, _ := p["inlineData"].(map[string]any)
			if inline == nil {
				inline, _ = p["inline_data"].(map[string]any)
			}
			if inline != nil {
				b64, _ := inline["data"].(string)
				if b64 == "" {
					b64, _ = inline["b64_json"].(string)
				}
				if b64 != "" {
					data = append(data, map[string]any{"b64_json": b64})
				}
			}
		}
	}
	return map[string]any{
		"created": time.Now().Unix(),
		"data":    data,
	}
}

func copyAndSet(src map[string]any, key string, val any) map[string]any {
	dst := make(map[string]any, len(src)+1)
	for k, v := range src {
		dst[k] = v
	}
	dst[key] = val
	return dst
}

func randHex(n int) string {
	const hex = "0123456789abcdef"
	b := make([]byte, n)
	t := time.Now().UnixNano()
	for i := range b {
		t = t*6364136223846793005 + 1442695040888963407
		b[i] = hex[uint64(t>>33)%uint64(len(hex))]
	}
	return string(b)
}
