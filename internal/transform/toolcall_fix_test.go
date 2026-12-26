package transform

import (
	"encoding/json"
	"strings"
	"testing"
)

// ===== Buck C: tool inherited with no `parameters` field =====

func TestToolNoParametersEmitsPropertiesList(t *testing.T) {
	body := map[string]any{
		"model":    "gemini-3.7-flash",
		"messages": []any{map[string]any{"role": "user", "content": "use get_time"}},
		"tools": []any{
			map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        "get_time",
					"description": "Get current time",
					// NOTE: no `parameters` key — must still produce the
					// Vertex-minimum shape with properties in list form
					// (not the dict form, which the upstream rejects as
					// "PropertiesEntry.key is null").
				},
			},
		},
	}
	_, payload, _, err := ConvertChatRequest(body)
	if err != nil {
		t.Fatal(err)
	}
	tools, _ := payload["tools"].([]map[string]any)
	if len(tools) != 1 {
		t.Fatalf("tools len = %d, want 1", len(tools))
	}
	declsAny, _ := tools[0]["functionDeclarations"].([]map[string]any)
	if len(declsAny) != 1 {
		t.Fatalf("functionDeclarations len = %d, want 1", len(declsAny))
	}
	params, _ := declsAny[0]["parameters"].(map[string]any)
	if params["type"] != "OBJECT" {
		t.Fatalf("parameters.type = %v, want OBJECT", params["type"])
	}
	// properties MUST be the PropertiesEntry list form, not a dict.
	props, ok := params["properties"].([]any)
	if !ok {
		t.Fatalf("properties must be []any PropertiesEntry list, got %T", params["properties"])
	}
	if len(props) != 0 {
		t.Fatalf("no-parameter tool must have empty properties list, got %v", props)
	}
	raw, _ := json.Marshal(params)
	if strings.Contains(string(raw), `"properties":{`) {
		t.Fatalf("no-parameter tool escaped properties as dict (rejected by Vertex): %s", raw)
	}
}

// Native route: a functionDeclarations entry without `parameters` should
// also end up as `parameters: {"type":"OBJECT","properties":[]}` after
// NormalizeTools.
func TestNormalizeToolsNoParametersListForm(t *testing.T) {
	payload := map[string]any{
		"tools": []any{
			map[string]any{
				"functionDeclarations": []any{
					map[string]any{
						"name":        "get_time",
						"description": "Get time",
						// no parameters
					},
				},
			},
		},
	}
	NormalizeTools(payload)
	tools, _ := payload["tools"].([]any)
	tool, _ := tools[0].(map[string]any)
	decls, _ := tool["functionDeclarations"].([]any)
	d, _ := decls[0].(map[string]any)
	params, _ := d["parameters"].(map[string]any)
	if params["type"] != "OBJECT" {
		t.Fatalf("type=%v want OBJECT", params["type"])
	}
	if _, ok := params["properties"].([]any); !ok {
		t.Fatalf("properties must be []any, got %T", params["properties"])
	}
}

// ===== Bug B: AttachThoughtSignatures on native route =====

func TestAttachThoughtSignaturesInjectsSentinel(t *testing.T) {
	payload := map[string]any{
		"contents": []any{
			map[string]any{
				"role": "user",
				"parts": []any{
					map[string]any{"text": "what's the weather?"},
				},
			},
			map[string]any{
				"role": "model",
				"parts": []any{
					map[string]any{
						"functionCall": map[string]any{
							"name": "get_weather",
							"args": map[string]any{"location": "Tokyo"},
						},
						// no thoughtSignature — should get sentinel
					},
				},
			},
			map[string]any{
				"role": "function",
				"parts": []any{
					map[string]any{
						"functionResponse": map[string]any{
							"name":     "get_weather",
							"response": map[string]any{"temp": 22},
						},
					},
				},
			},
		},
	}
	AttachThoughtSignatures(payload)
	contents, _ := payload["contents"].([]any)
	modelPart := contents[1].(map[string]any)["parts"].([]any)[0].(map[string]any)
	sig, has := modelPart["thoughtSignature"]
	if !has {
		t.Fatalf("thoughtSignature not injected on replayed functionCall part")
	}
	sigStr, _ := sig.(string)
	if sigStr != SkipThoughtSignatureSentinel {
		t.Fatalf("expected sentinel %q, got %v", SkipThoughtSignatureSentinel, sigStr)
	}
}

func TestAttachThoughtSignaturesPreservesExistingSignature(t *testing.T) {
	custom := "real-thought-sig-from-previous-turn"
	payload := map[string]any{
		"contents": []any{
			map[string]any{
				"role": "model",
				"parts": []any{
					map[string]any{
						"functionCall":   map[string]any{"name": "f", "args": map[string]any{}},
						"thoughtSignature": custom,
					},
				},
			},
		},
	}
	AttachThoughtSignatures(payload)
	part := payload["contents"].([]any)[0].(map[string]any)["parts"].([]any)[0].(map[string]any)
	sig, _ := part["thoughtSignature"].(string)
	// EncodeThoughtSignature base64-encodes strings; non-sentinel strings
	// get passed through. Verify the sentinel did NOT overwrite the
	// existing custom signature.
	if sig == SkipThoughtSignatureSentinel {
		t.Fatalf("existing custom signature was overwritten with sentinel")
	}
}

func TestAttachThoughtSignaturesNilSafe(t *testing.T) {
	// Must not panic on nil or malformed payloads.
	AttachThoughtSignatures(nil)
	AttachThoughtSignatures(map[string]any{})
	AttachThoughtSignatures(map[string]any{"contents": "not-a-list"})
	AttachThoughtSignatures(map[string]any{"contents": []any{"not-a-map"}})
}

// ===== Bug A: ConvertToolChoice =====

func TestConvertToolChoiceAuto(t *testing.T) {
	p := map[string]any{"tools": []any{"x"}}
	got := ConvertToolChoice("auto", p)
	if got != nil {
		t.Fatalf(`"auto" should return nil, got %v`, got)
	}
	if _, has := p["tools"]; !has {
		t.Fatalf(`"auto" must not strip tools`)
	}
}

func TestConvertToolChoiceOmitted(t *testing.T) {
	p := map[string]any{"tools": []any{"x"}}
	got := ConvertToolChoice(nil, p)
	if got != nil {
		t.Fatalf("omitted tool_choice should return nil, got %v", got)
	}
}

func TestConvertToolChoiceNoneStripsTools(t *testing.T) {
	p := map[string]any{"tools": []any{"x"}}
	got := ConvertToolChoice("none", p)
	if got != nil {
		t.Fatalf(`"none" should return nil toolConfig (tools stripped), got %v`, got)
	}
	if _, has := p["tools"]; has {
		t.Fatalf(`"none" must strip tools from payload`)
	}
}

func TestConvertToolChoiceRequired(t *testing.T) {
	got := ConvertToolChoice("required", map[string]any{})
	fcc, _ := got["functionCallingConfig"].(map[string]any)
	if fcc["mode"] != "ANY" {
		t.Fatalf(`"required" → mode=ANY, got %v`, fcc["mode"])
	}
}

func TestConvertToolChoiceSpecificFunction(t *testing.T) {
	got := ConvertToolChoice(
		map[string]any{
			"type": "function",
			"function": map[string]any{"name": "get_weather"},
		},
		map[string]any{},
	)
	fcc, _ := got["functionCallingConfig"].(map[string]any)
	if fcc["mode"] != "ANY" {
		t.Fatalf("specific fn: mode=%v want ANY", fcc["mode"])
	}
	allowed, _ := fcc["allowedFunctionNames"].([]string)
	if len(allowed) != 1 || allowed[0] != "get_weather" {
		t.Fatalf("allowedFunctionNames wrong: %v", allowed)
	}
}

func TestConvertToolChoiceSpecificFunctionSanitizedName(t *testing.T) {
	// OpenAI names containing spaces or slashes must be sanitized to the
	// Gemini charset (alnum, underscore, dot, hyphen only) before going
	// into allowedFunctionNames. The Gemini regex keeps hyphens and dots,
	// so "get-weather.v2" stays intact; this test uses "get weather/v2"
	// which contains a space and slash (both sanitized to "_").
	got := ConvertToolChoice(
		map[string]any{
			"type": "function",
			"function": map[string]any{"name": "get weather/v2"},
		},
		map[string]any{},
	)
	fcc, _ := got["functionCallingConfig"].(map[string]any)
	allowed, _ := fcc["allowedFunctionNames"].([]string)
	if len(allowed) != 1 {
		t.Fatalf("allowed len wrong: %v", allowed)
	}
	if allowed[0] == "get weather/v2" {
		t.Fatalf("allowedFunctionNames not sanitized: %v", allowed[0])
	}
	// SanitizeFunctionName replaces runs of non-[A-Za-z0-9_.\-] with "_",
	// so " " and "/" both become "_" → "get_weather_v2".
	if allowed[0] != "get_weather_v2" {
		t.Fatalf("allowedFunctionNames sanitized form unexpected: %v", allowed[0])
	}
}

func TestConvertToolChoiceEndToEnd(t *testing.T) {
	// End-to-end: full ConvertChatRequest with tool_choice=specific fn
	// must produce a payload whose toolConfig.functionCallingConfig
	// matches mode=ANY + allowedFunctionNames.
	body := map[string]any{
		"model":    "gemini-3.7-flash",
		"messages": []any{map[string]any{"role": "user", "content": "hello"}},
		"tools": []any{
			map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        "get_weather",
					"description": "Get weather",
					"parameters": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"location": map[string]any{"type": "string"},
						},
						"required": []any{"location"},
					},
				},
			},
		},
		"tool_choice": map[string]any{
			"type": "function",
			"function": map[string]any{"name": "get_weather"},
		},
	}
	_, payload, _, err := ConvertChatRequest(body)
	if err != nil {
		t.Fatal(err)
	}
	tc, ok := payload["toolConfig"].(map[string]any)
	if !ok {
		t.Fatalf("tool_choice=specific must produce toolConfig, got: %v", payload)
	}
	fcc, _ := tc["functionCallingConfig"].(map[string]any)
	if fcc["mode"] != "ANY" {
		t.Fatalf("toolConfig.functionCallingConfig.mode=%v want ANY", fcc["mode"])
	}
	allowed, _ := fcc["allowedFunctionNames"].([]string)
	if len(allowed) != 1 || allowed[0] != "get_weather" {
		t.Fatalf("allowedFunctionNames wrong: %v", allowed)
	}
}

func TestConvertToolChoiceNoneEndToEndStripsTools(t *testing.T) {
	body := map[string]any{
		"model":    "gemini-3.7-flash",
		"messages": []any{map[string]any{"role": "user", "content": "hi"}},
		"tools": []any{
			map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        "calc",
					"description": "calc",
					"parameters": map[string]any{
						"type":       "object",
						"properties": map[string]any{},
					},
				},
			},
		},
		"tool_choice": "none",
	}
	_, payload, _, err := ConvertChatRequest(body)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := payload["tools"]; has {
		t.Fatalf("tool_choice=none must strip tools")
	}
	if _, has := payload["toolConfig"]; has {
		t.Fatalf("tool_choice=none must not produce toolConfig")
	}
}

// ===== NormalizeToolConfig (native route) =====

func TestNormalizeToolConfigUppercasesMode(t *testing.T) {
	payload := map[string]any{
		"toolConfig": map[string]any{
			"functionCallingConfig": map[string]any{
				"mode": "any",
			},
		},
	}
	NormalizeToolConfig(payload)
	fcc := payload["toolConfig"].(map[string]any)["functionCallingConfig"].(map[string]any)
	if fcc["mode"] != "ANY" {
		t.Fatalf("mode not uppercased: %v", fcc["mode"])
	}
}

func TestNormalizeToolConfigSanitizesAllowedNames(t *testing.T) {
	// "get-weather.v2" is valid as-is (hyphens and dots preserved by the
	// Gemini regex). The "my tool/v2" entry MUST be sanitized to "my_tool_v2"
	// because space and slash are invalid in the Gemini function-name charset.
	payload := map[string]any{
		"toolConfig": map[string]any{
			"functionCallingConfig": map[string]any{
				"mode":                "ANY",
				"allowedFunctionNames": []any{"get-weather.v2", "my tool/v2"},
			},
		},
	}
	NormalizeToolConfig(payload)
	fcc := payload["toolConfig"].(map[string]any)["functionCallingConfig"].(map[string]any)
	got, _ := fcc["allowedFunctionNames"].([]string)
	if got[0] != "get-weather.v2" {
		t.Fatalf("allowed[0] valid name altered: %v", got[0])
	}
	if got[1] != "my_tool_v2" {
		t.Fatalf("allowed[1] not sanitized (expected my_tool_v2): got %v", got[1])
	}
}

func TestNormalizeToolConfigNoOpWhenAbsent(t *testing.T) {
	// Must not panic.
	NormalizeToolConfig(map[string]any{})
	NormalizeToolConfig(map[string]any{"toolConfig": "wrong-type"})
	NormalizeToolConfig(map[string]any{"toolConfig": map[string]any{}})
}
