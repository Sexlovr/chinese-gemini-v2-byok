// Package transform — normalize.go
//
// Native-route contents normalization, ported from the Python reference
// (src/api/transform.py:_normalize_contents/_normalize_content). The
// anonymous batchGraphql endpoint REQUIRES an explicit valid role on every
// content entry ("user", "model", "function") — a payload without roles
// (legal in the public Gemini REST API) fails upstream with
// "Please use a valid role: user, model.".
package transform

import "strings"

// NormalizeContentsRoles walks a native Gemini payload's contents and
// guarantees every entry carries a valid role: missing → "user",
// "assistant" → "model", "tool" → "function". Also accepts a bare
// systemInstruction-style contents array. Mutates in place; returns the
// normalized contents.
func NormalizeContentsRoles(payload map[string]any) {
	contents, ok := payload["contents"].([]any)
	if !ok {
		return
	}
	for _, cAny := range contents {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		role, _ := c["role"].(string)
		switch role {
		case "user", "model", "function":
			// already valid
		case "assistant":
			c["role"] = "model"
		case "tool":
			c["role"] = "function"
		default:
			c["role"] = "user"
		}
	}
}

// NormalizeTools walks a native Gemini payload's `tools` array and
// rewrites every `functionDeclarations[].parameters` schema into the
// Vertex UI schema enum format (UPPERCASE type, stripped unsupported keys,
// recursively). Without this, native clients passing standard JSON Schema
// tools hit the same upstream 400 as OpenAI clients:
//
//	"Invalid value for variable $tools. Error in
//	 $tools.functionDeclarations.parameters.type: invalid value for type
//	 google_cloud_aiplatform_ui_Type"
//
// Leaves non-function tool wrappers (googleSearch, codeExecution, etc.)
// untouched. Mutates in place.
func NormalizeTools(payload map[string]any) {
	tools, ok := payload["tools"].([]any)
	if !ok {
		return
	}
	for _, tAny := range tools {
		t, ok := tAny.(map[string]any)
		if !ok {
			continue
		}
		decls, ok := t["functionDeclarations"].([]any)
		if !ok {
			continue
		}
		for _, dAny := range decls {
			d, ok := dAny.(map[string]any)
			if !ok {
				continue
			}
			if params, ok := d["parameters"].(map[string]any); ok {
				d["parameters"] = EnsureFunctionParametersSchema(ConvertSchemaToVertex(params))
			} else if _, has := d["parameters"]; !has {
				// Same list-form fallback as the OpenAI route — the dict
				// form is rejected upstream as "PropertiesEntry.key is null".
				d["parameters"] = map[string]any{"type": "OBJECT", "properties": []any{}}
			}
			if pjs, ok := d["parametersJsonSchema"].(map[string]any); ok {
				d["parametersJsonSchema"] = ConvertSchemaToVertex(pjs)
			}
		}
	}
}

// NormalizeToolConfig uppercases mode and sanitizes allowedFunctionNames
// on a native Gemini `toolConfig.functionCallingConfig` block. Native
// clients build this themselves, but the anonymous batchGraphql endpoint
// is strict about mode casing (only AUTO/ANY/NONE/MODE_UNSPECIFIED are
// accepted) and function-name charset (must match the declaration's
// sanitized form or the upstream returns "allowedFunctionNames entry
// does not match any function_declarations[].name").
// Mutates in place.
func NormalizeToolConfig(payload map[string]any) {
	tc, ok := payload["toolConfig"].(map[string]any)
	if !ok {
		return
	}
	fcc, ok := tc["functionCallingConfig"].(map[string]any)
	if !ok {
		return
	}
	if mode, ok := fcc["mode"].(string); ok {
		up := strings.ToUpper(mode)
		switch up {
		case "AUTO", "ANY", "NONE", "MODE_UNSPECIFIED":
			fcc["mode"] = up
		default:
			// Unknown mode — leave it alone; the upstream error is more
			// diagnostic than silently coercing.
		}
	}
	if allowed, ok := fcc["allowedFunctionNames"].([]any); ok {
		out := make([]string, 0, len(allowed))
		for _, a := range allowed {
			if name, ok := a.(string); ok && name != "" {
				out = append(out, SanitizeFunctionName(name))
			}
		}
		fcc["allowedFunctionNames"] = out
	}
}

// SanitizeResponseParts strips empty placeholder part fields from a Gemini
// response before it goes back to native clients (ported from the Python
// reference's _sanitize_downstream_chunk/_part). The anonymous upstream
// pads every part with empty functionCall/fileData/inlineData/data fields
// that confuse strict clients.
func SanitizeResponseParts(res map[string]any) {
	if res == nil {
		return
	}
	candidates, ok := res["candidates"].([]any)
	if !ok {
		return
	}
	for _, cAny := range candidates {
		c, ok := cAny.(map[string]any)
		if !ok {
			continue
		}
		content, ok := c["content"].(map[string]any)
		if !ok {
			continue
		}
		parts, ok := content["parts"].([]any)
		if !ok {
			continue
		}
		for _, pAny := range parts {
			p, ok := pAny.(map[string]any)
			if !ok {
				continue
			}
			for _, key := range []string{"inlineData", "inline_data", "fileData", "file_data", "functionCall", "function_call", "functionResponse", "function_response"} {
				if v, has := p[key]; has && !hasMeaningfulValue(v) {
					delete(p, key)
				}
			}
			if p["data"] == "text" {
				delete(p, "data")
			}
			if p["type"] == "text" {
				delete(p, "type")
			}
		}
	}
}

func hasMeaningfulValue(v any) bool {
	switch val := v.(type) {
	case nil:
		return false
	case bool:
		return val
	case string:
		return val != ""
	case map[string]any:
		for _, x := range val {
			if hasMeaningfulValue(x) {
				return true
			}
		}
		return false
	case []any:
		for _, x := range val {
			if hasMeaningfulValue(x) {
				return true
			}
		}
		return false
	}
	return true
}
