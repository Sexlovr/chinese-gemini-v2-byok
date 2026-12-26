package transform

import (
	"encoding/json"
	"testing"
)

func TestConvertSchemaToVertexUppercasesTypes(t *testing.T) {
	in := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"location": map[string]any{
				"type":        "string",
				"description": "City name",
			},
			"count": map[string]any{"type": "integer"},
			"enabled": map[string]any{"type": "boolean"},
		},
		"required": []any{"location"},
	}
	out := ConvertSchemaToVertex(in)
	if out["type"] != "OBJECT" {
		t.Fatalf("type=%v want OBJECT", out["type"])
	}
	// properties is a Vertex `repeated PropertiesEntry` list form
	// [{key, value}, ...]; the dict form is rejected upstream as
	// "PropertiesEntry.key is null".
	props, ok := out["properties"].([]any)
	if !ok {
		t.Fatalf("properties must be []any (PropertiesEntry list), got %T", out["properties"])
	}
	if len(props) != 3 {
		t.Fatalf("expected 3 PropertiesEntry, got %d", len(props))
	}
	// Build a name→sub map from the entries for easy lookup.
	byKey := map[string]map[string]any{}
	for _, eAny := range props {
		e, ok := eAny.(map[string]any)
		if !ok {
			t.Fatalf("PropertiesEntry is not a dict: %T", eAny)
		}
		k, _ := e["key"].(string)
		v, _ := e["value"].(map[string]any)
		byKey[k] = v
	}
	if byKey["location"]["type"] != "STRING" {
		t.Fatalf("location.type=%v want STRING", byKey["location"]["type"])
	}
	if byKey["count"]["type"] != "INTEGER" {
		t.Fatalf("count.type=%v want INTEGER", byKey["count"]["type"])
	}
	if byKey["enabled"]["type"] != "BOOLEAN" {
		t.Fatalf("enabled.type=%v want BOOLEAN", byKey["enabled"]["type"])
	}
	if r, _ := out["required"].([]any); len(r) != 1 || r[0] != "location" {
		t.Fatalf("required lost: %v", out["required"])
	}
}

func TestConvertSchemaStripsUnsupportedKeys(t *testing.T) {
	in := map[string]any{
		"type":                 "object",
		"additionalProperties":  false,
		"$schema":              "https://json-schema.org/draft-07/schema#",
		"nullable":             true,
		"definitions":          map[string]any{"X": map[string]any{}},
		"properties":           map[string]any{},
	}
	out := ConvertSchemaToVertex(in)
	for _, k := range []string{"additionalProperties", "$schema", "nullable", "definitions"} {
		if _, has := out[k]; has {
			t.Fatalf("unsupported key %q survived", k)
		}
	}
}

func TestConvertSchemaNullableUnion(t *testing.T) {
	in := map[string]any{"type": []any{"null", "string"}}
	out := ConvertSchemaToVertex(in)
	if out["type"] != "STRING" {
		t.Fatalf("type=%v want STRING (nullable union pick)", out["type"])
	}
}

func TestConvertSchemaItemsNested(t *testing.T) {
	in := map[string]any{
		"type": "array",
		"items": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"id": map[string]any{"type": "integer"},
			},
		},
	}
	out := ConvertSchemaToVertex(in)
	if out["type"] != "ARRAY" {
		t.Fatalf("type=%v want ARRAY", out["type"])
	}
	items, _ := out["items"].(map[string]any)
	if items["type"] != "OBJECT" {
		t.Fatalf("items.type=%v want OBJECT", items["type"])
	}
	// items.properties is a PropertiesEntry list, not a dict.
	propsList, ok := items["properties"].([]any)
	if !ok {
		t.Fatalf("items.properties must be []any (PropertiesEntry list), got %T", items["properties"])
	}
	if len(propsList) != 1 {
		t.Fatalf("expected 1 PropertiesEntry, got %d", len(propsList))
	}
	e, _ := propsList[0].(map[string]any)
	id, _ := e["value"].(map[string]any)
	if id["type"] != "INTEGER" {
		t.Fatalf("items.properties.id.type=%v want INTEGER", id["type"])
	}
}

func TestConvertSchemaInjectsEmptyPropertiesForObject(t *testing.T) {
	out := ConvertSchemaToVertex(map[string]any{"type": "object"})
	// properties must be the list form; a dict would be parsed as a single
	// PropertiesEntry with a null key.
	entries, ok := out["properties"].([]any)
	if !ok {
		t.Fatalf("OBJECT must have properties as []any PropertiesEntry, got %T", out["properties"])
	}
	if len(entries) != 0 {
		t.Fatalf("OBJECT with no properties must have empty list, got %v", entries)
	}
}

func TestConvertSchemaConstBecomesEnum(t *testing.T) {
	out := ConvertSchemaToVertex(map[string]any{"type": "string", "const": "usd"})
	enum, _ := out["enum"].([]any)
	if len(enum) != 1 || enum[0] != "usd" {
		t.Fatalf("const→enum wrong: %v", out["enum"])
	}
}

func TestOpenAIToolsRouteCallsRealVertexSchema(t *testing.T) {
	// End-to-end OpenAI route transform: feed OpenAI-style tools,
	// verify the resulting payload has the schema converted to Vertex.
	body := map[string]any{
		"model":    "gemini-3.7-flash",
		"messages": []any{map[string]any{"role": "user", "content": "weather in Tokyo?"}},
		"tools": []any{
			map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        "get_weather",
					"description": "Get weather",
					"parameters": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"location": map[string]any{
								"type":        "string",
								"description": "City name",
							},
						},
						"required": []any{"location"},
					},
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
	// properties must be a PropertiesEntry list (Vertex `repeated PropertiesEntry`).
	propsList, ok := params["properties"].([]any)
	if !ok {
		t.Fatalf("properties must be []any (PropertiesEntry list), got %T", params["properties"])
	}
	if len(propsList) != 1 {
		t.Fatalf("expected 1 PropertiesEntry, got %d", len(propsList))
	}
	e, _ := propsList[0].(map[string]any)
	if e["key"] != "location" {
		t.Fatalf("PropertiesEntry.key = %v, want location", e["key"])
	}
	loc, _ := e["value"].(map[string]any)
	if loc["type"] != "STRING" {
		t.Fatalf("location.type = %v, want STRING", loc["type"])
	}
	raw, _ := json.Marshal(params)
	if !contains(string(raw), `"type":"OBJECT"`) || !contains(string(raw), `"STRING"`) {
		t.Fatalf("serialized schema lacks Vertex enum strings: %s", raw)
	}
	if contains(string(raw), `"properties":{`) {
		t.Fatalf("properties escaped as dict (rejected by Vertex): %s", raw)
	}
}

func contains(s, substr string) bool { return len(s) >= len(substr) && indexOfStr(s, substr) >= 0 }

func indexOfStr(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
