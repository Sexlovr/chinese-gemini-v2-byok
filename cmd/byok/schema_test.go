package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func sanitizeJSON(t *testing.T, raw string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("bad test schema: %v", err)
	}
	return sanitizeToolSchema(m)
}

func mustContain(t *testing.T, m map[string]any, key string) any {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("expected key %q in %v", key, m)
	}
	return v
}

// The exact shape ZCode sends: $schema, propertyNames, additionalProperties,
// type unions — the fields from the 400 error report.
func TestSanitizeZCodeStyleToolSchema(t *testing.T) {
	out := sanitizeJSON(t, `{
		"type": "object",
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"properties": {
			"command": {"type": "string", "description": "The command", "minLength": 1},
			"env": {
				"type": "object",
				"additionalProperties": {"type": "string"},
				"propertyNames": {"pattern": "^[A-Z_]+$"}
			},
			"timeout": {"type": ["integer", "null"], "minimum": 0},
			"mode": {"const": "fast"}
		},
		"required": ["command"]
	}`)
	if out["$schema"] != nil {
		t.Fatalf("$schema must be stripped: %v", out)
	}
	if _, has := out["type"]; !has || out["type"] != "OBJECT" {
		t.Fatalf("type must be uppercased OBJECT: %v", out["type"])
	}
	props, _ := mustContain(t, out, "properties").(map[string]any)
	cmd, _ := props["command"].(map[string]any)
	if cmd["type"] != "STRING" || cmd["minLength"] != float64(1) {
		t.Fatalf("command prop: %v", cmd)
	}
	env, _ := props["env"].(map[string]any)
	if env["propertyNames"] != nil {
		t.Fatalf("propertyNames must be stripped: %v", env)
	}
	ap, _ := env["additionalProperties"].(map[string]any)
	if ap == nil || ap["type"] != "STRING" {
		t.Fatalf("additionalProperties (schema form, documented on v1) must survive sanitized: %v", env)
	}
	to, _ := props["timeout"].(map[string]any)
	if to["type"] != "INTEGER" {
		t.Fatalf("union type: %v", to)
	}
	if to["nullable"] != true {
		t.Fatalf("['integer','null'] must set nullable:true: %v", to)
	}
	mode, _ := props["mode"].(map[string]any)
	enum, _ := mode["enum"].([]any)
	if len(enum) != 1 || enum[0] != "fast" {
		t.Fatalf("const → enum: %v", mode)
	}
	if out["required"] == nil {
		t.Fatalf("required must survive: %v", out)
	}
}

func TestSanitizeResolvesRefsAndDefs(t *testing.T) {
	out := sanitizeJSON(t, `{
		"type": "object",
		"$defs": {"entry": {"type": "object", "properties": {"path": {"type": "string"}, "children": {"type": "array", "items": {"$ref": "#/$defs/entry"}}}}},
		"properties": {"tree": {"$ref": "#/$defs/entry"}}
	}`)
	if out["$defs"] != nil {
		t.Fatalf("$defs must be stripped after inlining: %v", out)
	}
	props, _ := mustContain(t, out, "properties").(map[string]any)
	tree, _ := props["tree"].(map[string]any)
	tp, _ := mustContain(t, tree, "properties").(map[string]any)
	if _, has := tp["path"]; !has {
		t.Fatalf("$ref must be inlined: %v", tree)
	}
	// Recursive $ref inside the resolved def: cycle guard turns it into an
	// opaque OBJECT, not a stack overflow.
	children, _ := tp["children"].(map[string]any)
	items, _ := children["items"].(map[string]any)
	if items["type"] != "OBJECT" {
		t.Fatalf("cycle should degrade to OBJECT: %v", items)
	}
}

func TestSanitizeDropsUnknownKeysAndComposes(t *testing.T) {
	out := sanitizeJSON(t, `{
		"type": "object",
		"$comment": "hi",
		"deprecated": true,
		"examples": [{"a": 1}],
		"multipleOf": 2,
		"exclusiveMinimum": 0,
		"unevaluatedProperties": false,
		"dependentRequired": {"a": ["b"]},
		"if": {"type": "object"}, "then": {}, "else": {},
		"contains": {"type": "string"},
		"patternProperties": {"^x": {"type": "string"}},
		"oneOf": [{"type": "string"}, {"type": "number"}],
		"properties": {"list": {"type": "array", "prefixItems": [{"type": "string"}, {"type": "number"}]}}
	}`)
	for _, bad := range []string{"$comment", "deprecated", "examples", "multipleOf", "exclusiveMinimum", "unevaluatedProperties", "dependentRequired", "if", "then", "else", "contains", "patternProperties", "prefixItems"} {
		if _, has := out[bad]; has {
			t.Fatalf("%q must be stripped", bad)
		}
	}
	props, _ := mustContain(t, out, "properties").(map[string]any)
	list, _ := props["list"].(map[string]any)
	if _, has := list["items"]; !has {
		t.Fatalf("prefixItems must degrade to items: %v", list)
	}
	if items, _ := list["items"].(map[string]any); items["type"] != "STRING" {
		t.Fatalf("items from first prefixItems entry: %v", list["items"])
	}
	anyOf, _ := mustContain(t, out, "anyOf").([]any)
	if len(anyOf) != 2 {
		t.Fatalf("oneOf → anyOf: %v", out["anyOf"])
	}
}

func TestSanitizeAllOfMerge(t *testing.T) {
	out := sanitizeJSON(t, `{
		"allOf": [
			{"type": "object", "properties": {"path": {"type": "string"}}},
			{"properties": {"offset": {"type": "integer"}}, "required": ["offset"]}
		]
	}`)
	if out["type"] != "OBJECT" {
		t.Fatalf("allOf merge should yield OBJECT: %v", out)
	}
	props, _ := mustContain(t, out, "properties").(map[string]any)
	if _, has := props["path"]; !has {
		t.Fatalf("merged properties: %v", props)
	}
	if _, has := props["offset"]; !has {
		t.Fatalf("merged properties: %v", props)
	}
	req, _ := mustContain(t, out, "required").([]any)
	if len(req) != 1 || req[0] != "offset" {
		t.Fatalf("required union: %v", req)
	}
}

func TestSanitizeMinimumShape(t *testing.T) {
	out := sanitizeToolSchema(nil)
	if out["type"] != "OBJECT" {
		t.Fatalf("nil → OBJECT: %v", out)
	}
	out = sanitizeJSON(t, `{"properties": {"a": {"type": "boolean"}}}`)
	if out["type"] != "OBJECT" {
		t.Fatalf("typeless root gets OBJECT: %v", out)
	}
}

// End-to-end through buildGemBody: the OpenAI wire tool payload must come out
// the other side with a Vertex-clean parameters object.
func TestBuildGemBodySanitizesToolParameters(t *testing.T) {
	req := &oaiReq{
		Model: "gemini-4-neon",
		Messages: []oaiMessage{
			{Role: "user", Content: json.RawMessage(`"run it"`)},
		},
		Tools: []oaiTool{{
			Type: "function",
			Function: struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
			}{
				Name:        "bash",
				Description: "Run a shell command",
				Parameters:  json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"command":{"type":["string","null"]},"env":{"type":"object","additionalProperties":{"type":"string"},"propertyNames":{"pattern":"^A"}}},"required":["command"]}`),
			},
		}},
	}
	body, err := buildGemBody(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(body)
	encoded := string(raw)
	for _, bad := range []string{`"$schema"`, `"propertyNames"`, `"type":"string"`, `"type":["string","null"]`} {
		if strings.Contains(encoded, bad) {
			t.Fatalf("upstream body still contains %q: %s", bad, encoded)
		}
	}
	tools, _ := body["tools"].([]any)
	first, _ := tools[0].(map[string]any)
	decls, _ := first["functionDeclarations"].([]any)
	decl, _ := decls[0].(map[string]any)
	params, _ := decl["parameters"].(map[string]any)
	if params["type"] != "OBJECT" {
		t.Fatalf("parameters type: %v", params)
	}
	props, _ := params["properties"].(map[string]any)
	command, _ := props["command"].(map[string]any)
	if command["type"] != "STRING" || command["nullable"] != true {
		t.Fatalf("union type normalized: %v", command)
	}
}
