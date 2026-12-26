package transform

import (
	"strings"
)

// VertexAISchemaType lists the uppercase enum values accepted by Google's
// Vertex AI Studio anonymous batchGraphql endpoint. The endpoint parses
// `functionDeclarations.parameters.type` against the GraphQL enum
// `google_cloud_aiplatform_ui_Type`; lowercase JSON-Schema values
// ("object", "string", ...) are rejected with:
//
//	"Invalid value for variable $tools. Error in
//	 $tools.functionDeclarations.parameters.type: invalid value for type
//	 google_cloud_aiplatform_ui_Type"
//
// Confirmed against the official Gemini API function-calling docs
// (ai.google.dev/gemini-api/docs/function-calling, Aug 2026): the UI/Vertex
// Surface takes uppercase enum values, the standard publish API takes
// lowercase. We always emit uppercase because every request goes through
// the anonymous Vertex batchGraphql path.
var jsonSchemaToVertexType = map[string]string{
	"object":  "OBJECT",
	"string":  "STRING",
	"integer": "INTEGER",
	"number":  "NUMBER",
	"boolean": "BOOLEAN",
	"array":   "ARRAY",
	"null":    "OBJECT", // best-effort fallback
}

// unsupportedSchemaKeys are JSON Schema keys the Vertex UI Type system
// silently drops. Mirror the Python reference's _sanitize_schema_for_gemini
// list (chinese-gemini/src/api/oai_adapter.py:793). Keeping them through
// produces "Request contains an invalid argument" on the GraphQL endpoint.
var unsupportedSchemaKeys = map[string]bool{
	"$schema":              true,
	"$id":                  true,
	"$defs":                true,
	"definitions":          true,
	"additionalProperties": true,
	"patternProperties":    true,
	"unevaluatedProperties": true,
	"dependentSchemas":     true,
	"if":                   true,
	"then":                 true,
	"else":                 true,
	"not":                  true,
	"examples":             true,
	"default":              true,
	"nullable":             true,
}

// ConvertSchemaToVertex recursively converts a standard JSON Schema
// (OpenAI-style function parameters) into a Vertex AI UI-compatible
// schema. Applies four transformations:
//
//  1. Uppercases the `type` field. If `type` is a list (OpenID-style
//     "nullable" unions like ["null","string"]), the first non-null
//     branch wins.
//  2. Strips unsupported JSON Schema keys (unsupportedSchemaKeys).
//  3. Recurses into `properties` (dict of name→sub-schema) and `items`,
//     converting nested `properties` to the PropertiesEntry form Vertex
//     expects.
//  4. Rewrites `properties` from a JSON-Schema dict (`{name: sub}`) into
//     the Vertex `repeated PropertiesEntry` list form
//     (`[{"key": name, "value": sub}, ...]`). Vertex's batchGraphql
//     endpoint rejects the dict form with:
//     `google.cloud.aiplatform.ui.Schema.PropertiesEntry.key is null`
//     Mirrors the Python reference `_to_native_schema`
//     (chinese-gemini/src/api/transform.py:542).
//
// `const` is rewritten to `enum:[value]` so single-value constants survive.
// `allOf`/`anyOf`/`oneOf` are flattened best-effort like the Python
// reference does.
func ConvertSchemaToVertex(schema map[string]any) map[string]any {
	if schema == nil {
		return map[string]any{"type": "OBJECT", "properties": []any{}}
	}

	out := make(map[string]any, len(schema))
	for k, v := range schema {
		if unsupportedSchemaKeys[k] {
			continue
		}
		switch k {
		case "type":
			out["type"] = normalizeVertexType(v)
		case "const":
			out["enum"] = []any{v}
		case "properties":
			out["properties"] = convertPropertiesToVertexList(v)
		case "items":
			if itemsMap, ok := v.(map[string]any); ok {
				out["items"] = ConvertSchemaToVertex(itemsMap)
			} else {
				out["items"] = v
			}
		case "allOf", "anyOf", "oneOf":
			flat := flattenComposedSchema(k, v)
			for fk, fv := range flat {
				if existing, ok := out[fk]; ok && isSchemaValue(existing) {
					// Don't overwrite a directly-specified field with the
					// flattened one, but fill missing ones.
					continue
				}
				out[fk] = fv
			}
		default:
			out[k] = v
		}
	}

	// If type=OBJECT (after uppercasing) but properties missing/weeded out,
	// inject an empty properties list — Vertex requires it on OBJECT
	// schemas (`properties is required for OBJECT type`), and the list
	// form must be used (empty dict would be parsed as a single
	// PropertiesEntry with a null key).
	if t, _ := out["type"].(string); t == "OBJECT" {
		if _, has := out["properties"]; !has {
			out["properties"] = []any{}
		}
	}
	return out
}

// convertPropertiesToVertexList converts a JSON-Schema `properties` dict
// (name→sub-schema) into the Vertex `repeated PropertiesEntry` list form
// ([{key, value}, ...]). Accepts three input shapes:
//   - dict: converts each entry recursively.
//   - list (already in PropertiesEntry form): normalizes each entry's value.
//   - anything else: returns an empty list.
func convertPropertiesToVertexList(v any) any {
	switch props := v.(type) {
	case map[string]any:
		entries := make([]any, 0, len(props))
		// Iterate a stable order: keys sorted alphabetically so test
		// assertions are deterministic.
		names := make([]string, 0, len(props))
		for name := range props {
			names = append(names, name)
		}
		sortStringsAsc(names)
		for _, name := range names {
			sub := props[name]
			var subOut map[string]any
			if subMap, ok := sub.(map[string]any); ok {
				subOut = ConvertSchemaToVertex(subMap)
			} else {
				subOut = map[string]any{"type": "OBJECT", "properties": []any{}}
			}
			entries = append(entries, map[string]any{
				"key":   name,
				"value": subOut,
			})
		}
		return entries
	case []any:
		// Already in [{key, value}] form — still normalize entries so
		// types are uppercased and nested properties get converted.
		entries := make([]any, 0, len(props))
		for _, e := range props {
			entry, ok := e.(map[string]any)
			if !ok {
				continue
			}
			ne := map[string]any{}
			if k, has := entry["key"]; has {
				ne["key"] = k
			}
			if val, has := entry["value"]; has {
				if valMap, ok := val.(map[string]any); ok {
					ne["value"] = ConvertSchemaToVertex(valMap)
				} else {
					ne["value"] = val
				}
			}
			entries = append(entries, ne)
		}
		return entries
	default:
		return []any{}
	}
}

// sortStringsAsc sorts a string slice in place, ascending. Avoids pulling
// in the sort package for a one-off.
func sortStringsAsc(s []string) {
	for i := 1; i < len(s); i++ {
		j := i
		for j > 0 && s[j-1] > s[j] {
			s[j-1], s[j] = s[j], s[j-1]
			j--
		}
	}
}

// EnsureFunctionParametersSchema guarantees a `parameters` object satisfies the
// minimum Vertex requirements: must be a dict, must have a `type`, must be
// OBJECT with a `properties` list if no more specific type is set. Use this
// AFTER ConvertSchemaToVertex to wrap user-supplied parameters safely.
func EnsureFunctionParametersSchema(schema any) map[string]any {
	if schema == nil {
		return map[string]any{"type": "OBJECT", "properties": []any{}}
	}
	m, ok := schema.(map[string]any)
	if !ok {
		return map[string]any{"type": "OBJECT", "properties": []any{}}
	}
	if _, has := m["type"]; !has {
		m["type"] = "OBJECT"
	}
	if t, _ := m["type"].(string); strings.EqualFold(t, "OBJECT") {
		if _, has := m["properties"]; !has {
			m["properties"] = []any{}
		}
	}
	return m
}

// normalizeVertexType uppercases a JSON Schema `type` value.
// Handles string, list-of-strings (nullable unions), and falls back to OBJECT.
func normalizeVertexType(v any) string {
	switch t := v.(type) {
	case string:
		if upper, ok := jsonSchemaToVertexType[strings.ToLower(t)]; ok {
			return upper
		}
		return strings.ToUpper(t)
	case []any:
		// ["null", "<real type>"] — pick first non-null.
		for _, item := range t {
			if s, ok := item.(string); ok && strings.ToLower(s) != "null" {
				if upper, ok := jsonSchemaToVertexType[strings.ToLower(s)]; ok {
					return upper
				}
				return strings.ToUpper(s)
			}
		}
		return "OBJECT"
	case []string:
		for _, s := range t {
			if strings.ToLower(s) != "null" {
				if upper, ok := jsonSchemaToVertexType[strings.ToLower(s)]; ok {
					return upper
				}
				return strings.ToUpper(s)
			}
		}
		return "OBJECT"
	default:
		return "OBJECT"
	}
}

// flattenComposedSchema flattens OpenAI's allOf/anyOf/oneOf into a single
// inline schema the Vertex UI accepts. Mirrors the Python reference's
// _flatten_composed_schema (chinese-gemini/src/api/oai_adapter.py:821).
func flattenComposedSchema(kind string, value any) map[string]any {
	variants := []map[string]any{}
	switch v := value.(type) {
	case []any:
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				variants = append(variants, m)
			}
		}
	case []map[string]any:
		variants = append(variants, v...)
	}
	if len(variants) == 0 {
		return map[string]any{}
	}

	if kind == "allOf" {
		merged := map[string]any{}
		required := []any{}
		properties := map[string]any{}
		for _, variant := range variants {
			for k, val := range variant {
				switch k {
				case "properties":
					if p, ok := val.(map[string]any); ok {
						for name, sub := range p {
							properties[name] = sub
						}
					}
				case "required":
					if r, ok := val.([]any); ok {
						for _, item := range r {
							already := false
							for _, e := range required {
								if e == item {
									already = true
									break
								}
							}
							if !already {
								required = append(required, item)
							}
						}
					}
				default:
					merged[k] = val
				}
			}
		}
		if len(properties) > 0 {
			merged["properties"] = properties
			if _, has := merged["type"]; !has {
				merged["type"] = "object"
			}
		}
		if len(required) > 0 {
			merged["required"] = required
		}
		return ConvertSchemaToVertex(merged)
	}

	// anyOf / oneOf: prefer the first dict-variant. If every variant is an
	// object, merge their properties into a single object schema.
	allObject := true
	for _, v := range variants {
		if t, _ := v["type"].(string); strings.ToLower(t) != "object" {
			allObject = false
			break
		}
	}
	if allObject {
		merged := map[string]any{"type": "object"}
		props := map[string]any{}
		for _, v := range variants {
			if p, ok := v["properties"].(map[string]any); ok {
				for name, sub := range p {
					props[name] = sub
				}
			}
		}
		if len(props) > 0 {
			merged["properties"] = props
		}
		return ConvertSchemaToVertex(merged)
	}
	return ConvertSchemaToVertex(variants[0])
}

func isSchemaValue(v any) bool {
	switch v.(type) {
	case map[string]any, []any, string, bool, float64, int, int64, nil:
		return true
	}
	return false
}
