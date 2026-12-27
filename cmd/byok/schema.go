// schema.go — OpenAI/JSON-Schema tool `parameters` → Vertex v1 Schema
// sanitizer for the publishers route.
//
// The upstream parsers reject ANY schema field outside the Vertex v1 Schema
// object with HTTP 400:
//
//	Invalid JSON payload received. Unknown name "$schema" at
//	'tools[0].function_declarations[0].parameters': Cannot find field.
//
// Coding agents (ZCode, Claude Code, …) emit full JSON-Schema 2020-12 —
// `$schema`, `propertyNames`, `prefixItems`, `$defs`/`$ref`, `type` unions,
// `additionalProperties` — so a verbatim pass-through breaks every agentic
// tool call even though plain OpenAI-style tools worked.
//
// Strategy is an ALLOWLIST (not a blocklist): keep exactly the 26 fields the
// reference documents (docs.cloud.google.com/vertex-ai/docs/reference/rest/
// v1/Schema, "a subset of the OpenAPI 3.0 Schema Object", Dec 2026) and drop
// everything else, normalizing on the way:
//
//   - `type` → uppercase Vertex enum; union lists (["string","null"]) →
//     first non-null type + `nullable: true`
//   - `const` → `enum:[value]`
//   - `oneOf` → `anyOf` (sanitized element-wise)
//   - `allOf` → best-effort merge (properties + required union)
//   - `prefixItems` → `items` (first element — best-effort tuple form)
//   - `$ref: "#/$defs/X"` / `"#/definitions/X"` → inlined (cycle-guarded);
//     unresolvable refs degrade to the sibling keys or an OBJECT
//   - `properties` stays in the documented dict form (the PropertiesEntry
//     list rewrite is only needed by the batchGraphql UI endpoint, not the
//     publishers REST route this server relays to)
package main

import (
	"strconv"
	"strings"
)

// vertexSchemaAllow is the exact documented field set of the Vertex v1
// Schema object. Everything else is dropped upstream as "Unknown name".
var vertexSchemaAllow = map[string]bool{
	"type": true, "format": true, "title": true, "description": true,
	"nullable": true, "default": true, "example": true,
	"items": true, "minItems": true, "maxItems": true, "enum": true,
	"properties": true, "propertyOrdering": true, "required": true,
	"minProperties": true, "maxProperties": true,
	"minimum": true, "maximum": true, "minLength": true, "maxLength": true,
	"pattern": true, "anyOf": true, "additionalProperties": true,
	"ref": true, "defs": true,
}

// vertexTypeUppercase maps JSON-Schema (lowercase) type names to the Vertex
// enum names (canonical proto3 JSON form — accepted by every surface).
var vertexTypeUppercase = map[string]string{
	"object":  "OBJECT",
	"string":  "STRING",
	"integer": "INTEGER",
	"number":  "NUMBER",
	"boolean": "BOOLEAN",
	"array":   "ARRAY",
	"null":    "NULL",
}

// sanitizeToolSchema converts an OpenAI tool's `parameters` JSON Schema into
// the Vertex v1 subset and guarantees the top-level minimum shape (a map with
// a type; OBJECT when absent/underdetermined).
func sanitizeToolSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return map[string]any{"type": "OBJECT"}
	}
	out, _ := sanitizeSchemaNode(schema, schema, nil).(map[string]any)
	if out == nil {
		return map[string]any{"type": "OBJECT"}
	}
	if _, has := out["type"]; !has {
		out["type"] = "OBJECT"
	}
	return out
}

// sanitizeSchemaNode walks one schema node. root stays the ORIGINAL
// (unsanitized) schema so $refs can resolve against $defs; seen guards
// reference cycles.
func sanitizeSchemaNode(node, root map[string]any, seen []string) any {
	// Inline local $refs before anything else ("#/$defs/x", "#/definitions/x",
	// any "#/..." JSON pointer). Non-local refs (URLs) fall through and get
	// dropped by the allowlist.
	if ref, ok := node["$ref"].(string); ok && strings.HasPrefix(ref, "#/") {
		for _, s := range seen {
			if s == ref {
				return map[string]any{"type": "OBJECT"} // cycle → opaque object
			}
		}
		if target := lookupSchemaPointer(root, ref); target != nil {
			return sanitizeSchemaNode(target, root, append(seen, ref))
		}
	}

	out := map[string]any{}
	typeSaysNullable := false
	for k, v := range node {
		switch k {
		case "type":
			t, nullable := normalizeVertexType(v)
			out["type"] = t
			typeSaysNullable = nullable
		case "const":
			out["enum"] = []any{v}
		case "$ref":
			// handled above / dropped
		case "oneOf", "anyOf":
			out["anyOf"] = sanitizeSchemaList(v, root, seen)
		case "allOf":
			for fk, fv := range flattenAllOf(v, root, seen) {
				if _, dup := out[fk]; !dup {
					out[fk] = fv
				}
			}
		case "prefixItems":
			// JSON-Schema 2020-12 tuple form — Vertex has no equivalent; best
			// effort: items = first element's schema.
			if arr, ok := v.([]any); ok && len(arr) > 0 {
				if m, ok := arr[0].(map[string]any); ok {
					if _, has := out["items"]; !has {
						out["items"] = sanitizeSchemaNode(m, root, seen)
					}
				}
			}
		case "items":
			switch it := v.(type) {
			case map[string]any:
				out["items"] = sanitizeSchemaNode(it, root, seen)
			case []any:
				// legacy draft-04 tuple form → first element
				if len(it) > 0 {
					if m, ok := it[0].(map[string]any); ok {
						out["items"] = sanitizeSchemaNode(m, root, seen)
					}
				}
			default:
				out["items"] = v
			}
		case "properties":
			if props, ok := v.(map[string]any); ok {
				clean := make(map[string]any, len(props))
				for name, sub := range props {
					if sm, ok := sub.(map[string]any); ok {
						clean[name] = sanitizeSchemaNode(sm, root, seen)
					} else {
						clean[name] = map[string]any{"type": "OBJECT"}
					}
				}
				out["properties"] = clean
			} else {
				out["properties"] = map[string]any{}
			}
		case "additionalProperties":
			// Documented on the v1 route: boolean OR schema (both fine);
			// schema form gets sanitized like any sub-node.
			if m, ok := v.(map[string]any); ok {
				out["additionalProperties"] = sanitizeSchemaNode(m, root, seen)
			} else {
				out["additionalProperties"] = v
			}
		default:
			if vertexSchemaAllow[k] {
				out[k] = v
			}
			// everything else: JSON-Schema-isms upstream rejects → dropped
		}
	}
	if typeSaysNullable {
		if _, has := out["nullable"]; !has {
			out["nullable"] = true
		}
	}
	return out
}

// sanitizeSchemaList sanitizes every dict element of a composed-schema list
// (anyOf/oneOf variants).
func sanitizeSchemaList(v any, root map[string]any, seen []string) []any {
	arr, ok := v.([]any)
	if !ok {
		return []any{}
	}
	out := make([]any, 0, len(arr))
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			out = append(out, sanitizeSchemaNode(m, root, seen))
		}
	}
	return out
}

// flattenAllOf merges allOf variants into a single schema: properties and
// required are unioned, other keys take the first occurrence. Direct keys on
// the parent node win over the merged ones (caller handles precedence).
func flattenAllOf(v any, root map[string]any, seen []string) map[string]any {
	arr, ok := v.([]any)
	if !ok {
		return map[string]any{}
	}
	merged := map[string]any{}
	props := map[string]any{}
	var required []any
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		clean, _ := sanitizeSchemaNode(m, root, seen).(map[string]any)
		if clean == nil {
			continue
		}
		for k, val := range clean {
			switch k {
			case "properties":
				if p, ok := val.(map[string]any); ok {
					for name, sub := range p {
						props[name] = sub
					}
				}
			case "required":
				if r, ok := val.([]any); ok {
					for _, e := range r {
						dup := false
						for _, x := range required {
							if x == e {
								dup = true
								break
							}
						}
						if !dup {
							required = append(required, e)
						}
					}
				}
			default:
				if _, dup := merged[k]; !dup {
					merged[k] = val
				}
			}
		}
	}
	if len(props) > 0 {
		merged["properties"] = props
		if _, has := merged["type"]; !has {
			merged["type"] = "OBJECT"
		}
	}
	if len(required) > 0 {
		merged["required"] = required
	}
	return merged
}

// normalizeVertexType uppercases a JSON-Schema type value. Union lists
// (["string","null"]) pick the first non-null member and report nullability.
func normalizeVertexType(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		if upper, ok := vertexTypeUppercase[strings.ToLower(t)]; ok {
			return upper, false
		}
		return strings.ToUpper(t), false
	case []any:
		picked, found, nullable := "OBJECT", false, false
		for _, item := range t {
			s, ok := item.(string)
			if !ok {
				continue
			}
			if strings.ToLower(s) == "null" {
				nullable = true
				continue
			}
			if !found {
				if upper, ok := vertexTypeUppercase[strings.ToLower(s)]; ok {
					picked = upper
				} else {
					picked = strings.ToUpper(s)
				}
				found = true
			}
		}
		return picked, nullable
	}
	return "OBJECT", false
}

// lookupSchemaPointer resolves a local JSON pointer ("#/$defs/foo") inside
// the root schema. Segments walk maps (and numeric indexes into arrays);
// ~0/~1 escapes are decoded. Returns nil when any segment misses.
func lookupSchemaPointer(root map[string]any, pointer string) map[string]any {
	segments := strings.Split(strings.TrimPrefix(pointer, "#/"), "/")
	var cur any = root
	for _, seg := range segments {
		seg = strings.ReplaceAll(seg, "~1", "/")
		seg = strings.ReplaceAll(seg, "~0", "~")
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil
			}
			cur = node[idx]
		default:
			return nil
		}
	}
	m, _ := cur.(map[string]any)
	return m
}
