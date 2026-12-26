// Package jsonx provides compact JSON marshalling helpers used across the
// vertex proxy. Mirrors the Python reference's _json_bytes_compact_sync /
// _json_bytes_default_sync: "compact" emits no insignificant whitespace,
// "default" keeps readable indentation.
package jsonx

import (
	"bytes"
	"encoding/json"
)

// MarshalCompact marshals v to compact JSON (no whitespace), preserving
// non-ASCII characters (no \uXXXX escapes) to match the reference service.
func MarshalCompact(v any) ([]byte, error) {
	buf := bytes.NewBuffer(nil)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	// json.Encoder appends a trailing newline; drop it for compact form.
	if n := len(out); n > 0 && out[n-1] == '\n' {
		out = out[:n-1]
	}
	return out, nil
}

// MarshalDefault marshals v to indented JSON.
func MarshalDefault(v any) ([]byte, error) {
	buf := bytes.NewBuffer(nil)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	if n := len(out); n > 0 && out[n-1] == '\n' {
		out = out[:n-1]
	}
	return out, nil
}

// MustMarshalCompact panics on error; for compile-time-safe constant payloads.
func MustMarshalCompact(v any) []byte {
	b, err := MarshalCompact(v)
	if err != nil {
		panic(err)
	}
	return b
}

// Unmarshal is a thin wrapper around encoding/json for symmetry.
func Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

// NormalizeMap ensures nested JSON-like values use map[string]any so that
// downstream transformation code can uniformly address them. Maps returned
// by encoding/json already use string keys, but slices of maps may be
// typed as []any; we recurse and coerce where possible.
func NormalizeMap(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			t[k] = NormalizeMap(val)
		}
		return t
	case []any:
		for i, val := range t {
			t[i] = NormalizeMap(val)
		}
		return t
	default:
		return v
	}
}
