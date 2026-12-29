package main

// Multi-provider key pools: Vertex express keys and AI Studio keys can BOTH
// start with AQ. now (AI Studio keys minted ~2026-09+ share the prefix), so
// the provider cannot be guessed from the prefix alone. Routing:
//   1. EXPLICIT TAG wins: keys stored as "ai:KEY" or "vr:KEY" — produced by
//      the VERTEX_KEYS="vr=k1,k2;ai=k3,k4" env syntax (the dashboard
//      textarea accepts the same syntax plus inline "ai:KEY" entries).
//   2. Untagged: AIza* -> AI Studio; anything else starts on Vertex, with
//      per-key auto-detection — a telltale 403 flips the key to the other
//      endpoint (cached in byokProv) and the retry loop re-routes.
//
// Both providers accept the SAME x-goog-api-key header and the same native
// Gemini generateContent proto (NOT an OpenAI-compat layer — safetySettings
// OFF is honored on the native path, live-verified). Only the URL base
// differs.

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
)

const aiStudioBase = "https://generativelanguage.googleapis.com/v1beta/models/"

// byokProv caches auto-detected providers for untagged keys (bare key -> provider).
var byokProv sync.Map

// routeKey splits an optionally-tagged key into (provider, bareKey, tagged).
func routeKey(key string) (provider, bare string, tagged bool) {
	k := strings.TrimSpace(key)
	switch {
	case strings.HasPrefix(k, "ai:"):
		return "ai-studio", strings.TrimSpace(strings.TrimPrefix(k, "ai:")), true
	case strings.HasPrefix(k, "vr:"):
		return "vertex", strings.TrimSpace(strings.TrimPrefix(k, "vr:")), true
	case strings.HasPrefix(k, "AIza"):
		return "ai-studio", k, false
	default:
		return "vertex", k, false
	}
}

// resolveProvider routes a key, honoring the auto-detection cache for
// untagged keys.
func resolveProvider(key string) (provider, bare string) {
	p, bare, tagged := routeKey(key)
	if tagged {
		return p, bare
	}
	if c, ok := byokProv.Load(bare); ok {
		if s, ok2 := c.(string); ok2 {
			return s, bare
		}
	}
	return p, bare
}

// detectWrongProvider inspects a 403 body for wrong-endpoint signatures and
// returns the provider the key should flip to ("" = no flip):
//   - AI Studio key hitting Vertex: "Agent Platform API has not been used in
//     project X before or it is disabled" / "API not enabled"
//   - Vertex express key hitting AI Studio: "API_KEY_SERVICE_BLOCKED" /
//     "Requests to this API ... are blocked"
func detectWrongProvider(status int, body, cur string) string {
	if status != 403 {
		return ""
	}
	b := strings.ToLower(body)
	switch {
	case cur == "vertex" &&
		(strings.Contains(b, "has not been used in project") || strings.Contains(b, "api not enabled")):
		return "ai-studio"
	case cur == "ai-studio" &&
		(strings.Contains(b, "api_key_service_blocked") || strings.Contains(b, "requests to this api")):
		return "vertex"
	}
	return ""
}

// parseKeysVar parses VERTEX_KEYS-style values: "vr=k1,k2;ai=k3,k4" or a
// plain "k1,k2,k3" list. Tagged sections become inline "ai:"/"vr:" tagged
// keys; untagged keys stay bare (routed by prefix or auto-detection).
func parseKeysVar(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	var out []string
	if strings.Contains(s, "=") {
		for _, section := range strings.Split(s, ";") {
			section = strings.TrimSpace(section)
			if section == "" {
				continue
			}
			tag, list := "", section
			lower := strings.ToLower(section)
			if strings.HasPrefix(lower, "vr=") {
				tag, list = "vr", strings.TrimSpace(section[3:])
			} else if strings.HasPrefix(lower, "ai=") {
				tag, list = "ai", strings.TrimSpace(section[3:])
			}
			for _, k := range strings.Split(list, ",") {
				if k = strings.TrimSpace(k); k != "" {
					if tag == "ai" {
						out = append(out, "ai:"+k)
					} else if tag == "vr" {
						out = append(out, "vr:"+k)
					} else {
						out = append(out, k)
					}
				}
			}
		}
		return out
	}
	for _, k := range strings.Split(s, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, k)
		}
	}
	return out
}

// byokCredentialKeys normalizes a credential from the auth channel into the
// upstream keys it stands for: a single key (bare, "ai:KEY", "vr:KEY"), a
// comma list ("AQ.k1,AQ.k2,ai:k3"), or the section form "ai=k1,k2;vr=k3".
// Every parsed token must look like upstream-key material, so pool client
// keys and API_KEYS values can never be hijacked into the BYOK path.
func byokCredentialKeys(cred string) []string {
	if cred == "" {
		return nil
	}
	if !strings.ContainsAny(cred, ",;=") {
		if looksLikeUpstreamKey(cred) {
			return []string{cred}
		}
		return nil
	}
	keys := parseKeysVar(cred)
	if len(keys) == 0 {
		return nil
	}
	for _, k := range keys {
		if !looksLikeUpstreamKey(k) {
			return nil
		}
	}
	return keys
}

// keyLabel renders a display name for traces/stats/logs: provider prefix +
// last 4 chars of the key — "vr:ABCD" (Vertex) / "ai:WXYZ" (AI Studio).
// Tags and auto-detected flips are honored via resolveProvider; the label
// never contains key material beyond the last 4 characters.
func keyLabel(key string) string {
	p, bare := resolveProvider(key)
	suffix := "????"
	if len(bare) >= 4 {
		suffix = bare[len(bare)-4:]
	}
	if p == "ai-studio" {
		return "ai:" + suffix
	}
	return "vr:" + suffix
}

// providerURL builds the upstream URL for a provider.
func providerURL(provider, model, action string, stream bool) string {
	base := upstreamBase
	if provider == "ai-studio" {
		base = aiStudioBase
	}
	u := base + model + ":" + action
	if stream {
		u += "?alt=sse"
	}
	return u
}

// bodyHasCandidates reports whether a non-200 response body still carries a
// USABLE completion (AI Studio sometimes returns 503 WITH the full answer).
// json.Valid is the gate that matters: the body arrives from an 8KB..1MB
// sniff — a truncated prefix of a larger response parses as invalid JSON and
// must NOT be salvaged (handing the client half a JSON document corrupts
// their parse). Invalid bodies fall through to the normal retry ladder.
func bodyHasCandidates(body []byte) bool {
	return len(body) > 0 && json.Valid(body) && bytes.Contains(body, []byte(`"candidates"`))
}

// synthOKResponse wraps an already-read body as a 200 http.Response so the
// normal caller path (reads resp.Body) works unchanged.
func synthOKResponse(body []byte) *http.Response {
	return &http.Response{
		StatusCode: 200,
		Status:     "200 OK (salvaged)",
		Header:     make(http.Header),
		Body:       io.NopCloser(bytes.NewReader(body)),
	}
}
