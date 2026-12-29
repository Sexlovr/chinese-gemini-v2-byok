// Command byok — bring-your-own-key Gemini gateway (standalone, stdlib only).
//
// Upstream: Vertex publishers route with an Express Mode AQ key (x-goog-api-key):
//
//	POST https://aiplatform.googleapis.com/v1/publishers/google/models/{model}:generateContent
//	POST https://aiplatform.googleapis.com/v1/publishers/google/models/{model}:streamGenerateContent?alt=sse
//
// Client-facing endpoints:
//
//	GET  /health
//	GET  /v1/models                              (also /models)
//	POST /v1/chat/completions                    OpenAI wire, stream + non-stream
//	POST /v1/messages                            Anthropic Messages wire (compat.go)
//	POST /v1/messages/count_tokens               Anthropic count_tokens (approx)
//	POST /v1/responses                           OpenAI Responses wire (compat.go)
//	POST /gemini/{model}:generateContent         Gemini passthrough
//	POST /gemini/{model}:streamGenerateContent   Gemini passthrough (SSE)
//	POST /v1beta/models/{model}:{action}         same as /gemini/...
//	POST /v1beta/publishers/google/models/{model}:{action}
//	POST /v1/publishers/google/models/{model}:{action}
//
// Model suffixes (go-advanced convention): -xhigh -high -medium -low
//
//	-minimal -off -search — mapped to thinkingLevel (Gemini 3.x/4.x,
//	per-model clamping) or thinkingBudget (Gemini 2.5); -search injects
//	the googleSearch tool.
//
// Safety settings are forced OFF on every upstream call.
// Retries: up to 10 attempts on 429/5xx/quota-403/408 with jittered backoff.
// Auth: API_KEYS env (comma-separated client keys) via ?key=, Bearer, x-api-key,
// or x-goog-api-key. BYOK credentials: single key, comma list, "ai=k1,k2;vr=k3".
// Upstream: VERTEX_KEYS env (comma-separated AQ keys, round-robin) or VERTEX_KEY (single).
package main

import (
	"bufio"
	"bytes"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// upstreamBase can be overridden via VERTEX_BASE_URL (self-hosted relays /
// integration tests against a local mock); default is Google's publishers
// route. Always ends with a trailing "/".
var upstreamBase = func() string {
	if b := strings.TrimSpace(os.Getenv("VERTEX_BASE_URL")); b != "" {
		return strings.TrimRight(b, "/") + "/"
	}
	return "https://aiplatform.googleapis.com/v1/publishers/google/models/"
}()

// upClient bounds connect/TLS/header-wait so a black-holed upstream can't
// wedge a handler goroutine. Body streaming AFTER headers is unbounded —
// deep-thinking generations and SSE relays legitimately run for minutes.
// The header-wait deadline is DASHBOARD-CONTROLLED at runtime: the pointer
// is swapped by setUpstreamTimeout (in-flight requests keep the old client;
// old idle connections age out of the pool by themselves).
var (
	upClient           atomic.Pointer[http.Client]
	upstreamTimeoutSec atomic.Int64 // display mirror of the live deadline
)

// buildUpClient assembles the shared upstream client with the given
// response-header wait.
func buildUpClient(headerWait time.Duration) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 20 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			ForceAttemptHTTP2:     true,
			TLSHandshakeTimeout:   15 * time.Second,
			ResponseHeaderTimeout: headerWait,
			IdleConnTimeout:       90 * time.Second,
		},
	}
}

// upHTTP returns the live upstream client (nil-safe: pre-main callers get a
// 300s-default instance).
func upHTTP() *http.Client {
	if c := upClient.Load(); c != nil {
		return c
	}
	upClient.CompareAndSwap(nil, buildUpClient(300*time.Second))
	return upClient.Load()
}

// setUpstreamTimeout swaps the live header-wait deadline (30-600s).
func setUpstreamTimeout(sec int) {
	if sec < 30 {
		sec = 30
	}
	if sec > 600 {
		sec = 600
	}
	upstreamTimeoutSec.Store(int64(sec))
	upClient.Store(buildUpClient(time.Duration(sec) * time.Second))
}

// Model list — live-probed against upstream via countTokens (2026-09-05, key
// project 686683123080). EXISTS = 200: 2.5-flash{,-image,-lite,-pro},
// 3-flash-preview, 3-pro-image, 3.1-flash-image, 3.1-flash-lite{,-image},
// 3.1-pro-preview, 3.5-flash{,-lite}, 3.6-flash, 3.7-flash, 3.8-flash.
// REMOVED (upstream 404): gemini-2.5, gemini-3, gemini-3-pro-preview,
// gemini-4, gemini-enterprise-agent. 3.1-flash-tts-preview = 400 org-policy
// (allowedModels) on this project — kept out; re-probe per project.
//
// Gemini 4 element family (Dec 2026, docs.cloud.google.com/gemini-
// enterprise-agent-platform/models/guides/ + aistudio what's-new-gemini-
// helium): gemini-4-neon (frontier agent/coding, succeeds 3.1-pro),
// gemini-4-hydrogen (high-volume, succeeds 3.8-flash), gemini-4-carbon
// (deep reasoning), gemini-4-argon (earlier G4 tier, caps at HIGH), and
// gemini-helium (newest volume tier, Dec 18 2026 — NOTE: wire id has NO
// "gemini-4-" prefix, and it's the only model with a near-off MINIMAL).
var modelList = []string{
	"gemini-2.5-flash", "gemini-2.5-flash-image", "gemini-2.5-flash-lite", "gemini-2.5-pro",
	"gemini-3-flash-preview", "gemini-3-pro-image",
	"gemini-3.1-flash-image", "gemini-3.1-flash-lite", "gemini-3.1-flash-lite-image", "gemini-3.1-pro-preview",
	"gemini-3.5-flash", "gemini-3.5-flash-lite", "gemini-3.6-flash", "gemini-3.7-flash", "gemini-3.8-flash",
	"gemini-4-argon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon",
	"gemini-helium",
}

var clientKeys []string
var upstreamKeys []string
var pool *keyPool // replaces blind round-robin

// byokRobin rotates the starting index of client-supplied multi-key BYOK
// credentials ACROSS requests, so byokKeys[0] doesn't eat 100% of the traffic
// (the per-request `i` counter alone used to restart at 0 on every call).
var byokRobin atomic.Uint64

// Key selection lives in pool.go (keyPool.pick with per-key cooldown).

// Every safety category upstream still accepts, forced OFF (the strongest
// threshold — fully disables the filter, valid on both the v1 publishers
// route and v1beta for all 2.5+/3.x models). CIVIC_INTEGRITY is deprecated
// but live-verified accepted (2026-09-06, 200 on publishers route).
var safetyOff = []map[string]any{
	{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "OFF"},
	{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "OFF"},
	{"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "OFF"},
	{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "OFF"},
	{"category": "HARM_CATEGORY_CIVIC_INTEGRITY", "threshold": "OFF"},
}

// parseModel strips suffixes: returns base model, thinking level (""=default), search flag.
// Fakestream suffix: -fakestream-<N>sec-<ll|ww|ss> (parsed by parseFakestream).
func parseModel(full string) (base, level string, search bool) {
	m := full
	if strings.Contains(m, "-search") {
		search = true
		m = strings.ReplaceAll(m, "-search", "")
	}
	// fakestream MUST be stripped before the level suffix (it trails it in
	// the user's convention: modelid-high-search-fakestream-10sec-ll).
	m = stripFakestream(m)
	switch {
	case strings.HasSuffix(m, "-xhigh"):
		level = "XHIGH"
		m = strings.TrimSuffix(m, "-xhigh")
	case strings.HasSuffix(m, "-medium"):
		level = "MEDIUM"
		m = strings.TrimSuffix(m, "-medium")
	case strings.HasSuffix(m, "-minimal"):
		level = "MINIMAL"
		m = strings.TrimSuffix(m, "-minimal")
	case strings.HasSuffix(m, "-high"):
		level = "HIGH"
		m = strings.TrimSuffix(m, "-high")
	case strings.HasSuffix(m, "-low"):
		level = "LOW"
		m = strings.TrimSuffix(m, "-low")
	case strings.HasSuffix(m, "-off"):
		level = "OFF"
		m = strings.TrimSuffix(m, "-off")
	}
	return m, level, search
}

// thinkOrder ranks thinking levels for clamping (lower = less thinking).
// XHIGH is the Gemini 4 deep-reasoning tier (neon/hydrogen/helium only).
var thinkOrder = map[string]int{"MINIMAL": 0, "LOW": 1, "MEDIUM": 2, "HIGH": 3, "XHIGH": 4}

// thinkingSupport returns the thinking levels a model family actually accepts
// (per-model table from live probing + docs). Unknown 3.x shapes default to
// the 3.7-style set. 2.5 uses budgets — handled separately.
//
// Gemini 4 element family (Dec 2026 docs): neon/hydrogen take LOW..XHIGH
// (default HIGH; MINIMAL and thinking_budget both 400); carbon and argon
// cap at HIGH (carbon defaults MEDIUM); helium is the only five-level
// model — MINIMAL (near-off) through XHIGH.
func thinkingSupport(base string) []string {
	switch {
	case base == "gemini-4-neon" || base == "gemini-4-hydrogen":
		return []string{"LOW", "MEDIUM", "HIGH", "XHIGH"}
	case base == "gemini-helium":
		return []string{"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"}
	case base == "gemini-4-carbon" || base == "gemini-4-argon":
		return []string{"LOW", "MEDIUM", "HIGH"}
	case base == "gemini-3.7-flash" || strings.HasPrefix(base, "gemini-3.8"):
		return []string{"LOW", "MEDIUM", "HIGH"}
	case base == "gemini-3.1-pro-preview":
		return []string{"LOW", "MEDIUM", "HIGH"}
	case base == "gemini-3-pro-preview" || base == "gemini-3-pro-image":
		return []string{"LOW", "HIGH"}
	case base == "gemini-3.1-flash-image" || base == "gemini-3.1-flash-lite-image":
		return []string{"MINIMAL", "HIGH"}
	case strings.HasPrefix(base, "gemini-3"):
		return []string{"MINIMAL", "LOW", "MEDIUM", "HIGH"}
	default:
		return []string{"LOW", "MEDIUM", "HIGH"}
	}
}

func lowestThinking(allowed []string) string {
	best, bestD := "", 99
	for _, a := range allowed {
		if d, ok := thinkOrder[a]; ok && d < bestD {
			best, bestD = a, d
		}
	}
	if best == "" {
		return "LOW"
	}
	return best
}

// clampThinking maps a requested level onto the model's supported set:
// exact match wins; else the closest level at-or-below the request (cheaper,
// safer); else the smallest level above it.
func clampThinking(allowed []string, want string) string {
	for _, a := range allowed {
		if a == want {
			return want
		}
	}
	wi, ok := thinkOrder[want]
	if !ok {
		return lowestThinking(allowed)
	}
	best, bestD := "", 99
	for _, a := range allowed {
		if d, k := thinkOrder[a]; k && d <= wi && wi-d < bestD {
			best, bestD = a, wi-d
		}
	}
	if best != "" {
		return best
	}
	best, bestD = "", 99
	for _, a := range allowed {
		if d, k := thinkOrder[a]; k && d-wi < bestD {
			best, bestD = a, d-wi
		}
	}
	if best == "" {
		return allowed[0]
	}
	return best
}

// thinkingConfig builds generationConfig.thinkingConfig per the model family.
// Bare 3.x/2.5 models: model-default depth WITH thoughts surfaced (they think
// by default anyway — includeThoughts just makes the reasoning visible to
// OpenAI clients as reasoning_content).
func thinkingConfig(base, level string) map[string]any {
	if strings.HasPrefix(base, "gemini-2.5") {
		if level == "" {
			// 2.5 bare: model-default dynamic thinking, surfaced
			return map[string]any{"includeThoughts": true}
		}
		// 2.5 rejects thinkingLevel — use budget.
		budget := map[string]int{"HIGH": -1, "MEDIUM": 8192, "LOW": 2048, "MINIMAL": 512, "OFF": 0}[level]
		inc := level != "OFF"
		return map[string]any{"thinkingBudget": budget, "includeThoughts": inc}
	}
	// 3.x+: thinkingLevel with per-model clamping. OFF -> lowest supported
	// level + no thoughts surfaced (3.x cannot fully disable thinking).
	allowed := thinkingSupport(base)
	if level == "" {
		return map[string]any{"includeThoughts": true}
	}
	if level == "OFF" {
		return map[string]any{"thinkingLevel": lowestThinking(allowed), "includeThoughts": false}
	}
	return map[string]any{"thinkingLevel": clampThinking(allowed, level), "includeThoughts": true}
}

// validModel reports whether the base model is in the known list. Unknown
// models 404 on the publishers route and would waste all 10 retries — reject
// them up front with a clear 400 instead.
func validModel(base string) bool {
	for _, m := range modelList {
		if m == base {
			return true
		}
	}
	return false
}

func retryable(status int, body string) bool {
	if status == 429 || status == 408 || status >= 500 {
		return true
	}
	if status == 403 && strings.Contains(strings.ToLower(body), "quota") {
		return true
	}
	return false
}

type upResult struct {
	status int
	body   []byte
	resp   *http.Response // set only when status==200 (caller closes)
	// trace/label fields (filled by postUpstream/doUpstream; zero-value OK)
	keyLabel string // e.g. "vr:ABCD" / "ai:WXYZ" — provider + last 4 chars
	via      string // direct / tor:host#N / socks-tor
	attempts int    // upstream attempts consumed
}

func postUpstream(model, action string, body any, stream bool, keyOverride string, dynPool *DynamicPool) (res *upResult, err error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	// Dynamic-pool request (dashboard-managed keys): the pool owns key
	// selection, retries, and race mode — postUpstream just relays the result.
	if dynPool != nil {
		return dynPool.serve(model, action, raw, stream)
	}
	// Multi-key BYOK credential: the auth channel normalizes "ai=k1,k2;vr=k3"
	// into comma-joined tagged keys — round-robin ACROSS requests (byokRobin
	// rotates the starting index each request so key[0] doesn't eat 100% of
	// the traffic), rotating further per attempt and skewing away from keys
	// that quota'd earlier in THIS request.
	var byokKeys []string
	if keyOverride != "" {
		byokKeys = splitComma(keyOverride)
	}
	const attempts = 10
	var lastKey string // when every pool key is cooling mid-retry, keep hammering this one
	quotaLocal := map[string]bool{}
	byokStart := 0
	if len(byokKeys) > 0 {
		byokStart = int(byokRobin.Add(1)-1) % len(byokKeys)
	}
	// trace/label bookkeeping: key/via/attempt count this exchange used
	lastUpKey, lastVia := "", "direct"
	attemptN := 0
	defer func() {
		if res != nil {
			res.keyLabel = keyLabel(lastUpKey)
			res.via = lastVia
			res.attempts = attemptN
		}
	}()
	for i := 0; i < attempts; i++ {
		attemptN = i + 1
		var upKey string
		if len(byokKeys) > 0 {
			upKey = byokKeys[(byokStart+i)%len(byokKeys)]
			if quotaLocal[upKey] {
				for _, k := range byokKeys {
					if !quotaLocal[k] {
						upKey = k
						break
					}
				}
			}
		} else {
			if pool != nil {
				upKey = pool.pick()
			}
			if upKey == "" {
				upKey = lastKey // all pool keys cooling mid-retry — blind-retry the last key
			}
			if upKey == "" {
				return &upResult{status: 429, body: []byte(`{"error":{"message":"no upstream key available (all cooling or dead)"}}`)}, nil
			}
		}
		lastKey = upKey
		lastUpKey = upKey
		// Provider routing: vr:/ai: tag or prefix — each attempt dials the
		// endpoint its key belongs to (mixed static pools + direct BYOK keys).
		// VERTEX + tor fronts (TOR_PROXY_URL): race ALL fronts concurrently and
		// keep the first 200 — each front is a URL-rewrite relay rotating its
		// tor exit per request, so N copies race N distinct IP pools. AI Studio
		// always dials direct (tor exits are challenged there).
		prov, bareK := resolveProvider(upKey)
		targetURL := providerURL(prov, model, action, stream)
		var resp *http.Response
		if torFrontsActive(prov) {
			lastVia = "tor-front"
			tres, tvia := torFrontRace(activeTorFronts(), targetURL, raw, bareK)
			if tvia != "" {
				lastVia = tvia
			}
			if tres == nil {
				log.Printf("[byok] attempt %d/%d tor-front race: every front errored", i+1, attempts)
				time.Sleep(time.Duration(600*(i+1)+rand.Intn(400)) * time.Millisecond)
				continue
			}
			if tres.status == 200 {
				resp = tres.resp // live winner or salvaged synth — both stream fine
			} else {
				// synth a Response so the shared ladder below (salvage/flip/
				// penalty/retryable/key-level) runs unchanged on the race's
				// most-informative failure
				resp = &http.Response{
					StatusCode: tres.status,
					Body:       io.NopCloser(bytes.NewReader(tres.body)),
					Header:     make(http.Header),
				}
			}
		} else {
			req, err := http.NewRequest("POST", targetURL, bytes.NewReader(raw))
			if err != nil {
				return nil, err
			}
			req.Header.Set("x-goog-api-key", bareK)
			req.Header.Set("Content-Type", "application/json")
			// Tor egress: rotate circuit (rate-limited to Tor's 10s NEWNYM floor),
			// then dial through the SOCKS5 client when enabled.
			hc := upHTTP()
			if tor != nil {
				tor.rotateNewnym()
				hc = tor.client
				lastVia = "socks-tor"
			}
			resp, err = hc.Do(req)
			if err != nil {
				log.Printf("[byok] attempt %d/%d network error: %v", i+1, attempts, err)
				time.Sleep(time.Duration(600*(i+1)+rand.Intn(400)) * time.Millisecond)
				continue
			}
		}
		if resp.StatusCode == 200 {
			if pool != nil {
				pool.markSuccess(upKey)
			}
			return &upResult{status: 200, resp: resp}, nil
		}
		sniff, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		// AI Studio occasionally returns 503 WITH the completed answer in the
		// body — salvage it as a 200 instead of discarding a finished completion.
		if bodyHasCandidates(sniff) {
			if pool != nil {
				pool.markSuccess(upKey)
			}
			log.Printf("[byok] attempt %d/%d: salvaged completion from HTTP %d body", i+1, attempts, resp.StatusCode)
			return &upResult{status: 200, resp: synthOKResponse(sniff)}, nil
		}
		// Untagged key hit the wrong endpoint (403 signature): flip its cached
		// provider and retry immediately on the correct one — first request on
		// a direct BYOK AI Studio key self-corrects instead of failing through.
		if _, bareK, tagged := routeKey(upKey); !tagged {
			if flip := detectWrongProvider(resp.StatusCode, string(sniff), prov); flip != "" {
				byokProv.Store(bareK, flip)
				log.Printf("[byok] key %s… auto-flipped to %s, retrying", maskKey(bareK), flip)
				continue
			}
		}
		// Some model families reject penalties outright ("Penalty is not
		// enabled for this model") — strip them from the body and retry the
		// same key instead of failing the whole request. Self-heals whenever
		// upstream flips per-model support, no table update needed.
		if resp.StatusCode == 400 && strings.Contains(strings.ToLower(string(sniff)), "penalty is not enabled") {
			var m map[string]any
			if json.Unmarshal(raw, &m) == nil {
				if gc, ok := m["generationConfig"].(map[string]any); ok {
					_, hadF := gc["frequencyPenalty"]
					_, hadP := gc["presencePenalty"]
					delete(gc, "frequencyPenalty")
					delete(gc, "presencePenalty")
					if hadF || hadP {
						if nb, err := json.Marshal(m); err == nil {
							raw = nb
							log.Printf("[byok] penalties stripped (model rejects them) — retrying")
							continue
						}
					}
				}
			}
		}
		if retryable(resp.StatusCode, string(sniff)) && i < attempts-1 {
			// transient: next iteration re-picks from the pool (round-robin
			// across healthy keys). State is only recorded on terminal
			// outcomes so in-request blind retries keep catching burst-admits.
			if resp.StatusCode == 429 || strings.Contains(strings.ToLower(string(sniff)), "quota") {
				quotaLocal[upKey] = true // rotate this request's remaining attempts to other keys
			}
			log.Printf("[byok] attempt %d/%d HTTP %d retryable: %.120s", i+1, attempts, resp.StatusCode, string(sniff))
			time.Sleep(time.Duration(600*(i+1)+rand.Intn(400)) * time.Millisecond)
			continue
		}
		// Multi-key BYOK: a key-level failure (invalid/revoked/billing-dead
		// key) rotates to the next key instead of failing the whole request.
		// 400/404 are request-level — the same body/model fails on every key —
		// except Google's "API key not valid" 400s, which are per-key.
		if len(byokKeys) > 1 && i < attempts-1 {
			bodyLow := strings.ToLower(string(sniff))
			keyLevel := resp.StatusCode == 401 || resp.StatusCode == 403 ||
				(resp.StatusCode == 400 && strings.Contains(bodyLow, "api key not valid"))
			if keyLevel {
				quotaLocal[upKey] = true // stop preferring this key for the rest of the request
				log.Printf("[byok] key %s… HTTP %d per-key failure — rotating to next key", maskKey(upKey), resp.StatusCode)
				continue
			}
		}
		// terminal outcome: record it for cross-request pool decisions
		if pool != nil {
			if resp.StatusCode == 429 || strings.Contains(strings.ToLower(string(sniff)), "quota") {
				pool.markQuota(upKey, 15*time.Minute)
			} else {
				pool.markFailure(upKey, string(sniff[:min(200, len(sniff))]))
			}
		}
		return &upResult{status: resp.StatusCode, body: sniff}, nil
	}
	return &upResult{status: 502, body: []byte(`{"error":{"message":"all retries failed"}}`)}, nil
}

type gemPart struct {
	Text             string       `json:"text"`
	Thought          bool         `json:"thought"`
	ThoughtSignature string       `json:"thoughtSignature"`
	FunctionCall     *gemFuncCall `json:"functionCall"`
}
type gemFuncCall struct {
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
	ID   string         `json:"id"`
}
type gemCand struct {
	Content struct {
		Parts []gemPart `json:"parts"`
		Role  string    `json:"role"`
	} `json:"content"`
	FinishReason string `json:"finishReason"`
}
type gemResp struct {
	Candidates    []gemCand `json:"candidates"`
	UsageMetadata struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		TotalTokenCount      int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

// fnCall is one functionCall surfaced to OpenAI clients as a tool_call.
type fnCall struct {
	Name string
	Args map[string]any
	ID   string
	Sig  string
}

func extractAll(gr *gemResp) (content, reasoning, finish string, calls []fnCall) {
	for _, c := range gr.Candidates {
		for _, p := range c.Content.Parts {
			if p.FunctionCall != nil {
				calls = append(calls, fnCall{Name: p.FunctionCall.Name, Args: p.FunctionCall.Args, ID: p.FunctionCall.ID, Sig: p.ThoughtSignature})
				continue
			}
			if p.Thought {
				reasoning += p.Text
			} else {
				content += p.Text
			}
		}
		if c.FinishReason != "" && finish == "" {
			finish = c.FinishReason
		}
	}
	return
}

// ---------- OpenAI path ----------

type oaiMessage struct {
	Role       string          `json:"role"`
	Content    json.RawMessage `json:"content"`
	Name       string          `json:"name"`
	ToolCalls  []oaiToolCall   `json:"tool_calls"`
	ToolCallID string          `json:"tool_call_id"`
}
type oaiTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
}
type oaiToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
	// Gateway extension: the Gemini thoughtSignature that must accompany the
	// call when its history is replayed. Clients that echo it get structured
	// replay; the gateway-side store covers the ones that don't.
	ThoughtSignature string `json:"thought_signature"`
}
type oaiReq struct {
	Model               string          `json:"model"`
	Messages            []oaiMessage    `json:"messages"`
	Stream              bool            `json:"stream"`
	Temperature         *float64        `json:"temperature"`
	TopP                *float64        `json:"top_p"`
	TopK                *float64        `json:"top_k"`
	FrequencyPenalty    *float64        `json:"frequency_penalty"`
	PresencePenalty     *float64        `json:"presence_penalty"`
	Stop                json.RawMessage `json:"stop"`
	Seed                *int64          `json:"seed"`
	MaxTokens           *int            `json:"max_tokens"`
	MaxCompletionTokens *int            `json:"max_completion_tokens"`
	ResponseFormat      *oaiRespFormat  `json:"response_format"`
	ReasoningEffort     string          `json:"reasoning_effort"`
	Tools               []oaiTool       `json:"tools"`
	ToolChoice          any             `json:"tool_choice"`
}

// oaiRespFormat maps OpenAI response_format onto Gemini responseMimeType /
// responseSchema (json mode + structured output).
type oaiRespFormat struct {
	Type       string `json:"type"`
	JsonSchema *struct {
		Name   string          `json:"name"`
		Schema json.RawMessage `json:"schema"`
		Strict bool            `json:"strict"`
	} `json:"json_schema"`
}

// sigStore remembers the thoughtSignature that accompanied each functionCall
// this gateway handed out (keyed by the OpenAI tool_call id). Gemini 3.x
// hard-rejects history replays whose functionCall parts lack the signature,
// and OpenAI clients never echo one back — so the gateway supplies it
// server-side on replay. Loss (restart/eviction) degrades to text-history
// replay, never to an error.
var sigStore = struct {
	mu sync.Mutex
	m  map[string]string
}{m: map[string]string{}}

func sigStoreSet(id, sig string) {
	if id == "" || sig == "" {
		return
	}
	sigStore.mu.Lock()
	defer sigStore.mu.Unlock()
	if len(sigStore.m) > 4096 {
		sigStore.m = map[string]string{}
	}
	sigStore.m[id] = sig
}

func sigStoreGet(id string) string {
	sigStore.mu.Lock()
	defer sigStore.mu.Unlock()
	return sigStore.m[id]
}

// parseParts converts OpenAI message content (a string or an array of typed
// parts) into Gemini parts: text, image_url (data URI or fetched from a
// public https host) and input_audio map natively. Unknown or unprocessable parts are an
// error — nothing the client sent is dropped silently.
func parseParts(raw json.RawMessage) ([]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if s == "" {
			return nil, nil
		}
		return []any{map[string]any{"text": s}}, nil
	}
	var arr []map[string]any
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, fmt.Errorf("unparseable content")
	}
	var text strings.Builder
	var out []any
	for _, p := range arr {
		t, _ := p["type"].(string)
		switch t {
		case "", "text":
			ts, _ := p["text"].(string)
			text.WriteString(ts)
		case "image_url":
			iu, _ := p["image_url"].(map[string]any)
			ref, _ := iu["url"].(string)
			if ref == "" {
				return nil, fmt.Errorf("image_url part has no url")
			}
			part, err := imagePart(ref)
			if err != nil {
				return nil, err
			}
			out = append(out, part)
		case "input_audio":
			ia, _ := p["input_audio"].(map[string]any)
			d, _ := ia["data"].(string)
			if d == "" {
				return nil, fmt.Errorf("input_audio part has no data")
			}
			if _, err := base64.StdEncoding.DecodeString(d); err != nil {
				return nil, fmt.Errorf("bad base64 audio: %v", err)
			}
			out = append(out, map[string]any{"inlineData": map[string]any{"mimeType": audioMime(ia["format"]), "data": d}})
		default:
			return nil, fmt.Errorf("unsupported content part type %q", t)
		}
	}
	if text.Len() > 0 {
		out = append([]any{map[string]any{"text": text.String()}}, out...)
	}
	return out, nil
}

func audioMime(f any) string {
	fs, _ := f.(string)
	switch fs {
	case "mp3":
		return "audio/mpeg"
	case "wav":
		return "audio/wav"
	case "aiff":
		return "audio/aiff"
	case "aac":
		return "audio/aac"
	case "ogg":
		return "audio/ogg"
	case "flac":
		return "audio/flac"
	}
	if strings.HasPrefix(fs, "audio/") {
		return fs
	}
	return "audio/wav"
}

// imagePart converts an image reference into a Gemini inlineData part:
// data URIs are decoded in place; https URLs are fetched through upClient
// (20MB cap, image Content-Type enforced, private/loopback hosts refused so
// the gateway can't be turned into an internal-network probe).
func imagePart(ref string) (map[string]any, error) {
	if strings.HasPrefix(ref, "data:") {
		rest := strings.TrimPrefix(ref, "data:")
		semi := strings.Index(rest, ";base64,")
		if semi < 0 {
			return nil, fmt.Errorf("only base64 data URIs are supported")
		}
		mime := rest[:semi]
		if mime == "" {
			mime = "application/octet-stream"
		}
		raw, err := base64.StdEncoding.DecodeString(rest[semi+8:])
		if err != nil {
			return nil, fmt.Errorf("bad base64 image payload: %v", err)
		}
		if len(raw) > 20<<20 {
			return nil, fmt.Errorf("inline image exceeds 20MB")
		}
		return inlinePart(mime, raw), nil
	}
	u, err := neturl.Parse(ref)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("image ref must be a data URI or an https URL")
	}
	if u.User != nil {
		return nil, fmt.Errorf("credentials in image URL not allowed")
	}
	ips, err := net.LookupIP(u.Hostname())
	if err != nil {
		return nil, fmt.Errorf("resolve image host: %v", err)
	}
	for _, ip := range ips {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
			return nil, fmt.Errorf("refusing non-public image host")
		}
	}
	req2, err := http.NewRequest("GET", ref, nil)
	if err != nil {
		return nil, fmt.Errorf("image request: %v", err)
	}
	// Generic Go UA gets 403 from Wikimedia & co — send an identifying one.
	req2.Header.Set("User-Agent", "byok-gateway/1.0 (image fetch)")
	resp, err := upHTTP().Do(req2)
	if err != nil {
		return nil, fmt.Errorf("fetch image: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("image fetch HTTP %d", resp.StatusCode)
	}
	mime := strings.TrimSpace(strings.SplitN(resp.Header.Get("Content-Type"), ";", 2)[0])
	if !strings.HasPrefix(mime, "image/") {
		return nil, fmt.Errorf("remote content-type %q is not an image", mime)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 20<<20+1))
	if err != nil {
		return nil, fmt.Errorf("read image: %v", err)
	}
	if len(raw) > 20<<20 {
		return nil, fmt.Errorf("image exceeds 20MB")
	}
	return inlinePart(mime, raw), nil
}

func inlinePart(mime string, raw []byte) map[string]any {
	return map[string]any{"inlineData": map[string]any{"mimeType": mime, "data": base64.StdEncoding.EncodeToString(raw)}}
}

// fixTrailingModelTurn enforces upstream's "requests may not END with a model
// turn": trailing EMPTY model turns are dropped; a trailing NON-EMPTY model
// turn (OpenAI prefill) becomes a user continuation request. Shared by the
// OpenAI path and the Gemini passthrough. A trailing call-only model turn
// (no text) is dropped with the empties — it would 400 upstream regardless.
func fixTrailingModelTurn(contents []any) []any {
	for len(contents) > 0 {
		last, _ := contents[len(contents)-1].(map[string]any)
		if last == nil || last["role"] != "model" {
			break
		}
		parts, _ := last["parts"].([]any)
		var text strings.Builder
		for _, p := range parts {
			if pm, ok := p.(map[string]any); ok {
				if s, ok := pm["text"].(string); ok {
					text.WriteString(s)
				}
			}
		}
		if text.Len() == 0 {
			contents = contents[:len(contents)-1] // trailing empty model turn — drop
			continue
		}
		// prefill: convert to a continuation user turn
		contents[len(contents)-1] = map[string]any{
			"role":  "user",
			"parts": []any{map[string]any{"text": "Continue the following assistant response exactly where it left off, without repeating any of it:\n\n" + text.String()}},
		}
		break
	}
	return contents
}

// effortLevel maps OpenAI reasoning_effort values onto our thinking levels.
func effortLevel(effort string) string {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "minimal":
		return "MINIMAL"
	case "low":
		return "LOW"
	case "medium":
		return "MEDIUM"
	case "high":
		return "HIGH"
	case "xhigh":
		return "XHIGH" // Gemini 4 deep tier (neon/hydrogen/helium)
	case "none", "off":
		return "OFF"
	default:
		return ""
	}
}

// parseStop accepts OpenAI's stop parameter (string or string array) and
// returns Gemini's stopSequences list.
func parseStop(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if s == "" {
			return nil
		}
		return []string{s}
	}
	var arr []string
	if json.Unmarshal(raw, &arr) == nil {
		return arr
	}
	return nil
}

// penaltySupport: frequency/presence penalties are model-gated on the
// publishers route — live-probed 2026-09-07: 2.5-family accepts (200),
// 3.6 rejects with 400 "Penalty is not enabled for this model". 3.x requests
// get penalties stripped instead of erroring; postUpstream additionally
// self-heals on that 400 in case upstream flips per-model support.
func penaltySupport(base string) bool {
	return strings.HasPrefix(base, "gemini-2.5")
}

func buildGemBody(req *oaiReq) (map[string]any, error) {
	base, level, search := parseModel(req.Model)
	// OpenAI-standard body param fills the gap when no model suffix sets a
	// level; an explicit suffix always wins (more specific intent).
	if level == "" && req.ReasoningEffort != "" {
		level = effortLevel(req.ReasoningEffort)
	}
	var sys []string
	contents := make([]any, 0, len(req.Messages))
	callNames := map[string]string{} // tool_call_id -> function name (for tool-role mapping)
	lastStructured := false          // previous assistant turn replayed as functionCall parts?
	for _, m := range req.Messages {
		switch m.Role {
		case "system", "developer":
			ps, err := parseParts(m.Content)
			if err != nil {
				return nil, err
			}
			var b strings.Builder
			for _, p := range ps {
				if pm, ok := p.(map[string]any); ok {
					if s, ok := pm["text"].(string); ok {
						b.WriteString(s)
					}
				}
			}
			if b.Len() == 0 {
				continue
			}
			if len(contents) == 0 {
				// leading system (character card / global rules) → systemInstruction
				sys = append(sys, b.String())
			} else {
				// mid-conversation system (author's notes, OOC directives) → keep
				// its POSITION as a user turn. Gemini has no mid-conversation
				// system role; the old hoist-to-top blurred "from here on"
				// semantics and role cues in RP. User-mouth keeps the directive
				// where the preset placed it and keeps the model in the model role.
				contents = append(contents, map[string]any{"role": "user", "parts": []any{map[string]any{"text": "[System note] " + b.String()}}})
			}
		case "assistant":
			parts, err := parseParts(m.Content)
			if err != nil {
				return nil, err
			}
			lastStructured = false
			if len(m.ToolCalls) > 0 {
				// Structured replay needs EVERY call's thoughtSignature — Gemini 3.x
				// hard-rejects (400) signature-less functionCall parts in history.
				// Sources: our smuggled thought_signature field, else the gateway
				// store. Without one, fall back to a text description of the calls
				// so the history still reaches the model instead of erroring.
				sigs := make([]string, len(m.ToolCalls))
				sigsOK := true
				for i, tc := range m.ToolCalls {
					sigs[i] = tc.ThoughtSignature
					if sigs[i] == "" {
						sigs[i] = sigStoreGet(tc.ID)
					}
					if sigs[i] == "" {
						sigsOK = false
					}
				}
				if sigsOK {
					for i, tc := range m.ToolCalls {
						var args map[string]any
						if tc.Function.Arguments != "" {
							_ = json.Unmarshal([]byte(tc.Function.Arguments), &args)
						}
						if args == nil {
							args = map[string]any{}
						}
						part := map[string]any{"functionCall": map[string]any{"name": tc.Function.Name, "args": args}}
						if sigs[i] != "" {
							part["thoughtSignature"] = sigs[i]
						}
						parts = append(parts, part)
						callNames[tc.ID] = tc.Function.Name
					}
					lastStructured = true
				} else {
					var b strings.Builder
					for _, tc := range m.ToolCalls {
						fmt.Fprintf(&b, "[function call %s(%s)]\n", tc.Function.Name, tc.Function.Arguments)
						callNames[tc.ID] = tc.Function.Name
					}
					parts = append(parts, map[string]any{"text": b.String()})
				}
			}
			if len(parts) == 0 {
				parts = []any{map[string]any{"text": ""}}
			}
			contents = append(contents, map[string]any{"role": "model", "parts": parts})
		case "tool":
			ps, err := parseParts(m.Content)
			if err != nil {
				return nil, err
			}
			var text strings.Builder
			for _, p := range ps {
				if pm, ok := p.(map[string]any); ok {
					if s, ok := pm["text"].(string); ok {
						text.WriteString(s)
					}
				}
			}
			if name := callNames[m.ToolCallID]; lastStructured && name != "" {
				// structured functionResponse turn, pairing with the replayed call
				var resp any
				if json.Unmarshal([]byte(text.String()), &resp) != nil || resp == nil {
					resp = map[string]any{"result": text.String()}
				}
				if _, ok := resp.(map[string]any); !ok {
					resp = map[string]any{"result": resp}
				}
				contents = append(contents, map[string]any{"role": "user", "parts": []any{map[string]any{"functionResponse": map[string]any{"name": name, "response": resp}}}})
			} else {
				contents = append(contents, map[string]any{"role": "user", "parts": []any{map[string]any{"text": "[tool result]\n" + text.String()}}})
			}
		default: // user, function
			parts, err := parseParts(m.Content)
			if err != nil {
				return nil, err
			}
			if len(parts) == 0 {
				parts = []any{map[string]any{"text": ""}}
			}
			contents = append(contents, map[string]any{"role": "user", "parts": parts})
		}
	}
	body := map[string]any{"contents": fixTrailingModelTurn(contents), "safetySettings": safetyOff}
	if len(sys) > 0 {
		body["systemInstruction"] = map[string]any{"parts": []any{map[string]any{"text": strings.Join(sys, "\n\n")}}}
	}
	gen := map[string]any{}
	if tc := thinkingConfig(base, level); tc != nil {
		gen["thinkingConfig"] = tc
	}
	if req.Temperature != nil {
		gen["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		gen["topP"] = *req.TopP
	}
	if req.TopK != nil {
		gen["topK"] = *req.TopK
	}
	if req.FrequencyPenalty != nil && penaltySupport(base) {
		gen["frequencyPenalty"] = *req.FrequencyPenalty
	}
	if req.PresencePenalty != nil && penaltySupport(base) {
		gen["presencePenalty"] = *req.PresencePenalty
	}
	if req.Seed != nil {
		gen["seed"] = *req.Seed
	}
	if ss := parseStop(req.Stop); len(ss) > 0 {
		gen["stopSequences"] = ss
	}
	mt := req.MaxTokens
	if mt == nil {
		mt = req.MaxCompletionTokens // OpenAI's newer name for the same knob
	}
	if mt != nil {
		gen["maxOutputTokens"] = *mt
	}
	if rf := req.ResponseFormat; rf != nil {
		switch rf.Type {
		case "json_object":
			gen["responseMimeType"] = "application/json"
		case "json_schema":
			gen["responseMimeType"] = "application/json"
			if rf.JsonSchema != nil && len(rf.JsonSchema.Schema) > 0 {
				var sm map[string]any
				if json.Unmarshal(rf.JsonSchema.Schema, &sm) == nil {
					// responseSchema is the same v1 Schema object — sanitize
					// full JSON Schemas ($schema/$defs/…) down to the subset.
					gen["responseSchema"] = sanitizeToolSchema(sm)
				}
			}
		}
	}
	if len(gen) > 0 {
		body["generationConfig"] = gen
	}
	if search {
		body["tools"] = []any{map[string]any{"googleSearch": map[string]any{}}}
	}
	// OpenAI function tools → native Gemini functionDeclarations (composes
	// with -search: both ride the same tools array).
	if len(req.Tools) > 0 {
		var decls []any
		for _, t := range req.Tools {
			if t.Type != "" && t.Type != "function" {
				continue
			}
			if t.Function.Name == "" {
				continue
			}
			d := map[string]any{"name": t.Function.Name, "description": t.Function.Description}
			if len(t.Function.Parameters) > 0 {
				var pm map[string]any
				if json.Unmarshal(t.Function.Parameters, &pm) == nil && len(pm) > 0 {
					// Sanitize the JSON Schema down to the Vertex v1 Schema
					// subset — the publishers route 400s on ANY extra field
					// ($schema, propertyNames, …) that coding agents emit.
					d["parameters"] = sanitizeToolSchema(pm)
				}
			}
			decls = append(decls, d)
		}
		if len(decls) > 0 {
			tools, _ := body["tools"].([]any)
			body["tools"] = append(tools, map[string]any{"functionDeclarations": decls})
		}
	}
	switch choice := req.ToolChoice.(type) {
	case string:
		var fcc map[string]any
		switch choice {
		case "none":
			fcc = map[string]any{"mode": "NONE"}
		case "required":
			fcc = map[string]any{"mode": "ANY"}
		case "auto":
			fcc = map[string]any{"mode": "AUTO"}
		}
		if fcc != nil {
			body["toolConfig"] = map[string]any{"functionCallingConfig": fcc}
		}
	case map[string]any:
		if fn, ok := choice["function"].(map[string]any); ok {
			if name, _ := fn["name"].(string); name != "" {
				body["toolConfig"] = map[string]any{"functionCallingConfig": map[string]any{"mode": "ANY", "allowedFunctionNames": []string{name}}}
			}
		}
	}
	return body, nil
}

func openaiError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg, "type": "upstream_error", "code": status},
	})
}

func chatHandler(w http.ResponseWriter, r *http.Request) {
	var req oaiReq
	if err := json.NewDecoder(io.LimitReader(r.Body, 32<<20)).Decode(&req); err != nil {
		openaiError(w, 400, "bad request body: "+err.Error())
		return
	}
	if req.Model == "" || len(req.Messages) == 0 {
		openaiError(w, 400, "model and messages are required")
		return
	}
	base, _, _ := parseModel(req.Model)
	if !validModel(base) {
		openaiError(w, 400, fmt.Sprintf("unknown model %q (see /v1/models)", base))
		return
	}
	body, err := buildGemBody(&req)
	if err != nil {
		openaiError(w, 400, err.Error())
		return
	}
	if cs, ok := body["contents"].([]any); !ok || len(cs) == 0 {
		openaiError(w, 400, "at least one user or assistant message is required")
		return
	}

	// Fakestream: client asked to stream, suffix requests paced replay of a
	// non-stream upstream call (modelid-...-fakestream-10sec-ll).
	if spec, ok := parseFakestream(req.Model); ok && req.Stream {
		fakeStreamOpenAI(w, r, base, body, req.Model, r.Header.Get("X-Upstream-Key"), dpFrom(r), spec)
		return
	}

	if req.Stream {
		streamOpenAI(w, r, base, body, req.Model, r.Header.Get("X-Upstream-Key"), dpFrom(r))
		return
	}
	tr := traceStart("chat", base, false)
	defer tr.End("ok", "")
	res, err := postUpstream(base, "generateContent", body, false, r.Header.Get("X-Upstream-Key"), dpFrom(r))
	tr.Upstream(res, err)
	if err != nil {
		tr.End("network_error", err.Error())
		openaiError(w, 502, err.Error())
		return
	}
	if res.status != 200 {
		tr.End("upstream_error", string(res.body))
		openaiError(w, res.status, string(res.body))
		return
	}
	defer res.resp.Body.Close()
	raw, err := io.ReadAll(res.resp.Body)
	if err != nil {
		tr.End("network_error", "upstream read: "+err.Error())
		openaiError(w, 502, "upstream read error: "+err.Error())
		return
	}
	var gr gemResp
	if err := json.Unmarshal(raw, &gr); err != nil {
		openaiError(w, 502, "upstream parse error: "+err.Error())
		return
	}
	content, reasoning, finish, calls := extractAll(&gr)
	if finish == "" {
		finish = "stop"
	}
	finish = mapFinish(finish)
	msg := map[string]any{"role": "assistant", "content": content}
	if reasoning != "" {
		msg["reasoning_content"] = reasoning
	}
	if len(calls) > 0 {
		tcs := make([]any, 0, len(calls))
		for i, c := range calls {
			cid := c.ID
			if cid == "" {
				cid = fmt.Sprintf("call_%d_%d", time.Now().UnixNano(), i)
			}
			if c.Args == nil {
				c.Args = map[string]any{}
			}
			argsJSON, _ := json.Marshal(c.Args)
			sigStoreSet(cid, c.Sig)
			tcs = append(tcs, map[string]any{
				"id": cid, "type": "function",
				"function":          map[string]any{"name": c.Name, "arguments": string(argsJSON)},
				"thought_signature": c.Sig,
			})
		}
		msg["tool_calls"] = tcs
		finish = "tool_calls"
	}
	out := map[string]any{
		"id":     fmt.Sprintf("chatcmpl-byok-%d", time.Now().UnixNano()),
		"object": "chat.completion", "created": time.Now().Unix(), "model": req.Model,
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": finish}},
		"usage": map[string]int{
			"prompt_tokens":     gr.UsageMetadata.PromptTokenCount,
			"completion_tokens": gr.UsageMetadata.CandidatesTokenCount,
			"total_tokens":      gr.UsageMetadata.TotalTokenCount,
		},
	}
	w.Header().Set("Content-Type", "application/json")
	tr.Chunk() // whole-body response delivered in one piece
	json.NewEncoder(w).Encode(out)
}

func mapFinish(f string) string {
	switch f {
	case "MAX_TOKENS":
		return "length"
	case "SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII":
		return "content_filter"
	case "RECITATION":
		return "content_filter"
	case "OTHER":
		return "stop"
	case "STOP":
		return "stop"
	}
	return "stop"
}

func sseHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)
}

func streamOpenAI(w http.ResponseWriter, r *http.Request, base string, body map[string]any, modelSent string, keyOverride string, dynPool *DynamicPool) {
	tr := traceStart("chat", base, true)
	defer tr.End("ok", "")
	res, err := postUpstream(base, "streamGenerateContent", body, true, keyOverride, dynPool)
	tr.Upstream(res, err)
	if err != nil {
		tr.End("network_error", err.Error())
		openaiError(w, 502, err.Error())
		return
	}
	if res.status != 200 {
		tr.End("upstream_error", string(res.body))
		openaiError(w, res.status, string(res.body))
		return
	}
	defer res.resp.Body.Close()
	sseHeaders(w)
	flusher, _ := w.(http.Flusher)

	id := fmt.Sprintf("chatcmpl-byok-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	sentRole := false
	sentAny := false
	finishUp := ""
	toolIdx := 0
	sawToolCall := false
	var usagePrompt, usageCompletion, usageTotal int // last chunk that carried usageMetadata wins

	emit := func(delta map[string]any, fin any) {
		tr.Chunk() // one relayed SSE event
		b, _ := json.Marshal(map[string]any{
			"id": id, "object": "chat.completion.chunk", "created": created, "model": modelSent,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": fin}},
		})
		fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	sc := bufio.NewScanner(res.resp.Body)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if payload == "" || payload == "[DONE]" {
			continue
		}
		var gr gemResp
		if json.Unmarshal([]byte(payload), &gr) != nil {
			continue
		}
		if !sentRole {
			emit(map[string]any{"role": "assistant"}, nil)
			sentRole = true
		}
		for _, c := range gr.Candidates {
			for _, p := range c.Content.Parts {
				if p.FunctionCall != nil {
					sentAny = true
					cid := p.FunctionCall.ID
					if cid == "" {
						cid = fmt.Sprintf("call_%d_%d", time.Now().UnixNano(), toolIdx)
					}
					if p.FunctionCall.Args == nil {
						p.FunctionCall.Args = map[string]any{}
					}
					argsJSON, _ := json.Marshal(p.FunctionCall.Args)
					sigStoreSet(cid, p.ThoughtSignature)
					emit(map[string]any{"tool_calls": []any{map[string]any{
						"index": toolIdx, "id": cid, "type": "function",
						"function":          map[string]any{"name": p.FunctionCall.Name, "arguments": string(argsJSON)},
						"thought_signature": p.ThoughtSignature,
					}}}, nil)
					toolIdx++
					sawToolCall = true
					continue
				}
				sentAny = true
				if p.Thought {
					emit(map[string]any{"reasoning_content": p.Text}, nil)
				} else {
					emit(map[string]any{"content": p.Text}, nil)
				}
			}
			if c.FinishReason != "" && finishUp == "" {
				finishUp = c.FinishReason
			}
		}
		if gr.UsageMetadata.TotalTokenCount > 0 {
			usagePrompt = gr.UsageMetadata.PromptTokenCount
			usageCompletion = gr.UsageMetadata.CandidatesTokenCount
			usageTotal = gr.UsageMetadata.TotalTokenCount
		}
	}
	if !sentRole {
		emit(map[string]any{"role": "assistant"}, nil)
	}
	if !sentAny {
		emit(map[string]any{"content": ""}, nil)
	}
	fin := mapFinish(finishUp)
	if sawToolCall {
		fin = "tool_calls" // mapFinish has no tool_calls mapping — override AFTER it
	}
	fmt.Fprintf(w, "data: %s\n\n", finalChunk(id, created, modelSent, fin, usagePrompt, usageCompletion, usageTotal))
	if flusher != nil {
		flusher.Flush()
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func finalChunk(id string, created int64, model, finish string, prompt, completion, total int) string {
	b, _ := json.Marshal(map[string]any{
		"id": id, "object": "chat.completion.chunk", "created": created, "model": model,
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": finish}},
		"usage":   map[string]int{"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": total},
	})
	return string(b)
}

// ---------- Gemini passthrough path ----------

var geminiPathPrefixes = []string{
	"/gemini/",
	"/v1beta/models/", "/v1beta/publishers/google/models/",
	"/v1/models/", "/v1/publishers/google/models/",
}

func splitModelAction(path string) (model, action string, ok bool) {
	rest := ""
	for _, pre := range geminiPathPrefixes {
		if strings.HasPrefix(path, pre) {
			rest = strings.TrimPrefix(path, pre)
			break
		}
	}
	if rest == "" {
		return "", "", false
	}
	i := strings.LastIndex(rest, ":")
	if i <= 0 {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

func geminiHandler(w http.ResponseWriter, r *http.Request) {
	model, action, ok := splitModelAction(r.URL.Path)
	if !ok {
		openaiError(w, 404, "unknown path; use /gemini/{model}:generateContent or /v1beta/models/{model}:{action}")
		return
	}
	base, level, search := parseModel(model)
	raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	if err != nil {
		openaiError(w, 400, err.Error())
		return
	}
	var body map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &body); err != nil {
			openaiError(w, 400, "bad json body: "+err.Error())
			return
		}
	} else {
		body = map[string]any{}
	}

	// Force safety OFF.
	body["safetySettings"] = safetyOff
	// Upstream rejects requests ending with a model turn — same guard as the
	// OpenAI path (drop trailing empty model turn, prefill → continuation).
	if cs, ok := body["contents"].([]any); ok {
		body["contents"] = fixTrailingModelTurn(cs)
	}

	// Apply suffix thinking level (only when the client didn't set its own thinkingConfig).
	gen, _ := body["generationConfig"].(map[string]any)
	if gen == nil {
		gen = map[string]any{}
	}
	if tc := thinkingConfig(base, level); tc != nil {
		if _, has := gen["thinkingConfig"]; !has {
			gen["thinkingConfig"] = tc
		}
	}
	if len(gen) > 0 {
		body["generationConfig"] = gen
	}
	if search {
		tools, _ := body["tools"].([]any)
		hasSearch := false
		for _, t := range tools {
			tm, ok := t.(map[string]any)
			if !ok {
				continue
			}
			if _, ok := tm["googleSearch"]; ok {
				hasSearch = true
				break
			}
		}
		if !hasSearch {
			body["tools"] = append(tools, map[string]any{"googleSearch": map[string]any{}})
		}
	}

	stream := strings.Contains(action, "streamGenerateContent")
	act := action
	if stream {
		act = "streamGenerateContent"
	} else if !strings.Contains(action, "generateContent") && !strings.Contains(action, "countTokens") {
		openaiError(w, 400, "unsupported action: "+action)
		return
	}
	if !validModel(base) {
		openaiError(w, 400, fmt.Sprintf("unknown model %q (see /v1/models)", base))
		return
	}
	// countTokens doesn't accept thinkingConfig/tools — strip suffix mapping for it.
	if act == "countTokens" || strings.HasPrefix(act, "countTokens") {
		delete(body, "generationConfig")
		delete(body, "tools")
		delete(body, "systemInstruction")
		delete(body, "safetySettings")
	}

	tr := traceStart("gemini", base, stream)
	defer tr.End("ok", "")
	res, err := postUpstream(base, act, body, stream, r.Header.Get("X-Upstream-Key"), dpFrom(r))
	tr.Upstream(res, err)
	if err != nil {
		tr.End("network_error", err.Error())
		openaiError(w, 502, err.Error())
		return
	}
	if res.status != 200 {
		tr.End("upstream_error", string(res.body))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(res.status)
		w.Write(res.body)
		return
	}
	defer res.resp.Body.Close()
	if stream {
		sseHeaders(w)
		flusher, _ := w.(http.Flusher)
		sc := bufio.NewScanner(res.resp.Body)
		sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
		for sc.Scan() {
			tr.Chunk() // one relayed SSE line
			fmt.Fprintln(w, sc.Text())
			if flusher != nil {
				flusher.Flush()
			}
		}
		return
	}
	raw2, err := io.ReadAll(res.resp.Body)
	if err != nil {
		tr.End("network_error", "upstream read: "+err.Error())
		openaiError(w, 502, err.Error())
		return
	}
	tr.Chunk()
	w.Header().Set("Content-Type", "application/json")
	w.Write(raw2)
}

// ---------- misc ----------

func healthHandler(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{
		"ok": true, "service": "byok", "upstream": "vertex-publishers-express",
		"models": len(modelList), "keys": len(upstreamKeys),
	}
	if pool != nil {
		out["pool"] = pool.stats()
	}
	if tor != nil {
		out["tor"] = map[string]any{
			"enabled": true,
			"socks":   tor.socksAddr,
			"control": tor.ctrlAddr,
			"exitIP":  tor.exitIP(),
		}
	}
	if fronts := activeTorFronts(); len(fronts) > 0 {
		out["torFronts"] = map[string]any{
			"enabled": true,
			"count":   len(fronts),
			"urls":    torFrontURLs(),
			"note":    "vertex-only; first-200-wins race through tor relays",
		}
	}
	out["timeoutSec"] = upstreamTimeoutSec.Load()
	out["last_requests"] = traceViews()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

func modelsHandler(w http.ResponseWriter, r *http.Request) {
	type entry struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	var out []entry
	now := time.Now().Unix()
	for _, m := range modelList {
		out = append(out, entry{ID: m, Object: "model", Created: now, OwnedBy: "google"})
		for _, sfx := range []string{"-xhigh", "-high", "-medium", "-low", "-minimal", "-off", "-search"} {
			out = append(out, entry{ID: m + sfx, Object: "model", Created: now, OwnedBy: "google"})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": out})
}

func looksLikeUpstreamKey(k string) bool {
	if strings.HasPrefix(k, "AQ.") || strings.HasPrefix(k, "AIza") {
		return true
	}
	// Explicitly tagged credentials (ai:KEY / vr:KEY) are upstream keys with
	// a user-declared destination — always BYOK-forward them.
	_, _, tagged := routeKey(k)
	return tagged
}

// ctEqual is a constant-time string compare for client/pool key checks —
// plain == on secrets leaks length/prefix info through response timing.
func ctEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func authWrap(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		reqTotal.Add(1)
		// NEVER trust a client-supplied internal header — strip it first so
		// only authWrap's own BYOK branch can set it (auth bypass otherwise:
		// client X-Upstream-Key would ride a pool/client key to pick keys).
		r.Header.Del("X-Upstream-Key")
		provided := r.URL.Query().Get("key")
		if provided == "" {
			provided = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		if provided == "" {
			provided = r.Header.Get("x-api-key")
		}
		if provided == "" {
			provided = r.Header.Get("x-goog-api-key") // Gemini SDK default channel
		}
		provided = strings.TrimSpace(provided)
		// BYOK: a single upstream key, a comma list, or the section form
		// "ai=k1,k2;vr=k3" — normalized to tagged keys and forwarded.
		if keys := byokCredentialKeys(provided); keys != nil {
			r.Header.Set("X-Upstream-Key", strings.Join(keys, ","))
			next(w, r)
			return
		}
		// Dynamic pool key? Route this request through the pool's keys/settings.
		if mgr != nil && provided != "" {
			if dp := mgr.Find(provided); dp != nil {
				r = withPool(r, dp)
				next(w, r)
				return
			}
		}
		if len(clientKeys) > 0 {
			okk := false
			for _, k := range clientKeys {
				if k != "" && ctEqual(provided, k) {
					okk = true
					break
				}
			}
			if !okk {
				openaiError(w, 401, "unauthorized: invalid client key")
				return
			}
		}
		// BYOK ALWAYS-OPEN (user spec 2026-09-05): requests that reach here —
		// keyless or carrying an unknown key — pass through. Upstream answers with
		// its own 401/403 for keyless/unknown keys, and any request matching a pool
		// key was already routed to that pool above; AQ./AIza keys were forwarded
		// raw. Nothing server-side is exposed by passthrough: the upstream call
		// itself only ever uses the BYOK key the client supplied.
		next(w, r)
	}
}

// corsWrap adds CORS headers to every response and short-circuits OPTIONS
// preflights. CORS_ORIGIN env: unset/"" or "*" -> allow any origin; a
// specific origin -> echoed only on exact match. Streaming-safe: headers
// are set before any WriteHeader in the wrapped handlers.
var corsOrigin = os.Getenv("CORS_ORIGIN")

func corsWrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" {
			if corsOrigin == "" || corsOrigin == "*" {
				w.Header().Set("Access-Control-Allow-Origin", "*")
			} else if origin == corsOrigin {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, x-api-key, x-goog-api-key, x-upstream-key")
			w.Header().Set("Access-Control-Max-Age", "86400")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	// Tor egress (optional): TOR_ENABLED=1 routes ALL upstream aiplatform calls
	// through the Tor SOCKS5 proxy with best-effort NEWNYM circuit rotation.
	if v := os.Getenv("TOR_ENABLED"); v == "1" || v == "true" || v == "yes" {
		if err := initTor(); err != nil {
			log.Fatalf("[byok] tor init failed: %v", err)
		}
		log.Printf("[byok] TOR egress ENABLED: socks=%s control=%s", tor.socksAddr, tor.ctrlAddr)
	}

	clientKeys = splitEnv("API_KEYS")
	// Mixed-provider static pool: VERTEX_KEYS="vr=k1,k2;ai=k3,k4" (or a plain
	// comma list routed by prefix). AI_STUDIO_KEYS merges in as ai:-tagged.
	upstreamKeys = parseKeysVar(os.Getenv("VERTEX_KEYS"))
	if aiKeys := parseKeysVar(os.Getenv("AI_STUDIO_KEYS")); len(aiKeys) > 0 {
		for _, k := range aiKeys {
			if _, _, tagged := routeKey(k); !tagged {
				k = "ai:" + k
			}
			upstreamKeys = append(upstreamKeys, k)
		}
	}
	if len(upstreamKeys) == 0 {
		if k := os.Getenv("VERTEX_KEY"); k != "" {
			upstreamKeys = []string{k}
		}
	}
	if len(upstreamKeys) == 0 {
		log.Println("[byok] no server-side VERTEX_KEYS — pure BYOK mode: clients pass their AQ key per request (Bearer / ?key= / x-api-key)")
	} else {
		pool = newKeyPool(upstreamKeys)
		log.Printf("[byok] key pool online: %d key(s); 429-quota cools a key 15m; 5 failures marks it dead", len(upstreamKeys))
	}
	// Tor URL-rewrite fronts (optional, VERTEX only): TOR_PROXY_URL races
	// tor-relay fronts per vertex attempt, first 200 wins. The admin
	// dashboard can replace all of this at runtime (saved settings win over
	// env defaults whenever they exist).
	initTorFronts()
	if fronts := activeTorFronts(); len(fronts) > 0 {
		log.Printf("[byok] TOR FRONTS enabled: %d candidate(s) across %d URL(s) — vertex-only, first-200-wins race",
			len(fronts), len(torFrontURLs()))
	}
	// Upstream deadline: REQUEST_TIMEOUT_SECONDS at boot, /admin live after.
	bootTimeout := 300
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("REQUEST_TIMEOUT_SECONDS"))); err == nil && v >= 30 && v <= 600 {
		bootTimeout = v
	}
	setUpstreamTimeout(bootTimeout)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8070"
	}

	// Dashboard manager: dynamic key pools + admin session auth.
	dataDir := os.Getenv("DATA_DIR")
	if dataDir == "" {
		dataDir = "/data"
	}
	var mgrErr error
	mgr, mgrErr = loadManager(dataDir)
	if mgrErr != nil {
		log.Fatalf("[byok] manager init failed: %v", mgrErr)
	}
	poolsN, keysN := mgr.counts()
	log.Printf("[byok] manager online: %d pool(s), %d upstream key(s), state at %s", poolsN, keysN, dataDir)
	// Persisted dashboard settings (routing + timeout) override env defaults.
	if mgr.hasSettings() {
		s := mgr.settingsSnapshot()
		applyRuntimeSettings(s)
		log.Printf("[byok] applied saved dashboard settings: tor=%v copies=%d timeout=%ds",
			s.TorEnabled, s.TorCopies, s.TimeoutSec)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler)
	// Admin dashboard (session cookie auth; no client key required).
	mux.HandleFunc("/admin", adminPage)
	mux.HandleFunc("/admin/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin" {
			adminPage(w, r)
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/admin/api/") {
			adminErr(w, 404, "not found")
			return
		}
		switch r.URL.Path {
		case "/admin/api/login":
			adminLogin(w, r)
		case "/admin/api/logout":
			adminLogout(w, r)
		case "/admin/api/state":
			adminAuth(adminState)(w, r)
		case "/admin/api/pool":
			adminAuth(adminPoolUpsert)(w, r)
		case "/admin/api/pool/delete":
			adminAuth(adminPoolDelete)(w, r)
		case "/admin/api/pool/reset":
			adminAuth(adminPoolReset)(w, r)
		case "/admin/api/settings":
			adminAuth(adminSettings)(w, r)
		case "/admin/api/password":
			adminAuth(adminPassword)(w, r)
		default:
			adminErr(w, 404, "not found")
		}
	})
	mux.HandleFunc("/v1/models", authWrap(modelsHandler))
	mux.HandleFunc("/models", authWrap(modelsHandler))
	mux.HandleFunc("/v1/chat/completions", authWrap(chatHandler))
	mux.HandleFunc("/v1/messages", authWrap(anthropicMessages))
	mux.HandleFunc("/v1/messages/count_tokens", authWrap(anthropicCountTokens))
	mux.HandleFunc("/v1/responses", authWrap(openaiResponses))
	mux.HandleFunc("/gemini/", authWrap(geminiHandler))
	mux.HandleFunc("/v1beta/", authWrap(geminiHandler))
	mux.HandleFunc("/v1/", authWrap(geminiHandler))

	log.Printf("[byok] listening :%s | %d upstream key(s) | client auth: %v | cors: %s", port, len(upstreamKeys), len(clientKeys) > 0, corsOrigin)
	log.Fatal(http.ListenAndServe(":"+port, corsWrap(mux)))
}

func splitEnv(name string) []string {
	var out []string
	for _, s := range strings.Split(os.Getenv(name), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}
