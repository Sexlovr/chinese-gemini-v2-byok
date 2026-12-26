// Package api implements the HTTPS/WS Server, auth middlewares, proxy route
// endpoints, and the HTML admin control panel API router.
package api

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/bsfdsagfadg/vertex/internal/config"
	"github.com/bsfdsagfadg/vertex/internal/jsonx"
	"github.com/bsfdsagfadg/vertex/internal/metrics"
	"github.com/bsfdsagfadg/vertex/internal/nodes"
	"github.com/bsfdsagfadg/vertex/internal/spool"
	"github.com/bsfdsagfadg/vertex/internal/transform"
	"github.com/bsfdsagfadg/vertex/internal/transport"
	"github.com/bsfdsagfadg/vertex/internal/vertex"
)

// Server handles proxy API requests and serving static assets.
type Server struct {
	client *vertex.VertexAIClient
	mu     sync.RWMutex
	keys   map[string]string
}

// NewServer initializes and starts background session cleanups.
func NewServer() *Server {
	s := &Server{
		client: vertex.NewVertexAIClient(),
		keys:   make(map[string]string),
	}
	s.LoadKeys()
	StartAdminSessionCleanup()
	return s
}

// LoadKeys hot-loads api_keys.txt from config.
func (s *Server) LoadKeys() {
	s.mu.Lock()
	defer s.mu.Unlock()

	clear(s.keys)
	b, err := os.ReadFile(config.APIKeysFile())
	if err != nil {
		return
	}

	scanner := bufio.NewScanner(bytes.NewReader(b))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, ":", 3)
		if len(parts) >= 2 {
			name := strings.TrimSpace(parts[0])
			key := strings.TrimSpace(parts[1])
			if strings.HasPrefix(key, "sk-") {
				s.keys[name] = key
			}
		}
	}
}

// ValidateKey returns true if the key exists in config keys.
func (s *Server) ValidateKey(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, v := range s.keys {
		if v == key {
			return true
		}
	}
	return false
}

// Handler returns the HTTP entry handler with middlewares applied.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Public basic routes
	mux.HandleFunc("/", s.root)
	mux.HandleFunc("/health", s.healthCheck)

	// Proxy Routes (OpenAI + Gemini format)
	mux.HandleFunc("/v1/models", s.listModelsOAI)
	mux.HandleFunc("/v1beta/models", s.listModelsGemini)
	mux.HandleFunc("/v1/chat/completions", s.oaiChatCompletions)
	mux.HandleFunc("/v1/embeddings", s.oaiEmbeddings)
	mux.HandleFunc("/v1/images/generations", s.oaiImagesGenerations)
	mux.HandleFunc("/v1/images/edits", s.oaiImagesGenerations)
	mux.HandleFunc("/v1/images/variations", s.oaiImagesGenerations)
	mux.HandleFunc("/v1/audio/speech", s.oaiAudioSpeech)
	mux.HandleFunc("/v1beta/models/", s.geminiRouteHandler)
	mux.HandleFunc("/v1/models/", s.geminiRouteHandler)
	// Vertex AI published-model route: /v1beta1/publishers/{publisher}/models/{model}:{action}
	// and /v1/publishers/... — used by Anthropic Claude, Meta Llama, etc.
	mux.HandleFunc("/v1beta1/publishers/", s.geminiRouteHandler)
	mux.HandleFunc("/v1/publishers/", s.geminiRouteHandler)

	// Admin Panel API routes
	mux.HandleFunc("/admin", s.adminPage)
	mux.HandleFunc("/admin/", s.adminPage)
	mux.HandleFunc("/api/admin/login", s.adminLogin)
	mux.HandleFunc("/api/admin/logout", s.adminLogout)
	mux.HandleFunc("/api/admin/settings", s.adminSettings)
	mux.HandleFunc("/api/admin/cf-test", s.adminCFWorkerTest)
	mux.HandleFunc("/api/admin/keys", s.adminKeys)
	mux.HandleFunc("/api/admin/keys/", s.adminKeysDetail)
	mux.HandleFunc("/api/admin/models", s.adminModels)
	mux.HandleFunc("/api/admin/subscriptions", s.adminSubscriptions)
	mux.HandleFunc("/api/admin/subscriptions/batch", s.adminSubscriptionsBatch)
	mux.HandleFunc("/api/admin/subscriptions/fetch", s.adminFetchSub)
	mux.HandleFunc("/api/admin/nodes", s.adminNodes)
	mux.HandleFunc("/api/admin/nodes/import-text", s.adminImportNodes)
	mux.HandleFunc("/api/admin/nodes/enabled", s.adminNodesEnabled)
	mux.HandleFunc("/api/admin/nodes/delete", s.adminNodesDelete)
	mux.HandleFunc("/api/admin/nodes/all", s.adminNodesAll)
	mux.HandleFunc("/api/admin/stop-forward", s.adminStopForward)
	mux.HandleFunc("/api/admin/forward-status", s.adminForwardStatus)
	mux.HandleFunc("/api/admin/stats", s.adminGetStats)
	mux.HandleFunc("/api/admin/stats/reset", s.adminResetStats)
	mux.HandleFunc("/api/admin/metrics", s.adminGetExtendedMetrics)
	mux.HandleFunc("/api/admin/prewarm", s.adminPrewarmStats)

	// Wrap middlewares
	h := http.Handler(mux)
	h = s.withAPIKey(h)
	h = s.withMetrics(h)
	h = s.withBodyLimit(h)
	h = s.withCORS(h)
	h = s.withRecover(h)
	return h
}

func (s *Server) root(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	respondJSON(w, http.StatusOK, map[string]string{
		"message": "AI Gateway",
		"version": "1.1.0",
		"auth":    "API Key Authentication Required",
		"docs":    "OpenAI & Gemini API Compatible",
	})
}

func (s *Server) healthCheck(w http.ResponseWriter, r *http.Request) {
	respondJSON(w, http.StatusOK, map[string]any{
		"status":    "healthy",
		"timestamp": time.Now().Unix(),
	})
}

// modelSuffixVariants are advertised alongside every chat-capable model so
// clients discover them from /v1/models. Generated dynamically from whatever
// models the admin configured — no hardcoded model IDs, so newly added
// models (gemini-3.6-flash, gemini-3.7-flash, ...) get variants for free.
var modelSuffixVariants = []string{"-search", "-high", "-medium", "-low", "-minimal", "-off", "-fakestream"}

// expandModelVariants appends suffix variants for chat-capable models.
// Specialized models (image/tts/audio/embedding) are skipped.
func expandModelVariants(models []string) []string {
	out := make([]string, 0, len(models)*3)
	out = append(out, models...)
	for _, m := range models {
		lower := strings.ToLower(m)
		specialized := false
		for _, tag := range []string{"image", "tts", "audio", "embedding", "embed", "veo", "imagen"} {
			if strings.Contains(lower, tag) {
				specialized = true
				break
			}
		}
		if specialized {
			continue
		}
		for _, suffix := range modelSuffixVariants {
			out = append(out, m+suffix)
		}
	}
	return out
}

func (s *Server) listModelsOAI(w http.ResponseWriter, r *http.Request) {
	mf := config.LoadModels()
	list := []map[string]any{}
	created := time.Now().Unix()
	for _, m := range expandModelVariants(mf.Models) {
		list = append(list, map[string]any{
			"id":         m,
			"object":     "model",
			"created":    created,
			"owned_by":   "ai-gateway",
			"permission": []any{},
		})
	}
	respondJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   list,
	})
}

func (s *Server) listModelsGemini(w http.ResponseWriter, r *http.Request) {
	mf := config.LoadModels()
	list := []map[string]any{}
	for _, m := range mf.Models {
		list = append(list, map[string]any{
			"name":                       "models/" + m,
			"version":                    m,
			"displayName":                m,
			"description":                "AI model",
			"inputTokenLimit":            1048576,
			"outputTokenLimit":           65536,
			"supportedGenerationMethods": []string{"generateContent", "streamGenerateContent", "countTokens"},
		})
	}
	respondJSON(w, http.StatusOK, map[string]any{
		"models": list,
	})
}

// OAI Chat Completion Endpoint
func (s *Server) oaiChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync("", r.URL.Path, 400, err.Error())
		return
	}

	model, payload, opts, err := transform.ConvertChatRequest(body)
	if err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync(model, r.URL.Path, 400, err.Error())
		return
	}

	// Inject OFF safety settings if missing or empty — same as the Gemini
	// native route (geminiRouteHandler at line 628). Without this, OAI route
	// requests go upstream with NO safetySettings and the anonymous endpoint
	// applies its default filter, which blocks NSFW / suggestive content that
	// users expect to pass through when the proxy advertises "safety OFF".
	// Mirrors what the Vertex AI Studio SPA always sends.
	if ss, ok := payload["safetySettings"].([]any); !ok || len(ss) == 0 {
		payload["safetySettings"] = transform.DefaultSafetySettings()
	}

		payload = s.injectAnti429(payload)
		stream, _ := body["stream"].(bool)
		if config.Load().ForceNonStream {
			stream = false
		}

	sLock, err := spool.Lock(r.Context())
	if err != nil {
		respondJSON(w, http.StatusTooManyRequests, map[string]any{"error": "Session pool concurrency limit exceeded"})
		metrics.Record429()
		metrics.RecordErrorAsync(model, r.URL.Path, 429, "Session pool concurrency limit exceeded")
		return
	}
	defer sLock.Unlock()

	// Handle Fakestream: user sends stream=true & model has -fakestream
	if stream && opts.FakeStream {
		res, err := s.client.CompleteChat(r.Context(), model, payload)
		if err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
			metrics.RecordCallAsync(model, r.URL.Path, true, 500)
			metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		oaiRes := transform.ConvertNonStreamResponse(res, model)
		requestID := randHex(12)
		created := time.Now().Unix()

		choices, _ := oaiRes["choices"].([]map[string]any)
		if len(choices) > 0 {
			msg, _ := choices[0]["message"].(map[string]any)
			content, _ := msg["content"].(string)

			initChunk := map[string]any{
				"id":      "chatcmpl-" + requestID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   model,
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil},
				},
			}
			b, _ := json.Marshal(initChunk)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))

			const chunkSize = 20
			for i := 0; i < len(content); i += chunkSize {
				end := i + chunkSize
				if end > len(content) {
					end = len(content)
				}
				chunk := map[string]any{
					"id":      "chatcmpl-" + requestID,
					"object":  "chat.completion.chunk",
					"created": created,
					"model":   model,
					"choices": []map[string]any{
						{"index": 0, "delta": map[string]any{"content": content[i:end]}, "finish_reason": nil},
					},
				}
				b, _ := json.Marshal(chunk)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
			}

			finalChunk := map[string]any{
				"id":      "chatcmpl-" + requestID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   model,
				"choices": []map[string]any{
					{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
				},
			}
			b, _ = json.Marshal(finalChunk)
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
		}

		_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
		metrics.RecordCallAsync(model, r.URL.Path, true, 200)

		// Record Usage Tokens if present
		if usage, ok := oaiRes["usage"].(map[string]any); ok {
			prompt, _ := usage["prompt_tokens"].(int)
			completion, _ := usage["completion_tokens"].(int)
			metrics.RecordTokensAsync(model, int64(prompt), int64(completion))
		}
		return
	}

	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		ch, err := s.client.StreamChatRealtime(r.Context(), model, payload)
		if err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
			metrics.RecordCallAsync(model, r.URL.Path, true, 500)
			metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
			return
		}

		isFirst := true
		requestID := randHex(12)
		flusher, _ := w.(http.Flusher)

		// Upstream's batched GraphQL streaming endpoint emits multiple
		// `finishReason: STOP` markers — one per "round" (thinking,
		// content, etc.) even though only the LAST is terminal. We
		// accumulate the latest finishReason and usage here and emit ONE
		// synthetic stop event after the stream actually closes so that
		// OpenAI clients don't terminate after seeing the first stop.
		var lastOaiFinish string
		var lastUsage map[string]any

		for chunk := range ch {
			if errObj, ok := chunk["error"]; ok {
				errObj = sanitizeErrObj(errObj)
				b, _ := json.Marshal(map[string]any{"error": errObj})
				_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
				// Strict OpenAI SDK clients (Python/TS) hold the
				// connection open until the [DONE] sentinel arrives;
				// returning without it makes them wait out their read
				// timeout instead of surfacing the error promptly.
				_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
				if flusher != nil {
					flusher.Flush()
				}
				metrics.RecordCallAsync(model, r.URL.Path, true, 500)
				metrics.RecordErrorAsync(model, r.URL.Path, 500, fmt.Sprint(errObj))
				return
			}

			payloads, finish, usage := transform.ConvertRealtimeChunk(chunk, model, requestID, isFirst)
			isFirst = false

			if finish != "" {
				// Pre-compute the OpenAI finish_label so we don't repeat
				// the map lookup when emitting the final stop event.
				lastOaiFinish = transform.FinishReasonMap[strings.ToUpper(finish)]
				if lastOaiFinish == "" {
					lastOaiFinish = "stop"
				}
			}
			if usage != nil {
				lastUsage = usage
			}

			for _, p := range payloads {
				b, _ := json.Marshal(p)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))

				if u, ok := p["usage"].(map[string]any); ok {
					prompt, _ := u["prompt_tokens"].(int)
					completion, _ := u["completion_tokens"].(int)
					metrics.RecordTokensAsync(model, int64(prompt), int64(completion))
				}
			}
			if flusher != nil {
				flusher.Flush()
			}
		}

		// Emit ONE synthetic stop event after the upstream stream
		// actually closes — preserves all content chunks and attaches
		// the latest usage metadata observed during the stream.
		oaiFinish := lastOaiFinish
		if oaiFinish == "" {
			oaiFinish = "stop"
		}
		finishChoice := map[string]any{
			"index":         0,
			"delta":         map[string]any{},
			"finish_reason": oaiFinish,
		}
		finishEvt := map[string]any{
			"id":      "chatcmpl-" + requestID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []any{finishChoice},
		}
		if lastUsage != nil {
			finishEvt["usage"] = lastUsage
			prompt, _ := lastUsage["prompt_tokens"].(int)
			completion, _ := lastUsage["completion_tokens"].(int)
			metrics.RecordTokensAsync(model, int64(prompt), int64(completion))
		}
		b, _ := json.Marshal(finishEvt)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))

		_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		metrics.RecordCallAsync(model, r.URL.Path, true, 200)
		return
	}

	// Non-streaming completion
	res, err := s.client.CompleteChat(r.Context(), model, payload)
	if err != nil {
// Late upstream error AFTER content was accumulated: CompleteChat
		// returns the partial completion alongside the error. Convert and
		// deliver it (200) rather than discard — the underlying error is
		// still recorded for metrics.
		if res != nil {
			if cands, ok := res["candidates"].([]any); ok && len(cands) > 0 {
				oaiRes := transform.ConvertNonStreamResponse(res, model)
				respondJSON(w, http.StatusOK, oaiRes)
				metrics.RecordCallAsync(model, r.URL.Path, false, 200)
				metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
				return
			}
		}
		respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordCallAsync(model, r.URL.Path, false, 500)
		metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
		return
	}

	oaiRes := transform.ConvertNonStreamResponse(res, model)
	respondJSON(w, http.StatusOK, oaiRes)
	metrics.RecordCallAsync(model, r.URL.Path, false, 200)

	if usage, ok := oaiRes["usage"].(map[string]any); ok {
		prompt, _ := usage["prompt_tokens"].(int)
		completion, _ := usage["completion_tokens"].(int)
		metrics.RecordTokensAsync(model, int64(prompt), int64(completion))
	}
}

// OAI Embeddings Endpoint
func (s *Server) oaiEmbeddings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync("", r.URL.Path, 400, err.Error())
		return
	}

	model, payload, err := transform.ConvertEmbeddingRequest(body)
	if err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync(model, r.URL.Path, 400, err.Error())
		return
	}

	res, err := s.client.CompleteChat(r.Context(), model, payload)
	if err != nil {
		respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordCallAsync(model, r.URL.Path, false, 500)
		metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
		return
	}

	respondJSON(w, http.StatusOK, transform.ConvertEmbeddingResponse(res, model))
	metrics.RecordCallAsync(model, r.URL.Path, false, 200)
}

// OAI Images Generations Endpoint
func (s *Server) oaiImagesGenerations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync("", r.URL.Path, 400, err.Error())
		return
	}

	model, payload, _, err := transform.ConvertImageRequest(body)
	if err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync(model, r.URL.Path, 400, err.Error())
		return
	}

	res, err := s.client.CompleteChat(r.Context(), model, payload)
	if err != nil {
		respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordCallAsync(model, r.URL.Path, false, 500)
		metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
		return
	}

	respondJSON(w, http.StatusOK, transform.ConvertImageResponse(res))
	metrics.RecordCallAsync(model, r.URL.Path, false, 200)
}

// OAI Audio Speech / TTS Endpoint
func (s *Server) oaiAudioSpeech(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync("", r.URL.Path, 400, err.Error())
		return
	}

	input, _ := body["input"].(string)
	if input == "" {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": "missing input"})
		metrics.RecordErrorAsync("gemini-3.1-flash-tts-preview", r.URL.Path, 400, "missing input")
		return
	}

	model := "gemini-3.1-flash-tts-preview"
	payload := map[string]any{
		"contents": []map[string]any{
			{"role": "user", "parts": []map[string]any{{"text": input}}},
		},
		"generationConfig": map[string]any{
			"responseModalities": []string{"AUDIO"},
		},
		"safetySettings": transform.DefaultSafetySettings(),
	}

	res, err := s.client.CompleteChat(r.Context(), model, payload)
	if err != nil {
		respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordCallAsync(model, r.URL.Path, false, 500)
		metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
		return
	}

	var audioBytes []byte
	candidates, _ := res["candidates"].([]any)
	for _, cAny := range candidates {
		if c, ok := cAny.(map[string]any); ok {
			content, _ := c["content"].(map[string]any)
			parts, _ := content["parts"].([]any)
			for _, pAny := range parts {
				if p, ok := pAny.(map[string]any); ok {
					if inline, ok := p["inlineData"].(map[string]any); ok {
						if b64, _ := inline["data"].(string); b64 != "" {
							audioBytes, _ = base64.StdEncoding.DecodeString(b64)
						}
					}
				}
			}
		}
	}

	if len(audioBytes) == 0 {
		respondJSON(w, http.StatusInternalServerError, map[string]any{"error": "no audio data returned"})
		metrics.RecordCallAsync(model, r.URL.Path, false, 500)
		metrics.RecordErrorAsync(model, r.URL.Path, 500, "no audio data returned")
		return
	}

	// Prepend WAV header if raw PCM
	if len(audioBytes) > 4 && string(audioBytes[:4]) != "RIFF" {
		audioBytes = ttsWAVHeader(audioBytes, 24000)
	}

	w.Header().Set("Content-Type", "audio/wav")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(audioBytes)
	metrics.RecordCallAsync(model, r.URL.Path, false, 200)
}

func ttsWAVHeader(pcm []byte, sampleRate uint32) []byte {
	numChannels := uint16(1)
	bitsPerSample := uint16(16)
	byteRate := sampleRate * uint32(numChannels) * uint32(bitsPerSample/8)
	blockAlign := numChannels * (bitsPerSample / 8)
	dataSize := uint32(len(pcm))
	chunkSize := 36 + dataSize

	header := make([]byte, 44)
	copy(header[0:4], "RIFF")
	appendU32LE(header[4:8], chunkSize)
	copy(header[8:12], "WAVE")
	copy(header[12:16], "fmt ")
	appendU32LE(header[16:20], 16)
	appendU16LE(header[20:22], 1)
	appendU16LE(header[22:24], numChannels)
	appendU32LE(header[24:28], sampleRate)
	appendU32LE(header[28:32], byteRate)
	appendU16LE(header[32:34], blockAlign)
	appendU16LE(header[34:36], bitsPerSample)
	copy(header[36:40], "data")
	appendU32LE(header[40:44], dataSize)

	return append(header, pcm...)
}

func appendU32LE(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}

func appendU16LE(b []byte, v uint16) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
}

// Gemini route dispatcher
func (s *Server) geminiRouteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	path := r.URL.Path
	sep := strings.LastIndex(path, ":")
	if sep < 0 {
		http.NotFound(w, r)
		return
	}
	method := path[sep+1:]
	prefix := path[:sep]
	// Extract the model id from the URL path. We support both the standard
	// Gemini route (/v1beta/models/{model}:{action}) AND the Vertex AI
	// published-model route (/v1beta/models/publishers/{publisher}/models/
	// {model}:{action} or /v1beta1/publishers/{publisher}/models/{model}:
	// {action}). The publishers/... prefix MUST be preserved so the upstream
	// batchGraphql call's variables.model matches what Google expects for
	// Anthropic/Meta/etc partner models — stripping just the last segment
	// (the original `prefix[modelIdx+1:]` logic) would lose that and Google
	// would respond with NOT_FOUND for every partner model.
	var model string
	for _, p := range []string{"/v1beta/models/", "/v1/models/", "/v1beta1/", "/v1/"} {
		if strings.HasPrefix(path, p) {
			model = strings.TrimPrefix(prefix, p)
			break
		}
	}
	if model == "" {
		modelIdx := strings.LastIndex(prefix, "/")
		if modelIdx < 0 {
			http.NotFound(w, r)
			return
		}
		model = prefix[modelIdx+1:]
	}

	var payload map[string]any
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]any{"error": sanitizeErr(err.Error())})
		metrics.RecordErrorAsync(model, r.URL.Path, 400, err.Error())
		return
	}

	// Resolve admin aliases on the native route too (mirrors
	// ConvertChatRequest; the alias map used to be dead code here).
	model = config.ResolveAlias(model)
	// The anonymous endpoint requires explicit valid roles on every
	// content; default/translate them like the Python reference.
	transform.NormalizeContentsRoles(payload)
	// Native clients passing standard JSON Schema tools hit the same
	// upstream 400 as OpenAI clients ("invalid value for type
	// google_cloud_aiplatform_ui_Type") — normalize their schemas to
	// the Vertex UI uppercase enum format.
	transform.NormalizeTools(payload)
	// Gemini 3.x rejects multi-turn tool histories whose replayed
	// assistant `functionCall` parts lack a `thoughtSignature`. The OpenAI
	// route handles this inside ConvertChatRequest (`attachThoughtSignatures`);
	// the native route bypasses that, so inject the sentinel here too.
	// Without this, the upstream returns HTTP 500:
	//   "Function call is missing a thought_signature in functionCall parts.
	//    This is required for tools to work correctly..."
	transform.AttachThoughtSignatures(payload)
	// Native clients may include their own `toolConfig.functionCallingConfig`
	// with case-variant mode names or un-sanitized allowedFunctionNames —
	// the anonymous batchGraphql endpoint rejects both.
	transform.NormalizeToolConfig(payload)
	// Native clients build generationConfig themselves — still adapt the
	// thinking config to the model family (2.5 rejects thinkingLevel).
	// Accept both camelCase and snake_case spellings.
	nativeGenKey := ""
	for _, genKey := range []string{"generationConfig", "generation_config"} {
		if genCfg, ok := payload[genKey].(map[string]any); ok {
			transform.AdaptThinkingConfigToModel(model, genCfg)
			nativeGenKey = genKey
			break
		}
	}
	// Default thought summaries on for thinking models (no thinkingLevel
	// forced — just make the default thinking visible).
	if transform.SupportsThinkingConfig(model) {
		if nativeGenKey == "" {
			nativeGenKey = "generationConfig"
			payload[nativeGenKey] = map[string]any{}
		}
		transform.EnsureDefaultIncludeThoughts(model, payload[nativeGenKey].(map[string]any))
	}

	payload = s.injectAnti429(payload)
	// Vertex AI Studio's batchGraphql verify-action risk classifier rejects
	// requests missing or empty safetySettings — the SPA's own client always
	// injects OFF for all 5 categories even when the user didn't
	// specify any. Also replace empty arrays (user sent "safetySettings":[])
	// because Google's verify-action rejects requests without proper safety
	// settings.
	if ss, ok := payload["safetySettings"].([]any); !ok || len(ss) == 0 {
		payload["safetySettings"] = transform.DefaultSafetySettings()
	}

	sLock, err := spool.Lock(r.Context())
	if err != nil {
		respondJSON(w, http.StatusTooManyRequests, map[string]any{"error": "Concurrency exhausted"})
		metrics.Record429()
		metrics.RecordErrorAsync(model, r.URL.Path, 429, "Concurrency exhausted")
		return
	}
	defer sLock.Unlock()

	switch method {
	case "streamGenerateContent":
		w.Header().Set("Content-Type", "application/json")
		ch, err := s.client.StreamChatRealtime(r.Context(), model, payload)
		if err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
			metrics.RecordCallAsync(model, r.URL.Path, true, 500)
			metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
			return
		}

		flusher, _ := w.(http.Flusher)
		first := true
_, _ = w.Write([]byte("[\n"))

		var hadError bool
		var errMsg string
		for chunk := range ch {
			if !first {
				_, _ = w.Write([]byte(",\n"))
			}
			first = false
			transform.SanitizeResponseParts(chunk)
			if errMap, ok := chunk["error"].(map[string]any); ok {
				hadError = true
				if msg, _ := errMap["message"].(string); msg != "" {
					errMsg = msg
					errMap["message"] = sanitizeErr(msg)
				}
			}
			b, _ := json.Marshal(chunk)
			_, _ = w.Write(b)
			if flusher != nil {
				flusher.Flush()
			}
		}
		_, _ = w.Write([]byte("\n]\n"))
		if hadError {
			metrics.RecordCallAsync(model, r.URL.Path, true, 500)
			if errMsg == "" {
				errMsg = "upstream stream error"
			}
			metrics.RecordErrorAsync(model, r.URL.Path, 500, errMsg)
		} else {
			metrics.RecordCallAsync(model, r.URL.Path, true, 200)
		}

	case "generateContent":
		res, err := s.client.CompleteChat(r.Context(), model, payload)
		if err != nil {
// Late upstream error AFTER content was accumulated:
			// CompleteChat returns the partial completion alongside the
			// error. Surface the partial content (200) rather than
			// discard it — the error is still recorded for metrics.
			if res != nil {
				if cands, ok := res["candidates"].([]any); ok && len(cands) > 0 {
					transform.SanitizeResponseParts(res)
					respondJSON(w, http.StatusOK, res)
					metrics.RecordCallAsync(model, r.URL.Path, false, 200)
					metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
					return
				}
			}
			respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
			metrics.RecordCallAsync(model, r.URL.Path, false, 500)
			metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
			return
		}
		transform.SanitizeResponseParts(res)
		respondJSON(w, http.StatusOK, res)
		metrics.RecordCallAsync(model, r.URL.Path, false, 200)

	case "countTokens":
		// Vertex AI's anonymous batchGraphql exposes a separate CountTokens
		// operationName with its own querySignature and a single `endpoint`
		// field; the response envelope is structurally identical
		// (results[].data), and data[0].totalTokens carries the answer. We
		// reuse the same probeSingle flow but route through the CountTokens
		// payload builder in vertex.go.
		count, err := s.client.CountTokens(r.Context(), model, payload)
		if err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]any{"error": sanitizeErr(err.Error())})
			metrics.RecordCallAsync(model, r.URL.Path, false, 500)
			metrics.RecordErrorAsync(model, r.URL.Path, 500, err.Error())
			return
		}
		respondJSON(w, http.StatusOK, count)
		metrics.RecordCallAsync(model, r.URL.Path, false, 200)

	default:
		http.NotFound(w, r)
	}
}

func (s *Server) injectAnti429(payload map[string]any) map[string]any {
	cfg := config.Load()
	if !cfg.Anti429Enabled {
		return payload
	}

	// Generate 100 truly random decimal digits using crypto/rand.
	// The previous implementation used time.Now().UnixNano()%10 in a
	// tight loop, which produced predictable long-runs of the same
	// digit (nanosecond granularity advances in chunks, not per-iteration).
	// This made the noise pattern MORE detectable by Google's dedup
	// classifier, not less — the opposite of the anti-429 intent.
	// crypto/rand.Read produces uniform random bytes; we map each byte
	// to a decimal digit via modulo 10, yielding truly independent digits.
	digits := make([]byte, 100)
	if _, err := rand.Read(digits); err != nil {
		// crypto/rand only fails on catastrophic OS entropy exhaustion;
		// fall back to the old pattern rather than refuse the request.
		for i := range digits {
			digits[i] = byte(time.Now().UnixNano()%10)
		}
	}
	randStr := ""
	for _, d := range digits {
		randStr += fmt.Sprintf("%d", int(d)%10)
	}

	if cfg.Anti429Target == "system" {
		si, _ := payload["systemInstruction"].(map[string]any)
		if si == nil {
			si = make(map[string]any)
		}
		// ConvertChatRequest builds systemInstruction.parts as
		// []map[string]string (not []any), so a naive []any assertion
		// silently fails and overwrites the user's prompt with only the
		// noise string. Normalize whatever slice type is present into
		// []any before prepending the noise.
		parts := []any{map[string]any{"text": randStr}}
		switch v := si["parts"].(type) {
		case []any:
			parts = append(parts, v...)
		case []map[string]any:
			for _, p := range v {
				parts = append(parts, p)
			}
		case []map[string]string:
			for _, p := range v {
				// Force a copy so the new slice is []any (typed element).
				m := make(map[string]any, len(p))
				for k, val := range p {
					m[k] = val
				}
				parts = append(parts, m)
			}
		case nil:
			// Leave just the noise part.
		default:
			// Unknown part shape: drop and replace (preserves prior behavior).
		}
		si["parts"] = parts
		payload["systemInstruction"] = si
	} else {
		contents, _ := payload["contents"].([]any)
		if len(contents) > 0 {
			first, ok := contents[0].(map[string]any)
			if ok && first["role"] == "user" {
				parts, _ := first["parts"].([]any)
				parts = append([]any{map[string]any{"text": randStr}}, parts...)
				first["parts"] = parts
			}
		}
	}
	return payload
}

func (s *Server) adminPage(w http.ResponseWriter, r *http.Request) {
	b, err := os.ReadFile("static/admin.html")
	if err != nil {
		respondJSON(w, http.StatusNotFound, map[string]any{"error": "admin.html asset not found"})
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

// ==== Admin Sessions Auth ====

var (
	adminSessions   = make(map[string]time.Time)
	adminSessionsMu sync.Mutex

	loginAttempts   = make(map[string]*loginState)
	loginAttemptsMu sync.Mutex
)

type loginState struct {
	failures int
	lastFail time.Time
}

func checkLoginRateLimit(ip string) (bool, time.Duration) {
	loginAttemptsMu.Lock()
	defer loginAttemptsMu.Unlock()
	st, ok := loginAttempts[ip]
	if !ok {
		return true, 0
	}
	if st.failures >= 5 {
		cooldown := 60*time.Second - time.Since(st.lastFail)
		if cooldown > 0 {
			return false, cooldown
		}
		// Cooldown expired — DELETE instead of resetting. Resetting kept the
		// entry forever; every distinct IP that ever failed a login stayed in
		// the map, letting a distributed brute-force grow it unboundedly.
		delete(loginAttempts, ip)
	}
	return true, 0
}

func recordLoginFailure(ip string) {
	loginAttemptsMu.Lock()
	defer loginAttemptsMu.Unlock()
	// Hard cap: bound the map even against distributed attackers who never
	// revisit an IP (whose entries would otherwise never be re-checked and
	// deleted by the cooldown path above).
	if len(loginAttempts) >= 10000 {
		cutoff := time.Now().Add(-60 * time.Second)
		for k, v := range loginAttempts {
			if v.lastFail.Before(cutoff) {
				delete(loginAttempts, k)
			}
		}
		// Still full after sweeping expired entries (sustained attack) —
		// drop everything rather than grow past the cap.
		if len(loginAttempts) >= 10000 {
			loginAttempts = make(map[string]*loginState)
		}
	}
	st, ok := loginAttempts[ip]
	if !ok {
		st = &loginState{}
		loginAttempts[ip] = st
	}
	st.failures++
	st.lastFail = time.Now()
}

func clearLoginAttempts(ip string) {
	loginAttemptsMu.Lock()
	defer loginAttemptsMu.Unlock()
	delete(loginAttempts, ip)
}

func sanitizeErr(msg string) string {
	lower := strings.ToLower(msg)
	for _, s := range []string{
		"cloudconsole-pa", "clients6.google", "batchgraphql",
		"aizasy", "recaptcha", "verify-action", "verify-token",
		"anonymous endpoint", "vertex anonymous",
		"vertex-ai-studio", "streamgeneratecontentanonymous",
		"publishers/google", "gemini-enterprise-agent",
		"data_fetching_exception", "resource_exhausted",
		"projects/", "quota",
	} {
		if strings.Contains(lower, s) {
			return "upstream service error"
		}
	}
	return msg
}

func sanitizeErrObj(errObj any) any {
	if msg, ok := errObj.(string); ok {
		return sanitizeErr(msg)
	}
	if em, ok := errObj.(map[string]any); ok {
		if m, ok := em["message"].(string); ok {
			em["message"] = sanitizeErr(m)
		}
		return em
	}
	return errObj
}

func StartAdminSessionCleanup() {
	go func() {
		t := time.NewTicker(10 * time.Minute)
		for range t.C {
			cleanupAdminSessions()
		}
	}()
}

func cleanupAdminSessions() {
	adminSessionsMu.Lock()
	defer adminSessionsMu.Unlock()
	now := time.Now()
	for k, exp := range adminSessions {
		if now.After(exp) {
			delete(adminSessions, k)
		}
	}
}

func (s *Server) checkAdminToken(r *http.Request) bool {
	token := ""
	auth := r.Header.Get("Authorization")
	if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		token = strings.TrimSpace(auth[7:])
	}
	if token == "" {
		if cookie, err := r.Cookie("admin_token"); err == nil {
			token = cookie.Value
		}
	}
	if token == "" {
		return false
	}

	adminSessionsMu.Lock()
	defer adminSessionsMu.Unlock()
	exp, ok := adminSessions[token]
	if !ok || time.Now().After(exp) {
		delete(adminSessions, token)
		return false
	}
	return true
}

// ==== Admin REST handlers ====

func (s *Server) adminLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	ip := r.RemoteAddr
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		ip = strings.SplitN(fwd, ",", 2)[0]
	}
	ok, cooldown := checkLoginRateLimit(ip)
	if !ok {
		w.Header().Set("Retry-After", fmt.Sprintf("%d", int(cooldown.Seconds())+1))
		respondJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many login attempts"})
		return
	}

	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	expected := config.EnsureAdminPassword()
	if body.Password != expected {
		recordLoginFailure(ip)
		time.Sleep(100 * time.Millisecond)
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid password"})
		return
	}

	clearLoginAttempts(ip)
	token := "tok_" + randHex(24)
	adminSessionsMu.Lock()
	adminSessions[token] = time.Now().Add(7 * 24 * time.Hour)
	adminSessionsMu.Unlock()

	http.SetCookie(w, &http.Cookie{
		Name:     "admin_token",
		Value:    token,
		Path:     "/",
		Expires:  time.Now().Add(7 * 24 * time.Hour),
		HttpOnly: true,
	})

	respondJSON(w, http.StatusOK, map[string]any{"token": token, "ttl_seconds": 7 * 24 * 3600})
}

func (s *Server) adminLogout(w http.ResponseWriter, r *http.Request) {
	token := ""
	auth := r.Header.Get("Authorization")
	if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		token = strings.TrimSpace(auth[7:])
	}
	if token != "" {
		adminSessionsMu.Lock()
		delete(adminSessions, token)
		adminSessionsMu.Unlock()
	}
	respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// adminCFWorkerTest health-checks a Cloudflare Worker proxy URL from the
// server side (the Space can egress to hosts a browser cannot). Expects
// {"url": "https://..."} and reports the worker's /health response.
func (s *Server) adminCFWorkerTest(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}
	var body struct {
		URL string `json:"url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || strings.TrimSpace(body.URL) == "" {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing url"})
		return
	}
	workerURL := strings.TrimSpace(body.URL)
	if !strings.HasPrefix(workerURL, "http://") && !strings.HasPrefix(workerURL, "https://") {
		workerURL = "https://" + workerURL
	}

	// Use the same Chrome-impersonated TLS client as real traffic — plain
	// net/http gets its ClientHello fingerprint-dropped by Cloudflare,
	// which made this test report false negatives for healthy Workers.
	hcCtx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	status, hbody, err := vertex.HealthCheckURL(hcCtx, workerURL+"/health")
	if err != nil {
		respondJSON(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	respondJSON(w, http.StatusOK, map[string]any{
		"ok":     status == http.StatusOK,
		"status": status,
		"body":   string(hbody),
	})
}

func (s *Server) adminSettings(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	cfg := config.Load()

		if r.Method == http.MethodGet {
			respondJSON(w, http.StatusOK, map[string]any{
				"port_api":                           cfg.PortAPI,
				"max_retries":                        cfg.MaxRetries,
				"max_n":                              cfg.MaxN,
				"parallel_node_top_k":                cfg.ParallelNodeTopK,
				"parallel_pool_enabled":             cfg.ParallelPoolEnabled,
				"force_non_stream":                   cfg.ForceNonStream,
				"proxy_url":                          cfg.ProxyURL,
				"cf_proxy_url":                       cfg.CFProxyURL,
				"tor_proxy_url":                      cfg.TorProxyURL,
				"tor_no_cooldown":                    cfg.TorNoCooldown,
					"no_cooldown_relays":                 cfg.NoCooldownRelays,
				"tor_copies":                         cfg.TorCopies,
				"token_prewarm_enabled":              cfg.TokenPrewarmEnabled,
				"token_prewarm_per_relay":            cfg.TokenPrewarmPerRelay,
				"debug":                              cfg.Debug,
				"admin_password_env_locked":          os.Getenv("ADMIN_PASSWORD") != "",
				"anti429_enabled":                    cfg.Anti429Enabled,
				"anti429_target":                     cfg.Anti429Target,
				"parallel_pool_size":                 cfg.ParallelPoolSize,
				"parallel_pool_max_size":             cfg.ParallelPoolMaxSize,
				"parallel_worker_base_port":          cfg.ParallelWorkerBasePort,
				"parallel_worker_port_span":          cfg.ParallelWorkerPortSpan,
				"business_session_concurrency_limit": cfg.BusinessSessionConcurrencyLimit,
				"candidate_queue_length":             cfg.CandidateQueueLength,
				"candidate_queue_rounds":             cfg.CandidateQueueRounds,
				"node_retry_count":                   cfg.NodeRetryCount,
				"request_pool_deadline_seconds":      cfg.RequestPoolDeadlineSeconds,
				"stream_winner_stall_timeout_seconds": cfg.StreamWinnerStallTimeoutSeconds,
				"anti_tracking":                      cfg.AntiTracking,
				"drop_max_tokens":                    cfg.DropMaxTokens,
			})
			return
		}

	if r.Method == http.MethodPut {
		var incoming config.AppConfig
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if incoming.AdminPassword == "" {
			incoming.AdminPassword = cfg.AdminPassword
		}
		incoming.Subscriptions = cfg.Subscriptions
		if err := config.SaveConfig(&incoming); err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		// Relay/tor config may have changed — drop prewarm pools so stale
		// rewrite pinning doesn't keep minting through dead egress paths.
		vertex.ResetPrewarmPools()
		respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	s.adminMethodNotAllowed(w, r)
}

func (s *Server) adminKeys(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	if r.Method == http.MethodGet {
		s.mu.RLock()
		defer s.mu.RUnlock()
		list := []map[string]string{}
		for k, v := range s.keys {
			list = append(list, map[string]string{
				"name": k,
				"key":  v,
			})
		}
		respondJSON(w, http.StatusOK, map[string]any{"keys": list})
		return
	}

	if r.Method == http.MethodPost {
		var body struct {
			Name        string `json:"name"`
			Key         string `json:"key"`
			Description string `json:"description"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if body.Name == "" || !strings.HasPrefix(body.Key, "sk-") {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid name or key"})
			return
		}

		b, _ := os.ReadFile(config.APIKeysFile())
		lines := []string{}
		scanner := bufio.NewScanner(bytes.NewReader(b))
		overrode := false
		for scanner.Scan() {
			l := scanner.Text()
			if strings.HasPrefix(strings.TrimSpace(l), body.Name+":") {
				lines = append(lines, fmt.Sprintf("%s:%s:%s", body.Name, body.Key, body.Description))
				overrode = true
			} else {
				lines = append(lines, l)
			}
		}
		if !overrode {
			lines = append(lines, fmt.Sprintf("%s:%s:%s", body.Name, body.Key, body.Description))
		}
		_ = os.WriteFile(config.APIKeysFile(), []byte(strings.Join(lines, "\n")), 0o644)
		s.LoadKeys()
		respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	s.adminMethodNotAllowed(w, r)
}

func (s *Server) adminKeysDetail(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodDelete {
		s.adminMethodNotAllowed(w, r)
		return
	}

	name := r.URL.Path[len("/api/admin/keys/"):]
	b, _ := os.ReadFile(config.APIKeysFile())
	lines := []string{}
	scanner := bufio.NewScanner(bytes.NewReader(b))
	found := false
	for scanner.Scan() {
		l := scanner.Text()
		if strings.HasPrefix(strings.TrimSpace(l), name+":") {
			found = true
			continue
		}
		lines = append(lines, l)
	}
	if !found {
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "key not found"})
		return
	}
	_ = os.WriteFile(config.APIKeysFile(), []byte(strings.Join(lines, "\n")), 0o644)
	s.LoadKeys()
	respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) adminModels(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	if r.Method == http.MethodGet {
		mf := config.LoadModels()
		respondJSON(w, http.StatusOK, mf)
		return
	}

	if r.Method == http.MethodPut {
		var incoming config.ModelsFile
		if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := config.SaveModelsFile(&incoming); err != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	s.adminMethodNotAllowed(w, r)
}

func (s *Server) adminSubscriptions(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}

	cfg := config.Load()

	if r.Method == http.MethodGet {
		respondJSON(w, http.StatusOK, map[string]any{"subscriptions": cfg.Subscriptions})
		return
	}

	if r.Method == http.MethodPost {
		var sub map[string]any
		if err := json.NewDecoder(r.Body).Decode(&sub); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		url, _ := sub["url"].(string)
		if url == "" {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing url"})
			return
		}
		sub["id"] = "sub_" + randHex(8)
		sub["enabled"] = true
		sub["node_count"] = 0
		sub["updated_at"] = 0

		cfg.Subscriptions = append(cfg.Subscriptions, sub)
		_ = config.SaveConfig(cfg)
		respondJSON(w, http.StatusOK, map[string]any{"status": "ok", "subscription": sub})
		return
	}
	s.adminMethodNotAllowed(w, r)
}

func (s *Server) adminSubscriptionsBatch(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}
	var body struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	lines := strings.Split(body.Text, "\n")
	added := 0
	cfg := config.Load()

	for _, l := range lines {
		l = strings.TrimSpace(l)
		if strings.HasPrefix(l, "http://") || strings.HasPrefix(l, "https://") {
			sub := map[string]any{
				"id":         "sub_" + randHex(8),
				"name":       "Batch Sub",
				"url":        l,
				"enabled":    true,
				"node_count": 0,
				"updated_at": 0,
			}
			cfg.Subscriptions = append(cfg.Subscriptions, sub)
			added++
		}
	}
	if added > 0 {
		_ = config.SaveConfig(cfg)
	}
	respondJSON(w, http.StatusOK, map[string]any{"status": "ok", "added": added, "subscriptions": cfg.Subscriptions})
}

func (s *Server) adminFetchSub(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	var body struct {
		IDs  []string `json:"ids"`
		Mode string   `json:"mode"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	cfg := config.Load()
	targets := []map[string]any{}
	for _, sub := range cfg.Subscriptions {
		id, _ := sub["id"].(string)
		if body.Mode == "all" || contains(body.IDs, id) {
			targets = append(targets, sub)
		}
	}

	if len(targets) == 0 {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": "no subscriptions selected"})
		return
	}

	hc := &http.Client{Timeout: 30 * time.Second}
	importedNodes := []nodes.Node{}
	now := time.Now().Unix()

	for _, sub := range targets {
		url, _ := sub["url"].(string)
		resp, err := hc.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			continue
		}

		decoded := string(b)
		if decBytes, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(decoded, "\n", "")); err == nil {
			decoded = string(decBytes)
		}

		lines := strings.Split(decoded, "\n")
		subNodes := []nodes.Node{}
		for _, l := range lines {
			l = strings.TrimSpace(l)
			if l == "" {
				continue
			}
			if strings.Contains(l, "://") {
				subNodes = append(subNodes, nodes.Node{
					Type:            "SS",
					Name:            l,
					RawURI:          l,
					Enabled:         true,
					UsableAsForward: true,
					Source:          "subscription",
					SubscriptionID:  sub["id"].(string),
				})
			}
		}

		sub["node_count"] = len(subNodes)
		sub["updated_at"] = now
		importedNodes = append(importedNodes, subNodes...)
	}

	_ = config.SaveConfig(cfg)
	merged, added, updated := nodes.MergeNodes(importedNodes, "subscription")

	respondJSON(w, http.StatusOK, map[string]any{
		"total":              len(importedNodes),
		"added":              added,
		"updated":            updated,
		"usable_count":       len(importedNodes),
		"subscription_count": len(targets),
		"nodes":              merged,
		"errors":             []any{},
	})
}

func (s *Server) adminNodes(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method == http.MethodGet {
		respondJSON(w, http.StatusOK, map[string]any{
			"total":  len(nodes.LoadNodes()),
			"nodes":  nodes.LoadNodes(),
			"health": nodes.LoadHealth(),
		})
		return
	}

	if r.Method == http.MethodPost {
		var body struct {
			RawURI string `json:"raw_uri"`
			Name   string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if body.RawURI == "" {
			respondJSON(w, http.StatusBadRequest, map[string]string{"error": "missing raw_uri"})
			return
		}
		n := nodes.Node{
			Type:            "socks5",
			Name:            body.Name,
			RawURI:          body.RawURI,
			Enabled:         true,
			UsableAsForward: true,
			Source:          "manual",
		}
		merged, added, updated := nodes.MergeNodes([]nodes.Node{n}, "manual")
		respondJSON(w, http.StatusOK, map[string]any{"status": "ok", "added": added, "updated": updated, "node": n, "nodes": merged})
		return
	}
	s.adminMethodNotAllowed(w, r)
}

func (s *Server) adminImportNodes(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	var body struct {
		Text       string `json:"text"`
		SourceName string `json:"source_name"`
		Replace    bool   `json:"replace"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	lines := strings.Split(body.Text, "\n")
	imported := []nodes.Node{}
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		imported = append(imported, nodes.Node{
			Type:            "socks5",
			Name:            l,
			RawURI:          l,
			Enabled:         true,
			UsableAsForward: true,
			Source:          "import",
		})
	}

	if body.Replace {
		_ = nodes.SaveNodes(imported, "import")
	} else {
		_, _, _ = nodes.MergeNodes(imported, "import")
	}

	respondJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"total":        len(imported),
		"added":        len(imported),
		"updated":      0,
		"usable_count": len(imported),
		"nodes":        nodes.LoadNodes(),
	})
}

func (s *Server) adminNodesEnabled(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	var body struct {
		RawURIs []string `json:"raw_uris"`
		Enabled bool     `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	matched, updated := nodes.BatchUpdateNodesDisabled(body.RawURIs, !body.Enabled)

	respondJSON(w, http.StatusOK, map[string]any{
		"status":        "ok",
		"matched":       matched,
		"updated":       updated,
		"requested":     len(body.RawURIs),
		"enabled":       body.Enabled,
		"enabled_count": len(nodes.LoadEnabledNodes()),
		"total":         len(nodes.LoadNodes()),
	})
}

func (s *Server) adminNodesDelete(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	var body struct {
		RawURIs     []string `json:"raw_uris"`
		ReturnNodes bool     `json:"return_nodes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		respondJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	deleted := nodes.BatchDeleteNodes(body.RawURIs)
	for _, u := range body.RawURIs {
		transport.RemoveProxy(u)
	}

	res := map[string]any{"status": "ok", "deleted": deleted}
	if body.ReturnNodes {
		res["nodes"] = nodes.LoadNodes()
	}
	respondJSON(w, http.StatusOK, res)
}

func (s *Server) adminNodesAll(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodDelete {
		s.adminMethodNotAllowed(w, r)
		return
	}

	n := len(nodes.LoadNodes())
	_ = nodes.SaveNodes([]nodes.Node{}, "clear")
	transport.StopAllProxies()

	respondJSON(w, http.StatusOK, map[string]any{"status": "ok", "deleted": n, "nodes": []any{}})
}

func (s *Server) adminStopForward(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		s.adminMethodNotAllowed(w, r)
		return
	}

	all := nodes.LoadNodes()
	for i := range all {
		all[i].Enabled = false
	}
	_ = nodes.SaveNodes(all, "stop-forward")
	transport.StopAllProxies()

	respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) adminForwardStatus(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	respondJSON(w, http.StatusOK, map[string]any{
		"enabled_node_count": len(nodes.LoadEnabledNodes()),
		"binary_available":   true,
	})
}

func (s *Server) adminGetStats(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	respondJSON(w, http.StatusOK, metrics.Snapshot_())
}

func (s *Server) adminGetExtendedMetrics(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	respondJSON(w, http.StatusOK, metrics.ExtendedSnapshot_())
}

func (s *Server) adminResetStats(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	metrics.ResetLocked()
	respondJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) adminMethodNotAllowed(w http.ResponseWriter, r *http.Request) {
	respondJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method Not Allowed"})
}

// ==== Middlewares ====

func (s *Server) withAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(wType(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/" || path == "/health" || path == "/v1/models" || path == "/v1beta/models" || strings.HasPrefix(path, "/admin") || strings.HasPrefix(path, "/api/admin/") {
			next.ServeHTTP(w, r)
			return
		}

		key := ""
		auth := r.Header.Get("Authorization")
		if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			key = strings.TrimSpace(auth[7:])
		}
		if key == "" {
			key = r.Header.Get("x-goog-api-key")
		}
		if key == "" {
			key = r.URL.Query().Get("key")
		}

		if key == "" {
			respondJSON(w, http.StatusUnauthorized, map[string]any{
				"error": map[string]any{
					"code":    401,
					"message": "Method doesn't allow unregistered callers (callers without established identity). Please use API Key or other form of API consumer identity to call this API.",
					"status":  "UNAUTHENTICATED",
				},
			})
			return
		}

			if !s.ValidateKey(key) && !s.checkAdminToken(r) {
				respondJSON(w, http.StatusBadRequest, map[string]any{
					"error": map[string]any{
						"code":    400,
						"message": "API key not valid. Please pass a valid API key.",
						"status":  "INVALID_ARGUMENT",
					},
				})
				return
			}

		next.ServeHTTP(w, r)
	}))
}

type wType func(w http.ResponseWriter, r *http.Request)

func (f wType) ServeHTTP(w http.ResponseWriter, r *http.Request) { f(w, r) }

func (s *Server) withMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withBodyLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 20*1024*1024)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS, HEAD")
		w.Header().Set("Access-Control-Allow-Headers", "*")
		w.Header().Set("Access-Control-Expose-Headers", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withRecover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if r := recover(); r != nil {
			respondJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "Internal Server Error",
			})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func respondJSON(w http.ResponseWriter, status int, val any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	b, _ := jsonx.MarshalCompact(val)
	_, _ = w.Write(b)
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}

func randHex(n int) string {
	const hex = "0123456789abcdef"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t := time.Now().UnixNano()
		for i := range b {
			t = t*6364136223846793005 + 1442695040888963407
			b[i] = hex[uint64(t>>33)%uint64(len(hex))]
		}
		return string(b)
	}
	for i, v := range b {
		b[i] = hex[int(v)%len(hex)]
	}
	return string(b)
}

// adminPrewarmStats exposes per-relay prewarm pool telemetry for the
// dashboard: pull/hit/miss counts, invalid-token rejections, mint errors,
// and current warm depth per racing candidate.
func (s *Server) adminPrewarmStats(w http.ResponseWriter, r *http.Request) {
	if !s.checkAdminToken(r) {
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodGet {
		s.adminMethodNotAllowed(w, r)
		return
	}
	respondJSON(w, http.StatusOK, map[string]any{
		"relays": vertex.PrewarmSnapshot(),
	})
}
