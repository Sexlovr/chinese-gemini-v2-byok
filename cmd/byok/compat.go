// compat.go — native Anthropic Messages + OpenAI Responses API surfaces for
// the BYOK gateway. Both translate their wire format into the same oaiReq /
// buildGemBody pipeline as /v1/chat/completions and re-emit the upstream
// Gemini SSE in their native shape, so suffixes, per-model thinking
// clamping, safety-OFF injection, BYOK keys and retries behave identically.
//
//	POST /v1/messages            Anthropic Messages (stream + non-stream)
//	POST /v1/messages/count_tokens  Anthropic count_tokens (char/4 approx)
//	POST /v1/responses           OpenAI Responses (stream + non-stream)
//
// Statefulness: store / previous_response_id / continuation state are NOT
// persisted — each call is a fresh upstream session (same as the OpenAI
// route). Clients must send the full conversation each turn.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// ---------------------------------------------------------------------------
// shared bits
// ---------------------------------------------------------------------------

// readJSONBody decodes a JSON request body with the same size cap as the
// OpenAI route.
func readJSONBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 32<<20)).Decode(v); err != nil {
		openaiError(w, 400, "bad request body: "+err.Error())
		return false
	}
	return true
}

// resolveCompatModel validates the requested model (suffix-aware) and
// returns the base id. Mirrors chatHandler's 400 contract.
func resolveCompatModel(w http.ResponseWriter, model string) (base string, ok bool) {
	base, _, _ = parseModel(model)
	if !validModel(base) {
		openaiError(w, 400, fmt.Sprintf("unknown model %q (see /v1/models)", base))
		return "", false
	}
	return base, true
}

// ---------------------------------------------------------------------------
// Anthropic Messages — request translation
// ---------------------------------------------------------------------------

type antThinking struct {
	Type         string `json:"type"`
	BudgetTokens int    `json:"budget_tokens"`
}

type antTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type antReq struct {
	Model         string          `json:"model"`
	Messages      []antMessage    `json:"messages"`
	System        json.RawMessage `json:"system"`
	MaxTokens     *int            `json:"max_tokens"`
	Temperature   *float64        `json:"temperature"`
	TopP          *float64        `json:"top_p"`
	TopK          *int            `json:"top_k"`
	StopSequences []string        `json:"stop_sequences"`
	Stream        bool            `json:"stream"`
	Thinking      *antThinking    `json:"thinking"`
	Tools         []antTool       `json:"tools"`
}

type antMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"` // string OR block array
}

// antToOAI converts an Anthropic Messages request into the internal oaiReq.
// Content blocks map onto the OpenAI shapes parseParts understands:
// text→text, image→image_url (data: URL), tool_use→tool_calls,
// tool_result→role:"tool".
func antToOAI(req *antReq) (*oaiReq, error) {
	out := &oaiReq{Model: req.Model, Stream: req.Stream}
	if sys := antSystemText(req.System); sys != "" {
		out.Messages = append(out.Messages, oaiMessage{Role: "system", Content: json.RawMessage(mustJSON(sys))})
	}
	for i := range req.Messages {
		m := &req.Messages[i]
		// Fast path: plain string content.
		var s string
		if json.Unmarshal(m.Content, &s) == nil {
			role := m.Role
			if role != "assistant" {
				role = "user"
			}
			out.Messages = append(out.Messages, oaiMessage{Role: role, Content: json.RawMessage(mustJSON(s))})
			continue
		}
		var blocks []map[string]any
		if err := json.Unmarshal(m.Content, &blocks); err != nil {
			return nil, fmt.Errorf("unparseable message content at index %d", i)
		}
		var contentParts []any
		var toolCalls []any
		for _, b := range blocks {
			switch t, _ := b["type"].(string); t {
			case "", "text":
				ts, _ := b["text"].(string)
				contentParts = append(contentParts, map[string]any{"type": "text", "text": ts})
			case "image":
				src, _ := b["source"].(map[string]any)
				if src == nil {
					continue
				}
				st, _ := src["type"].(string)
				switch st {
				case "base64":
					mt, _ := src["media_type"].(string)
					data, _ := src["data"].(string)
					contentParts = append(contentParts, map[string]any{"type": "image_url",
						"image_url": map[string]any{"url": "data:" + mt + ";base64," + data}})
				case "url":
					u, _ := src["url"].(string)
					contentParts = append(contentParts, map[string]any{"type": "image_url",
						"image_url": map[string]any{"url": u}})
				}
			case "tool_use":
				id, _ := b["id"].(string)
				name, _ := b["name"].(string)
				args, _ := json.Marshal(b["input"])
				if m.Role != "assistant" {
					// Anthropic tool_use only arrives on assistant turns; treat
					// anything else as text so history still reaches the model.
					contentParts = append(contentParts, map[string]any{"type": "text", "text": b2s(args)})
					continue
				}
				toolCalls = append(toolCalls, map[string]any{
					"id": id, "type": "function",
					"function": map[string]any{"name": name, "arguments": b2s(args)},
				})
			case "tool_result":
				// The paired tool response — content may be string or blocks.
				tuid, _ := b["tool_use_id"].(string)
				out.Messages = append(out.Messages, oaiMessage{Role: "tool", ToolCallID: tuid,
					Content: json.RawMessage(mustJSON(antResultText(b["content"])))})
			default:
				// Unknown block types (document citations, etc.) — stringify.
				contentParts = append(contentParts, map[string]any{"type": "text", "text": b2s(mustJSON(b))})
			}
		}
		msg := oaiMessage{Role: m.Role}
		if m.Role == "assistant" {
			if len(contentParts) > 0 {
				msg.Content = json.RawMessage(mustJSON(contentParts))
			}
			if len(toolCalls) > 0 {
				msg.ToolCalls = decodeToolCalls(toolCalls)
			}
		} else {
			msg.Role = "user"
			if len(contentParts) > 0 {
				msg.Content = json.RawMessage(mustJSON(contentParts))
			}
		}
		if len(msg.Content) > 0 || len(msg.ToolCalls) > 0 {
			out.Messages = append(out.Messages, msg)
		}
	}
	out.MaxTokens = req.MaxTokens
	out.Temperature = req.Temperature
	out.TopP = req.TopP
	if req.TopK != nil {
		k := float64(*req.TopK)
		out.TopK = &k
	}
	if len(req.StopSequences) > 0 {
		out.Stop = json.RawMessage(mustJSON(req.StopSequences))
	}
	// thinking {enabled, budget_tokens} → reasoning_effort. Gemini 4 element
	// models reject thinkingBudget (400), so the budget becomes a LEVEL via
	// effortLevel + per-model clamping; 2.5 models still get a real budget.
	if req.Thinking != nil {
		switch req.Thinking.Type {
		case "disabled":
			out.ReasoningEffort = "off"
		case "enabled":
			switch b := req.Thinking.BudgetTokens; {
			case b <= 0:
				out.ReasoningEffort = "off"
			case b <= 2048:
				out.ReasoningEffort = "low"
			case b <= 8192:
				out.ReasoningEffort = "medium"
			default:
				out.ReasoningEffort = "high"
			}
		}
	}
	for _, t := range req.Tools {
		fn := map[string]any{"name": t.Name, "description": t.Description}
		if len(t.InputSchema) > 0 {
			fn["parameters"] = t.InputSchema
		}
		out.Tools = append(out.Tools, oaiTool{Type: "function", Function: jsonToToolFn(fn)})
	}
	return out, nil
}

func jsonToToolFn(fn map[string]any) (inner struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}) {
	inner.Name, _ = fn["name"].(string)
	inner.Description, _ = fn["description"].(string)
	if p, ok := fn["parameters"]; ok && p != nil {
		inner.Parameters = json.RawMessage(mustJSON(p))
	}
	return inner
}

func decodeToolCalls(raw []any) []oaiToolCall {
	var out []oaiToolCall
	for _, rc := range raw {
		m, ok := rc.(map[string]any)
		if !ok {
			continue
		}
		var tc oaiToolCall
		tc.ID, _ = m["id"].(string)
		tc.Type = "function"
		if fn, ok := m["function"].(map[string]any); ok {
			tc.Function.Name, _ = fn["name"].(string)
			tc.Function.Arguments, _ = fn["arguments"].(string)
		}
		out = append(out, tc)
	}
	return out
}

func antSystemText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var blocks []map[string]any
	if json.Unmarshal(raw, &blocks) != nil {
		return ""
	}
	var b strings.Builder
	for _, blk := range blocks {
		if t, _ := blk["type"].(string); t == "text" || t == "" {
			ts, _ := blk["text"].(string)
			b.WriteString(ts)
		}
	}
	return b.String()
}

func antResultText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var b strings.Builder
		for _, item := range c {
			if m, ok := item.(map[string]any); ok {
				if t, _ := m["type"].(string); t == "text" || t == "" {
					ts, _ := m["text"].(string)
					b.WriteString(ts)
				}
			}
		}
		return b.String()
	}
	return b2s(mustJSON(v))
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func b2s(b []byte) string { return string(b) }

// ---------------------------------------------------------------------------
// Anthropic Messages — handlers
// ---------------------------------------------------------------------------

func anthropicError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": typ, "message": msg},
	})
}

func anthropicStopReason(finish string, toolUse bool) string {
	if toolUse {
		return "tool_use"
	}
	switch finish {
	case "MAX_TOKENS":
		return "max_tokens"
	case "SAFETY", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "RECITATION":
		return "refusal"
	}
	return "end_turn"
}

func anthropicMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		anthropicError(w, 405, "invalid_request_error", "POST required")
		return
	}
	var req antReq
	if !readJSONBody(w, r, &req) {
		return
	}
	if req.Model == "" || len(req.Messages) == 0 {
		anthropicError(w, 400, "invalid_request_error", "model and messages are required")
		return
	}
	base, ok := resolveCompatModel(w, req.Model)
	if !ok {
		return
	}
	oai, err := antToOAI(&req)
	if err != nil {
		anthropicError(w, 400, "invalid_request_error", err.Error())
		return
	}
	body, err := buildGemBody(oai)
	if err != nil {
		anthropicError(w, 400, "invalid_request_error", err.Error())
		return
	}
	if cs, ok := body["contents"].([]any); !ok || len(cs) == 0 {
		anthropicError(w, 400, "invalid_request_error", "at least one user or assistant message is required")
		return
	}
	if req.Stream {
		anthropicStream(w, r, base, body, req.Model, r.Header.Get("X-Upstream-Key"), dpFrom(r))
		return
	}
	tr := traceStart("messages", base, false)
	defer tr.End("ok", "")
	res, err := postUpstream(base, "generateContent", body, false, r.Header.Get("X-Upstream-Key"), dpFrom(r))
	tr.Upstream(res, err)
	if err != nil {
		tr.End("network_error", err.Error())
		anthropicError(w, 502, "api_error", err.Error())
		return
	}
	if res.status != 200 {
		tr.End("upstream_error", string(res.body))
		anthropicError(w, res.status, "api_error", string(res.body))
		return
	}
	defer res.resp.Body.Close()
	raw, err := io.ReadAll(res.resp.Body)
	if err != nil {
		anthropicError(w, 502, "api_error", "upstream read error: "+err.Error())
		return
	}
	var gr gemResp
	if err := json.Unmarshal(raw, &gr); err != nil {
		anthropicError(w, 502, "api_error", "upstream parse error: "+err.Error())
		return
	}
	content, reasoning, finish, calls := extractAll(&gr)
	var blocks []any
	if reasoning != "" {
		blocks = append(blocks, map[string]any{"type": "thinking", "thinking": reasoning, "signature": ""})
	}
	if content != "" {
		blocks = append(blocks, map[string]any{"type": "text", "text": content})
	}
	for i, c := range calls {
		cid := c.ID
		if cid == "" {
			cid = fmt.Sprintf("toolu_%d_%d", time.Now().UnixNano(), i)
		}
		if c.Args == nil {
			c.Args = map[string]any{}
		}
		sigStoreSet(cid, c.Sig)
		blocks = append(blocks, map[string]any{"type": "tool_use", "id": cid, "name": c.Name, "input": c.Args})
	}
	if len(blocks) == 0 {
		blocks = append(blocks, map[string]any{"type": "text", "text": ""})
	}
	w.Header().Set("Content-Type", "application/json")
	tr.Chunk()
	json.NewEncoder(w).Encode(map[string]any{
		"id":            fmt.Sprintf("msg_byok_%d", time.Now().UnixNano()),
		"type":          "message",
		"role":          "assistant",
		"model":         req.Model,
		"content":       blocks,
		"stop_reason":   anthropicStopReason(finish, len(calls) > 0),
		"stop_sequence": nil,
		"usage": map[string]int{
			"input_tokens":  gr.UsageMetadata.PromptTokenCount,
			"output_tokens": gr.UsageMetadata.CandidatesTokenCount,
		},
	})
}

func anthropicStream(w http.ResponseWriter, r *http.Request, base string, body map[string]any, modelSent string, keyOverride string, dynPool *DynamicPool) {
	tr := traceStart("messages", base, true)
	defer tr.End("ok", "")
	res, err := postUpstream(base, "streamGenerateContent", body, true, keyOverride, dynPool)
	tr.Upstream(res, err)
	if err != nil {
		tr.End("network_error", err.Error())
		anthropicError(w, 502, "api_error", err.Error())
		return
	}
	if res.status != 200 {
		tr.End("upstream_error", string(res.body))
		anthropicError(w, res.status, "api_error", string(res.body))
		return
	}
	defer res.resp.Body.Close()
	sseHeaders(w)
	flusher, _ := w.(http.Flusher)

	msgID := fmt.Sprintf("msg_byok_%d", time.Now().UnixNano())
	emit := func(event string, data map[string]any) {
		tr.Chunk() // one relayed SSE event
		b, _ := json.Marshal(data)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	emit("message_start", map[string]any{"type": "message_start", "message": map[string]any{
		"id": msgID, "type": "message", "role": "assistant", "model": modelSent,
		"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
		"usage": map[string]int{"input_tokens": 0, "output_tokens": 0},
	}})
	emit("ping", map[string]any{"type": "ping"})

	nextIdx := 0
	thinkIdx, textIdx := -1, -1
	var finishUp string
	var usagePrompt, usageCompletion int
	var toolCalls []fnCall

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
		for _, c := range gr.Candidates {
			for _, p := range c.Content.Parts {
				if p.FunctionCall != nil {
					toolCalls = append(toolCalls, fnCall{Name: p.FunctionCall.Name, Args: p.FunctionCall.Args, ID: p.FunctionCall.ID, Sig: p.ThoughtSignature})
					continue
				}
				if p.Thought {
					if thinkIdx < 0 {
						thinkIdx = nextIdx
						nextIdx++
						emit("content_block_start", map[string]any{"type": "content_block_start", "index": thinkIdx,
							"content_block": map[string]any{"type": "thinking", "thinking": ""}})
					}
					emit("content_block_delta", map[string]any{"type": "content_block_delta", "index": thinkIdx,
						"delta": map[string]any{"type": "thinking_delta", "thinking": p.Text}})
				} else {
					if textIdx < 0 {
						textIdx = nextIdx
						nextIdx++
						emit("content_block_start", map[string]any{"type": "content_block_start", "index": textIdx,
							"content_block": map[string]any{"type": "text", "text": ""}})
					}
					emit("content_block_delta", map[string]any{"type": "content_block_delta", "index": textIdx,
						"delta": map[string]any{"type": "text_delta", "text": p.Text}})
				}
			}
			if c.FinishReason != "" && finishUp == "" {
				finishUp = c.FinishReason
			}
		}
		if gr.UsageMetadata.TotalTokenCount > 0 {
			usagePrompt = gr.UsageMetadata.PromptTokenCount
			usageCompletion = gr.UsageMetadata.CandidatesTokenCount
		}
	}
	if thinkIdx >= 0 {
		emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": thinkIdx})
	}
	if textIdx < 0 {
		// No text arrived — still open an (empty) text block so clients that
		// expect at least one assistant block stay happy.
		textIdx = nextIdx
		nextIdx++
		emit("content_block_start", map[string]any{"type": "content_block_start", "index": textIdx,
			"content_block": map[string]any{"type": "text", "text": ""}})
	}
	if textIdx >= 0 {
		emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": textIdx})
	}
	for _, c := range toolCalls {
		cid := c.ID
		if cid == "" {
			cid = fmt.Sprintf("toolu_%d", time.Now().UnixNano())
		}
		if c.Args == nil {
			c.Args = map[string]any{}
		}
		argsJSON, _ := json.Marshal(c.Args)
		sigStoreSet(cid, c.Sig)
		idx := nextIdx
		nextIdx++
		emit("content_block_start", map[string]any{"type": "content_block_start", "index": idx,
			"content_block": map[string]any{"type": "tool_use", "id": cid, "name": c.Name, "input": map[string]any{}}})
		emit("content_block_delta", map[string]any{"type": "content_block_delta", "index": idx,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": b2s(argsJSON)}})
		emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": idx})
	}
	emit("message_delta", map[string]any{
		"type":  "message_delta",
		"delta": map[string]any{"stop_reason": anthropicStopReason(finishUp, len(toolCalls) > 0), "stop_sequence": nil},
		"usage": map[string]int{"input_tokens": usagePrompt, "output_tokens": usageCompletion},
	})
	emit("message_stop", map[string]any{"type": "message_stop"})
}

// anthropicCountTokens answers /v1/messages/count_tokens with a char/4
// approximation — enough for clients that just want to stay under a context
// ceiling. (A real count would need an upstream countTokens round-trip.)
func anthropicCountTokens(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		anthropicError(w, 405, "invalid_request_error", "POST required")
		return
	}
	var req antReq
	if !readJSONBody(w, r, &req) {
		return
	}
	total := len(antSystemText(req.System))
	for i := range req.Messages {
		var s string
		if json.Unmarshal(req.Messages[i].Content, &s) == nil {
			total += len(s)
			continue
		}
		total += len(req.Messages[i].Content) // raw block JSON as a rough proxy
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"input_tokens": total / 4})
}

// ---------------------------------------------------------------------------
// OpenAI Responses — request translation
// ---------------------------------------------------------------------------

type respReq struct {
	Model           string          `json:"model"`
	Input           json.RawMessage `json:"input"` // string OR item array
	Instructions    string          `json:"instructions"`
	MaxOutputTokens *int            `json:"max_output_tokens"`
	Temperature     *float64        `json:"temperature"`
	TopP            *float64        `json:"top_p"`
	Stream          bool            `json:"stream"`
	Reasoning       *struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
	Tools      json.RawMessage `json:"tools"`
	ToolChoice any             `json:"tool_choice"`
	// store / previous_response_id / metadata: stateless gateway — ignored.
}

// respToOAI converts a Responses request into the internal oaiReq. The
// item-array input shapes map onto chat messages: message items become
// user/assistant/system turns, function_call → assistant tool_calls,
// function_call_output → role:"tool"; reasoning items are skipped.
func respToOAI(req *respReq) (*oaiReq, error) {
	out := &oaiReq{Model: req.Model, Stream: req.Stream, Temperature: req.Temperature, TopP: req.TopP, MaxTokens: req.MaxOutputTokens}
	if req.Instructions != "" {
		out.Messages = append(out.Messages, oaiMessage{Role: "system", Content: json.RawMessage(mustJSON(req.Instructions))})
	}
	if len(req.Input) > 0 {
		var s string
		if json.Unmarshal(req.Input, &s) == nil && s != "" {
			out.Messages = append(out.Messages, oaiMessage{Role: "user", Content: json.RawMessage(mustJSON(s))})
		} else {
			var items []map[string]any
			if err := json.Unmarshal(req.Input, &items); err != nil {
				return nil, fmt.Errorf("input must be a string or an array of items")
			}
			for _, it := range items {
				switch t, _ := it["type"].(string); t {
				case "message", "":
					role, _ := it["role"].(string)
					content := respItemText(it["content"])
					if content == "" {
						continue
					}
					if role != "assistant" && role != "user" && role != "system" && role != "developer" {
						role = "user"
					}
					out.Messages = append(out.Messages, oaiMessage{Role: role, Content: json.RawMessage(mustJSON(content))})
				case "function_call":
					cid, _ := it["call_id"].(string)
					name, _ := it["name"].(string)
					args, _ := it["arguments"].(string)
					if args == "" {
						args = "{}"
					}
					tc := oaiToolCall{ID: cid, Type: "function"}
					tc.Function.Name = name
					tc.Function.Arguments = args
					out.Messages = append(out.Messages, oaiMessage{Role: "assistant", ToolCalls: []oaiToolCall{tc}})
				case "function_call_output":
					cid, _ := it["call_id"].(string)
					out.Messages = append(out.Messages, oaiMessage{Role: "tool", ToolCallID: cid,
						Content: json.RawMessage(mustJSON(respItemText(it["output"])))})
				case "reasoning":
					// client-side reasoning echo — nothing to replay upstream
				default:
					// Unknown item shapes (local_shell_call etc.) → stringify.
					out.Messages = append(out.Messages, oaiMessage{Role: "user",
						Content: json.RawMessage(mustJSON(b2s(mustJSON(it))))})
				}
			}
		}
	}
	if req.Reasoning != nil && req.Reasoning.Effort != "" {
		out.ReasoningEffort = req.Reasoning.Effort
	}
	// Responses tools are FLATTENED ({type:"function", name, parameters})
	// while chat tools nest them under "function" — normalize.
	if len(req.Tools) > 0 {
		var flat []map[string]any
		if json.Unmarshal(req.Tools, &flat) == nil {
			for _, t := range flat {
				if tt, _ := t["type"].(string); tt != "function" && tt != "" {
					continue // web_search etc. not supported — skip silently
				}
				fn := map[string]any{}
				if name, ok := t["name"]; ok {
					fn["name"] = name
				}
				if desc, ok := t["description"]; ok {
					fn["description"] = desc
				}
				if p, ok := t["parameters"]; ok && p != nil {
					fn["parameters"] = p
				}
				out.Tools = append(out.Tools, oaiTool{Type: "function", Function: jsonToToolFn(fn)})
			}
		}
	}
	if req.ToolChoice != nil {
		out.ToolChoice = req.ToolChoice // chat + Responses share the shape(s)
	}
	return out, nil
}

// respItemText extracts the joined text of a Responses item content value:
// a plain string, or [{type:"input_text"|"output_text", text}] / [{type:
// "input_image", image_url}] blocks.
func respItemText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var b strings.Builder
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			switch t, _ := m["type"].(string); t {
			case "input_text", "output_text", "summary_text", "":
				ts, _ := m["text"].(string)
				b.WriteString(ts)
			}
		}
		return b.String()
	}
	return ""
}

// ---------------------------------------------------------------------------
// OpenAI Responses — handlers
// ---------------------------------------------------------------------------

func openaiResponses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		openaiError(w, 405, "POST required")
		return
	}
	var req respReq
	if !readJSONBody(w, r, &req) {
		return
	}
	if req.Model == "" {
		openaiError(w, 400, "model is required")
		return
	}
	base, ok := resolveCompatModel(w, req.Model)
	if !ok {
		return
	}
	oai, err := respToOAI(&req)
	if err != nil {
		openaiError(w, 400, err.Error())
		return
	}
	body, err := buildGemBody(oai)
	if err != nil {
		openaiError(w, 400, err.Error())
		return
	}
	if cs, ok := body["contents"].([]any); !ok || len(cs) == 0 {
		openaiError(w, 400, "at least one input message is required")
		return
	}
	if req.Stream {
		responsesStream(w, r, base, body, req.Model, r.Header.Get("X-Upstream-Key"), dpFrom(r))
		return
	}
	tr := traceStart("responses", base, false)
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
	resp := buildResponseObject(req.Model, content, reasoning, finish, calls,
		gr.UsageMetadata.PromptTokenCount, gr.UsageMetadata.CandidatesTokenCount, gr.UsageMetadata.TotalTokenCount)
	w.Header().Set("Content-Type", "application/json")
	tr.Chunk()
	json.NewEncoder(w).Encode(resp)
}

// buildResponseObject assembles the (non-stream) Responses API payload.
func buildResponseObject(model, content, reasoning, finish string, calls []fnCall, prompt, completion, total int) map[string]any {
	respID := fmt.Sprintf("resp_byok_%d", time.Now().UnixNano())
	msgID := fmt.Sprintf("msg_byok_%d", time.Now().UnixNano())
	status := "completed"
	var incomplete any
	if finish == "MAX_TOKENS" {
		status = "incomplete"
		incomplete = map[string]any{"reason": "max_output_tokens"}
	}
	var output []any
	if reasoning != "" {
		output = append(output, map[string]any{
			"type": "reasoning", "id": "rs_" + msgID[4:], "summary": []any{
				map[string]any{"type": "summary_text", "text": reasoning},
			},
		})
	}
	msgItem := map[string]any{
		"type": "message", "id": msgID, "status": "completed", "role": "assistant",
		"content": []any{map[string]any{"type": "output_text", "text": content, "annotations": []any{}}},
	}
	output = append(output, msgItem)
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
		output = append(output, map[string]any{
			"type": "function_call", "id": "fc_" + cid, "call_id": cid,
			"name": c.Name, "arguments": b2s(argsJSON), "status": "completed",
		})
	}
	return map[string]any{
		"id": respID, "object": "response", "created_at": time.Now().Unix(),
		"status": status, "incomplete_details": incomplete, "model": model,
		"output": output, "output_text": content,
		"usage": map[string]any{
			"input_tokens": prompt, "output_tokens": completion, "total_tokens": total,
		},
		"error": nil,
	}
}

func responsesStream(w http.ResponseWriter, r *http.Request, base string, body map[string]any, modelSent string, keyOverride string, dynPool *DynamicPool) {
	tr := traceStart("responses", base, true)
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

	respID := fmt.Sprintf("resp_byok_%d", time.Now().UnixNano())
	msgID := fmt.Sprintf("msg_byok_%d", time.Now().UnixNano())
	rsID := "rs" + msgID[3:]

	emit := func(event string, data map[string]any) {
		tr.Chunk() // one relayed SSE event
		b, _ := json.Marshal(data)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		if flusher != nil {
			flusher.Flush()
		}
	}
	inProgress := map[string]any{"id": respID, "object": "response", "created_at": time.Now().Unix(),
		"status": "in_progress", "model": modelSent, "output": []any{}}
	emit("response.created", map[string]any{"type": "response.created", "response": inProgress})

	var reasoningBuf, textBuf strings.Builder
	reasoningOpen, textOpen := false, false
	reasoningOutIdx, msgOutIdx := -1, -1
	nextOut := 0
	var finishUp string
	var usagePrompt, usageCompletion, usageTotal int
	var toolCalls []fnCall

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
		for _, c := range gr.Candidates {
			for _, p := range c.Content.Parts {
				if p.FunctionCall != nil {
					toolCalls = append(toolCalls, fnCall{Name: p.FunctionCall.Name, Args: p.FunctionCall.Args, ID: p.FunctionCall.ID, Sig: p.ThoughtSignature})
					continue
				}
				if p.Thought {
					if !reasoningOpen {
						reasoningOutIdx = nextOut
						nextOut++
						reasoningOpen = true
						emit("response.output_item.added", map[string]any{"type": "response.output_item.added",
							"output_index": reasoningOutIdx, "item": map[string]any{"type": "reasoning", "id": rsID, "summary": []any{}}})
						emit("response.reasoning_summary_part.added", map[string]any{"type": "response.reasoning_summary_part.added",
							"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0,
							"part": map[string]any{"type": "summary_text", "text": ""}})
					}
					emit("response.reasoning_summary_text.delta", map[string]any{"type": "response.reasoning_summary_text.delta",
						"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0, "delta": p.Text})
					reasoningBuf.WriteString(p.Text)
				} else {
					if reasoningOpen && !textOpen {
						// Close the reasoning item before the message starts.
						emit("response.reasoning_summary_text.done", map[string]any{"type": "response.reasoning_summary_text.done",
							"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0, "text": reasoningBuf.String()})
						emit("response.reasoning_summary_part.done", map[string]any{"type": "response.reasoning_summary_part.done",
							"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0,
							"part": map[string]any{"type": "summary_text", "text": reasoningBuf.String()}})
						emit("response.output_item.done", map[string]any{"type": "response.output_item.done",
							"output_index": reasoningOutIdx, "item": map[string]any{"type": "reasoning", "id": rsID,
								"summary": []any{map[string]any{"type": "summary_text", "text": reasoningBuf.String()}}}})
					}
					if !textOpen {
						msgOutIdx = nextOut
						nextOut++
						textOpen = true
						emit("response.output_item.added", map[string]any{"type": "response.output_item.added",
							"output_index": msgOutIdx, "item": map[string]any{"type": "message", "id": msgID,
								"status": "in_progress", "role": "assistant", "content": []any{}}})
						emit("response.content_part.added", map[string]any{"type": "response.content_part.added",
							"item_id": msgID, "output_index": msgOutIdx, "content_index": 0,
							"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}}})
					}
					emit("response.output_text.delta", map[string]any{"type": "response.output_text.delta",
						"item_id": msgID, "output_index": msgOutIdx, "content_index": 0, "delta": p.Text})
					textBuf.WriteString(p.Text)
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
	if !textOpen && reasoningOpen {
		// Stream ended during reasoning — close the reasoning item.
		emit("response.reasoning_summary_text.done", map[string]any{"type": "response.reasoning_summary_text.done",
			"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0, "text": reasoningBuf.String()})
		emit("response.reasoning_summary_part.done", map[string]any{"type": "response.reasoning_summary_part.done",
			"item_id": rsID, "output_index": reasoningOutIdx, "summary_index": 0,
			"part": map[string]any{"type": "summary_text", "text": reasoningBuf.String()}})
		emit("response.output_item.done", map[string]any{"type": "response.output_item.done",
			"output_index": reasoningOutIdx, "item": map[string]any{"type": "reasoning", "id": rsID,
				"summary": []any{map[string]any{"type": "summary_text", "text": reasoningBuf.String()}}}})
	}
	if !textOpen {
		msgOutIdx = nextOut
		nextOut++
		emit("response.output_item.added", map[string]any{"type": "response.output_item.added",
			"output_index": msgOutIdx, "item": map[string]any{"type": "message", "id": msgID,
				"status": "in_progress", "role": "assistant", "content": []any{}}})
		emit("response.content_part.added", map[string]any{"type": "response.content_part.added",
			"item_id": msgID, "output_index": msgOutIdx, "content_index": 0,
			"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}}})
	}
	emit("response.output_text.done", map[string]any{"type": "response.output_text.done",
		"item_id": msgID, "output_index": msgOutIdx, "content_index": 0, "text": textBuf.String()})
	emit("response.content_part.done", map[string]any{"type": "response.content_part.done",
		"item_id": msgID, "output_index": msgOutIdx, "content_index": 0,
		"part": map[string]any{"type": "output_text", "text": textBuf.String(), "annotations": []any{}}})
	emit("response.output_item.done", map[string]any{"type": "response.output_item.done",
		"output_index": msgOutIdx, "item": map[string]any{"type": "message", "id": msgID, "status": "completed",
			"role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": textBuf.String(), "annotations": []any{}}}}})
	for _, c := range toolCalls {
		cid := c.ID
		if cid == "" {
			cid = fmt.Sprintf("call_%d", time.Now().UnixNano())
		}
		if c.Args == nil {
			c.Args = map[string]any{}
		}
		argsJSON, _ := json.Marshal(c.Args)
		sigStoreSet(cid, c.Sig)
		idx := nextOut
		nextOut++
		item := map[string]any{"type": "function_call", "id": "fc_" + cid, "call_id": cid,
			"name": c.Name, "arguments": b2s(argsJSON), "status": "completed"}
		emit("response.output_item.added", map[string]any{"type": "response.output_item.added", "output_index": idx, "item": item})
		emit("response.output_item.done", map[string]any{"type": "response.output_item.done", "output_index": idx, "item": item})
	}
	// Terminal event carries the fully-assembled response.
	fin := buildResponseObject(modelSent, textBuf.String(), reasoningBuf.String(), finishUp, toolCalls, usagePrompt, usageCompletion, usageTotal)
	fin["id"] = respID
	fin["created_at"] = inProgress["created_at"]
	emit("response.completed", map[string]any{"type": "response.completed", "response": fin})
}
