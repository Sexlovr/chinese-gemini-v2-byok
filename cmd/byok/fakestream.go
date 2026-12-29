package main

// Fakestream: accept a NON-stream upstream response, then stream it to the
// client on a schedule. Suffix syntax (user spec 2026-09-05):
//
//	modelid-high-search-fakestream-10sec-ll
//
//   -fakestream-<N>sec-<mode>  where mode is:
//     ll = letter by letter
//     ww = word by word
//     ss = sentence by sentence
// N (1-300) is the TOTAL pacing duration: the interval between chunks is
// chosen so the full content plays out over ~N seconds. When req.stream is
// true the client receives a normal OpenAI SSE chunk stream; when false, the
// response is the plain non-stream JSON (fakestream is a streaming-mode
// feature only — the pacing suffix is always stripped from the model id).

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var fakestreamRe = regexp.MustCompile(`-fakestream-(\d{1,3})sec-(ll|ww|ss)\b`)

// fakestreamSpec describes a parsed -fakestream-<N>sec-<mode> suffix.
type fakestreamSpec struct {
	seconds int    // total playback duration
	mode    string // "ll" | "ww" | "ss"
}

// stripFakestream removes the fakestream suffix from a model id, returning
// the cleaned id (callers parse the spec via parseFakestream on the ORIGINAL).
func stripFakestream(m string) string {
	return fakestreamRe.ReplaceAllString(m, "")
}

// parseFakestream extracts the spec from the original model id.
func parseFakestream(full string) (fakestreamSpec, bool) {
	m := fakestreamRe.FindStringSubmatch(full)
	if m == nil {
		return fakestreamSpec{}, false
	}
	n, _ := strconv.Atoi(m[1])
	if n < 1 {
		n = 1
	}
	if n > 300 {
		n = 300
	}
	return fakestreamSpec{seconds: n, mode: m[2]}, true
}

// splitForMode chops text into emitted units for the pacing mode.
func splitForMode(text, mode string) []string {
	switch mode {
	case "ww":
		// words, keeping the whitespace attached so reassembly is lossless
		var out []string
		for _, w := range strings.SplitAfter(text, " ") {
			if w != "" {
				out = append(out, w)
			}
		}
		return out
	case "ss":
		// sentence-ish segments: split after terminal punctuation or newline.
		// (Decimals like 3.5 split too — inherent to the simple heuristic, and
		// cosmetic in a paced replay; smart sentence detection isn't worth it.)
		var out []string
		cur := strings.Builder{}
		flush := func() {
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
			}
		}
		for _, r := range text {
			cur.WriteRune(r)
			if r == '.' || r == '!' || r == '?' || r == '\n' {
				flush()
			}
		}
		flush()
		return out
	default: // "ll" — letter by letter
		rrs := []rune(text)
		out := make([]string, len(rrs))
		for i, r := range rrs {
				out[i] = string(r)
		}
		return out
	}
}

// fakeStreamOpenAI performs the non-stream upstream call, then replays the
// assembled content as an OpenAI SSE stream paced over spec.seconds.
func fakeStreamOpenAI(w http.ResponseWriter, r *http.Request, base string, body map[string]any, modelSent string, keyOverride string, dynPool *DynamicPool, spec fakestreamSpec) {
	tr := traceStart("fakestream", base, true)
	defer tr.End("ok", "")
	res, err := postUpstream(base, "generateContent", body, false, keyOverride, dynPool)
	tr.Upstream(res, err)
	if err != nil {
		openaiError(w, 502, err.Error())
		return
	}
	if res.status != 200 {
		openaiError(w, res.status, string(res.body))
		return
	}
	defer res.resp.Body.Close()
	raw, err := io.ReadAll(res.resp.Body)
	if err != nil {
		openaiError(w, 502, "upstream read error: "+err.Error())
		return
	}
	var gr gemResp
	if err := json.Unmarshal(raw, &gr); err != nil {
		openaiError(w, 502, "upstream parse error: "+err.Error())
		return
	}
	content, reasoning, finish, calls := extractAll(&gr)

	sseHeaders(w)
	flusher, _ := w.(http.Flusher)
	id := fmt.Sprintf("chatcmpl-byok-%d", time.Now().UnixNano())
	created := time.Now().Unix()

	emit := func(delta map[string]any, fin any) {
		b, _ := json.Marshal(map[string]any{
			"id": id, "object": "chat.completion.chunk", "created": created, "model": modelSent,
			"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": fin}},
		})
		fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	emit(map[string]any{"role": "assistant"}, nil)
	if reasoning != "" {
		emit(map[string]any{"reasoning_content": reasoning}, nil)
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
			tcs = append(tcs, map[string]any{"index": i, "id": cid, "type": "function", "function": map[string]any{"name": c.Name, "arguments": string(argsJSON)}, "thought_signature": c.Sig})
		}
		emit(map[string]any{"tool_calls": tcs}, nil)
		finish = "tool_calls"
	}

	units := splitForMode(content, spec.mode)
	if len(units) == 0 {
		units = []string{""}
	}
	// pace: total duration / unit count, clamped to a sane 15ms floor so a
	// huge response over few seconds does not spin the CPU.
	interval := time.Duration(spec.seconds) * time.Second / time.Duration(len(units))
	if interval < 15*time.Millisecond {
		interval = 15 * time.Millisecond
	}
	// Client-abort awareness: stop pacing when the client disconnects.
	ctx := r.Context()
	for _, u := range units {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
		emit(map[string]any{"content": u}, nil)
	}
	fin := mapFinish(finish)
	if len(calls) > 0 {
		fin = "tool_calls"
	}
	fmt.Fprintf(w, "data: %s\n\n", finalChunk(id, created, modelSent, fin, gr.UsageMetadata.PromptTokenCount, gr.UsageMetadata.CandidatesTokenCount, gr.UsageMetadata.TotalTokenCount))
	if flusher != nil {
		flusher.Flush()
	}
	fmt.Fprint(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}
