package main

// Last-request tracing: a bounded in-memory ring of the most recent client
// requests, surfaced at GET /health ("last_requests") — what ACTUALLY
// happened: how many SSE chunks reached the client, what the upstream said
// (status + error snippet), which key and egress served it (vr:ABCD /
// ai:WXYZ, direct / tor-front / socks-tor), or whether it hung (in-flight
// with no first byte / no chunk progress — detected at view time, no timers).
//
// Keys are ALWAYS displayed as provider + last 4 chars — never a prefix
// that could leak key material.

import (
	"sync"
	"time"
)

const traceRingCap = 50

type reqTrace struct {
	ID      int64
	TS      time.Time
	Surface string // chat / messages / responses / gemini / fakestream
	Model   string
	Stream  bool

	Key      string // "vr:ABCD" / "ai:WXYZ" ("" while no upstream attempt yet)
	Via      string // direct / tor:host#i / socks-tor
	Attempts int
	Status   int // final upstream status (0 = never reached upstream)

	Chunks    int       // SSE events relayed to the client (non-stream: 1)
	LastChunk time.Time // last client-visible progress

	Ended   bool
	EndAt   time.Time
	Outcome string // ok / upstream_error / network_error / hung-* (view-time)
	Error   string
}

type traceRing struct {
	mu     sync.Mutex
	traces []*reqTrace // index 0 = newest
	nextID int64
}

var tracer = &traceRing{}

// traceStart opens a trace for one client request and puts it in the ring.
func traceStart(surface, model string, stream bool) *reqTrace {
	t := &reqTrace{Surface: surface, Model: model, Stream: stream, TS: time.Now()}
	tracer.mu.Lock()
	tracer.nextID++
	t.ID = tracer.nextID
	tracer.traces = append([]*reqTrace{t}, tracer.traces...)
	if len(tracer.traces) > traceRingCap {
		tracer.traces = tracer.traces[:traceRingCap]
	}
	tracer.mu.Unlock()
	return t
}

// Upstream records the upstream exchange result (res labels from postUpstream
// / doUpstream). A returned error finalizes the trace as network_error.
func (t *reqTrace) Upstream(res *upResult, err error) {
	if t == nil {
		return
	}
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	if err != nil {
		t.Ended = true
		t.EndAt = time.Now()
		t.Outcome = "network_error"
		t.Error = truncateStr(err.Error(), 200)
		return
	}
	if res != nil {
		t.Key = res.keyLabel
		t.Via = res.via
		t.Attempts = res.attempts
		t.Status = res.status
	}
}

// Chunk counts one client-visible unit of progress (one SSE event, or the
// single non-stream response body).
func (t *reqTrace) Chunk() {
	if t == nil {
		return
	}
	tracer.mu.Lock()
	t.Chunks++
	t.LastChunk = time.Now()
	tracer.mu.Unlock()
}

// End finalizes the trace (idempotent — first outcome wins).
func (t *reqTrace) End(outcome, errMsg string) {
	if t == nil {
		return
	}
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	if t.Ended {
		return
	}
	t.Ended = true
	t.EndAt = time.Now()
	t.Outcome = outcome
	if errMsg != "" {
		t.Error = truncateStr(errMsg, 200)
	}
}

// traceViews renders the ring for /health, newest first. In-flight requests
// get view-time diagnostics: no first byte for 120s = hung, no chunk progress
// for 120s mid-stream = stalled.
func traceViews() []map[string]any {
	now := time.Now()
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	out := make([]map[string]any, 0, len(tracer.traces))
	for _, t := range tracer.traces {
		outcome := t.Outcome
		if !t.Ended {
			switch {
			case t.Chunks == 0 && now.Sub(t.TS) > 120*time.Second:
				outcome = "hung-no-first-byte"
			case t.Chunks > 0 && now.Sub(t.LastChunk) > 120*time.Second:
				outcome = "stalled-mid-stream"
			default:
				outcome = "in-flight"
			}
		}
		e := map[string]any{
			"id": t.ID, "ts": t.TS.Format(time.RFC3339), "surface": t.Surface,
			"model": t.Model, "stream": t.Stream,
			"key": t.Key, "via": t.Via, "attempts": t.Attempts, "status": t.Status,
			"chunks": t.Chunks, "outcome": outcome,
		}
		if t.Ended {
			e["durationMs"] = t.EndAt.Sub(t.TS).Milliseconds()
		} else {
			e["durationMs"] = now.Sub(t.TS).Milliseconds()
		}
		if t.Error != "" {
			e["error"] = t.Error
		}
		out = append(out, e)
	}
	return out
}
