// Package metrics tracks request counters, token usage, model usage breakdown,
// and recent error logs using a zero-latency asynchronous event channel.
// All events are dispatched via non-blocking sends (<1µs) so user API response
// latency is completely unaffected.
package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// ModelUsage stores aggregated statistics for a specific model ID.
type ModelUsage struct {
	Model            string `json:"model"`
	Requests         int64  `json:"requests"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	Errors           int64  `json:"errors"`
}

// ErrorLogEntry represents a recorded error log event in the ring buffer.
type ErrorLogEntry struct {
	Timestamp  time.Time `json:"timestamp"`
	Path       string    `json:"path"`
	Model      string    `json:"model"`
	StatusCode int       `json:"status_code"`
	Message    string    `json:"message"`
}

// Snapshot is a point-in-time read of global metrics.
type Snapshot struct {
	StartedAt         time.Time `json:"started_at"`
	UptimeSeconds     int64     `json:"uptime_seconds"`
	RequestsTotal     int64     `json:"requests_total"`
	RequestsStream    int64     `json:"requests_stream"`
	RequestsNonStream int64     `json:"requests_nonstream"`
	RequestsErrors    int64     `json:"requests_errors"`
	Requests429       int64     `json:"requests_429"`
	PromptTokens      int64     `json:"prompt_tokens"`
	CompletionTokens  int64     `json:"completion_tokens"`
	TotalTokens       int64     `json:"total_tokens"`
	ProxyRequests     int64     `json:"proxy_requests"`
}

// ExtendedSnapshot includes global metrics, model usage list, and error logs.
type ExtendedSnapshot struct {
	Snapshot
	ModelUsage []ModelUsage    `json:"model_usage"`
	ErrorLogs  []ErrorLogEntry `json:"error_logs"`
}

// MetricEventType identifies the type of event sent to the background channel.
type MetricEventType int

const (
	EventCall MetricEventType = iota
	EventError
	EventToken
	EventProxy
	Event429
)

// Event is pushed non-blockingly by API handlers.
type Event struct {
	Type             MetricEventType
	Model            string
	Path             string
	Stream           bool
	PromptTokens     int64
	CompletionTokens int64
	StatusCode       int
	ErrMessage       string
}

var (
	startTime        = time.Now()
	reqTotal         atomic.Int64
	reqStream        atomic.Int64
	reqNonStream     atomic.Int64
	reqErrors        atomic.Int64
	req429           atomic.Int64
	promptTokens     atomic.Int64
	completionTokens atomic.Int64
	proxyRequests    atomic.Int64

	// Asynchronous channel & background state
	eventCh = make(chan Event, 2048)

	mu         sync.RWMutex
	modelStats = make(map[string]*ModelUsage)
	errorLogs  = make([]ErrorLogEntry, 0, 100)
	maxLogs    = 100
)

func init() {
	go worker()
}

// worker consumes metric events from the non-blocking channel.
func worker() {
	for evt := range eventCh {
		processEvent(evt)
	}
}

func processEvent(evt Event) {
	switch evt.Type {
	case EventCall:
		reqTotal.Add(1)
		if evt.Stream {
			reqStream.Add(1)
		} else {
			reqNonStream.Add(1)
		}
		if evt.StatusCode >= 400 {
			reqErrors.Add(1)
		}

		if evt.Model != "" {
			mu.Lock()
			m, ok := modelStats[evt.Model]
			if !ok {
				m = &ModelUsage{Model: evt.Model}
				modelStats[evt.Model] = m
			}
			m.Requests++
			if evt.StatusCode >= 400 {
				m.Errors++
			}
			mu.Unlock()
		}

	case EventToken:
		if evt.PromptTokens > 0 {
			promptTokens.Add(evt.PromptTokens)
		}
		if evt.CompletionTokens > 0 {
			completionTokens.Add(evt.CompletionTokens)
		}

		if evt.Model != "" {
			mu.Lock()
			m, ok := modelStats[evt.Model]
			if !ok {
				m = &ModelUsage{Model: evt.Model}
				modelStats[evt.Model] = m
			}
			m.PromptTokens += evt.PromptTokens
			m.CompletionTokens += evt.CompletionTokens
			mu.Unlock()
		}

	case EventError:
		reqErrors.Add(1)
		mu.Lock()
		if evt.Model != "" {
			m, ok := modelStats[evt.Model]
			if !ok {
				m = &ModelUsage{Model: evt.Model}
				modelStats[evt.Model] = m
			}
			m.Errors++
		}

		// Push to error log ring buffer
		entry := ErrorLogEntry{
			Timestamp:  time.Now(),
			Path:       evt.Path,
			Model:      evt.Model,
			StatusCode: evt.StatusCode,
			Message:    evt.ErrMessage,
		}
		if len(errorLogs) >= maxLogs {
			errorLogs = errorLogs[1:]
		}
		errorLogs = append(errorLogs, entry)
		mu.Unlock()

	case EventProxy:
		proxyRequests.Add(1)

	case Event429:
		req429.Add(1)
	}
}

// ---- NON-BLOCKING PUBLIC DISPATCHERS (0ms latency impact) ----

// RecordCallAsync non-blockingly registers an API request event.
func RecordCallAsync(model, path string, stream bool, statusCode int) {
	select {
	case eventCh <- Event{
		Type:       EventCall,
		Model:      model,
		Path:       path,
		Stream:     stream,
		StatusCode: statusCode,
	}:
	default:
	}
}

// RecordTokensAsync non-blockingly registers token usage.
func RecordTokensAsync(model string, prompt, completion int64) {
	select {
	case eventCh <- Event{
		Type:             EventToken,
		Model:            model,
		PromptTokens:     prompt,
		CompletionTokens: completion,
	}:
	default:
	}
}

// RecordErrorAsync non-blockingly registers an error event into the log buffer.
func RecordErrorAsync(model, path string, statusCode int, errMsg string) {
	select {
	case eventCh <- Event{
		Type:       EventError,
		Model:      model,
		Path:       path,
		StatusCode: statusCode,
		ErrMessage: errMsg,
	}:
	default:
	}
}

// RecordRequest is preserved for compatibility with older code.
func RecordRequest(stream, err bool) {
	RecordCallAsync("", "", stream, func() int {
		if err {
			return 500
		}
		return 200
	}())
}

// Record429 increments the 429 counter non-blockingly.
func Record429() {
	select {
	case eventCh <- Event{Type: Event429}:
	default:
	}
}

// RecordProxyRequest increments the proxy requests counter non-blockingly.
func RecordProxyRequest() {
	select {
	case eventCh <- Event{Type: EventProxy}:
	default:
	}
}

// RecordTokens is preserved for compatibility.
func RecordTokens(prompt, completion int64) {
	RecordTokensAsync("", prompt, completion)
}

// Reset clears all metrics and history.
func Reset() {
	startTime = time.Now()
	reqTotal.Store(0)
	reqStream.Store(0)
	reqNonStream.Store(0)
	reqErrors.Store(0)
	req429.Store(0)
	promptTokens.Store(0)
	completionTokens.Store(0)
	proxyRequests.Store(0)

	mu.Lock()
	modelStats = make(map[string]*ModelUsage)
	errorLogs = make([]ErrorLogEntry, 0, 100)
	mu.Unlock()
}

// ResetLocked is the locked variant used by admin endpoints.
func ResetLocked() {
	Reset()
}

// Snapshot_ returns global counter values.
func Snapshot_() Snapshot {
	return Snapshot{
		StartedAt:         startTime,
		UptimeSeconds:     int64(time.Since(startTime).Seconds()),
		RequestsTotal:     reqTotal.Load(),
		RequestsStream:    reqStream.Load(),
		RequestsNonStream: reqNonStream.Load(),
		RequestsErrors:    reqErrors.Load(),
		Requests429:       req429.Load(),
		PromptTokens:      promptTokens.Load(),
		CompletionTokens:  completionTokens.Load(),
		TotalTokens:       promptTokens.Load() + completionTokens.Load(),
		ProxyRequests:     proxyRequests.Load(),
	}
}

// ExtendedSnapshot_ returns global metrics, model usage breakdown, and recent error logs.
func ExtendedSnapshot_() ExtendedSnapshot {
	base := Snapshot_()

	mu.RLock()
	defer mu.RUnlock()

	usageList := make([]ModelUsage, 0, len(modelStats))
	for _, u := range modelStats {
		usageList = append(usageList, *u)
	}

	logs := make([]ErrorLogEntry, len(errorLogs))
	copy(logs, errorLogs)

	return ExtendedSnapshot{
		Snapshot:   base,
		ModelUsage: usageList,
		ErrorLogs:  logs,
	}
}
