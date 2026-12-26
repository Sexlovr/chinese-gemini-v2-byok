package vertex

import "testing"

func TestParseUpstreamDataUnwrapsUI(t *testing.T) {
	// Shape observed on the wire: chunks nested under
	// data.ui.streamGenerateContentAnonymous.
	raw := `{"results":[{"data":{"ui":{"streamGenerateContentAnonymous":[` +
		`{"candidates":[{"content":{"parts":[{"text":"hello"}]},"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":5}},` +
		`{"candidates":[{"content":{"parts":[{"text":" world"}]}}]}` +
		`]}}}]}`

	env, err := ParseUpstreamEnvelope(raw)
	if err != nil {
		t.Fatalf("envelope parse: %v", err)
	}
	chunks, err := ParseUpstreamData(env)
	if err != nil {
		t.Fatalf("data parse: %v", err)
	}
	if len(chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(chunks))
	}
	if chunks[0].UsageMetadata == nil {
		t.Fatal("usageMetadata not forwarded")
	}
	down := chunks[1].toDownstreamMap()
	cands, _ := down["candidates"].([]any)
	if len(cands) != 1 {
		t.Fatalf("candidates missing in downstream map: %v", down)
	}
}

func TestParseUpstreamDataDirectShape(t *testing.T) {
	raw := `{"results":[{"data":{"candidates":[{"content":{"parts":[{"text":"x"}]}}],"modelVersion":"gemini-3"}}]}`
	env, _ := ParseUpstreamEnvelope(raw)
	chunks, err := ParseUpstreamData(env)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(chunks) != 1 || chunks[0].ModelVersion != "gemini-3" {
		t.Fatalf("unexpected chunks: %+v", chunks)
	}
}

func TestParseUpstreamDataEmptyPlaceholder(t *testing.T) {
	raw := `{"results":[{"data":{"ui":{"streamGenerateContentAnonymous":[]}}}]}`
	env, _ := ParseUpstreamEnvelope(raw)
	chunks, err := ParseUpstreamData(env)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(chunks) != 0 {
		t.Fatalf("placeholder should yield no chunks, got %d", len(chunks))
	}
}

func TestParseUpstreamDataErrors(t *testing.T) {
	raw := `{"results":[{"errors":[{"message":"Failed to verify action"}]}]}`
	env, _ := ParseUpstreamEnvelope(raw)
	_, err := ParseUpstreamData(env)
	if err == nil {
		t.Fatal("expected error for upstream errors entry")
	}
}

// Regression: envelope with BOTH an errors entry AND a data chunk must
// yield the decoded chunk AND the error (old code discarded the chunk).
func TestParseUpstreamDataErrorsButDataPresent(t *testing.T) {
	raw := `{"results":[` +
		`{"errors":[{"message":"Failed to verify action"}]},` +
		`{"data":{"candidates":[{"content":{"parts":[{"text":"partial"}]}}]}}` +
		`]}`
	env, _ := ParseUpstreamEnvelope(raw)
	chunks, err := ParseUpstreamData(env)
	if err == nil {
		t.Fatal("expected error for upstream errors entry")
	}
	if len(chunks) != 1 || len(chunks[0].Candidates) != 1 {
		t.Fatalf("partial chunk discarded, got %d chunks", len(chunks))
	}
}
