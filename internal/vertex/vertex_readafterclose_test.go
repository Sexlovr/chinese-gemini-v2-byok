package vertex

import (
	"errors"
	"io"
	"strings"
	"testing"
)

// readStatusError must surface the upstream body text so downstream
// classifiers (isQuotaExhausted, isVerifyFailure) can act on Google's
// actual error message. The bug this pins: every probe path used to call
// resp.Body.Close() BEFORE io.ReadAll(resp.Body), which returns io.EOF
// immediately — the body text was silently dropped and every non-200
// response produced "upstream ... status 429: " with an empty tail.
func TestReadStatusErrorIncludesBody(t *testing.T) {
	body := io.NopCloser(strings.NewReader(`{"error":"Resource has been exhausted (quota)"}`))
	err := readStatusError(body, 429, "upstream stream status")
	if err == nil {
		t.Fatal("expected non-nil error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "429") {
		t.Errorf("status code missing: %s", msg)
	}
	if !strings.Contains(msg, "Resource has been exhausted") {
		t.Errorf("body text missing — close-before-read regression: %s", msg)
	}
	if !isQuotaExhausted(err) {
		t.Errorf("quota classifier failed to fire on real body text: %s", msg)
	}
}

// Empty-body non-200 responses must still classify via the status line and
// not crash.
func TestReadStatusErrorEmptyBody(t *testing.T) {
	body := io.NopCloser(strings.NewReader(""))
	err := readStatusError(body, 503, "upstream returned status")
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected 503 in error, got %v", err)
	}
}

// The DATA_FETCHING_EXCEPTION quota phrasing observed live ("Resource
// exhausted. Please try again later", gRPC code 8) differs from the
// canonical "Resource has been exhausted" — the classifier must catch
// both or these errors bypass the fresh-token retry and hit the client
// as terminal 500s.
func TestIsQuotaExhaustedMatchPhrasings(t *testing.T) {
	cases := []string{
		`upstream execution errors: [{"errorType":"DATA_FETCHING_EXCEPTION","extensions":{"status":{"code":8,"message":"Resource exhausted. Please try again later."}}}]`,
		"Resource has been exhausted (e.g. check quota).",
		"RESOURCE_EXHAUSTED: quota limit reached",
	}
	for _, c := range cases {
		if !isQuotaExhausted(errors.New(c)) {
			t.Errorf("quota classifier missed: %s", c)
		}
	}
	if isQuotaExhausted(errors.New("some unrelated model error")) {
		t.Error("quota classifier false-positive on unrelated error")
	}
}

// "Recaptcha token is invalid" is the stale-prewarm-token variant of a
// verify failure. Before this phrasing was classified, dead tokens bypassed
// the retry ladder entirely and 500'd straight to the client.
func TestIsVerifyFailureInvalidTokenPhrasing(t *testing.T) {
	msg := `upstream stream error: upstream execution errors: [{"errorType":"DATA_FETCHING_EXCEPTION","extensions":{"status":{"code":3,"message":"Recaptcha token is invalid, please refresh the page or log in, and try again."}},"message":"Recaptcha token is invalid, please refresh the page or log in, and try again.","path":["ui","streamGenerateContentAnonymous"]}]`
	if !isVerifyFailure(errors.New(msg)) {
		t.Error("invalid-token phrasing not classified as verify failure")
	}
	if !isInvalidTokenError(errors.New(msg)) {
		t.Error("invalid-token phrasing not classified for fast-break")
	}
	// The event-shaped variant (error map inside a first chunk).
	chunk := map[string]any{"error": map[string]any{"message": "Recaptcha token is invalid, please refresh the page or log in, and try again."}}
	if !isVerifyFailureEvent(chunk) {
		t.Error("invalid-token event not classified")
	}
	if !isInvalidTokenEvent(chunk) {
		t.Error("invalid-token event not fast-break classified")
	}
}
