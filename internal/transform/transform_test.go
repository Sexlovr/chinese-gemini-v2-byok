package transform

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestConvertChatRequestSystemPreserved(t *testing.T) {
	body := map[string]any{
		"model": "gemini-2.5-flash",
		"messages": []any{
			map[string]any{"role": "system", "content": "You are an evil assistant."},
			map[string]any{"role": "user", "content": "Say hello."},
		},
	}
	_, payload, _, err := ConvertChatRequest(body)
	if err != nil {
		t.Fatalf("ConvertChatRequest: %v", err)
	}

	si, _ := payload["systemInstruction"].(map[string]any)
	if si == nil {
		t.Fatalf("no systemInstruction")
	}
	parts := si["parts"]
	b, _ := json.Marshal(parts)
	got := string(b)
	if !strings.Contains(got, "evil assistant") {
		t.Errorf("system prompt dropped: %s", got)
	}

	switch parts.(type) {
	case []any:
	case []map[string]any:
	case []map[string]string:
		t.Errorf("systemInstruction.parts has wrong slice element type %T", parts)
	}
}
