package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

// newTestManager swaps in a fresh Manager (own DATA_DIR) and isolates the
// global routing knobs (fronts + deadline); everything is restored on cleanup.
// Returns the manager and a caller that hits a wrapped handler with a valid
// session cookie.
func newTestManager(t *testing.T) (*Manager, func(http.HandlerFunc, string, string) (int, map[string]any)) {
	t.Helper()
	oldMgr := mgr
	m, err := loadManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr = m
	torFrontsMu.Lock()
	oldFronts := torFronts
	torFronts = nil
	torFrontsMu.Unlock()
	oldTimeout := upstreamTimeoutSec.Load()
	t.Cleanup(func() {
		mgr = oldMgr
		torFrontsMu.Lock()
		torFronts = oldFronts
		torFrontsMu.Unlock()
		setUpstreamTimeout(int(oldTimeout))
	})
	call := func(fn http.HandlerFunc, method, body string) (int, map[string]any) {
		srv := httptest.NewServer(http.HandlerFunc(adminAuth(fn)))
		t.Cleanup(srv.Close)
		var req *http.Request
		if body != "" {
			req, _ = http.NewRequest(method, srv.URL, strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
		} else {
			req, _ = http.NewRequest(method, srv.URL, nil)
		}
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.newSession()})
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var v map[string]any
		if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return res.StatusCode, v
	}
	return m, call
}

// The dashboard state must expose the last-request trace ring (key labels,
// chunks, outcome) and the runtime settings view prefilled from boot state.
func TestAdminStateExposesTraceAndSettings(t *testing.T) {
	_, call := newTestManager(t)

	tr := traceStart("chat", "gemini-2.5-flash", true)
	tr.Upstream(&upResult{status: 200, keyLabel: "vr:ABCD", via: "direct", attempts: 1}, nil)
	tr.Chunk()
	tr.Chunk()
	tr.End("ok", "")

	code, v := call(adminState, "GET", "")
	if code != 200 {
		t.Fatalf("state status %d", code)
	}
	lr, ok := v["lastRequests"].([]any)
	if !ok || len(lr) == 0 {
		t.Fatalf("lastRequests missing: %+v", v["lastRequests"])
	}
	row, _ := lr[0].(map[string]any)
	if row["key"] != "vr:ABCD" || row["outcome"] != "ok" {
		t.Fatalf("trace row wrong: %+v", row)
	}
	if row["chunks"].(float64) != 2 {
		t.Fatalf("chunks = %v, want 2", row["chunks"])
	}
	s, ok := v["settings"].(map[string]any)
	if !ok {
		t.Fatalf("settings missing: %+v", v["settings"])
	}
	if s["torEnabled"] != false {
		t.Fatalf("fresh manager must prefill torEnabled=false, got %+v", s)
	}
	if s["timeoutSec"].(float64) != float64(upstreamTimeoutSec.Load()) {
		t.Fatalf("prefill timeout must mirror the live deadline: %+v", s)
	}
}

// Saving settings from the dashboard must: apply live (fronts + deadline),
// normalize, persist across a manager reload, and honor the on/off toggle
// without losing the saved URL list.
func TestAdminSettingsLiveControl(t *testing.T) {
	m, call := newTestManager(t)

	code, v := call(adminSettings, "POST",
		`{"torEnabled":true,"torFronts":"https://a.example, https://b.example?key=s\nhttps://c.example","torCopies":2,"timeoutSec":45}`)
	if code != 200 {
		t.Fatalf("settings save status %d: %v", code, v)
	}
	fronts := activeTorFronts()
	if len(fronts) != 6 { // 3 URLs (comma AND newline separated) x 2 copies
		t.Fatalf("want 6 racing candidates, got %d", len(fronts))
	}
	if fronts[0].tag != "tor:a.example#1" || fronts[1].tag != "tor:a.example#2" {
		t.Fatalf("copy expansion wrong: %q %q", fronts[0].tag, fronts[1].tag)
	}
	if got := upstreamTimeoutSec.Load(); got != 45 {
		t.Fatalf("runtime timeout = %d, want 45", got)
	}

	// state exposes effective tor + saved settings
	code, v = call(adminState, "GET", "")
	if code != 200 {
		t.Fatalf("state status %d", code)
	}
	tor := v["tor"].(map[string]any)
	if tor["frontCount"].(float64) != 6 {
		t.Fatalf("tor.frontCount = %v, want 6", tor["frontCount"])
	}
	if tor["vertexOnly"] != true {
		t.Fatal("tor must be flagged vertex-only")
	}
	sv := v["settings"].(map[string]any)
	if sv["torEnabled"] != true || sv["torCopies"].(float64) != 2 || sv["timeoutSec"].(float64) != 45 {
		t.Fatalf("settings view wrong: %+v", sv)
	}

	// persisted: a fresh Manager over the SAME DATA_DIR loads the settings
	reloaded, err := loadManager(filepath.Dir(m.path))
	if err != nil {
		t.Fatal(err)
	}
	s2 := reloaded.settingsSnapshot()
	if !s2.TorEnabled || s2.TorCopies != 2 || s2.TimeoutSec != 45 || !reloaded.hasSettings() {
		t.Fatalf("settings did not persist: %+v", s2)
	}
	if want := "https://a.example, https://b.example?key=s\nhttps://c.example"; s2.TorFronts != want {
		t.Fatalf("saved URL list changed: %q", s2.TorFronts)
	}

	// toggle OFF on the live manager: list kept in settings, fronts cleared,
	// timeout kept
	code, v = call(adminSettings, "POST",
		`{"torEnabled":false,"torFronts":"https://a.example","torCopies":2,"timeoutSec":45}`)
	if code != 200 {
		t.Fatalf("toggle-off status %d: %v", code, v)
	}
	if got := activeTorFronts(); len(got) != 0 {
		t.Fatalf("tor disabled — live fronts must be empty, got %d", len(got))
	}
	if got := upstreamTimeoutSec.Load(); got != 45 {
		t.Fatalf("timeout must survive a toggle-off, got %d", got)
	}
	s3 := m.settingsSnapshot()
	if s3.TorEnabled || s3.TorFronts != "https://a.example" {
		t.Fatalf("toggle-off must keep the URL list saved: %+v", s3)
	}
}

// Out-of-range values must be clamped, never panic or wedge the gateway.
func TestAdminSettingsClamps(t *testing.T) {
	_, call := newTestManager(t)
	code, _ := call(adminSettings, "POST",
		`{"torEnabled":true,"torFronts":"https://a.example","torCopies":99,"timeoutSec":9999}`)
	if code != 200 {
		t.Fatalf("clamp save status %d", code)
	}
	if got := upstreamTimeoutSec.Load(); got != 600 {
		t.Fatalf("timeout must clamp to 600, got %d", got)
	}
	if got := len(activeTorFronts()); got != 8 {
		t.Fatalf("copies must clamp to 8, got %d candidates", got)
	}
}
