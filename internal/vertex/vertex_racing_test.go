package vertex

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsfdsagfadg/vertex/internal/config"
	"github.com/bsfdsagfadg/vertex/internal/nodes"
)

// setCFProxy writes a config.json carrying the given cf_proxy_url into a
// temp config dir and points the config package at it, restoring the
// original dir + cache when the test ends.
func setCFProxy(t *testing.T, cfProxyURL string) {
	t.Helper()
	tmp := t.TempDir()
	cfgJSON := `{"cf_proxy_url": "` + cfProxyURL + `"}`
	if err := os.WriteFile(filepath.Join(tmp, "config.json"), []byte(cfgJSON), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	origDir := config.Dir()
	config.SetConfigDir(tmp)
	config.InvalidateCache()
	t.Cleanup(func() {
		config.SetConfigDir(origDir)
		config.InvalidateCache()
	})
}

// The racing pool must ALWAYS contain a direct (Space-own-IP) candidate —
// silently prepended when the user did not type "direct" themselves. This
// is the user-facing requirement: every distinct egress IP pool races
// concurrently, including the Space itself.
func TestEgressCandidatesAlwaysIncludesDirect(t *testing.T) {
	setCFProxy(t, "https://r1.example.com,https://r2.example.com")
	cands := egressCandidates()
	var direct, r1, r2 int
	for _, c := range cands {
		switch c.NodeKey {
		case nodes.DirectNodeKey:
			direct++
		case "relay:https://r1.example.com":
			r1++
		case "relay:https://r2.example.com":
			r2++
		}
	}
	if direct != 1 || r1 != 1 || r2 != 1 {
		t.Fatalf("expected exactly one direct + one per relay, got direct=%d r1=%d r2=%d (pool=%v)", direct, r1, r2, cands)
	}
}

// A user who already lists "direct" explicitly must not end up with a
// duplicate direct racer (double probe of the Space IP = wasted mint).
func TestEgressCandidatesExplicitDirectNoDup(t *testing.T) {
	setCFProxy(t, "direct,https://r1.example.com")
	cands := egressCandidates()
	var direct int
	for _, c := range cands {
		if c.NodeKey == nodes.DirectNodeKey {
			direct++
		}
	}
	if direct != 1 {
		t.Fatalf("expected exactly one direct candidate, got %d (pool=%v)", direct, cands)
	}
}

// probeTarget for the direct candidate must return the raw Vertex URL —
// never a Cloudflare-worker rewrite. rewriteURL round-robins cf_proxy_url,
// so a rewritten "direct" probe actually egressed through a random relay,
// defeating the whole point of racing distinct IP pools.
func TestProbeTargetDirectIsIdentity(t *testing.T) {
	setCFProxy(t, "https://r1.example.com,https://r2.example.com")
	got := probeTarget(nodes.Candidate{NodeKey: nodes.DirectNodeKey, Mode: nodes.ModeDirect})
	if got != vertexAnonymousAPI {
		t.Fatalf("direct probe target must be the raw Vertex API URL, got %s", got)
	}
	if strings.Contains(got, "r1.example.com") || strings.Contains(got, "r2.example.com") {
		t.Fatalf("direct probe leaked through a relay: %s", got)
	}
}

// Relay candidates must still pin their own relay via RelayURLFor.
func TestProbeTargetRelayPinned(t *testing.T) {
	setCFProxy(t, "https://r1.example.com")
	got := probeTarget(nodes.Candidate{NodeKey: "relay:https://r1.example.com", Mode: nodes.ModeDirect, RelayURL: "https://r1.example.com"})
	if !strings.Contains(got, "r1.example.com") {
		t.Fatalf("relay candidate not routed through its relay: %s", got)
	}
	if !strings.Contains(got, "clients6.google.com") {
		t.Fatalf("relay rewrite lost the upstream target: %s", got)
	}
}
