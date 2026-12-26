package vertex

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsfdsagfadg/vertex/internal/config"
)

// Tor-only configuration (cf_proxy_url empty) must still produce a racing
// pool containing the tor candidates. egressCandidates used to early-return
// into the legacy node path whenever cf_proxy_url was empty, silently
// dropping every tor entry.
func TestEgressCandidatesTorOnly(t *testing.T) {
	tmp := t.TempDir()
	cfgJSON := `{"cf_proxy_url": "", "tor_proxy_url": "https://tor1.example.com,https://tor2.example.com", "tor_copies": 3}`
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

	cands := egressCandidates()
	var tor1, tor2 int
	for _, c := range cands {
		if strings.HasPrefix(c.NodeKey, "tor:https://tor1") {
			tor1++
		} else if strings.HasPrefix(c.NodeKey, "tor:https://tor2") {
			tor2++
		}
	}
	if tor1 != 3 || tor2 != 3 {
		t.Fatalf("expected 3 copies per tor URL, got tor1=%d tor2=%d (pool=%v)", tor1, tor2, cands)
	}
}
