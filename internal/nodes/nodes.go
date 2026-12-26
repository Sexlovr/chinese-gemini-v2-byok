// Package nodes stores and queries the proxy-node pool used by the Vertex
// parallel request runner. Reconstructed from the recovered function names
// (LoadNodes, LoadHealth, BatchDeleteNodes, BatchUpdateNodesDisabled,
// DedupNodes, DeleteDisabled, DeleteNode, EnableNode, MergeNodes,
// RecordTest, SelectForParallel, UpdateNodeTestResult) and the Python
// reference src/utils/node_store.py.
package nodes

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/bsfdsagfadg/vertex/internal/config"
)

// Node is a single proxy node record. The RawURI is the canonical key used
// for dedup / merge / delete; subscriptions and manual additions both
// contribute nodes here. Field tags match the Python reference's node dict.
type Node struct {
	Type            string `json:"type"`
	Name            string `json:"name"`
	Server          string `json:"server"`
	Port            int    `json:"port"`
	UsableAsForward bool   `json:"usable_as_forward"`
	RawURI          string `json:"raw_uri"`
	Enabled         bool   `json:"enabled"`
	Source          string `json:"source"`
	SubscriptionID  string `json:"subscription_id,omitempty"`
	SubscriptionName string `json:"subscription_name,omitempty"`
}

// Health is the test history for a single node, keyed by RawURI.
type Health struct {
	LastTestAt     time.Time `json:"last_test_at"`
	LastSuccess    bool      `json:"last_success"`
	LatencyMs      int64     `json:"latency_ms"`
	SuccessCount   int       `json:"success_count"`
	FailureCount   int       `json:"failure_count"`
	StallCount     int       `json:"stall_count"`
	LastFailureMsg string    `json:"last_failure_msg,omitempty"`
	Disabled       bool      `json:"disabled"`
	// ConsecFails tracks consecutive probe losses/failures for relay
	// benching: a relay that keeps losing races (or erroring) gets benched
	// for a cooldown window instead of burning a mint slot every request.
	ConsecFails int `json:"consec_fails"`
}

// DirectNodeKey is the sentinel key for the direct-connect pseudo-node.
const DirectNodeKey = "__direct__"

var (
	mu       sync.RWMutex
	cache    []Node
	cacheHy  map[string]Health
	cacheTTL = 2 * time.Second
	lastLoad time.Time
)

// LoadNodes reads nodes.json; results are cached briefly so a burst of
// admin calls (which also read) don't all hit disk.
func LoadNodes() []Node {
	mu.RLock()
	if time.Since(lastLoad) < cacheTTL && cache != nil {
		out := append([]Node(nil), cache...)
		mu.RUnlock()
		return out
	}
	mu.RUnlock()

	mu.Lock()
	defer mu.Unlock()
	if time.Since(lastLoad) < cacheTTL && cache != nil {
		return append([]Node(nil), cache...)
	}
	loaded := readJSON[[]Node](config.NodesFile(), nil)
	if loaded == nil {
		loaded = []Node{}
	}
	cache = loaded
	lastLoad = time.Now()
	return append([]Node(nil), cache...)
}

// LoadEnabledNodes returns only the nodes flagged enabled.
func LoadEnabledNodes() []Node {
	all := LoadNodes()
	out := make([]Node, 0, len(all))
	for _, n := range all {
		if n.Enabled {
			out = append(out, n)
		}
	}
	return out
}

// LoadHealth reads nodes_health.json.
func LoadHealth() map[string]Health {
	mu.RLock()
	if cacheHy != nil && time.Since(lastLoad) < cacheTTL {
		out := make(map[string]Health, len(cacheHy))
		for k, v := range cacheHy {
			out[k] = v
		}
		mu.RUnlock()
		return out
	}
	mu.RUnlock()

	mu.Lock()
	defer mu.Unlock()
	if cacheHy == nil {
		cacheHy = readJSON[map[string]Health](config.HealthFile(), map[string]Health{})
		if cacheHy == nil {
			cacheHy = map[string]Health{}
		}
	}
	out := make(map[string]Health, len(cacheHy))
	for k, v := range cacheHy {
		out[k] = v
	}
	return out
}

// saveHealth persists the health map atomically.
func saveHealth(h map[string]Health) error {
	return writeJSON(config.HealthFile(), h)
}

// SaveNodes persists the node list and refreshes the in-memory cache.
func SaveNodes(list []Node, source string) error {
	mu.Lock()
	defer mu.Unlock()
	if err := writeJSON(config.NodesFile(), list); err != nil {
		return err
	}
	cache = append([]Node(nil), list...)
	lastLoad = time.Now()
	return nil
}

// MergeNodes upserts incoming nodes by RawURI. Returns the merged list,
// the number added, and the number updated.
func MergeNodes(incoming []Node, source string) ([]Node, int, int) {
	current := LoadNodes()
	byURI := make(map[string]int, len(current))
	for i, n := range current {
		byURI[n.RawURI] = i
	}
	added, updated := 0, 0
	merged := append([]Node(nil), current...)
	for _, n := range incoming {
		if n.RawURI == "" {
			continue
		}
		if n.Source == "" {
			n.Source = source
		}
		if idx, ok := byURI[n.RawURI]; ok {
			// Replace mutable fields but preserve Enabled (user choice).
			wasEnabled := merged[idx].Enabled
			n.Enabled = wasEnabled
			merged[idx] = n
			updated++
			continue
		}
		n.Enabled = true
		byURI[n.RawURI] = len(merged)
		merged = append(merged, n)
		added++
	}
	_ = SaveNodes(merged, source)
	return merged, added, updated
}

// DedupNodes removes duplicate RawURIs from a list (first wins).
func DedupNodes(list []Node) []Node {
	seen := make(map[string]bool, len(list))
	out := make([]Node, 0, len(list))
	for _, n := range list {
		if n.RawURI == "" || seen[n.RawURI] {
			continue
		}
		seen[n.RawURI] = true
		out = append(out, n)
	}
	return out
}

// DeleteNode removes a single node by RawURI. Returns ErrNotFound if absent.
func DeleteNode(rawURI string) ([]Node, error) {
	current := LoadNodes()
	out := make([]Node, 0, len(current))
	found := false
	for _, n := range current {
		if n.RawURI == rawURI {
			found = true
			continue
		}
		out = append(out, n)
	}
	if !found {
		return nil, ErrNotFound
	}
	_ = SaveNodes(out, "delete")
	return out, nil
}

// BatchDeleteNodes removes many nodes; returns the count actually removed.
func BatchDeleteNodes(uris []string) int {
	want := make(map[string]bool, len(uris))
	for _, u := range uris {
		want[u] = true
	}
	current := LoadNodes()
	out := make([]Node, 0, len(current))
	removed := 0
	for _, n := range current {
		if want[n.RawURI] {
			removed++
			continue
		}
		out = append(out, n)
	}
	if removed > 0 {
		_ = SaveNodes(out, "batch-delete")
	}
	return removed
}

// BatchUpdateNodesDisabled toggles enabled state for many nodes.
func BatchUpdateNodesDisabled(uris []string, disabled bool) (matched, updated int) {
	want := make(map[string]bool, len(uris))
	for _, u := range uris {
		want[u] = true
	}
	current := LoadNodes()
	for i := range current {
		if want[current[i].RawURI] {
			matched++
			if current[i].Enabled == disabled {
				current[i].Enabled = !disabled
				updated++
			}
		}
	}
	if updated > 0 {
		_ = SaveNodes(current, "batch-toggle")
	}
	return matched, updated
}

// EnableNode toggles a single node's enabled state.
func EnableNode(rawURI string, enabled bool) error {
	current := LoadNodes()
	found := false
	for i := range current {
		if current[i].RawURI == rawURI {
			current[i].Enabled = enabled
			found = true
			break
		}
	}
	if !found {
		return ErrNotFound
	}
	return SaveNodes(current, "enable")
}

// DeleteDisabled removes all nodes currently flagged disabled.
func DeleteDisabled() int {
	current := LoadNodes()
	out := make([]Node, 0, len(current))
	removed := 0
	for _, n := range current {
		if !n.Enabled {
			removed++
			continue
		}
		out = append(out, n)
	}
	if removed > 0 {
		_ = SaveNodes(out, "delete-disabled")
	}
	return removed
}

// RecordTest records the result of a node test, updating the health map.
func RecordTest(rawURI string, success bool, latencyMs int64, errMsg string) {
	health := LoadHealth()
	h := health[rawURI]
	h.LastTestAt = time.Now()
	h.LastSuccess = success
	h.LatencyMs = latencyMs
	if success {
		h.SuccessCount++
		h.LastFailureMsg = ""
		h.ConsecFails = 0
	} else {
		h.FailureCount++
		h.LastFailureMsg = truncate(errMsg, 300)
		h.ConsecFails++
	}
	health[rawURI] = h
	_ = saveHealth(health)
}

// Benched reports whether a relay should sit out the next races: 3+
// consecutive failures AND the last test older than 30s ago (cooldown
// window). After the window passes, the relay re-enters the pool — one
// probe attempt — so a recovered relay is re-admitted quickly without
// un-benching a currently-failing one mid-cooldown.
func Benched(rawURI string) bool {
	health := LoadHealth()
	h, ok := health[rawURI]
	if !ok {
		return false
	}
	if h.ConsecFails < 3 {
		return false
	}
	// Still inside the 30s cooldown window.
	return time.Since(h.LastTestAt) < 30*time.Second
}

// UpdateNodeTestResult is a thin alias used by the admin test runner.
func UpdateNodeTestResult(rawURI string, success bool, latencyMs int64, errMsg string) {
	RecordTest(rawURI, success, latencyMs, errMsg)
}

// SelectForParallel builds a candidate queue for the parallel request pool.
// It interleaves enabled nodes (optionally sorted by recent latency) with a
// leading direct-connect sentinel so a request can always fall back to
// direct. cfgQueueLen caps the candidate list; 0 means unbounded.
//
// When the binary's config has a static `proxy_url` set (egress proxy for all
// upstream calls), that proxy is used as the leading candidate instead of
// the direct sentinel — mirroring the original binary's "降级为单节点运行:
// <proxy_url>" fallback logged when the user-supplied node pool is empty:
// the reCAPTCHA anchor/reload and the Vertex batchGraphql POST MUST share
// the same TLS session (same egress IP) so Google's verify-action risk
// classifier accepts the freshly minted token.
func SelectForParallel(cfgQueueLen int) []Candidate {
	enabled := LoadEnabledNodes()
	health := LoadHealth()

	// Sort enabled nodes by health: healthy & low-latency first, untested next,
	// failing nodes last.
	sort.SliceStable(enabled, func(i, j int) bool {
		hi, hj := health[enabled[i].RawURI], health[enabled[j].RawURI]
		return nodeScore(hi) > nodeScore(hj)
	})

	out := make([]Candidate, 0, len(enabled)+1)
	// The leading candidate is whichever static egress path the binary is
	// configured with: proxy_url when set, otherwise the direct sentinel.
	// This MUST be first so that a healthy proxy/direct path wins the race.
	leadingKey := DirectNodeKey
	leadingMode := ModeDirect
	if cfg := config.Load(); cfg != nil {
		if cfg.CFProxyURL != "" {
			// When CF Worker proxy is configured, URLs are rewritten at the
			// HTTP layer — no CONNECT proxy needed. Use direct connection.
			leadingKey = DirectNodeKey
			leadingMode = ModeDirect
		} else if cfg.ProxyURL != "" {
			leadingKey = cfg.ProxyURL
			leadingMode = ModeForward
		}
	}
	out = append(out, Candidate{NodeKey: leadingKey, Mode: leadingMode, Index: 0})
	for i, n := range enabled {
		out = append(out, Candidate{
			NodeKey: n.RawURI,
			Mode:    ModeForward,
			Index:   i + 1,
			Name:    n.Name,
		})
	}
	if cfgQueueLen > 0 && len(out) > cfgQueueLen {
		out = out[:cfgQueueLen]
	}
	return out
}

func nodeScore(h Health) float64 {
	total := h.SuccessCount + h.FailureCount
	if total == 0 {
		return 0.5 // untested
	}
	successRate := float64(h.SuccessCount) / float64(total)
	// Penalise recent failures and stalls.
	penalty := float64(h.FailureCount+h.StallCount) * 0.05
	score := successRate - penalty
	if h.Disabled {
		score -= 0.5
	}
	return score
}

// Candidate is a single entry in the parallel-pool queue.
type Candidate struct {
	NodeKey string `json:"node_key"`
	Mode    Mode   `json:"mode"`
	Index   int    `json:"index"`
	Name    string `json:"name"`
	// RelayURL pins this candidate to a specific relay egress path when
	// relay racing is active (cf_proxy_url set). Empty for node/direct.
	RelayURL string `json:"relay_url,omitempty"`
}

// Mode is the connection strategy for a candidate.
type Mode string

const (
	ModeDirect  Mode = "direct"
	ModeForward Mode = "forward"
)

// GetNodeConfig returns the node record for a RawURI key, or nil.
func GetNodeConfig(rawURI string) *Node {
	all := LoadNodes()
	for i := range all {
		if all[i].RawURI == rawURI {
			return &all[i]
		}
	}
	return nil
}

// ErrNotFound is returned when a node key is not present in the store.
var ErrNotFound = errors.New("node not found")

// ---- low-level JSON helpers shared with this package ----

func readJSON[T any](path string, def T) T {
	if path == "" {
		return def
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return def
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		return def
	}
	return v
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
