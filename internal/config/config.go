// Package config loads and caches the JSON application configuration and
// models list. Reconstructed from recovered Go binary setting keys
// and start.sh defaults.
package config

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// AppConfig mirrors the Go binary config structure.
type AppConfig struct {
	PortAPI                         int                    `json:"port_api"`
	MaxRetries                      int                    `json:"max_retries"`
	MaxN                            int                    `json:"max_n"`
	ParallelNodeTopK                int                    `json:"parallel_node_top_k"`
	ParallelPoolEnabled             bool                   `json:"parallel_pool_enabled"`
	ForceNonStream                  bool                   `json:"force_non_stream"`
	ProxyURL                        string                 `json:"proxy_url"`
	CFProxyURL                      string                 `json:"cf_proxy_url"`
	ErrorDir                        string                 `json:"error_dir"`
	Debug                           bool                   `json:"debug"`
	LogDir                          string                 `json:"log_dir"`
	AdminPassword                   string                 `json:"admin_password"`
	Subscriptions                   []map[string]any       `json:"subscriptions"`
	Anti429Enabled                  bool                   `json:"anti429_enabled"`
	Anti429Target                   string                 `json:"anti429_target"`
	AntiTracking                    bool                   `json:"anti_tracking"`
	DropMaxTokens                   bool                   `json:"drop_max_tokens"`
	ParallelPoolSize                int                    `json:"parallel_pool_size"`
	ParallelPoolMaxSize             int                    `json:"parallel_pool_max_size"`
	ParallelWorkerBasePort          int                    `json:"parallel_worker_base_port"`
	ParallelWorkerPortSpan          int                    `json:"parallel_worker_port_span"`
	BusinessSessionConcurrencyLimit int                    `json:"business_session_concurrency_limit"`
	CandidateQueueLength            int                    `json:"candidate_queue_length"`
	CandidateQueueRounds            int                    `json:"candidate_queue_rounds"`
	NodeRetryCount                  int                    `json:"node_retry_count"`
	RequestPoolDeadlineSeconds      float64                `json:"request_pool_deadline_seconds"`
	StreamWinnerStallTimeoutSeconds float64                `json:"stream_winner_stall_timeout_seconds"`
	// RequestTimeoutSeconds caps each upstream request INCLUDING streaming
	// body reads (tls-client WithTimeoutSeconds). Recovered from the
	// binary's transport.CreateSession which sources it from config.
	RequestTimeoutSeconds int `json:"request_timeout_seconds"`

	// Tor relay pool — separate from cf_proxy_url so Tor entries get
	// expanded into N racing candidates (tor_copies per URL) rather
	// than deduped to 1. The tor-relay service rotates exit IPs per
	// request via NEWNYM, so one URL genuinely yields N distinct quota
	// pools when raced concurrently.
	TorProxyURL  string `json:"tor_proxy_url"`
	TorCopies    int    `json:"tor_copies"`
	// TorNoCooldown exempts tor candidates from relay benching. Tor
	// circuits naturally produce transient errors (NEWNYM timing, circuit
	// rotation, latency variance) that would trip the 3-strike bench
	// threshold — but a tor relay that just had a bad moment is NOT dead;
	// the next request gets a fresh exit via NEWNYM. Default ON.
	TorNoCooldown bool `json:"tor_no_cooldown"`

	// NoCooldownRelays is a comma-separated list of relay URLs that are
	// exempt from benching — hand-picked by the operator. Use case: relays
	// whose transient errors are provider noise (z.ai, Cloudflare workers
	// with cold starts) rather than dead-relay signals.
	NoCooldownRelays string `json:"no_cooldown_relays"`

	// TokenPrewarmEnabled turns on per-relay background token minting so
	// racing probes pull a warm token instead of blocking on a fresh
	// anchor+reload. Removes the mint from the request critical path —
	// the single biggest TTFT win over the old direct spaces.
	TokenPrewarmEnabled bool `json:"token_prewarm_enabled"`

	// TokenPrewarmPerRelay caps how many warm tokens each racing candidate
	// keeps buffered. Small is correct: tokens expire ~90s and each prewarm
	// is a continuous background mint. With N racers this bounds total
	// background mints to N × PerRelay.
	TokenPrewarmPerRelay int `json:"token_prewarm_per_relay"`

	Raw map[string]json.RawMessage `json:"-"`
}

// Default returns a config populated with the original Go binary defaults.
func Default() *AppConfig {
	return &AppConfig{
		PortAPI:                         7860,
		MaxRetries:                      10,
		MaxN:                            8,
		ParallelNodeTopK:                8,
		ParallelPoolEnabled:             true,
		ForceNonStream:                  false,
		ProxyURL:                        "",
		CFProxyURL:                      "",
		ErrorDir:                        "errors",
		LogDir:                          "logs",
		Anti429Enabled:                  true,
		Anti429Target:                   "system",
		AntiTracking:                    true,
		DropMaxTokens:                   true,
		ParallelPoolSize:                8,
		ParallelPoolMaxSize:             50,
		ParallelWorkerBasePort:          12080,
		ParallelWorkerPortSpan:          2000,
		BusinessSessionConcurrencyLimit: 100,
		CandidateQueueLength:            100,
		CandidateQueueRounds:            0,
		NodeRetryCount:                  1,
		RequestPoolDeadlineSeconds:      0,
		StreamWinnerStallTimeoutSeconds: 30,
		RequestTimeoutSeconds:           300,
		TorProxyURL:                     "",
		TorCopies:                       3,
		TorNoCooldown:                   true,
		NoCooldownRelays:                "",
		TokenPrewarmEnabled:             true,
		TokenPrewarmPerRelay:            2,
	}
}

var (
	configDirOnce sync.Once
	configDir     string

	cacheMu      sync.RWMutex
	cachedConfig atomic.Pointer[AppConfig]
	cachedModels atomic.Pointer[ModelsFile]
)

// SetConfigDir overrides the directory used to locate config files.
func SetConfigDir(dir string) {
	configDirOnce.Do(func() {})
	configDir = dir
}

// Dir returns the resolved config directory. When the Hugging Face Space
// persistent volume is mounted at /data (factory rebuilds wipe the container
// filesystem but keep /data), configuration lives in /data/config so admin
// settings, API keys, model lists and node state survive rebuilds. Bundled
// seed files (api_keys.txt, models.json) are copied over on first boot.
func Dir() string {
	configDirOnce.Do(func() {
		if configDir != "" {
			return
		}
		if isWritableDir("/data") {
			dataConfig := "/data/config"
			if err := os.MkdirAll(dataConfig, 0o755); err == nil {
				configDir = dataConfig
				seedFromBundled(dataConfig)
				return
			}
		}
		exe, err := os.Executable()
		if err == nil {
			configDir = filepath.Join(filepath.Dir(exe), "config")
			return
		}
		configDir = "config"
	})
	return configDir
}

// DataDir reports the persistent storage root when one is active ("" when
// running without a persistent volume).
func DataDir() string {
	if isWritableDir("/data") {
		return "/data"
	}
	return ""
}

func isWritableDir(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	probe := filepath.Join(dir, ".writable-probe")
	if err := os.WriteFile(probe, []byte("ok"), 0o644); err != nil {
		return false
	}
	_ = os.Remove(probe)
	return true
}

// seedFromBundled copies read-mostly seed files from the executable's
// bundled config directory into the persistent config dir. config.json is
// intentionally NOT seeded — defaults apply until the admin saves settings,
// and saved settings then persist in /data.
func seedFromBundled(dataConfig string) {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	bundled := filepath.Join(filepath.Dir(exe), "config")
	for _, name := range []string{"api_keys.txt", "models.json"} {
		dst := filepath.Join(dataConfig, name)
		if _, err := os.Stat(dst); err == nil {
			continue
		}
		src := filepath.Join(bundled, name)
		if b, err := os.ReadFile(src); err == nil {
			_ = os.WriteFile(dst, b, 0o644)
		}
	}
}

func ConfigFile() string    { return filepath.Join(Dir(), "config.json") }
func APIKeysFile() string   { return filepath.Join(Dir(), "api_keys.txt") }
func ModelsFilePath() string { return filepath.Join(Dir(), "models.json") }
func NodesFile() string     { return filepath.Join(Dir(), "nodes.json") }
func HealthFile() string    { return filepath.Join(Dir(), "nodes_health.json") }

// Load loads the application config, caching the result.
func Load() *AppConfig {
	if c := cachedConfig.Load(); c != nil {
		return c
	}

	cfg := Default()
	data, err := os.ReadFile(ConfigFile())
	if err == nil {
		merged := Default()
		if err := json.Unmarshal(data, merged); err == nil {
			cfg = merged
		}
	}

	cfg.Subscriptions = normalizeSubscriptions(cfg.Subscriptions)
	cfg.applyBounds()

	cachedConfig.Store(cfg)
	return cfg
}

// cfWorkerIdx tracks round-robin index for Cloudflare Worker rotation.
var cfWorkerIdx atomic.Int32

// RewriteURL rewrites a target URL to go through a relay provider when
// cf_proxy_url is configured. Multiple relay URLs can be comma-separated
// for round-robin rotation — mix Cloudflare Workers
// (Sexlovr/vertex-proxy-worker), Railway
// (Sexlovr/vertex-proxy-railway) and Vercel
// (Sexlovr/vertex-proxy-vercel) deployments for IP-pool variety.
//
// A per-relay shared secret is supported by appending ?key=SECRET to the
// relay URL — it pairs with the relay's PROXY_KEY env:
//
//	https://relay/?key=SECRET  →  https://relay/proxy?url=<target>&key=SECRET
//
// Query-param target mode is used because Vercel decodes encoded path
// segments before routing; Cloudflare Workers and the Railway node relay
// both accept /proxy?url= as well. Returns the original URL unchanged
// when cf_proxy_url is empty.
func RewriteURL(target string) string {
	cfg := Load()
	if cfg.CFProxyURL == "" {
		return target
	}
	workers := splitAndClean(cfg.CFProxyURL, ",")
	if len(workers) == 0 {
		return target
	}
	idx := int(cfWorkerIdx.Add(1)) % len(workers)
	worker := workers[idx]

	// The special entry "direct" sends this request straight from the
	// host's own IP — mixing it into the list runs the Space IP and the
	// relay IP pools CONCURRENTLY (round-robin), doubling the distinct
	// quota pools. Example:
	//   "https://relay1.dev,direct,https://relay2.dev"
	if strings.EqualFold(strings.TrimSpace(worker), "direct") {
		return target
	}

	if !startsWith(worker, "http") {
		worker = "https://" + worker
	}

	// Split an optional ?key= secret off the relay base URL.
	proxyKey := ""
	if u, err := url.Parse(worker); err == nil && u.Query().Get("key") != "" {
		proxyKey = u.Query().Get("key")
		q := u.Query()
		q.Del("key")
		u.RawQuery = ""
		if enc := q.Encode(); enc != "" {
			u.RawQuery = enc
		}
		worker = u.String()
	}

	// Trim any trailing slash — "relay//proxy?..." is a different route.
	worker = strings.TrimRight(worker, "/")

	rewritten := worker + "/proxy?url=" + urlQueryEscape(target)
	if proxyKey != "" {
		rewritten += "&key=" + url.QueryEscape(proxyKey)
	}
	return rewritten
}

func splitAndClean(s, sep string) []string {
	parts := split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = trimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func split(s, sep string) []string {
	return strings.Split(s, sep)
}

func trimSpace(s string) string {
	return strings.TrimSpace(s)
}

func startsWith(s, prefix string) bool {
	return strings.HasPrefix(s, prefix)
}

func urlQueryEscape(s string) string {
	return url.QueryEscape(s)
}

func (c *AppConfig) applyBounds() {
	// With a persistent /data volume, route default relative dirs there so
	// error dumps and logs survive rebuilds too.
	if data := DataDir(); data != "" {
		if c.ErrorDir == "" || c.ErrorDir == "errors" {
			c.ErrorDir = filepath.Join(data, "errors")
		}
		if c.LogDir == "" || c.LogDir == "logs" {
			c.LogDir = filepath.Join(data, "logs")
		}
	}
	if c.PortAPI == 0 {
		c.PortAPI = 7860
	}
	if c.MaxRetries < 0 {
		c.MaxRetries = 10
	}
	if c.MaxN < 1 {
		c.MaxN = 8
	}
	if c.ParallelNodeTopK < 1 {
		c.ParallelNodeTopK = 8
	}
	if c.ParallelPoolSize < 1 {
		c.ParallelPoolSize = 1
	}
	if c.ParallelPoolMaxSize < 1 {
		c.ParallelPoolMaxSize = 1
	}
	if c.ParallelPoolSize > c.ParallelPoolMaxSize {
		c.ParallelPoolSize = c.ParallelPoolMaxSize
	}
	if c.Anti429Target == "" {
		c.Anti429Target = "system"
	}
	if c.Anti429Target != "system" && c.Anti429Target != "user" {
		c.Anti429Target = "system"
	}
	if c.TorCopies < 1 {
		c.TorCopies = 1
	}
	if c.TorCopies > 8 {
		c.TorCopies = 8
	}
}

func normalizeSubscriptions(subs []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(subs))
	for _, s := range subs {
		if s == nil {
			continue
		}
		url, _ := s["url"].(string)
		if url == "" {
			continue
		}
		out = append(out, s)
	}
	return out
}

func InvalidateCache() {
	cachedConfig.Store(nil)
}

func EnsureAdminPassword() string {
	if env := os.Getenv("ADMIN_PASSWORD"); env != "" {
		return env
	}
	cfg := Load()
	if cfg.AdminPassword != "" {
		return cfg.AdminPassword
	}

	newPw := randomPassword(12)
	merged := *cfg
	merged.AdminPassword = newPw
	if err := writeConfigJSON(&merged); err == nil {
		InvalidateCache()
	}
	return newPw
}

func SaveConfig(cfg *AppConfig) error {
	if err := writeConfigJSON(cfg); err != nil {
		return err
	}
	InvalidateCache()
	return nil
}

func writeConfigJSON(cfg *AppConfig) error {
	if err := os.MkdirAll(Dir(), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := ConfigFile() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, ConfigFile())
}

// randomPassword mints an n-char admin password from the 62-char
// alphanumeric alphabet using crypto/rand. The previous implementation
// seeded an LCG from time.Now().UnixNano() — two Space boots within the
// same nanosecond-granularity window produced correlated passwords, and
// the LCG state was fully predictable from a single observed character
// stream. Admin credentials need a real CSPRNG.
func randomPassword(n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand only fails when the OS entropy source is broken;
		// fall back to time-seeded material rather than refuse to boot.
		t := time.Now().UnixNano()
		for i := range b {
			t = t*6364136223846793005 + 1442695040888963407
			b[i] = alphabet[uint64(t>>33)%uint64(len(alphabet))]
		}
		return string(b)
	}
	for i, v := range b {
		b[i] = alphabet[int(v)%len(alphabet)]
	}
	return string(b)
}

type ModelsFile struct {
	Models   []string          `json:"models"`
	AliasMap map[string]string `json:"alias_map"`
}

func LoadModels() *ModelsFile {
	if m := cachedModels.Load(); m != nil {
		return m
	}
	m := loadModelsFile()
	cachedModels.Store(m)
	return m
}

func loadModelsFile() *ModelsFile {
	mf := &ModelsFile{
		Models:   defaultModels(),
		AliasMap: map[string]string{},
	}
	data, err := os.ReadFile(ModelsFilePath())
	if err != nil {
		return mf
	}
	loaded := &ModelsFile{}
	if err := json.Unmarshal(data, loaded); err != nil {
		return mf
	}
	if len(loaded.Models) > 0 {
		mf.Models = loaded.Models
	}
	if loaded.AliasMap != nil {
		mf.AliasMap = loaded.AliasMap
	}
	return mf
}

func InvalidateModelsCache() {
	cachedModels.Store(nil)
}

func DefaultModels() []string { return defaultModels() }

func defaultModels() []string {
	return []string{
		"gemini-3.5-flash",
		"gemini-2.5-flash",
		"gemini-2.5-pro",
		"gemini-2.5-flash-lite",
		"gemini-2.5-flash-image",
		"gemini-3-flash-preview",
		"gemini-3.1-flash-lite",
		"gemini-3.1-pro-preview",
		"gemini-3.1-flash-image",
		"gemini-3-pro-image",
		"gemini-3.1-flash-tts-preview",
	}
}

func SaveModelsFile(m *ModelsFile) error {
	if err := os.MkdirAll(Dir(), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := ModelsFilePath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, ModelsFilePath()); err != nil {
		return err
	}
	InvalidateModelsCache()
	return nil
}

func ResolveAlias(name string) string {
	mf := LoadModels()
	if mf.AliasMap == nil {
		return name
	}
	for k, v := range mf.AliasMap {
		if equalFoldASCII(k, name) {
			return v
		}
	}
	return name
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if x >= 'A' && x <= 'Z' {
			x += 'a' - 'A'
		}
		if y >= 'A' && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}

func (c *AppConfig) String() string {
	return fmt.Sprintf("config{port=%d debug=%v maxRetries=%d maxN=%d topK=%d poolEnabled=%v forceNonStream=%v}",
		c.PortAPI, c.Debug, c.MaxRetries, c.MaxN, c.ParallelNodeTopK, c.ParallelPoolEnabled, c.ForceNonStream)
}

// RelayURLFor rewrites a target through ONE specific relay base URL
// (query mode, optional embedded ?key= secret). Used by relay racing to
// pin a probe's recaptcha mint and batchGraphql POST to the same relay.
func RelayURLFor(relayBase, target string) string {
	worker := strings.TrimSpace(relayBase)
	if worker == "" || strings.EqualFold(worker, "direct") {
		return target
	}
	if !startsWith(worker, "http") {
		worker = "https://" + worker
	}
	proxyKey := ""
	if u, err := url.Parse(worker); err == nil && u.Query().Get("key") != "" {
		proxyKey = u.Query().Get("key")
		q := u.Query()
		q.Del("key")
		u.RawQuery = ""
		if enc := q.Encode(); enc != "" {
			u.RawQuery = enc
		}
		worker = u.String()
	}
	worker = strings.TrimRight(worker, "/")
	rewritten := worker + "/proxy?url=" + urlQueryEscape(target)
	if proxyKey != "" {
		rewritten += "&key=" + url.QueryEscape(proxyKey)
	}
	return rewritten
}
