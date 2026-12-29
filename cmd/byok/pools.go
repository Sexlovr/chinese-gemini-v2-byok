package main

// Dynamic key pools for the admin dashboard: one client-facing key served
// by N upstream Vertex express keys, managed at runtime via /admin.
// Per pool: round-robin (or random) selection among HEALTHY keys, optional
// retry-on-error with jittered backoff, optional race mode (RaceWidth
// concurrent requests, first 200 wins). Per-key 429 cooldown, 5-failure
// death, auto-recovery on success. State persists to
// <DATA_DIR>/byok-state.json.

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// ---------- request-context plumbing ----------

type ctxPoolKey struct{}

func withPool(r *http.Request, dp *DynamicPool) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), ctxPoolKey{}, dp))
}

func dpFrom(r *http.Request) *DynamicPool {
	if dp, ok := r.Context().Value(ctxPoolKey{}).(*DynamicPool); ok {
		return dp
	}
	return nil
}

// ---------- shared single upstream attempt ----------

// doUpstream performs ONE upstream POST with the given key. Tor-aware.
// Vertex + tor fronts: races ALL fronts (first 200 wins); AI Studio dials
// direct — detected by the AI-Studio URL prefix.
func doUpstream(url string, raw []byte, stream bool, key string) (*upResult, error) {
	if fronts := activeTorFronts(); len(fronts) > 0 && !strings.HasPrefix(url, aiStudioBase) {
		res, via := torFrontRace(fronts, url, raw, key)
		if res == nil {
			return nil, errors.New("tor fronts: every front errored")
		}
		res.via = via
		res.keyLabel = keyLabel(key)
		return res, nil
	}
	req, err := http.NewRequest("POST", url, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("x-goog-api-key", key)
	req.Header.Set("Content-Type", "application/json")
	hc := upHTTP()
	via := "direct"
	if tor != nil {
		tor.rotateNewnym() // floor-limited; per-connection SOCKS identity does the real rotation
		hc = tor.client
		via = "socks-tor"
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, err
	}
	lbl := keyLabel(key)
	if resp.StatusCode == 200 {
		return &upResult{status: 200, resp: resp, keyLabel: lbl, via: via}, nil
	}
	sniff, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	// AI Studio occasionally returns 503 WITH the completed answer in the
	// body — salvage it as a 200 (same behavior as the static pool path).
	if bodyHasCandidates(sniff) {
		return &upResult{status: 200, resp: synthOKResponse(sniff), keyLabel: lbl, via: via}, nil
	}
	return &upResult{status: resp.StatusCode, body: sniff, keyLabel: lbl, via: via}, nil
}

func jitterSleep(base time.Duration) {
	if base < 0 {
		base = 0
	}
	time.Sleep(base + time.Duration(rand.Int63n(int64(base)+1)))
}

// maskKey renders the display label: provider + last 4 chars ("vr:ABCD").
func maskKey(k string) string {
	return keyLabel(k)
}

// ---------- pool config & runtime ----------

type PoolConfig struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	ClientKey    string   `json:"clientKey"`
	UpstreamKeys []string `json:"upstreamKeys"`
	RoundRobin   bool     `json:"roundRobin"`
	RetryOnError bool     `json:"retryOnError"`
	MaxRetries   int      `json:"maxRetries"`
	RaceMode     bool     `json:"raceMode"`
	RaceWidth    int      `json:"raceWidth"`
	CooldownMin  int      `json:"cooldownMinutes"`
}

func (c PoolConfig) sanitized() PoolConfig {
	if c.MaxRetries < 1 {
		c.MaxRetries = 1
	}
	if c.MaxRetries > 10 {
		c.MaxRetries = 10
	}
	if c.RaceWidth < 2 {
		c.RaceWidth = 2
	}
	if c.RaceWidth > 8 {
		c.RaceWidth = 8
	}
	if c.CooldownMin < 1 {
		c.CooldownMin = 1
	}
	if c.CooldownMin > 1440 {
		c.CooldownMin = 1440
	}
	return c
}

type KeyStat struct {
	Failures      int
	QuotaHits     int
	Dead          bool
	CooldownUntil time.Time
	LastError     string
	LastUsed      time.Time
}

type DynamicPool struct {
	mu    sync.Mutex
	cfg   PoolConfig
	stats map[string]*KeyStat
	robin int
}

func newDynamicPool(cfg PoolConfig) *DynamicPool {
	cfg = cfg.sanitized()
	dp := &DynamicPool{cfg: cfg, stats: map[string]*KeyStat{}}
	for _, k := range cfg.UpstreamKeys {
		dp.stats[k] = &KeyStat{}
	}
	return dp
}

// pickOne selects the next serving key: round-robin or random, healthy only.
func (dp *DynamicPool) pickOne() string {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	now := time.Now()
	var eligible []string
	for _, k := range dp.cfg.UpstreamKeys {
		st := dp.stats[k]
		if st == nil || st.Dead || st.CooldownUntil.After(now) {
			continue
		}
		eligible = append(eligible, k)
	}
	if len(eligible) == 0 {
		return ""
	}
	var pick string
	if dp.cfg.RoundRobin {
		pick = eligible[dp.robin%len(eligible)]
		dp.robin++
	} else {
		pick = eligible[rand.Intn(len(eligible))]
	}
	if st := dp.stats[pick]; st != nil {
		st.LastUsed = now
	}
	return pick
}

// pickRace selects up to width distinct healthy keys, window-rotated.
func (dp *DynamicPool) pickRace(width int) []string {
	dp.mu.Lock()
	now := time.Now()
	var eligible []string
	for _, k := range dp.cfg.UpstreamKeys {
		st := dp.stats[k]
		if st == nil || st.Dead || st.CooldownUntil.After(now) {
			continue
		}
		eligible = append(eligible, k)
	}
	var off int
	if len(eligible) > 0 {
		off = dp.robin % len(eligible)
		dp.robin++
	}
	dp.mu.Unlock()

	if len(eligible) <= width {
		return eligible
	}
	out := make([]string, 0, width)
	for i := 0; i < width; i++ {
		out = append(out, eligible[(off+i)%len(eligible)])
	}
	return out
}

// pickFallback returns the non-dead key whose cooldown ends soonest — used
// when everything is cooling so the retry loop can still catch burst-admits.
func (dp *DynamicPool) pickFallback() string {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	var best string
	var bestUntil time.Time
	first := true
	for _, k := range dp.cfg.UpstreamKeys {
		st := dp.stats[k]
		if st == nil || st.Dead {
			continue
		}
		if first || st.CooldownUntil.Before(bestUntil) {
			best, bestUntil, first = k, st.CooldownUntil, false
		}
	}
	return best
}

func (dp *DynamicPool) markSuccess(key string) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if st := dp.stats[key]; st != nil {
		st.Failures = 0
		st.CooldownUntil = time.Time{}
		st.LastError = ""
	}
}

func (dp *DynamicPool) markQuota(key string) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if st := dp.stats[key]; st != nil {
		st.QuotaHits++
		st.CooldownUntil = time.Now().Add(time.Duration(dp.cfg.CooldownMin) * time.Minute)
		st.LastError = "quota (cooldown)"
	}
}

func (dp *DynamicPool) markFail(key, msg string) {
	dp.mu.Lock()
	defer dp.mu.Unlock()
	if st := dp.stats[key]; st != nil {
		st.Failures++
		st.LastError = truncateStr(msg, 120)
		if st.Failures >= 5 {
			st.Dead = true
		}
	}
}

func truncateStr(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// ---------- serving: race & sequential ----------

type raceOutcome struct {
	res *upResult
	err error
	key string
}

// raceOnce fires one request per key concurrently; the first 200 wins and
// latecomers are drained in the background so their bodies don't leak.
// Each key dials its OWN provider endpoint (mixed vr:/ai: pools in one race).
// EVERY non-winning outcome's body is closed — both the ones collected in
// fails (their status was already sniffed into res.body, so the stream is
// fully consumed by the caller) and the latecomers drained here.
func raceOnce(model, action string, raw []byte, stream bool, keys []string) (*upResult, string, []raceOutcome) {
	closeOutcome := func(o raceOutcome) {
		if o.res != nil && o.res.resp != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(o.res.resp.Body, 1<<20))
			_ = o.res.resp.Body.Close()
			o.res.resp = nil // caller uses res.body for non-200s — no double-close
		}
	}
	ch := make(chan raceOutcome, len(keys))
	for _, k := range keys {
		go func(k string) {
			p, bare := resolveProvider(k)
			r, e := doUpstream(providerURL(p, model, action, stream), raw, stream, bare)
			ch <- raceOutcome{res: r, err: e, key: k}
		}(k)
	}
	var fails []raceOutcome
	for i := 0; i < len(keys); i++ {
		o := <-ch
		if o.err == nil && o.res != nil && o.res.status == 200 {
			go func(n int) {
				for j := 0; j < n; j++ {
					closeOutcome(<-ch)
				}
			}(len(keys) - i - 1)
			return o.res, o.key, fails
		}
		closeOutcome(o) // failed before the winner — release its connection NOW
		fails = append(fails, o)
	}
	return nil, "", fails
}

// serve executes one client request through this pool's keys and settings.
// Each key routes to its own provider (vr:/ai: tags or auto-detection).
func (dp *DynamicPool) serve(model, action string, raw []byte, stream bool) (*upResult, error) {
	attempts := 1
	if dp.cfg.RetryOnError {
		attempts = dp.cfg.MaxRetries
	}

	if dp.cfg.RaceMode {
		for round := 0; round < attempts; round++ {
			keys := dp.pickRace(dp.cfg.RaceWidth)
			if len(keys) == 0 {
				return &upResult{status: 429, body: poolErrJSON("all upstream keys cooling or dead")}, nil
			}
			w, wk, fails := raceOnce(model, action, raw, stream, keys)
			if wk != "" {
				dp.markSuccess(wk)
				return w, nil
			}
			for _, o := range fails {
				if o.err != nil || o.res == nil {
					continue
				}
				// wrong-endpoint 403: flip the key's auto-detected provider and
				// don't count it against the key — later rounds re-route.
				if p, bareK, tagged := routeKey(o.key); !tagged {
					if flip := detectWrongProvider(o.res.status, string(o.res.body), p); flip != "" {
						byokProv.Store(bareK, flip)
						continue
					}
				}
				bodyLow := strings.ToLower(string(o.res.body))
				if o.res.status == 429 || strings.Contains(bodyLow, "quota") {
					dp.markQuota(o.key)
				} else {
					dp.markFail(o.key, string(o.res.body))
				}
			}
			if round < attempts-1 {
				jitterSleep(time.Duration(300*(round+1)) * time.Millisecond)
			}
		}
		return &upResult{status: 502, body: poolErrJSON("race rounds exhausted")}, nil
	}

	// sequential: round-robin / random pick + retry
	for i := 0; i < attempts; i++ {
		k := dp.pickOne()
		if k == "" {
			k = dp.pickFallback() // all cooling — best-effort, closest to recovery
			if k == "" {
				return &upResult{status: 429, body: poolErrJSON("all upstream keys cooling or dead")}, nil
			}
		}
		p, bare := resolveProvider(k)
		res, err := doUpstream(providerURL(p, model, action, stream), raw, stream, bare)
		if err != nil {
			if i < attempts-1 {
				jitterSleep(time.Duration(500*(i+1)) * time.Millisecond)
				continue
			}
			b, _ := json.Marshal(map[string]string{"message": "pool: upstream network error: " + err.Error()})
			return &upResult{status: 502, body: append([]byte(`{"error":`), append(b, '}')...)}, nil
		}
		if res.status == 200 {
			dp.markSuccess(k)
			return res, nil
		}
		// wrong-endpoint 403 on an untagged key: flip its provider and retry
		// IMMEDIATELY on the right one — never count this against the key (the
		// old code markFail'd here, which killed AI Studio keys after 5 calls
		// and left the pool answering "all cooling or dead").
		if _, bareK, tagged := routeKey(k); !tagged {
			if flip := detectWrongProvider(res.status, string(res.body), p); flip != "" {
				byokProv.Store(bareK, flip)
				res2, err2 := doUpstream(providerURL(flip, model, action, stream), raw, stream, bareK)
				if err2 == nil && res2.status == 200 {
					dp.markSuccess(k)
					return res2, nil
				}
				if err2 == nil {
					res, err = res2, nil // fall through with the corrected attempt's result
				}
			}
		}
		bodyLow := strings.ToLower(string(res.body))
		isQuota := res.status == 429 || strings.Contains(bodyLow, "quota")
		if retryable(res.status, string(res.body)) && i < attempts-1 {
			if isQuota {
				dp.markQuota(k)
			}
			jitterSleep(time.Duration(500*(i+1)) * time.Millisecond)
			continue
		}
		if isQuota {
			dp.markQuota(k)
		} else {
			dp.markFail(k, string(res.body))
		}
		return res, nil
	}
	return &upResult{status: 502, body: poolErrJSON("retries exhausted")}, nil
}

func poolErrJSON(msg string) []byte {
	b, _ := json.Marshal(map[string]string{"message": msg})
	return append([]byte(`{"error":`), append(b, '}')...)
}

// ---------- manager: persistence, sessions, admin auth ----------

type stateFile struct {
	Salt      string           `json:"salt"`
	AdminHash string           `json:"adminHash"`
	Pools     []PoolConfig     `json:"pools"`
	Settings  *RuntimeSettings `json:"settings,omitempty"`
}

type loginBucket struct {
	count int
	reset time.Time
}

type Manager struct {
	mu        sync.Mutex
	path      string
	salt      string
	adminHash string
	pools     []*DynamicPool
	sessions  map[string]time.Time
	logins    map[string]*loginBucket

	settings RuntimeSettings
	hasSaved bool // settings ever saved via the dashboard
}

func hashPassword(salt, pw string) string {
	h := sha256.Sum256([]byte(salt + ":" + pw))
	return hex.EncodeToString(h[:])
}

func genPassword() string {
	const cs = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ23456789"
	b := make([]byte, 16)
	_, _ = crand.Read(b)
	out := make([]byte, 16)
	for i := range b {
		out[i] = cs[int(b[i])%len(cs)]
	}
	return string(out)
}

func genToken() string {
	b := make([]byte, 24)
	_, _ = crand.Read(b)
	return hex.EncodeToString(b)
}

func loadManager(dataDir string) (*Manager, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		// /data not writable (no volume attached / read-only fs) — fall back to
		// a writable temp dir instead of crashing the whole container at boot.
		fallback := filepath.Join(os.TempDir(), "byok-data")
		if err2 := os.MkdirAll(fallback, 0o700); err2 != nil {
			return nil, err
		}
		dataDir = fallback
		log.Printf("[byok] DATA_DIR not writable — using %s (pool state is EPHEMERAL, attach a volume)", fallback)
	}
	path := filepath.Join(dataDir, "byok-state.json")
	m := &Manager{
		path:     path,
		sessions: map[string]time.Time{},
		logins:   map[string]*loginBucket{},
	}
	if raw, err := os.ReadFile(path); err == nil {
		var st stateFile
		if json.Unmarshal(raw, &st) == nil {
			m.salt = st.Salt
			m.adminHash = st.AdminHash
			for _, cfg := range st.Pools {
				m.pools = append(m.pools, newDynamicPool(cfg))
			}
			if st.Settings != nil {
				m.settings = *st.Settings
				m.hasSaved = true
			}
		}
	}
	if m.salt == "" {
		m.salt = genToken()
	}
	m.mu.Lock()
	pw := os.Getenv("ADMIN_PASSWORD")
	if pw == "" {
		pw = "admin123"
	}
	m.adminHash = hashPassword(m.salt, pw)
	m.saveLocked()
	m.mu.Unlock()
	return m, nil
}

func (m *Manager) saveLocked() {
	st := stateFile{Salt: m.salt, AdminHash: m.adminHash}
	for _, dp := range m.pools {
		st.Pools = append(st.Pools, dp.cfg)
	}
	if m.hasSaved {
		s := m.settings
		st.Settings = &s
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(m.path, raw, 0o600)
}

func (m *Manager) Find(clientKey string) *DynamicPool {
	if clientKey == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, dp := range m.pools {
		if dp.cfg.ClientKey == clientKey {
			return dp
		}
	}
	return nil
}

func (m *Manager) hasPools() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pools) > 0
}

func (m *Manager) counts() (pools, keys int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	pools = len(m.pools)
	for _, dp := range m.pools {
		keys += len(dp.cfg.UpstreamKeys)
	}
	return
}

// upsertPool creates or updates a pool. On update, empty UpstreamKeys keeps
// the existing key set (so the dashboard never needs to re-enter secrets).
func (m *Manager) upsertPool(cfg PoolConfig) (string, error) {
	cfg = cfg.sanitized()
	if cfg.Name == "" {
		cfg.Name = "pool"
	}
	if cfg.ClientKey == "" {
		return "", errors.New("clientKey is required")
	}
	if len(cfg.ClientKey) < 8 {
		return "", errors.New("clientKey must be at least 8 characters")
	}
	if strings.ContainsAny(cfg.ClientKey, " \t\r\n") {
		return "", errors.New("clientKey must not contain whitespace")
	}
	if looksLikeUpstreamKey(cfg.ClientKey) {
		return "", errors.New("clientKey must not look like an upstream key (AQ./AIza prefix)")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// update path: keep existing upstream keys when none provided
	if cfg.ID != "" {
		for _, dp := range m.pools {
			if dp.cfg.ID == cfg.ID {
				if len(cfg.UpstreamKeys) == 0 {
					cfg.UpstreamKeys = dp.cfg.UpstreamKeys
				}
				break
			}
		}
	}

	seen := map[string]bool{}
	var keys []string
	for _, k := range cfg.UpstreamKeys {
		k = strings.TrimSpace(k)
		if k == "" || seen[k] {
			continue
		}
		seen[k] = true
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return "", errors.New("at least one upstream key is required")
	}
	cfg.UpstreamKeys = keys

	for _, dp := range m.pools {
		if dp.cfg.ClientKey == cfg.ClientKey && dp.cfg.ID != cfg.ID {
			return "", errors.New("clientKey already used by another pool")
		}
	}

	if cfg.ID == "" {
		cfg.ID = "p" + genToken()[:8]
		m.pools = append(m.pools, newDynamicPool(cfg))
		m.saveLocked()
		return cfg.ID, nil
	}
	for i, dp := range m.pools {
		if dp.cfg.ID == cfg.ID {
			ndp := newDynamicPool(cfg)
			dp.mu.Lock()
			for _, k := range cfg.UpstreamKeys {
				if st, ok := dp.stats[k]; ok {
					ndp.stats[k] = st
				}
			}
			dp.mu.Unlock()
			m.pools[i] = ndp
			m.saveLocked()
			return cfg.ID, nil
		}
	}
	return "", errors.New("pool id not found")
}

func (m *Manager) deletePool(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, dp := range m.pools {
		if dp.cfg.ID == id {
			m.pools = append(m.pools[:i], m.pools[i+1:]...)
			m.saveLocked()
			return true
		}
	}
	return false
}

func (m *Manager) resetPool(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, dp := range m.pools {
		if dp.cfg.ID == id {
			dp.mu.Lock()
			for _, st := range dp.stats {
				*st = KeyStat{}
			}
			dp.mu.Unlock()
			return true
		}
	}
	return false
}

// ---------- views (masked) ----------

type keyView struct {
	Key              string `json:"key"`
	State            string `json:"state"`
	QuotaHits        int    `json:"quotaHits"`
	Failures         int    `json:"failures"`
	CooldownRemainMs int64  `json:"cooldownRemainMs"`
	LastError        string `json:"lastError"`
}

type poolView struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	ClientKey    string    `json:"clientKey"`
	KeyCount     int       `json:"keyCount"`
	Healthy      int       `json:"healthy"`
	RoundRobin   bool      `json:"roundRobin"`
	RetryOnError bool      `json:"retryOnError"`
	MaxRetries   int       `json:"maxRetries"`
	RaceMode     bool      `json:"raceMode"`
	RaceWidth    int       `json:"raceWidth"`
	CooldownMin  int       `json:"cooldownMinutes"`
	Keys         []keyView `json:"keys"`
}

func (m *Manager) poolViews() []poolView {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	var out []poolView
	for _, dp := range m.pools {
		dp.mu.Lock()
		v := poolView{
			ID: dp.cfg.ID, Name: dp.cfg.Name, ClientKey: dp.cfg.ClientKey,
			KeyCount:   len(dp.cfg.UpstreamKeys),
			RoundRobin: dp.cfg.RoundRobin, RetryOnError: dp.cfg.RetryOnError,
			MaxRetries: dp.cfg.MaxRetries, RaceMode: dp.cfg.RaceMode,
			RaceWidth: dp.cfg.RaceWidth, CooldownMin: dp.cfg.CooldownMin,
		}
		for _, k := range dp.cfg.UpstreamKeys {
			st := dp.stats[k]
			if st == nil {
				st = &KeyStat{}
			}
			kv := keyView{Key: maskKey(k), QuotaHits: st.QuotaHits, Failures: st.Failures, LastError: st.LastError}
			switch {
			case st.Dead:
				kv.State = "dead"
			case st.CooldownUntil.After(now):
				kv.State = "cooling"
				kv.CooldownRemainMs = st.CooldownUntil.Sub(now).Milliseconds()
			default:
				kv.State = "healthy"
			}
			v.Keys = append(v.Keys, kv)
			if kv.State == "healthy" {
				v.Healthy++
			}
		}
		dp.mu.Unlock()
		out = append(out, v)
	}
	return out
}

// ---------- sessions & login rate limit ----------

func (m *Manager) newSession() string {
	tok := genToken()
	m.mu.Lock()
	m.sessions[tok] = time.Now().Add(24 * time.Hour)
	now := time.Now()
	for t, exp := range m.sessions {
		if now.After(exp) {
			delete(m.sessions, t)
		}
	}
	m.mu.Unlock()
	return tok
}

func (m *Manager) validSession(tok string) bool {
	if tok == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	exp, ok := m.sessions[tok]
	return ok && time.Now().Before(exp)
}

func (m *Manager) allowLogin(ip string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for other, b := range m.logins {
		if now.After(b.reset) {
			delete(m.logins, other) // purge stale buckets (map growth cap)
		}
	}
	b := m.logins[ip]
	if b == nil || time.Now().After(b.reset) {
		m.logins[ip] = &loginBucket{count: 1, reset: time.Now().Add(5 * time.Minute)}
		return true
	}
	b.count++
	return b.count <= 5
}

func (m *Manager) checkPassword(pw string) bool {
	m.mu.Lock()
	salt, hash := m.salt, m.adminHash
	m.mu.Unlock()
	got := hashPassword(salt, pw)
	return subtle.ConstantTimeCompare([]byte(got), []byte(hash)) == 1
}

func (m *Manager) setPassword(pw string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.adminHash = hashPassword(m.salt, pw)
	m.saveLocked()
}

// ---------- dashboard runtime settings ----------

// RuntimeSettings — live controls from /admin: tor-front routing + race
// copies + upstream deadline. Persisted in byok-state.json so they survive
// redeploys; saved values override the env defaults (TOR_PROXY_URL /
// TOR_COPIES / REQUEST_TIMEOUT_SECONDS only seed the boot state).
type RuntimeSettings struct {
	TorEnabled bool   `json:"torEnabled"`
	TorFronts  string `json:"torFronts"`  // comma/newline list; ?key=SECRET per entry
	TorCopies  int    `json:"torCopies"`  // racing copies per front (1-8)
	TimeoutSec int    `json:"timeoutSec"` // upstream header-wait deadline (30-600s)
}

func (s RuntimeSettings) normalized() RuntimeSettings {
	if s.TorCopies < 1 {
		s.TorCopies = 3
	}
	if s.TorCopies > 8 {
		s.TorCopies = 8
	}
	if s.TimeoutSec == 0 {
		s.TimeoutSec = int(upstreamTimeoutSec.Load()) // unset = keep current
	}
	if s.TimeoutSec < 30 {
		s.TimeoutSec = 30
	}
	if s.TimeoutSec > 600 {
		s.TimeoutSec = 600
	}
	return s
}

// applyRuntimeSettings swaps the live tor-front set and upstream deadline.
// TorEnabled=false keeps the saved URL list but routes everything direct.
func applyRuntimeSettings(s RuntimeSettings) {
	s = s.normalized()
	setUpstreamTimeout(s.TimeoutSec)
	var list []torFront
	if s.TorEnabled {
		list = parseTorFrontList(s.TorFronts, s.TorCopies)
	}
	setTorFronts(list)
}

// settingsSnapshot returns the persisted dashboard settings.
func (m *Manager) settingsSnapshot() RuntimeSettings {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.settings
}

func (m *Manager) hasSettings() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hasSaved
}

// liveSettings returns what the settings FORM should prefill: saved settings
// when they exist, otherwise the current boot state (env fronts + deadline).
func (m *Manager) liveSettings() RuntimeSettings {
	m.mu.Lock()
	saved, has := m.settings, m.hasSaved
	m.mu.Unlock()
	if has {
		return saved
	}
	urls := torFrontURLs()
	copies := 3
	if len(urls) > 0 {
		if c := len(activeTorFronts()) / len(urls); c > 0 {
			copies = c
		}
	}
	return RuntimeSettings{
		TorEnabled: len(activeTorFronts()) > 0,
		TorFronts:  strings.Join(urls, ", "),
		TorCopies:  copies,
		TimeoutSec: int(upstreamTimeoutSec.Load()),
	}
}

// updateSettings persists, applies live, and returns the normalized result.
func (m *Manager) updateSettings(s RuntimeSettings) RuntimeSettings {
	s = s.normalized()
	m.mu.Lock()
	m.settings = s
	m.hasSaved = true
	m.saveLocked()
	m.mu.Unlock()
	applyRuntimeSettings(s)
	return s
}
