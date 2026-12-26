package main

// Key pool with per-key state: 429-quota cooldown, failure counting,
// automatic recovery, round-robin among HEALTHY keys only.
//
// States per key:
//   - healthy: in rotation
//   - cooling: 429/quota hit — skipped until cooldown expires, then probe-eligible
//   - dead:    5 consecutive non-retryable failures (401/403-billing/404) — permanent skip

import (
	"sync"
	"time"
)

type keyState struct {
	key          string
	cooldownUntil time.Time
	failures     int       // consecutive failures (any kind)
	quotaHits    int       // total 429/quota events
	lastUsed     time.Time
	lastError    string
}

type keyPool struct {
	mu    sync.Mutex
	keys  []*keyState
	robin uint64
}

func newKeyPool(keys []string) *keyPool {
	p := &keyPool{keys: make([]*keyState, len(keys))}
	for i, k := range keys {
		p.keys[i] = &keyState{key: k}
	}
	return p
}

// pick returns the next HEALTHY key (round-robin among eligible), or "" if
// all keys are cooling/dead. A cooling key whose cooldown has EXPIRED becomes
// probe-eligible: it's returned (with cooldown cleared) so the next request
// tests whether it recovered (e.g. quota reset at midnight Pacific).
func (p *keyPool) pick() string {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	var candidates []*keyState
	for _, ks := range p.keys {
		if ks.failures >= 5 {
			continue // dead
		}
		if ks.cooldownUntil.After(now) {
			continue // still cooling
		}
		// cooldown expired (or never set) — eligible; clear stale cooldown
		ks.cooldownUntil = time.Time{}
		candidates = append(candidates, ks)
	}
	if len(candidates) == 0 {
		return ""
	}

	n := p.robin % uint64(len(candidates))
	p.robin++
	chosen := candidates[n]
	chosen.lastUsed = now
	return chosen.key
}

// markQuota records a 429/quota event: cooldown the key for the given duration.
func (p *keyPool) markQuota(key string, cooldown time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ks := range p.keys {
		if ks.key == key {
			ks.quotaHits++
			ks.cooldownUntil = time.Now().Add(cooldown)
			ks.lastError = "quota"
			break
		}
	}
}

// markFailure records a generic failure. 5 consecutive = dead (permanent skip).
func (p *keyPool) markFailure(key string, errMsg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ks := range p.keys {
		if ks.key == key {
			ks.failures++
			ks.lastError = errMsg
			break
		}
	}
}

// markSuccess resets a key's failure streak and cooldown (it worked).
func (p *keyPool) markSuccess(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, ks := range p.keys {
		if ks.key == key {
			ks.failures = 0
			ks.cooldownUntil = time.Time{}
			ks.lastError = ""
			break
		}
	}
}

// keyPreview masks a key for display: first 10 chars + ellipsis.
func keyPreview(k string) string {
	if len(k) > 10 {
		return k[:10] + "..."
	}
	return k
}

// stats returns a snapshot for /health and debugging.
func (p *keyPool) stats() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	out := make([]map[string]any, len(p.keys))
	for i, ks := range p.keys {
		state := "healthy"
		if ks.failures >= 5 {
			state = "dead"
		} else if ks.cooldownUntil.After(now) {
			state = "cooling"
		} else if !ks.cooldownUntil.IsZero() {
			state = "probe-eligible" // cooldown expired, awaiting test
		}
		entry := map[string]any{
			"key":    keyPreview(ks.key),
			"state":  state,
			"quotaHits": ks.quotaHits,
			"failures":  ks.failures,
		}
		if !ks.lastUsed.IsZero() {
			entry["lastUsed"] = ks.lastUsed.Format(time.RFC3339)
		}
		if ks.lastError != "" {
			entry["lastError"] = ks.lastError
		}
		if ks.cooldownUntil.After(now) {
			entry["cooldownRemaining"] = ks.cooldownUntil.Sub(now).String()
		}
		out[i] = entry
	}
	return out
}
