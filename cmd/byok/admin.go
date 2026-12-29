package main

// Admin dashboard: session auth, dynamic key pools CRUD, stats.
// Security: password hash + salt (constant-time compare), HttpOnly+Secure+
// SameSite=Strict session cookie, login rate limit (5/5min per IP),
// masked upstream keys in every view, no-store cache headers, CSP +
// X-Frame-Options on the HTML, JSON-only 401s for the API.

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

var (
	mgr         *Manager
	reqTotal    atomic.Int64
	loginOKs    atomic.Int64
	loginReject atomic.Int64
	startTime   = time.Now()
)

const sessionCookie = "byok_admin"

func clientIP(r *http.Request) string {
	// Last XFF hop = appended by the closest trusted proxy (Railway) —
	// client-supplied spoofed hops appear before it, never after.
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		parts := strings.Split(xff, ",")
		return strings.TrimSpace(parts[len(parts)-1])
	}
	if rip := strings.TrimSpace(r.Header.Get("X-Real-Ip")); rip != "" {
		return rip
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func isHTTPS(r *http.Request) bool {
	return r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func secHeaders(h http.Header) {
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Cache-Control", "no-store")
}

func adminErr(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	secHeaders(w.Header())
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func adminOK(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	secHeaders(w.Header())
	_ = json.NewEncoder(w).Encode(v)
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		adminErr(w, 400, "read body: "+err.Error())
		return false
	}
	if err := json.Unmarshal(raw, v); err != nil {
		adminErr(w, 400, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func adminPage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self'")
	secHeaders(w.Header())
	w.WriteHeader(200)
	_, _ = io.WriteString(w, dashboardHTML)
}

func adminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie(sessionCookie)
		if err != nil || !mgr.validSession(c.Value) {
			adminErr(w, 401, "not authenticated")
			return
		}
		next(w, r)
	}
}

func adminLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	ip := clientIP(r)
	var body struct {
		Password string `json:"password"`
	}
	if !readJSON(w, r, &body) {
		return
	}
	if !mgr.allowLogin(ip) {
		loginReject.Add(1)
		adminErr(w, 429, "too many attempts — wait 5 minutes")
		return
	}
	if !mgr.checkPassword(body.Password) {
		loginReject.Add(1)
		adminErr(w, 401, "wrong password")
		return
	}
	loginOKs.Add(1)
	tok := mgr.newSession()
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: tok, Path: "/",
		HttpOnly: true, Secure: isHTTPS(r), SameSite: http.SameSiteStrictMode,
		MaxAge: 86400,
	})
	adminOK(w, map[string]bool{"ok": true})
}

func adminLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: "", Path: "/",
		HttpOnly: true, Secure: isHTTPS(r), SameSite: http.SameSiteStrictMode,
		MaxAge: -1,
	})
	adminOK(w, map[string]bool{"ok": true})
}

func adminState(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		adminErr(w, 405, "GET only")
		return
	}
	poolsN, keysN := mgr.counts()
	v := map[string]any{
		"pools": mgr.poolViews(),
		"stats": map[string]any{
			"pools": poolsN, "keys": keysN, "models": len(modelList),
			"requests": reqTotal.Load(),
			"logins":   loginOKs.Load(), "loginRejects": loginReject.Load(),
			"uptimeSec": int64(time.Since(startTime).Seconds()),
		},
	}
	v["settings"] = mgr.liveSettings()
	v["lastRequests"] = traceViews()
	ti := map[string]any{}
	if tor != nil {
		ti["enabled"] = true
		ti["socks"] = tor.socksAddr
		ti["exitIP"] = tor.exitIP()
	}
	if fronts := activeTorFronts(); len(fronts) > 0 {
		ti["fronts"] = torFrontURLs()
		ti["frontCount"] = len(fronts)
		ti["vertexOnly"] = true
	}
	if len(ti) > 0 {
		v["tor"] = ti
	}
	adminOK(w, v)
}

func adminPoolUpsert(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	var q struct {
		ID              string `json:"id"`
		Name            string `json:"name"`
		ClientKey       string `json:"clientKey"`
		UpstreamKeys    string `json:"upstreamKeys"` // comma separated: key1,key2,key3
		RoundRobin      bool   `json:"roundRobin"`
		RetryOnError    bool   `json:"retryOnError"`
		MaxRetries      int    `json:"maxRetries"`
		RaceMode        bool   `json:"raceMode"`
		RaceWidth       int    `json:"raceWidth"`
		CooldownMinutes int    `json:"cooldownMinutes"`
	}
	if !readJSON(w, r, &q) {
		return
	}
	cfg := PoolConfig{
		ID: q.ID, Name: q.Name, ClientKey: q.ClientKey,
		UpstreamKeys: parseKeysVar(q.UpstreamKeys),
		RoundRobin:   q.RoundRobin, RetryOnError: q.RetryOnError, MaxRetries: q.MaxRetries,
		RaceMode: q.RaceMode, RaceWidth: q.RaceWidth, CooldownMin: q.CooldownMinutes,
	}
	id, err := mgr.upsertPool(cfg)
	if err != nil {
		adminErr(w, 400, err.Error())
		return
	}
	adminOK(w, map[string]string{"id": id})
}

func adminPoolDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	var q struct {
		ID string `json:"id"`
	}
	if !readJSON(w, r, &q) {
		return
	}
	if !mgr.deletePool(q.ID) {
		adminErr(w, 404, "pool not found")
		return
	}
	adminOK(w, map[string]bool{"ok": true})
}

func adminPoolReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	var q struct {
		ID string `json:"id"`
	}
	if !readJSON(w, r, &q) {
		return
	}
	if !mgr.resetPool(q.ID) {
		adminErr(w, 404, "pool not found")
		return
	}
	adminOK(w, map[string]bool{"ok": true})
}

// adminSettings applies runtime routing/timeout controls from the
// dashboard: tor fronts + race copies + upstream deadline — persisted and
// applied live, no redeploy.
func adminSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	var q RuntimeSettings
	if !readJSON(w, r, &q) {
		return
	}
	s := mgr.updateSettings(q)
	adminOK(w, map[string]any{"ok": true, "settings": s})
}

func adminPassword(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		adminErr(w, 405, "POST only")
		return
	}
	var q struct {
		Current string `json:"current"`
		Next    string `json:"next"`
	}
	if !readJSON(w, r, &q) {
		return
	}
	if !mgr.checkPassword(q.Current) {
		adminErr(w, 401, "current password wrong")
		return
	}
	if len(q.Next) < 8 {
		adminErr(w, 400, "new password must be at least 8 characters")
		return
	}
	mgr.setPassword(q.Next)
	adminOK(w, map[string]bool{"ok": true})
}

func splitComma(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
