package main

// Tor URL-rewrite routing (imported from the railway branch's egressCandidates
// tor expansion + config.RelayURLFor semantics): public HTTPS tor-relay fronts
// listed in TOR_PROXY_URL. Each front is a URL-rewriting relay —
//
//	POST {front}/proxy?url={escaped-target}[&key={secret}]
//
// — that pipes the request through tor, rotating its exit IP per request
// (NEWNYM), so racing N copies through ONE front still races N distinct IP
// pools (unlike static relays, where copies would double-probe the same pool).
//
// Scope: VERTEX ONLY. AI Studio requests always dial direct — tor exits are
// frequently challenged/blocked against generativelanguage, and the direct
// path is already reliable there.
//
// Racing + retry: every vertex attempt fires ALL fronts (each URL ×
// TOR_COPIES) concurrently and keeps the FIRST 200 (or a salvaged
// error-body-with-candidates); losers are drained and discarded. The existing
// per-key retry ladder in postUpstream/doUpstream wraps this race unchanged —
// per-key failures rotate keys, retries re-race the fronts. Front candidates
// carry no cooldown/bench state on purpose: tor transient errors are
// circuit-rotation noise; the next request rides a fresh exit anyway.

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type torFront struct {
	base string // normalized, no trailing slash, ?key= split off
	key  string // optional front secret
	tag  string // "tor:host#N" — label for traces/logs
}

var torFronts []torFront

// initTorFronts parses TOR_PROXY_URL (comma list; each entry may carry
// ?key=SECRET) and expands each URL into TOR_COPIES racing candidates.
func initTorFronts() {
	raw := strings.TrimSpace(os.Getenv("TOR_PROXY_URL"))
	if raw == "" {
		return
	}
	copies := 3
	if v, err := strconv.Atoi(strings.TrimSpace(os.Getenv("TOR_COPIES"))); err == nil && v > 0 {
		copies = v
	}
	if copies < 1 {
		copies = 1
	}
	if copies > 8 {
		copies = 8
	}
	for _, w := range strings.Split(raw, ",") {
		w = strings.TrimSpace(w)
		if w == "" || strings.EqualFold(w, "direct") {
			continue
		}
		base, secret := splitFrontSecret(w)
		host := base
		if u, err := url.Parse(base); err == nil && u.Host != "" {
			host = u.Host
		}
		for i := 1; i <= copies; i++ {
			torFronts = append(torFronts, torFront{
				base: base,
				key:  secret,
				tag:  fmt.Sprintf("tor:%s#%d", host, i),
			})
		}
	}
}

// splitFrontSecret splits an optional ?key= secret off the front base URL and
// normalizes the scheme (railway RelayURLFor contract).
func splitFrontSecret(w string) (base, secret string) {
	if !strings.HasPrefix(w, "http://") && !strings.HasPrefix(w, "https://") {
		w = "https://" + w
	}
	if u, err := url.Parse(w); err == nil && u.Query().Get("key") != "" {
		secret = u.Query().Get("key")
		q := u.Query()
		q.Del("key")
		u.RawQuery = ""
		if enc := q.Encode(); enc != "" {
			u.RawQuery = enc
		}
		w = u.String()
	}
	return strings.TrimRight(w, "/"), secret
}

// torFrontURL rewrites target through a front: {base}/proxy?url={escaped}.
func torFrontURL(f torFront, target string) string {
	u := f.base + "/proxy?url=" + url.QueryEscape(target)
	if f.key != "" {
		u += "&key=" + url.QueryEscape(f.key)
	}
	return u
}

// torFrontsActive reports whether tor-front routing applies to a provider.
func torFrontsActive(provider string) bool {
	return provider == "vertex" && len(torFronts) > 0
}

// torFrontURLs returns the distinct front base URLs (for /health).
func torFrontURLs() []string {
	seen := map[string]bool{}
	var out []string
	for _, f := range torFronts {
		if !seen[f.base] {
			seen[f.base] = true
			out = append(out, f.base)
		}
	}
	return out
}

type frontOutcome struct {
	res *upResult
	via string
	err error
}

// frontFailRank orders failure informativeness: 4xx (0) beats 429 (1) beats
// 5xx (2) — the race's all-failed result should surface the error the retry
// ladder can act on, not a noise 429/502 from one flapping circuit.
func frontFailRank(o frontOutcome) int {
	if o.res == nil {
		return 3
	}
	switch {
	case o.res.status == 429:
		return 1
	case o.res.status >= 500:
		return 2
	default:
		return 0
	}
}

// torFrontRace fires every front concurrently; the first 200 (or a salvaged
// error-with-candidates body) wins — latecomers are drained in the background
// so their bodies don't leak. All-failed → the most informative failure.
// Returns (nil, "") only when every front hit a network error.
func torFrontRace(target string, raw []byte, apiKey string) (*upResult, string) {
	ch := make(chan frontOutcome, len(torFronts))
	for _, f := range torFronts {
		go func(f torFront) {
			req, err := http.NewRequest("POST", torFrontURL(f, target), bytes.NewReader(raw))
			if err != nil {
				ch <- frontOutcome{err: err}
				return
			}
			req.Header.Set("x-goog-api-key", apiKey)
			req.Header.Set("Content-Type", "application/json")
			// upClient dials the front DIRECTLY — the front itself is the tor
			// hop. ResponseHeaderTimeout (300s) still guards wedged fronts.
			resp, err := upClient.Do(req)
			if err != nil {
				ch <- frontOutcome{err: err}
				return
			}
			if resp.StatusCode == 200 {
				ch <- frontOutcome{res: &upResult{status: 200, resp: resp}, via: f.tag}
				return
			}
			sniff, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			if bodyHasCandidates(sniff) { // 503-with-answer salvage, same as doUpstream
				ch <- frontOutcome{res: &upResult{status: 200, resp: synthOKResponse(sniff)}, via: f.tag}
				return
			}
			ch <- frontOutcome{res: &upResult{status: resp.StatusCode, body: sniff}, via: f.tag}
		}(f)
	}

	var best *frontOutcome
	for i := 0; i < len(torFronts); i++ {
		o := <-ch
		if o.err == nil && o.res != nil && o.res.status == 200 {
			go func(n int) { // drain the latecomers
				for j := 0; j < n; j++ {
					if l := <-ch; l.res != nil && l.res.resp != nil {
						_, _ = io.Copy(io.Discard, io.LimitReader(l.res.resp.Body, 1<<20))
						l.res.resp.Body.Close()
					}
				}
			}(len(torFronts) - i - 1)
			return o.res, o.via
		}
		if best == nil || frontFailRank(o) < frontFailRank(*best) {
			c := o
			best = &c
		}
	}
	if best == nil || best.res == nil {
		return nil, ""
	}
	return best.res, best.via
}
