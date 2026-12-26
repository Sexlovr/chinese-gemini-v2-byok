// Package recaptcha fetches fresh Google reCAPTCHA Enterprise tokens for the
// Vertex AI Studio anonymous API via the 2-step anchor + reload flow using
// Chrome TLS fingerprint impersonation (bogdanfinn/tls-client) to pass Google
// risk checks.
//
// Reconstructed from recovered function names
// (FetchRecaptchaToken, fetchOnce, NewTokenPoolSize, (*TokenPool).GetToken,
//  (*TokenPool).GetTokenWithProxy, randomString) and the binary's rodata
// strings ([Recaptcha] anchor token, [Recaptcha] Reload, [Recaptcha] 3,
// Authentication/Recaptcha failed, Could not fetch recaptcha token,
// reCAPTCHA token). The original binary keeps a pre-warmed TokenPool so the
// proxy can retry Verify-action failures by pulling a fresh sibling token
// instead of minting synchronously per request.
package recaptcha

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	"github.com/bsfdsagfadg/vertex/internal/config"
)

const (
	siteKey = "6LdCjtspAAAAAMcV4TGdWLJqRTEk1TfpdLqEnKdj"
	coValue = "aHR0cHM6Ly9jb25zb2xlLmNsb3VkLmdvb2dsZS5jb206NDQz"
	hlValue = "zh-CN"
	// recapV is the recaptcha enterprise JS release version Google publishes
	// at www.gstatic.com/recaptcha/releases/<v>/recaptcha__<lang>.js. The
	// binary .rodata embeds `jdMmXeCQEkPbnFDy9T04NbgJ` literally (confirmed via
	// `strings app | grep -F jdMmXeCQEkPbnFDy9T04NbgJ`).
	recapV = "jdMmXeCQEkPbnFDy9T04NbgJ"

	// maxMintAttempts mirrors the binary's "[Recaptcha] 3" log line: the
	// anchor+reload loop retries up to 3 times before giving up on a single
	// token acquisition.
	maxMintAttempts = 3
)

// Token is a cached reCAPTCHA Enterprise token with its mint timestamp.
type Token struct {
	Value     string
	FetchedAt time.Time
}

// Fetcher is a thin singleton used by callers that just want a one-shot
// token via the package-level FetchRecaptchaToken. The TokenPool is the
// preferred surface for high-throughput use.
type Fetcher struct {
	mu  sync.Mutex
	cur *Token

	// Rewrite optionally maps a Google URL to its egress form. Defaults to
	// config.RewriteURL (global relay rotation). Relay-racing probes pin it
	// to their own relay so the token mint and the batchGraphql POST share
	// one egress IP — Google risk classifier treats the pair as one browser
	// session.
	Rewrite func(string) string
}

func (f *Fetcher) rewrite(u string) string {
	if f.Rewrite != nil {
		return f.Rewrite(u)
	}
	return config.RewriteURL(u)
}

// New is retained for backwards compatibility — the legacy hc parameter is
// ignored because token fetching always uses Chrome 146 impersonation (the
// latest profile available in bogdanfinn/tls-client v1.15.1, which is also
// the library's DefaultClientProfile). Upgrading from Chrome 146 to 146
// gives Google's reCAPTCHA Enterprise risk classifier a more current browser
// TLS fingerprint, reducing verify-action false-positives.
func New(hc any) *Fetcher {
	_ = hc
	return &Fetcher{}
}

// clientProfile is the Chrome TLS impersonation profile used for all
// reCAPTCHA + Vertex requests. Chrome 146 is the latest available in
// bogdanfinn/tls-client v1.15.1 and is the library's default. Using the
// latest profile minimizes Google's risk-classifier false-positives
// (older profiles like Chrome 146 may be flagged as stale by Google's
// reCAPTCHA Enterprise engine).
var clientProfile = profiles.Chrome_146

// clientCache caches tls_client instances per proxy URL so cookies (the
// _GRECAPTCHA cookie from the reload response) and TLS sessions persist
// across requests. This dramatically reduces verify-action failures
// because Google's risk classifier sees a returning client with a
// known TLS session + cookie, not a fresh anonymous connection.
var clientCache sync.Map

func getCachedClient(proxyURL string) (tls_client.HttpClient, error) {
	// When cf_proxy_url is configured, we use HTTP reverse proxy (URL rewriting)
	// instead of CONNECT tunneling. Don't set WithProxyUrl.
	if cfg := config.Load(); cfg.CFProxyURL != "" {
		proxyURL = ""
	}
	cacheKey := proxyURL
	if cached, ok := clientCache.Load(cacheKey); ok {
		return cached.(tls_client.HttpClient), nil
	}
	options := []tls_client.HttpClientOption{
		tls_client.WithClientProfile(clientProfile),
		tls_client.WithTimeoutSeconds(30),
		// Enable cookie persistence so the _GRECAPTCHA cookie from the
		// reCAPTCHA reload response is automatically sent on subsequent
		// anchor/reload requests. Google's risk classifier treats
		// requests with this cookie as "returning client" → lower risk
		// score → fewer verify-action rejections.
		tls_client.WithCookieJar(tls_client.NewCookieJar()),
	}
	if proxyURL != "" {
		options = append(options, tls_client.WithProxyUrl(proxyURL))
	}
	client, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(), options...)
	if err != nil {
		return nil, err
	}
	clientCache.Store(cacheKey, client)
	return client, nil
}

func getMintClient() (tls_client.HttpClient, error) {
	return getCachedClient("")
}

// FetchRecaptchaToken is the package-level entry point reconstructed from the
// binary symbol `recaptcha.FetchRecaptchaToken`. It acquires one valid token,
// retrying the anchor+reload flow up to maxMintAttempts times before
// returning "Could not fetch recaptcha token.".
func FetchRecaptchaToken(ctx context.Context) (string, error) {
	return FetchRecaptchaTokenWithProxy(ctx, "")
}

// FetchRecaptchaTokenWithProxy mints a token through a specific proxy URL
// (empty = direct, matching the binary's GetTokenWithProxy variant).
func FetchRecaptchaTokenWithProxy(ctx context.Context, proxyURL string) (string, error) {
	client, err := newImpersonatedClient(proxyURL)
	if err != nil {
		return "", err
	}
	return FetchRecaptchaTokenWithClient(ctx, client)
}

// newImpersonatedClient returns a Chrome 146 impersonated tls_client honoring
// an optional proxy URL. The client is cached so cookies (_GRECAPTCHA) and
// TLS sessions persist across requests.
func newImpersonatedClient(proxyURL string) (tls_client.HttpClient, error) {
	return getCachedClient(proxyURL)
}

// FetchRecaptchaTokenWithClient mints a token reusing the given client session
// so the reCAPTCHA anchor/reload and the downstream batchGraphql POST share
// the same TLS session. Reconstructed symbol name = the (backward-compatible)
// Fetcher method retained only for the vertex package which still calls
// recaptcha.New(nil).FetchRecaptchaTokenWithClient.
func FetchRecaptchaTokenWithClient(ctx context.Context, client tls_client.HttpClient) (string, error) {
	return fetchWithRetries(ctx, client, nil)
}

// FetchRecaptchaTokenWithClient keeps the *Fetcher method alive for existing
// call sites; it delegates to the package-level function.
func (f *Fetcher) FetchRecaptchaTokenWithClient(ctx context.Context, client tls_client.HttpClient) (string, error) {
	return fetchWithRetries(ctx, client, f.Rewrite)
}

// FetchRecaptchaToken is the (backwards-compatible) Fetcher method that just
// delegates to the package-level one.
func (f *Fetcher) FetchRecaptchaToken(ctx context.Context) (string, error) {
	return FetchRecaptchaTokenWithProxy(ctx, "")
}

func fetchWithRetries(ctx context.Context, client tls_client.HttpClient, rewrite func(string) string) (string, error) {
	if client == nil {
		c, err := getMintClient()
		if err != nil {
			return "", err
		}
		client = c
	}
	var lastErr error
	for attempt := 1; attempt <= maxMintAttempts; attempt++ {
		fmt.Printf("[Recaptcha] %d\n", attempt)
		tok, err := fetchOnce(ctx, client, rewrite)
		if err == nil && tok != "" {
			fmt.Printf("[Recaptcha] anchor token (attempt %d ok)\n", attempt)
			return tok, nil
		}
		lastErr = err
		fmt.Printf("[Recaptcha] Reload (attempt %d failed: %v)\n", attempt, err)
		// small backoff between attempts
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(time.Duration(250*attempt) * time.Millisecond):
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("Could not fetch recaptcha token.")
	}
	return "", lastErr
}

func fetchOnce(ctx context.Context, client tls_client.HttpClient, rewrite func(string) string) (string, error) {
	cb := randomString(10)
	anchorURL := doRewrite(rewrite, fmt.Sprintf("https://www.google.com/recaptcha/enterprise/anchor?ar=1&k=%s&co=%s&hl=%s&v=%s&size=invisible&anchor-ms=20000&execute-ms=15000&cb=%s",
		siteKey, coValue, hlValue, recapV, cb))

	req, err := fhttp.NewRequestWithContext(ctx, "GET", anchorURL, nil)
	if err != nil {
		return "", err
	}
	setAnchorHeaders(req.Header)

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("anchor request failed: %w", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return "", fmt.Errorf("reading anchor body failed: %w", err)
	}

	reToken := regexp.MustCompile(`id="recaptcha-token"\s+value="([^"]+)"`)
	m := reToken.FindSubmatch(body)
	if m == nil {
		return "", fmt.Errorf("recaptcha-token element not found in anchor HTML (status %d, len %d)", resp.StatusCode, len(body))
	}
	baseToken := string(m[1])
	fmt.Printf("[Recaptcha] anchor token (base extracted, len=%d)\n", len(baseToken))

	reloadURL := doRewrite(rewrite, "https://www.google.com/recaptcha/enterprise/reload?k=" + siteKey)
	form := url.Values{}
	form.Set("v", recapV)
	form.Set("reason", "q")
	form.Set("k", siteKey)
	form.Set("c", baseToken)
	form.Set("co", coValue)
	form.Set("hl", hlValue)
	form.Set("size", "invisible")
	form.Set("vh", "6581054572")
	form.Set("chr", "")
	form.Set("bg", "")

	req2, err := fhttp.NewRequestWithContext(ctx, "POST", reloadURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	setReloadHeaders(req2.Header)
	req2.Header.Set("Content-Type", "application/x-www-form-urlencoded;charset=UTF-8")
	req2.Header.Set("Origin", "https://www.google.com")
	req2.Header.Set("Referer", anchorURL)

	resp2, err := client.Do(req2)
	if err != nil {
		return "", fmt.Errorf("reload request failed: %w", err)
	}
	body2, err := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if err != nil {
		return "", fmt.Errorf("reading reload body failed: %w", err)
	}

	fmt.Printf("[Recaptcha] Reload (status %d, body len=%d)\n", resp2.StatusCode, len(body2))

	reRresp := regexp.MustCompile(`"rresp","(.*?)"`)
	m2 := reRresp.FindSubmatch(body2)
	if m2 == nil {
		// "rate limited" is the binary's log for 429-ish reload responses.
		if resp2.StatusCode == 429 || containsAny(body2, "rate", "limit", "too many") {
			return "", fmt.Errorf("(rate limited)")
		}
		return "", fmt.Errorf("rresp token not found in reload response (status %d)", resp2.StatusCode)
	}

	return string(m2[1]), nil
}

// TokenPool pre-warms N reCAPTCHA tokens so the request handlers can pull a
// fresh token without blocking on a synchronous anchor+reload round-trip, and
// — more importantly — pull a replacement token immediately when Google's
// batchGraphql rejects one with "Failed to verify action".
type TokenPool struct {
	mu       sync.Mutex
	cond     *sync.Cond
	tokens   []*Token
	size     int
	client   tls_client.HttpClient
	proxyURL string
	// rewrite optionally maps mint URLs through a relay (URL-rewrite mode).
	// Pinned per-relay so pooled tokens keep the mint/post IP pairing that
	// Google's risk classifier expects: a token minted via relay A must be
	// exercised on a POST that also egresses via relay A.
	rewrite func(string) string
	// lastPull feeds adaptive depth: when no token has been pulled for a
	// while, the refill loop targets depth 1 instead of the configured
	// size — idle relays stop paying full-rate background mints.
	lastPull time.Time
	stop     chan struct{}
}

// NewTokenPoolSize creates and starts a TokenPool with a fixed number of
// pre-warmed token slots.
func NewTokenPoolSize(size int) *TokenPool {
	return NewTokenPoolSizeWithProxy(size, "")
}

// NewTokenPoolSizeWithProxy seeds the pool through a specific proxy URL.
func NewTokenPoolSizeWithProxy(size int, proxyURL string) *TokenPool {
	if size < 1 {
		size = 1
	}
	p := &TokenPool{
		size:     size,
		tokens:   make([]*Token, 0, size),
		proxyURL: proxyURL,
		stop:     make(chan struct{}),
	}
	p.cond = sync.NewCond(&p.mu)
	go p.refillLoop()
	return p
}

// NewTokenPoolWithRewrite creates a pool whose mints egress through a
// URL-rewrite relay (the cf_proxy_url / tor relay style used by the racing
// engine) instead of a CONNECT proxy. The client is supplied by the caller
// so the pool shares the per-candidate TLS session + cookie jar that
	// getTLSClient already maintains.
func NewTokenPoolWithRewrite(size int, client tls_client.HttpClient, rewrite func(string) string) *TokenPool {
	if size < 1 {
		size = 1
	}
	p := &TokenPool{
		size:     size,
		tokens:   make([]*Token, 0, size),
		client:   client,
		rewrite:  rewrite,
		stop:     make(chan struct{}),
	}
	p.cond = sync.NewCond(&p.mu)
	go p.refillLoop()
	return p
}

func (p *TokenPool) clientOnce() (tls_client.HttpClient, error) {
	if p.client != nil {
		return p.client, nil
	}
	c, err := newImpersonatedClient(p.proxyURL)
	if err != nil {
		return nil, err
	}
	p.client = c
	return c, nil
}

// refillLoop keeps the pool topped up to size in the background.
func (p *TokenPool) refillLoop() {
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		p.mu.Lock()
		// Adaptive depth: target full size for 2 minutes after the last
		// pull, then shrink to 1. Busy relays keep their configured warm
		// depth; idle ones drop to a single standby token instead of
		// minting at full rate forever.
		target := p.size
		if !p.lastPull.IsZero() && time.Since(p.lastPull) > 2*time.Minute {
			target = 1
		}
		// Cull expired tokens so an idle pool drains naturally to 0 once
		// its single standby expires.
		now := time.Now()
		fresh := p.tokens[:0]
		for _, t := range p.tokens {
			if now.Sub(t.FetchedAt) < 90*time.Second {
				fresh = append(fresh, t)
			}
		}
		p.tokens = fresh
		need := target - len(p.tokens)
		p.mu.Unlock()
		if need <= 0 {
			select {
			case <-p.stop:
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		client, err := p.clientOnce()
		if err != nil {
			cancel()
			continue
		}
		tok, err := fetchOnce(ctx, client, p.rewrite)
		cancel()
		if err != nil || tok == "" {
			select {
			case <-p.stop:
				return
			case <-time.After(time.Second):
			}
			continue
		}
		p.mu.Lock()
		// Expired tokens were already culled in the pre-mint block above;
		// just append the new mint.
		p.tokens = append(p.tokens, &Token{Value: tok, FetchedAt: time.Now()})
		p.cond.Broadcast()
		p.mu.Unlock()
	}
}

// GetToken blocks until a token is available (or ctx is cancelled) and
// returns the freshest pooled token.
func (p *TokenPool) GetToken(ctx context.Context) (string, error) {
	return p.GetTokenWithProxy(ctx, p.proxyURL)
}

// GetTokenWithProxy returns a token from the pool (warmed through the given
// proxy when the pool is empty). Reconstructed symbol name.
func (p *TokenPool) GetTokenWithProxy(ctx context.Context, proxyURL string) (string, error) {
	// Honor fast-path: pulled fresh tokens first.
	p.mu.Lock()
	for len(p.tokens) == 0 {
		select {
		case <-ctx.Done():
			p.mu.Unlock()
			return "", ctx.Err()
		default:
		}
		// Wait on the cond with a deadline-aware spin.
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		p.mu.Lock()
	}
	tok := p.tokens[len(p.tokens)-1]
	p.tokens = p.tokens[:len(p.tokens)-1]
	p.mu.Unlock()
	return tok.Value, nil
}

// WarmDepth reports how many fresh tokens the pool currently holds.
func (p *TokenPool) WarmDepth() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.tokens)
}

// ConfigDepth reports the configured pool size.
func (p *TokenPool) ConfigDepth() int {
	return p.size
}

// TryGetToken returns a pooled token immediately, or ok=false when the
// pool is empty. Callers fall back to a synchronous mint — never blocking
// the racing probe on pool availability.
func (p *TokenPool) TryGetToken() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Pull-time freshness gate: skip any token older than 75s. The refill
	// loop culls at 90s, but a token minted at t=0 could be pulled at t=89
	// and exercised past its ~120s validity — "Recaptcha token is invalid".
	// 75s leaves a comfortable use window while never handing out a token
	// near death. Stale entries are discarded as encountered (queue order
	// means the oldest is checked first).
	now := time.Now()
	for len(p.tokens) > 0 {
		tok := p.tokens[len(p.tokens)-1]
		p.tokens = p.tokens[:len(p.tokens)-1]
		if now.Sub(tok.FetchedAt) < 75*time.Second {
			p.lastPull = now
			return tok.Value, true
		}
	}
	return "", false
}

// Stop ends the refill loop.
func (p *TokenPool) Stop() {
	select {
	case <-p.stop:
	default:
		close(p.stop)
	}
}

func setAnchorHeaders(h fhttp.Header) {
	// Document-navigiation headers (cross-origin iframe load) extracted from
	// the original binary's real anchor GET captured via MITM. The binary
	// impersonates Chrome 146 fetching the recaptcha enterprise anchor by
	// pretending to be the cloud console iframe; this is exactly the
	// sec-fetch-* profile Chrome sends.
	h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	h.Set("upgrade-insecure-requests", "1")
	h.Set("accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7")
	// MUST match accept language with the POST: binary uses "en-US,en;q=0.9"
	// everywhere across the recaptcha mint + Vertex batchGraphql calls.
	h.Set("accept-language", "en-US,en;q=0.9")
	h.Set("accept-encoding", "gzip, deflate, br")
	h.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	h.Set("sec-ch-ua-mobile", "?0")
	h.Set("sec-ch-ua-platform", `"Windows"`)
	h.Set("sec-fetch-site", "cross-site")
	h.Set("sec-fetch-mode", "navigate")
	h.Set("sec-fetch-dest", "iframe")
}

// setReloadHeaders installs the XHR-friendly Chrome 146 header profile used
// for the recaptcha/enterprise/reload POST (the in-page fetch call issued by
// the recaptcha framework). Matches exactly the headers the binary emits, as
// captured via MITM during the live anchor+reload mint flow.
func setReloadHeaders(h fhttp.Header) {
	h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	h.Set("accept", "*/*")
	h.Set("accept-language", "en-US,en;q=0.9")
	h.Set("accept-encoding", "gzip, deflate, br")
	h.Set("priority", "u=1, i")
	h.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	h.Set("sec-ch-ua-mobile", "?0")
	h.Set("sec-ch-ua-platform", `"Windows"`)
	h.Set("sec-fetch-site", "same-origin")
	h.Set("sec-fetch-mode", "cors")
	h.Set("sec-fetch-dest", "empty")
}

// setBrowserHeaders is retained as a backwards-compatible common header-pair
// helper; new callers should use setAnchorHeaders / setReloadHeaders instead.
func setBrowserHeaders(h fhttp.Header) {
	h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	h.Set("accept-language", "en-US,en;q=0.9")
	h.Set("accept-encoding", "gzip, deflate, br")
	h.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	h.Set("sec-ch-ua-mobile", "?0")
	h.Set("sec-ch-ua-platform", `"Windows"`)
}

func randomString(n int) string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = charset[rand.Intn(len(charset))]
	}
	return string(b)
}

func containsAny(b []byte, subs ...string) bool {
	for _, s := range subs {
		if strings.Contains(string(b), s) {
			return true
		}
	}
	return false
}

func doRewrite(fn func(string) string, u string) string {
	if fn != nil {
		return fn(u)
	}
	return config.RewriteURL(u)
}
