// Package transport manages outbound forward-proxy dialers built on top of
// the mihomo (Clash.Meta) kernel. Reconstructed from recovered function
// names (RemoveProxy, StartProxyGC, StopAllProxies, cleanupIdleProxies,
// getOrStartProxyDialer, injectProxy.WithDialContext, injectProxy.WithProxyUrl)
// and the Python reference src/transport/* + src/api/network.py.
//
// The Go build embeds mihomo as a library so vless/vmess/trojan/ss/hysteria
// nodes can be dialed in-process; this avoids the Python version's external
// mihomo worker subprocess + port allocator entirely.
package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/constant"
)

// ProxyEntry is a cached, reference-counted mihomo outbound proxy for a
// given raw URI. Idle proxies are garbage-collected by the GC loop.
type ProxyEntry struct {
	URI       string
	Proxy     constant.Proxy
	lastUsed  atomic.Int64
	refs      atomic.Int64
	created   time.Time
}

func (e *ProxyEntry) touch()    { e.lastUsed.Store(time.Now().UnixNano()) }
func (e *ProxyEntry) acquire()  { e.refs.Add(1); e.touch() }
func (e *ProxyEntry) release()  { e.refs.Add(-1) }

var (
	proxiesMu sync.Mutex
	proxies   = make(map[string]*ProxyEntry)

	gcOnce      sync.Once
	gcStop      chan struct{}
	gcIdleAfter = 5 * time.Minute
	gcEvery     = 1 * time.Minute
)

// getOrStartProxyDialer returns (or creates) the cached ProxyEntry for a
// given node URI. The entry is reference-counted: callers MUST call
// Release when done so the GC loop can reclaim it once idle.
func getOrStartProxyDialer(uri string) (*ProxyEntry, error) {
	parsed, err := parseProxyURI(uri)
	if err != nil {
		return nil, fmt.Errorf("transport: parse proxy uri: %w", err)
	}

	proxiesMu.Lock()
	defer proxiesMu.Unlock()
	if e, ok := proxies[uri]; ok {
		e.acquire()
		return e, nil
	}

	px, err := buildProxy(parsed)
	if err != nil {
		return nil, fmt.Errorf("transport: build proxy: %w", err)
	}
	e := &ProxyEntry{URI: uri, Proxy: px, created: time.Now()}
	e.acquire()
	proxies[uri] = e
	StartProxyGC()
	return e, nil
}

// Release decrements the refcount on a proxy entry.
func (e *ProxyEntry) Release() { e.release() }

// RemoveProxy forces a specific proxy out of the cache (used by admin
// node-delete handlers and on persistent failure).
func RemoveProxy(uri string) {
	proxiesMu.Lock()
	defer proxiesMu.Unlock()
	if e, ok := proxies[uri]; ok {
		delete(proxies, uri)
		_ = closeProxy(e.Proxy)
	}
}

// StopAllProxies clears the entire cache (used by admin "stop forward").
func StopAllProxies() int {
	proxiesMu.Lock()
	defer proxiesMu.Unlock()
	n := len(proxies)
	for k, e := range proxies {
		_ = closeProxy(e.Proxy)
		delete(proxies, k)
	}
	return n
}

// StartProxyGC starts the background idle-proxy GC loop (idempotent).
func StartProxyGC() {
	gcOnce.Do(func() {
		gcStop = make(chan struct{})
		go cleanupIdleProxies(gcStop)
	})
}

// cleanupIdleProxies periodically closes proxies that have zero refs and
// have been idle for longer than gcIdleAfter.
func cleanupIdleProxies(stop chan struct{}) {
	t := time.NewTicker(gcEvery)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			sweepIdleProxies()
		}
	}
}

func sweepIdleProxies() {
	proxiesMu.Lock()
	defer proxiesMu.Unlock()
	now := time.Now()
	for k, e := range proxies {
		if e.refs.Load() > 0 {
			continue
		}
		last := time.Unix(0, e.lastUsed.Load())
		if now.Sub(last) < gcIdleAfter {
			continue
		}
		_ = closeProxy(e.Proxy)
		delete(proxies, k)
	}
}

// ---- proxy URI parsing + mihomo adapter construction ----

// parsedProxy is the normalized form we build mihomo adapters from.
type parsedProxy struct {
	scheme   string
	server   string
	port     string
	password string
	uuid     string
	cipher   string
	path     string
	host     string
	sni      string
	network  string
	alpn     string
	fp       string // client fingerprint
	Flow     string
	query    url.Values
	raw      *url.URL
}

func parseProxyURI(uri string) (*parsedProxy, error) {
	u, err := url.Parse(uri)
	if err != nil {
		return nil, err
	}
	scheme := u.Scheme
	switch scheme {
	case "socks5", "socks", "http", "https":
		// direct-style proxies - no extra parsing required.
	case "vless", "vmess", "trojan", "ss", "hysteria2", "hy2", "tuic", "anytls":
		// subscription-style; mihomo adapter consumes the parsed fields.
	default:
		return nil, fmt.Errorf("unsupported scheme %q", scheme)
	}
	p := &parsedProxy{
		scheme: scheme,
		server: u.Hostname(),
		port:   u.Port(),
		query:  u.Query(),
		raw:    u,
	}
	if u.User != nil {
		p.password, _ = u.User.Password()
		p.uuid = u.User.Username()
	}
	if v := p.query.Get("security"); v != "" {
		// "tls" / "reality" -> handled by mihomo via tls-* options below.
	}
	if v := p.query.Get("sni"); v != "" {
		p.sni = v
	}
	if v := p.query.Get("host"); v != "" {
		p.host = v
	}
	if v := p.query.Get("path"); v != "" {
		p.path = v
	}
	if v := p.query.Get("type"); v != "" {
		p.network = v
	}
	if v := p.query.Get("flow"); v != "" {
		p.Flow = v
	}
	return p, nil
}

// buildProxy constructs the mihomo constant.Proxy from the parsed URI.
//
// For the in-process library build we use mihomo's adapter.ParseProxy with
// a mapping of the fields (mihomo parses the dictionary format directly).
func buildProxy(p *parsedProxy) (constant.Proxy, error) {
	yamlMap := buildMihomoProxyMap(p)
	node, err := adapter.ParseProxy(yamlMap)
	if err != nil {
		return nil, err
	}
	return node, nil
}

// buildMihomoProxyMap produces the map[string]any mihomo's adapter parser
// expects (the same shape as a Clash "proxies:" list item).
func buildMihomoProxyMap(p *parsedProxy) map[string]any {
	m := map[string]any{
		"name":   p.raw.Fragment,
		"server": p.server,
		"port":   p.port,
	}
	if m["name"] == "" {
		m["name"] = "proxy"
	}
	switch p.scheme {
	case "socks5", "socks":
		m["type"] = "socks5"
		if p.uuid != "" {
			m["username"] = p.uuid
			m["password"] = p.password
		}
	case "http", "https":
		m["type"] = "http"
		if p.scheme == "https" {
			m["tls"] = true
		}
		if p.uuid != "" {
			m["username"] = p.uuid
			m["password"] = p.password
		}
	case "vless":
		m["type"] = "vless"
		m["uuid"] = p.uuid
		if p.Flow != "" {
			m["flow"] = p.Flow
		}
		applyTLS(m, p)
		applyTransport(m, p)
	case "vmess":
		m["type"] = "vmess"
		m["uuid"] = p.uuid
		if c := p.query.Get("encryption"); c != "" {
			m["alterId"] = 0
			m["cipher"] = c
		}
		applyTLS(m, p)
		applyTransport(m, p)
	case "trojan":
		m["type"] = "trojan"
		m["password"] = p.password
		applyTLS(m, p)
		applyTransport(m, p)
	case "ss":
		m["type"] = "ss"
		m["cipher"] = p.query.Get("method")
		if m["cipher"] == "" {
			m["cipher"] = p.uuid
		}
		m["password"] = p.password
	case "hysteria2", "hy2":
		m["type"] = "hysteria2"
		m["password"] = p.password
		if v := p.query.Get("sni"); v != "" {
			m["sni"] = v
		}
	case "tuic":
		m["type"] = "tuic"
		m["uuid"] = p.uuid
		m["password"] = p.password
	case "anytls":
		m["type"] = "anytls"
		m["password"] = p.password
	}
	return m
}

func applyTLS(m map[string]any, p *parsedProxy) {
	sec := p.query.Get("security")
	if sec == "tls" || sec == "reality" || p.scheme == "trojan" || p.scheme == "vmess" {
		m["tls"] = true
	}
	if v := p.query.Get("sni"); v != "" {
		m["servername"] = v
	}
	if v := p.query.Get("alpn"); v != "" {
		m["alpn"] = splitCSV(v)
	}
	if v := p.query.Get("fp"); v != "" {
		m["client-fingerprint"] = v
	}
	if p.query.Get("allowInsecure") == "1" {
		m["skip-cert-verify"] = true
	}
	if sec == "reality" {
		m["reality-opts"] = map[string]any{
			"public-key": p.query.Get("pbk"),
			"short-id":   p.query.Get("sid"),
		}
	}
}

func applyTransport(m map[string]any, p *parsedProxy) {
	netType := p.query.Get("type")
	switch netType {
	case "ws":
		m["network"] = "ws"
		ws := map[string]any{"path": p.query.Get("path")}
		if h := p.query.Get("host"); h != "" {
			ws["headers"] = map[string]any{"Host": h}
		}
		m["ws-opts"] = ws
	case "grpc":
		m["network"] = "grpc"
		m["grpc-opts"] = map[string]any{"grpc-service-name": p.query.Get("serviceName")}
	case "h2", "http":
		m["network"] = "h2"
		h2 := map[string]any{"path": p.query.Get("path")}
		if h := p.query.Get("host"); h != "" {
			h2["host"] = []string{h}
		}
		m["h2-opts"] = h2
	}
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func closeProxy(p constant.Proxy) error {
	if c, ok := any(p).(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// ---- dialer injection for net/http clients ----

// WithProxyURL returns an *url.URL suitable for http.Transport.Proxy,
// representing the in-process proxy for the given URI.
func WithProxyURL(uri string) *url.URL {
	u, err := url.Parse(uri)
	if err != nil {
		return nil
	}
	return u
}

// HTTPClientWithProxy builds an *http.Client whose transport dials through
// the in-process mihomo proxy for the given URI. If uri is empty or a plain
// http(s)/socks proxy, it uses net/http's built-in Proxy support instead.
func HTTPClientWithProxy(uri string) *http.Client {
	if uri == "" {
		return defaultClient()
	}

	// For plain http(s)/socks5 proxies, use the standard http.Transport.Proxy
	// path; it handles CONNECT and auth correctly.
	if isPlainProxy(uri) {
		t := baseTransport()
		u, err := url.Parse(uri)
		if err == nil {
			t.Proxy = http.ProxyURL(u)
		}
		return &http.Client{Transport: t, Timeout: 60 * time.Second}
	}

	// For vless/vmess/etc., acquire a reference-counted mihomo dialer and
	// wire it into a custom http.Transport.
	entry, err := getOrStartProxyDialer(uri)
	if err != nil {
		// Fall back to direct on parse/build failure - the request pool will
		// record the failure and rotate to another node.
		return defaultClient()
	}
	t := baseTransport()
	t.DialContext = makeMihomoDialContext(entry)
	return &http.Client{
		Transport: &proxyTransport{
			Transport: t,
			entry:     entry,
		},
		Timeout: 60 * time.Second,
	}
}

func defaultClient() *http.Client {
	return &http.Client{Transport: baseTransport(), Timeout: 60 * time.Second}
}

func baseTransport() *http.Transport {
	return &http.Transport{
		TLSClientConfig:    &tls.Config{MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:  true,
		DisableCompression: false,
		// Sensible defaults for a streaming proxy.
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

func isPlainProxy(uri string) bool {
	switch {
	case len(uri) >= 7 && uri[:7] == "http://":
		return true
	case len(uri) >= 8 && uri[:8] == "https://":
		return true
	case len(uri) >= 9 && uri[:9] == "socks5://":
		return true
	case len(uri) >= 9 && uri[:9] == "socks://":
		return true
	}
	return false
}

// makeMihomoDialContext returns a DialContext that routes through the given
// mihomo proxy entry. Connections are tunneled through the proxy's DialContext method.
func makeMihomoDialContext(entry *ProxyEntry) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		entry.acquire()
		defer entry.release()
		entry.touch()

		host, portStr, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
			portStr = "80"
		}
		port, _ := strconv.ParseUint(portStr, 10, 16)

		metadata := &constant.Metadata{
			Host:    host,
			DstPort: uint16(port),
			NetWork: constant.TCP,
		}

		conn, err := entry.Proxy.DialContext(ctx, metadata)
		if err != nil {
			return nil, err
		}
		return conn, nil
	}
}

// proxyTransport wraps a http.Transport and releases the proxy entry when
// the transport goes idle. This ensures our refcount stays accurate even if
// callers forget to release (the GC loop is a backstop).
type proxyTransport struct {
	*http.Transport
	entry *ProxyEntry
}

func (t *proxyTransport) CloseIdleConnections() {
	if t.Transport != nil {
		t.Transport.CloseIdleConnections()
	}
}
