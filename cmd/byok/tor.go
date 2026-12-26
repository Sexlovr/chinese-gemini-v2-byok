package main

// Tor egress for upstream Vertex calls: SOCKS5 dial + control-port NEWNYM.
//
// Rotation strategy (strongest first), ported from tor-relay's TorCircuitAgent:
//  1. Per-CONNECTION isolation: every upstream attempt opens a fresh SOCKS5
//     connection with a fresh RANDOM username. With IsolateSOCKSAuth on the
//     SocksPort (start-tor.sh sets it), Tor maps each username to its own
//     circuit => distinct exit IP per request, no rate floor. Keep-alives are
//     disabled so retries also get new identities.
//  2. NEWNYM (best-effort, for external Tor without IsolateSOCKSAuth):
//     rate-limited to Tor's 10s rotation floor; non-blocking; reuses the
//     circuit inside the window. Control auth: cookie first (self-managed
//     tor uses CookieAuthentication 1), then password (HashedControlPassword).

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type torEgress struct {
	socksAddr  string // e.g. "127.0.0.1:9050"
	socksUser  string // fixed SOCKS identity (operator override); empty = random per connection
	socksPass  string
	ctrlAddr   string // e.g. "127.0.0.1:9051"
	ctrlPass   string // password auth (external tor with HashedControlPassword)
	ctrlCookie string // control_auth_cookie path (self-managed tor)

	mu          sync.Mutex
	lastNewnym  time.Time
	exitIPCache string
	exitIPAt    time.Time
	client      *http.Client
}

var tor *torEgress

// newnymFloor matches Tor's circuit-rotation rate limit (tor-relay verified).
const newnymFloor = 10 * time.Second

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// initTor builds the Tor HTTP client (SOCKS5 dialer). Called once at startup
// when TOR_ENABLED is truthy.
func initTor() error {
	t := &torEgress{
		socksAddr:  envOr("TOR_SOCKS", "127.0.0.1:9050"),
		socksUser:  os.Getenv("TOR_SOCKS_USER"),
		socksPass:  os.Getenv("TOR_SOCKS_PASS"),
		ctrlAddr:   envOr("TOR_CONTROL", "127.0.0.1:9051"),
		ctrlPass:   os.Getenv("TOR_CONTROL_PASSWORD"),
		ctrlCookie: envOr("TOR_CONTROL_COOKIE", envOr("TOR_DATA", "/tmp/tor-run/data")+"/control_auth_cookie"),
	}
	transport := &http.Transport{
		DialContext:           t.dialSocks5,
		ForceAttemptHTTP2:     true,
		DisableKeepAlives:     true, // every request = fresh SOCKS conn = fresh circuit
		MaxIdleConns:          0,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 300 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	// NO total client Timeout: a fixed cap kills SSE streams and deep-thinking
	// generations mid-flight once they cross it. ResponseHeaderTimeout above is
	// the hang protection (wedged connect/headers), body streaming is unbounded.
	t.client = &http.Client{Transport: transport}
	tor = t
	return nil
}

// rotateNewnym asks Tor for a fresh circuit (best-effort, rate-limited).
func (t *torEgress) rotateNewnym() {
	t.mu.Lock()
	if time.Since(t.lastNewnym) < newnymFloor {
		t.mu.Unlock()
		return // inside Tor's rotation floor — SOCKS-auth isolation still applies
	}
	t.lastNewnym = time.Now()
	t.mu.Unlock()

	conn, err := net.DialTimeout("tcp", t.ctrlAddr, 3*time.Second)
	if err != nil {
		return // control port unavailable — SOCKS still works
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	rd := bufio.NewReader(conn)

	if auth := t.authLine(); auth != "" {
		if _, err := conn.Write([]byte(auth)); err != nil {
			return
		}
		if !ctrlOK(rd) {
			return
		}
	}
	if _, err := conn.Write([]byte("SIGNAL NEWNYM\r\n")); err != nil {
		return
	}
	ctrlOK(rd) // 250 OK expected
}

// authLine picks a control-port auth strategy:
// password (external HashedControlPassword) > cookie (self-managed) > none.
func (t *torEgress) authLine() string {
	if t.ctrlPass != "" {
		return "AUTHENTICATE \"" + t.ctrlPass + "\"\r\n"
	}
	if b, err := os.ReadFile(t.ctrlCookie); err == nil && len(b) > 0 {
		return "AUTHENTICATE " + hex.EncodeToString(b) + "\r\n"
	}
	return ""
}

func ctrlOK(rd *bufio.Reader) bool {
	line, err := rd.ReadString('\n')
	return err == nil && strings.HasPrefix(line, "250")
}

// dialSocks5 implements a minimal SOCKS5 CONNECT (username/password auth)
// so the gateway stays stdlib-only on the byok branch.
func (t *torEgress) dialSocks5(ctx context.Context, network, addr string) (net.Conn, error) {
	if network != "tcp" {
		return nil, fmt.Errorf("tor: network %q unsupported", network)
	}

	// Fresh random identity per connection: with IsolateSOCKSAuth each
	// username maps to its own Tor circuit (tor-relay TorCircuitAgent trick).
	user, pass := t.socksUser, t.socksPass
	if user == "" {
		b := make([]byte, 8)
		if _, err := rand.Read(b); err != nil {
			return nil, fmt.Errorf("tor: rand identity: %w", err)
		}
		user = "byok-" + hex.EncodeToString(b)
		pass = user
	}

	d := net.Dialer{Timeout: 20 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", t.socksAddr)
	if err != nil {
		return nil, fmt.Errorf("tor: dial socks: %w", err)
	}
	_ = raw.SetDeadline(time.Now().Add(20 * time.Second))

	// Offer ONLY username/password auth so Tor always enters the
	// IsolateSOCKSAuth path (method 0x00 would bypass per-user isolation).
	if _, err := raw.Write([]byte{0x05, 0x01, 0x02}); err != nil {
		raw.Close()
		return nil, fmt.Errorf("tor: send greeting: %w", err)
	}
	hdr := make([]byte, 2)
	if _, err := io.ReadFull(raw, hdr); err != nil {
		raw.Close()
		return nil, fmt.Errorf("tor: read method: %w", err)
	}
	if hdr[0] != 0x05 {
		raw.Close()
		return nil, fmt.Errorf("tor: bad socks version %d", hdr[0])
	}
	switch hdr[1] {
	case 0x02: // username/password subnegotiation
		req := append([]byte{0x01, byte(len(user))}, user...)
		req = append(req, byte(len(pass)))
		req = append(req, pass...)
		if _, err := raw.Write(req); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: send auth: %w", err)
		}
		st := make([]byte, 2)
		if _, err := io.ReadFull(raw, st); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: read auth status: %w", err)
		}
		if st[1] != 0x00 {
			raw.Close()
			return nil, fmt.Errorf("tor: auth rejected (0x%02x)", st[1])
		}
	case 0x00:
		// Server forced no-auth: per-connection isolation unavailable;
		// NEWNYM rotation still applies.
	default:
		raw.Close()
		return nil, fmt.Errorf("tor: no acceptable auth method (0x%02x)", hdr[1])
	}

	// CONNECT request (domain-name address type — Tor requires it)
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		raw.Close()
		return nil, fmt.Errorf("tor: split addr: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		raw.Close()
		return nil, fmt.Errorf("tor: bad port %q", portStr)
	}
	req := []byte{0x05, 0x01, 0x00, 0x03, byte(len(host))}
	req = append(req, host...)
	req = append(req, byte(port>>8), byte(port&0xff))
	if _, err := raw.Write(req); err != nil {
		raw.Close()
		return nil, fmt.Errorf("tor: send connect: %w", err)
	}
	resp := make([]byte, 4)
	if _, err := io.ReadFull(raw, resp); err != nil {
		raw.Close()
		return nil, fmt.Errorf("tor: read connect resp: %w", err)
	}
	if resp[1] != 0x00 {
		raw.Close()
		return nil, fmt.Errorf("tor: connect failed, code 0x%02x", resp[1])
	}
	// bound address (type-dependent) — read and discard
	switch resp[3] {
	case 0x01: // IPv4
		if _, err := io.ReadFull(raw, make([]byte, 4+2)); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: read bnd: %w", err)
		}
	case 0x03: // domain
		l := make([]byte, 1)
		if _, err := io.ReadFull(raw, l); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: read bnd len: %w", err)
		}
		if _, err := io.ReadFull(raw, make([]byte, int(l[0])+2)); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: read bnd: %w", err)
		}
	case 0x04: // IPv6
		if _, err := io.ReadFull(raw, make([]byte, 16+2)); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tor: read bnd6: %w", err)
		}
	default:
		raw.Close()
		return nil, fmt.Errorf("tor: bad bnd type 0x%02x", resp[3])
	}

	_ = raw.SetDeadline(time.Time{}) // clear; http.Transport manages its own
	return raw, nil
}

// exitIP probes the current Tor exit address (60s cache; used by /health).
func (t *torEgress) exitIP() string {
	t.mu.Lock()
	if t.exitIPCache != "" && time.Since(t.exitIPAt) < 60*time.Second {
		v := t.exitIPCache
		t.mu.Unlock()
		return v
	}
	t.mu.Unlock()

	req, _ := http.NewRequest("GET", "https://api.ipify.org", nil)
	resp, err := t.client.Do(req)
	if err != nil {
		return t.exitIPCache // stale beats empty
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil || len(b) == 0 {
		return t.exitIPCache
	}
	ip := strings.TrimSpace(string(b))
	t.mu.Lock()
	t.exitIPCache, t.exitIPAt = ip, time.Now()
	t.mu.Unlock()
	return ip
}
