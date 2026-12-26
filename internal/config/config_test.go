package config

import (
	"strings"
	"testing"
)

func setCF(t *testing.T, url string) {
	t.Helper()
	cfg := Default()
	cfg.CFProxyURL = url
	cachedConfig.Store(cfg)
	t.Cleanup(func() { cachedConfig.Store(nil) })
}

func TestRewriteURLDisabled(t *testing.T) {
	setCF(t, "")
	got := RewriteURL("https://cloudconsole-pa.clients6.google.com/x?y=1")
	if got != "https://cloudconsole-pa.clients6.google.com/x?y=1" {
		t.Fatalf("expected unchanged URL, got %s", got)
	}
}

func TestRewriteURLBasic(t *testing.T) {
	setCF(t, "https://vertex-proxy.acc1.workers.dev")
	got := RewriteURL("https://cloudconsole-pa.clients6.google.com/v3/x?a=1&b=2")
	if !strings.HasPrefix(got, "https://vertex-proxy.acc1.workers.dev/proxy?url=") {
		t.Fatalf("bad prefix: %s", got)
	}
	if !strings.Contains(got, "clients6.google.com") {
		t.Fatalf("target missing: %s", got)
	}
	if strings.Contains(got, "clients6.google.com%3F") == false && strings.Contains(got, "a=1") {
		t.Fatalf("query must be fully escaped: %s", got)
	}
}

func TestRewriteURLTrailingSlash(t *testing.T) {
	setCF(t, "https://vertex-proxy.acc1.workers.dev/")
	got := RewriteURL("https://www.google.com/recaptcha/a.js")
	if strings.Contains(got, "//proxy/") {
		t.Fatalf("double slash bug: %s", got)
	}
	if !strings.HasPrefix(got, "https://vertex-proxy.acc1.workers.dev/proxy?url=") {
		t.Fatalf("bad rewrite: %s", got)
	}
}

func TestRewriteURLPerWorkerKey(t *testing.T) {
	setCF(t, "https://vertex-proxy.acc1.workers.dev/?key=S3CR3T")
	got := RewriteURL("https://www.google.com/x")
	if !strings.HasPrefix(got, "https://vertex-proxy.acc1.workers.dev/proxy?url=") {
		t.Fatalf("key leaked into path: %s", got)
	}
	if !strings.HasSuffix(got, "&key=S3CR3T") {
		t.Fatalf("key not re-attached: %s", got)
	}
}

func TestRewriteURLRotation(t *testing.T) {
	setCF(t, "https://w1.dev,https://w2.dev")
	seen := map[string]bool{}
	for i := 0; i < 4; i++ {
		got := RewriteURL("https://www.google.com/x")
		if strings.HasPrefix(got, "https://w1.dev/") {
			seen["w1"] = true
		} else if strings.HasPrefix(got, "https://w2.dev/") {
			seen["w2"] = true
		}
	}
	if !seen["w1"] || !seen["w2"] {
		t.Fatalf("round-robin not rotating: %v", seen)
	}
}

func TestRewriteURLQueryMode(t *testing.T) {
	setCF(t, "https://relay.up.railway.app")
	got := RewriteURL("https://cloudconsole-pa.clients6.google.com/v3/x?key=AIzaSyCI&prettyPrint=false")
	if !strings.HasPrefix(got, "https://relay.up.railway.app/proxy?url=") {
		t.Fatalf("expected query mode: %s", got)
	}
	// The whole target (incl. its own ?&=) must survive as ONE escaped value.
	if !strings.Contains(got, "prettyPrint%3Dfalse") {
		t.Fatalf("target query not escaped: %s", got)
	}
}

func TestRewriteURLDirectMixing(t *testing.T) {
	setCF(t, "https://relay.dev,direct")
	direct, relay := 0, 0
	for i := 0; i < 20; i++ {
		got := RewriteURL("https://www.google.com/x")
		if got == "https://www.google.com/x" {
			direct++
		} else if strings.HasPrefix(got, "https://relay.dev/proxy?url=") {
			relay++
		}
	}
	if direct == 0 || relay == 0 {
		t.Fatalf("expected mixed rotation, got direct=%d relay=%d", direct, relay)
	}
}
