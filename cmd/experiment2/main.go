package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	fhttp "github.com/bogdanfinn/fhttp"

	"github.com/bsfdsagfadg/vertex/internal/recaptcha"
)

const vertexPublicAPIKey = "AIzaSyCI-zsRP85UVOi0DjtiCwWBwQ1djDy741g"

type Egress struct {
	Name  string
	Relay string
}

var allEgress = []Egress{
	{"Direct", ""},
	{"CFWorker1", "https://vertex-proxy-worker.damnitbruhhh19.workers.dev"},
	{"CFWorker2", "https://vertex-proxy-worker.damnitbruhhh.workers.dev"},
	{"Vercel2", "https://vertex-proxy-vercel-eight.vercel.app"},
}

func rewriteURL(relay, target string) string {
	if relay == "" {
		return target
	}
	return fmt.Sprintf("%s/proxy?url=%s", strings.TrimRight(relay, "/"), url.QueryEscape(target))
}

func makeClient(profile profiles.ClientProfile, jar tls_client.CookieJar) (tls_client.HttpClient, error) {
	opts := []tls_client.HttpClientOption{
		tls_client.WithClientProfile(profile),
		tls_client.WithTimeoutSeconds(45),
	}
	if jar != nil {
		opts = append(opts, tls_client.WithCookieJar(jar))
	} else {
		opts = append(opts, tls_client.WithCookieJar(tls_client.NewCookieJar()))
	}
	return tls_client.NewHttpClient(tls_client.NewNoopLogger(), opts...)
}

func buildVertexRequest(token, model string) []byte {
	variables := map[string]any{
		"model":          model,
		"region":         "global",
		"recaptchaToken": token,
		"contents": []any{
			map[string]any{"role": "user", "parts": []any{map[string]any{"text": "Say 'Pong' and nothing else."}}},
		},
		"generationConfig": map[string]any{
			"temperature":      0.2,
			"thinkingConfig":   map[string]any{"thinkingLevel": "LOW", "includeThoughts": false},
		},
		"safetySettings": []any{
			map[string]any{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_CIVIC_INTEGRITY", "threshold": "OFF"},
		},
	}
	body := map[string]any{
		"requestContext": map[string]any{
			"clientVersion": "boq_cloud-boq-clientweb-vertexaistudio_20260402.09_p0",
			"pagePath":      "/vertex-ai/studio/multimodal",
			"jurisdiction":  "global",
			"localizationData": map[string]any{"locale": "zh_CN", "timezone": "Asia/Shanghai"},
		},
		"querySignature": "2/l8eCsMMY49imcDQ/lwwXyL8cYtTjxZBF2dNqy69LodY=",
		"operationName":  "StreamGenerateContentAnonymous",
		"variables":      variables,
	}
	raw, _ := json.Marshal(body)
	return raw
}

func executeVertex(ctx context.Context, client tls_client.HttpClient, relay, token, model string) (int, time.Duration, string) {
	start := time.Now()
	target := rewriteURL(relay, "https://cloudconsole-pa.clients6.google.com/v3/entityServices/AiplatformEntityService/schemas/AIPLATFORM_GRAPHQL:batchGraphql?key="+vertexPublicAPIKey)
	raw := buildVertexRequest(token, model)
	req, _ := fhttp.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	h := req.Header
	h.Set("accept", "*/*")
	h.Set("accept-language", "en-US,en;q=0.9")
	h.Set("accept-encoding", "gzip, deflate, br")
	h.Set("content-type", "application/json")
	h.Set("origin", "https://console.cloud.google.com")
	h.Set("referer", "https://console.cloud.google.com/")
	h.Set("user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	h.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	h.Set("sec-ch-ua-mobile", "?0")
	h.Set("sec-ch-ua-platform", `"Windows"`)
	h.Set("sec-fetch-site", "cross-site")
	h.Set("sec-fetch-mode", "cors")
	h.Set("sec-fetch-dest", "empty")
	h.Set("priority", "u=1, i")
	h.Set("x-goog-authuser", "0")
	resp, err := client.Do(req)
	if err != nil {
		return 0, time.Since(start), "NET_ERR"
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, time.Since(start), string(body)
}

func classify(status int, body string) string {
	switch {
	case status == 200 && strings.Contains(body, "Pong"):
		return "OK"
	case strings.Contains(body, "Failed to verify action"):
		return "VERIFY"
	case strings.Contains(body, "RESOURCE_EXHAUSTED") || status == 429 || strings.Contains(body, "quota"):
		return "QUOTA"
	case strings.Contains(body, `"errors"`):
		return "GQL_ERR"
	default:
		return fmt.Sprintf("HTTP_%d", status)
	}
}

// runWithRetry performs the proxy's full retry architecture (outer × inner).
// Returns one of: "OK", the final error kind, or "EXHAUSTED".
func runWithRetry(ctx context.Context, relay string, profile profiles.ClientProfile,
	maxOuter, sameTok int, backoffInner, backoffOuter time.Duration) (string, time.Duration) {

	t0 := time.Now()
	client, _ := makeClient(profile, tls_client.NewCookieJar())
	rewrite := func(u string) string { return rewriteURL(relay, u) }
	fetch := &recaptcha.Fetcher{Rewrite: rewrite}
	for outer := 1; outer <= maxOuter; outer++ {
		if ctx.Err() != nil {
			return "CTX_CANCEL", time.Since(t0)
		}
		tok, err := fetch.FetchRecaptchaTokenWithClient(ctx, client)
		if err != nil {
			if outer < maxOuter {
				time.Sleep(backoffOuter)
				continue
			}
			return "MINT_FAIL", time.Since(t0)
		}
		for inner := 1; inner <= sameTok; inner++ {
			st, _, body := executeVertex(ctx, client, relay, tok, "gemini-3.7-flash")
			k := classify(st, body)
			if k == "OK" {
				return "OK", time.Since(t0)
			}
			if k == "QUOTA" {
				break
			}
			if inner < sameTok {
				time.Sleep(backoffInner)
			}
		}
		if outer < maxOuter {
			time.Sleep(backoffOuter)
		}
	}
	return "EXHAUSTED", time.Since(t0)
}

func runRaceWithRetry(ctx context.Context, candidates []Egress, profile profiles.ClientProfile,
	maxOuter, sameTok int, backoffInner, backoffOuter time.Duration) (string, time.Duration) {

	t0 := time.Now()
	type result struct{ kind string }
	resCh := make(chan result, len(candidates))
	var wg sync.WaitGroup
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, eg := range candidates {
		wg.Add(1)
		go func(e Egress) {
			defer wg.Done()
			k, _ := runWithRetry(raceCtx, e.Relay, profile, maxOuter, sameTok, backoffInner, backoffOuter)
			select {
			case resCh <- result{k}:
			default:
			}
		}(eg)
	}
	// Wait for the FIRST OK or for all to finish.
	gotOK := false
	got := 0
	for got < len(candidates) && !gotOK {
		r := <-resCh
		got++
		if r.kind == "OK" {
			gotOK = true
			cancel() // stop other candidates
			break
		}
	}
	wg.Wait()
	if gotOK {
		return "OK", time.Since(t0)
	}
	return "EXHAUSTED", time.Since(t0)
}

// stats is a tally struct for sustained load runs.
type stats struct {
	ok, verify, quota, mint, other, exhausted int64
	hist                                     []string // ordered outcomes
	mu                                       sync.Mutex
}

func (s *stats) record(k string) {
	s.mu.Lock()
	s.hist = append(s.hist, k)
	s.mu.Unlock()
	switch k {
	case "OK":
		atomic.AddInt64(&s.ok, 1)
	case "VERIFY":
		atomic.AddInt64(&s.verify, 1)
	case "QUOTA":
		atomic.AddInt64(&s.quota, 1)
	case "MINT_FAIL":
		atomic.AddInt64(&s.mint, 1)
	case "EXHAUSTED":
		atomic.AddInt64(&s.exhausted, 1)
	default:
		atomic.AddInt64(&s.other, 1)
	}
}

func (s *stats) print(label string, dur time.Duration) {
	s.mu.Lock()
	h := strings.Join(s.hist, "")
	s.mu.Unlock()
	// Compress history into runs (5W2L etc.)
	var compressed strings.Builder
	run := byte(0)
	count := 0
	for i := 0; i < len(h); i++ {
		c := h[i]
		shorthand := byte('?')
		switch string(c) {
		case "O":
			shorthand = 'W'
		case "V", "Q", "M", "E":
			shorthand = 'L'
		default:
			shorthand = 'X'
		}
		if run == shorthand {
			count++
		} else {
			if count > 0 {
				compressed.WriteString(fmt.Sprintf("%d%c", count, run))
			}
			run = shorthand
			count = 1
		}
	}
	if count > 0 {
		compressed.WriteString(fmt.Sprintf("%d%c", count, run))
	}
	fmt.Printf("\n=== %s ===\n  W/L pattern: %s\n  OK=%d  VERIFY=%d  QUOTA=%d  MINT_FAIL=%d  EXHAUSTED+OTHER=%d  elapsed=%5.2fs\n",
		label, compressed.String(),
		atomic.LoadInt64(&s.ok), atomic.LoadInt64(&s.verify), atomic.LoadInt64(&s.quota),
		atomic.LoadInt64(&s.mint), atomic.LoadInt64(&s.exhausted)+atomic.LoadInt64(&s.other), dur.Seconds())
}

func main() {
	fmt.Println("================================================================================")
	fmt.Println("   VERTEX PROXY DIFFERENTIAL EXPERIMENT: WHY NEW PROXY NEVER FAILS              ")
	fmt.Println("================================================================================")
	ctx := context.Background()

	inner := 250 * time.Millisecond
	outer := 500 * time.Millisecond

	// =========================================================================
	// SUITE F: Sustained load on a SINGLE IP — expect rolling-window (5W2L...)
	// =========================================================================
	fmt.Println("\n>>> SUITE F: Sustained load (30 sequential requests) on EACH single egress")
	fmt.Println("--------------------------------------------------------------------------------")
	for _, eg := range allEgress {
		ctxRun, cancel := context.WithTimeout(ctx, 6*time.Minute)
		st := &stats{}
		t0 := time.Now()
		for i := 0; i < 30; i++ {
			k, _ := runWithRetry(ctxRun, eg.Relay, profiles.Chrome_146, 2, 2, inner, outer)
			st.record(k)
			fmt.Printf(".")
			if ctxRun.Err() != nil {
				break
			}
		}
		fmt.Println()
		st.print(fmt.Sprintf("F: %s (single IP, 30 sequential with retry)", eg.Name), time.Since(t0))
		cancel()
		time.Sleep(time.Second)
	}

	// =========================================================================
	// SUITE G: Same sustained load, but race across all 4 egress simultaneously
	// =========================================================================
	fmt.Println("\n>>> SUITE G: Sustained load (30 sequential) WITH RACE across 4 egress")
	fmt.Println("--------------------------------------------------------------------------------")
	ctxRun, cancel := context.WithTimeout(ctx, 6*time.Minute)
	st := &stats{}
	t0 := time.Now()
	for i := 0; i < 30; i++ {
		k, _ := runRaceWithRetry(ctxRun, allEgress, profiles.Chrome_146, 2, 2, inner, outer)
		st.record(k)
		fmt.Printf(".")
		if ctxRun.Err() != nil {
			break
		}
	}
	fmt.Println()
	st.print("G: RACE across 4 egress (30 sequential)", time.Since(t0))
	cancel()

	// =========================================================================
	// SUITE H: Old-architecture simulation — 1 attempt, fresh mint, no retry.
	// Mimics the "naive single-shot" client. 20 requests serially on Direct.
	// =========================================================================
	fmt.Println("\n>>> SUITE H: No-retry architecture (single mint, single exec) — 20 requests Direct")
	fmt.Println("--------------------------------------------------------------------------------")
	stH := &stats{}
	tH := time.Now()
	for i := 0; i < 20; i++ {
		ctxOne, c := context.WithTimeout(ctx, 40*time.Second)
		client, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
		fetch := &recaptcha.Fetcher{Rewrite: func(u string) string { return rewriteURL("", u) }}
		tok, err := fetch.FetchRecaptchaTokenWithClient(ctxOne, client)
		if err != nil {
			stH.record("MINT_FAIL")
			c()
			continue
		}
		st, _, body := executeVertex(ctxOne, client, "", tok, "gemini-3.7-flash")
		stH.record(classify(st, body))
		c()
		time.Sleep(300 * time.Millisecond)
	}
	stH.print("H: NO RETRY (single-shot, Direct, 20 req)", time.Since(tH))

	// =========================================================================
	// SUITE I: Token pool warming — measured surface for caffeine timing
	// =========================================================================
	fmt.Println("\n>>> SUITE I: Token-pool warming dynamics (TokenPool with size=5 for 90s)")
	fmt.Println("--------------------------------------------------------------------------------")
	pool := recaptcha.NewTokenPoolSizeWithProxy(5, "")
	defer pool.Stop()
	// Sample token availability every 5s for 90s; measure mint-vs-fetch latency.
	for sec := 0; sec < 90; sec += 5 {
		time.Sleep(5 * time.Second)
		ctxT, c := context.WithTimeout(context.Background(), 6*time.Second)
		tSample := time.Now()
		tok, err := pool.GetToken(ctxT)
		latency := time.Since(tSample)
		c()
		status := "OK"
		tokLen := len(tok)
		if err != nil {
			status = "POOL_EMPTY/ERR"
			tokLen = 0
		} else if len(tok) < 1000 {
			status = "BAD_TOKEN"
		}
		fmt.Printf("  t=%3ds | pool.GetToken %-12s | latency=%5.2fs | tokLen=%d\n",
			sec+5, status, latency.Seconds(), tokLen)
	}

	// =========================================================================
	// SUITE J: Sustained racing load (50 req burst-spaced) — 4× race vs single
	// =========================================================================
	fmt.Println("\n>>> SUITE J: Sustained burst of 25 user-requests, single vs race, side-by-side")
	fmt.Println("--------------------------------------------------------------------------------")
	// 25 single-IP sequential
	stJ1 := &stats{}
	tJ1 := time.Now()
	for i := 0; i < 25; i++ {
		k, _ := runWithRetry(ctx, "", profiles.Chrome_146, 2, 2, inner, outer)
		stJ1.record(k)
	}
	stJ1.print("J1: Direct IP, retry, 25 sequential", time.Since(tJ1))

	// 25 races
	stJ2 := &stats{}
	tJ2 := time.Now()
	for i := 0; i < 25; i++ {
		k, _ := runRaceWithRetry(ctx, allEgress, profiles.Chrome_146, 2, 2, inner, outer)
		stJ2.record(k)
	}
	stJ2.print("J2: RACE 4 egress, retry, 25 sequential", time.Since(tJ2))

	fmt.Println("\n================================================================================")
	fmt.Println("   EXPERIMENT SUITE COMPLETE")
	fmt.Println("================================================================================")
}
