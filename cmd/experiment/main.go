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
	Name string
	Relay string // "" = direct
}

var allEgress = []Egress{
	{"Direct (Local Windows IP)", ""},
	{"CF Worker 1 (damnitbruhhh19)", "https://vertex-proxy-worker.damnitbruhhh19.workers.dev"},
	{"CF Worker 2 (damnitbruhhh)", "https://vertex-proxy-worker.damnitbruhhh.workers.dev"},
	{"Vercel Edge 2 (eight)", "https://vertex-proxy-vercel-eight.vercel.app"},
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

// buildVertexRequest constructs the same payload envelope the real proxy sends
// (requestContext + querySignature + operationName + variables). Mirrors
// internal/vertex.buildRequestPayload @1083.
func buildVertexRequest(token, model, thinkingLevel string) []byte {
	genCfg := map[string]any{"temperature": 0.2}
	if thinkingLevel != "" {
		genCfg["thinkingConfig"] = map[string]any{"thinkingLevel": thinkingLevel, "includeThoughts": false}
	}
	variables := map[string]any{
		"model":          model,
		"region":         "global",
		"recaptchaToken": token,
		"contents": []any{
			map[string]any{"role": "user", "parts": []any{map[string]any{"text": "Say 'Pong' and nothing else."}}},
		},
		"generationConfig": genCfg,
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

// executeVertex POSTs the batchGraphql request once and returns verdict + raw body.
// Mirrors internal/vertex.probeSingleStream @820 setFhttpHeaders.
func executeVertex(ctx context.Context, client tls_client.HttpClient, relay, token, model, thinkingLevel string) (int, time.Duration, string) {
	start := time.Now()
	target := rewriteURL(relay, "https://cloudconsole-pa.clients6.google.com/v3/entityServices/AiplatformEntityService/schemas/AIPLATFORM_GRAPHQL:batchGraphql?key="+vertexPublicAPIKey)
	raw := buildVertexRequest(token, model, thinkingLevel)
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
		return 0, time.Since(start), fmt.Sprintf("NET_ERR: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, time.Since(start), string(body)
}

// verdict classifies the response body.
func verdict(status int, body string) (ok bool, kind string) {
	switch {
	case status == 200 && strings.Contains(body, "Pong"):
		return true, "OK_PONG"
	case strings.Contains(body, "Failed to verify action"):
		return false, "VERIFY_FAIL"
	case strings.Contains(body, "RESOURCE_EXHAUSTED") || status == 429 || strings.Contains(body, "quota"):
		return false, "QUOTA_429"
	case strings.Contains(body, "streamGenerateContentAnonymous\": []"):
		return false, "EMPTY_RESULT"
	case strings.Contains(body, `"errors"`):
		return false, "GQL_ERROR"
	default:
		return false, fmt.Sprintf("HTTP_%d", status)
	}
}

// fullProbe mimics the proxy's full retry policy: outerAttempt (mint fresh
// token, up to maxOuter) + innerAttempt (reuse same token, up to sameTok).
// Logs every attempt's verdict and returns the final outcome.
func fullProbe(ctx context.Context, label, relay string, profile profiles.ClientProfile,
	maxOuter, sameTok int, sleepBetween time.Duration) {

	client, _ := makeClient(profile, tls_client.NewCookieJar())
	rewrite := func(u string) string { return rewriteURL(relay, u) }
	fetcher := &recaptcha.Fetcher{Rewrite: rewrite}

	for outer := 1; outer <= maxOuter; outer++ {
		t0 := time.Now()
		mStart := time.Now()
		tok, err := fetcher.FetchRecaptchaTokenWithClient(ctx, client); mDur := time.Since(mStart)
		if err != nil {
			fmt.Printf("  [%s] outer %d ✗ MINT_FAIL (%5.2fs): %v\n", label, outer, mDur.Seconds(), err)
			time.Sleep(sleepBetween)
			continue
		}
		for inner := 1; inner <= sameTok; inner++ {
			st, eDur, body := executeVertex(ctx, client, relay, tok, "gemini-3.7-flash", "LOW")
			ok, kind := verdict(st, body)
			fmt.Printf("  [%s] outer %d inner %d | %-11s | Mint %5.2fs | Exec %5.2fs | Total %5.2fs\n",
				label, outer, inner, kind, mDur.Seconds(), eDur.Seconds(), time.Since(t0).Seconds())
			if ok {
				return // success — stop retrying
			}
			if kind == "QUOTA_429" {
				break // break inner loop -> mint fresh token (vs sameToken retry)
			}
			// Backoff between inner retries (mimics backoff(innerAttempt))
			time.Sleep(time.Duration(250*inner) * time.Millisecond)
		}
		// Backoff between outer attempts (quotaBackoff)
		if sleepBetween > 0 {
			time.Sleep(sleepBetween)
		}
	}
	fmt.Printf("  [%s] all %d outer attempts failed\n", label, maxOuter)
}

func shortBody(body string, n int) string {
	s := strings.ReplaceAll(strings.ReplaceAll(body, "\n", " "), "\r", "")
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

func main() {
	fmt.Println("================================================================================")
	fmt.Println("   VERTEX AI ANONYMOUS ENDPOINT DISSECTION & RATE-LIMIT EXPERIMENT SUITE        ")
	fmt.Println("================================================================================")
	fmt.Printf("Time: %s\n", time.Now().Format(time.RFC3339))
	ctx := context.Background()

	// =========================================================================
	// SUITE A: Reproduce proxy's retry architecture on each egress path.
	// outer=5, inner=3, sleep between outer attempts = 800ms.
	// =========================================================================
	fmt.Println("\n>>> SUITE A: Full retry architecture per egress (Chrome_146, outer=5 inner=3)")
	fmt.Println("--------------------------------------------------------------------------------")
	for _, eg := range allEgress {
		fmt.Printf("\n[Egress: %s]\n", eg.Name)
		probeCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		fullProbe(probeCtx, eg.Name, eg.Relay, profiles.Chrome_146, 5, 3, 800*time.Millisecond)
		cancel()
		time.Sleep(time.Second)
	}

	// =========================================================================
	// SUITE B: TLS Profile variations (same retry policy, same egress path).
	// Tests whether Chrome_146_PSK / 144 / 133 / 120 / Firefox / Safari pass
	// Google's risk classifier at all. Sorted ascending by acceptance.
	// =========================================================================
	fmt.Println("\n================================================================================")
	fmt.Println(">>> SUITE B: TLS Profile variations (Direct IP, same retry policy)")
	fmt.Println("--------------------------------------------------------------------------------")

	profileTests := []struct {
		Name    string
		Profile profiles.ClientProfile
	}{
		{"Chrome_146", profiles.Chrome_146},
		{"Chrome_146_PSK", profiles.Chrome_146_PSK},
		{"Chrome_144", profiles.Chrome_144},
		{"Chrome_133", profiles.Chrome_133},
		{"Chrome_120", profiles.Chrome_120},
		{"Firefox_120", profiles.Firefox_120},
		{"Safari_16_0", profiles.Safari_16_0},
	}
	for _, prof := range profileTests {
		fmt.Printf("\n[Profile: %s on Direct IP]\n", prof.Name)
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		fullProbe(probeCtx, prof.Name, "", prof.Profile, 3, 2, 600*time.Millisecond)
		cancel()
		time.Sleep(800 * time.Millisecond)
	}

	// =========================================================================
	// SUITE C: Cookie / Session Lifecycle (persistent vs fresh jar).
	// Both modes go through full retry policy — to see which combo beats verify.
	// =========================================================================
	fmt.Println("\n================================================================================")
	fmt.Println(">>> SUITE C: Cookie Jar Lifecycle — Persistent vs Fresh per attempt")
	fmt.Println("--------------------------------------------------------------------------------")

	// C1: Persistent shared jar (1 client lives for all 8 cycles)
	fmt.Println("\n[C1: Persistent Cookie Jar, 8 sequential mint+exec+retry cycles]")
	sharedJar := tls_client.NewCookieJar()
	persistClient, _ := makeClient(profiles.Chrome_146, sharedJar)
	rewrite := func(u string) string { return rewriteURL("", u) }
	fetcher := &recaptcha.Fetcher{Rewrite: rewrite}

	for i := 1; i <= 8; i++ {
		t0 := time.Now()
		// Mimic full inner/outer retry
		succeeded := false
		for outer := 1; outer <= 3 && !succeeded; outer++ {
			tok, err := fetcher.FetchRecaptchaTokenWithClient(ctx, persistClient)
			if err != nil {
				fmt.Printf("  C1 #%-2d outer %d ✗ MINT_FAIL (%5.2fs): %v\n", i, outer, time.Since(t0).Seconds(), err)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			for inner := 1; inner <= 3 && !succeeded; inner++ {
				st, _, body := executeVertex(ctx, persistClient, "", tok, "gemini-3.7-flash", "LOW")
				ok, kind := verdict(st, body)
				if ok || inner == 3 || outer == 3 {
					fmt.Printf("  C1 #%-2d outer %d inner %d | %-11s | Total %5.2fs\n", i, outer, inner, kind, time.Since(t0).Seconds())
				}
				if ok {
					succeeded = true
					break
				}
				if kind == "QUOTA_429" {
					break
				}
				time.Sleep(time.Duration(250*inner) * time.Millisecond)
			}
			if !succeeded {
				time.Sleep(500 * time.Millisecond)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}

	// C2: Fresh Cookie Jar + Fresh Client per attempt (8 distinct "browsers")
	fmt.Println("\n[C2: Fresh Cookie+Client each attempt (incognito), 8 sequential]")
	for i := 1; i <= 8; i++ {
		t0 := time.Now()
		freshClient, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
		freshFetch := &recaptcha.Fetcher{Rewrite: rewrite}
		succeeded := false
		for outer := 1; outer <= 3 && !succeeded; outer++ {
			tok, err := freshFetch.FetchRecaptchaTokenWithClient(ctx, freshClient)
			if err != nil {
				fmt.Printf("  C2 #%-2d outer %d ✗ MINT_FAIL (%5.2fs): %v\n", i, outer, time.Since(t0).Seconds(), err)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			for inner := 1; inner <= 3 && !succeeded; inner++ {
				st, _, body := executeVertex(ctx, freshClient, "", tok, "gemini-3.7-flash", "LOW")
				ok, kind := verdict(st, body)
				if ok || inner == 3 || outer == 3 {
					fmt.Printf("  C2 #%-2d outer %d inner %d | %-11s | Total %5.2fs\n", i, outer, inner, kind, time.Since(t0).Seconds())
				}
				if ok {
					succeeded = true
					break
				}
				if kind == "QUOTA_429" {
					break
				}
				time.Sleep(time.Duration(250*inner) * time.Millisecond)
			}
			if !succeeded {
				time.Sleep(500 * time.Millisecond)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}

	// =========================================================================
	// SUITE D: Burst concurrency — single IP vs distributed across relays
	// =========================================================================
	fmt.Println("\n================================================================================")
	fmt.Println(">>> SUITE D: Concurrency bursts (parallel probes)")
	fmt.Println("--------------------------------------------------------------------------------")
	burstSizes := []int{3, 5, 8}
	for _, bSize := range burstSizes {
		ctxB, cancel := context.WithTimeout(ctx, 4*time.Minute)
		fmt.Printf("\n[Burst %d on DIRECT IP — each probe does its own retry loop]\n", bSize)
		var wg sync.WaitGroup
		var sOk, vFail, qHit, mFail, other int64
		tBurst := time.Now()
		for i := 0; i < bSize; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				cl, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
				rewrite := func(u string) string { return rewriteURL("", u) }
				fetch := &recaptcha.Fetcher{Rewrite: rewrite}
				succ := false
				for outer := 1; outer <= 3 && !succ; outer++ {
					tok, err := fetch.FetchRecaptchaTokenWithClient(ctxB, cl)
					if err != nil {
						atomic.AddInt64(&mFail, 1)
						return
					}
					for inner := 1; inner <= 3 && !succ; inner++ {
						st, _, body := executeVertex(ctxB, cl, "", tok, "gemini-3.7-flash", "LOW")
						ok, kind := verdict(st, body)
						if ok {
							atomic.AddInt64(&sOk, 1)
							succ = true
							break
						}
						switch kind {
						case "VERIFY_FAIL":
							atomic.AddInt64(&vFail, 1)
						case "QUOTA_429":
							atomic.AddInt64(&qHit, 1)
						default:
							atomic.AddInt64(&other, 1)
						}
						time.Sleep(time.Duration(200*inner) * time.Millisecond)
					}
				}
			}(i)
		}
		wg.Wait()
		fmt.Printf("  %d concurrent Direct -> OK:%d VERIFY:%d QUOTA:%d MINT_FAIL:%d OTHER:%d (in %5.2fs)\n",
			bSize, sOk, vFail, qHit, mFail, other, time.Since(tBurst).Seconds())

		// Distributed
		var dOk, dV, dQ, dM, dO int64
		tD := time.Now()
		var wgD sync.WaitGroup
		for i := 0; i < bSize; i++ {
			eg := allEgress[i%len(allEgress)]
			wgD.Add(1)
			go func(targetE Egress) {
				defer wgD.Done()
				cl, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
				rewrite := func(u string) string { return rewriteURL(targetE.Relay, u) }
				fetch := &recaptcha.Fetcher{Rewrite: rewrite}
				succ := false
				for outer := 1; outer <= 3 && !succ; outer++ {
					tok, err := fetch.FetchRecaptchaTokenWithClient(ctxB, cl)
					if err != nil {
						atomic.AddInt64(&dM, 1)
						return
					}
					for inner := 1; inner <= 3 && !succ; inner++ {
						st, _, body := executeVertex(ctxB, cl, targetE.Relay, tok, "gemini-3.7-flash", "LOW")
						ok, kind := verdict(st, body)
						if ok {
							atomic.AddInt64(&dOk, 1)
							succ = true
							break
						}
						switch kind {
						case "VERIFY_FAIL":
							atomic.AddInt64(&dV, 1)
						case "QUOTA_429":
							atomic.AddInt64(&dQ, 1)
						default:
							atomic.AddInt64(&dO, 1)
						}
						time.Sleep(time.Duration(200*inner) * time.Millisecond)
					}
				}
			}(eg)
		}
		wgD.Wait()
		fmt.Printf("  %d concurrent Distr -> OK:%d VERIFY:%d QUOTA:%d MINT_FAIL:%d OTHER:%d (in %5.2fs)\n",
			bSize, dOk, dV, dQ, dM, dO, time.Since(tD).Seconds())
		cancel()
		time.Sleep(time.Second)
	}

	// =========================================================================
	// SUITE E: Token reusability & Cross-relay binding
	// =========================================================================
	fmt.Println("\n================================================================================")
	fmt.Println(">>> SUITE E: Token reusability & Cross-relay binding")
	fmt.Println("--------------------------------------------------------------------------------")

	// E1: Mint once on Direct, exec twice on Direct with same token
	fmt.Println("\n[E1: Token reused — Mint once on Direct, exec TWICE on Direct]")
	clE1, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
	rwE1 := func(u string) string { return rewriteURL("", u) }
	tokE1, err := (&recaptcha.Fetcher{Rewrite: rwE1}).FetchRecaptchaTokenWithClient(ctx, clE1)
	if err != nil {
		fmt.Printf("  Mint fail: %v\n", err)
	} else {
		st1, _, b1 := executeVertex(ctx, clE1, "", tokE1, "gemini-3.7-flash", "LOW")
		_, k1 := verdict(st1, b1)
		st2, _, b2 := executeVertex(ctx, clE1, "", tokE1, "gemini-3.7-flash", "LOW")
		_, k2 := verdict(st2, b2)
		fmt.Printf("  Exec #1: %-11s (%d) | %s\n", k1, st1, shortBody(b1, 80))
		fmt.Printf("  Exec #2: %-11s (%d) | %s\n", k2, st2, shortBody(b2, 80))
	}

	// E2: Mint on Direct, exec on CF1
	fmt.Println("\n[E2: Mint on Direct, exec on CF Worker 1]")
	cf1 := allEgress[1].Relay
	if tokE1 != "" {
		clE2, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
		st, _, b := executeVertex(ctx, clE2, cf1, tokE1, "gemini-3.7-flash", "LOW")
		_, k := verdict(st, b)
		fmt.Printf("  Mint(Direct)->Exec(CF1): %-11s (%d) | %s\n", k, st, shortBody(b, 100))
	}

	// E3: Mint on CF1, exec on Vercel
	fmt.Println("\n[E3: Mint on CF1, exec on Vercel Edge 2]")
	ver := allEgress[3].Relay
	clE3, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
	tokE3, err := (&recaptcha.Fetcher{Rewrite: func(u string) string { return rewriteURL(cf1, u) }}).FetchRecaptchaTokenWithClient(ctx, clE3)
	if err != nil {
		fmt.Printf("  Mint on CF1 fail: %v\n", err)
	} else {
		clE3b, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
		st, _, b := executeVertex(ctx, clE3b, ver, tokE3, "gemini-3.7-flash", "LOW")
		_, k := verdict(st, b)
		fmt.Printf("  Mint(CF1)->Exec(Vercel): %-11s (%d) | %s\n", k, st, shortBody(b, 100))
	}

	// E4: Mint on Vercel, exec on Direct
	fmt.Println("\n[E4: Mint on Vercel, exec on Direct IP]")
	clE4, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
	tokE4, err := (&recaptcha.Fetcher{Rewrite: func(u string) string { return rewriteURL(ver, u) }}).FetchRecaptchaTokenWithClient(ctx, clE4)
	if err != nil {
		fmt.Printf("  Mint on Vercel fail: %v\n", err)
	} else {
		clE4b, _ := makeClient(profiles.Chrome_146, tls_client.NewCookieJar())
		st, _, b := executeVertex(ctx, clE4b, "", tokE4, "gemini-3.7-flash", "LOW")
		_, k := verdict(st, b)
		fmt.Printf("  Mint(Vercel)->Exec(Direct): %-11s (%d) | %s\n", k, st, shortBody(b, 100))
	}

	fmt.Println("\n================================================================================")
	fmt.Println("   EXPERIMENT SUITE COMPLETE")
	fmt.Println("================================================================================")
}
