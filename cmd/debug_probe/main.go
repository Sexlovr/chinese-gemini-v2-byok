package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	fhttp "github.com/bogdanfinn/fhttp"

	"github.com/bsfdsagfadg/vertex/internal/recaptcha"
)

const vertexPublicAPIKey = "AIzaSyCI-zsRP85UVOi0DjtiCwWBwQ1djDy741g"

func rewriteURL(relay, target string) string {
	if relay == "" {
		return target
	}
	return fmt.Sprintf("%s/proxy?url=%s", strings.TrimRight(relay, "/"), url.QueryEscape(target))
}

func main() {
	relay := ""
	if len(os.Args) > 1 && os.Args[1] != "direct" {
		relay = os.Args[1]
	}
	fmt.Printf("Using egress: %q\n", relay)

	client, _ := tls_client.NewHttpClient(tls_client.NewNoopLogger(),
		tls_client.WithClientProfile(profiles.Chrome_146),
		tls_client.WithTimeoutSeconds(45),
		tls_client.WithCookieJar(tls_client.NewCookieJar()),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Try a sequence of mint+exec cycles to see consistency.
	f := &recaptcha.Fetcher{Rewrite: func(u string) string { return rewriteURL(relay, u) }}
	for i := 1; i <= 5; i++ {
		tok, err := f.FetchRecaptchaTokenWithClient(ctx, client)
		if err != nil {
			fmt.Printf("\n=== Attempt %d: MINT FAILED: %v ===\n", i, err)
			continue
		}
		fmt.Printf("\n=== Attempt %d: token minted (len=%d) ===\n", i, len(tok))

	targetURL := rewriteURL(relay, "https://cloudconsole-pa.clients6.google.com/v3/entityServices/AiplatformEntityService/schemas/AIPLATFORM_GRAPHQL:batchGraphql?key="+vertexPublicAPIKey)
	variables := map[string]any{
		"model":          "gemini-3.7-flash",
		"region":         "global",
		"recaptchaToken": tok,
		"contents": []any{
			map[string]any{"role": "user", "parts": []any{map[string]any{"text": "Say Pong."}}},
		},
		"generationConfig": map[string]any{
			"temperature": 0.2,
			"thinkingConfig": map[string]any{"thinkingLevel": "LOW", "includeThoughts": false},
		},
		"safetySettings": []any{
			map[string]any{"category": "HARM_CATEGORY_HARASSMENT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "OFF"},
			map[string]any{"category": "HARM_CATEGORY_CIVIC_INTEGRITY", "threshold": "OFF"},
		},
	}
	payload := map[string]any{
		"requestContext": map[string]any{
			"clientVersion": "boq_cloud-boq-clientweb-vertexaistudio_20260402.09_p0",
			"pagePath":      "/vertex-ai/studio/multimodal",
			"jurisdiction":  "global",
			"localizationData": map[string]any{
				"locale":   "zh_CN",
				"timezone": "Asia/Shanghai",
			},
		},
		"querySignature": "2/l8eCsMMY49imcDQ/lwwXyL8cYtTjxZBF2dNqy69LodY=",
		"operationName":  "StreamGenerateContentAnonymous",
		"variables":      variables,
	}
	raw, _ := json.Marshal(payload)
	req, _ := fhttp.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(raw))
	req.Header.Set("accept", "*/*")
	req.Header.Set("accept-language", "en-US,en;q=0.9")
	req.Header.Set("accept-encoding", "gzip, deflate, br")
	req.Header.Set("content-type", "application/json")
	req.Header.Set("origin", "https://console.cloud.google.com")
	req.Header.Set("referer", "https://console.cloud.google.com/")
	req.Header.Set("user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	req.Header.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	req.Header.Set("sec-ch-ua-mobile", "?0")
	req.Header.Set("sec-ch-ua-platform", `"Windows"`)
	req.Header.Set("sec-fetch-site", "cross-site")
	req.Header.Set("sec-fetch-mode", "cors")
	req.Header.Set("sec-fetch-dest", "empty")
	req.Header.Set("priority", "u=1, i")
	req.Header.Set("x-goog-authuser", "0")

	resp, err := client.Do(req)
	if err != nil {
		fmt.Println("EXEC NET ERR:", err)
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	verdict := "UNKNOWN"
	if strings.Contains(string(body), "Failed to verify action") {
		verdict = "VERIFY_FAIL"
	} else if strings.Contains(string(body), "Pong") {
		verdict = "OK_PONG"
	} else if strings.Contains(string(body), "RESOURCE_EXHAUSTED") || resp.StatusCode == 429 {
		verdict = "QUOTA_429"
	} else if strings.Contains(string(body), `"streamGenerateContentAnonymous": []`) {
		verdict = "EMPTY_RESPONSE"
	}
	fmt.Printf("Attempt %d | HTTP %d | verdict=%s | len=%d\n", i, resp.StatusCode, verdict, len(body))
	resp.Body.Close()
	time.Sleep(500 * time.Millisecond)
	} // end for loop
}
