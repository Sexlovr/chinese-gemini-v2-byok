// Command directtest is a one-shot harness that drives the REAL reconstructed
// vertex.VertexAIClient (probeSingle/probeSingleStream → reCAPTCHA mint →
// batchGraphql POST, with verify-action retries) against Google's anonymous
// Vertex AI Studio endpoint for each requested model. No proxy. No admin
// daemon. This is the truest possible local verification of the upstream path.
//
// Usage:
//
//	directtest                # tests the default model list below
//	directtest gemini-2.5-flash gemini-3.1-pro-preview
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/bsfdsagfadg/vertex/internal/recaptcha"
	"github.com/bsfdsagfadg/vertex/internal/vertex"
)

func main() {
	models := os.Args[1:]
	if len(models) == 0 {
		models = []string{
			"gemini-2.5-flash",
			"gemini-3.5-flash",
			"gemini-3.1-pro-preview",
			"claude-opus-4-8",
			"claude-sonnet-4-5",
			"gemini-2.5-pro",
		}
	}

	fmt.Printf("=== Direct upstream test: real VertexAIClient path, no proxy ===\n")
	fmt.Printf("Models under test: %v\n\n", models)

	// Sanity-mint one token up front the same way the binary does, to confirm
	// the recaptcha package still works before exercising vertex.
	mintCtx, cancelMint := context.WithTimeout(context.Background(), 30*time.Second)
	mintStart := time.Now()
	tok, err := recaptcha.FetchRecaptchaToken(mintCtx)
	dur := time.Since(mintStart)
	cancelMint()
	if err != nil {
		fmt.Printf("MINT FAILED after %s: %v\n\n", dur, err)
		fmt.Println("The reCAPTCHA Enterprise minting flow is broken (sitekey/version")
		fmt.Println("or anchor-reload format, OR TLS fingerprint rejected by Google).")
		os.Exit(2)
	}
	fmt.Printf("MINT OK in %s  token=%svvvv...%s (len=%d)\n\n",
		dur, trunc(tok, 8), trunc(tok, 4), len(tok))

	client := vertex.NewVertexAIClient()

	ok, fail := 0, 0
	for _, m := range models {
		fmt.Println("------------------------------------------------------------")
		fmt.Printf("MODEL: %s\n", m)
		payload := map[string]any{
			"contents": []map[string]any{
				{
					"role": "user",
					"parts": []map[string]any{
						{"text": "What is 2 plus 2? Answer with a single number."},
					},
				},
			},
			"generationConfig": map[string]any{
				"temperature":     0.2,
				"maxOutputTokens":  64,
				"responseMimeType": "text/plain",
			},
		}

		reqCtx, cancelReq := context.WithTimeout(context.Background(), 90*time.Second)
		started := time.Now()
		res, err := client.CompleteChat(reqCtx, m, payload)
		ms := time.Since(started).Milliseconds()
		cancelReq()

		if err != nil {
			fmt.Printf("  ERROR after %dms: %v\n", ms, err)
			fail++
			continue
		}
		ok++
		pretty, _ := json.MarshalIndent(res, "  ", "  ")
		preview := string(pretty)
		if len(preview) > 1100 {
			preview = preview[:1100] + "...(truncated)"
		}
		fmt.Printf("  OK in %dms:\n  %s\n", ms, preview)
	}
	fmt.Println("------------------------------------------------------------")
	fmt.Printf("\nSUMMARY: %d ok / %d failed out of %d models\n", ok, fail, len(models))
	if ok == 0 {
		os.Exit(3)
	}
	os.Exit(0)
}

func trunc(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
