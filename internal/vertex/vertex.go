// Package vertex implements the anonymous Vertex AI Studio client and parallel
// request execution pooling. Reconstructed from recovered function names
// (NewVertexAIClient, RunParallel, StreamParallel, scanStream, sleepCtx)
// and the Python reference src/api/vertex_client.py.
package vertex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	tls_client "github.com/bogdanfinn/tls-client"
	"github.com/bogdanfinn/tls-client/profiles"
	"github.com/bsfdsagfadg/vertex/internal/config"
	"github.com/bsfdsagfadg/vertex/internal/metrics"
	"github.com/bsfdsagfadg/vertex/internal/nodes"
	"github.com/bsfdsagfadg/vertex/internal/recaptcha"
)

// VertexAIClient wraps requests to Google's anonymous batchGraphql endpoint.
type VertexAIClient struct {
	reFetcher *recaptcha.Fetcher
}

// NewVertexAIClient creates a Vertex client with a base recaptcha fetcher.
func NewVertexAIClient() *VertexAIClient {
	return &VertexAIClient{
		reFetcher: recaptcha.New(nil),
	}
}

// MintTokenWithClient mints a fresh reCAPTCHA Enterprise token using the given
// Chrome-impersonated tls_client.HttpClient (the same session that will issue
// the downstream batchGraphql POST). It is exported for use by standalone
// diagnostic commands (e.g. cmd/directtest) that need to exercise the real
// minting path without spinning up the HTTP server. Returns the token, the
// total time spent in the anchor+reload flow, and any mint error.
var MintTokenWithClient = mintTokenWithClient

func mintTokenWithClient(ctx context.Context, client tls_client.HttpClient) (string, time.Duration, error) {
	if client == nil {
		c, err := getTLSClient("")
		if err != nil {
			return "", 0, err
		}
		client = c
	}
	rf := recaptcha.New(nil)
	started := time.Now()
	tok, err := rf.FetchRecaptchaTokenWithClient(ctx, client)
	return tok, time.Since(started), err
}

const (
	vertexAnonymousAPI = "https://cloudconsole-pa.clients6.google.com/v3/entityServices/AiplatformEntityService/schemas/AIPLATFORM_GRAPHQL:batchGraphql?key=AIzaSyCI-zsRP85UVOi0DjtiCwWBwQ1djDy741g&prettyPrint=false"
	dummySignature     = "2/l8eCsMMY49imcDQ/lwwXyL8cYtTjxZBF2dNqy69LodY="
	countTokensQuerySignature = "2/mENOSldfC+HZM+tGhVuJLrl8M6gEyK3HRjUKuA5AM58="
)

// requestTimeoutSeconds returns the tls-client request timeout from config.
// Default 300s: generous enough for long streaming generations. The value
// applies to the full request lifecycle including SSE body reads.
func requestTimeoutSeconds() int {
	cfg := config.Load()
	if cfg != nil && cfg.RequestTimeoutSeconds > 0 {
		return cfg.RequestTimeoutSeconds
	}
	return 300
}

// rewriteURL delegates to config.RewriteURL for Cloudflare Worker proxy support.
func rewriteURL(target string) string {
	return config.RewriteURL(target)
}
// egressCandidates returns the racing pool. With relays configured the
// pool becomes the egress paths themselves: one candidate per relay plus
// the Space own IP when a direct entry is listed — probes race across
// IP pools and the first valid chunk wins, so a quota-drained path simply
// loses the race (and gets cancelled) instead of stalling the request.
// Without relays the legacy node-based pool applies.
func egressCandidates() []nodes.Candidate {
	cfg := config.Load()
	// Racing mode requires at least one racing path: static relays via
	// cf_proxy_url OR rotating tor relays via tor_proxy_url. Tor-only
	// configs used to fall into the legacy node path here and silently
	// drop every tor candidate.
	if cfg.CFProxyURL == "" && strings.TrimSpace(cfg.TorProxyURL) == "" {
		return nodes.SelectForParallel(cfg.CandidateQueueLength)
	}
	var out []nodes.Candidate
	seen := make(map[string]bool)
	for _, w := range strings.Split(cfg.CFProxyURL, ",") {
		w = strings.TrimSpace(w)
		if w == "" {
			continue
		}
		if strings.EqualFold(w, "direct") {
			if !seen["direct"] {
				seen["direct"] = true
				out = append(out, nodes.Candidate{NodeKey: nodes.DirectNodeKey, Mode: nodes.ModeDirect})
			}
			continue
		}
		base := w
		if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
			base = "https://" + base
		}
		// Dedup — a relay listed twice would double-probe the same IP pool
		// (wasted mint + quota).
		if seen[base] {
			continue
		}
		seen[base] = true
		out = append(out, nodes.Candidate{
			NodeKey:  "relay:" + base,
			Mode:     nodes.ModeDirect,
			RelayURL: base,
		})
	}
	// Always race the Space's own IP alongside any configured relays —
	// every distinct egress pool must compete concurrently, not only the
	// worker relays a user typed in. A quota-drained Space IP simply loses
	// the race and gets cancelled by StreamParallel, with no impact on
	// relays; a healthy Space IP wins outright and skips relay mint quota.
	// Dedup via seen["direct"] so users who already list "direct" don't
	// get a duplicate racer.
	if !seen["direct"] {
		out = append([]nodes.Candidate{{NodeKey: nodes.DirectNodeKey, Mode: nodes.ModeDirect}}, out...)
	}

	// Tor expansion: each tor-relay URL rotates its exit IP per request via
	// NEWNYM, so ONE URL genuinely yields N distinct IP pools when raced
	// concurrently — unlike static relays where copies would just
	// double-probe the same pool. tor_proxy_url accepts MULTIPLE URLs
	// (comma-separated, same syntax as cf_proxy_url); each URL expands
	// into its own tor_copies candidates. Distinct NodeKeys are exempt
	// from the base-URL dedup above, which exists precisely to prevent
	// wasted double-probes on STATIC relays. Each copy gets its own TLS
	// session cache entry and its own racing slot.
	if torRaw := strings.TrimSpace(cfg.TorProxyURL); torRaw != "" {
		copies := cfg.TorCopies
		if copies < 1 {
			copies = 1
		}
		for _, w := range strings.Split(torRaw, ",") {
			torBase := strings.TrimSpace(w)
			if torBase == "" {
				continue
			}
			if !strings.HasPrefix(torBase, "http://") && !strings.HasPrefix(torBase, "https://") {
				torBase = "https://" + torBase
			}
			for i := 1; i <= copies; i++ {
				out = append(out, nodes.Candidate{
					NodeKey:  fmt.Sprintf("tor:%s#%d", torBase, i),
					Mode:     nodes.ModeDirect,
					RelayURL: torBase,
				})
			}
		}
	}

	// Relay benching: a relay that failed 3+ consecutive probes sits out
	// for a 30s cooldown (see nodes.Benched) instead of burning a mint slot
	// every request. Benched relays re-enter one probe at a time after the
	// window. Direct is NEVER benched — the Space's own IP is the fallback
	// of last resort. Tor candidates are exempt when tor_no_cooldown is
	// set (default ON): tor's transient errors are circuit-rotation noise,
	// not dead-relay signals — the next request rides a fresh NEWNYM exit
	// anyway, so benching only wastes a racing slot. If benching would
	// empty the pool entirely, keep everything (a bad relay still beats
	// no relay).
	torExempt := cfg.TorNoCooldown
	// Operator hand-picked exemptions: normalize each listed URL the same
	// way egressCandidates normalizes relay bases, then exempt every
	// candidate whose RelayURL matches.
	noCooldown := make(map[string]bool)
	if cfg.NoCooldownRelays != "" {
		for _, w := range strings.Split(cfg.NoCooldownRelays, ",") {
			w = strings.TrimSpace(w)
			if w == "" {
				continue
			}
			if !strings.HasPrefix(w, "http://") && !strings.HasPrefix(w, "https://") {
				w = "https://" + w
			}
			noCooldown[w] = true
		}
	}
	if len(out) > 1 {
		kept := out[:0]
		for _, cd := range out {
			if cd.NodeKey == nodes.DirectNodeKey ||
				(torExempt && strings.HasPrefix(cd.NodeKey, "tor:")) ||
				noCooldown[cd.RelayURL] ||
				!nodes.Benched(cd.NodeKey) {
				kept = append(kept, cd)
			}
		}
		if len(kept) > 0 {
			out = kept
		}
	}

	if len(out) == 0 {
		out = []nodes.Candidate{{NodeKey: nodes.DirectNodeKey, Mode: nodes.ModeDirect}}
	}
	return out
}

// probeTarget pins the batchGraphql URL to a candidate relay. The Space's
// own IP (DirectNodeKey) must never be rewritten through a Cloudflare
// worker — rewriteURL round-robins cf_proxy_url and would route the direct
// candidate's probe through a random relay, defeating the entire purpose
// of racing distinct IP pools.
func probeTarget(cd nodes.Candidate) string {
	if cd.RelayURL != "" {
		return config.RelayURLFor(cd.RelayURL, vertexAnonymousAPI)
	}
	if cd.NodeKey == nodes.DirectNodeKey {
		return vertexAnonymousAPI
	}
	return rewriteURL(vertexAnonymousAPI)
}

// probeFetcher pins the recaptcha mint to the same relay as the probe.
func probeFetcher(cd nodes.Candidate) *recaptcha.Fetcher {
	rf := recaptcha.New(nil)
	if cd.RelayURL != "" {
		relay := cd.RelayURL
		rf.Rewrite = func(u string) string { return config.RelayURLFor(relay, u) }
	}
	return rf
}

// prewarmPools holds one TokenPool per racing candidate, keyed by NodeKey.
// Each pool mints tokens through its candidate's OWN egress (the pinned
// rewrite), preserving the mint/post IP pairing Google's risk classifier
// requires. Lazily created on first probe; bounded by the number of
// distinct candidates (small — relays + direct + tor copies).
var prewarmPools sync.Map // NodeKey → *recaptcha.TokenPool

// prewarmStats tracks per-relay pool telemetry, exposed via the admin API.
type prewarmStat struct {
	pulls      atomic.Int64
	hits       atomic.Int64
	misses     atomic.Int64
	invalidTok atomic.Int64
	mintErrs   atomic.Int64
}

var prewarmStats sync.Map // NodeKey → *prewarmStat

// PrewarmSnapshot returns per-relay pool stats for the admin dashboard.
type PrewarmRelayStat struct {
	NodeKey     string `json:"node_key"`
	Pulls       int64  `json:"pulls"`
	Hits        int64  `json:"hits"`
	Misses      int64  `json:"misses"`
	InvalidTok  int64  `json:"invalid_tokens"`
	MintErrs    int64  `json:"mint_errors"`
	WarmDepth   int    `json:"warm_depth"`
	ConfigDepth int    `json:"config_depth"`
}

func PrewarmSnapshot() []PrewarmRelayStat {
	var out []PrewarmRelayStat
	prewarmPools.Range(func(k, v any) bool {
		key, _ := k.(string)
		pool, ok := v.(*recaptcha.TokenPool)
		if !ok {
			return true
		}
		st := &prewarmStat{}
		if sAny, ok := prewarmStats.Load(key); ok {
			st, _ = sAny.(*prewarmStat)
		}
		out = append(out, PrewarmRelayStat{
			NodeKey:     key,
			Pulls:       st.pulls.Load(),
			Hits:        st.hits.Load(),
			Misses:      st.misses.Load(),
			InvalidTok:  st.invalidTok.Load(),
			MintErrs:    st.mintErrs.Load(),
			WarmDepth:   pool.WarmDepth(),
			ConfigDepth: pool.ConfigDepth(),
		})
		return true
	})
	return out
}

// statFor lazily fetches (creating if needed) the telemetry entry for a key.
func statFor(key string) *prewarmStat {
	if sAny, ok := prewarmStats.Load(key); ok {
		if st, ok := sAny.(*prewarmStat); ok {
			return st
		}
	}
	st := &prewarmStat{}
	actual, _ := prewarmStats.LoadOrStore(key, st)
	return actual.(*prewarmStat)
}

// RecordInvalidToken increments the per-relay invalid-token counter —
// called when Google rejects with "Recaptcha token is invalid".
func RecordInvalidToken(nodeKey string) {
	statFor(nodeKey).invalidTok.Add(1)
}

// prewarmTokenFor returns a pre-warmed token for the candidate, or falls
// back to a synchronous mint when pre-warm is disabled or the pool is
// momentarily empty. Never blocks on pool availability — a racing probe
// must always be able to fall back and mint on demand.
func prewarmTokenFor(ctx context.Context, cd nodes.Candidate, client tls_client.HttpClient, rf *recaptcha.Fetcher) (string, error) {
	cfg := config.Load()
	mint := func() (string, error) {
		tok, err := rf.FetchRecaptchaTokenWithClient(ctx, client)
		if err != nil {
			// Counts even when prewarm is disabled: the dashboard should
			// show per-relay mint health regardless of warm-pool state.
			statFor(cd.NodeKey).mintErrs.Add(1)
		}
		return tok, err
	}
	if cfg == nil || !cfg.TokenPrewarmEnabled || cfg.TokenPrewarmPerRelay <= 0 {
		return mint()
	}
	st := statFor(cd.NodeKey)
	st.pulls.Add(1)
	if poolAny, ok := prewarmPools.Load(cd.NodeKey); ok {
		if tok, ok := poolAny.(*recaptcha.TokenPool).TryGetToken(); ok {
			st.hits.Add(1)
			return tok, nil
		}
		// Pool exists but is empty — synchronous mint now; the refill loop
		// tops it back up in the background.
		st.misses.Add(1)
		return mint()
	}
	// First probe for this candidate: create the pool with the candidate's
	// pinned rewrite + shared TLS client, then synchronous-mint this once
	// (the refill loop warms it going forward).
	st.misses.Add(1)
	rewrite := func(u string) string { return u }
	if cd.RelayURL != "" {
		relay := cd.RelayURL
		rewrite = func(u string) string { return config.RelayURLFor(relay, u) }
	}
	pool := recaptcha.NewTokenPoolWithRewrite(cfg.TokenPrewarmPerRelay, client, rewrite)
	prewarmPools.Store(cd.NodeKey, pool)
	return mint()
}

// ResetPrewarmPools drops all pools and stops their refill loops. Called
// by the admin settings API after a config save so pools pinned to removed
// relay/tor URLs don't keep minting through dead egress paths forever.
func ResetPrewarmPools() {
	prewarmPools.Range(func(k, v any) bool {
		if pool, ok := v.(*recaptcha.TokenPool); ok {
			pool.Stop()
		}
		prewarmPools.Delete(k)
		return true
	})
}

// CompleteChat completes a chat request by using the streaming path
// (StreamParallel → probeSingleStream → scanStream). The streaming parser
// handles chunked/streaming responses from the CF Worker properly, reading
// line-by-line instead of trying to read the entire body at once.
// All candidate entries (including thinking parts and image data) are
// captured before returning. When an upstream error arrives AFTER partial
// content has been observed, the partial completion is returned alongside
// the original error instead of being discarded.
func (c *VertexAIClient) CompleteChat(ctx context.Context, model string, geminiPayload map[string]any) (map[string]any, error) {
	ch := make(chan map[string]any, 64)
	errCh := make(chan error, 1)

	go func() {
		defer close(ch)
		if err := c.StreamParallel(ctx, model, geminiPayload, ch); err != nil {
			errCh <- err
		}
	}()

	var candidates []any
	var finalUsage map[string]any
	var streamErr error

	for chunk := range ch {
		if err := ctx.Err(); err != nil {
			// Caller gave up — drain so producers can finish, then stop.
			for range ch {
			}
			return nil, err
		}
		if errMap, ok := chunk["error"].(map[string]any); ok {
			// Late verify-fail / quota error can arrive alongside or
			// after content. Record the message but keep looping —
			// scanStream emits the partial chunks AFTER the error map
			// of the same envelope, and they must still accumulate.
			// scanStream's message already carries the
			// "upstream stream error:" prefix; re-wrapping doubled it.
			if streamErr == nil {
				streamErr = fmt.Errorf("%v", errMap["message"])
			}
			continue
		}
		if cList, ok := chunk["candidates"].([]any); ok && len(cList) > 0 {
			if len(candidates) == 0 {
				candidates = cList
			} else {
				c0, _ := candidates[0].(map[string]any)
				cn, _ := cList[0].(map[string]any)
				if c0 != nil && cn != nil {
					p0Obj, _ := c0["content"].(map[string]any)
					pnObj, _ := cn["content"].(map[string]any)
					if p0Obj != nil && pnObj != nil {
						p0, _ := p0Obj["parts"].([]any)
						pn, _ := pnObj["parts"].([]any)
						// Append ALL new parts to existing parts list.
						// This preserves separate parts for thinking
						// (thought=true) and actual text (thought=false),
						// and also preserves image data (inlineData).
						// Previous code concatenated text into the first
						// part (m0["text"] = t0+tn) which merged thinking
						// with actual response — text appeared as thinking.
						if len(pn) > 0 {
							p0Obj["parts"] = append(p0, pn...)
						}
					}
					if finish, ok := cn["finishReason"].(string); ok && finish != "" {
						c0["finishReason"] = finish
					}
				}
			}
		}
		if usage, ok := chunk["usageMetadata"].(map[string]any); ok {
			finalUsage = usage
		}
	}

	// Drain any remaining chunks so the producer goroutine can finalize
	// (it will see we stopped processing and exit cleanly).
	for range ch {
	}

	select {
	case err := <-errCh:
		// If we broke out with partial content, prefer the partial
		// completion — StreamParallel's terminal error is redundant
		// with the in-band streamErr marker we already captured.
		if streamErr != nil && len(candidates) > 0 {
			break
		}
		return nil, err
	default:
	}

	res := map[string]any{
		"candidates": candidates,
	}
	if finalUsage != nil {
		res["usageMetadata"] = finalUsage
	}
	return res, streamErr
}

// StreamChatRealtime streams chunk events using the parallel node pool.
func (c *VertexAIClient) StreamChatRealtime(ctx context.Context, model string, geminiPayload map[string]any) (<-chan map[string]any, error) {
	out := make(chan map[string]any, 64)
	go func() {
		defer close(out)
		err := c.StreamParallel(ctx, model, geminiPayload, out)
		if err != nil {
			out <- map[string]any{
				"error": map[string]any{
					"code":    500,
					"message": err.Error(),
					"status":  "INTERNAL",
				},
			}
		}
	}()
	return out, nil
}

// RunParallel launches non-stream probes in parallel across selected candidates,
// returning the first successful response and logging node health.
func (c *VertexAIClient) RunParallel(ctx context.Context, model string, geminiPayload map[string]any) (map[string]any, error) {
	cfg := config.Load()
	candidates := egressCandidates()
	if len(candidates) == 0 {
		return nil, errors.New("vertex: no proxy nodes available and direct connection is disabled")
	}

	limit := cfg.ParallelPoolSize
	if limit > len(candidates) {
		limit = len(candidates)
	}
	// Relay racing: probe every distinct IP pool concurrently. Must fire
	// for tor-only configs too — the pool_size semaphore was designed for
	// the large proxy-node pool, and capping at ParallelPoolSize would
	// queue tor racers instead of racing them.
	if (cfg.CFProxyURL != "" || strings.TrimSpace(cfg.TorProxyURL) != "") && limit < len(candidates) {
		limit = len(candidates)
	}

	type probeResult struct {
		val map[string]any
		err error
		key string
		ms  int64
	}

	resCh := make(chan probeResult, len(candidates))
	probeCtx, cancelProbes := context.WithCancel(ctx)
	defer cancelProbes()

	var wg sync.WaitGroup
	tokens := make(chan struct{}, limit)

	go func() {
		for i, cand := range candidates {
			select {
			case <-probeCtx.Done():
				return
			case tokens <- struct{}{}:
			}

			wg.Add(1)
			go func(index int, cd nodes.Candidate) {
				defer func() {
					<-tokens
					wg.Done()
				}()

				started := time.Now()
				val, err := c.probeSingle(probeCtx, cd, model, geminiPayload)
				elapsed := time.Since(started).Milliseconds()

				select {
				case <-probeCtx.Done():
					return
				case resCh <- probeResult{val: val, err: err, key: cd.NodeKey, ms: elapsed}:
				}
			}(i, cand)
		}
		wg.Wait()
		close(resCh)
	}()

	failures := []error{}
	for res := range resCh {
		if res.err == nil {
			if res.key != nodes.DirectNodeKey {
				nodes.RecordTest(res.key, true, res.ms, "")
				metrics.RecordProxyRequest()
			}
			return res.val, nil
		}
		failures = append(failures, res.err)
		if res.key != nodes.DirectNodeKey {
			nodes.RecordTest(res.key, false, res.ms, res.err.Error())
		}
		if isFatalRequestError(res.err) {
			return nil, res.err
		}
	}

	if len(failures) > 0 {
		return nil, fmt.Errorf("vertex: all parallel nodes failed. Last error: %w", failures[len(failures)-1])
	}
	return nil, errors.New("vertex: parallel request pool returned no winner")
}

// StreamParallel launches stream probes across the selected candidates.
func (c *VertexAIClient) StreamParallel(ctx context.Context, model string, geminiPayload map[string]any, out chan<- map[string]any) error {
	cfg := config.Load()
	// request_pool_deadline_seconds caps the ENTIRE race — launch, mints,
		// retries, and winner relay — so one stuck relay can't hold a request
	// slot indefinitely. 0 disables (the tls-client per-request timeout
	// still applies). The deadline context wraps the client ctx, so client
	// disconnects still abort everything.
	if cfg.RequestPoolDeadlineSeconds > 0 {
		deadlineCtx, cancelDeadline := context.WithTimeout(ctx, time.Duration(cfg.RequestPoolDeadlineSeconds*float64(time.Second)))
		defer cancelDeadline()
		ctx = deadlineCtx
	}
	candidates := egressCandidates()
	if len(candidates) == 0 {
		return errors.New("vertex: no proxy nodes available and direct connection is disabled")
	}

	limit := cfg.ParallelPoolSize
	if limit > len(candidates) {
		limit = len(candidates)
	}
	// In relay racing mode every candidate is a distinct IP pool — probe
	// them ALL simultaneously. The pool_size semaphore was designed for
	// the (potentially large) proxy-node pool, not the small relay set;
	// capping at pool_size would leave later relays idle until earlier
	// probes finish, defeating the race. Tor-only configs must take this
	// path too — candidates there are NEWNYM-rotated pools, same semantics.
	if (cfg.CFProxyURL != "" || strings.TrimSpace(cfg.TorProxyURL) != "") && limit < len(candidates) {
		limit = len(candidates)
	}

	type streamResult struct {
		key      string
		stream   <-chan map[string]any
		err      error
		ms       int64
		firstEvt map[string]any
		// cancel aborts this candidate's own request context. Ownership
		// transfers to the receiver: failed/losing probes are cancelled on
		// the spot; the winner's cancel runs only AFTER its stream has been
		// fully relayed. The upstream request must NOT be bound to the
		// shared probeCtx — cancelling the pool used to kill the winning
		// stream mid-response (thinking round arrived from the socket
		// buffer, the content round was lost, and the client saw a clean
		// premature stop).
		cancel context.CancelFunc
	}

	resCh := make(chan streamResult, len(candidates))
	probeCtx, cancelProbes := context.WithCancel(ctx)
	defer cancelProbes()

	var wg sync.WaitGroup
	tokens := make(chan struct{}, limit)

	go func() {
		for i, cand := range candidates {
			select {
			case <-probeCtx.Done():
				return
			case tokens <- struct{}{}:
			}

			wg.Add(1)
			go func(index int, cd nodes.Candidate) {
				defer func() {
					<-tokens
					wg.Done()
				}()

				// Per-candidate context derived from the PARENT ctx (client
				// disconnect still aborts everything) — NOT from probeCtx,
				// which is only a launch-control signal.
				candCtx, cancelCand := context.WithCancel(ctx)

				started := time.Now()
				stream, err := c.probeSingleStream(candCtx, cd, model, geminiPayload)
				elapsed := time.Since(started).Milliseconds()

				if err != nil {
					cancelCand()
					select {
					case <-probeCtx.Done():
					case resCh <- streamResult{key: cd.NodeKey, err: err, ms: elapsed}:
					}
					return
				}

				select {
				case <-probeCtx.Done():
					cancelCand()
					return
				case first, ok := <-stream:
					if !ok {
						cancelCand()
						select {
						case <-probeCtx.Done():
						case resCh <- streamResult{key: cd.NodeKey, err: errors.New("stream closed with no events"), ms: elapsed}:
						}
						return
					}
					select {
					case <-probeCtx.Done():
						cancelCand()
					case resCh <- streamResult{key: cd.NodeKey, stream: stream, firstEvt: first, ms: elapsed, cancel: cancelCand}:
					}
				}
			}(i, cand)
		}
		wg.Wait()
		close(resCh)
	}()

	failures := []error{}
	var winner *streamResult

	for res := range resCh {
		if res.err == nil {
			winner = &res
			break
		}
		if res.cancel != nil {
			res.cancel()
		}
		failures = append(failures, res.err)
		if res.key != nodes.DirectNodeKey {
			nodes.RecordTest(res.key, false, res.ms, res.err.Error())
		}
		if isFatalRequestError(res.err) {
			return res.err
		}
	}

	if winner == nil {
		if len(failures) > 0 {
			return fmt.Errorf("vertex: all stream nodes failed. Last error: %w", failures[len(failures)-1])
		}
		return errors.New("vertex: stream parallel pool returned no winner")
	}

	// Stop LAUNCHING new probes, but do NOT cancel the pool context — the
	// winner's HTTP request must stay alive for the whole relay below.
	cancelProbes()
	if winner.key != nodes.DirectNodeKey {
		nodes.RecordTest(winner.key, true, winner.ms, "")
		metrics.RecordProxyRequest()
	}

	// Cancel losers IMMEDIATELY at selection time, not after the winner's
	// stream finishes relaying (which can be minutes). Until cancelled,
	// each losing probe keeps its upstream request alive — and worse, keeps
	// cycling through mint→429→backoff retries against a relay pool that
	// is by definition busy enough that it just lost a race. At batch
	// concurrency this multiplier is what turns one drained relay into
	// every relay draining.
	go func() {
		for res := range resCh {
			if res.cancel != nil {
				res.cancel()
			}
		}
	}()

	if !relayOut(ctx, out, winner.firstEvt) {
		if winner.cancel != nil {
			winner.cancel()
		}
		return ctx.Err()
	}

	// stream_winner_stall_timeout_seconds bounds the gap between winner
	// chunks. A dead-but-open relay socket (no FIN, no RST) otherwise hangs
	// the relay loop until the tls-client timeout; with racing retries this
	// surfaced as the old "goes up to 180s then fails" pattern. 0 disables.
	stallTimeout := time.Duration(cfg.StreamWinnerStallTimeoutSeconds * float64(time.Second))
	var stallTimer *time.Timer
	if stallTimeout > 0 {
		stallTimer = time.NewTimer(stallTimeout)
		defer stallTimer.Stop()
	}	// Select-based relay loop: watches the winner stream, the stall timer,
	// AND ctx concurrently. The earlier range-loop version only checked the
	// timer AFTER a chunk arrived — but a stall means no chunks arrive, so
	// the loop sat blocked on the channel receive and never noticed the
	// timer fired until the stall ended. This version cuts the wait short
	// the moment the timer fires.
	for {
		var chunk map[string]any
		var ok bool
		if stallTimer != nil {
			select {
			case <-ctx.Done():
				// Consumer gone or pool deadline hit — drain and stop.
				for range winner.stream {
				}
				goto relayDone
			case <-stallTimer.C:
				// No chunk within the window — the upstream is stalled.
				if winner.cancel != nil {
					winner.cancel()
				}
				for range winner.stream {
				}
				return errors.New("vertex: winner stream stalled")
			case chunk, ok = <-winner.stream:
			}
		} else {
			select {
			case <-ctx.Done():
				for range winner.stream {
				}
				goto relayDone
			case chunk, ok = <-winner.stream:
			}
		}
		if !ok {
			break // stream closed normally
		}
		if !relayOut(ctx, out, chunk) {
			// Consumer gone — drain the winner stream (bounded: the
			// cancelled candidate context kills the upstream body) and
			// release its context.
			for range winner.stream {
			}
			break
		}
		if stallTimer != nil {
			if !stallTimer.Stop() {
				select {
				case <-stallTimer.C:
				default:
				}
			}
			stallTimer.Reset(stallTimeout)
		}
	}
relayDone:

	// Stream fully relayed — now release the winner's request context. The
	// background drain goroutine started at winner selection has already
	// been cancelling losers as their results arrive; resCh is closed by
	// the launch goroutine after wg.Wait(), which completes once every
	// probe goroutine has returned, so this return is not blocked by it.
	if winner.cancel != nil {
		winner.cancel()
	}
	return nil
}

// relayOut forwards one chunk to out, giving up when ctx is done (client
// disconnect). Returns false when the consumer is gone.
func relayOut(ctx context.Context, out chan<- map[string]any, chunk map[string]any) bool {
	select {
	case out <- chunk:
		return true
	case <-ctx.Done():
		return false
	}
}

// readStatusError reads a non-200 response body and wraps it as an error
// carrying the upstream status + body text. The body MUST be fully read
// BEFORE closing — closing first makes the ReadCloser return io.EOF
// immediately, so b is empty and downstream classifiers (isQuotaExhausted,
// isVerifyFailure) never see Google's actual error text. Every HTTP-level
// error then falls through to an untyped return regardless of body.
func readStatusError(body io.ReadCloser, status int, prefix string) error {
	b, _ := io.ReadAll(body)
	body.Close()
	return fmt.Errorf("%s %d: %s", prefix, status, string(b))
}

func (c *VertexAIClient) probeSingle(ctx context.Context, cd nodes.Candidate, model string, geminiPayload map[string]any) (map[string]any, error) {
	client, err := getTLSClient(cd.NodeKey)
	if err != nil {
		return nil, err
	}

	rf := probeFetcher(cd)

	cfg := config.Load()
	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 10
	}

	const sameTokenRetries = 3

	for outerAttempt := 0; outerAttempt < maxRetries; outerAttempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Mint a fresh reCAPTCHA token for this outer attempt.
		token, err := prewarmTokenFor(ctx, cd, client, rf)
		if err != nil {
			if outerAttempt < maxRetries-1 {
				quotaBackoff(outerAttempt)
				continue
			}
			return nil, fmt.Errorf("recaptcha mint failed: %w", err)
		}

		// Inner loop: retry with SAME token on verify-fail (up to 3 times).
		for innerAttempt := 0; innerAttempt < sameTokenRetries; innerAttempt++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			payload, perr := c.buildRequestPayload(model, geminiPayload, token)
			if perr != nil {
				return nil, perr
			}

			req, rerr := fhttp.NewRequestWithContext(ctx, http.MethodPost, probeTarget(cd), bytes.NewReader(payload))
			if rerr != nil {
				return nil, rerr
			}
			setFhttpHeaders(req.Header)

			resp, derr := client.Do(req)
			if derr != nil {
				if innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				break
			}

			if resp.StatusCode != http.StatusOK {
				e := readStatusError(resp.Body, resp.StatusCode, "upstream returned status")
				if isInvalidTokenError(e) {
					// Dead token — same-token retries are pointless; mint fresh.
					RecordInvalidToken(cd.NodeKey)
					break
				}
				if isVerifyFailure(e) && innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				if isQuotaExhausted(e) {
					break // → next outer attempt with fresh token
				}
				return nil, e
			}

			bodyBytes, rerr := io.ReadAll(resp.Body)
			resp.Body.Close()
			if rerr != nil {
				return nil, rerr
			}

			var envelope []struct {
				Results []struct {
					Data   map[string]any `json:"data"`
					Errors []any          `json:"errors"`
				} `json:"results"`
			}
			if err := json.Unmarshal(bodyBytes, &envelope); err != nil {
				return nil, fmt.Errorf("decode upstream envelope: %w | raw=%s", err, truncateBytes(bodyBytes, 400))
			}

			var firstErr error
			var mergedData map[string]any
			var allCandidates []any
			for _, env := range envelope {
				for _, res := range env.Results {
					if len(res.Errors) > 0 && firstErr == nil {
						b, _ := json.Marshal(res.Errors)
						firstErr = fmt.Errorf("upstream execution errors: %s", string(b))
					}
					if res.Data == nil {
						continue
					}
					// Unwrap data.ui.streamGenerateContentAnonymous the same
					// way the streaming path does (recovered from the binary's
					// processStreamingObject @0x1348560). Some non-stream
					// responses arrive nested under ui.
					data := res.Data
					if ui, ok := data["ui"].(map[string]any); ok {
						if inner, ok := ui["streamGenerateContentAnonymous"]; ok {
							switch innerVal := inner.(type) {
							case map[string]any:
								data = innerVal
							case []any:
								for _, item := range innerVal {
									if itemMap, ok := item.(map[string]any); ok {
										if cand, ok := itemMap["candidates"].([]any); ok {
											allCandidates = append(allCandidates, cand...)
										}
										mergedData = mergeNonCandidateFields(mergedData, itemMap)
									}
								}
								continue
							}
						}
					}
					// Collect ALL candidate entries from ALL result entries.
					// The batchGraphql response can have multiple data.candidates
					// entries — one with thinking parts, one with the actual
					// response, and one with image data.
					if cand, ok := data["candidates"].([]any); ok && len(cand) > 0 {
						allCandidates = append(allCandidates, cand...)
					}
					// Also merge other data fields (usageMetadata, promptFeedback, etc.)
					mergedData = mergeNonCandidateFields(mergedData, data)
				}
			}
			if len(allCandidates) > 0 {
				mergedData["candidates"] = allCandidates
			}

			if mergedData != nil {
				return mergedData, nil
			}
			if firstErr != nil {
				if isVerifyFailure(firstErr) && innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				if isQuotaExhausted(firstErr) {
					break // → next outer attempt
				}
				return nil, firstErr
			}
			// Empty envelope — retry with same token
			if innerAttempt < sameTokenRetries-1 {
				backoff(innerAttempt)
				continue
			}
			break
		}

		// If all inner retries failed, wait before next outer attempt.
		if outerAttempt < maxRetries-1 {
			quotaBackoff(outerAttempt)
		}
	}

	return nil, errors.New("upstream could not be verified after all retries")
}

func truncateBytes(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// mergeNonCandidateFields copies every non-candidates key of src into dst,
// initializing dst when nil. Non-nil values already present win (first
// observation wins, matching the binary's mergedData behavior).
func mergeNonCandidateFields(dst, src map[string]any) map[string]any {
	for k, v := range src {
		if k == "candidates" || k == "ui" {
			continue
		}
		if dst == nil {
			dst = map[string]any{}
		}
		if _, exists := dst[k]; !exists {
			dst[k] = v
		}
	}
	return dst
}

// vertexClientProfile is the Chrome TLS impersonation profile for all Vertex
// batchGraphql requests. Chrome 146 is the latest available in
// bogdanfinn/tls-client v1.15.1 (the library's DefaultClientProfile).
// Using the latest profile + cookie persistence minimizes verify-action
// false-positives from Google's reCAPTCHA Enterprise risk classifier.
var vertexClientProfile = profiles.Chrome_146

// vertexClientCache caches tls_client instances per NodeKey so cookies
// (_GRECAPTCHA from reCAPTCHA reload) and TLS sessions persist across
// requests. This is the single most impactful optimization for reducing
// "Failed to verify action" errors: Google's risk classifier treats
// requests with a known TLS session + returning cookie as low-risk.
var vertexClientCache sync.Map

func getTLSClient(proxyURL string) (tls_client.HttpClient, error) {
	cacheKey := proxyURL
	if proxyURL == "" || proxyURL == nodes.DirectNodeKey {
		cacheKey = "__direct__"
		proxyURL = ""
	}
	// When cf_proxy_url is configured, we use HTTP reverse proxy (URL rewriting)
	// instead of CONNECT tunneling. Don't set WithProxyUrl — the request URLs
	// are already rewritten to go through the Worker.
	cfg := config.Load()
	if cfg.CFProxyURL != "" {
		// URL-rewrite mode: no CONNECT proxy. Keep the per-candidate cache
		// key so each relay gets its own TLS session + cookie jar.
		proxyURL = ""
	}
	if cached, ok := vertexClientCache.Load(cacheKey); ok {
		return cached.(tls_client.HttpClient), nil
	}
	options := []tls_client.HttpClientOption{
		tls_client.WithClientProfile(vertexClientProfile),
		// Config-driven request timeout (recovered: the binary's
		// transport.CreateSession @0x132ce80 reads the timeout from config,
		// not a hardcoded constant). The tls-client timeout covers the WHOLE
		// exchange including streaming body reads — the old hardcoded 30s
		// truncated any generation longer than half a minute, which is why
		// long responses streamed only partially.
		tls_client.WithTimeoutSeconds(requestTimeoutSeconds()),
		tls_client.WithCookieJar(tls_client.NewCookieJar()),
	}
	if proxyURL != "" {
		options = append(options, tls_client.WithProxyUrl(proxyURL))
	}
	client, err := tls_client.NewHttpClient(tls_client.NewNoopLogger(), options...)
	if err != nil {
		return nil, err
	}
	vertexClientCache.Store(cacheKey, client)
	return client, nil
}

func (c *VertexAIClient) probeSingleStream(ctx context.Context, cd nodes.Candidate, model string, geminiPayload map[string]any) (<-chan map[string]any, error) {
	client, err := getTLSClient(cd.NodeKey)
	if err != nil {
		return nil, err
	}

	rf := probeFetcher(cd)

	// Read retry budget from config (default 10, matching the binary's
	// max_retries setting). Each outer attempt mints a fresh token and
	// retries with the SAME token up to 3 times on verify-fail.
	// On quota-exhausted, we use exponential backoff between outer
	// attempts to wait for Google's rate limiter to clear.
	cfg := config.Load()
	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 10
	}

	const sameTokenRetries = 3
	var streamCh <-chan map[string]any
	var firstChunk map[string]any

	for outerAttempt := 0; outerAttempt < maxRetries && streamCh == nil; outerAttempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		// Mint a fresh reCAPTCHA token for this outer attempt.
		token, err := prewarmTokenFor(ctx, cd, client, rf)
		if err != nil {
			if outerAttempt < maxRetries-1 {
				quotaBackoff(outerAttempt)
				continue
			}
			return nil, fmt.Errorf("recaptcha mint failed after %d attempts: %w", outerAttempt+1, err)
		}

		// Inner loop: retry with SAME token on verify-fail (up to 3 times).
		// MITM capture confirms the original binary reuses the same token
		// across verify-fail retries — Google's classifier has a non-zero
		// false-positive rate and simply retrying eventually passes.
		for innerAttempt := 0; innerAttempt < sameTokenRetries && streamCh == nil; innerAttempt++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			payload, perr := c.buildRequestPayload(model, geminiPayload, token)
			if perr != nil {
				return nil, perr
			}

			req, rerr := fhttp.NewRequestWithContext(ctx, http.MethodPost, probeTarget(cd), bytes.NewReader(payload))
			if rerr != nil {
				return nil, rerr
			}
			setFhttpHeaders(req.Header)

			resp, derr := client.Do(req)
			if derr != nil {
				if innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				break
			}

			if resp.StatusCode != http.StatusOK {
				e := readStatusError(resp.Body, resp.StatusCode, "upstream stream status")
				if isInvalidTokenError(e) {
					// Dead token — same-token retries are pointless; mint fresh.
					RecordInvalidToken(cd.NodeKey)
					break
				}
				if isVerifyFailure(e) && innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				if isQuotaExhausted(e) {
					break // break inner loop → next outer attempt with fresh token
				}
				return nil, e
			}

			probe := make(chan map[string]any, 32)
			go c.scanStream(context.Background(), resp.Body, probe)

			first, ok := <-probe
			if !ok {
				if innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				break
			}
			if isVerifyFailureEvent(first) {
				for range probe {
				}
				if isInvalidTokenEvent(first) {
					// Dead token — same-token retries are pointless; mint fresh.
					RecordInvalidToken(cd.NodeKey)
					break
				}
				if innerAttempt < sameTokenRetries-1 {
					backoff(innerAttempt)
					continue
				}
				break
			}
			// Quota check must inspect the error map's MESSAGE only.
			// The old check stringified the entire chunk map with %v —
			// a first chunk whose model text merely contained "quota"
			// (e.g. the user asking about quotas) false-positived here,
			// discarding a perfectly valid stream and retrying until
			// exhaustion.
			if errMap, ok := first["error"].(map[string]any); ok {
				if msg, _ := errMap["message"].(string); msg != "" && isQuotaExhausted(errors.New(msg)) {
					for range probe {
					}
					break // break inner loop → next outer attempt
				}
			}

			streamCh = probe
			firstChunk = first
		}

		// If all inner retries failed, wait before next outer attempt.
		if streamCh == nil && outerAttempt < maxRetries-1 {
			quotaBackoff(outerAttempt)
		}
	}

	if streamCh == nil {
		return nil, errors.New("upstream stream could not be verified after all retries")
	}

	out := make(chan map[string]any, 32+len(streamCh)+1)
	out <- firstChunk
	go func() {
		defer close(out)
		for chunk := range streamCh {
			select {
			case out <- chunk:
			case <-ctx.Done():
				// Consumer went away (client disconnect). Stop relaying;
				// the scanStream goroutine ends when the cancelled request
				// kills the body read. Without this select the send blocks
				// forever once buffers fill — goroutine leak.
				for range streamCh {
				}
				return
			}
		}
	}()
	return out, nil
}

// backoff implements the retry delay between attempts.
// For verify-action failures (same-token retry): 800ms + linear jitter.
// For quota-exhausted (fresh-token retry): exponential backoff starting
// at 1.5s, doubling each attempt — gives Google's rate limiter time to
// clear without hammering the endpoint.
func backoff(attempt int) {
	d := 800*time.Millisecond + time.Duration(attempt*120)*time.Millisecond
	time.Sleep(d)
}

// quotaBackoff uses exponential backoff for RESOURCE_EXHAUSTED retries.
// Google's per-IP quota resets in short windows; exponential backoff
// (1.5s → 3s → 6s → 12s → ...) maximizes the chance of hitting a
// clear window without overloading the endpoint.
// quotaBackoff spaces out fresh-token retries after quota-exhausted, with
// exponential growth capped at 30s. Jitter of up to +50% de-synchronizes
// concurrent candidates: without it every in-flight request sleeps the
// exact same durations and re-mints in lockstep waves, so a batch of 90
// concurrent requests hammers each relay IP with synchronized mint bursts
// that re-drain the pool right as it recovers.
func quotaBackoff(attempt int) {
	d := time.Duration(1500*(1<<attempt)) * time.Millisecond
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	d += time.Duration(mathrand.Int63n(int64(d / 2)))
	time.Sleep(d)
}

// isVerifyFailure detects Google's reCAPTCHA Enterprise risk rejections.
// isVerifyFailure detects Google's reCAPTCHA Enterprise risk rejections.
// "Recaptcha token is invalid" is the stale/expired-token variant — a
// prewarmed token that sat past its validity window. It must classify as
// verify-failure so the retry ladder fires; before it was added, stale
// prewarm tokens 500'd straight to the client with no retry at all.
func isVerifyFailure(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "Failed to verify action") ||
		strings.Contains(s, "Authentication/Recaptcha failed") ||
		strings.Contains(s, "Recaptcha token is invalid")
}

// isInvalidTokenError is the subset of verify failures where the token
// itself is dead (expired/never valid). Same-token retries are pointless —
// the inner loop should break immediately to a fresh mint.
func isInvalidTokenError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Recaptcha token is invalid")
}

// isQuotaExhausted detects Google's RESOURCE_EXHAUSTED (gRPC code 8)
// errors. These are IP-based quota limits, NOT token issues. Retrying
// with a fresh token after a longer backoff can succeed when Google's
// rate limiter briefly clears. Covers all observed phrasings: the gRPC
// canonical "Resource has been exhausted", the DATA_FETCHING_EXCEPTION
// "Resource exhausted. Please try again later" (missing "has been"),
// the enum name RESOURCE_EXHAUSTED, and "quota" as a catch-all.
func isQuotaExhausted(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "Resource has been exhausted") ||
		strings.Contains(s, "quota") ||
		strings.Contains(strings.ToLower(s), "resource exhausted")
}

// isRetryableError returns true if the error is transient and worth retrying
// with either the same token (verify-fail) or a fresh token (quota-exhausted).
func isRetryableError(err error) bool {
	return isVerifyFailure(err) || isQuotaExhausted(err)
}

// isVerifyFailureEvent detects the same rejection when it arrives inside an
// SSE chunk (the error arrives as the SECOND envelope entry, after an empty
// data entry — see scanStream).
func isVerifyFailureEvent(chunk map[string]any) bool {
	if chunk == nil {
		return false
	}
	if errMap, ok := chunk["error"].(map[string]any); ok {
		if msg, _ := errMap["message"].(string); msg != "" {
			return isVerifyFailure(errors.New(msg))
		}
	}
	return false
}

// isInvalidTokenEvent is the stale-token subset of isVerifyFailureEvent —
// skip same-token retries, jump to a fresh mint.
func isInvalidTokenEvent(chunk map[string]any) bool {
	if chunk == nil {
		return false
	}
	if errMap, ok := chunk["error"].(map[string]any); ok {
		if msg, _ := errMap["message"].(string); msg != "" {
			return isInvalidTokenError(errors.New(msg))
		}
	}
	return false
}

func setFhttpHeaders(h fhttp.Header) {
	// Headers the original binary sends on the batchGraphql POST (recovered
	// from a live MITM capture of the binary): Google expects a consistent
	// browser-grade Fetch Metadata profile matching what we sent on the
	// reCAPTCHA anchor/reload so the freshly minted verify token scores high
	// enough to be accepted. Sec-fetch-site=cross-site because the call is
	// from console.cloud.google.com to cloudconsole-pa.clients6.google.com
	// (different host, hence cross-site, not same-origin).
	h.Set("accept", "*/*")
	// Binary's upstream POST uses "Accept-Language: en-US,en;q=0.9" (verified
	// via MITM capture of the binary). The q=0.9 suffix matches Chrome's
	// default locale-preference order; using q=0.8 here would mismatch the
	// reCAPTCHA anchor/reload profile and Google's risk classifier.
	h.Set("accept-language", "en-US,en;q=0.9")
	h.Set("accept-encoding", "gzip, deflate, br")
	h.Set("content-type", "application/json")
	h.Set("origin", "https://console.cloud.google.com")
	// Binary's referer is just the console root (verified via MITM), NOT
	// `/vertex-ai/studio/multimodal`. The orchestrator fetch made by the
	// Vertex AI Studio SPA sets document.referrer to its top-level URL only.
	h.Set("referer", "https://console.cloud.google.com/")
	h.Set("user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
	h.Set("sec-ch-ua", `"Google Chrome";v="146", "Chromium";v="146", "Not_A Brand";v="24"`)
	h.Set("sec-ch-ua-mobile", "?0")
	h.Set("sec-ch-ua-platform", `"Windows"`)
	h.Set("sec-fetch-site", "cross-site")
	h.Set("sec-fetch-mode", "cors")
	h.Set("sec-fetch-dest", "empty")
	h.Set("priority", "u=1, i")
	// x-goog-authuser: "0" — confirmed sent on the batchGraphql POST by the
	// Python reference (vertex_client.py:_build_browser_headers). The original
	// binary's rodata also carries this header. Without it Google treats the
	// anonymous request as unauthenticated even with a valid reCAPTCHA token.
	h.Set("x-goog-authuser", "0")
}

func (c *VertexAIClient) scanStream(ctx context.Context, r io.ReadCloser, out chan<- map[string]any) {
	defer r.Close()
	defer close(out)

	scanner := bufio.NewScanner(r)
	// The batchGraphql streaming response can have very long lines —
	// image generation responses include the full base64-encoded image
	// (often 500KB-2MB) on a SINGLE line. The default scanner buffer
	// is only 64KB, which silently truncates these lines and drops
	// the image data. Increase to 10MB.
	scanner.Buffer(make([]byte, 0, 1024*1024), 10*1024*1024)
	var parser streamingObjectParser

	for scanner.Scan() {
		text := scanner.Text()
		parser.feed(text)

		for _, objStr := range parser.popComplete() {
			envelope, err := ParseUpstreamEnvelope(objStr)
			if err != nil {
				continue
			}
			// Unwrap data.ui.streamGenerateContentAnonymous (streaming
			// shape) and data.candidates (direct shape) — recovered from
			// the binary's processStreamingObject @0x1348560. Reading
			// data.candidates directly dropped every ui-nested chunk.
			//
			// Emit the error map FIRST when an envelope carries both an
			// error and data chunks. probeSingleStream classifies its
			// FIRST event to decide accept/retry — with data first, a
			// quota error (DATA_FETCHING_EXCEPTION code 8, "Resource
			// exhausted") sailed past the classifier, the stream got
			// accepted, and the error was relayed to the client as a
			// terminal 500 instead of being retried on a fresh token.
			// Error-first restores the classifier's chance; the partial
			// chunks still follow for consumers that accumulate them.
			chunks, perr := ParseUpstreamData(envelope)
			if perr != nil {
				out <- map[string]any{
					"error": map[string]any{
						"code":    500,
						"message": fmt.Sprintf("upstream stream error: %s", perr.Error()),
					},
				}
			}
			for _, c := range chunks {
				out <- c.toDownstreamMap()
			}
			if perr != nil {
				return
			}
			// Don't return early on finishReason — the image data
			// (inlineData) arrives in a SEPARATE result entry that
			// comes AFTER the one with finishReason: STOP. Let the
			// scanner process ALL entries.
		}
	}
}

func (c *VertexAIClient) buildRequestPayload(model string, geminiPayload map[string]any, recaptchaToken string) ([]byte, error) {
	// The Vertex AI Studio batchGraphql operation expects variables.model to
	// be the raw model id (eg "gemini-2.5-flash"), NOT prefixed with
	// "models/". The HTTP URL path on the proxy side is
	// /v1beta/models/{model}:{action} so callers commonly pass model already
	// prefixed; strip the prefix to match what the upstream SPA emits,
	// mirroring vertex_client.py's `if target_model.startswith("models/"):
	// target_model = target_model[7:]`.
	formattedModel := model
	if strings.HasPrefix(formattedModel, "models/") {
		formattedModel = formattedModel[len("models/"):]
	}

	// Parse thinking level suffix from model name.
	// User controls thinking via suffixes: -high -medium -low -minimal -off -nothink
	// Only Gemini 3.x models support thinkingConfig.thinkingLevel.
	// Gemini 2.5 models have built-in thinking (thinkingConfig not supported).
	// "OFF" is invalid for Gemini 3.x — use "MINIMAL" as closest to off.
	thinkingLevel := ""
	for _, suffix := range []string{"-high", "-medium", "-low", "-minimal", "-off", "-nothink"} {
		if strings.HasSuffix(formattedModel, suffix) {
			formattedModel = strings.TrimSuffix(formattedModel, suffix)
			switch suffix {
			case "-high":
				thinkingLevel = "HIGH"
			case "-medium":
				thinkingLevel = "MEDIUM"
			case "-low":
				thinkingLevel = "LOW"
			case "-minimal", "-off", "-nothink":
				thinkingLevel = "MINIMAL" // closest to "off" for Gemini 3.x
			}
			break
		}
	}

	variables := make(map[string]any)
	for k, v := range geminiPayload {
		variables[k] = v
	}
	variables["model"] = formattedModel
	variables["region"] = "global"
	variables["recaptchaToken"] = recaptchaToken

	// Add thinkingConfig ONLY if a suffix was specified AND the model
	// supports it (Gemini 3.x). Without a suffix, let the model use
	// its default behavior (no thinkingConfig sent).
	if thinkingLevel != "" && isGemini3Model(formattedModel) {
		if genCfg, ok := variables["generationConfig"].(map[string]any); ok {
			if _, has := genCfg["thinkingConfig"]; !has {
				genCfg["thinkingConfig"] = map[string]any{"thinkingLevel": thinkingLevel}
			}
		} else {
			variables["generationConfig"] = map[string]any{
				"thinkingConfig": map[string]any{"thinkingLevel": thinkingLevel},
			}
		}
	}

	body := map[string]any{
		"requestContext": map[string]any{
			"clientVersion": "boq_cloud-boq-clientweb-vertexaistudio_20260402.09_p0",
			"pagePath":      "/vertex-ai/studio/multimodal",
			"jurisdiction":  "global",
			// localizationData: browser-side locale + timezone the Vertex AI
			// Studio SPA emits on every batchGraphql call. Captured live from
			// the binary via MITM: locale=zh_CN, timezone=Asia/Shanghai. The
			// upstream verify-action risk classifier rejects requests where
			// this field is missing — without it the recaptchaToken's
			// "binding" expectations don't match the originating app's.
			"localizationData": map[string]any{
				"locale":   "zh_CN",
				"timezone": "Asia/Shanghai",
			},
		},
		"querySignature": dummySignature,
		"operationName":  "StreamGenerateContentAnonymous",
		"variables":      variables,
	}
	return json.Marshal(body)
}

// isGemini3Model returns true for Gemini 3.x models that support
// thinkingConfig.thinkingLevel (MINIMAL/LOW/MEDIUM/HIGH).
// Gemini 2.5 models do NOT support thinking_level (they use a
// different "thinking budget" mechanism).
func isGemini3Model(model string) bool {
	return strings.HasPrefix(model, "gemini-3") ||
		strings.HasPrefix(model, "gemini-4")
}
// CountTokens batchGraphql operation — sibling to StreamGenerateContentAnonymous
// but with a separate querySignature and a single-`endpoint` variables field
// per vertex_client.py.
func (c *VertexAIClient) buildCountTokensPayload(model string, geminiPayload map[string]any, recaptchaToken string) ([]byte, error) {
	formattedModel := model
	if strings.HasPrefix(formattedModel, "models/") {
		formattedModel = formattedModel[len("models/"):]
	}

	variables := map[string]any{
		"contents":       geminiPayload["contents"],
		"endpoint":       "",
		"model":          formattedModel,
		"region":         "global",
		"recaptchaToken": recaptchaToken,
	}

	body := map[string]any{
		"requestContext": map[string]any{
			"clientVersion": "boq_cloud-boq-clientweb-vertexaistudio_20260402.09_p0",
			"pagePath":      "/vertex-ai/studio/multimodal",
			"jurisdiction":  "global",
			"localizationData": map[string]any{
				"locale":   "zh_CN",
				"timezone": "Asia/Shanghai",
			},
		},
		"querySignature": countTokensQuerySignature,
		"operationName":  "CountTokens",
		"variables":      variables,
	}
	return json.Marshal(body)
}

// CountTokens performs an anonymous CountTokens batchGraphql query and returns
// the upstream totalTokens count (mirroring vertex_client.py).
func (c *VertexAIClient) CountTokens(ctx context.Context, model string, geminiPayload map[string]any) (map[string]any, error) {
	_ = config.Load()
	candidates := egressCandidates()
	if len(candidates) == 0 {
		return nil, errors.New("vertex: no proxy nodes available and direct connection is disabled")
	}

	cd := candidates[0]
	client, err := getTLSClient(cd.NodeKey)
	if err != nil {
		return nil, err
	}

	// Mint once and retry with the same token — same rationale as probeSingle.
	rf := probeFetcher(cd)
	token, err := rf.FetchRecaptchaTokenWithClient(ctx, client)
	if err != nil {
		return nil, err
	}

	const verifyRetries = 3
	var lastErr error
	for attempt := 0; attempt < verifyRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		payload, perr := c.buildCountTokensPayload(model, geminiPayload, token)
		if perr != nil {
			return nil, perr
		}

		req, rerr := fhttp.NewRequestWithContext(ctx, http.MethodPost, probeTarget(cd), bytes.NewReader(payload))
		if rerr != nil {
			return nil, rerr
		}
		setFhttpHeaders(req.Header)

		resp, derr := client.Do(req)
		if derr != nil {
			return nil, derr
		}

		if resp.StatusCode != http.StatusOK {
			e := readStatusError(resp.Body, resp.StatusCode, "upstream returned status")
			if isVerifyFailure(e) && attempt < verifyRetries-1 {
				lastErr = e
				backoff(attempt)
				continue
			}
			return nil, e
		}

		bodyBytes, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		var envelope []struct {
			Results []struct {
				Data   map[string]any `json:"data"`
				Errors []any          `json:"errors"`
			} `json:"results"`
		}
		if jerr := json.Unmarshal(bodyBytes, &envelope); jerr != nil {
			return nil, fmt.Errorf("decode count_tokens envelope: %w | raw=%s", jerr, truncateBytes(bodyBytes, 400))
		}

		// CountTokens response shape (verified live):
		//   [{"results": [{"data": {"ui": {"countTokensV2": {"totalTokens": 1}}} }]}]
		// i.e., data.ui.countTokensV2.totalTokens — not top-level data.totalTokens.
		var firstTotal any
		var firstErr error
		for _, env := range envelope {
			for _, res := range env.Results {
				if len(res.Errors) > 0 && firstErr == nil {
					b, _ := json.Marshal(res.Errors)
					firstErr = fmt.Errorf("upstream execution errors: %s", string(b))
				}
				if res.Data == nil {
					continue
				}
				if ui, ok := res.Data["ui"].(map[string]any); ok {
					if ct2, ok := ui["countTokensV2"].(map[string]any); ok {
						if tt, exists := ct2["totalTokens"]; exists && firstTotal == nil {
							firstTotal = tt
						}
					}
				}
			}
		}
		if firstErr != nil && isVerifyFailure(firstErr) && attempt < verifyRetries-1 {
			lastErr = firstErr
			backoff(attempt)
			continue
		}
		if firstErr != nil && firstTotal == nil {
			return nil, firstErr
		}
		if firstTotal == nil {
			return nil, errors.New("count_tokens: response did not contain totalTokens")
		}
		return map[string]any{"totalTokens": firstTotal}, nil
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("count_tokens: upstream could not be verified after token retries")
}

func isFatalRequestError(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "invalid argument") ||
		strings.Contains(s, "model not found") ||
		strings.Contains(s, "bad request") ||
		strings.Contains(s, "unsupported") ||
		strings.Contains(s, "unimplemented")
}

type streamingObjectParser struct {
	parts     []string
	completed []string
	started   bool
	braces    int
	inStr     bool
	escaped   bool
}

func (p *streamingObjectParser) feed(text string) {
	if text == "" {
		return
	}
	startIdx := -1
	if p.started {
		startIdx = 0
	}

	for idx := 0; idx < len(text); idx++ {
		char := text[idx]
		if !p.started {
			if char != '{' {
				continue
			}
			p.started = true
			p.braces = 1
			p.inStr = false
			p.escaped = false
			startIdx = idx
			continue
		}

		if p.inStr {
			if p.escaped {
				p.escaped = false
				continue
			}
			if char == '\\' {
				p.escaped = true
				continue
			}
			if char == '"' {
				p.inStr = false
			}
			continue
		}

		if char == '"' {
			p.inStr = true
		} else if char == '{' {
			p.braces++
		} else if char == '}' {
			p.braces--
			if p.braces == 0 {
				if startIdx != -1 {
					part := text[startIdx : idx+1]
					p.parts = append(p.parts, part)
				}
				p.completed = append(p.completed, strings.Join(p.parts, ""))
				p.parts = []string{}
				p.started = false
				p.inStr = false
				p.escaped = false
				startIdx = -1
			}
		}
	}

	if p.started && startIdx != -1 {
		p.parts = append(p.parts, text[startIdx:])
	}
}

func (p *streamingObjectParser) popComplete() []string {
	out := p.completed
	p.completed = nil
	return out
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// HealthCheckURL GETs a URL through the same Chrome-impersonated TLS
// client real traffic uses. Plain net/http is fingerprint-blocked by some
// CDNs (Cloudflare drops Go's default ClientHello), which made the admin
// relay test report false negatives for healthy Workers.
func HealthCheckURL(ctx context.Context, rawURL string) (int, []byte, error) {
	client, err := getTLSClient("")
	if err != nil {
		return 0, nil, err
	}
	req, rerr := fhttp.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if rerr != nil {
		return 0, nil, rerr
	}
	resp, derr := client.Do(req)
	if derr != nil {
		return 0, nil, derr
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return resp.StatusCode, b, nil
}
