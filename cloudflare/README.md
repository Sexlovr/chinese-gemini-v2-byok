# BYOK Gemini Gateway — Cloudflare Worker

The [chinese-gem](../) BYOK gateway as a single Cloudflare Worker: the same
model catalog, suffix conventions, per-family thinking tables, tool-schema
sanitization and three wire formats as the Go Cloud Run service (`cmd/byok`),
with zero dependencies. If you can run `npx wrangler deploy`, you can run
this.

Upstream is the Vertex publishers route (Express Mode `AQ.` keys via
`x-goog-api-key`), with AI Studio routing for `ai:`-tagged / `AIza` keys.
Clients bring their own key per request — nothing is stored server-side.

## Deploy

```bash
cd cloudflare
npx wrangler deploy          # first run: wrangler login / wrangler init first
```

Or dashboard-only: Workers & Pages → Create → "Connect to Git" → pick this
repo, set the build output directory to `cloudflare/`. No build step.

### Configuration (all optional)

| Variable | Meaning |
| --- | --- |
| *(none)* | Pure BYOK mode — every client passes its own key per request |
| `API_KEYS` | Comma-separated client keys (gate). BYOK keys bypass it |
| `VERTEX_KEYS` | Server-side static pool (`vr=k1,k2;ai=k3` or plain list) |
| `CORS_ORIGIN` | unset/`*` = any origin; specific origin echoed on match |
| `VERTEX_BASE_URL` | Upstream override (self-hosted relays / tests) |
| `AI_STUDIO_BASE_URL` | Override for the ai-studio provider base |

Secrets: `npx wrangler secret put API_KEYS` (or set them as plain
variables — none of these are secrets in BYOK mode).

## Endpoints

| Endpoint | Wire format |
| --- | --- |
| `GET /health` | gateway status |
| `GET /v1/models` (also `/models`) | catalog incl. all suffix variants |
| `POST /v1/chat/completions` | OpenAI Chat, stream + non-stream |
| `POST /v1/messages` | Anthropic Messages, stream + non-stream |
| `POST /v1/messages/count_tokens` | char/4 approximation |
| `POST /v1/responses` | OpenAI Responses, stream + non-stream |
| `POST /gemini/{model}:{action}` | native Gemini passthrough (also `/v1beta/…`, `/v1/…`) |

### Model suffixes

`-xhigh -high -medium -low -minimal -off` map to per-model thinking levels
(Gemini 2.5 uses budgets), `-search` injects the `googleSearch` tool, and
`-fakestream-<N>sec-<ll|ww|ss>` paces a non-stream response into an SSE
replay. Example: `gemini-4-neon-xhigh`, `gemini-3.5-flash-search`.

### Keys (BYOK)

Any of `?key=`, `Authorization: Bearer`, `x-api-key`, `x-goog-api-key`:

- single key: `AQ.x…` (Vertex) or `AIza…` (AI Studio)
- comma list: `AQ.k1,AQ.k2` (round-robin across requests + rotate-on-retry for per-key failures)
- section form: `ai=k1,k2;vr=k3`
- explicit tags: `ai:KEY` / `vr:KEY`

Keys are displayed everywhere (logs, `/health last_requests`) as **provider + last 4 chars** — `vr:ABCD` (Vertex) / `ai:WXYZ` (AI Studio) — never a leaky prefix.

### Last-request trace

`GET /health` carries `last_requests` (50 most recent, newest first): `chunks` delivered to the client, upstream `status` + `error` snippet, `attempts`, key label, `via`, and view-time diagnostics for in-flight requests (`hung-no-first-byte` / `stalled-mid-stream` — 120s without progress).
### Point clients at it

```bash
curl https://<worker>.workers.dev/v1/chat/completions \
  -H "Authorization: Bearer AQ.your-express-key" \
  -H "content-type: application/json" \
  -d '{"model":"gemini-4-neon-xhigh","messages":[{"role":"user","content":"hi"}]}'
```

OpenAI SDK: base URL `https://<worker>.workers.dev/v1`, api key = your AQ key.
Anthropic SDK: base URL `https://<worker>.workers.dev`, same key. ZCode /
Claude Code: OpenAI-compatible provider with the base URL above — the tool
schema sanitizer keeps agentic tool calls from 400ing upstream.

## Testing

```bash
cd cloudflare/test
node mock_upstream.mjs &        # fake Vertex on :9701
node harness.mjs &              # serves the Worker on :9702
bash e2e.sh                     # ~45 checks
```

No Cloudflare account needed — the harness serves the same `worker.js`
through Node's web-standard fetch, and `wrangler dev` runs the identical file.

## Differences vs the Cloud Run service

Inherent to Workers, not gaps in the port:

- **Per-isolate state** — `sigStore` (thought signatures), provider
  auto-detection cache and the static key pool live in isolate memory. A
  restart degrades exactly like the Go service's documented loss path
  (text-history replay, re-detection on next request); it never errors.
- **No admin dashboard / dynamic pools** — that needs persistent storage
  (KV/D1 would be the porting path). Static `VERTEX_KEYS` still works.
- **No Tor egress** — Workers cannot open arbitrary sockets.
- **Image URL fetches** can only reach the public internet, so the Go
  service's private/loopback-host refusal is covered structurally.

Everything else — retry ladder (10 attempts, salvage-from-503, penalty
self-heal, wrong-provider flip), safety-OFF injection, prefill/continuation
handling, fakestream pacing — behaves identically to `cmd/byok`.
