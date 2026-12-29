# BYOK — Bring Your Own Key Gemini Gateway

Standalone Go service (`cmd/byok`) on the `byok` branch. Clients bring an **Express Mode AQ key** (`AQ.Ab8...` from Agent Studio / Cloud Console express signup); the service relays to the Vertex publishers route.

## Wire (verified live 2026-08-28)

```
POST https://aiplatform.googleapis.com/v1/publishers/google/models/{model}:generateContent
x-goog-api-key: AQ.Ab8...
```

Streaming uses `:streamGenerateContent?alt=sse` upstream and is re-emitted as OpenAI SSE downstream.

`VERTEX_BASE_URL` overrides the upstream base URL (self-hosted relays / integration tests against a local mock); default is Google's publishers route.

## Endpoints

| Path | Wire | Streaming |
|---|---|---|
| `POST /v1/chat/completions` | OpenAI | `stream: true` → OpenAI SSE (reasoning_content included) |
| `POST /v1/messages` | **Anthropic Messages** (Claude SDK shape) | `stream: true` → Anthropic SSE (`message_start` … `message_stop`, thinking/text/tool_use blocks) |
| `POST /v1/messages/count_tokens` | Anthropic | — (char/4 approximation) |
| `POST /v1/responses` | **OpenAI Responses** (Responses API shape) | `stream: true` → `response.created` / `response.output_text.delta` / `response.completed` |
| `POST /gemini/{model}:generateContent` | Gemini passthrough | no |
| `POST /gemini/{model}:streamGenerateContent` | Gemini passthrough | upstream SSE passed through |
| `POST /v1beta/models/{model}:{action}` | Gemini passthrough | same |
| `POST /v1beta/publishers/google/models/{model}:{action}` | Gemini passthrough | same |
| `GET /v1/models`, `/models` | OpenAI list | — |
| `GET /health` | — | — |

The Anthropic and Responses surfaces translate onto the same pipeline as
`/v1/chat/completions` — suffixes, per-model thinking clamping, BYOK keys,
retries and safety-OFF all behave identically. Both are **stateless**: `store`
/ `previous_response_id` / conversation state are not persisted; send the
full conversation each turn. Anthropic `thinking` (`{type:"enabled",
budget_tokens:N}`) and Responses `reasoning.effort` both map onto the
per-model thinking levels.

## Model suffixes (go-advanced convention)

Append to any model: `-xhigh` `-high` `-medium` `-low` `-minimal` `-off` `-search`

- Gemini 3.x → `generationConfig.thinkingConfig.thinkingLevel` (`-off` → LOW + `includeThoughts:false`; `-minimal` → LOW)
- Gemini 2.5 → `thinkingBudget` (HIGH=-1, MEDIUM=8192, LOW=2048, MINIMAL=512, OFF=0)
- Gemini 4 element family → `thinkingLevel` only; **`thinkingBudget` is rejected upstream (400) and never sent**. `-xhigh` is native on neon/hydrogen/helium; carbon/argon clamp it to HIGH. `-off`/`-minimal` clamp to each model's lowest supported level (LOW, or MINIMAL on helium).
- `-search` → injects `tools:[{"googleSearch":{}}]`

Compound suffixes work: `gemini-4-neon-xhigh-search`.

Safety settings are **forced OFF** on every upstream call.

## Retries

Up to **10 attempts** with jittered linear backoff on: 429, 408, 5xx, and 403-quota. Non-retryable errors pass through immediately.

## Keys

**BYOK (primary):** pass your AQ key per request — `Authorization: Bearer AQ.Ab8...`, `?key=AQ.Ab8...`, or `x-api-key:`. Keys that look like upstream keys (AQ./AIza prefix) are forwarded as-is and never checked against server keys.

**Server pool (optional):** set `VERTEX_KEYS=AQ.key1,AQ.key2` for round-robin keys when the client sends a server-issued client key (or no auth if `API_KEYS` is unset).

`API_KEYS=k1,k2` optionally gates the service itself for non-BYOK usage.

## Models

Flash line: 2.5-flash{,-image,-lite,-pro}, 3-flash-preview, 3-pro-image, 3.1-*, 3.5-flash{,-lite}, 3.6-flash, 3.7-flash, **3.8-flash**.

**Gemini 4 element family** (Dec 2026, docs.cloud.google.com/gemini-enterprise-agent-platform + aistudio what's-new-gemini-helium):

| Model | Wire id | Thinking levels | Default | Notes |
|---|---|---|---|---|
| Neon | `gemini-4-neon` | LOW MEDIUM HIGH **XHIGH** | HIGH | frontier agent/coding; succeeds 3.1-pro; cyber variant exists (Fairwind-only) |
| Hydrogen | `gemini-4-hydrogen` | LOW MEDIUM HIGH **XHIGH** | HIGH | high-volume; succeeds 3.8-flash |
| Carbon | `gemini-4-carbon` | LOW MEDIUM HIGH | MEDIUM | deep reasoning/architecture; enterprise-verified only |
| Argon | `gemini-4-argon` | LOW MEDIUM HIGH | MEDIUM | earlier G4 tier |
| Helium | `gemini-helium` | **MINIMAL** LOW MEDIUM HIGH **XHIGH** | HIGH | newest (Dec 18); **no `gemini-4-` prefix**; only model with near-off MINIMAL |

Family rules: `thinking_budget` and `thinking_level:"MINIMAL"` both return **HTTP 400** on neon/hydrogen/carbon/argon (helium accepts MINIMAL) — the gateway strips budgets and approximates them as levels; `temperature`/`top_p`/`top_k` are ignored upstream; penalties and `candidate_count>1` 400.

Still 404 live (kept out): `gemini-2.5`, `gemini-3`, `gemini-3-pro-preview`, `gemini-4`, `gemini-enterprise-agent`. Re-probe per project — the Sep 2026 probe was one express key project.

## Tor egress (optional — different exit IP for upstream calls)

Set `TOR_ENABLED=1` and **all** upstream `aiplatform.googleapis.com` traffic exits via Tor:

- `TOR_SOCKS` (default `127.0.0.1:9050`) — SOCKS5 proxy address
- `TOR_CONTROL` (default `127.0.0.1:9051`) — Tor control port for NEWNYM circuit rotation
- `TOR_CONTROL_PASSWORD` — control-port auth (plaintext; Tor verifies against your HashedControlPassword)
- `TOR_SOCKS_USER` / `TOR_SOCKS_PASS` — if your Tor requires SOCKS auth

**Rotation semantics** (ported from tor-relay's TorCircuitAgent): every upstream attempt signals `SIGNAL NEWNYM`, but Tor enforces a **10-second rotation floor** — requests inside the window reuse the current circuit rather than blocking. So under burst traffic you get a fresh exit IP every ~10s; at low traffic every request rides a fresh circuit. `/health` exposes the current `tor.exitIP` so you can watch rotation live.

Honest expectation-setting (live-probed Sept 1): the express-key quota is **project-bound** (429 RESOURCE_EXHAUSTED on the project bucket), so Tor does **not** multiply your daily quota. What it does do: (1) rotates the egress fingerprint — relevant to the per-window admit shaping we saw on `gemini-3.7-flash`, and (2) hides your origin IP from Google. For real throughput, add more AQ keys from different projects via `VERTEX_KEYS` (or have clients bring their own).

### Tor URL-rewrite fronts (optional — no local Tor daemon needed)

Set `TOR_PROXY_URL` to one or more **public tor-relay fronts** (comma list, each may carry `?key=SECRET`) and every **Vertex** attempt races them all — first 200 wins, losers drained:

```
TOR_PROXY_URL="https://front1.example?key=shh,https://front2.example"
TOR_COPIES=3   # each URL expands to N racing candidates (default 3, max 8)
```

- **URL-rewrite mode** (imported from the railway branch's `tor_proxy_url`): requests go to `{front}/proxy?url={escaped-target}[&key=]`, the relay pipes them through tor and rotates its exit IP per request (NEWNYM) — so ONE URL × N copies genuinely races N distinct IP pools.
- **VERTEX ONLY.** AI Studio keys always dial direct (tor exits are challenged against `generativelanguage`).
- No daemon, no SOCKS — works anywhere the service can make outbound HTTPS calls (Railway, HF, Cloud Run).
- Semantics: per-key retry ladder unchanged — per-key failures rotate keys, retries re-race the fronts; a 503-with-candidates body still gets salvaged; fronts carry no cooldown state (tor transient errors are circuit-rotation noise).
- `/health` shows `torFronts: {count, urls}`.

**All of it is live-controlled from the dashboard** — `/admin` → *Routing & Timeouts*: front URL list, on/off toggle, race copies, and the upstream deadline (30-600s). Saved settings persist in `byok-state.json` and override the env defaults after a redeploy; `TOR_PROXY_URL` / `TOR_COPIES` / `REQUEST_TIMEOUT_SECONDS` only seed the boot state. The *Last Requests* table renders the same trace ring as `/health` `last_requests` right inside the dashboard.

### Deploy with Tor (Railway)

1. Base the service on the `byok` branch; build target `byok`.
2. Add `tor` to the image (e.g. nixpkgs or a Dockerfile layer: `apt-get install -y tor`).
3. Set env: `TOR_ENABLED=1` (+ optionally `TOR_SOCKS`/`TOR_CONTROL` overrides).
4. `cmd/byok/start-tor.sh` (wired via `entrypoint.hf.sh` when `BUILD_TARGET=byok`) boots the daemon, waits for the SOCKS port, then execs the gateway. Tor runs with `IsolateDestAddr` so different upstream hosts never share a circuit.
5. Verify on `/health` — the `tor.exitIP` field should differ from your Railway egress IP, and change across calls ≥10s apart.

## Last-request trace (what ACTUALLY happened)

`GET /health` now carries `last_requests` — the 50 most recent client requests, newest first:

```json
{
  "id": 2, "ts": "2026-12-29T07:47:33Z", "surface": "chat",
  "model": "gemini-4-neon", "stream": true,
  "key": "vr:1234", "via": "tor:front.example#2",
  "attempts": 1, "status": 200, "chunks": 3, "outcome": "ok"
}
```

- **chunks** — how many SSE events reached the client (non-stream = 1). The "did it deliver or just hang" answer.
- **status / error** — what upstream actually said (or the network error).
- **key** — provider + last 4 chars only: `vr:ABCD` (Vertex) / `ai:WXYZ` (AI Studio). Never a prefix that could leak key material.
- **via** — egress: `direct` / `socks-tor` / `tor:host#N` (which front won the race).
- **outcome** — `ok` / `upstream_error` / `network_error`; in-flight requests get view-time diagnostics: `hung-no-first-byte` (120s without a first chunk) / `stalled-mid-stream` (120s without chunk progress).

## Run

Local: `go build -o byok ./cmd/byok && VERTEX_KEYS=AQ.xxx ./byok` (PORT default 8070).

HF Space: set `REPO_BRANCH=byok`, `BUILD_TARGET=byok`, and `VERTEX_KEYS` (or nothing for pure BYOK). Space clones the branch, builds `cmd/byok`, runs on :7860.

Quota intel: ~250 req/day per project (midnight Pacific reset) — rotate AQ keys from different projects in `VERTEX_KEYS` or client-side.
