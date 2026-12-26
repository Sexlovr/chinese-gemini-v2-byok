# BYOK — Bring Your Own Key Gemini Gateway

Standalone Go service (`cmd/byok`) on the `byok` branch. Clients bring an **Express Mode AQ key** (`AQ.Ab8...` from Agent Studio / Cloud Console express signup); the service relays to the Vertex publishers route.

## Wire (verified live 2026-08-28)

```
POST https://aiplatform.googleapis.com/v1/publishers/google/models/{model}:generateContent
x-goog-api-key: AQ.Ab8...
```

Streaming uses `:streamGenerateContent?alt=sse` upstream and is re-emitted as OpenAI SSE downstream.

## Endpoints

| Path | Wire | Streaming |
|---|---|---|
| `POST /v1/chat/completions` | OpenAI | `stream: true` → OpenAI SSE (reasoning_content included) |
| `POST /gemini/{model}:generateContent` | Gemini passthrough | no |
| `POST /gemini/{model}:streamGenerateContent` | Gemini passthrough | upstream SSE passed through |
| `POST /v1beta/models/{model}:{action}` | Gemini passthrough | same |
| `POST /v1beta/publishers/google/models/{model}:{action}` | Gemini passthrough | same |
| `GET /v1/models`, `/models` | OpenAI list | — |
| `GET /health` | — | — |

## Model suffixes (go-advanced convention)

Append to any model: `-high` `-medium` `-low` `-minimal` `-off` `-search`

- Gemini 3.x → `generationConfig.thinkingConfig.thinkingLevel` (`-off` → LOW + `includeThoughts:false`; `-minimal` → LOW)
- Gemini 2.5 → `thinkingBudget` (HIGH=-1, MEDIUM=8192, LOW=2048, MINIMAL=512, OFF=0)
- `-search` → injects `tools:[{"googleSearch":{}}]`

Compound suffixes work: `gemini-3.7-flash-high-search`.

Safety settings are **forced OFF** on every upstream call.

## Retries

Up to **10 attempts** with jittered linear backoff on: 429, 408, 5xx, and 403-quota. Non-retryable errors pass through immediately.

## Keys

**BYOK (primary):** pass your AQ key per request — `Authorization: Bearer AQ.Ab8...`, `?key=AQ.Ab8...`, or `x-api-key:`. Keys that look like upstream keys (AQ./AIza prefix) are forwarded as-is and never checked against server keys.

**Server pool (optional):** set `VERTEX_KEYS=AQ.key1,AQ.key2` for round-robin keys when the client sends a server-issued client key (or no auth if `API_KEYS` is unset).

`API_KEYS=k1,k2` optionally gates the service itself for non-BYOK usage.

## Models

From the go-advanced list: gemini-2.5/flash/lite/pro, gemini-3-flash-preview, 3-pro-preview, 3.1-*, 3.5-flash*, 3.6-flash, **3.7-flash**, gemini-4, gemini-enterprise-agent. Note (live-probed): express keys currently 404 on `gemini-3-pro-preview`; 3-flash/2.5-pro/2.5-flash-lite/3.7-flash work.

## Tor egress (optional — different exit IP for upstream calls)

Set `TOR_ENABLED=1` and **all** upstream `aiplatform.googleapis.com` traffic exits via Tor:

- `TOR_SOCKS` (default `127.0.0.1:9050`) — SOCKS5 proxy address
- `TOR_CONTROL` (default `127.0.0.1:9051`) — Tor control port for NEWNYM circuit rotation
- `TOR_CONTROL_PASSWORD` — control-port auth (plaintext; Tor verifies against your HashedControlPassword)
- `TOR_SOCKS_USER` / `TOR_SOCKS_PASS` — if your Tor requires SOCKS auth

**Rotation semantics** (ported from tor-relay's TorCircuitAgent): every upstream attempt signals `SIGNAL NEWNYM`, but Tor enforces a **10-second rotation floor** — requests inside the window reuse the current circuit rather than blocking. So under burst traffic you get a fresh exit IP every ~10s; at low traffic every request rides a fresh circuit. `/health` exposes the current `tor.exitIP` so you can watch rotation live.

Honest expectation-setting (live-probed Sept 1): the express-key quota is **project-bound** (429 RESOURCE_EXHAUSTED on the project bucket), so Tor does **not** multiply your daily quota. What it does do: (1) rotates the egress fingerprint — relevant to the per-window admit shaping we saw on `gemini-3.7-flash`, and (2) hides your origin IP from Google. For real throughput, add more AQ keys from different projects via `VERTEX_KEYS` (or have clients bring their own).

### Deploy with Tor (Railway)

1. Base the service on the `byok` branch; build target `byok`.
2. Add `tor` to the image (e.g. nixpkgs or a Dockerfile layer: `apt-get install -y tor`).
3. Set env: `TOR_ENABLED=1` (+ optionally `TOR_SOCKS`/`TOR_CONTROL` overrides).
4. `cmd/byok/start-tor.sh` (wired via `entrypoint.hf.sh` when `BUILD_TARGET=byok`) boots the daemon, waits for the SOCKS port, then execs the gateway. Tor runs with `IsolateDestAddr` so different upstream hosts never share a circuit.
5. Verify on `/health` — the `tor.exitIP` field should differ from your Railway egress IP, and change across calls ≥10s apart.

## Run

Local: `go build -o byok ./cmd/byok && VERTEX_KEYS=AQ.xxx ./byok` (PORT default 8070).

HF Space: set `REPO_BRANCH=byok`, `BUILD_TARGET=byok`, and `VERTEX_KEYS` (or nothing for pure BYOK). Space clones the branch, builds `cmd/byok`, runs on :7860.

Quota intel: ~250 req/day per project (midnight Pacific reset) — rotate AQ keys from different projects in `VERTEX_KEYS` or client-side.
