# go-decoded-v2 — Binary Re-Decode Notes

Fresh decode of the working binary (`go-binary-service` branch, file `app`,
36.8 MB stripped ELF x86-64) into source, fixing the gaps in the earlier
`go-dev-mode` restoration.

## Toolchain used

- **GoReSym v3.4** (Mandiant) — recovered 485 app function names + addresses
  from `.gopclntab` despite stripping, plus build info
  (`go1.26.3`, module `github.com/bsfdsagfadg/vertex/cmd/vproxy`)
- **radare2 5.9.8** — targeted disassembly of the recovered functions
- Custom Node scanners (LEA cross-reference finder, rodata string extractor)

## Original source layout (recovered from pclntab file table)

```
cmd/vproxy/main.go
internal/api/      admin anti429 audio auth fakestream gemini images metrics
                   models nodes_admin pprof server
internal/config/   config models
internal/jsonx/    jsonx
internal/metrics/  metrics
internal/nodes/    store
internal/recaptcha/ pool recaptcha
internal/spool/    spool
internal/transform/ image maputil params partcleaner request response strutil
internal/transport/ client codec headers mihomo
internal/vertex/   client counttokens errors media net parser payload racing stream
```

## Root causes found (why go-dev-mode misbehaved)

### 1. Streaming dropped chunks — missing `ui` unwrap  [FIXED]

The batchGraphql stream wraps chunks as:

```json
{"results":[{"data":{"ui":{"streamGenerateContentAnonymous":[ CHUNK, ... ]}}}]}
```

- Binary: `processStreamingObject` @0x1348560 references `"ui"` and
  `"streamGenerateContentAnonymous"` — unwraps the nesting, then reads
  candidates/usageMetadata/modelVersion/responseId/promptFeedback per chunk
  (`extractChunk` @0x1349080).
- Restored source: read `data.candidates` directly → every ui-nested chunk
  was silently dropped ("partially streaming the response").
- Python reference agrees: `src/api/vertex_client.py:1392-1406`.

Fix: `internal/vertex/parser.go` (`ParseUpstreamData`), wired into
`scanStream` and `probeSingle`.

### 2. Thinking parameters never sent  [FIXED]

`ConvertChatRequest` @0x78a620 in the binary contains two thinking inputs
that the restoration dropped entirely (verified: `reasoning_effort`,
`thinkingBudget`, `budget_tokens` strings exist ONLY in the binary):

**a) OpenAI `reasoning_effort`** (@0x78c14d, map init @0x7814e9):

| request value (lowercased) | thinkingLevel sent |
|---|---|
| none    | NONE    |
| minimal | MINIMAL |
| low     | LOW     |
| medium  | MEDIUM  |
| high    | HIGH    |
| xhigh   | HIGH    |

**b) Anthropic-style `thinking` object** (@0x78c3a1):

```json
{"thinking": {"type": "enabled", "budget_tokens": 8192}}
```

- `type: "enabled"`  → `thinkingLevel: "MEDIUM"` (static @0x1852410)
- `type: "disabled"` → `thinkingLevel: "NONE"`   (static @0x1852420)
- `budget_tokens`    → `thinkingBudget: <value>`

The binary does NOT do model-suffix thinking, does NOT send `includeThoughts`,
and uppercases the level in `convertToGeminiFormat` (@0x796c4f).

Fix: `internal/transform/params.go`; invalid `"OFF"` levels normalized to
`MINIMAL` (upstream rejects OFF).

### 3. Hard 30s timeout truncating long streams  [FIXED]

Binary: `transport.CreateSession` @0x132ce80 sources the tls-client timeout
from config (closure `WithTimeoutSeconds.func1` @0x132d3a0 multiplies by
1e9 → `client.Timeout`). The restored source hardcoded
`WithTimeoutSeconds(30)` — bogdanfinn's timeout covers the WHOLE exchange
including SSE body reads, so any generation >30s was cut mid-stream.

Fix: config key `request_timeout_seconds` (default 300).

### 4. Usage dropped reasoning tokens  [FIXED]

Binary `ConvertUsage` @0x79a1e0 reads `promptTokenCount`,
`candidatesTokenCount`, `thoughtsTokenCount`, `toolUsePromptTokenCount`,
`totalTokenCount`, `promptTokensDetails.cachedContentTokenCount` and emits
`reasoning_tokens` / `cached_tokens` details. Fix:
`internal/transform/response.go` (`ConvertUsageRich`).

### 5. thoughtSignature round-trip missing  [FIXED]

Gemini 3 requires signatures on replayed functionCall history. Binary has
`EncodeThoughtSignature` @0x788e40 and the `skip_thought_signature_validator`
sentinel (base64). Tool calls now carry `thought_signature` back to clients
and request-side history gets the sentinel when missing (also mirrors
`src/api/oai_adapter.py:921-936`). Function names are sanitized to
`[A-Za-z0-9_.-]` like the Python reference.

## Function map (app packages, recovered via GoReSym)

See `tools/goresym.json` in the workspace for the full 485-symbol list with
addresses. Key ones referenced above are cited inline in the new files.

## Behavior decisions

- Model-suffix thinking (`-high` etc.) is kept as a go-dev-mode extra, but
  only applies when the client sent no explicit `reasoning_effort`/`thinking`
  (binary parity for the primary path).
- `-search` / `-fakestream` suffixes untouched.
