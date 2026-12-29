// worker.js — BYOK Gemini gateway as a Cloudflare Worker.
//
// A faithful JavaScript port of cmd/byok (the Go Cloud Run service): the
// same model catalog, suffix conventions, per-family thinking tables, tool
// schema sanitization, three client-facing wire formats, provider routing,
// retries and safety-OFF injection — with zero dependencies, so `wrangler
// deploy` is all it takes.
//
// Upstream: Vertex publishers route with an Express Mode AQ key
// (x-goog-api-key), or AI Studio for ai:-tagged/AIza keys:
//
//   POST {VERTEX_BASE_URL}{model}:generateContent
//   POST {VERTEX_BASE_URL}{model}:streamGenerateContent?alt=sse
//
// Client-facing endpoints (identical to the Go service):
//
//   GET  /health
//   GET  /v1/models                              (also /models)
//   POST /v1/chat/completions                    OpenAI wire, stream + non-stream
//   POST /v1/messages                           Anthropic Messages wire
//   POST /v1/messages/count_tokens              Anthropic count_tokens (char/4)
//   POST /v1/responses                          OpenAI Responses wire
//   POST /gemini/{model}:{action}               Gemini passthrough (also /v1beta/…, /v1/…)
//
// Model suffixes: -xhigh -high -medium -low -minimal -off -search and
// -fakestream-<N>sec-<ll|ww|ss>. Safety is forced OFF on every upstream
// call. Retries: 10 attempts on 429/408/5xx/quota-403 with jittered backoff.
// Auth: clients pass their upstream key per request (?key=, Bearer, x-api-key,
// x-goog-api-key); optional API_KEYS gate; VERTEX_KEYS static pool env.
//
// Worker-vs-CloudRun differences (inherent to the platform, not the port):
//   - sigStore / provider-flip cache / static key pool are PER-ISOLATE
//     in-memory state — a restart loses them and degrades exactly like the
//     Go service's documented loss path (text-history replay, re-detection).
//   - No admin dashboard / dynamic pools (needs persistent storage).
//   - No Tor egress (Workers cannot open arbitrary sockets).

// ---------------------------------------------------------------------------
// config
// ---------------------------------------------------------------------------

const DEFAULT_VERTEX_BASE = "https://aiplatform.googleapis.com/v1/publishers/google/models/";
const DEFAULT_AI_BASE = "https://generativelanguage.googleapis.com/v1beta/models/";

function upstreamBase(env) {
  const b = (env.VERTEX_BASE_URL || "").trim();
  return b ? b.replace(/\/+$/, "") + "/" : DEFAULT_VERTEX_BASE;
}
function aiStudioBase(env) {
  const b = (env.AI_STUDIO_BASE_URL || "").trim();
  return b ? b.replace(/\/+$/, "") + "/" : DEFAULT_AI_BASE;
}
function splitList(s) {
  return String(s || "").split(",").map((x) => x.trim()).filter(Boolean);
}

// Model list — mirrors the Go modelList (live-probed via countTokens,
// 2026-09-05). Gemini 4 element family + helium per the Dec 2026 docs.
const modelList = [
  "gemini-2.5-flash", "gemini-2.5-flash-image", "gemini-2.5-flash-lite", "gemini-2.5-pro",
  "gemini-3-flash-preview", "gemini-3-pro-image",
  "gemini-3.1-flash-image", "gemini-3.1-flash-lite", "gemini-3.1-flash-lite-image", "gemini-3.1-pro-preview",
  "gemini-3.5-flash", "gemini-3.5-flash-lite", "gemini-3.6-flash", "gemini-3.7-flash", "gemini-3.8-flash",
  "gemini-4-argon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-neon",
  "gemini-helium",
];

// Every safety category upstream still accepts, forced OFF.
const safetyOff = [
  { category: "HARM_CATEGORY_HATE_SPEECH", threshold: "OFF" },
  { category: "HARM_CATEGORY_DANGEROUS_CONTENT", threshold: "OFF" },
  { category: "HARM_CATEGORY_SEXUALLY_EXPLICIT", threshold: "OFF" },
  { category: "HARM_CATEGORY_HARASSMENT", threshold: "OFF" },
  { category: "HARM_CATEGORY_CIVIC_INTEGRITY", threshold: "OFF" },
];

// ---------------------------------------------------------------------------
// model id / suffix parsing + thinking tables
// ---------------------------------------------------------------------------

const FAKESTREAM_RE = /-fakestream-(\d{1,3})sec-(ll|ww|ss)\b/;

function stripFakestream(m) {
  return m.replace(FAKESTREAM_RE, "");
}

function parseFakestream(full) {
  const m = FAKESTREAM_RE.exec(full);
  if (!m) return null;
  return { seconds: Math.min(300, Math.max(1, parseInt(m[1], 10))), mode: m[2] };
}

// parseModel strips suffixes: [base, thinking level ("" = model default), search flag].
function parseModel(full) {
  let m = full;
  let search = false;
  if (m.includes("-search")) {
    search = true;
    m = m.split("-search").join("");
  }
  // fakestream trails the level suffix in the user's convention — strip first.
  m = stripFakestream(m);
  let level = "";
  for (const [sfx, lvl] of [
    ["-xhigh", "XHIGH"], ["-medium", "MEDIUM"], ["-minimal", "MINIMAL"],
    ["-high", "HIGH"], ["-low", "LOW"], ["-off", "OFF"],
  ]) {
    if (m.endsWith(sfx)) {
      level = lvl;
      m = m.slice(0, -sfx.length);
      break;
    }
  }
  return [m, level, search];
}

const thinkOrder = { MINIMAL: 0, LOW: 1, MEDIUM: 2, HIGH: 3, XHIGH: 4 };

// Thinking levels each model family accepts (live probing + Dec 2026 docs).
function thinkingSupport(base) {
  if (base === "gemini-4-neon" || base === "gemini-4-hydrogen") return ["LOW", "MEDIUM", "HIGH", "XHIGH"];
  if (base === "gemini-helium") return ["MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH"];
  if (base === "gemini-4-carbon" || base === "gemini-4-argon") return ["LOW", "MEDIUM", "HIGH"];
  if (base === "gemini-3.7-flash" || base.startsWith("gemini-3.8")) return ["LOW", "MEDIUM", "HIGH"];
  if (base === "gemini-3.1-pro-preview") return ["LOW", "MEDIUM", "HIGH"];
  if (base === "gemini-3-pro-preview" || base === "gemini-3-pro-image") return ["LOW", "HIGH"];
  if (base === "gemini-3.1-flash-image" || base === "gemini-3.1-flash-lite-image") return ["MINIMAL", "HIGH"];
  if (base.startsWith("gemini-3")) return ["MINIMAL", "LOW", "MEDIUM", "HIGH"];
  return ["LOW", "MEDIUM", "HIGH"];
}

function lowestThinking(allowed) {
  let best = "", bestD = 99;
  for (const a of allowed) {
    if (a in thinkOrder && thinkOrder[a] < bestD) {
      best = a;
      bestD = thinkOrder[a];
    }
  }
  return best || "LOW";
}

// Exact match wins; else the closest level at-or-below the request (cheaper,
// safer); else the smallest level above it.
function clampThinking(allowed, want) {
  if (allowed.includes(want)) return want;
  const wi = thinkOrder[want];
  if (wi === undefined) return lowestThinking(allowed);
  let best = "", bestD = 99;
  for (const a of allowed) {
    const d = thinkOrder[a];
    if (d !== undefined && d <= wi && wi - d < bestD) {
      best = a;
      bestD = wi - d;
    }
  }
  if (best) return best;
  best = "";
  bestD = 99;
  for (const a of allowed) {
    const d = thinkOrder[a];
    if (d !== undefined && d - wi < bestD) {
      best = a;
      bestD = d - wi;
    }
  }
  return best || allowed[0];
}

// generationConfig.thinkingConfig per family. Bare 3.x/2.5: model-default
// depth WITH thoughts surfaced (includeThoughts just makes reasoning visible
// as reasoning_content / thinking blocks).
function thinkingConfig(base, level) {
  if (base.startsWith("gemini-2.5")) {
    if (level === "") return { includeThoughts: true };
    // 2.5 rejects thinkingLevel — use budget. XHIGH misses the table → 0
    // (same as the Go map lookup default).
    const budget = { HIGH: -1, MEDIUM: 8192, LOW: 2048, MINIMAL: 512, OFF: 0 }[level] ?? 0;
    return { thinkingBudget: budget, includeThoughts: level !== "OFF" };
  }
  const allowed = thinkingSupport(base);
  if (level === "") return { includeThoughts: true };
  if (level === "OFF") return { thinkingLevel: lowestThinking(allowed), includeThoughts: false };
  return { thinkingLevel: clampThinking(allowed, level), includeThoughts: true };
}

function validModel(base) {
  return modelList.includes(base);
}

// reasoning_effort (OpenAI body param) → our thinking levels.
function effortLevel(effort) {
  switch (String(effort || "").trim().toLowerCase()) {
    case "minimal": return "MINIMAL";
    case "low": return "LOW";
    case "medium": return "MEDIUM";
    case "high": return "HIGH";
    case "xhigh": return "XHIGH";
    case "none": case "off": return "OFF";
    default: return "";
  }
}

function mapFinish(f) {
  switch (f) {
    case "MAX_TOKENS": return "length";
    case "SAFETY": case "BLOCKLIST": case "PROHIBITED_CONTENT": case "SPII": case "RECITATION":
      return "content_filter";
    default: return "stop";
  }
}

// penaltySupport: penalties are model-gated — 2.5 family accepts them, 3.x
// gets them stripped client-side (and postUpstream self-heals the 400).
function penaltySupport(base) {
  return base.startsWith("gemini-2.5");
}

// ---------------------------------------------------------------------------
// schema sanitizer — OpenAI/JSON-Schema tool `parameters` → Vertex v1 Schema
// (port of cmd/byok/schema.go; the publishers route 400s on ANY extra field)
// ---------------------------------------------------------------------------

const vertexSchemaAllow = new Set([
  "type", "format", "title", "description", "nullable", "default", "example",
  "items", "minItems", "maxItems", "enum", "properties", "propertyOrdering",
  "required", "minProperties", "maxProperties", "minimum", "maximum",
  "minLength", "maxLength", "pattern", "anyOf", "additionalProperties", "ref", "defs",
]);

const vertexTypeUppercase = {
  object: "OBJECT", string: "STRING", integer: "INTEGER", number: "NUMBER",
  boolean: "BOOLEAN", array: "ARRAY", null: "NULL",
};

function sanitizeToolSchema(schema) {
  if (!schema || typeof schema !== "object" || Array.isArray(schema)) {
    return { type: "OBJECT" };
  }
  const out = sanitizeSchemaNode(schema, schema, []);
  if (!out || typeof out !== "object") return { type: "OBJECT" };
  if (!("type" in out)) out.type = "OBJECT";
  return out;
}

// root stays the ORIGINAL schema so $refs can resolve against $defs; seen
// guards reference cycles.
function sanitizeSchemaNode(node, root, seen) {
  const ref = node["$ref"];
  if (typeof ref === "string" && ref.startsWith("#/")) {
    if (seen.includes(ref)) return { type: "OBJECT" }; // cycle → opaque object
    const target = lookupSchemaPointer(root, ref);
    if (target) return sanitizeSchemaNode(target, root, [...seen, ref]);
    // unresolvable → fall through, the $ref key itself is dropped below
  }
  const out = {};
  let typeSaysNullable = false;
  for (const [k, v] of Object.entries(node)) {
    switch (k) {
      case "type": {
        const [t, nullable] = normalizeVertexType(v);
        out.type = t;
        typeSaysNullable = nullable;
        break;
      }
      case "const":
        out.enum = [v];
        break;
      case "$ref":
        break; // handled above / dropped
      case "oneOf":
      case "anyOf":
        out.anyOf = sanitizeSchemaList(v, root, seen);
        break;
      case "allOf":
        for (const [fk, fv] of Object.entries(flattenAllOf(v, root, seen))) {
          if (!(fk in out)) out[fk] = fv;
        }
        break;
      case "prefixItems":
        if (Array.isArray(v) && v.length > 0 && v[0] && typeof v[0] === "object" && !("items" in out)) {
          out.items = sanitizeSchemaNode(v[0], root, seen);
        }
        break;
      case "items":
        if (v && typeof v === "object" && !Array.isArray(v)) out.items = sanitizeSchemaNode(v, root, seen);
        else if (Array.isArray(v) && v.length > 0 && v[0] && typeof v[0] === "object") {
          out.items = sanitizeSchemaNode(v[0], root, seen); // legacy tuple form
        } else out.items = v;
        break;
      case "properties":
        if (v && typeof v === "object" && !Array.isArray(v)) {
          const clean = {};
          for (const [name, sub] of Object.entries(v)) {
            clean[name] = sub && typeof sub === "object" && !Array.isArray(sub)
              ? sanitizeSchemaNode(sub, root, seen)
              : { type: "OBJECT" };
          }
          out.properties = clean;
        } else {
          out.properties = {};
        }
        break;
      case "additionalProperties":
        out.additionalProperties = v && typeof v === "object" && !Array.isArray(v)
          ? sanitizeSchemaNode(v, root, seen)
          : v;
        break;
      default:
        if (vertexSchemaAllow.has(k)) out[k] = v;
        // everything else (JSON-Schema-isms) → dropped
    }
  }
  if (typeSaysNullable && !("nullable" in out)) out.nullable = true;
  return out;
}

function sanitizeSchemaList(v, root, seen) {
  if (!Array.isArray(v)) return [];
  return v.filter((m) => m && typeof m === "object" && !Array.isArray(m))
    .map((m) => sanitizeSchemaNode(m, root, seen));
}

function flattenAllOf(v, root, seen) {
  if (!Array.isArray(v)) return {};
  const merged = {};
  const props = {};
  let required = [];
  for (const item of v) {
    if (!item || typeof item !== "object") continue;
    const clean = sanitizeSchemaNode(item, root, seen);
    for (const [k, val] of Object.entries(clean)) {
      if (k === "properties" && val && typeof val === "object") {
        Object.assign(props, val);
      } else if (k === "required" && Array.isArray(val)) {
        for (const e of val) if (!required.includes(e)) required.push(e);
      } else if (!(k in merged)) {
        merged[k] = val;
      }
    }
  }
  if (Object.keys(props).length > 0) {
    merged.properties = props;
    if (!("type" in merged)) merged.type = "OBJECT";
  }
  if (required.length > 0) merged.required = required;
  return merged;
}

function normalizeVertexType(v) {
  if (typeof v === "string") {
    const upper = vertexTypeUppercase[v.toLowerCase()];
    return [upper || v.toUpperCase(), false];
  }
  if (Array.isArray(v)) {
    let picked = "OBJECT", found = false, nullable = false;
    for (const item of v) {
      if (typeof item !== "string") continue;
      if (item.toLowerCase() === "null") {
        nullable = true;
        continue;
      }
      if (!found) {
        picked = vertexTypeUppercase[item.toLowerCase()] || item.toUpperCase();
        found = true;
      }
    }
    return [picked, nullable];
  }
  return ["OBJECT", false];
}

function lookupSchemaPointer(root, pointer) {
  let cur = root;
  for (const rawSeg of pointer.replace(/^#\//, "").split("/")) {
    const seg = rawSeg.replace(/~1/g, "/").replace(/~0/g, "~");
    if (cur && typeof cur === "object" && !Array.isArray(cur)) {
      if (!(seg in cur)) return null;
      cur = cur[seg];
    } else if (Array.isArray(cur)) {
      const idx = parseInt(seg, 10);
      if (Number.isNaN(idx) || idx < 0 || idx >= cur.length) return null;
      cur = cur[idx];
    } else {
      return null;
    }
  }
  return cur && typeof cur === "object" && !Array.isArray(cur) ? cur : null;
}

// ---------------------------------------------------------------------------
// per-isolate state (see the header note on degrade semantics)
// ---------------------------------------------------------------------------

const sigStore = new Map(); // tool_call id → thoughtSignature (cap 4096)
function sigStoreSet(id, sig) {
  if (!id || !sig) return;
  if (sigStore.size > 4096) sigStore.clear();
  sigStore.set(id, sig);
}

const byokProv = new Map(); // bare key → auto-detected provider

// byokRobin rotates the starting index of client-supplied multi-key BYOK
// credentials ACROSS requests, so byokKeys[0] doesn't take 100% of the
// traffic (the per-request `i` counter used to restart at 0 every call).
let byokRobin = 0;

// keyLabel renders a display name: provider + last 4 chars ("vr:ABCD" for
// Vertex, "ai:WXYZ" for AI Studio) — never a prefix that could leak key
// material.
function keyLabel(key) {
  const { provider, bare } = resolveProvider(key || "");
  const suffix = bare.length >= 4 ? bare.slice(-4) : "????";
  return (provider === "ai-studio" ? "ai:" : "vr:") + suffix;
}

// Last-request trace: ring of the 50 most recent client requests (per
// isolate), surfaced at GET /health last_requests — chunks delivered to the
// client, upstream status + error snippet, key label, or hung (in-flight,
// view-time: no first byte / no chunk progress for 120s).
const traceRing = [];
let traceNextID = 0;

function traceStart(surface, model, stream) {
  const t = {
    id: ++traceNextID, ts: new Date().toISOString(), surface, model, stream,
    key: "", via: "direct", attempts: 0, status: 0, chunks: 0, lastChunk: 0,
    ended: false, endAt: 0, outcome: "", error: "",
  };
  traceRing.unshift(t);
  if (traceRing.length > 50) traceRing.length = 50;
  return t;
}

function traceUpstream(t, res) {
  if (!t) return;
  if (res) {
    t.key = res.keyLabel || t.key;
    t.via = res.via || "direct";
    t.attempts = res.attempts || 1;
    t.status = res.status;
  }
}

function traceChunk(t) {
  if (!t) return;
  t.chunks++;
  t.lastChunk = Date.now();
}

function traceEnd(t, outcome, errMsg) {
  if (!t || t.ended) return;
  t.ended = true;
  t.endAt = Date.now();
  t.outcome = outcome;
  if (errMsg) t.error = String(errMsg).slice(0, 200);
}

function traceViews() {
  const now = Date.now();
  return traceRing.map((t) => {
    let outcome = t.outcome;
    if (!t.ended) {
      if (t.chunks === 0 && now - Date.parse(t.ts) > 120000) outcome = "hung-no-first-byte";
      else if (t.chunks > 0 && now - t.lastChunk > 120000) outcome = "stalled-mid-stream";
      else outcome = "in-flight";
    }
    const e = {
      id: t.id, ts: t.ts, surface: t.surface, model: t.model, stream: t.stream,
      key: t.key, via: t.via, attempts: t.attempts, status: t.status,
      chunks: t.chunks, outcome,
      durationMs: (t.ended ? t.endAt : now) - Date.parse(t.ts),
    };
    if (t.error) e.error = t.error;
    return e;
  });
}

// Static pool (VERTEX_KEYS/VERTEX_KEY/AI_STUDIO_KEYS env): in-isolate
// round-robin with 15m quota cooldowns and dead-marking after 5 failures.
const pool = {
  keys: [],
  idx: 0,
  state: new Map(), // key → {coolUntil, fails, dead}
  init(env) {
    if (this.initialized) return;
    this.initialized = true;
    const keys = parseKeysVar(env.VERTEX_KEYS || "");
    for (const k of splitList(env.AI_STUDIO_KEYS || "")) {
      keys.push(routeKey(k).tagged ? k : "ai:" + k);
    }
    if (keys.length === 0 && env.VERTEX_KEY) keys.push(env.VERTEX_KEY);
    this.keys = keys;
  },
  pick() {
    const live = this.keys.filter((k) => {
      const s = this.state.get(k);
      return !s || (!s.dead && !(s.coolUntil && Date.now() < s.coolUntil));
    });
    if (live.length === 0) return "";
    const k = live[this.idx++ % live.length];
    return k;
  },
  markSuccess(k) {
    const s = this.state.get(k);
    if (s) { s.fails = 0; s.coolUntil = 0; }
  },
  markQuota(k) {
    if (!this.state.has(k)) this.state.set(k, { fails: 0 });
    this.state.get(k).coolUntil = Date.now() + 15 * 60 * 1000;
  },
  markFailure(k) {
    if (!this.state.has(k)) this.state.set(k, { fails: 0 });
    const s = this.state.get(k);
    if (++s.fails >= 5) s.dead = true;
  },
};

let idCounter = 0;
function nextID(prefix) {
  return `${prefix}${Date.now()}${String(idCounter++).padStart(4, "0")}`;
}

// ---------------------------------------------------------------------------
// OpenAI message parsing → Gemini parts
// ---------------------------------------------------------------------------

// parseParts converts OpenAI message content (string or typed-part array)
// into Gemini parts: text, image_url (data URI or fetched https URL) and
// input_audio natively. Unknown parts are an error — nothing is dropped
// silently.
async function parseParts(content) {
  if (content === undefined || content === null) return null;
  if (typeof content === "string") {
    return content === "" ? null : [{ text: content }];
  }
  if (!Array.isArray(content)) throw new Error("unparseable content");
  let text = "";
  const out = [];
  for (const p of content) {
    const t = p && p.type;
    switch (t) {
      case undefined:
      case "":
      case "text":
        text += (p && p.text) || "";
        break;
      case "image_url": {
        const ref = p.image_url && p.image_url.url;
        if (!ref) throw new Error("image_url part has no url");
        out.push(await imagePart(ref));
        break;
      }
      case "input_audio": {
        const d = p.input_audio && p.input_audio.data;
        if (!d) throw new Error("input_audio part has no data");
        if (!isValidBase64(d)) throw new Error("bad base64 audio");
        out.push({ inlineData: { mimeType: audioMime(p.input_audio.format), data: d } });
        break;
      }
      default:
        throw new Error(`unsupported content part type ${JSON.stringify(t)}`);
    }
  }
  if (text.length > 0) out.unshift({ text });
  return out;
}

function isValidBase64(s) {
  if (typeof atob === "function") {
    try { atob(s); return true; } catch { return false; }
  }
  return /^[A-Za-z0-9+/]*={0,2}$/.test(s); // Node fallback harness path
}

function audioMime(f) {
  switch (f) {
    case "mp3": return "audio/mpeg";
    case "wav": return "audio/wav";
    case "aiff": return "audio/aiff";
    case "aac": return "audio/aac";
    case "ogg": return "audio/ogg";
    case "flac": return "audio/flac";
  }
  return String(f || "").startsWith("audio/") ? f : "audio/wav";
}

// imagePart: data URIs decode in place; https URLs are fetched (20MB cap,
// image Content-Type enforced). Workers can only egress to the public
// internet, so the Go service's private/loopback-host refusal is covered
// structurally by the platform.
async function imagePart(ref) {
  if (ref.startsWith("data:")) {
    const rest = ref.slice(5);
    const semi = rest.indexOf(";base64,");
    if (semi < 0) throw new Error("only base64 data URIs are supported");
    let mime = rest.slice(0, semi);
    if (!mime) mime = "application/octet-stream";
    const data = rest.slice(semi + 8);
    if (!isValidBase64(data)) throw new Error("bad base64 image payload");
    if (data.length > 20 * 1024 * 1024) throw new Error("inline image exceeds 20MB");
    return { inlineData: { mimeType: mime, data } };
  }
  let u;
  try { u = new URL(ref); } catch { throw new Error("image ref must be a data URI or an https URL"); }
  if (u.scheme !== "http" && u.scheme !== "https" && u.protocol !== "http:" && u.protocol !== "https:") {
    throw new Error("image ref must be a data URI or an https URL");
  }
  if (u.username || u.password) throw new Error("credentials in image URL not allowed");
  const resp = await fetch(ref, { headers: { "User-Agent": "byok-gateway/1.0 (image fetch)" } });
  if (resp.status !== 200) throw new Error(`image fetch HTTP ${resp.status}`);
  const mime = (resp.headers.get("Content-Type") || "").split(";")[0].trim();
  if (!mime.startsWith("image/")) throw new Error(`remote content-type ${JSON.stringify(mime)} is not an image`);
  const buf = await resp.arrayBuffer();
  if (buf.byteLength > 20 * 1024 * 1024) throw new Error("image exceeds 20MB");
  return { inlineData: { mimeType: mime, data: arrayBufferToBase64(buf) } };
}

function arrayBufferToBase64(buf) {
  const bytes = new Uint8Array(buf);
  let bin = "";
  const CH = 0x8000;
  for (let i = 0; i < bytes.length; i += CH) {
    bin += String.fromCharCode.apply(null, bytes.subarray(i, i + CH));
  }
  return btoa(bin);
}

// fixTrailingModelTurn: upstream rejects requests ENDING with a model turn —
// trailing empty model turns drop; a trailing non-empty (prefill) becomes a
// continuation user turn. A trailing call-only turn drops with the empties.
function fixTrailingModelTurn(contents) {
  contents = [...contents];
  while (contents.length > 0) {
    const last = contents[contents.length - 1];
    if (!last || last.role !== "model") break;
    const parts = Array.isArray(last.parts) ? last.parts : [];
    let text = "";
    for (const p of parts) if (p && typeof p.text === "string") text += p.text;
    if (text.length === 0) {
      contents.pop();
      continue;
    }
    contents[contents.length - 1] = {
      role: "user",
      parts: [{ text: "Continue the following assistant response exactly where it left off, without repeating any of it:\n\n" + text }],
    };
    break;
  }
  return contents;
}

function parseStop(stop) {
  if (stop === undefined || stop === null) return null;
  if (typeof stop === "string") return stop === "" ? null : [stop];
  if (Array.isArray(stop)) return stop;
  return null;
}

// ---------------------------------------------------------------------------
// OpenAI request → Gemini body (port of buildGemBody)
// ---------------------------------------------------------------------------

async function buildGemBody(req) {
  const [base, levelRaw, search] = parseModel(req.model);
  let level = levelRaw;
  // Body reasoning_effort fills the gap when no suffix set a level; the
  // explicit suffix always wins (more specific intent).
  if (level === "" && req.reasoning_effort) level = effortLevel(req.reasoning_effort);

  const sys = [];
  const contents = [];
  const callNames = new Map(); // tool_call_id → function name
  let lastStructured = false; // previous assistant turn replayed as functionCall parts?

  for (const m of req.messages || []) {
    switch (m.role) {
      case "system":
      case "developer": {
        const ps = await parseParts(m.content);
        if (!ps) continue;
        const b = ps.map((p) => (p && typeof p.text === "string" ? p.text : "")).join("");
        if (!b) continue;
        if (contents.length === 0) {
          sys.push(b); // leading system → systemInstruction
        } else {
          // mid-conversation system → keep its POSITION as a user turn
          contents.push({ role: "user", parts: [{ text: "[System note] " + b }] });
        }
        break;
      }
      case "assistant": {
        const parts = (await parseParts(m.content)) || [];
        lastStructured = false;
        if (Array.isArray(m.tool_calls) && m.tool_calls.length > 0) {
          // Structured replay needs EVERY call's thoughtSignature — Gemini 3.x
          // hard-rejects signature-less functionCall parts in history. Sources:
          // the smuggled thought_signature field, else the gateway store;
          // without one, degrade to a text description of the calls.
          const sigs = m.tool_calls.map((tc) => tc.thought_signature || sigStore.get(tc.id) || "");
          if (sigs.every((s) => s !== "")) {
            m.tool_calls.forEach((tc, i) => {
              let args;
              try { args = tc.function && tc.function.arguments ? JSON.parse(tc.function.arguments) : {}; } catch { args = {}; }
              const part = { functionCall: { name: tc.function.name, args: args || {} } };
              if (sigs[i]) part.thoughtSignature = sigs[i];
              parts.push(part);
              callNames.set(tc.id, tc.function.name);
            });
            lastStructured = true;
          } else {
            const b = m.tool_calls
              .map((tc) => `[function call ${tc.function.name}(${tc.function && tc.function.arguments})]\n`)
              .join("");
            parts.push({ text: b });
            m.tool_calls.forEach((tc) => callNames.set(tc.id, tc.function.name));
          }
        }
        contents.push({ role: "model", parts: parts.length > 0 ? parts : [{ text: "" }] });
        break;
      }
      case "tool": {
        const ps = await parseParts(m.content);
        const text = (ps || []).map((p) => (p && typeof p.text === "string" ? p.text : "")).join("");
        const name = callNames.get(m.tool_call_id);
        if (lastStructured && name) {
          let resp;
          try { resp = JSON.parse(text); } catch { resp = null; }
          if (resp === null || resp === undefined) resp = { result: text };
          if (typeof resp !== "object" || resp === null || Array.isArray(resp)) resp = { result: resp };
          contents.push({ role: "user", parts: [{ functionResponse: { name, response: resp } }] });
        } else {
          contents.push({ role: "user", parts: [{ text: "[tool result]\n" + text }] });
        }
        break;
      }
      default: { // user, function
        const parts = (await parseParts(m.content)) || [];
        contents.push({ role: "user", parts: parts.length > 0 ? parts : [{ text: "" }] });
      }
    }
  }

  const body = { contents: fixTrailingModelTurn(contents), safetySettings: safetyOff };
  if (sys.length > 0) body.systemInstruction = { parts: [{ text: sys.join("\n\n") }] };

  const gen = {};
  gen.thinkingConfig = thinkingConfig(base, level);
  if (req.temperature !== undefined && req.temperature !== null) gen.temperature = req.temperature;
  if (req.top_p !== undefined && req.top_p !== null) gen.topP = req.top_p;
  if (req.top_k !== undefined && req.top_k !== null) gen.topK = req.top_k;
  if (req.frequency_penalty != null && penaltySupport(base)) gen.frequencyPenalty = req.frequency_penalty;
  if (req.presence_penalty != null && penaltySupport(base)) gen.presencePenalty = req.presence_penalty;
  if (req.seed != null) gen.seed = req.seed;
  const ss = parseStop(req.stop);
  if (ss) gen.stopSequences = ss;
  const mt = req.max_tokens != null ? req.max_tokens : req.max_completion_tokens;
  if (mt != null) gen.maxOutputTokens = mt;
  if (req.response_format) {
    switch (req.response_format.type) {
      case "json_object":
        gen.responseMimeType = "application/json";
        break;
      case "json_schema":
        gen.responseMimeType = "application/json";
        if (req.response_format.json_schema && req.response_format.json_schema.schema &&
            typeof req.response_format.json_schema.schema === "object") {
          gen.responseSchema = sanitizeToolSchema(req.response_format.json_schema.schema);
        }
        break;
    }
  }
  if (Object.keys(gen).length > 0) body.generationConfig = gen;

  if (search) body.tools = [{ googleSearch: {} }];

  if (Array.isArray(req.tools) && req.tools.length > 0) {
    const decls = [];
    for (const t of req.tools) {
      if (t.type && t.type !== "function") continue;
      if (!t.function || !t.function.name) continue;
      const d = { name: t.function.name, description: t.function.description };
      if (t.function.parameters && typeof t.function.parameters === "object" &&
          Object.keys(t.function.parameters).length > 0) {
        d.parameters = sanitizeToolSchema(t.function.parameters);
      }
      decls.push(d);
    }
    if (decls.length > 0) {
      body.tools = [...(body.tools || []), { functionDeclarations: decls }];
    }
  }

  if (typeof req.tool_choice === "string") {
    const mode = { none: "NONE", required: "ANY", auto: "AUTO" }[req.tool_choice];
    if (mode) body.toolConfig = { functionCallingConfig: { mode } };
  } else if (req.tool_choice && typeof req.tool_choice === "object") {
    const name = req.tool_choice.function && req.tool_choice.function.name;
    if (name) {
      body.toolConfig = { functionCallingConfig: { mode: "ANY", allowedFunctionNames: [name] } };
    }
  }
  return body;
}

// extractAll pulls content/reasoning text, the first finishReason and every
// functionCall out of a Gemini response.
function extractAll(gr) {
  let content = "", reasoning = "", finish = "";
  const calls = [];
  for (const c of gr.candidates || []) {
    for (const p of (c.content && c.content.parts) || []) {
      if (p.functionCall) {
        calls.push({
          name: p.functionCall.name,
          args: p.functionCall.args || {},
          id: p.functionCall.id || "",
          sig: p.thoughtSignature || "",
        });
        continue;
      }
      if (p.thought) reasoning += p.text || "";
      else content += p.text || "";
    }
    if (c.finishReason && !finish) finish = c.finishReason;
  }
  return { content, reasoning, finish, calls };
}

// ---------------------------------------------------------------------------
// upstream relay (retries, provider routing, salvage, self-heal)
// ---------------------------------------------------------------------------

function routeKey(key) {
  const k = String(key || "").trim();
  if (k.startsWith("ai:")) return { provider: "ai-studio", bare: k.slice(3).trim(), tagged: true };
  if (k.startsWith("vr:")) return { provider: "vertex", bare: k.slice(3).trim(), tagged: true };
  if (k.startsWith("AIza")) return { provider: "ai-studio", bare: k, tagged: false };
  return { provider: "vertex", bare: k, tagged: false };
}

function resolveProvider(key) {
  const r = routeKey(key);
  if (r.tagged) return r;
  const cached = byokProv.get(r.bare);
  if (cached) return { provider: cached, bare: r.bare, tagged: false };
  return r;
}

// detectWrongProvider: 403 body signatures of a key hitting the wrong endpoint.
function detectWrongProvider(status, body, cur) {
  if (status !== 403) return "";
  const b = String(body).toLowerCase();
  if (cur === "vertex" && (b.includes("has not been used in project") || b.includes("api not enabled"))) return "ai-studio";
  if (cur === "ai-studio" && (b.includes("api_key_service_blocked") || b.includes("requests to this api"))) return "vertex";
  return "";
}

// parseKeysVar: "vr=k1,k2;ai=k3,k4" or a plain "k1,k2" list.
function parseKeysVar(s) {
  s = String(s || "").trim();
  if (!s) return [];
  const out = [];
  if (s.includes("=")) {
    for (const sectionRaw of s.split(";")) {
      const section = sectionRaw.trim();
      if (!section) continue;
      let tag = "", list = section;
      const lower = section.toLowerCase();
      if (lower.startsWith("vr=")) { tag = "vr"; list = section.slice(3).trim(); }
      else if (lower.startsWith("ai=")) { tag = "ai"; list = section.slice(3).trim(); }
      for (const k of list.split(",")) {
        const kk = k.trim();
        if (!kk) continue;
        out.push(tag === "ai" ? "ai:" + kk : tag === "vr" ? "vr:" + kk : kk);
      }
    }
    return out;
  }
  for (const k of s.split(",")) {
    const kk = k.trim();
    if (kk) out.push(kk);
  }
  return out;
}

function looksLikeUpstreamKey(k) {
  if (k.startsWith("AQ.") || k.startsWith("AIza")) return true;
  return routeKey(k).tagged;
}

// byokCredentialKeys: a single upstream key, a comma list, or the section
// form "ai=k1,k2;vr=k3" — every token must look like upstream-key material,
// so client keys can never be hijacked into the BYOK path.
function byokCredentialKeys(cred) {
  if (!cred) return null;
  if (!/[,;=]/.test(cred)) {
    return looksLikeUpstreamKey(cred) ? [cred] : null;
  }
  const keys = parseKeysVar(cred);
  if (keys.length === 0) return null;
  if (!keys.every(looksLikeUpstreamKey)) return null;
  return keys;
}

function providerURL(env, provider, model, action, stream) {
  const base = provider === "ai-studio" ? aiStudioBase(env) : upstreamBase(env);
  return `${base}${model}:${action}${stream ? "?alt=sse" : ""}`;
}

function bodyHasCandidates(text) {
  try { JSON.parse(text); } catch { return false; }
  return text.includes('"candidates"');
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// postUpstream relays one upstream call with the full retry ladder. Returns
// {status, text} on non-200 (text = body), or {status:200, resp} streaming.
async function postUpstream(env, model, action, body, stream, keyOverride) {
  let raw = JSON.stringify(body);
  const byokKeys = keyOverride ? splitList(keyOverride) : [];
  const attempts = 10;
  let lastKey = "";
  const quotaLocal = new Set();
  // Cross-request round-robin: each request starts at the next key in line.
  const byokStart = byokKeys.length > 0 ? byokRobin++ % byokKeys.length : 0;

  for (let i = 0; i < attempts; i++) {
    let upKey = "";
    if (byokKeys.length > 0) {
      upKey = byokKeys[(byokStart + i) % byokKeys.length];
      if (quotaLocal.has(upKey)) {
        for (const k of byokKeys) if (!quotaLocal.has(k)) { upKey = k; break; }
      }
    } else if (pool.keys.length > 0) {
      upKey = pool.pick();
      if (!upKey) upKey = lastKey; // all cooling — blind-retry the last key
      if (!upKey) {
        return { status: 429, text: JSON.stringify({ error: { message: "no upstream key available (all cooling or dead)" } }) };
      }
    }
    lastKey = upKey;

    const { provider, bare, tagged } = resolveProvider(upKey);
    let resp;
    try {
      resp = await fetch(providerURL(env, provider, model, action, stream), {
        method: "POST",
        headers: { "x-goog-api-key": bare, "Content-Type": "application/json" },
        body: raw,
      });
    } catch (e) {
      await sleep(600 * (i + 1) + Math.floor(Math.random() * 400));
      continue;
    }
    if (resp.status === 200) {
      pool.markSuccess(upKey);
      return { status: 200, resp, keyLabel: keyLabel(upKey), via: "direct", attempts: i + 1 };
    }
    const sniff = await resp.text();

    // AI Studio occasionally 503s WITH the completed answer — salvage it.
    if (bodyHasCandidates(sniff)) {
      pool.markSuccess(upKey);
      return { status: 200, resp: synthResponse(sniff), keyLabel: keyLabel(upKey), via: "direct", attempts: i + 1 };
    }

    // Untagged key hit the wrong endpoint — flip its cached provider and
    // retry immediately; a direct AI Studio key self-corrects on request one.
    if (!tagged) {
      const flip = detectWrongProvider(resp.status, sniff, provider);
      if (flip) {
        byokProv.set(bare, flip);
        continue;
      }
    }

    // Some families reject penalties outright — strip and retry same key.
    if (resp.status === 400 && sniff.toLowerCase().includes("penalty is not enabled")) {
      try {
        const m = JSON.parse(raw);
        if (m.generationConfig) {
          const hadF = "frequencyPenalty" in m.generationConfig;
          const hadP = "presencePenalty" in m.generationConfig;
          delete m.generationConfig.frequencyPenalty;
          delete m.generationConfig.presencePenalty;
          if (hadF || hadP) {
            raw = JSON.stringify(m);
            continue;
          }
        }
      } catch { /* fall through */ }
    }

    const retryableStatus = resp.status === 429 || resp.status === 408 || resp.status >= 500 ||
      (resp.status === 403 && sniff.toLowerCase().includes("quota"));
    if (retryableStatus && i < attempts - 1) {
      if (resp.status === 429 || sniff.toLowerCase().includes("quota")) quotaLocal.add(upKey);
      await sleep(600 * (i + 1) + Math.floor(Math.random() * 400));
      continue;
    }

    // Multi-key BYOK: key-level failures rotate to the next key instead of
    // failing the whole request (400/404 are request-level, except Google's
    // "API key not valid" 400s which are per-key).
    if (byokKeys.length > 1 && i < attempts - 1) {
      const low = sniff.toLowerCase();
      const keyLevel = resp.status === 401 || resp.status === 403 ||
        (resp.status === 400 && low.includes("api key not valid"));
      if (keyLevel) {
        quotaLocal.add(upKey);
        continue;
      }
    }

    if (pool.keys.includes(upKey)) {
      if (resp.status === 429 || sniff.toLowerCase().includes("quota")) pool.markQuota(upKey);
      else pool.markFailure(upKey);
    }
    return { status: resp.status, text: sniff, keyLabel: keyLabel(upKey), via: "direct", attempts: i + 1 };
  }
  return { status: 502, text: JSON.stringify({ error: { message: "all retries failed" } }), via: "direct" };
}

function synthResponse(text) {
  return new Response(text, { status: 200, headers: { "Content-Type": "application/json" } });
}

// upstreamLines yields each line of an (SSE) upstream body as it arrives.
async function* upstreamLines(resp) {
  const reader = resp.body.getReader();
  const dec = new TextDecoder();
  let buf = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    let i;
    while ((i = buf.indexOf("\n")) >= 0) {
      yield buf.slice(0, i);
      buf = buf.slice(i + 1);
    }
  }
  if (buf) yield buf;
}

// sseResponse builds a streaming Response; streamFn writes SSE bytes via write().
function sseResponse(streamFn) {
  const enc = new TextEncoder();
  const stream = new ReadableStream({
    async start(controller) {
      const write = (s) => {
        try { controller.enqueue(enc.encode(s)); } catch { /* client gone */ }
      };
      try {
        await streamFn(write);
      } catch (e) {
        try { write(`data: ${JSON.stringify({ error: { message: String(e && e.message || e), type: "upstream_error" } })}\n\n`); } catch {}
      }
      try { controller.close(); } catch {}
    },
  });
  return new Response(stream, {
    status: 200,
    headers: {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      "Connection": "keep-alive",
      "X-Accel-Buffering": "no",
    },
  });
}

// ---------------------------------------------------------------------------
// handlers — OpenAI chat/completions
// ---------------------------------------------------------------------------

function openaiErrorBody(status, msg) {
  return JSON.stringify({ error: { message: msg, type: "upstream_error", code: status } });
}
function openaiError(status, msg) {
  return new Response(openaiErrorBody(status, msg), { status, headers: { "Content-Type": "application/json" } });
}
function anthropicErrorBody(status, type, msg) {
  return JSON.stringify({ type: "error", error: { type, message: msg } });
}
function anthropicError(status, type, msg) {
  return new Response(anthropicErrorBody(status, type, msg), { status, headers: { "Content-Type": "application/json" } });
}

async function chatHandler(request, env, keyOverride) {
  let req;
  try {
    req = await request.json();
  } catch (e) {
    return openaiError(400, "bad request body: " + e.message);
  }
  if (!req.model || !Array.isArray(req.messages) || req.messages.length === 0) {
    return openaiError(400, "model and messages are required");
  }
  const [base] = parseModel(req.model);
  if (!validModel(base)) return openaiError(400, `unknown model ${JSON.stringify(base)} (see /v1/models)`);
  let body;
  try {
    body = await buildGemBody(req);
  } catch (e) {
    return openaiError(400, e.message);
  }
  if (!body.contents || body.contents.length === 0) {
    return openaiError(400, "at least one user or assistant message is required");
  }

  const spec = parseFakestream(req.model);
  if (spec && req.stream) return fakeStreamOpenAI(request, env, base, body, req.model, keyOverride, spec);
  if (req.stream) return streamOpenAI(env, base, body, req.model, keyOverride);

  const tr = traceStart("chat", base, false);
  const res = await postUpstream(env, base, "generateContent", body, false, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return openaiError(res.status, res.text); }
  const gr = await res.resp.json().catch(() => null);
  if (!gr) { traceEnd(tr, "network_error", "upstream parse error"); return openaiError(502, "upstream parse error"); }
  const { content, reasoning, finish, calls } = extractAll(gr);
  let fin = mapFinish(finish || "stop");
  const msg = { role: "assistant", content };
  if (reasoning) msg.reasoning_content = reasoning;
  if (calls.length > 0) {
    const tcs = calls.map((c, i) => {
      const cid = c.id || `call_${Date.now()}_${i}`;
      sigStoreSet(cid, c.sig);
      return {
        id: cid, type: "function",
        function: { name: c.name, arguments: JSON.stringify(c.args || {}) },
        thought_signature: c.sig,
      };
    });
    msg.tool_calls = tcs;
    fin = "tool_calls";
  }
  traceChunk(tr);
  traceEnd(tr, "ok");
  return new Response(JSON.stringify({
    id: nextID("chatcmpl-byok-"),
    object: "chat.completion",
    created: Math.floor(Date.now() / 1000),
    model: req.model,
    choices: [{ index: 0, message: msg, finish_reason: fin }],
    usage: {
      prompt_tokens: (gr.usageMetadata && gr.usageMetadata.promptTokenCount) || 0,
      completion_tokens: (gr.usageMetadata && gr.usageMetadata.candidatesTokenCount) || 0,
      total_tokens: (gr.usageMetadata && gr.usageMetadata.totalTokenCount) || 0,
    },
  }), { status: 200, headers: { "Content-Type": "application/json" } });
}

// The upstream call happens BEFORE the SSE response starts (same as the Go
// service) so an upstream error reaches the client with its real status as
// a plain JSON error, not as a 200-event-stream.
async function streamOpenAI(env, base, body, modelSent, keyOverride) {
  const tr = traceStart("chat", base, true);
  const res = await postUpstream(env, base, "streamGenerateContent", body, true, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return openaiError(res.status, res.text); }
  return sseResponse(async (write) => {
    const id = nextID("chatcmpl-byok-");
    const created = Math.floor(Date.now() / 1000);
    let sentRole = false, sentAny = false, finishUp = "", toolIdx = 0, sawToolCall = false;
    let usagePrompt = 0, usageCompletion = 0, usageTotal = 0;

    const emit = (delta, fin) => {
      traceChunk(tr);
      write("data: " + JSON.stringify({
        id, object: "chat.completion.chunk", created, model: modelSent,
        choices: [{ index: 0, delta, finish_reason: fin === undefined ? null : fin }],
      }) + "\n\n");
    };

    for await (const line of upstreamLines(res.resp)) {
      if (!line.startsWith("data: ")) continue;
      const payload = line.slice(6).trim();
      if (!payload || payload === "[DONE]") continue;
      let gr;
      try { gr = JSON.parse(payload); } catch { continue; }
      if (!sentRole) {
        emit({ role: "assistant" }, null);
        sentRole = true;
      }
      for (const c of gr.candidates || []) {
        for (const p of (c.content && c.content.parts) || []) {
          if (p.functionCall) {
            sentAny = true;
            const cid = p.functionCall.id || `call_${Date.now()}_${toolIdx}`;
            sigStoreSet(cid, p.thoughtSignature || "");
            emit({
              tool_calls: [{
                index: toolIdx, id: cid, type: "function",
                function: { name: p.functionCall.name, arguments: JSON.stringify(p.functionCall.args || {}) },
                thought_signature: p.thoughtSignature || "",
              }],
            }, null);
            toolIdx++;
            sawToolCall = true;
            continue;
          }
          sentAny = true;
          if (p.thought) emit({ reasoning_content: p.text || "" }, null);
          else emit({ content: p.text || "" }, null);
        }
        if (c.finishReason && !finishUp) finishUp = c.finishReason;
      }
      const u = gr.usageMetadata;
      if (u && u.totalTokenCount > 0) {
        usagePrompt = u.promptTokenCount || 0;
        usageCompletion = u.candidatesTokenCount || 0;
        usageTotal = u.totalTokenCount;
      }
    }
    if (!sentRole) emit({ role: "assistant" }, null);
    if (!sentAny) emit({ content: "" }, null);
    let fin = mapFinish(finishUp);
    if (sawToolCall) fin = "tool_calls";
    write("data: " + JSON.stringify({
      id, object: "chat.completion.chunk", created, model: modelSent,
      choices: [{ index: 0, delta: {}, finish_reason: fin }],
      usage: { prompt_tokens: usagePrompt, completion_tokens: usageCompletion, total_tokens: usageTotal },
    }) + "\n\n");
    write("data: [DONE]\n\n");
    traceEnd(tr, "ok");
  });
}

// splitForMode chops text into emitted units for the pacing mode.
function splitForMode(text, mode) {
  switch (mode) {
    case "ww": { // words, whitespace attached so reassembly is lossless
      const out = [];
      for (const w of text.split(/(?<= )/)) if (w !== "") out.push(w);
      return out;
    }
    case "ss": { // sentence-ish: split after terminal punctuation or newline
      const out = [];
      let cur = "";
      for (const r of text) {
        cur += r;
        if (r === "." || r === "!" || r === "?" || r === "\n") {
          if (cur) { out.push(cur); cur = ""; }
        }
      }
      if (cur) out.push(cur);
      return out;
    }
    default: // "ll" — letter by letter (code points)
      return Array.from(text);
  }
}

// fakeStreamOpenAI: non-stream upstream call, then paced SSE replay.
async function fakeStreamOpenAI(request, env, base, body, modelSent, keyOverride, spec) {
  const tr = traceStart("fakestream", base, true);
  const res = await postUpstream(env, base, "generateContent", body, false, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) return openaiError(res.status, res.text);
  const gr = await res.resp.json().catch(() => null);
  if (!gr) return openaiError(502, "upstream parse error");
  const { content, reasoning, finish, calls } = extractAll(gr);

  return sseResponse(async (write) => {
    const id = nextID("chatcmpl-byok-");
    const created = Math.floor(Date.now() / 1000);
    const emit = (delta, fin) => {
      traceChunk(tr);
      write("data: " + JSON.stringify({
        id, object: "chat.completion.chunk", created, model: modelSent,
        choices: [{ index: 0, delta, finish_reason: fin === undefined ? null : fin }],
      }) + "\n\n");
    };
    emit({ role: "assistant" }, null);
    if (reasoning) emit({ reasoning_content: reasoning }, null);
    if (calls.length > 0) {
      const tcs = calls.map((c, i) => {
        const cid = c.id || `call_${Date.now()}_${i}`;
        sigStoreSet(cid, c.sig);
        return {
          index: i, id: cid, type: "function",
          function: { name: c.name, arguments: JSON.stringify(c.args || {}) },
          thought_signature: c.sig,
        };
      });
      emit({ tool_calls: tcs }, null);
    }
    const units = splitForMode(content, spec.mode);
    const list = units.length > 0 ? units : [""];
    let interval = (spec.seconds * 1000) / list.length;
    if (interval < 15) interval = 15;
    for (const u of list) {
      await sleep(interval);
      if (request.signal && request.signal.aborted) return; // client disconnected
      emit({ content: u }, null);
    }
    let fin = mapFinish(finish || "stop");
    if (calls.length > 0) fin = "tool_calls";
    write("data: " + JSON.stringify({
      id, object: "chat.completion.chunk", created, model: modelSent,
      choices: [{ index: 0, delta: {}, finish_reason: fin }],
      usage: {
        prompt_tokens: (gr.usageMetadata && gr.usageMetadata.promptTokenCount) || 0,
        completion_tokens: (gr.usageMetadata && gr.usageMetadata.candidatesTokenCount) || 0,
        total_tokens: (gr.usageMetadata && gr.usageMetadata.totalTokenCount) || 0,
      },
    }) + "\n\n");
    write("data: [DONE]\n\n");
    traceEnd(tr, "ok");
  });
}

// ---------------------------------------------------------------------------
// handlers — Anthropic Messages (/v1/messages)
// ---------------------------------------------------------------------------

function antSystemText(system) {
  if (!system) return "";
  if (typeof system === "string") return system;
  if (Array.isArray(system)) {
    let b = "";
    for (const blk of system) {
      if (blk && (blk.type === "text" || !blk.type)) b += blk.text || "";
    }
    return b;
  }
  return "";
}

function antResultText(v) {
  if (typeof v === "string") return v;
  if (Array.isArray(v)) {
    let b = "";
    for (const item of v) {
      if (item && typeof item === "object" && (item.type === "text" || !item.type)) b += item.text || "";
    }
    return b;
  }
  return JSON.stringify(v);
}

// antToOAI converts an Anthropic Messages request into the internal oaiReq
// shape buildGemBody understands: text→text, image→image_url (data: URL),
// tool_use→tool_calls, tool_result→role:"tool".
async function antToOAI(req) {
  const out = { model: req.model, stream: !!req.stream, messages: [] };
  const sys = antSystemText(req.system);
  if (sys) out.messages.push({ role: "system", content: sys });
  for (const m of req.messages || []) {
    // Fast path: plain string content.
    if (typeof m.content === "string") {
      out.messages.push({ role: m.role === "assistant" ? "assistant" : "user", content: m.content });
      continue;
    }
    if (!Array.isArray(m.content)) throw new Error("unparseable message content");
    const contentParts = [];
    let toolCalls = [];
    for (const b of m.content) {
      const t = b && b.type;
      switch (t) {
        case undefined:
        case "":
        case "text":
          contentParts.push({ type: "text", text: (b && b.text) || "" });
          break;
        case "image": {
          const src = b && b.source;
          if (!src) continue;
          if (src.type === "base64") {
            contentParts.push({
              type: "image_url",
              image_url: { url: `data:${src.media_type || ""};base64,${src.data || ""}` },
            });
          } else if (src.type === "url") {
            contentParts.push({ type: "image_url", image_url: { url: src.url || "" } });
          }
          break;
        }
        case "tool_use": {
          const args = JSON.stringify(b.input || {});
          if (m.role !== "assistant") {
            // tool_use only arrives on assistant turns; treat anything else
            // as text so history still reaches the model.
            contentParts.push({ type: "text", text: args });
            continue;
          }
          toolCalls.push({
            id: b.id || "", type: "function",
            function: { name: b.name || "", arguments: args },
          });
          break;
        }
        case "tool_result": {
          const tuid = (b && b.tool_use_id) || "";
          out.messages.push({ role: "tool", tool_call_id: tuid, content: antResultText(b && b.content) });
          break;
        }
        default:
          // Unknown block types (document citations, etc.) — stringify.
          contentParts.push({ type: "text", text: JSON.stringify(b) });
      }
    }
    let role = m.role;
    if (role !== "assistant") role = "user";
    const msg = { role };
    if (contentParts.length > 0) msg.content = contentParts;
    if (role === "assistant" && toolCalls.length > 0) msg.tool_calls = toolCalls;
    if (msg.content !== undefined || msg.tool_calls) out.messages.push(msg);
  }
  if (req.max_tokens != null) out.max_tokens = req.max_tokens;
  if (req.temperature != null) out.temperature = req.temperature;
  if (req.top_p != null) out.top_p = req.top_p;
  if (req.top_k != null) out.top_k = req.top_k;
  if (Array.isArray(req.stop_sequences) && req.stop_sequences.length > 0) out.stop = req.stop_sequences;

  // thinking {enabled, budget_tokens} → reasoning_effort. Gemini 4 element
  // models reject thinkingBudget, so the budget becomes a LEVEL via
  // effortLevel + per-model clamping; 2.5 models still get a real budget.
  if (req.thinking) {
    if (req.thinking.type === "disabled") out.reasoning_effort = "off";
    else if (req.thinking.type === "enabled") {
      const b = req.thinking.budget_tokens || 0;
      if (b <= 0) out.reasoning_effort = "off";
      else if (b <= 2048) out.reasoning_effort = "low";
      else if (b <= 8192) out.reasoning_effort = "medium";
      else out.reasoning_effort = "high";
    }
  }
  for (const t of req.tools || []) {
    out.tools = out.tools || [];
    const fn = { name: t.name, description: t.description };
    if (t.input_schema && typeof t.input_schema === "object") fn.parameters = t.input_schema;
    out.tools.push({ type: "function", function: fn });
  }
  return out;
}

function anthropicStopReason(finish, toolUse) {
  if (toolUse) return "tool_use";
  switch (finish) {
    case "MAX_TOKENS": return "max_tokens";
    case "SAFETY": case "BLOCKLIST": case "PROHIBITED_CONTENT": case "SPII": case "RECITATION":
      return "refusal";
  }
  return "end_turn";
}

async function anthropicMessages(request, env, keyOverride) {
  if (request.method !== "POST") return anthropicError(405, "invalid_request_error", "POST required");
  let req;
  try {
    req = await request.json();
  } catch (e) {
    return anthropicError(400, "invalid_request_error", "bad request body: " + e.message);
  }
  if (!req.model || !Array.isArray(req.messages) || req.messages.length === 0) {
    return anthropicError(400, "invalid_request_error", "model and messages are required");
  }
  const [base] = parseModel(req.model);
  if (!validModel(base)) return anthropicError(400, "invalid_request_error", `unknown model ${JSON.stringify(base)} (see /v1/models)`);
  let oai, body;
  try {
    oai = await antToOAI(req);
    body = await buildGemBody(oai);
  } catch (e) {
    return anthropicError(400, "invalid_request_error", e.message);
  }
  if (!body.contents || body.contents.length === 0) {
    return anthropicError(400, "invalid_request_error", "at least one user or assistant message is required");
  }
  if (req.stream) return anthropicStream(env, base, body, req.model, keyOverride);

  const tr = traceStart("messages", base, false);
  const res = await postUpstream(env, base, "generateContent", body, false, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return anthropicError(res.status, "api_error", res.text); }
  const gr = await res.resp.json().catch(() => null);
  if (!gr) { traceEnd(tr, "network_error", "upstream parse error"); return anthropicError(502, "api_error", "upstream parse error"); }
  const { content, reasoning, finish, calls } = extractAll(gr);
  const blocks = [];
  if (reasoning) blocks.push({ type: "thinking", thinking: reasoning, signature: "" });
  if (content) blocks.push({ type: "text", text: content });
  calls.forEach((c, i) => {
    const cid = c.id || `toolu_${Date.now()}_${i}`;
    sigStoreSet(cid, c.sig);
    blocks.push({ type: "tool_use", id: cid, name: c.name, input: c.args || {} });
  });
  if (blocks.length === 0) blocks.push({ type: "text", text: "" });
  traceChunk(tr);
  traceEnd(tr, "ok");
  return new Response(JSON.stringify({
    id: nextID("msg_byok_"),
    type: "message",
    role: "assistant",
    model: req.model,
    content: blocks,
    stop_reason: anthropicStopReason(finish, calls.length > 0),
    stop_sequence: null,
    usage: {
      input_tokens: (gr.usageMetadata && gr.usageMetadata.promptTokenCount) || 0,
      output_tokens: (gr.usageMetadata && gr.usageMetadata.candidatesTokenCount) || 0,
    },
  }), { status: 200, headers: { "Content-Type": "application/json" } });
}

function anthropicStream(env, base, body, modelSent, keyOverride) {
  // Upstream first (see streamOpenAI note) so errors keep their status.
  const tr = traceStart("messages", base, true);
  return postUpstream(env, base, "streamGenerateContent", body, true, keyOverride).then((res) => {
    traceUpstream(tr, res);
    if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return anthropicError(res.status, "api_error", res.text); }
    return sseResponse(async (write) => {
    const msgID = nextID("msg_byok_");
    const emit = (event, data) => {
      traceChunk(tr);
      write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    };
    emit("message_start", {
      type: "message_start",
      message: {
        id: msgID, type: "message", role: "assistant", model: modelSent,
        content: [], stop_reason: null, stop_sequence: null,
        usage: { input_tokens: 0, output_tokens: 0 },
      },
    });
    emit("ping", { type: "ping" });

    let nextIdx = 0;
    let thinkIdx = -1, textIdx = -1, finishUp = "";
    let usagePrompt = 0, usageCompletion = 0;
    const toolCalls = [];

    for await (const line of upstreamLines(res.resp)) {
      if (!line.startsWith("data: ")) continue;
      const payload = line.slice(6).trim();
      if (!payload || payload === "[DONE]") continue;
      let gr;
      try { gr = JSON.parse(payload); } catch { continue; }
      for (const c of gr.candidates || []) {
        for (const p of (c.content && c.content.parts) || []) {
          if (p.functionCall) {
            toolCalls.push({
              name: p.functionCall.name, args: p.functionCall.args || {},
              id: p.functionCall.id || "", sig: p.thoughtSignature || "",
            });
            continue;
          }
          if (p.thought) {
            if (thinkIdx < 0) {
              thinkIdx = nextIdx++;
              emit("content_block_start", {
                type: "content_block_start", index: thinkIdx,
                content_block: { type: "thinking", thinking: "" },
              });
            }
            emit("content_block_delta", {
              type: "content_block_delta", index: thinkIdx,
              delta: { type: "thinking_delta", thinking: p.text || "" },
            });
          } else {
            if (textIdx < 0) {
              textIdx = nextIdx++;
              emit("content_block_start", {
                type: "content_block_start", index: textIdx,
                content_block: { type: "text", text: "" },
              });
            }
            emit("content_block_delta", {
              type: "content_block_delta", index: textIdx,
              delta: { type: "text_delta", text: p.text || "" },
            });
          }
        }
        if (c.finishReason && !finishUp) finishUp = c.finishReason;
      }
      const u = gr.usageMetadata;
      if (u && u.totalTokenCount > 0) {
        usagePrompt = u.promptTokenCount || 0;
        usageCompletion = u.candidatesTokenCount || 0;
      }
    }
    if (thinkIdx >= 0) emit("content_block_stop", { type: "content_block_stop", index: thinkIdx });
    if (textIdx < 0) {
      // No text arrived — still open an (empty) text block.
      textIdx = nextIdx++;
      emit("content_block_start", {
        type: "content_block_start", index: textIdx,
        content_block: { type: "text", text: "" },
      });
    }
    emit("content_block_stop", { type: "content_block_stop", index: textIdx });
    for (const c of toolCalls) {
      const cid = c.id || `toolu_${Date.now()}`;
      sigStoreSet(cid, c.sig);
      const idx = nextIdx++;
      const argsJSON = JSON.stringify(c.args || {});
      emit("content_block_start", {
        type: "content_block_start", index: idx,
        content_block: { type: "tool_use", id: cid, name: c.name, input: {} },
      });
      emit("content_block_delta", {
        type: "content_block_delta", index: idx,
        delta: { type: "input_json_delta", partial_json: argsJSON },
      });
      emit("content_block_stop", { type: "content_block_stop", index: idx });
    }
    emit("message_delta", {
      type: "message_delta",
      delta: { stop_reason: anthropicStopReason(finishUp, toolCalls.length > 0), stop_sequence: null },
      usage: { input_tokens: usagePrompt, output_tokens: usageCompletion },
    });
    emit("message_stop", { type: "message_stop" });
    traceEnd(tr, "ok");
    });
  });
}

// count_tokens with a char/4 approximation (same contract as the Go service).
async function anthropicCountTokens(request, env) {
  if (request.method !== "POST") return anthropicError(405, "invalid_request_error", "POST required");
  let req;
  try {
    req = await request.json();
  } catch (e) {
    return anthropicError(400, "invalid_request_error", "bad request body: " + e.message);
  }
  let total = antSystemText(req.system).length;
  for (const m of req.messages || []) {
    if (typeof m.content === "string") total += m.content.length;
    else total += JSON.stringify(m.content || "").length; // raw block JSON as a rough proxy
  }
  return new Response(JSON.stringify({ input_tokens: Math.floor(total / 4) }), {
    status: 200, headers: { "Content-Type": "application/json" },
  });
}

// ---------------------------------------------------------------------------
// handlers — OpenAI Responses (/v1/responses)
// ---------------------------------------------------------------------------

// respItemText: a plain string, or [{type:"input_text"|"output_text", text}]
// blocks (input_image blocks contribute nothing).
function respItemText(v) {
  if (typeof v === "string") return v;
  if (Array.isArray(v)) {
    let b = "";
    for (const item of v) {
      if (!item || typeof item !== "object") continue;
      const t = item.type;
      if (t === "input_text" || t === "output_text" || t === "summary_text" || !t) b += item.text || "";
    }
    return b;
  }
  return "";
}

// respToOAI: message items → turns, function_call → assistant tool_calls,
// function_call_output → role:"tool"; reasoning items are skipped. Stateful
// store/previous_response_id are ignored (stateless gateway).
async function respToOAI(req) {
  const out = {
    model: req.model, stream: !!req.stream,
    messages: [],
    max_tokens: req.max_output_tokens ?? undefined,
    temperature: req.temperature, top_p: req.top_p,
  };
  if (req.instructions) out.messages.push({ role: "system", content: req.instructions });
  if (req.input !== undefined && req.input !== null) {
    if (typeof req.input === "string") {
      if (req.input !== "") out.messages.push({ role: "user", content: req.input });
    } else if (Array.isArray(req.input)) {
      for (const it of req.input) {
        const t = it && it.type;
        switch (t) {
          case "message":
          case undefined: {
            let role = (it && it.role) || "user";
            const content = respItemText(it.content);
            if (!content) continue;
            if (!["assistant", "user", "system", "developer"].includes(role)) role = "user";
            out.messages.push({ role, content });
            break;
          }
          case "function_call": {
            const args = (it.arguments || "") !== "" ? it.arguments : "{}";
            out.messages.push({
              role: "assistant",
              tool_calls: [{ id: it.call_id || "", type: "function", function: { name: it.name || "", arguments: args } }],
            });
            break;
          }
          case "function_call_output":
            out.messages.push({ role: "tool", tool_call_id: it.call_id || "", content: respItemText(it.output) });
            break;
          case "reasoning":
            break; // client-side reasoning echo — nothing to replay upstream
          default:
            out.messages.push({ role: "user", content: JSON.stringify(it) });
        }
      }
    } else {
      throw new Error("input must be a string or an array of items");
    }
  }
  if (req.reasoning && req.reasoning.effort) out.reasoning_effort = req.reasoning.effort;
  // Responses tools are FLATTENED ({type:"function", name, parameters}).
  if (Array.isArray(req.tools)) {
    for (const t of req.tools) {
      if (t.type && t.type !== "function") continue; // web_search etc. — skip
      const fn = {};
      if (t.name !== undefined) fn.name = t.name;
      if (t.description !== undefined) fn.description = t.description;
      if (t.parameters !== undefined && t.parameters !== null) fn.parameters = t.parameters;
      out.tools = out.tools || [];
      out.tools.push({ type: "function", function: fn });
    }
  }
  if (req.tool_choice !== undefined && req.tool_choice !== null) out.tool_choice = req.tool_choice;
  return out;
}

function buildResponseObject(model, content, reasoning, finish, calls, prompt, completion, total) {
  const respID = nextID("resp_byok_");
  const msgID = nextID("msg_byok_");
  let status = "completed";
  let incomplete = null;
  if (finish === "MAX_TOKENS") {
    status = "incomplete";
    incomplete = { reason: "max_output_tokens" };
  }
  const output = [];
  if (reasoning) {
    output.push({
      type: "reasoning", id: "rs_" + msgID.slice(4),
      summary: [{ type: "summary_text", text: reasoning }],
    });
  }
  output.push({
    type: "message", id: msgID, status: "completed", role: "assistant",
    content: [{ type: "output_text", text: content, annotations: [] }],
  });
  calls.forEach((c, i) => {
    const cid = c.id || `call_${Date.now()}_${i}`;
    sigStoreSet(cid, c.sig);
    output.push({
      type: "function_call", id: "fc_" + cid, call_id: cid,
      name: c.name, arguments: JSON.stringify(c.args || {}), status: "completed",
    });
  });
  return {
    id: respID, object: "response", created_at: Math.floor(Date.now() / 1000),
    status, incomplete_details: incomplete, model,
    output, output_text: content,
    usage: { input_tokens: prompt, output_tokens: completion, total_tokens: total },
    error: null,
  };
}

async function openaiResponses(request, env, keyOverride) {
  if (request.method !== "POST") return openaiError(405, "POST required");
  let req;
  try {
    req = await request.json();
  } catch (e) {
    return openaiError(400, "bad request body: " + e.message);
  }
  if (!req.model) return openaiError(400, "model is required");
  const [base] = parseModel(req.model);
  if (!validModel(base)) return openaiError(400, `unknown model ${JSON.stringify(base)} (see /v1/models)`);
  let oai, body;
  try {
    oai = await respToOAI(req);
    body = await buildGemBody(oai);
  } catch (e) {
    return openaiError(400, e.message);
  }
  if (!body.contents || body.contents.length === 0) {
    return openaiError(400, "at least one input message is required");
  }
  if (req.stream) return responsesStream(env, base, body, req.model, keyOverride);

  const tr = traceStart("responses", base, false);
  const res = await postUpstream(env, base, "generateContent", body, false, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return openaiError(res.status, res.text); }
  const gr = await res.resp.json().catch(() => null);
  if (!gr) { traceEnd(tr, "network_error", "upstream parse error"); return openaiError(502, "upstream parse error"); }
  const { content, reasoning, finish, calls } = extractAll(gr);
  const resp = buildResponseObject(
    req.model, content, reasoning, finish, calls,
    (gr.usageMetadata && gr.usageMetadata.promptTokenCount) || 0,
    (gr.usageMetadata && gr.usageMetadata.candidatesTokenCount) || 0,
    (gr.usageMetadata && gr.usageMetadata.totalTokenCount) || 0,
  );
  traceChunk(tr);
  traceEnd(tr, "ok");
  return new Response(JSON.stringify(resp), { status: 200, headers: { "Content-Type": "application/json" } });
}

function responsesStream(env, base, body, modelSent, keyOverride) {
  // Upstream first (see streamOpenAI note) so errors keep their status.
  const tr = traceStart("responses", base, true);
  return postUpstream(env, base, "streamGenerateContent", body, true, keyOverride).then((res) => {
    traceUpstream(tr, res);
    if (res.status !== 200) { traceEnd(tr, "upstream_error", res.text); return openaiError(res.status, res.text); }
    return sseResponse(async (write) => {
    const respID = nextID("resp_byok_");
    const msgID = nextID("msg_byok_");
    const rsID = "rs" + msgID.slice(3);
    const emit = (event, data) => {
      traceChunk(tr);
      write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    };
    const createdAt = Math.floor(Date.now() / 1000);
    emit("response.created", {
      type: "response.created",
      response: { id: respID, object: "response", created_at: createdAt, status: "in_progress", model: modelSent, output: [] },
    });

    let reasoningBuf = "", textBuf = "";
    let reasoningOpen = false, textOpen = false;
    let reasoningOutIdx = -1, msgOutIdx = -1, nextOut = 0;
    let finishUp = "";
    let usagePrompt = 0, usageCompletion = 0, usageTotal = 0;
    const toolCalls = [];

    for await (const line of upstreamLines(res.resp)) {
      if (!line.startsWith("data: ")) continue;
      const payload = line.slice(6).trim();
      if (!payload || payload === "[DONE]") continue;
      let gr;
      try { gr = JSON.parse(payload); } catch { continue; }
      for (const c of gr.candidates || []) {
        for (const p of (c.content && c.content.parts) || []) {
          if (p.functionCall) {
            toolCalls.push({
              name: p.functionCall.name, args: p.functionCall.args || {},
              id: p.functionCall.id || "", sig: p.thoughtSignature || "",
            });
            continue;
          }
          if (p.thought) {
            if (!reasoningOpen) {
              reasoningOutIdx = nextOut++;
              reasoningOpen = true;
              emit("response.output_item.added", {
                type: "response.output_item.added", output_index: reasoningOutIdx,
                item: { type: "reasoning", id: rsID, summary: [] },
              });
              emit("response.reasoning_summary_part.added", {
                type: "response.reasoning_summary_part.added",
                item_id: rsID, output_index: reasoningOutIdx, summary_index: 0,
                part: { type: "summary_text", text: "" },
              });
            }
            emit("response.reasoning_summary_text.delta", {
              type: "response.reasoning_summary_text.delta",
              item_id: rsID, output_index: reasoningOutIdx, summary_index: 0, delta: p.text || "",
            });
            reasoningBuf += p.text || "";
          } else {
            if (reasoningOpen && !textOpen) {
              emit("response.reasoning_summary_text.done", {
                type: "response.reasoning_summary_text.done",
                item_id: rsID, output_index: reasoningOutIdx, summary_index: 0, text: reasoningBuf,
              });
              emit("response.reasoning_summary_part.done", {
                type: "response.reasoning_summary_part.done",
                item_id: rsID, output_index: reasoningOutIdx, summary_index: 0,
                part: { type: "summary_text", text: reasoningBuf },
              });
              emit("response.output_item.done", {
                type: "response.output_item.done", output_index: reasoningOutIdx,
                item: { type: "reasoning", id: rsID, summary: [{ type: "summary_text", text: reasoningBuf }] },
              });
            }
            if (!textOpen) {
              msgOutIdx = nextOut++;
              textOpen = true;
              emit("response.output_item.added", {
                type: "response.output_item.added", output_index: msgOutIdx,
                item: { type: "message", id: msgID, status: "in_progress", role: "assistant", content: [] },
              });
              emit("response.content_part.added", {
                type: "response.content_part.added",
                item_id: msgID, output_index: msgOutIdx, content_index: 0,
                part: { type: "output_text", text: "", annotations: [] },
              });
            }
            emit("response.output_text.delta", {
              type: "response.output_text.delta",
              item_id: msgID, output_index: msgOutIdx, content_index: 0, delta: p.text || "",
            });
            textBuf += p.text || "";
          }
        }
        if (c.finishReason && !finishUp) finishUp = c.finishReason;
      }
      const u = gr.usageMetadata;
      if (u && u.totalTokenCount > 0) {
        usagePrompt = u.promptTokenCount || 0;
        usageCompletion = u.candidatesTokenCount || 0;
        usageTotal = u.totalTokenCount;
      }
    }
    if (!textOpen && reasoningOpen) {
      emit("response.reasoning_summary_text.done", {
        type: "response.reasoning_summary_text.done",
        item_id: rsID, output_index: reasoningOutIdx, summary_index: 0, text: reasoningBuf,
      });
      emit("response.reasoning_summary_part.done", {
        type: "response.reasoning_summary_part.done",
        item_id: rsID, output_index: reasoningOutIdx, summary_index: 0,
        part: { type: "summary_text", text: reasoningBuf },
      });
      emit("response.output_item.done", {
        type: "response.output_item.done", output_index: reasoningOutIdx,
        item: { type: "reasoning", id: rsID, summary: [{ type: "summary_text", text: reasoningBuf }] },
      });
    }
    if (!textOpen) {
      msgOutIdx = nextOut++;
      emit("response.output_item.added", {
        type: "response.output_item.added", output_index: msgOutIdx,
        item: { type: "message", id: msgID, status: "in_progress", role: "assistant", content: [] },
      });
      emit("response.content_part.added", {
        type: "response.content_part.added",
        item_id: msgID, output_index: msgOutIdx, content_index: 0,
        part: { type: "output_text", text: "", annotations: [] },
      });
    }
    emit("response.output_text.done", {
      type: "response.output_text.done",
      item_id: msgID, output_index: msgOutIdx, content_index: 0, text: textBuf,
    });
    emit("response.content_part.done", {
      type: "response.content_part.done",
      item_id: msgID, output_index: msgOutIdx, content_index: 0,
      part: { type: "output_text", text: textBuf, annotations: [] },
    });
    emit("response.output_item.done", {
      type: "response.output_item.done", output_index: msgOutIdx,
      item: { type: "message", id: msgID, status: "completed", role: "assistant",
        content: [{ type: "output_text", text: textBuf, annotations: [] }] },
    });
    for (const c of toolCalls) {
      const cid = c.id || `call_${Date.now()}`;
      sigStoreSet(cid, c.sig);
      const idx = nextOut++;
      const item = {
        type: "function_call", id: "fc_" + cid, call_id: cid,
        name: c.name, arguments: JSON.stringify(c.args || {}), status: "completed",
      };
      emit("response.output_item.added", { type: "response.output_item.added", output_index: idx, item });
      emit("response.output_item.done", { type: "response.output_item.done", output_index: idx, item });
    }
    // Terminal event carries the fully-assembled response.
    const fin = buildResponseObject(modelSent, textBuf, reasoningBuf, finishUp, toolCalls, usagePrompt, usageCompletion, usageTotal);
    fin.id = respID;
    fin.created_at = createdAt;
    emit("response.completed", { type: "response.completed", response: fin });
    traceEnd(tr, "ok");
    });
  });
}

// ---------------------------------------------------------------------------
// handlers — Gemini passthrough
// ---------------------------------------------------------------------------

const geminiPathPrefixes = [
  "/gemini/",
  "/v1beta/models/", "/v1beta/publishers/google/models/",
  "/v1/models/", "/v1/publishers/google/models/",
];

function splitModelAction(path) {
  let rest = "";
  for (const pre of geminiPathPrefixes) {
    if (path.startsWith(pre)) {
      rest = path.slice(pre.length);
      break;
    }
  }
  if (!rest) return null;
  const i = rest.lastIndexOf(":");
  if (i <= 0) return null;
  return { model: rest.slice(0, i), action: rest.slice(i + 1) };
}

async function geminiHandler(request, env, keyOverride) {
  const url = new URL(request.url);
  const split = splitModelAction(url.pathname);
  if (!split) return openaiError(404, "unknown path; use /gemini/{model}:generateContent or /v1beta/models/{model}:{action}");
  const [base, level, search] = parseModel(split.model);
  let body;
  try {
    body = await request.json();
  } catch {
    body = {};
  }

  // Force safety OFF.
  body.safetySettings = safetyOff;
  // Upstream rejects requests ending with a model turn — same guard as the
  // OpenAI path (drop trailing empty model turns, prefill → continuation).
  if (Array.isArray(body.contents)) body.contents = fixTrailingModelTurn(body.contents);

  // Apply suffix thinking level (only when the client didn't set its own).
  const gen = (body.generationConfig && typeof body.generationConfig === "object") ? body.generationConfig : {};
  if (!gen.thinkingConfig) gen.thinkingConfig = thinkingConfig(base, level);
  body.generationConfig = gen;

  if (search) {
    const tools = Array.isArray(body.tools) ? body.tools : [];
    if (!tools.some((t) => t && t.googleSearch)) tools.push({ googleSearch: {} });
    body.tools = tools;
  }

  const stream = split.action.includes("streamGenerateContent");
  let act = split.action;
  if (stream) act = "streamGenerateContent";
  else if (!split.action.includes("generateContent") && !split.action.includes("countTokens")) {
    return openaiError(400, "unsupported action: " + split.action);
  }
  if (!validModel(base)) return openaiError(400, `unknown model ${JSON.stringify(base)} (see /v1/models)`);
  // countTokens doesn't accept thinkingConfig/tools — strip suffix mapping.
  if (act.startsWith("countTokens")) {
    delete body.generationConfig;
    delete body.tools;
    delete body.systemInstruction;
    delete body.safetySettings;
  }

  const tr = traceStart("gemini", base, stream);
  const res = await postUpstream(env, base, act, body, stream, keyOverride);
  traceUpstream(tr, res);
  if (res.status !== 200) {
    traceEnd(tr, "upstream_error", res.text);
    return new Response(res.text, { status: res.status, headers: { "Content-Type": "application/json" } });
  }
  if (stream) {
    // Raw SSE relay — every upstream line is forwarded as-is.
    return sseResponse(async (write) => {
      for await (const line of upstreamLines(res.resp)) {
        traceChunk(tr);
        write(line + "\n");
      }
      traceEnd(tr, "ok");
    });
  }
  traceChunk(tr);
  return new Response(await res.resp.text(), { status: 200, headers: { "Content-Type": "application/json" } });
}

// ---------------------------------------------------------------------------
// health + models
// ---------------------------------------------------------------------------

function healthHandler(env) {
  const out = {
    ok: true, service: "byok-worker", upstream: "vertex-publishers-express",
    models: modelList.length, keys: pool.keys.length,
    last_requests: traceViews(),
  };
  return new Response(JSON.stringify(out), { status: 200, headers: { "Content-Type": "application/json" } });
}

function modelsHandler() {
  const now = Math.floor(Date.now() / 1000);
  const data = [];
  for (const m of modelList) {
    data.push({ id: m, object: "model", created: now, owned_by: "google" });
    for (const sfx of ["-xhigh", "-high", "-medium", "-low", "-minimal", "-off", "-search"]) {
      data.push({ id: m + sfx, object: "model", created: now, owned_by: "google" });
    }
  }
  return new Response(JSON.stringify({ object: "list", data }), {
    status: 200, headers: { "Content-Type": "application/json" },
  });
}

// ---------------------------------------------------------------------------
// auth + CORS + router
// ---------------------------------------------------------------------------

// authWrap port. NEVER trust a client-supplied X-Upstream-Key (Workers
// never read that header at all). BYOK credentials are forwarded verbatim;
// otherwise API_KEYS gates access when configured, and everything else
// passes through — the upstream call itself only ever uses the client's key.
function extractClientKey(request) {
  const url = new URL(request.url);
  let provided = url.searchParams.get("key") || "";
  if (!provided) provided = (request.headers.get("Authorization") || "").replace(/^Bearer\s+/i, "");
  if (!provided) provided = request.headers.get("x-api-key") || "";
  if (!provided) provided = request.headers.get("x-goog-api-key") || ""; // Gemini SDK default channel
  return provided.trim();
}

function withCORS(request, env, response) {
  const origin = request.headers.get("Origin");
  if (origin) {
    const allow = (env.CORS_ORIGIN || "").trim();
    if (allow === "" || allow === "*") response.headers.set("Access-Control-Allow-Origin", "*");
    else if (origin === allow) {
      response.headers.set("Access-Control-Allow-Origin", origin);
      response.headers.append("Vary", "Origin");
    }
    response.headers.set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    response.headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization, x-api-key, x-goog-api-key, x-upstream-key");
    response.headers.set("Access-Control-Max-Age", "86400");
  }
  return response;
}

async function handle(request, env) {
  const url = new URL(request.url);
  const path = url.pathname;

  // /health is unauthenticated (the Go service leaves it outside authWrap).
  if (path === "/health") return healthHandler(env);

  const provided = extractClientKey(request);

  // Client keys (API_KEYS) — BYOK credentials bypass this check (checked first).
  const clientKeys = splitList(env.API_KEYS);
  let byokKey = "";
  const byok = byokCredentialKeys(provided);
  if (byok) {
    byokKey = byok.join(",");
  } else if (clientKeys.length > 0) {
    if (!clientKeys.includes(provided)) {
      return openaiError(401, "unauthorized: invalid client key");
    }
  }
  // Keyless / unknown keys pass through (always-open): the upstream call
  // only ever uses the BYOK key the client supplied, so nothing server-side
  // is exposed.

  if (path === "/v1/models" || path === "/models") return modelsHandler();
  if (path === "/v1/chat/completions") return chatHandler(request, env, byokKey);
  if (path === "/v1/messages") return anthropicMessages(request, env, byokKey);
  if (path === "/v1/messages/count_tokens") return anthropicCountTokens(request, env);
  if (path === "/v1/responses") return openaiResponses(request, env, byokKey);
  for (const pre of geminiPathPrefixes) {
    if (path.startsWith(pre)) return geminiHandler(request, env, byokKey);
  }
  return openaiError(404, "unknown path; see /health for the endpoint list");
}

export default {
  async fetch(request, env, ctx) {
    if (request.method === "OPTIONS") {
      return withCORS(request, env, new Response(null, { status: 204 }));
    }
    pool.init(env); // no-op after first call
    let resp;
    try {
      resp = await handle(request, env);
    } catch (e) {
      resp = openaiError(502, String((e && e.message) || e));
    }
    return withCORS(request, env, resp);
  },
};



