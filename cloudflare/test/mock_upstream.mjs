// mock_upstream.mjs — fake Vertex/AI-Studio upstream for worker e2e.
//
//   node mock_upstream.mjs            # listens on :9701
//
// Endpoints: POST /{model}:generateContent, /{model}:streamGenerateContent,
// /{model}:countTokens — path prefix /v1/publishers/google/models/ (vertex)
// or /v1beta/models/ (ai-studio). GET /__last returns the last captured
// request {path, model, body, keyHeader} for body-level assertions.
//
// Behavioral special cases (drive the retry/salvage/provider-flip ladder):
//   - key "AQ.deadkey"           → 401 "API key not valid"
//   - key starting "AQ.retry"   → 429 on the first hit, 200 after
//   - key "AQ.wrongprov"        → vertex-path 403 wrong-endpoint signature
//   - 2.5 model + penalties     → 400 "Penalty is not enabled for this model"
//   - user text containing
//     "SALVAGE"                 → 503 with the completed answer in the body
import http from "node:http";

const PORT = 9701;
let last = null;
const hitCounts = new Map();

const usage = { promptTokenCount: 11, candidatesTokenCount: 7, totalTokenCount: 18 };

function completion(body) {
  const parts = [];
  const gen = body.generationConfig || {};
  const wantThoughts = gen.thinkingConfig && gen.thinkingConfig.includeThoughts === true;
  if (wantThoughts) parts.push({ text: "mock reasoning", thought: true });
  parts.push({ text: "Hello from mock" });
  const decls = (body.tools || []).flatMap((t) => t.functionDeclarations || []);
  if (decls.length > 0) {
    parts.push({
      functionCall: { name: decls[0].name, args: { city: "Paris" }, id: "mockcall1" },
      thoughtSignature: "sig-abc",
    });
  }
  return {
    candidates: [{ content: { role: "model", parts }, finishReason: "STOP" }],
    usageMetadata: usage,
  };
}

const server = http.createServer(async (req, res) => {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const rawBody = Buffer.concat(chunks).toString("utf8");
  const url = new URL(req.url, "http://127.0.0.1");
  const path = url.pathname;

  if (req.method === "GET" && path === "/__last") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(last));
    return;
  }

  const m = path.match(/\/(?:v1\/publishers\/google\/models|v1beta\/models)\/([^:]+):(.+)$/);
  if (!m) {
    res.writeHead(404, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: { message: "unknown path " + path } }));
    return;
  }
  const [, model, actionRaw] = m;
  const action = actionRaw.split("?")[0];
  const key = req.headers["x-goog-api-key"] || "";
  let body = {};
  try { body = rawBody ? JSON.parse(rawBody) : {}; } catch {}
  last = { path, model, action, body, keyHeader: key, method: req.method };

  // key-driven special cases
  if (key === "AQ.deadkey") {
    res.writeHead(401, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: { message: "API key not valid. Please pass a valid API key." } }));
    return;
  }
  if (key.startsWith("AQ.retry")) {
    const n = (hitCounts.get(key) || 0) + 1;
    hitCounts.set(key, n);
    if (n === 1) {
      res.writeHead(429, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: { message: "Resource has been exhausted (quota)" } }));
      return;
    }
  }
  if (key === "AQ.wrongprov" && !path.startsWith("/v1beta/")) {
    res.writeHead(403, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      error: { message: "Agent Platform API has not been used in project 123 before or it is disabled" },
    }));
    return;
  }

  // body-driven special cases
  const gen = body.generationConfig || {};
  const hasPenalty = "frequencyPenalty" in gen || "presencePenalty" in gen;
  if (hasPenalty && model.startsWith("gemini-2.5")) {
    res.writeHead(400, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: { message: "Penalty is not enabled for this model" } }));
    return;
  }
  const allText = JSON.stringify(body.contents || []);
  if (allText.includes("SALVAGE")) {
    res.writeHead(503, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ candidates: [{ content: { role: "model", parts: [{ text: "Salvaged completion" }] }, finishReason: "STOP" }], usageMetadata: usage }));
    return;
  }

  if (action === "countTokens") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ totalTokens: 42 }));
    return;
  }

  if (action === "generateContent") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(completion(body)));
    return;
  }

  if (action === "streamGenerateContent") {
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
    });
    const gen2 = body.generationConfig || {};
    const wantThoughts = gen2.thinkingConfig && gen2.thinkingConfig.includeThoughts === true;
    const decls = (body.tools || []).flatMap((t) => t.functionDeclarations || []);
    const events = [];
    if (wantThoughts) {
      events.push({ candidates: [{ content: { role: "model", parts: [{ text: "mock reasoning", thought: true }] } }] });
    }
    events.push({ candidates: [{ content: { role: "model", parts: [{ text: "Hello " }] } }] });
    const lastParts = [{ text: "from mock" }];
    if (decls.length > 0) {
      lastParts.push({ functionCall: { name: decls[0].name, args: { city: "Paris" }, id: "mockcall1" }, thoughtSignature: "sig-abc" });
    }
    events.push({ candidates: [{ content: { role: "model", parts: lastParts }, finishReason: "STOP" }] });
    events.push({ usageMetadata: usage });
    for (const ev of events) res.write("data: " + JSON.stringify(ev) + "\n\n");
    res.end();
    return;
  }

  res.writeHead(400, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: { message: "unsupported action " + action } }));
});

server.listen(PORT, () => console.log(`mock upstream on :${PORT}`));
