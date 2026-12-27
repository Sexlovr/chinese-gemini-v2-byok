// harness.mjs — serves cloudflare/worker.js over plain HTTP for e2e.
//
//   node harness.mjs                 # listens on :9702, upstream :9701
//
// Uses Node's web-standard fetch/Request/Response/ReadableStream, so the
// exact worker.js that `wrangler deploy` ships runs here unmodified.
import http from "node:http";
import worker from "../worker.js";

const PORT = process.env.PORT || 9702;

const env = {
  VERTEX_BASE_URL: "http://127.0.0.1:9701/v1/publishers/google/models/",
  AI_STUDIO_BASE_URL: "http://127.0.0.1:9701/v1beta/models/",
  API_KEYS: process.env.API_KEYS || "client-key-1",
  VERTEX_KEYS: process.env.VERTEX_KEYS || "",
  CORS_ORIGIN: process.env.CORS_ORIGIN || "",
};

const ctx = { passThroughOnException() {}, waitUntil() {} };

const server = http.createServer(async (req, res) => {
  const abort = new AbortController();
  req.on("error", () => abort.abort());
  res.on("close", () => { if (res.writableEnded === false) abort.abort(); });

  const chunks = [];
  for await (const c of req) chunks.push(c);
  const body = Buffer.concat(chunks);

  const headers = new Headers();
  for (const [k, v] of Object.entries(req.headers)) {
    if (Array.isArray(v)) v.forEach((vv) => headers.append(k, vv));
    else if (v !== undefined) headers.set(k, v);
  }
  const url = `http://127.0.0.1:${PORT}${req.url}`;
  const request = new Request(url, {
    method: req.method,
    headers,
    body: ["GET", "HEAD"].includes(req.method) ? undefined : body,
    signal: abort.signal,
    duplex: "half",
  });

  let resp;
  try {
    resp = await worker.fetch(request, env, ctx);
  } catch (e) {
    resp = new Response(JSON.stringify({ error: { message: String(e && e.stack || e) } }), {
      status: 500,
      headers: { "Content-Type": "application/json" },
    });
  }

  const outHeaders = {};
  resp.headers.forEach((v, k) => { outHeaders[k] = v; });
  res.writeHead(resp.status, outHeaders);
  if (resp.body) {
    const reader = resp.body.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        res.write(Buffer.from(value));
      }
    } catch { /* client gone */ }
  }
  res.end();
});

server.listen(PORT, () => console.log(`worker harness on :${PORT} (upstream ${env.VERTEX_BASE_URL})`));
