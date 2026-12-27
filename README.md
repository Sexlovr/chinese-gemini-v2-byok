---
title: LX Service
emoji: 🌐
colorFrom: gray
colorTo: gray
sdk: docker
pinned: false
---

# LX Service

A lightweight API service.

## Deployments

- **Cloudflare Worker** — [`cloudflare/`](cloudflare/): the BYOK Gemini gateway
  as a single dependency-free Worker (`npx wrangler deploy` from that
  directory; full details in [`cloudflare/README.md`](cloudflare/README.md)).
- **Cloud Run (Go)** — [`cmd/byok`](cmd/byok): the same gateway as a Go binary
  (see [`BYOK.md`](BYOK.md)).
