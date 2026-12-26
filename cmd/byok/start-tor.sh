#!/bin/sh
# byok runtime: optionally starts a local Tor daemon, then execs the gateway.
# Env:
#   TOR_ENABLED=1        activate Tor egress
#   TOR_SOCKS            SOCKS5 address (default 127.0.0.1:9050)
#   TOR_CONTROL          control port (default 127.0.0.1:9051)
#   TOR_DATA             tor data dir (default /tmp/tor-run/data); the gateway
#                       reads the control cookie from <TOR_DATA>/control_auth_cookie
set -e

TOR_DATA="${TOR_DATA:-/tmp/tor-run/data}"

if [ "${TOR_ENABLED:-0}" = "1" ] || [ "${TOR_ENABLED:-}" = "true" ]; then
  if ! command -v tor >/dev/null 2>&1; then
    echo "[byok] TOR_ENABLED=1 but tor binary not found — starting gateway WITHOUT Tor" >&2
  else
    TOR_SOCKS="${TOR_SOCKS:-127.0.0.1:9050}"
    TOR_CONTROL="${TOR_CONTROL:-127.0.0.1:9051}"
    SOCKS_HOST=$(echo "$TOR_SOCKS" | cut -d: -f1)
    SOCKS_PORT=$(echo "$TOR_SOCKS" | cut -d: -f2)
    CTRL_HOST=$(echo "$TOR_CONTROL" | cut -d: -f1)
    CTRL_PORT=$(echo "$TOR_CONTROL" | cut -d: -f2)

    mkdir -p "$TOR_DATA"
    # IsolateSOCKSAuth: distinct SOCKS username per connection = distinct
    # circuit = distinct exit IP (the gateway dials with a fresh random
    # username every request). IsolateDestAddr keeps hosts separate too.
    cat > /tmp/tor-run/torrc << EOF
SocksPort ${SOCKS_HOST}:${SOCKS_PORT} IsolateDestAddr IsolateSOCKSAuth
ControlPort ${CTRL_HOST}:${CTRL_PORT}
CookieAuthentication 1
DataDirectory ${TOR_DATA}
Log notice stderr
EOF

    echo "[byok] starting tor (socks=${TOR_SOCKS} control=${TOR_CONTROL})..."
    tor -f /tmp/tor-run/torrc &

    # Readiness: /dev/tcp is a bash-ism (dash lacks it) — probe with python3
    # (present in the deploy images) or nc; fall back to a fixed sleep.
    i=0
    ready=0
    while [ "$i" -lt 30 ]; do
      if command -v python3 >/dev/null 2>&1; then
        if python3 -c "import socket; socket.create_connection(('${SOCKS_HOST}', ${SOCKS_PORT}), 1)" 2>/dev/null; then ready=1; break; fi
      elif command -v nc >/dev/null 2>&1; then
        if nc -z "$SOCKS_HOST" "$SOCKS_PORT" 2>/dev/null; then ready=1; break; fi
      else
        sleep 10; ready=1; break
      fi
      i=$((i + 1)); sleep 1
    done
    if [ "$ready" = "1" ]; then
      echo "[byok] tor SOCKS ready"
    else
      echo "[byok] tor SOCKS not ready after 30s — gateway will dial and retry per-request" >&2
    fi
  fi
fi

exec "${1:-./app}"
