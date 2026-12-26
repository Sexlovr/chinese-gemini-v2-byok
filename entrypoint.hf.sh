#!/bin/sh
# Run from INSIDE the cloned repo.
# Builds the Go binary from source (if not already built) then runs start.sh.
# BUILD_TARGET env selects the cmd/ target (default: vproxy; set to byok for the BYOK gateway).
set -e

BUILD_TARGET="${BUILD_TARGET:-vproxy}"

# Build from source if app binary doesn't exist or source is newer
if [ ! -f ./app ] || [ "cmd/${BUILD_TARGET}/main.go" -nt ./app ] 2>/dev/null; then
  echo "[entrypoint] Building from source (target: ${BUILD_TARGET})..."
  if command -v go >/dev/null 2>&1; then
    if [ "${BUILD_TARGET}" = "byok" ]; then
      # cmd/byok is a STANDALONE module (own go.mod): building it as
      # ./cmd/byok from the repo root fails (nested module) — build inside.
      ( cd cmd/byok && go build -trimpath -ldflags="-s -w" -o "${OLDPWD}/app" . ) \
        || echo "[entrypoint] byok build FAILED — check toolchain; not using stale binary" >&2
    else
      go build -o app ./cmd/${BUILD_TARGET}
    fi
    chmod +x app
    echo "[entrypoint] Build complete."
  else
    echo "[entrypoint] Go not available, using pre-built binary."
  fi
fi

chmod +x ./app ./start.sh 2>/dev/null || true

# BYOK build: optionally start Tor egress before the gateway (see cmd/byok/start-tor.sh)
if [ "${BUILD_TARGET:-vproxy}" = "byok" ]; then
  if [ -f cmd/byok/start-tor.sh ]; then
    chmod +x cmd/byok/start-tor.sh
    exec sh cmd/byok/start-tor.sh ./app
  fi
fi

exec sh ./start.sh
