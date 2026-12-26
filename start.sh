#!/bin/sh
set -e
cd "$(dirname "$0")"

mkdir -p config

# Generate config.json with all recommended settings
cat > config/config.json << EOF
{
  "port_api": 7860,
  "max_retries": 10,
  "admin_password": "${ADMIN_PASSWORD:-}",
  "proxy_url": "${PROXY_URL:-}",
  "cf_proxy_url": "${CF_PROXY_URL:-}",
  "anti429_enabled": true,
  "anti429_target": "system",
  "anti_tracking": true,
  "parallel_pool_enabled": true,
  "parallel_pool_size": 8,
  "drop_max_tokens": true,
  "token_pool_size": 16,
  "max_n": 8,
  "parallel_node_top_k": 47,
  "parallel_pool_max_rounds": 3
}
EOF

# Write API Keys
if [ -n "$API_KEYS" ]; then
  echo "$API_KEYS" > config/api_keys.txt
elif [ ! -f config/api_keys.txt ]; then
  cp config/api_keys.example.txt config/api_keys.txt
fi

chmod +x ./app

# Start the binary
./app &
VPID=$!
echo "[init] Waiting for startup..."
sleep 8

# Resolve the effective admin password: prefer the ADMIN_PASSWORD env var
# (the binary honors it directly). When unset, the binary's
# EnsureAdminPassword() mints a 12-char crypto-random password at startup
# and persists it into config/config.json — read it back so the login +
# subscription-import below use whatever password the running binary
# actually expects (rather than a hardcoded fallback that publishes a
# well-known admin credential in this repo).
if [ -n "$ADMIN_PASSWORD" ]; then
  LOGIN_PASSWORD="$ADMIN_PASSWORD"
else
  # The binary resolves its config dir to /data/config when a persistent
  # volume is mounted (HF Space) and falls back to ./config next to the
  # binary otherwise. start.sh's heredoc above writes ./config/config.json,
  # which on HF is NOT the live config — check both locations so the
  # generated password is found wherever the binary actually persisted it.
  LOGIN_PASSWORD=$(python3 -c 'import json
for p in ("config/config.json", "/data/config/config.json"):
    try:
        v = json.load(open(p)).get("admin_password") or ""
    except Exception:
        v = ""
    if v:
        print(v)
        break' 2>/dev/null)
fi
if [ -z "$LOGIN_PASSWORD" ]; then
  echo "[init] Warning: admin password could not be resolved from env or config.json"
fi

# Login to admin panel
COOKIE_JAR=/tmp/vp_cookies.txt
curl -s -c "$COOKIE_JAR" -X POST http://127.0.0.1:7860/api/admin/login \
  -H "Content-Type: application/json" \
  -d "{\"password\":\"$LOGIN_PASSWORD\"}" > /dev/null

# Import subscription nodes if URL is set
if [ -n "$SUBSCRIPTION_URL" ]; then
  echo "[init] Fetching subscription nodes..."
  python3 - << PYEOF
import urllib.request, base64, urllib.parse, json, http.cookiejar

SKIP_KEYWORDS = ['剩余流量', '距离下次', '套餐到期', '重置剩余', '剩余天数']
SUB_URL = "$SUBSCRIPTION_URL"
ADMIN_URL = "http://127.0.0.1:7860"
COOKIE_FILE = "/tmp/vp_cookies.txt"
PASSWORD = "$LOGIN_PASSWORD"

raw = urllib.request.urlopen(SUB_URL).read()
try:
    decoded = base64.b64decode(raw).decode('utf-8', errors='ignore')
except Exception:
    decoded = raw.decode('utf-8', errors='ignore')

lines = [l.strip() for l in decoded.splitlines() if l.strip()]
real_nodes = []
fake_count = 0
for line in lines:
    name = urllib.parse.unquote(line.split('#', 1)[1]) if '#' in line else ''
    if any(kw in name for kw in SKIP_KEYWORDS):
        print(f"[init] Skip fake node: {name}", flush=True)
        fake_count += 1
    else:
        real_nodes.append(line)

print(f"[init] Filtered {fake_count} fake nodes, importing {len(real_nodes)} real nodes", flush=True)

jar = http.cookiejar.MozillaCookieJar(COOKIE_FILE)
jar.load(ignore_discard=True, ignore_expires=True)
opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))

text = '\n'.join(real_nodes)
body = json.dumps({"text": text, "replace": True}).encode()
req = urllib.request.Request(
    f"{ADMIN_URL}/api/admin/nodes/import",
    data=body,
    headers={"Content-Type": "application/json"},
    method="POST"
)
resp = opener.open(req)
result = json.loads(resp.read())
print(f"[init] Import result: {result}", flush=True)
PYEOF
else
  echo "[init] No SUBSCRIPTION_URL set, skipping node import"
fi

echo "[*] Ready! Admin panel: http://0.0.0.0:7860/admin/"

sleep 3
echo "[init] Node initialization complete"

wait $VPID
