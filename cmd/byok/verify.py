#!/usr/bin/env python3
"""Static verification gate for the byok cmd — blocks commit on failure.

Checks (no Go toolchain on this box, so structural + reference checks):
  1. Brace/paren balance in every .go file
  2. No dangling references to removed symbols (keyIdx, pickKey, atomic)
  3. Static-pool wiring present: newKeyPool, pool.pick, markQuota, markFailure, markSuccess, pool.stats
  4. No Python-isms in Go (ternary 'if ... else' inline expressions)
  5. All referenced symbols defined (crude: every pool.X in main.go has a func X in pool.go)
  6. Manager wiring: loadManager, /admin routes, dashboard files exist
  7. start-tor.sh dash-compatible + IsolateSOCKSAuth
  8. validModel gating in both handlers
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).parent
GO_FILES = [ROOT / "main.go", ROOT / "tor.go", ROOT / "pool.go", ROOT / "pools.go", ROOT / "admin.go", ROOT / "dashboard.go", ROOT / "provider.go", ROOT / "fakestream.go"]
errors = []

src = {}
for f in GO_FILES:
    if not f.exists():
        errors.append(f"MISSING FILE: {f}")
        continue
    s = f.read_text(encoding="utf-8")
    src[f.name] = s
    if s.count("{") != s.count("}"):
        errors.append(f"{f.name}: unbalanced braces {{={s.count('{')} }}={s.count('}')}")
    if s.count("(") != s.count(")"):
        errors.append(f"{f.name}: unbalanced parens (={s.count('(')} )={s.count(')')}")

m = src.get("main.go", "")
p = src.get("pool.go", "")

# 2. removed symbols must be gone
for sym in ("keyIdx", "pickKey", "sync/atomic", "atomic.AddUint64"):
    if sym in m:
        errors.append(f"main.go still references removed symbol: {sym}")

# 3. static-pool wiring present
for needle in ("newKeyPool", "pool.pick()", "pool.markQuota", "pool.markFailure", "pool.markSuccess", "pool.stats()"):
    if needle not in m:
        errors.append(f"main.go missing pool wiring: {needle}")
if "func newKeyPool" not in p:
    errors.append("pool.go missing func newKeyPool")

# 4. Python ternary detection: `X if cond else Y` is invalid Go
py_ternary = re.compile(r"\b\w+\s*\+?\s*\"?\w*\"?\s+if\s+\w+\s+else\s")
for name, s in src.items():
    for line in s.splitlines():
        if py_ternary.search(line):
            errors.append(f"{name}: Python-style ternary: {line.strip()[:80]}")

# 5. static pool methods called in main.go must exist in pool.go
called = set(re.findall(r"pool\.(\w+)\(", m))
defined = set(re.findall(r"func \(p \*keyPool\) (\w+)\(", p))
missing = called - defined
if missing:
    errors.append(f"pool.go missing methods called from main.go: {sorted(missing)}")

# 6. manager + dashboard wiring
if "initTor()" not in m:
    errors.append("main.go never calls initTor")
if "TOR_ENABLED" not in m:
    errors.append("main.go missing TOR_ENABLED check")
if "loadManager" not in m:
    errors.append("main.go never calls loadManager (dashboard manager)")
if "/admin" not in m:
    errors.append("main.go missing /admin route")
if "dashboardHTML" not in src.get("dashboard.go", ""):
    errors.append("dashboard.go missing dashboardHTML")
if "func (dp *DynamicPool) serve(" not in src.get("pools.go", ""):
    errors.append("pools.go missing DynamicPool.serve")
if "adminAuth" not in src.get("admin.go", ""):
    errors.append("admin.go missing adminAuth")

# 7. start-tor.sh references only dash-compatible constructs
sh = ROOT / "start-tor.sh"
if sh.exists():
    shs = sh.read_text(encoding="utf-8")
    code_lines = [ln for ln in shs.splitlines() if not ln.strip().startswith("#")]
    code = "\n".join(code_lines)
    if "/dev/tcp" in code:
        errors.append("start-tor.sh EXECUTES /dev/tcp (bash-ism, dash-incompatible)")
    if "IsolateSOCKSAuth" not in shs:
        errors.append("start-tor.sh missing IsolateSOCKSAuth (per-connection isolation off)")

# 8. validModel gating in both handlers
if "validModel(base)" not in m or m.count("validModel(base)") < 2:
    errors.append("main.go: validModel gate not wired in both handlers")

# 9. auth hardening: internal header must be stripped before auth decisions
if 'Header.Del("X-Upstream-Key")' not in m:
    errors.append("main.go: authWrap must strip client-supplied X-Upstream-Key (auth bypass)")
byokCheck = m.find('byokCredentialKeys(provided)')
if byokCheck == -1:
    byokCheck = m.find('looksLikeUpstreamKey(provided)')
if byokCheck == -1:
    errors.append("main.go: authWrap missing the BYOK credential check")
elif m.find('Header.Del("X-Upstream-Key")') > byokCheck:
    errors.append("main.go: X-Upstream-Key strip must happen BEFORE the BYOK check")

# 10. Dockerfile.byok: nested-module trap — must build from INSIDE cmd/byok
if (ROOT.parent / "Dockerfile.byok").exists():
    df = (ROOT.parent / "Dockerfile.byok").read_text(encoding="utf-8")
    if "go build" in df and "./cmd/byok" in df:
        errors.append("Dockerfile.byok builds ./cmd/byok from root — nested module breaks the build")
    if "WORKDIR /mod" not in df:
        errors.append("Dockerfile.byok missing WORKDIR /mod (standalone-module build)")

# 11. dashboard esc covers single quotes (onclick JS-string breakout)
dash = src.get("dashboard.go", "")
if "&#39;" not in dash:
    errors.append("dashboard.go: esc() must escape single quotes (JS string breakout in onclick)")

# 12. BYOK ALWAYS-OPEN contract (user spec 2026-09-05): no default-deny.
# Routing precedence: upstream-shaped key -> raw forward; pool key -> pool;
# static clientKeys -> validated; everything else -> passthrough (upstream
# rejects keyless/unknown keys with its own 401/403).
if "BYOK ALWAYS-OPEN" not in m:
    errors.append("main.go: BYOK always-open passthrough missing (default-deny was removed by user spec)")
if "mgr.Find(provided)" not in m:
    errors.append("main.go: pool-key routing missing (mgr.Find)")

# 13. package-level var redeclarations across files (compile breaker)
import re as _re
decl = {}
for name, s in src.items():
    for mm in _re.finditer(r"^var (\w+) ", s, _re.M):
        v = mm.group(1)
        decl.setdefault(v, []).append(name)
for v, files in decl.items():
    if len(files) > 1:
        errors.append(f"package-level var {v!r} declared in multiple files: {files} (compile error: redeclared)")

# 13b. UNDEFINED-SYMBOL check (the Railway build-breaker class): every
# package-level identifier CALLED across Go files must be defined in the
# package. Raw-string (backtick) bodies are stripped first — dashboard.go
# embeds a full JS dashboard whose function names would false-positive.
# Catches 'undefined: resolveProvider' etc.
def _strip_raw_strings(s):
    out = []
    i = 0
    n = len(s)
    while i < n:
        if s[i] == "`":
            j = s.find("`", i + 1)
            if j == -1:
                break
            out.append(" ")
            i = j + 1
        else:
            out.append(s[i])
            i += 1
    return "".join(out)

gosrc = {name: _strip_raw_strings(s) for name, s in src.items()}
all_go = "\n".join(gosrc.values())
defined_syms = set()
for name, s in gosrc.items():
    for mm in _re.finditer(r"^func (\(\w+ \*?\w+\) )?(\w+)\(", s, _re.M):
        defined_syms.add(mm.group(2))
    for mm in _re.finditer(r"^var (\w+)", s, _re.M):
        defined_syms.add(mm.group(1))
    # grouped var blocks: var (\n\tname Type\n...)
    for g in _re.finditer(r"^var \((.*?)^\)", s, _re.M | _re.S):
        for mm in _re.finditer(r"^\t(\w+)\s+\*?\w", g.group(1), _re.M):
            defined_syms.add(mm.group(1))
    for mm in _re.finditer(r"^type (\w+)", s, _re.M):
        defined_syms.add(mm.group(1))
    for mm in _re.finditer(r"^const (\w+)", s, _re.M):
        defined_syms.add(mm.group(1))
    # locals (x := ...) and function params — they satisfy call references
    for mm in _re.finditer(r"\b(\w+) :=", s):
        defined_syms.add(mm.group(1))
    for fm in _re.finditer(r"^func (?:\([^)]*\) )?\w*\(([^)]*)\)", s, _re.M):
        for part in fm.group(1).split(","):
            part = part.strip()
            if part:
                defined_syms.add(part.split()[0].lstrip("*").lstrip("...").strip())
_go_keywords = {"if", "for", "switch", "case", "return", "break", "continue", "else", "range", "go", "defer", "func", "var", "type", "const", "map", "chan", "struct", "interface", "package", "import", "select", "next"}
_builtins = {"len", "cap", "make", "new", "append", "panic", "recover", "print", "println", "min", "max", "clear", "delete", "copy", "close", "byte", "int", "int64", "uint64", "string", "any", "bool", "float64", "error", "rune"}
_call_re = _re.compile(r"(?<![\w.])(\w+)\(")
called = set()
for name, s in gosrc.items():
    for mm in _call_re.finditer(s):
        w = mm.group(1)
        if w in _builtins or w in _go_keywords or w[0].isupper():
            continue
        called.add(w)
for special in ("byokProv", "tor", "pool", "mgr", "clientKeys", "upstreamKeys", "modelList", "safetyOff", "upstreamBase", "aiStudioBase"):
    if special in all_go:
        called.add(special)
undefined = called - defined_syms - _builtins - _go_keywords
if undefined:
    errors.append(f"symbols referenced but NOT defined anywhere in package: {sorted(undefined)} (compile error: undefined)")

# 14. every package-level var must be REFERENCED somewhere (dead decl = usually a duplicate)
all_src = "\n".join(src.values())
for v in decl:
    uses = len(_re.findall(r"\b" + _re.escape(v) + r"\b", all_src))
    if uses <= 1:
        errors.append(f"var {v!r} declared but never referenced (dead or duplicate)")

# 15. IMPORT check (4th Railway compile-breaker class): stdlib package
# qualifiers used in Go code must have a matching import in that file.
_std_pkgs = {
    "fmt", "io", "os", "time", "strings", "sync", "bytes", "bufio", "context",
    "errors", "strconv", "regexp", "encoding/json", "net/http", "net",
    "math/rand", "crypto/rand", "crypto/sha256", "crypto/subtle", "path/filepath",
    "encoding/hex", "log", "math",
}
_base = lambda p: p.split("/")[-1]
for name, s in gosrc.items():
    # imports actually present
    imp = set()
    mimp = _re.search(r"import \((.*?)\)", s, _re.S)
    if mimp:
        for line in mimp.group(1).splitlines():
            line = line.strip().strip('"').strip('_')
            if line and not line.startswith("//"):
                imp.add(line)
    imp.update(_re.findall(r'^import "([\w/.]+)"', s, _re.M))
    imp_base = {_base(i) for i in imp}
    # qualifiers used (Go code only — gosrc is raw-string-stripped)
    used = set(_re.findall(r"\b([a-z][a-z0-9]*)\.[A-Z]\w*", s))
    for q in used:
        if q in ("w", "r", "req", "res", "s", "p", "m", "b", "sc", "k", "v", "j", "x", "c", "e", "d", "t", "n", "i", "o", "g", "l", "u", "h", "f"):
            continue  # local variable pseudo-qualifiers
        # map qualifier -> plausible stdlib package
        if q == "json":
            need = "json"
        elif q == "http":
            need = "http"
        else:
            need = q
        if need not in imp_base:
            # only flag when a stdlib package of that base name exists in our list
            if any(_base(p) == need for p in _std_pkgs):
                errors.append(f"{name}: uses {q}.X but no matching import ({need})")

if errors:
    print("FAIL:")
    for e in errors:
        print("  -", e)
    sys.exit(1)

print(f"OK: {len(GO_FILES)} files balanced; static pool wired; manager + dashboard wired; "
      f"no removed-symbol refs; no Python-isms; tor + validModel + start-tor.sh verified")
