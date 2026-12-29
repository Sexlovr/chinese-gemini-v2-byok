package main

// dashboardHTML is the admin UI served at /admin. Single file, vanilla JS,
// no external assets (CSP-safe). Note: embedded JS deliberately avoids
// backticks and template literals because this is a Go raw string.
const dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>BYOK Gateway · Admin</title>
<style>
:root{--bg:#0b0e14;--card:#141925;--card2:#1a2130;--text:#e6e9f0;--dim:#8b93a7;--acc:#4f8cff;--ok:#34c77b;--warn:#f0a132;--bad:#e0564f;--line:#232b3d;}
*{box-sizing:border-box;margin:0;padding:0;}
body{background:var(--bg);color:var(--text);font:14px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;padding:24px;max-width:1080px;margin:0 auto;}
h1{font-size:20px;margin-bottom:4px;}
h2{font-size:15px;margin:24px 0 10px;color:var(--acc);}
.sub{color:var(--dim);font-size:12px;margin-bottom:20px;}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px;margin-bottom:14px;}
.stats{display:flex;flex-wrap:wrap;gap:10px;}
.stat{background:var(--card2);border:1px solid var(--line);border-radius:8px;padding:10px 14px;min-width:110px;}
.stat .n{font-size:20px;font-weight:600;}
.stat .l{color:var(--dim);font-size:11px;text-transform:uppercase;letter-spacing:.5px;}
form label{display:block;color:var(--dim);font-size:12px;margin:10px 0 4px;}
input[type=text],input[type=password],input[type=number]{width:100%;background:var(--bg);border:1px solid var(--line);color:var(--text);border-radius:6px;padding:8px 10px;font:inherit;}
textarea{width:100%;background:var(--bg);border:1px solid var(--line);color:var(--text);border-radius:6px;padding:8px 10px;font:12px/1.4 ui-monospace,Consolas,monospace;min-height:70px;resize:vertical;}
.row{display:flex;gap:12px;flex-wrap:wrap;}
.row>div{flex:1;min-width:180px;}
.chk{display:flex;align-items:center;gap:8px;margin:12px 0 0;color:var(--text);cursor:pointer;}
button{background:var(--acc);border:0;color:#fff;border-radius:6px;padding:9px 16px;font:inherit;font-weight:600;cursor:pointer;margin-top:14px;}
button.ghost{background:transparent;border:1px solid var(--line);color:var(--dim);}
button.danger{background:transparent;border:1px solid var(--bad);color:var(--bad);padding:5px 10px;margin:0;font-size:12px;}
button.small{padding:5px 10px;margin:0;font-size:12px;}
table{width:100%;border-collapse:collapse;margin-top:8px;}
th{text-align:left;color:var(--dim);font-size:11px;text-transform:uppercase;padding:6px 8px;border-bottom:1px solid var(--line);}
td{padding:8px;border-bottom:1px solid var(--line);font-size:13px;vertical-align:top;}
.badge{display:inline-block;padding:2px 8px;border-radius:10px;font-size:11px;font-weight:600;}
.badge.healthy{background:rgba(52,199,123,.15);color:var(--ok);}
.badge.cooling{background:rgba(240,161,50,.15);color:var(--warn);}
.badge.dead{background:rgba(224,86,79,.15);color:var(--bad);}
.key{font-family:ui-monospace,Consolas,monospace;font-size:12px;}
.msg{padding:8px 12px;border-radius:6px;margin-top:10px;font-size:13px;display:none;}
.msg.err{background:rgba(224,86,79,.15);color:var(--bad);}
.msg.ok{background:rgba(52,199,123,.15);color:var(--ok);}
#login{max-width:360px;margin:80px auto;}
.hidden{display:none;}
.bar{display:flex;justify-content:space-between;align-items:center;}
.mono{font-family:ui-monospace,Consolas,monospace;}
.errline{color:var(--dim);font-size:11px;}
.badge.inflight{background:rgba(79,140,255,.15);color:var(--acc);}
.errcell{color:var(--dim);font-size:11px;max-width:230px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
</style>
</head>
<body>
<div id="login" class="card">
  <h1>BYOK Gateway</h1>
  <div class="sub">admin login</div>
  <form id="loginForm">
    <label>password</label>
    <input type="password" id="loginPw" autocomplete="current-password">
    <button type="submit">Sign in</button>
    <div id="loginMsg" class="msg err"></div>
  </form>
</div>

<div id="app" class="hidden">
  <div class="bar">
    <div><h1>BYOK Gateway</h1><div class="sub">Vertex express-key pools · OpenAI + Gemini wire</div></div>
    <div><button class="ghost small" onclick="logout()">Sign out</button></div>
  </div>

  <div class="card"><div class="stats" id="stats"></div></div>

  <h2>Last Requests</h2>
  <div id="traces"></div>

  <h2>Routing &amp; Timeouts</h2>
  <div class="card">
    <form id="settingsForm">
      <label class="chk"><input type="checkbox" id="sTor" checked> route vertex through tor fronts</label>
      <label>tor front URLs — comma / newline list, each may carry ?key=SECRET</label>
      <textarea id="sTorFronts" class="mono" placeholder="https://front1.example?key=shh,https://front2.example"></textarea>
      <div class="row">
        <div><label>race copies per front (1-8)</label><input type="number" id="sCopies" min="1" max="8" value="3"></div>
        <div><label>upstream timeout, seconds (30-600)</label><input type="number" id="sTimeout" min="30" max="600" value="300"></div>
      </div>
      <button type="submit" id="saveSettingsBtn">Save settings</button>
      <button type="button" class="ghost" onclick="resetSettings()">Reload current</button>
      <span class="sub" style="margin-left:6px">applied live, no redeploy · AI Studio always dials direct · race = every front &times; copies, first 200 wins</span>
      <div id="settingsMsg" class="msg"></div>
    </form>
  </div>

  <h2>Key Pools</h2>
  <div id="pools"></div>

  <h2>Add / Update Pool</h2>
  <div class="card">
    <form id="poolForm">
      <input type="hidden" id="fId">
      <div class="row">
        <div><label>pool name</label><input type="text" id="fName" placeholder="main pool"></div>
        <div><label>client key (served to users)</label>
          <div class="row" style="gap:6px">
            <input type="text" id="fClientKey" class="mono" style="flex:1">
            <button type="button" class="ghost small" style="margin:0" onclick="genKey()">generate</button>
          </div>
        </div>
      </div>
      <label>upstream keys — comma list, or ai=k1,k2;vr=k3 (leave empty on edit to keep)</label>
      <textarea id="fKeys" class="mono" placeholder="ai=AQ.Ab8key1,AQ.Ab8key2;vr=AQ.Ab8key3"></textarea>
      <div class="row">
        <div><label>selection &amp; resilience</label>
          <label class="chk"><input type="checkbox" id="fRR" checked> round-robin</label>
          <label class="chk"><input type="checkbox" id="fRetry"> retry on error</label>
          <label class="chk"><input type="checkbox" id="fRace"> race mode (first 200 wins)</label>
        </div>
        <div>
          <div class="row">
            <div><label>max retries (1-10)</label><input type="number" id="fMax" min="1" max="10" value="3"></div>
            <div><label>race width (2-8)</label><input type="number" id="fWidth" min="2" max="8" value="3"></div>
            <div><label>quota cooldown (min)</label><input type="number" id="fCool" min="1" max="1440" value="15"></div>
          </div>
        </div>
      </div>
      <button type="submit" id="saveBtn">Save pool</button>
      <button type="button" class="ghost" onclick="resetForm()">Clear</button>
      <div id="poolMsg" class="msg"></div>
    </form>
  </div>

  <h2>Security</h2>
  <div class="card">
    <form id="pwForm">
      <div class="row">
        <div><label>current password</label><input type="password" id="pwCur"></div>
        <div><label>new password (min 8)</label><input type="password" id="pwNext"></div>
      </div>
      <button type="submit">Change password</button>
      <div id="pwMsg" class="msg"></div>
    </form>
  </div>

  <div class="sub" style="margin-top:18px">safety settings forced OFF on every upstream call · unknown models rejected · key labels vr:1234 / ai:5678 = vertex / ai-studio, last 4 chars · routing + timeout controls apply live and persist in DATA_DIR · login rate-limited 5/5min</div>
</div>

<script>
var editing = false;
var settingsDirty = false;

function el(id){ return document.getElementById(id); }
function showMsg(id, cls, txt){ var m = el(id); m.className = 'msg ' + cls; m.textContent = txt; m.style.display = 'block'; }
function hideMsg(id){ el(id).style.display = 'none'; }

function api(path, body, cb){
  fetch(path, body ? {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)} : {method:'GET'})
    .then(function(r){ return r.json().then(function(j){ return {s:r.status, j:j}; }); })
    .then(function(x){ cb(x); })
    .catch(function(e){ cb({s:0, j:{error:String(e)}}); });
}

function logout(){ api('/admin/api/logout', {}, function(){ showLogin(); }); }

function enter(){
  el('login').classList.add('hidden');
  el('app').classList.remove('hidden');
  load();
}

function anyInputFocused(){
  var a = document.activeElement;
  if (!a) return false;
  var t = a.tagName;
  return t === 'INPUT' || t === 'TEXTAREA' || t === 'SELECT';
}

function load(){
  api('/admin/api/state', null, function(x){
    if (x.s === 401) { showLogin(); return; }
    if (x.s !== 200) return;
    renderStats(x.j);
    renderTraces(x.j.lastRequests || []);
    renderSettings(x.j.settings);
    renderPools(x.j.pools || []);
  });
}

function showLogin(){
  // session gone: back to the login card WITHOUT a page reload (a reload
  // here used to wipe the password field mid-typing every 5s).
  var pw = el('loginPw').value;
  el('app').classList.add('hidden');
  el('login').classList.remove('hidden');
  el('loginPw').value = pw;
}

function stat(n, l){ return '<div class="stat"><div class="n">' + n + '</div><div class="l">' + l + '</div></div>'; }

function renderStats(s){
  var st = s.stats || {};
  var html = '';
  html += stat(st.pools, 'pools');
  html += stat(st.keys, 'upstream keys');
  html += stat(st.models, 'models');
  html += stat(st.requests, 'requests');
  html += stat(st.logins, 'logins ok');
  html += stat(st.loginRejects, 'login rejects');
  var up = st.uptimeSec || 0;
  html += stat(Math.floor(up/3600) + 'h ' + Math.floor((up%3600)/60) + 'm', 'uptime');
  if (s.tor){
    if (s.tor.frontCount) html += stat(s.tor.frontCount, 'tor racers');
    if (s.tor.enabled) html += stat(s.tor.exitIP || '...', 'tor exit');
  }
  el('stats').innerHTML = html;
}

function ago(ts){
  if (!ts) return '';
  var d = Date.parse(ts);
  if (isNaN(d)) return String(ts);
  var s = Math.max(0, Math.floor((Date.now() - d) / 1000));
  if (s < 60) return s + 's ago';
  if (s < 3600) return Math.floor(s / 60) + 'm ago';
  return Math.floor(s / 3600) + 'h ago';
}

function fmtDur(ms){
  if (typeof ms !== 'number' || isNaN(ms)) return '·';
  if (ms < 1000) return ms + 'ms';
  return (ms / 1000).toFixed(1) + 's';
}

function renderTraces(list){
  var host = el('traces');
  if (!list || !list.length){
    host.innerHTML = '<div class="card sub">no requests yet — every client request lands here: key label (vr:1234 / ai:5678), egress (direct / tor front), chunks delivered to the client, upstream status, duration and outcome (ok / hung / stalled / error).</div>';
    return;
  }
  var rows = '';
  for (var i = 0; i < list.length; i++){
    var t = list[i];
    var oc = t.outcome || '';
    var cls = oc === 'ok' ? 'healthy' : (oc === 'in-flight' ? 'inflight' : (oc === 'hung-no-first-byte' || oc === 'stalled-mid-stream' ? 'cooling' : (oc ? 'dead' : '')));
    var err = t.error ? String(t.error) : '';
    rows += '<tr>'
      + '<td class="key">#' + (t.id != null ? t.id : '') + '</td>'
      + '<td class="key">' + esc(ago(t.ts)) + '</td>'
      + '<td>' + esc(t.surface || '') + '</td>'
      + '<td class="key">' + esc(t.model || '') + '</td>'
      + '<td class="key">' + esc(t.key || '-') + '</td>'
      + '<td class="key">' + esc(t.via || '') + '</td>'
      + '<td class="key">' + (t.status ? t.status : '·') + '</td>'
      + '<td class="key">' + (t.chunks != null ? t.chunks : '·') + '</td>'
      + '<td class="key">' + esc(fmtDur(t.durationMs)) + '</td>'
      + '<td>' + (cls ? '<span class="badge ' + cls + '">' + esc(oc) + '</span>' : esc(oc)) + '</td>'
      + '<td class="errcell" title="' + esc(err) + '">' + esc(err) + '</td>'
      + '</tr>';
  }
  host.innerHTML = '<div class="card"><table>'
    + '<tr><th>#</th><th>when</th><th>surface</th><th>model</th><th>key</th><th>via</th><th>upstream</th><th>chunks</th><th>dur</th><th>outcome</th><th>error</th></tr>'
    + rows + '</table></div>';
}

function renderSettings(s){
  if (!s || settingsDirty || anyInputFocused()) return;
  el('sTor').checked = !!s.torEnabled;
  el('sTorFronts').value = (s.torFronts || '').replace(/\n/g, ', ');
  el('sCopies').value = s.torCopies || 3;
  el('sTimeout').value = s.timeoutSec || 300;
}

function resetSettings(){
  settingsDirty = false;
  api('/admin/api/state', null, function(x){ if (x.s === 200) renderSettings(x.j.settings); });
}

function esc(s){ return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;'); }
function q(s){ return "'" + esc(s) + "'"; }

function renderPools(pools){
  var host = el('pools');
  if (!pools.length){ host.innerHTML = '<div class="card sub">no pools yet — create one below, then clients call /v1/chat/completions using the pool key as their API key.</div>'; return; }
  var html = '';
  for (var i = 0; i < pools.length; i++){
    var p = pools[i];
    var keys = '';
    for (var k = 0; k < (p.keys || []).length; k++){
      var kk = p.keys[k];
      keys += '<tr><td class="key">' + kk.key + '</td><td><span class="badge ' + kk.state + '">' + kk.state + '</span></td>'
        + '<td>' + kk.quotaHits + '</td><td>' + kk.failures + '</td>'
        + '<td class="errline">' + esc(kk.lastError || '') + '</td></tr>';
    }
    var modes = [];
    if (p.raceMode) modes.push('race x' + p.raceWidth); else modes.push(p.roundRobin ? 'round-robin' : 'random');
    if (p.retryOnError) modes.push('retry ' + p.maxRetries + 'x');
    modes.push('cooldown ' + p.cooldownMinutes + 'm');
    html += '<div class="card">'
      + '<div class="bar"><div><b>' + esc(p.name) + '</b> <span class="sub">' + p.healthy + '/' + p.keyCount + ' healthy · ' + modes.join(' · ') + '</span></div>'
      + '<div><button class="ghost small" onclick="editPool(' + i + ')">edit</button> '
      + '<button class="ghost small" onclick="resetPool(' + q(p.id) + ')">reset</button> '
      + '<button class="danger" onclick="delPool(' + q(p.id) + ')">delete</button></div></div>'
      + '<div class="sub mono">client key: ' + esc(p.clientKey) + ' <button class="ghost small" onclick="copyKey(' + q(p.clientKey) + ')">copy</button></div>'
      + '<table><tr><th>key</th><th>state</th><th>quota hits</th><th>failures</th><th>last error</th></tr>' + keys + '</table>'
      + '</div>';
  }
  host.innerHTML = html;
  window._pools = pools;
}

function copyKey(k){ if (navigator.clipboard) navigator.clipboard.writeText(k); }

function genKey(){
  var cs = 'abcdefghjkmnpqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ23456789';
  var out = 'sk-byok-';
  var arr = new Uint8Array(24);
  crypto.getRandomValues(arr);
  for (var i = 0; i < 24; i++) out += cs[arr[i] % cs.length];
  el('fClientKey').value = out;
}

function resetForm(){
  editing = false;
  el('poolForm').reset();
  el('fId').value = '';
  el('fRR').checked = true;
  el('saveBtn').textContent = 'Save pool';
  hideMsg('poolMsg');
}

function editPool(i){
  var p = window._pools[i];
  if (!p) return;
  editing = true;
  el('fId').value = p.id;
  el('fName').value = p.name;
  el('fClientKey').value = p.clientKey;
  el('fKeys').value = '';
  el('fRR').checked = p.roundRobin;
  el('fRetry').checked = p.retryOnError;
  el('fMax').value = p.maxRetries;
  el('fRace').checked = p.raceMode;
  el('fWidth').value = p.raceWidth;
  el('fCool').value = p.cooldownMinutes;
  el('saveBtn').textContent = 'Update pool';
  window.scrollTo(0, document.body.scrollHeight);
}

var settingsFields = ['sTor', 'sTorFronts', 'sCopies', 'sTimeout'];
for (var fi = 0; fi < settingsFields.length; fi++){
  el(settingsFields[fi]).addEventListener('input', function(){ settingsDirty = true; });
  el(settingsFields[fi]).addEventListener('change', function(){ settingsDirty = true; });
}

el('settingsForm').addEventListener('submit', function(ev){
  ev.preventDefault();
  hideMsg('settingsMsg');
  var body = {
    torEnabled: el('sTor').checked,
    torFronts: el('sTorFronts').value,
    torCopies: parseInt(el('sCopies').value || '3', 10),
    timeoutSec: parseInt(el('sTimeout').value || '300', 10)
  };
  api('/admin/api/settings', body, function(x){
    if (x.s === 200){ settingsDirty = false; showMsg('settingsMsg', 'ok', 'settings applied live'); load(); }
    else { showMsg('settingsMsg', 'err', (x.j && x.j.error) || 'save failed'); }
  });
});

el('poolForm').addEventListener('submit', function(ev){
  ev.preventDefault();
  hideMsg('poolMsg');
  var body = {
    id: el('fId').value,
    name: el('fName').value,
    clientKey: el('fClientKey').value,
    upstreamKeys: el('fKeys').value,
    roundRobin: el('fRR').checked,
    retryOnError: el('fRetry').checked,
    maxRetries: parseInt(el('fMax').value || '3', 10),
    raceMode: el('fRace').checked,
    raceWidth: parseInt(el('fWidth').value || '3', 10),
    cooldownMinutes: parseInt(el('fCool').value || '15', 10)
  };
  api('/admin/api/pool', body, function(x){
    if (x.s === 200){ showMsg('poolMsg', 'ok', 'saved'); resetForm(); load(); }
    else { showMsg('poolMsg', 'err', x.j.error || 'save failed'); }
  });
});

function delPool(id){
  if (!confirm('delete this pool?')) return;
  api('/admin/api/pool/delete', {id: id}, function(){ load(); });
}
function resetPool(id){
  api('/admin/api/pool/reset', {id: id}, function(){ load(); });
}

el('pwForm').addEventListener('submit', function(ev){
  ev.preventDefault();
  hideMsg('pwMsg');
  api('/admin/api/password', {current: el('pwCur').value, next: el('pwNext').value}, function(x){
    if (x.s === 200){ showMsg('pwMsg','ok','password changed'); el('pwCur').value=''; el('pwNext').value=''; }
    else { showMsg('pwMsg','err', x.j.error || 'failed'); }
  });
});

// Auto-refresh ONLY after login, and ONLY when nothing is focused — a
// re-render while the user is typing (login pw, pool form) used to wipe
// their input every 5 seconds.
var refreshTimer = null;
function startRefresh(){
  if (refreshTimer) return;
  refreshTimer = setInterval(function(){
    if (editing || anyInputFocused()) return;
    load();
  }, 5000);
}

api('/admin/api/state', null, function(x){ if (x.s === 200) { enter(); startRefresh(); } });
el('loginForm').addEventListener('submit', function(ev){
  ev.preventDefault();
  hideMsg('loginMsg');
  api('/admin/api/login', {password: el('loginPw').value}, function(x){
    if (x.s === 200) { enter(); startRefresh(); } else { showMsg('loginMsg', 'err', x.j.error || 'login failed'); }
  });
});
</script>
</body>
</html>`
