/* jh-my-heatmap.js 1.0.0 — My heat map (my-heatmap.html): Khalid's own picks (stocks, funds, crypto, any asset), GO-icon sized tiles packed
 * edge to edge, price + 1W / 1M / 1Q / 6M / 1Y change, strongest first by the period he picks, S&P 500 always pinned first (his standing rule).
 * Prices: the site's data proxy (/yf-ohlc warehouse first then Yahoo, /ohlc warehouse, /quotes live snapshot). Real data only, nothing made up.
 * The list is saved in this browser (localStorage jh_myheat) and, when signed in, to his account through the nav drawer's /userdata sync
 * (window.__jhUserSync, key "myheat"), so it follows him to every device and the Windows app. Share link ?s=SPY,QQQ carries a list anywhere. */
(function (root) {
  'use strict';
  var PROXY = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var KEY = 'jh_myheat', BKEY = 'jh_myheat_bars_v1', BARS_TTL = 60 * 60 * 1000;
  /* id, label, amount, unit, colour span (% at full colour) */
  var PERIODS = [['1w', '1W', 7, 'd', 8], ['1m', '1M', 1, 'm', 15], ['1q', '1Q', 3, 'm', 25], ['6m', '6M', 6, 'm', 40], ['1y', '1Y', 12, 'm', 60]];
  var PIN = { s: '^GSPC', n: 'S&P 500', m: 'index' };
  var CRYPTO = /^(BTC|ETH|SOL|XRP|BNB|DOGE|ADA|AVAX|LINK|DOT|LTC|BCH|TRX|TON|SHIB|XLM|ATOM|NEAR|UNI|AAVE|SUI|APT|ARB|OP|HBAR|ICP|FIL|ETC|XMR|PEPE|RNDR|RENDER|INJ|TAO|HYPE|ONDO|SEI|TIA|MKR|ALGO|VET|POL|MATIC|KAS|STX|IMX|GRT|LDO|JUP|WIF|BONK|FET|CRO|OKB|LEO|XTZ|EOS|SAND|MANA|AXS|FLOW|CHZ|EGLD|QNT|THETA|RUNE|ENA|PENDLE|PYTH|ZEC|DASH)$/;
  var STARTER = ['QQQ', 'DIA', 'IWM', 'NVDA', 'AAPL', 'MSFT', 'AMZN', 'GOOGL', 'META', 'AVGO', 'TSLA', 'JPM', 'XLK', 'XLF', 'XLE', 'XLV', 'GLD', 'SLV', 'TLT', 'HYG', 'EEM', 'BTCUSD', 'ETHUSD', 'SOLUSD'];
  var PACKS = [
    ['Mega caps', ['AAPL', 'MSFT', 'NVDA', 'AMZN', 'GOOGL', 'META', 'AVGO', 'TSLA', 'BRK.B', 'JPM', 'LLY', 'V', 'WMT', 'ORCL', 'NFLX']],
    ['Sector funds', ['XLK', 'XLC', 'XLY', 'XLF', 'XLV', 'XLI', 'XLE', 'XLB', 'XLU', 'XLRE', 'XLP', 'SMH']],
    ['Crypto', ['BTCUSD', 'ETHUSD', 'SOLUSD', 'XRPUSD', 'BNBUSD', 'DOGEUSD', 'ADAUSD', 'AVAXUSD', 'LINKUSD', 'LTCUSD']],
    ['Metals and commodities', ['GLD', 'SLV', 'PPLT', 'CPER', 'GDX', 'USO', 'UNG', 'DBA', 'URA']],
    ['World stock markets', ['EFA', 'EEM', 'VGK', 'EWJ', 'FXI', 'INDA', 'EWZ', 'EWG', 'EWU', 'EWY', 'EWT', 'EWW']],
    ['Bonds', ['SHY', 'IEF', 'TLT', 'TIP', 'AGG', 'LQD', 'HYG', 'EMB']]
  ];
  var NAMES = { '^GSPC': 'S&P 500', QQQ: 'Nasdaq 100 fund', DIA: 'Dow 30 fund', IWM: 'Russell 2000 fund', BTCUSD: 'Bitcoin', ETHUSD: 'Ethereum', SOLUSD: 'Solana', XRPUSD: 'XRP', BNBUSD: 'BNB', DOGEUSD: 'Dogecoin', ADAUSD: 'Cardano', AVAXUSD: 'Avalanche', LINKUSD: 'Chainlink', LTCUSD: 'Litecoin',
    GLD: 'Gold fund', SLV: 'Silver fund', TLT: '20+ year Treasuries', HYG: 'High yield bonds', EEM: 'Emerging markets', XLK: 'Technology', XLF: 'Financials', XLE: 'Energy', XLV: 'Health care', XLC: 'Communication', XLY: 'Consumer discretionary', XLI: 'Industrials', XLB: 'Materials', XLU: 'Utilities', XLRE: 'Real estate', XLP: 'Consumer staples', SMH: 'Semiconductors' };

  /* ---------------- pure helpers (tested in tests/my-heatmap.test.js) ---------------- */
  function cleanSym(s) {
    s = String(s == null ? '' : s).trim().toUpperCase().replace(/^(X:|C:|I:|CRYPTO:|NASDAQ:|NYSE:|AMEX:|ARCA:|BATS:)/, '').replace(/\s+/g, '');
    s = s.replace(/[^A-Z0-9.^=\-\/]/g, '');
    var m = s.match(/^([A-Z0-9]{2,10})[\/\-](USDT?|USD)$/); if (m) s = m[1] + 'USD';
    return s.slice(0, 20);
  }
  function isPin(s) { s = cleanSym(s); return s === '^GSPC' || s === 'SPX' || s === '^SPX' || s === 'S&P500'; }
  function isCrypto(it) { var s = cleanSym(it.s); if (/crypto/i.test(it.m || '')) return true; var m = s.match(/^([A-Z0-9]{2,10})USDT?$/); return !!(m && CRYPTO.test(m[1])); }
  function sources(it) {
    var s = cleanSym(it.s), out = [], yf = function (x) { return PROXY + '/yf-ohlc?symbol=' + encodeURIComponent(x) + '&range=2y&interval=1d'; },
      oh = function (x) { return PROXY + '/ohlc?ticker=' + encodeURIComponent(x) + '&span=day&mult=1&days=430'; };
    if (/[\^=]/.test(s) || /-USD$/.test(s)) return [yf(s)];
    if (isCrypto(it)) { var base = s.replace(/USDT?$/, ''); return [oh(base + 'USD'), yf(base + '-USD')]; }
    if (/^(fx|forex|currenc)/i.test(it.m || '') && /^[A-Z]{6}$/.test(s)) return [yf(s + '=X')];
    out.push(yf(/^[A-Z]+\.[A-Z]$/.test(s) ? s.replace('.', '-') : s));
    if (/^[A-Z0-9.\-]{1,12}$/.test(s)) out.push(oh(s));
    return out;
  }
  function liveable(it) { var s = cleanSym(it.s); return /^[A-Z]{1,5}(\.[A-Z])?$/.test(s) && !isCrypto(it) && !/^(fx|forex|index)/i.test(it.m || ''); }
  function dayOf(t) {
    if (t == null) return null;
    if (typeof t === 'string') { if (/^\d{4}-\d{2}-\d{2}/.test(t)) return t.slice(0, 10); t = Date.parse(t); if (!isFinite(t)) return null; return new Date(t).toISOString().slice(0, 10); }
    t = Number(t); if (!isFinite(t) || t <= 0) return null; if (t < 1e12) t *= 1000;
    return new Date(t).toISOString().slice(0, 10);
  }
  function toBars(j) {
    if (!j) return [];
    var rows = j.bars || j.ohlc || j.results || j.data || (Array.isArray(j) ? j : []), out = [];
    (Array.isArray(rows) ? rows : []).forEach(function (b) {
      var t, c;
      if (Array.isArray(b)) { t = b[0]; c = b.length >= 5 && b[4] != null ? b[4] : b[1]; }
      else { t = b.time != null ? b.time : (b.t != null ? b.t : b.date); c = b.close != null ? b.close : (b.c != null ? b.c : b.value); }
      var d = dayOf(t); c = Number(c); if (d && isFinite(c) && c > 0) out.push({ d: d, c: c });
    });
    if (!out.length && j.chart && j.chart.result && j.chart.result[0]) {
      var r = j.chart.result[0], q = ((r.indicators || {}).quote || [])[0] || {}, ts = r.timestamp || [];
      ts.forEach(function (tt, i) { var cc = Number(q.close && q.close[i]); if (isFinite(cc) && cc > 0) out.push({ d: dayOf(tt), c: cc }); });
    }
    out.sort(function (a, b) { return a.d < b.d ? -1 : a.d > b.d ? 1 : 0; });
    var dd = []; out.forEach(function (b) { if (dd.length && dd[dd.length - 1].d === b.d) dd[dd.length - 1] = b; else dd.push(b); });
    return dd;
  }
  function better(a, b) { /* newest last day wins, then the longer record */
    if (!a || !a.length) return b || []; if (!b || !b.length) return a;
    var la = a[a.length - 1].d, lb = b[b.length - 1].d;
    if (la !== lb) return la > lb ? a : b;
    return a[0].d <= b[0].d ? a : b;
  }
  function shift(d, n, unit) {
    var y = +d.slice(0, 4), m = +d.slice(5, 7) - 1, day = +d.slice(8, 10), t;
    if (unit === 'd') { t = new Date(Date.UTC(y, m, day - n)); }
    else { var last = new Date(Date.UTC(y, m - n + 1, 0)).getUTCDate(); t = new Date(Date.UTC(y, m - n, Math.min(day, last))); }
    return t.toISOString().slice(0, 10);
  }
  function closeOnOrBefore(bars, d) {
    var lo = 0, hi = bars.length - 1, at = -1;
    while (lo <= hi) { var mid = (lo + hi) >> 1; if (bars[mid].d <= d) { at = mid; lo = mid + 1; } else hi = mid - 1; }
    return at;
  }
  /* price + period changes. live = {p, d} from the quote snapshot (only used when it is on or after the last bar) */
  function calc(bars, live) {
    if (!bars || !bars.length) return null;
    var last = bars[bars.length - 1], price = last.c, asOf = last.d, prev = bars.length > 1 ? bars[bars.length - 2].c : null;
    if (live && isFinite(live.p) && live.p > 0 && live.d && live.d >= last.d) { price = live.p; if (live.d > last.d) { prev = last.c; } asOf = live.d; }
    var out = { price: price, asOf: asOf, day: prev ? (price / prev - 1) * 100 : null, ch: {} };
    PERIODS.forEach(function (p) {
      var target = shift(asOf, p[2], p[3]), i = closeOnOrBefore(bars, target);
      /* a record that starts after the target day can't give this period */
      out.ch[p[0]] = i < 0 ? null : (price / bars[i].c - 1) * 100;
    });
    return out;
  }
  function trim(bars, asOf) { var cut = shift(asOf || bars[bars.length - 1].d, 13, 'm'), i = closeOnOrBefore(bars, cut); return i > 0 ? bars.slice(i) : bars; }
  /* S&P 500 first, then strongest by the chosen period; blanks last */
  function order(items, data, sortBy) {
    var pin = null, rest = [];
    items.forEach(function (it) { if (isPin(it.s)) pin = it; else rest.push(it); });
    var v = function (it) { var x = data[cleanSym(it.s)]; return x && x.ch && x.ch[sortBy] != null && isFinite(x.ch[sortBy]) ? x.ch[sortBy] : null; };
    rest = rest.map(function (it, i) { return { it: it, v: v(it), i: i }; });
    rest.sort(function (a, b) { if (a.v == null && b.v == null) return a.i - b.i; if (a.v == null) return 1; if (b.v == null) return -1; return b.v - a.v || a.i - b.i; });
    return [pin || PIN].concat(rest.map(function (x) { return x.it; }));
  }
  function parseList(text) {
    var seen = {}, out = [];
    String(text || '').split(/[\s,;|]+/).forEach(function (t) { var s = cleanSym(t); if (!s || isPin(s) || seen[s]) return; seen[s] = 1; out.push({ s: s }); });
    return out;
  }
  function normState(st) {
    st = st && typeof st === 'object' ? st : {};
    var seen = {}, list = [];
    (Array.isArray(st.list) ? st.list : []).forEach(function (x) {
      var it = typeof x === 'string' ? { s: x } : x; if (!it || !it.s) return;
      var s = cleanSym(it.s); if (!s || isPin(s) || seen[s]) return; seen[s] = 1;
      list.push({ s: s, n: it.n ? String(it.n).slice(0, 80) : undefined, m: it.m ? String(it.m).slice(0, 20) : undefined });
    });
    var sort = PERIODS.some(function (p) { return p[0] === st.sort; }) ? st.sort : '1m';
    return { v: 1, list: list.slice(0, 400), sort: sort, ts: +st.ts || 0 };
  }
  function starter() { return normState({ list: STARTER, sort: '1m', ts: 0 }); }

  var API = { version: '1.0.0', PERIODS: PERIODS, PIN: PIN, PACKS: PACKS, STARTER: STARTER, cleanSym: cleanSym, isPin: isPin, isCrypto: isCrypto, sources: sources, liveable: liveable,
    toBars: toBars, better: better, shift: shift, calc: calc, order: order, parseList: parseList, normState: normState, starter: starter, trim: trim };
  root.JHMyHeat = API;
  if (typeof module !== 'undefined' && module.exports) module.exports = API;
  if (typeof document === 'undefined' || !document.getElementById || !document.getElementById('mh')) return;

  /* ---------------- page ---------------- */
  var $ = function (id) { return document.getElementById(id); };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (ch) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]; }); }
  function pct(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v); return (v > 0 ? '+' : v < 0 ? '−' : '') + (a >= 100 ? a.toFixed(0) : a.toFixed(1)) + '%'; }
  function money(v) { if (v == null || !isFinite(v)) return '—'; var a = Math.abs(v); return a >= 1e4 ? Math.round(v).toLocaleString('en-US') : a >= 100 ? v.toFixed(2) : a >= 1 ? v.toFixed(2) : a >= 0.01 ? v.toFixed(4) : v.toPrecision(3); }
  function cls(v) { return v == null || !isFinite(v) ? 'mut' : v > 0 ? 'up' : v < 0 ? 'dn' : ''; }
  function tint(v, span) {
    if (v == null || !isFinite(v)) return 'background:#0b0c0f';
    var a = Math.min(1, Math.abs(v) / span);
    return 'background:rgba(' + (v >= 0 ? '22,150,40,' : '200,20,50,') + (0.16 + 0.62 * a).toFixed(2) + ')';
  }

  var S = load(), data = {}, names = {}, live = {}, busy = 0, loaded = false, edit = false, INSTR = null, timer = null;
  function load() {
    var q = new URLSearchParams(location.search).get('s');
    var st = null; try { st = JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { }
    st = st ? normState(st) : starter();
    if (q) { var shared = parseList(q); if (shared.length) { st.shared = shared; } }
    return st;
  }
  function save(sync) {
    S.ts = Date.now();
    var out = { v: 1, list: S.list, sort: S.sort, ts: S.ts };
    try { localStorage.setItem(KEY, JSON.stringify(out)); } catch (e) { }
    if (sync !== false && root.__jhUserSync && typeof root.__jhUserSync.push === 'function') { try { root.__jhUserSync.push(); } catch (e) { } }
    syncNote();
  }
  function syncNote() {
    var on = root.__jhUserSync && root.__jhUserSync.signedIn && root.__jhUserSync.signedIn();
    $('mh-sync').textContent = on ? 'Saved to your account, so it shows on every device and the app.' : 'Saved in this browser. Sign in to carry it to every device, or use Share link.';
  }

  /* ---- bars ---- */
  var mem = {};
  function readCache() { try { return JSON.parse(localStorage.getItem(BKEY) || '{}') || {}; } catch (e) { return {}; } }
  function writeCache(sym, bars) {
    var c = readCache(); c[sym] = { t: Date.now(), b: bars.map(function (x) { return [x.d, x.c]; }) };
    var ks = Object.keys(c); if (ks.length > 450) { ks.sort(function (a, b) { return c[a].t - c[b].t; }); ks.slice(0, ks.length - 450).forEach(function (k) { delete c[k]; }); }
    try { localStorage.setItem(BKEY, JSON.stringify(c)); } catch (e) { try { localStorage.removeItem(BKEY); } catch (e2) { } }
  }
  function getJSON(u) { return fetch(u).then(function (r) { return r.ok ? r.json() : null; }).catch(function () { return null; }); }
  function bars(it, force) {
    var sym = cleanSym(it.s);
    if (!force && mem[sym]) return mem[sym];
    if (!force) { var c = readCache()[sym]; if (c && Date.now() - c.t < BARS_TTL && c.b && c.b.length) { var b0 = c.b.map(function (x) { return { d: x[0], c: x[1] }; }); mem[sym] = Promise.resolve(b0); return mem[sym]; } }
    mem[sym] = Promise.all(sources(it).map(function (u) { return getJSON(u).then(toBars); })).then(function (all) {
      var best = all.reduce(better, []);
      if (best.length) { best = trim(best); writeCache(sym, best); }
      return best;
    });
    return mem[sym];
  }
  function pool(items, n, fn) {
    var i = 0; function next() { if (i >= items.length) return Promise.resolve(); var it = items[i++]; return Promise.resolve(fn(it)).catch(function () { }).then(next); }
    var w = []; for (var k = 0; k < Math.min(n, items.length); k++) w.push(next()); return Promise.all(w);
  }
  function quotes() {
    var syms = all().filter(liveable).map(function (it) { return cleanSym(it.s); });
    var chunks = []; for (var i = 0; i < syms.length; i += 60) chunks.push(syms.slice(i, i + 60));
    return Promise.all(chunks.map(function (ch) {
      return getJSON(PROXY + '/quotes?tickers=' + encodeURIComponent(ch.join(','))).then(function (j) {
        var t = (j && j.tickers) || {};
        Object.keys(t).forEach(function (k) {
          var q = t[k] || {}, p = Number(q.price), ts = Number(q.lastTradeTs || q.updated || 0);
          if (ts > 1e15) ts = ts / 1e6; else if (ts > 1e12) ts = ts; else if (ts > 0) ts = ts * 1000;
          if (isFinite(p) && p > 0 && ts > 0) live[k] = { p: p, d: dayNY(ts) };
        });
      });
    }));
  }
  function dayNY(ms) { try { return new Date(ms).toLocaleDateString('en-CA', { timeZone: 'America/New_York' }); } catch (e) { return dayOf(ms); } }
  function all() { return [PIN].concat(S.shared || S.list); }
  function compute(it) { var sym = cleanSym(it.s); return bars(it).then(function (b) { data[sym] = b && b.length ? calc(b, live[sym]) : { err: 1 }; }); }
  function refresh(force) {
    if (force) { mem = {}; }
    busy++; status();
    var items = all();
    return quotes().catch(function () { }).then(function () {
      var done = 0;
      return pool(items, 6, function (it) { if (force) { var s = cleanSym(it.s); mem[s] = null; } return compute(it).then(function () { if (++done % 6 === 0) render(); }); });
    }).then(function () { busy--; loaded = true; S.updated = new Date(); render(); }, function () { busy--; loaded = true; render(); });
  }
  function relive() {
    if (document.hidden) return;
    quotes().then(function () { all().forEach(function (it) { var s = cleanSym(it.s); if (live[s] && mem[s]) mem[s].then(function (b) { if (b && b.length) data[s] = calc(b, live[s]); }); }); setTimeout(render, 50); });
  }

  /* ---- names (instrument directory) ---- */
  var instrP = null;
  function instruments() {
    if (instrP) return instrP;
    instrP = getJSON(PROXY + '/data/symdir/instruments.json.gz').then(function (d) {
      INSTR = ((d && d.rows) || []).map(function (r) { return { s: String(r[0] || ''), n: r[1] || '', x: r[2] || '', t: r[3] || '', m: r[4] || '', p: +r[5] || 0, U: String(r[0] || '').toUpperCase(), N: String(r[1] || '').toUpperCase() }; });
      var by = {}; INSTR.forEach(function (r) { if (!by[r.U] || r.p > by[r.U].p) by[r.U] = r; });
      INSTR.by = by; render(); return INSTR;
    });
    return instrP;
  }
  function nameOf(it) {
    var s = cleanSym(it.s);
    if (it.n) return it.n; if (NAMES[s]) return NAMES[s];
    var r = INSTR && INSTR.by && INSTR.by[s]; return r ? r.n : '';
  }
  function suggest(q) {
    q = String(q || '').trim().toUpperCase(); if (!q || !INSTR) return [];
    var bare = cleanSym(q), out = [];
    for (var i = 0; i < INSTR.length; i++) {
      var r = INSTR[i], sc = 0;
      if (r.U === bare) sc = 1000; else if (r.U.indexOf(bare) === 0) sc = 500 - (r.U.length - bare.length) * 3;
      else if (r.N.indexOf(q) === 0) sc = 300; else if (q.length >= 3 && r.N.indexOf(q) >= 0) sc = 150;
      if (!sc) continue; sc += r.p * 100; if (r.m === 'stocks') sc += 20; else if (r.m === 'otc') sc -= 60;
      out.push({ sc: sc, r: r });
    }
    out.sort(function (a, b) { return b.sc - a.sc; });
    return out.slice(0, 8).map(function (x) { return x.r; });
  }

  /* ---- render ---- */
  function status() {
    var sp = PERIODS.filter(function (p) { return p[0] === S.sort; })[0];
    var n = (S.shared || S.list).length, t = S.updated ? S.updated.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' }) : '';
    $('mh-status').textContent = (busy ? 'Reading prices… ' : '') + n + ' picks plus the S&P 500, strongest ' + sp[1] + ' change first' + (t ? ' · prices read ' + t : '');
  }
  function tile(it, rank) {
    var s = cleanSym(it.s), d = data[s], pin = isPin(s), sp = PERIODS.filter(function (p) { return p[0] === S.sort; })[0];
    var label = pin ? 'S&P 500' : s.replace(/USD$/, isCrypto(it) ? '' : 'USD');
    var nm = pin ? 'Index · always first' : nameOf(it);
    var v = d && d.ch ? d.ch[S.sort] : null;
    var cells = PERIODS.map(function (p) { var x = d && d.ch ? d.ch[p[0]] : null; return '<span class="' + (p[0] === S.sort ? 'on ' : '') + cls(x) + '"><em>' + p[1] + '</em>' + (d ? pct(x) : '…') + '</span>'; }).join('');
    var href = '/chart.html#s=' + encodeURIComponent(isCrypto(it) ? s : s) + '&tf=1d';
    return '<a class="mh-t' + (pin ? ' pin' : '') + '" data-s="' + esc(s) + '" data-v="' + (v == null ? '' : v.toFixed(3)) + '" href="' + esc(href) + '" style="' + tint(v, sp[4]) + '" title="' + esc((nm ? nm + ' · ' : '') + (d && d.asOf ? 'last ' + d.asOf : '')) + '">' +
      '<div class="mh-h"><b>' + esc(label) + '</b><i>' + (pin ? '★' : '#' + rank) + '</i></div>' +
      '<div class="mh-n">' + esc(nm || ' ') + '</div>' +
      '<div class="mh-p">' + (d && d.price ? money(d.price) : d && d.err ? '<span class="mut">no prices</span>' : '…') + (d && d.day != null ? ' <small class="' + cls(d.day) + '">' + pct(d.day) + '</small>' : '') + '</div>' +
      '<div class="mh-c">' + cells + '</div>' +
      (pin ? '' : '<button class="mh-x" data-x="' + esc(s) + '" title="Remove ' + esc(s) + '">×</button>') + '</a>';
  }
  function render() {
    var items = order(all(), data, S.sort);
    $('mh').innerHTML = items.map(function (it, i) { return tile(it, i); }).join('');
    $('mh').classList.toggle('editing', edit);
    $('mh-sort').innerHTML = PERIODS.map(function (p) { return '<button class="mh-chip' + (p[0] === S.sort ? ' on' : '') + '" data-sort="' + p[0] + '">' + p[1] + '</button>'; }).join('');
    $('mh-edit').classList.toggle('on', edit); $('mh-edit').textContent = edit ? 'Done' : 'Edit';
    $('mh-shared').style.display = S.shared ? '' : 'none';
    if (S.shared) $('mh-shared-n').textContent = S.shared.length;
    status();
    $('mh').setAttribute('data-mh-ready', loaded && !busy ? '1' : '0');
  }

  /* ---- actions ---- */
  function add(list) {
    var cur = S.shared || S.list, have = {}; cur.forEach(function (x) { have[cleanSym(x.s)] = 1; });
    var added = list.filter(function (x) { var s = cleanSym(x.s); if (!s || isPin(s) || have[s]) return false; have[s] = 1; return true; });
    if (!added.length) return 0;
    if (S.shared) { S.list = S.shared.concat(added); S.shared = null; } else S.list = cur.concat(added);
    save(); render(); pool(added, 6, compute).then(render);
    return added.length;
  }
  function remove(sym) {
    var base = S.shared || S.list; S.list = base.filter(function (x) { return cleanSym(x.s) !== sym; }); S.shared = null; save(); render();
  }
  function setSort(k) { S.sort = k; save(); render(); }
  function closeSug() { $('mh-sug').innerHTML = ''; $('mh-sug').style.display = 'none'; }
  function showSug() {
    var q = $('mh-q').value; if (!q.trim()) return closeSug();
    instruments().then(function () {
      var rows = suggest(q), raw = cleanSym(q);
      var html = rows.map(function (r, i) { return '<button data-add="' + esc(r.s) + '" data-n="' + esc(r.n) + '" data-m="' + esc(r.m) + '"' + (i === 0 ? ' class="hi"' : '') + '><b>' + esc(r.s) + '</b> ' + esc(r.n) + ' <i>' + esc(r.t || r.m) + '</i></button>'; }).join('');
      if (raw && !rows.some(function (r) { return r.U === raw; })) html += '<button data-add="' + esc(raw) + '"><b>' + esc(raw) + '</b> add as typed</button>';
      $('mh-sug').innerHTML = html; $('mh-sug').style.display = html ? 'block' : 'none';
    });
  }
  function share() {
    var u = location.origin + location.pathname + '?s=' + (S.shared || S.list).map(function (x) { return cleanSym(x.s); }).join(',');
    var done = function () { $('mh-msg').textContent = 'Share link copied. Open it on any device to see this list.'; };
    try { navigator.clipboard.writeText(u).then(done, function () { prompt('Copy this link', u); }); } catch (e) { prompt('Copy this link', u); }
  }
  function wire() {
    document.addEventListener('click', function (e) {
      var t = e.target.closest ? e.target : e.target.parentNode;
      var x = t.closest('[data-x]'); if (x) { e.preventDefault(); e.stopPropagation(); remove(x.getAttribute('data-x')); return; }
      var tl = t.closest('.mh-t'); if (tl && edit) { e.preventDefault(); return; }
      var so = t.closest('[data-sort]'); if (so) { setSort(so.getAttribute('data-sort')); return; }
      var ad = t.closest('[data-add]'); if (ad) { var n = add([{ s: ad.getAttribute('data-add'), n: ad.getAttribute('data-n') || undefined, m: ad.getAttribute('data-m') || undefined }]); $('mh-q').value = ''; closeSug(); $('mh-msg').textContent = n ? 'Added ' + ad.getAttribute('data-add') + '.' : 'Already on your map.'; return; }
      var pk = t.closest('[data-pack]'); if (pk) { var p = PACKS[+pk.getAttribute('data-pack')]; var k = add(p[1].map(function (s) { return { s: s }; })); $('mh-msg').textContent = k ? 'Added ' + k + ' from ' + p[0] + '.' : 'All of ' + p[0] + ' is already on your map.'; $('mh-packs').open = false; return; }
      if (!t.closest('#mh-add')) closeSug();
    });
    $('mh-q').addEventListener('input', showSug);
    $('mh-q').addEventListener('focus', function () { instruments(); });
    $('mh-add').addEventListener('submit', function (e) { e.preventDefault(); var h = $('mh-sug').querySelector('button.hi') || $('mh-sug').querySelector('button'); if (h) h.click(); else if ($('mh-q').value.trim()) { add(parseList($('mh-q').value)); $('mh-q').value = ''; } });
    $('mh-edit').addEventListener('click', function () { edit = !edit; render(); });
    $('mh-paste').addEventListener('click', function () { var t = prompt('Paste symbols, separated by spaces or commas (for example NVDA, GLD, BTCUSD)'); if (t) { var n = add(parseList(t)); $('mh-msg').textContent = 'Added ' + n + '.'; } });
    $('mh-reset').addEventListener('click', function () { if (confirm('Go back to the starter list? Your own picks on this map will be replaced.')) { var s = starter(); S.list = s.list; S.shared = null; save(); render(); refresh(); } });
    $('mh-share').addEventListener('click', share);
    $('mh-reload').addEventListener('click', function () { refresh(true); });
    $('mh-keep').addEventListener('click', function () { S.list = S.shared; S.shared = null; save(); render(); history.replaceState(null, '', location.pathname); });
    $('mh-mine').addEventListener('click', function () { S.shared = null; render(); history.replaceState(null, '', location.pathname); refresh(); });
    $('mh-packs-l').innerHTML = PACKS.map(function (p, i) { return '<button data-pack="' + i + '">' + esc(p[0]) + ' <i>' + p[1].length + '</i></button>'; }).join('');
    document.addEventListener('visibilitychange', function () { if (!document.hidden) relive(); });
    root.addEventListener('jh-usersync', function (e) {
      if (!e.detail || e.detail.key !== 'myheat') return;
      try { var st = normState(JSON.parse(localStorage.getItem(KEY) || 'null')); S.list = st.list; S.sort = st.sort; S.ts = st.ts; render(); refresh(); } catch (er) { }
    });
  }
  root.jhMyHeat = { state: function () { return { loaded: loaded, list: (S.shared || S.list).map(function (x) { return cleanSym(x.s); }), sort: S.sort, busy: busy, data: data, live: live }; }, add: function (s) { return add(parseList(s)); }, remove: function (s) { remove(cleanSym(s)); }, sort: setSort, refresh: refresh };
  wire(); render(); syncNote(); instruments();
  refresh();
  timer = setInterval(relive, 60000);
  setTimeout(syncNote, 3000);
})(typeof window !== 'undefined' ? window : globalThis);
