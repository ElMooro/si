/* jh-trade-journal.js 1.0.0 jh-reskin-skip - trade-journal.html, his own trading journal.
   Khalid, 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal".
   Arithmetic: jh-trade-core.js. Trades: /owner-api/trades (justhodl-trade-journal), private to his account. Prices: /yf-ohlc.
   What JustHodl said: data/risk-on-off/history.json, data/signal-grades/t/<00-63>.json, and a snapshot kept with each new trade.
   A broker's file is read here in the browser. Only its buys and sales are sent, to his own journal. */
(function () {
  'use strict';
  var C = window.JHTradeCore, $ = function (id) { return document.getElementById(id); };
  var UP = '#1fa971', DN = '#e76624', GREY = '#566072', INK = '#e8ebf1', BLUE = '#7c9cff', GOLD = '#f5c542';
  var API = 'https://api.justhodl.ai/owner-api/trades', PX = 'https://justhodl-data-proxy.raafouis.workers.dev';
  var MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'], DOW = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'], DAY = 864e5;
  var S = { doc: null, Z: [], V: [], px: {}, gone: {}, spy: null, risk: null, sig: {}, curve: 'profit', per: 'month', sort: 'new', cut: 'symbol', yearv: 'net', cal: null, f: { p: 'all', sym: '', side: '', st: '', tag: '', rate: '', acc: '' }, file: null, undo: null };

  /* ---------- words and numbers ---------- */
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return typeof v === 'number' && isFinite(v); }
  function num(v, n) { return !ok(v) ? '–' : (v < 0 && Math.abs(v) >= 0.5 * Math.pow(10, -n) ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: n, maximumFractionDigits: n }); }
  function pc(v, n) { n = n == null ? 1 : n; return !ok(v) ? '–' : (v >= 0.5 * Math.pow(10, -n) ? '+' : '') + num(v, n) + '%'; }
  function usd(v, sign, n) { if (!ok(v)) return '–'; var a = Math.abs(v), k = n != null ? n : a >= 1000 || Math.abs(a - Math.round(a)) < 0.005 ? 0 : 2, z = a < 0.5 * Math.pow(10, -k); return (v < 0 && !z ? '−' : sign && !z ? '+' : '') + '$' + num(a, k); }
  function short(v) { var a = Math.abs(v), t = a >= 1e6 ? num(a / 1e6, 1) + 'M' : a >= 1e4 ? num(a / 1e3, 0) + 'K' : a >= 1e3 ? num(a / 1e3, 1) + 'K' : num(a, 0); return (v < 0 ? '−' : v > 0 ? '+' : '') + '$' + t; }
  function price(v) { return !ok(v) ? '–' : '$' + (v >= 1 ? num(v, 2) : v >= 0.01 ? num(v, 4) : String(+v.toPrecision(4))); }
  function qty(v) { return !ok(v) ? '–' : v.toLocaleString('en-US', { maximumFractionDigits: 6 }); }
  function day(d, y) { return d ? MON[+d.slice(5, 7) - 1] + ' ' + (+d.slice(8, 10)) + (y === false ? '' : ', ' + d.slice(0, 4)) : '–'; }
  function held(n) { return n == null ? '–' : n === 0 ? 'same day' : n === 1 ? '1 day' : n < 90 ? num(n, 0) + ' days' : n < 700 ? num(n / 30.44, 0) + ' months' : num(n / 365.25, 1) + ' years'; }
  function many(n, one, more) { return num(n, 0) + ' ' + (n === 1 ? one : more || one + 's'); }
  function cls(v) { return !ok(v) || Math.abs(v) < 0.005 ? '' : v > 0 ? 'on1' : 'off1'; }
  function tint(v) { return !ok(v) || Math.abs(v) < 0.005 ? GREY : v > 0 ? UP : DN; }
  function arrow(v) { return !ok(v) || Math.abs(v) < 0.005 ? '' : v > 0 ? '▲ ' : '▼ '; }
  function today() { var d = new Date(); return d.getFullYear() + '-' + ('0' + (d.getMonth() + 1)).slice(-2) + '-' + ('0' + d.getDate()).slice(-2); }
  function near(e, s) { return e && e.target && e.target.closest ? e.target.closest(s) : null; }

  /* ---------- drawing ---------- */
  function box(id, h) { var s = typeof id === 'string' ? $(id) : id, W = Math.max(280, s.clientWidth || (s.parentNode && s.parentNode.clientWidth) || 900); s.setAttribute('viewBox', '0 0 ' + W + ' ' + h); s.style.height = h + 'px'; return [s, W, h]; }
  function ticks(lo, hi, n) { var raw = (hi - lo) / n || 1, e = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), k = raw / e, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * e, o = []; for (var v = Math.ceil(lo / st - 1e-9) * st; v <= hi + st * 1e-6; v += st) o.push(Math.abs(v) < st * 1e-6 ? 0 : v); return o; }
  function f1(x) { return x.toFixed(1); }
  function rect(x, y, w, h, c, more) { return '<rect x="' + f1(x) + '" y="' + f1(y) + '" width="' + f1(Math.max(0.6, w)) + '" height="' + f1(Math.max(0.6, h)) + '" fill="' + c + '"' + (more || '') + '/>'; }
  function txt(x, y, s, more) { return '<text x="' + f1(x) + '" y="' + f1(y) + '"' + (more || '') + '>' + esc(s) + '</text>'; }
  function hl(y, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(a) + '" x2="' + f1(b) + '" y1="' + f1(y) + '" y2="' + f1(y) + '"/>'; }
  function vl(x, a, b, c) { return '<line class="' + (c || 'g') + '" x1="' + f1(x) + '" x2="' + f1(x) + '" y1="' + f1(a) + '" y2="' + f1(b) + '"/>'; }
  function tipA(s) { return ' data-tip="' + esc(s) + '"'; }
  function dot(x, y, r, c, more) { return '<circle cx="' + f1(x) + '" cy="' + f1(y) + '" r="' + r + '" fill="' + c + '" stroke="#000" stroke-width="1"' + (more || '') + '/>'; }
  function none(id, s, h) { var b = box(id, h || 120); b[0].onpointermove = null; b[0].innerHTML = txt(b[1] / 2, (h || 120) / 2 + 4, s, ' text-anchor="middle"'); }
  function pad(lo, hi) { if (lo === hi) { lo -= 1; hi += 1; } var p = (hi - lo) * 0.08; return [lo - p, hi + p]; }
  function low(a) { return Math.min.apply(null, a); }
  function high(a) { return Math.max.apply(null, a); }
  function chips(id, list, cur, cb) { var el = $(id); el.innerHTML = list.map(function (x) { return '<button type="button" class="tj-chip' + (x[0] === cur ? ' on' : '') + '" aria-pressed="' + (x[0] === cur) + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join(''); el.onclick = function (e) { var t = near(e, '[data-k]'); if (t) cb(t.getAttribute('data-k')); }; }
  function key(c, s, line) { return '<span class="tj-key"><i' + (line ? ' class="ln"' : '') + ' style="background:' + c + '"></i>' + s + '</span>'; }
  function xDates(D, X, y, W) {
    var n = Math.max(2, Math.floor(W / 110)), o = '', last = '', close = C.days(D[0], D[D.length - 1]) < 75;
    for (var i = 0; i < n; i++) { var d = D[Math.round(i * (D.length - 1) / (n - 1))], s = close ? day(d, false) : MON[+d.slice(5, 7) - 1] + ' ’' + d.slice(2, 4); if (s === last) continue; last = s; o += txt(X(d), y, s, ' text-anchor="' + (i ? i === n - 1 ? 'end' : 'middle' : 'start') + '"'); }
    return o;
  }

  /* ---------- the journal: read and save ---------- */
  function say(s, bad) { var m = $('tj-msg'); m.hidden = !s; m.className = 'tj-msg' + (bad ? ' bad' : ''); m.innerHTML = s || ''; }
  function read() {
    var P = window.JustHodlPrivateArtifacts, signed = P && P.ready ? P.ready().catch(function () { }) : Promise.resolve();
    return signed.then(function () { return fetch(API, { cache: 'no-store' }); }).then(function (r) {
      if (r.status === 401 || r.status === 403) { var e = new Error('sign'); e.sign = 1; throw e; }
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return r.json();
    }).then(function (j) {
      if (!j || !j.trades || !Array.isArray(j.trades.trades)) throw new Error('an answer without a journal');
      S.doc = j.trades; S.test = j.test === true; return S.doc;
    });
  }
  /* one change, in parts the server takes; a journal changed on another screen is read again and the same change goes on top */
  function save(ch) {
    if (S.test) return Promise.reject(new Error('This is the test copy: nothing is saved.'));
    var parts = [], cur = [], size = 0;
    (ch.put || []).forEach(function (t) { var n = JSON.stringify(t).length; if (cur.length && (size + n > 500000 || cur.length >= 300)) { parts.push(cur); cur = []; size = 0; } cur.push(t); size += n; });
    parts.push(cur);
    var send = function (put, first, tries) {
      var a = { base: S.doc.version || 0, put: put, drop: first ? ch.drop || [] : [] };
      if (first && ch.days) a.days = ch.days;
      if (first && ch.prefs) a.prefs = ch.prefs;
      var again = function () { return new Promise(function (d) { setTimeout(d, 1500); }).then(function () { return send(put, first, tries + 1); }); };
      return fetch(API + '/update', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ apply: a }) }).then(function (r) {
        return r.json().catch(function () { return {}; }).then(function (j) {
          if (r.status === 409 && tries < 3) return read().then(function () { return send(put, first, tries + 1); });
          if (r.status === 429 && tries < 3) return again();
          if (!r.ok || !j.trades) throw new Error(j.err || (r.status === 401 || r.status === 403 ? 'You are signed out. Sign in again, then press save once more.' : 'The journal did not answer (' + r.status + '). Open this page again to see what was saved.'));
          S.doc = j.trades; return S.doc;
        });
      });
    };
    return parts.reduce(function (p, put, i) { return p.then(function () { return send(put, i === 0, 0); }); }, Promise.resolve()).then(function () { build(); show(); prices(); });
  }
  var FIELDS = ['id', 'ticker', 'kind', 'direction', 'source', 'account', 'stop', 'target', 'thesis', 'lesson', 'setup', 'tags', 'mistakes', 'signals_used', 'rating', 'exit_reason', 'said'];
  function fresh(t) { var o = {}; FIELDS.forEach(function (k) { if (t[k] !== undefined && t[k] !== null) o[k] = t[k]; }); o.fills = C.legs(t); return o; }

  /* ---------- prices and what JustHodl said ---------- */
  function yahoo(t) { return t.kind === 'coin' ? t.ticker + '-USD' : t.ticker.replace(/\./g, '-'); }
  function json(u) { return fetch(u).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }); }
  function getPx(k) {
    if (S.px[k]) return Promise.resolve(S.px[k]);
    if (S.gone[k] === true) return Promise.resolve(null);
    if (S.gone[k]) return S.gone[k];
    function ask() { return json(PX + '/yf-ohlc?symbol=' + encodeURIComponent(k) + '&range=max&interval=1d').then(function (j) { var b = C.bars(j); if (b.length < 2) throw new Error('no prices'); S.px[k] = b; return b; }); }
    return S.gone[k] = ask().catch(function () { return new Promise(function (go) { setTimeout(go, 1500); }).then(ask); }).catch(function () { S.gone[k] = true; return null; });
  }
  function late() { return document.documentElement.getAttribute('data-tj-priced') ? 'could not be read just now. Open the page again in a minute.' : 'are being read.'; }
  function pool(list, n, f) { var i = 0, a = []; function one() { if (i >= list.length) return Promise.resolve(); var x = list[i++]; return f(x).then(one, one); } for (var k = 0; k < n; k++) a.push(one()); return Promise.all(a); }
  function prices() {
    var want = {}, done = 0, t;
    S.Z.forEach(function (z) { if (!S.px[z.key] && S.gone[z.key] !== true) want[z.key] = (want[z.key] || 0) + 1; });
    var L = Object.keys(want).sort(function (a, b) { return want[b] - want[a]; });
    if (!S.Z.length) return Promise.resolve();
    document.documentElement.removeAttribute('data-tj-priced');
    var soon = function () { clearTimeout(t); t = setTimeout(function () { build(); show(); }, 250); };
    return Promise.all([
      S.spy ? null : getPx('SPY').then(function (b) { S.spy = b; soon(); }),
      S.risk ? null : json('/data/risk-on-off/history.json').then(function (h) { S.risk = { d: h.d, on: h.on }; }).catch(function () { S.risk = { d: [], on: [] }; }),
      signals()
    ]).then(function () {
      return pool(L, 4, function (k) { return getPx(k).then(function () { done++; status('Reading prices: ' + done + ' of ' + L.length); if (done % 8 === 0) soon(); }); });
    }).then(function () { clearTimeout(t); document.documentElement.setAttribute('data-tj-priced', '1'); build(); show(); });
  }
  function signals() {
    var n = {}; S.Z.forEach(function (z) { var s = C.shard(name(z)); if (!S.sig[s]) n[s] = 1; });
    return pool(Object.keys(n), 6, function (s) { return json('/data/signal-grades/t/' + s + '.json').then(function (d) { S.sig[s] = d; }).catch(function () { S.sig[s] = { t: {}, types: [], bad: 1 }; }); });
  }
  /* the name a call is filed under: BRK.B for shares, BTC-USD for coins */
  function name(z) { return z.t.kind === 'coin' ? z.t.ticker + '-USD' : z.t.ticker.replace(/-([A-Z])$/, '.$1'); }
  function riskOn(d) {
    var R = S.risk; if (!R || !R.d.length || d < R.d[0]) return null;
    var a = 0, b = R.d.length - 1, k = 0; while (a <= b) { var m = (a + b) >> 1; if (R.d[m] <= d) { k = m; a = m + 1; } else b = m - 1; }
    return C.days(R.d[k], d) > 7 ? null : R.on[k] ? 1 : 0;
  }
  var NAMES = { smart_money: 'Smart money', smart_money_footprint: 'Smart money footprints', insider_cluster: 'Insider buying', eps_velocity: 'Estimate revisions', momentum_leaders: 'Momentum leaders', deep_value: 'Deep value', compound_signal: 'Combined signal', ml_predictions: 'Model predictions', industry_cycle: 'Industry cycle', pead: 'After-earnings drift', earnings_pead: 'After-earnings drift', pead_signals: 'After-earnings drift', dist_composite: 'Distribution composite', accum_composite: 'Accumulation composite', etf_stealth_accum: 'ETF stealth accumulation', ml_risk: 'Machine learning risk', insider_clusters: 'Insider buying', defcon: 'Crisis level' };
  var OWN = Object.prototype.hasOwnProperty, WORDS = { etf: 'ETF', etfs: 'ETFs', eps: 'EPS', dxy: 'dollar index', adx: 'ADX', atr: 'ATR', gex: 'gamma', dvol: 'volatility', pead: 'after-earnings drift', iv: 'implied volatility', rv: 'realized volatility', vix: 'VIX', vix9d: '9-day VIX', ipo: 'IPO', reit: 'REIT', nav: 'NAV', ai: 'AI', sec: 'SEC', '13f': '13F', cot: 'futures positioning', cftc: 'CFTC', finra: 'FINRA', ftd: 'failed deliveries', eva: 'EVA', gf: 'GF', btc: 'Bitcoin', mvrv: 'MVRV', spx: 'S&P 500', ndx: 'Nasdaq 100', ma: 'moving average', ma200: '200-day average', ps: 'price to sales', yc: 'yield curve', lce: 'loans', obfr: 'overnight rate', sofr: 'SOFR', iorb: 'Fed rate', dfii10: '10-year real yield', arb: 'arbitrage', recon: 'rebalancing', ark: 'ARK', edgar: 'SEC filings', jh: 'JustHodl', hp: 'high probability', ir: 'rotation', rrg: 'graph', khalid: 'Khalid', finviz: 'Finviz', benzinga: 'Benzinga', finnhub: 'Finnhub', polygon: 'Polygon', stocktwits: 'Stocktwits', russell: 'Russell', beneish: 'Beneish', spy: 'SPY', gld: 'GLD', eem: 'EEM', vxx: 'VXX', eur: 'EUR', jpy: 'JPY', corr: 'correlation', diff: 'difference', vol: 'volatility', inst: 'institutional', prob: 'probability', intel: 'intelligence' };
  /* paper books, tests, sizes and his own lists are no call on a name */
  var NOT = /^inv:|shadow|trade-journal|user-watchlist|paper-book|simulated|trade-tickets|backtest|validation|calibrat|meta-labeler|sizing|risk-sizer|fabric|tradingview|census|liquidity-(capacity|profile)|secretary|factor-decomposition|playbook-rules/;
  function plain(s) {
    s = String(s || ''); if (OWN.call(NAMES, s)) return NAMES[s]; s = s.replace(/^(justhodl|eng)[-_:]/, '').replace(/[.-]?(plain|decisive-call|names|summary|latest)$/, '').replace(/^nobrainer_[A-Z]+$/, 'theme funds to buy').replace(/^momentum_[a-z]{3}$/, 'momentum');
    var k = s.replace(/-/g, '_'); if (OWN.call(NAMES, k)) return NAMES[k]; s = s.split(/[_:.-]+/).filter(Boolean).map(function (w) { return OWN.call(WORDS, w.toLowerCase()) ? WORDS[w.toLowerCase()] : w; }).join(' '); return s.charAt(0).toUpperCase() + s.slice(1);
  }
  /* calls of the week before he bought, the day itself included: one line an engine, its newest */
  function called(z) {
    var d = S.sig[C.shard(name(z))], L = d && d.t && d.t[name(z)], o = [], had = {};
    (L || []).forEach(function (r) { var g = C.days(r[0], z.x.from); if (g < 0 || g > 7 || NOT.test(d.types[r[1]])) return; var e = plain(d.types[r[1]]); if (had[e]) return; had[e] = 1; o.push({ d: r[0], e: e, s: r[2], w: r[3], r: r[4], x: r[5] }); });
    return o;
  }

  /* ---------- everything worked out again after a change ---------- */
  function build() {
    S.Z = S.doc.trades.map(function (t) {
      var z = { t: t, x: C.derive(t), key: yahoo(t) }, B = S.px[z.key];
      z.b = C.beside(t, z.x, B, S.spy);
      /* prices that disagree with what he paid on most days belong to something else with the same letters */
      if (B && z.b.odd.length * 2 > z.x.legs.length) { z.other = true; z.b = C.beside(t, z.x, null, S.spy); }
      z.risk = riskOn(z.x.from); z.calls = called(z);
      var u = z.calls.filter(function (c) { return c.s > 0; }).length, n = z.calls.length - u;
      z.said = z.calls.length ? (u > n ? 1 : n > u ? -1 : 0) : null;
      return z;
    });
    pick();
  }
  function account(t) { return t.account || 'Typed by hand'; }
  function pick() {
    var f = S.f, now = today(), from = f.p === 'all' ? '' : f.p === 'year' ? now.slice(0, 4) + '-01-01' : C.iso(C.ms(now) - (+f.p) * DAY);
    S.V = S.Z.filter(function (z) {
      var t = z.t, d = z.x.to || now;
      return d >= from && (!f.sym || t.ticker === f.sym) && (!f.side || (z.x.long ? 'LONG' : 'SHORT') === f.side) && (!f.st || (f.st === 'open') === !z.x.closed) && (!f.tag || t.setup === f.tag || (t.tags || []).indexOf(f.tag) >= 0) && (!f.rate || String(t.rating || 0) === f.rate) && (!f.acc || account(t) === f.acc);
    });
    S.st = C.stats(S.V);
  }
  function uniq(a) { return a.filter(function (x, i) { return x && a.indexOf(x) === i; }).sort(); }
  function filters() {
    var Z = S.Z, f = S.f, sel = function (k, all, L) {
      if (L.length < (k === 'p' ? 1 : 2) && !(f[k] && k !== 'p')) return '';
      return '<select data-f="' + k + '" aria-label="' + esc(all) + '"><option value="' + (k === 'p' ? 'all' : '') + '">' + esc(all) + '</option>' + L.map(function (x) { var v = Array.isArray(x) ? x : [x, x]; return '<option value="' + esc(v[0]) + '"' + (f[k] === v[0] ? ' selected' : '') + '>' + esc(v[1]) + '</option>'; }).join('') + '</select>';
    };
    var on = Object.keys(f).some(function (k) { return f[k] && f[k] !== 'all'; });
    $('tj-filt').innerHTML = sel('p', 'All the time', [['year', 'This year'], ['365', 'Last 12 months'], ['90', 'Last 90 days'], ['30', 'Last 30 days']]) +
      sel('sym', 'Every symbol', uniq(Z.map(function (z) { return z.t.ticker; }))) +
      sel('side', 'Bought and short', uniq(Z.map(function (z) { return z.x.long ? 'LONG' : 'SHORT'; })).map(function (s) { return [s, s === 'LONG' ? 'Bought' : 'Sold short']; })) +
      sel('st', 'Open and closed', uniq(Z.map(function (z) { return z.x.closed ? 'closed' : 'open'; })).map(function (s) { return [s, s === 'open' ? 'Still open' : 'Closed']; })) +
      sel('tag', 'Every setup and tag', uniq([].concat.apply([], Z.map(function (z) { return [z.t.setup].concat(z.t.tags || []); })))) +
      sel('rate', 'Every rating', uniq(Z.map(function (z) { return z.t.rating ? String(z.t.rating) : ''; })).map(function (r) { return [r, r + ' of 5 stars']; })) +
      sel('acc', 'Every account', uniq(Z.map(function (z) { return account(z.t); }))) +
      (on ? '<button type="button" class="tj-b sm" data-f-clear>Show everything</button><span class="mut" style="font-size:12px">' + many(S.V.length, 'trade') + ' of ' + S.Z.length + '</span>' : '');
  }
  function status(s) { $('tj-status').textContent = s; }
  function starts(ids, s) { ids.forEach(function (i) { none(i, s, 90); }); }

  /* ---------- results ---------- */
  function results() {
    var s = S.st, w = $('tj-now'), t = [], open = S.V.filter(function (z) { return !z.x.closed; }), val = C.sum(open.map(function (z) { return z.b.value || 0; })), un = C.sum(open.map(function (z) { return z.b.open || 0; })), L = C.luck(s.list.map(function (z) { return z.x.pct; })), P = [], best = s.best;
    $('tj-now-sub').textContent = s.closed ? many(s.closed, 'closed trade') + (s.open ? ', ' + s.open + ' still open' : '') : '';
    if (!s.dayKeys.length) {
      P.push('<p class="big">' + (open.length ? many(open.length, 'trade is', 'trades are') + ' open and nothing is sold yet.' : 'No trade fits these filters.') + '</p>');
      if (open.length) P.push('<p>' + (open.some(function (z) { return z.b.price; }) ? 'They stand at <b class="' + cls(un) + '">' + usd(un, 1) + '</b> today. ' : '') + 'Results, habits and the score fill in as you sell.</p>');
    } else {
      P.push('<p class="big">' + (s.net >= 0 ? 'You are up <span class="on1">' + usd(s.net, 1) : 'You are down <span class="off1">' + usd(-s.net)) + '</span> on what you sold, after ' + usd(s.fees) + ' of fees.</p>');
      if (s.nSpx) P.push('<p>The same dollars in the S&amp;P 500 over the same days would have made <b>' + usd(s.spx, 1) + '</b>. ' + (s.mine >= s.spx ? 'Your choices added <b class="on1">' + usd(s.mine - s.spx, 1) + '</b>.' : 'Your choices cost <b class="off1">' + usd(s.spx - s.mine) + '</b> against simply holding the index.') + '</p>');
      if (L) P.push('<p>' + (L.up >= 97.5 ? 'These gains are hard to explain by luck alone: drawn again at random, your trades end up ahead ' + num(Math.min(99, L.up), 0) + ' times in 100.' : L.up <= 2.5 ? 'The losses are too steady to be bad luck alone.' : 'It is too early to tell skill from luck: drawn again at random, your trades end up ahead ' + num(L.up, 0) + ' times in 100' + (L.need && L.need > s.closed && L.need < 2000 ? ', and about ' + num(L.need, 0) + ' trades like these would settle it' : '') + '.') + '</p>');
      if (best && s.netClosed > 0 && best.x.net > s.netClosed * 0.6 && s.closed > 4) P.push('<p>' + 'One ' + esc(best.t.ticker) + ' trade made ' + usd(best.x.net) + '. Without it the rest come to ' + usd(s.netClosed - best.x.net, 1) + '.</p>');
    }
    w.innerHTML = P.join(''); w.style.borderLeftColor = s.dayKeys.length ? tint(s.net) : BLUE;
    if (s.dayKeys.length) {
      t.push(['Profit on sales', usd(s.net, 1), s.net, 'gains ' + usd(s.gain) + ', losses ' + usd(s.loss)]);
      if (s.nSpx) t.push(['Against the S&P 500', usd(s.mine - s.spx, 1), s.mine - s.spx, num(s.beat, 0) + '% of trades beat it']);
      if (s.closed) {
        t.push(['Trades won', num(s.win, 0) + '%', null, s.wins + ' won, ' + s.losses + ' lost' + (s.even ? ', ' + s.even + ' even' : '')]);
        t.push(['Made for each $1 lost', s.pf == null ? 'no losses' : '$' + num(s.pf, 2), s.pf == null ? 1 : s.pf - 1, 'above $1 means profit']);
        t.push(['Average trade', pc(s.avgPct), s.avgPct, 'won ' + pc(s.avgWinPct) + ', lost ' + pc(s.avgLossPct)]);
        t.push(['Days held', num(s.daysAvg, 0), null, 'winners ' + (s.daysWin == null ? '–' : num(s.daysWin, 0)) + ', losers ' + (s.daysLoss == null ? '–' : num(s.daysLoss, 0))]);
      }
      t.push(['Deepest fall', s.dd ? usd(-s.dd) : 'none', -s.dd, s.dd ? 'from ' + day(s.ddFrom) + ' to ' + day(s.ddTo) : 'never below an earlier high']);
    }
    if (open.length) t.push(['Open now', val ? usd(val) : many(open.length, 'trade'), null, val ? usd(un, 1) + ' not yet taken' : 'prices ' + late().split('.')[0]]);
    $('tj-tiles').innerHTML = t.map(function (x) { return '<div class="tj-tile"><i>' + esc(x[0]) + '</i><b class="' + (x[2] == null ? '' : cls(x[2])) + '">' + esc(x[1]) + '</b><small>' + esc(x[3]) + '</small></div>'; }).join('');
    curve(); bars();
  }
  /* profit day by day with open trades at that day's close, and the same dollars in the S&P 500 */
  function valued() {
    var Z = S.V.filter(function (z) { return S.px[z.key] && !z.other; });
    if (!S.spy || !Z.length || Z.length < S.V.length) return null;
    var from = Z.reduce(function (a, z) { return z.x.from < a ? z.x.from : a; }, '9999'), D = S.spy.slice(Math.max(0, C.at(S.spy, from))), me = D.map(function () { return 0; }), ix = D.map(function () { return 0; });
    Z.forEach(function (z) {
      var B = S.px[z.key], F = z.x.legs, n = 0, hold = 0, basis = 0, fee = 0, got = 0, sh = 0, ba = 0, gain = 0, sg = z.x.long ? 1 : -1, f = 1;
      for (var i = 0; i < D.length; i++) {
        while (n < F.length && (F[n].d <= D[i][0] || i === D.length - 1)) {
          var g = F[n], c = S.spy[C.at(S.spy, g.d)][4]; f = C.factor(B, g.d, g.p) || f; fee += g.f;
          if ((g.s === 'B') === z.x.long) { hold += g.q * f; basis += g.q * g.p; sh += g.q * g.p / c; ba += g.q * g.p; }
          else if (hold > 0) { var k = Math.min(1, g.q * f / hold), kq = k; if (k > 0.994) k = 1; got += sg * (g.q * g.p - k * basis); basis -= k * basis; hold -= (k === 1 ? 1 : kq) * hold; gain += k * (sh * c - ba); sh -= k * sh; ba -= k * ba; }
          n++;
        }
        var j = hold > 1e-12 ? C.at(B, D[i][0]) : -1;
        me[i] += got - fee + (j >= 0 ? sg * (hold * B[j][4] - basis) : 0); ix[i] += gain + sh * D[i][4] - ba;
      }
    });
    return { d: D.map(function (b) { return b[0]; }), me: me, ix: ix };
  }
  function curve() {
    chips('tj-curvev', [['profit', 'With open trades, day by day'], ['sales', 'Sales only'], ['ahead', 'Ahead or behind the S&P 500']], S.curve, function (k) { S.curve = k; curve(); });
    var v = S.curve === 'sales' ? null : valued(), D, A, I = null, run = 0, s = S.st, gap = S.curve === 'ahead' && v;
    if (v) { D = v.d; A = gap ? v.me.map(function (x, i) { return x - v.ix[i]; }) : v.me; I = gap ? null : v.ix; }
    else { D = s.dayKeys.slice(); A = s.dayVals.map(function (x) { return run += x; }); if (D.length) { D.unshift(C.iso(C.ms(D[0]) - DAY)); A.unshift(0); } }
    $('tj-curvek').innerHTML = (gap ? key(UP, '▲ ahead of the index') + key(DN, '▼ behind it') : key(BLUE, v ? 'you, open trades at each day’s close' : 'you, added up at each sale', 1) + (I ? key(INK, 'the same dollars in the S&amp;P 500', 1) : '')) +
      (S.curve !== 'sales' && !v && s.dayKeys.length ? '<span class="mut" style="font-size:12px">' + (document.documentElement.getAttribute('data-tj-priced') ? 'Some of these trades have no price history, so sales are shown.' : 'Prices are being read; sales are shown until then.') + '</span>' : '');
    if (D.length < 2) return none('tj-curve', 'The line starts with your first sale', 120);
    var b = box('tj-curve', window.innerWidth < 760 ? 230 : 320), W = b[1], H = b[2], l = 58, r = 12, lo = Math.min(0, low(A), I ? low(I) : 0), hi = Math.max(0, high(A), I ? high(I) : 0), p = pad(lo, hi), t0 = C.ms(D[0]), t1 = C.ms(D[D.length - 1]), g = '';
    var X = function (d) { return l + (W - l - r) * (C.ms(d) - t0) / (t1 - t0 || 1); }, Y = function (x) { return 12 + (H - 38) * (p[1] - x) / (p[1] - p[0]); };
    ticks(p[0], p[1], 5).forEach(function (y) { g += hl(Y(y), l, W - r, y === 0 ? 'z' : 'g') + txt(l - 6, Y(y) + 4, short(y).replace('+', ''), ' text-anchor="end"'); });
    var path = function (V) { var o = ''; V.forEach(function (x, i) { o += (i ? 'L' : 'M') + f1(X(D[i])) + ' ' + f1(Y(x)); }); return o; }, area = path(A) + 'L' + f1(X(D[D.length - 1])) + ' ' + f1(Y(0)) + 'L' + f1(X(D[0])) + ' ' + f1(Y(0)) + 'Z';
    if (gap) g += '<clipPath id="tjcu"><rect x="0" y="0" width="' + W + '" height="' + f1(Y(0)) + '"/></clipPath><clipPath id="tjcd"><rect x="0" y="' + f1(Y(0)) + '" width="' + W + '" height="' + H + '"/></clipPath><path d="' + area + '" fill="' + UP + '" opacity=".6" clip-path="url(#tjcu)"/><path d="' + area + '" fill="' + DN + '" opacity=".6" clip-path="url(#tjcd)"/>';
    else g += '<path d="' + area + '" fill="' + BLUE + '" opacity=".13"/>' + (I ? '<path d="' + path(I) + '" fill="none" stroke="' + INK + '" stroke-width="1.5"/>' : '') + '<path d="' + path(A) + '" fill="none" stroke="' + BLUE + '" stroke-width="2.2"/>';
    b[0].innerHTML = g + xDates(D, X, H - 6, W) + '<line id="tj-cx" class="z" x1="-9" x2="-9" y1="12" y2="' + (H - 26) + '"/>';
    b[0].onpointermove = function (e) {
      var q = b[0].getBoundingClientRect(), u = (e.clientX - q.left) * W / q.width, want = t0 + (t1 - t0) * (u - l) / (W - l - r), a = 0, z = D.length - 1; while (a < z) { var m = (a + z) >> 1; if (C.ms(D[m]) < want) a = m + 1; else z = m; }
      var cx = $('tj-cx'); if (cx) { cx.setAttribute('x1', X(D[a])); cx.setAttribute('x2', X(D[a])); }
      var yr = C.iso(C.ms(D[a]) - 365 * DAY), past = D[0] <= yr ? D.findIndex(function (d) { return d >= yr; }) : -1;
      tipAt(e, '<b>' + day(D[a]) + '</b><br>' + (gap ? (A[a] >= 0 ? 'ahead by ' : 'behind by ') + usd(Math.abs(A[a])) : 'you ' + usd(A[a], 1)) + (I ? '<br>S&amp;P 500 ' + usd(I[a], 1) : '') + (past >= 0 ? '<br>change on a year ' + usd(A[a] - A[past], 1) : ''));
    };
  }
  function bars() {
    chips('tj-per', [['day', 'Day'], ['week', 'Week'], ['month', 'Month'], ['quarter', 'Quarter'], ['year', 'Year']], S.per, function (k) { S.per = k; bars(); });
    var P = C.periods(S.V, S.per), label = function (k) { return S.per === 'day' ? day(k) : S.per === 'week' ? 'week of ' + day(k) : S.per === 'month' ? MON[+k.slice(5) - 1] + ' ' + k.slice(0, 4) : k; };
    if (!P.length) return none('tj-bars', 'The bars start with your first sale', 90);
    var m = {}; P.forEach(function (p) { m[p.k] = p; });
    if (S.per === 'month') { var all = [], y = P[0].k; while (y <= P[P.length - 1].k) { all.push(m[y] || { k: y, v: 0, n: 0, lo: 0, hi: 0 }); var q = +y.slice(5); y = q === 12 ? (+y.slice(0, 4) + 1) + '-01' : y.slice(0, 5) + ('0' + (q + 1)).slice(-2); } P = all; }
    var cut = Math.floor((Math.max(280, $('tj-bars').clientWidth || 900) - 70) / 7); if (P.length > cut) P = P.slice(-cut);
    var b = box('tj-bars', 200), W = b[1], l = 58, p = pad(Math.min(0, low(P.map(function (x) { return x.lo; }))), Math.max(0, high(P.map(function (x) { return x.hi; })))), Y = function (x) { return 8 + 168 * (p[1] - x) / (p[1] - p[0]); }, w = (W - l - 12) / P.length, bw = Math.min(46, w * 0.7), g = '', step = Math.ceil(P.length / Math.max(2, W / 90));
    ticks(p[0], p[1], 4).forEach(function (y) { g += hl(Y(y), l, W - 12, y === 0 ? 'z' : 'g') + txt(l - 6, Y(y) + 4, short(y).replace('+', ''), ' text-anchor="end"'); });
    P.forEach(function (x, i) {
      var cx = l + (i + 0.5) * w, back = S.per === 'month' || S.per === 'quarter' ? m[(+x.k.slice(0, 4) - 1) + x.k.slice(4)] : S.per === 'year' ? m[String(+x.k - 1)] : null;
      g += '<g' + tipA('<b>' + label(x.k) + '</b><br>' + usd(x.v, 1) + ' from ' + many(x.n, 'sale') + '<br>on the way between ' + usd(x.lo, 1) + ' and ' + usd(x.hi, 1) + (back ? '<br>a year before: ' + usd(back.v, 1) + ', change ' + usd(x.v - back.v, 1) : '')) + '>' + rect(cx - w / 2, 8, w, 168, 'transparent') + vl(cx, Y(x.hi), Y(x.lo), 'z') + (x.n ? rect(cx - bw / 2, Math.min(Y(0), Y(x.v)), bw, Math.abs(Y(0) - Y(x.v)), tint(x.v), ' rx="2"') : '') + '</g>';
      if (i % step === 0) g += txt(cx, 194, S.per === 'month' ? MON[+x.k.slice(5) - 1] + ' ’' + x.k.slice(2, 4) : S.per === 'day' || S.per === 'week' ? day(x.k, false) : x.k, ' text-anchor="middle"');
    });
    b[0].innerHTML = g;
  }

  /* ---------- calendar ---------- */
  function calendar() {
    var D = S.st.byDay, K = S.st.dayKeys, N = S.doc.days || {}, now = today(), small = window.innerWidth < 760;
    if (!S.cal) S.cal = (K[K.length - 1] || now).slice(0, 7);
    var y = +S.cal.slice(0, 4), mo = +S.cal.slice(5), first = (new Date(Date.UTC(y, mo - 1, 1)).getUTCDay() + 6) % 7, len = new Date(Date.UTC(y, mo, 0)).getUTCDate(), tot = 0, n = 0, wk = 0, wn = 0, i, c = 0;
    var h = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].map(function (d) { return '<div class="h">' + d + '</div>'; }).join('') + '<div class="h hw">Week</div>';
    for (i = 0; i < first; i++, c++) h += '<div class="x"></div>';
    for (i = 1; i <= len; i++) {
      var d = S.cal + '-' + ('0' + i).slice(-2), v = D[d];
      if (v) { tot += v.v; n += v.n; wk += v.v; wn += v.n; }
      h += '<button type="button" data-day="' + d + '" class="' + (v ? v.v > 0.005 ? 'up' : v.v < -0.005 ? 'dn' : '' : '') + (N[d] ? ' nt' : '') + '" aria-label="' + day(d) + (v ? ', ' + usd(v.v, 1) : '') + '">' + i + (v ? '<b>' + (small ? short(v.v) : usd(v.v, 1)) + '</b><small>' + many(v.n, 'sale') + '</small>' : '') + '</button>'; c++;
      if (c % 7 === 0 || i === len) { while (c % 7) { h += '<div class="x"></div>'; c++; } h += '<div class="wk"><b class="' + cls(wk) + '" style="margin-top:0">' + (wn ? usd(wk, 1) : '') + '</b><small>' + (wn ? many(wn, 'sale') : '') + '</small></div>'; wk = wn = 0; }
    }
    $('tj-cal').innerHTML = h;
    $('tj-calbar').innerHTML = '<button type="button" class="tj-b sm" data-cal="-1" aria-label="The month before">‹</button><b style="min-width:110px;text-align:center">' + MON[mo - 1] + ' ' + y + '</b><button type="button" class="tj-b sm" data-cal="1" aria-label="The month after">›</button><span style="font-size:13px;margin-left:8px">' + (n ? '<b class="' + cls(tot) + '">' + usd(tot, 1) + '</b> <span class="mut">from ' + many(n, 'sale') + '</span>' : '<span class="mut">no sales this month</span>') + '</span>';
    year(y, mo);
  }
  function year(y, mo) {
    chips('tj-yearv', [['net', 'Profit'], ['win', 'Trades won'], ['n', 'Number of sales']], S.yearv, function (k) { S.yearv = k; year(y, mo); });
    var D = S.st.byDay, t0 = Date.UTC(y, mo - 12, 1), t1 = Date.UTC(y, mo, 1), K = S.st.dayKeys.filter(function (d) { var t = C.ms(d); return t >= t0 && t < t1; }), b = $('tj-year'), cell = 15, W = 54 * cell + 40, f = (new Date(t0).getUTCDay() + 6) % 7, n = (t1 - t0) / DAY, g = '', i, big = high(K.map(function (d) { return Math.abs(D[d].v); }).concat(1)), most = high(K.map(function (d) { return D[d].n; }).concat(1)), up = K.filter(function (d) { return D[d].v > 0; }).length;
    b.style.minWidth = W + 'px'; b.setAttribute('viewBox', '0 0 ' + W + ' ' + (7 * cell + 28)); b.style.height = 7 * cell + 28 + 'px';
    for (i = 0; i < n; i++) {
      var d = C.iso(t0 + i * DAY), k = i + f, x = 32 + Math.floor(k / 7) * cell, yy = 20 + (k % 7) * cell, v = D[d], c = '#14171d', o = 1;
      if (v) { var w = v.l.filter(function (z) { return z.x.net > 0; }).length / v.l.length; c = S.yearv === 'n' ? BLUE : S.yearv === 'win' ? (w >= 0.5 ? UP : DN) : tint(v.v); o = S.yearv === 'n' ? 0.35 + 0.65 * v.n / most : S.yearv === 'win' ? 0.4 + 1.2 * Math.abs(w - 0.5) : 0.35 + 0.65 * Math.sqrt(Math.abs(v.v) / big); }
      g += rect(x, yy, cell - 3, cell - 3, c, ' rx="2.5" opacity="' + o.toFixed(2) + '" data-day="' + d + '"' + (v ? tipA('<b>' + day(d) + '</b><br>' + usd(v.v, 1) + ' from ' + many(v.n, 'sale') + '<br>' + v.l.map(function (z) { return esc(z.t.ticker); }).join(', ')) : tipA(day(d))));
      if (d.slice(8) === '01') g += txt(x, 13, MON[+d.slice(5, 7) - 1]);
    }
    ['Mon', 'Wed', 'Fri'].forEach(function (d, j) { g += txt(2, 20 + (j * 2) * cell + 10, d); });
    b.innerHTML = g; $('tj-year-sub').textContent = MON[new Date(t0).getUTCMonth()] + ' ' + new Date(t0).getUTCFullYear() + ' to ' + MON[mo - 1] + ' ' + y + (K.length ? ': ' + up + ' of ' + many(K.length, 'selling day') + ' ended up' : ': no sales'); if (b.parentNode && b.parentNode.scrollWidth > b.parentNode.clientWidth) b.parentNode.scrollLeft = 1e4;
  }

  /* ---------- the list ---------- */
  function ended(V) { return V.slice().sort(function (a, b) { var p = a.x.to || '9999', q = b.x.to || '9999'; return p < q ? -1 : p > q ? 1 : a.x.from < b.x.from ? -1 : a.x.from > b.x.from ? 1 : 0; }); }
  function newest(a, b) { var p = a.x.to || '9999', q = b.x.to || '9999'; return q < p ? -1 : q > p ? 1 : a.x.from < b.x.from ? 1 : a.x.from > b.x.from ? -1 : 0; }
  function ahead(z) { return z.b.spx == null || !live(z) ? null : z.b.all - z.b.spx; }
  function live(z) { return z.x.closed || z.b.price; }
  var SORT = { 'new': newest, gain: function (a, b) { return b.b.all - a.b.all; }, loss: function (a, b) { return a.b.all - b.b.all; }, edge: function (a, b) { var p = ahead(a), q = ahead(b); return (q == null ? -1e15 : q) - (p == null ? -1e15 : p); }, size: function (a, b) { return b.x.bought - a.x.bought; } };
  function stars(n) { return n ? '<span class="tj-star" aria-label="' + n + ' of 5">' + '★★★★★'.slice(0, n) + '</span>' : ''; }
  function riskTag(v, long) { return v == null ? '–' : v ? '<span class="on1">▲ ' + (long ? 'risk on' : 'on') + '</span>' : '<span class="off1">▼ ' + (long ? 'risk off' : 'off') + '</span>'; }
  function trades() {
    chips('tj-sort', [['new', 'Newest'], ['gain', 'Biggest gain'], ['loss', 'Biggest loss'], ['edge', 'Best against the S&P 500'], ['size', 'Largest']], S.sort, function (k) { S.sort = k; trades(); });
    var V = S.V.slice().sort(SORT[S.sort]), sp = V.length && V.every(function (z) { return z.b.spx != null; }) ? C.sum(V.map(function (z) { return z.b.spx; })) : null, put = C.sum(V.map(function (z) { return z.x.bought; })), W = V.slice(0, S.more || 200);
    $('tj-list-sub').textContent = 'tap one to open it';
    var row = function (z) {
      var t = z.t, x = z.x, b = z.b, e = ahead(z), on = live(z), sub = (x.long ? '' : 'sold short ') + (t.setup || (t.tags || [])[0] || (t.kind === 'coin' ? 'coin' : ''));
      return '<tr class="pick' + (x.closed ? '' : ' open') + '" data-id="' + esc(t.id) + '" tabindex="0"><th class="l">' + esc(t.ticker) + (sub ? '<small>' + esc(sub) + '</small>' : '') + '</th><td class="' + cls(on ? b.all : null) + '">' + (on ? arrow(b.all) : '') + usd(on ? b.all : null, 1) + '</td><td class="' + cls(on ? b.allPct : null) + '">' + pc(on ? b.allPct : null) + '</td><td>' + pc(b.spxPct) + '</td><td class="' + cls(e) + '">' + usd(e, 1) + '</td><td>' + day(x.from) + '<small>' + price(x.entry) + '</small></td><td>' + (x.closed ? day(x.to) + '<small>' + price(x.exit) + '</small>' : 'open<small>' + (b.price ? 'now ' + price(b.price) : z.other || S.gone[z.key] === true ? 'no price' : '') + '</small>') + '</td><td>' + held(x.closed ? x.days : C.days(x.from, today())) + '</td><td>' + usd(x.bought) + '</td><td>' + pc(b.worst) + '</td><td class="l">' + riskTag(z.risk) + '</td><td class="l">' + (z.said == null ? '–' : z.said > 0 ? '<span class="on1">▲ liked it</span>' : z.said < 0 ? '<span class="off1">▼ warned</span>' : 'mixed') + '</td><td class="l">' + stars(t.rating) + '</td></tr>';
    };
    $('tj-list').innerHTML = V.length ? '<table class="tj-t"><thead><tr><th class="l">Symbol</th><th>Result</th><th>Result %</th><th>S&amp;P 500</th><th>Against it</th><th>Bought</th><th>Sold</th><th>Held</th><th>Money put in</th><th>Worst point</th><th class="l">Risk call</th><th class="l">Engines</th><th class="l">Rating</th></tr></thead><tbody><tr class="bench"><th class="l">S&amp;P 500<small>the same dollars and days</small></th><td class="' + cls(sp) + '">' + usd(sp, 1) + '</td><td>' + pc(put && sp != null ? 100 * sp / put : null) + '</td><td></td><td></td><td></td><td></td><td></td><td>' + usd(put) + '</td><td></td><td></td><td></td><td></td></tr>' + W.map(row).join('') + '</tbody></table>' + (V.length > W.length ? '<div style="padding:10px"><button type="button" class="tj-b sm" data-more>Show ' + (V.length - W.length) + ' more</button></div>' : '') : '<p class="tj-note" style="padding:12px">No trade fits these filters.</p>';
  }

  /* ---------- against the S&P 500 ---------- */
  function tipOf(z) { return '<b>' + esc(z.t.ticker) + '</b> ' + day(z.x.from) + (z.x.closed ? ' to ' + day(z.x.to) : ', open') + '<br>you ' + pc(z.b.allPct) + ', ' + usd(z.b.all, 1) + (z.b.spxPct != null ? '<br>S&amp;P 500 ' + pc(z.b.spxPct) + ', ' + usd(z.b.spx, 1) : ''); }
  function market() {
    var s = S.st, V = s.list.filter(function (z) { return z.b.spxPct != null; }), w = $('tj-spx-words'), b, W, g = '';
    if (!V.length) { w.textContent = S.spy ? 'This part starts with your first closed trade.' : 'Prices of the S&P 500 ' + late(); return starts(['tj-scat', 'tj-edge'], ''); }
    w.innerHTML = num(s.beat, 0) + '% of your closed trades beat the index. On average a trade did ' + (s.edge >= 0 ? '<b class="on1">' + num(s.edge, 1) + ' points better' : '<b class="off1">' + num(-s.edge, 1) + ' points worse') + '</b> than the S&amp;P 500 over its own days. Dividends are left out on both sides.';
    var clip = function (A, q) { return C.quant(A.map(Math.abs).sort(function (x, y) { return x - y; }), q); }, mx = Math.max(3, clip(V.map(function (z) { return z.b.spxPct; }), 1) * 1.15), my = Math.max(5, clip(V.map(function (z) { return z.x.pct; }), V.length > 20 ? 0.97 : 1) * 1.12), H = 300, l = 46, big = high(V.map(function (z) { return z.x.bought; }));
    b = box('tj-scat', H); W = b[1]; var X = function (v) { return l + (W - l - 10) * (v + mx) / (2 * mx); }, Y = function (v) { return 10 + (H - 44) * (my - Math.max(-my, Math.min(my, v))) / (2 * my); };
    ticks(-my, my, 5).forEach(function (v) { g += hl(Y(v), l, W - 10, v === 0 ? 'z' : 'g') + txt(l - 5, Y(v) + 4, num(v, 0) + '%', ' text-anchor="end"'); });
    ticks(-mx, mx, W < 480 ? 4 : 6).forEach(function (v) { g += vl(X(v), 10, H - 34, v === 0 ? 'z' : 'g') + txt(X(v), H - 20, num(v, mx < 4 ? 1 : 0) + '%', ' text-anchor="middle"'); });
    var k = Math.min(mx, my); g += '<line x1="' + f1(X(-k)) + '" y1="' + f1(Y(-k)) + '" x2="' + f1(X(k)) + '" y2="' + f1(Y(k)) + '" stroke="' + INK + '" stroke-dasharray="4 4" stroke-width="1.2"/>' + txt(W - 10, H - 5, 'S&P 500 over the same days', ' text-anchor="end"') + txt(l + 4, 20, 'your trade');
    V.slice().sort(function (a, c) { return c.x.bought - a.x.bought; }).forEach(function (z) { g += dot(X(z.b.spxPct), Y(z.x.pct), (4 + 7 * Math.sqrt(z.x.bought / big)).toFixed(1), z.x.pct >= z.b.spxPct ? UP : DN, ' fill-opacity=".8" data-id="' + esc(z.t.id) + '"' + tipA(tipOf(z))); });
    b[0].innerHTML = g;
    var E = V.map(function (z) { return z.x.net - z.b.spx; }), run = 0, cum = E.map(function (v) { return run += v; }), n = E.length, p = pad(low(E.concat(cum, 0)), high(E.concat(cum, 0))); b = box('tj-edge', 300); W = b[1]; var ww = (W - 70) / n, y2 = function (v) { return 10 + 256 * (p[1] - v) / (p[1] - p[0]); }, bw = Math.min(40, ww * 0.76); g = '';
    ticks(p[0], p[1], 5).forEach(function (v) { g += hl(y2(v), 58, W - 12, v === 0 ? 'z' : 'g') + txt(53, y2(v) + 4, short(v).replace('+', ''), ' text-anchor="end"'); });
    V.forEach(function (z, i) { g += rect(58 + (i + 0.5) * ww - bw / 2, Math.min(y2(0), y2(E[i])), bw, Math.abs(y2(E[i]) - y2(0)), tint(E[i]), ' data-id="' + esc(z.t.id) + '"' + tipA(tipOf(z))); });
    b[0].innerHTML = g + '<path d="' + cum.map(function (v, i) { return (i ? 'L' : 'M') + f1(58 + (i + 0.5) * ww) + ' ' + f1(y2(v)); }).join('') + '" fill="none" stroke="' + BLUE + '" stroke-width="2" pointer-events="none"/>' + txt(58, 292, 'oldest sale first; the blue line adds them up');
  }

  /* ---------- pairs of bars: two sets of his own trades ---------- */
  function pair(title, why, A, B, la, lb, enough) {
    var m = Math.max(Math.abs(A.pct || 0), Math.abs(B.pct || 0), 1), d = (A.pct || 0) - (B.pct || 0), bar = function (l, s) {
      var w = s.pct == null ? 0 : 50 * Math.abs(s.pct) / m;
      return '<div class="r"><span>' + esc(l) + '</span><b class="' + cls(s.pct) + '">' + pc(s.pct) + '</b><i><u style="width:' + f1(w) + '%;left:' + f1(s.pct < 0 ? 50 - w : 50) + '%;background:' + tint(s.pct) + '"></u></i><small>' + (s.n ? many(s.n, 'trade') + ', won ' + num(s.win, 0) + '%, ' + usd(s.net, 1) + (s.edge == null ? '' : ', ' + pc(s.edge) + ' against the S&amp;P 500') : 'no trades') + '</small></div>';
    };
    return '<div><h3>' + esc(title) + '</h3><p>' + (enough ? (Math.abs(d) < 0.5 ? 'No real difference so far.' : esc(la) + ': ' + num(Math.abs(d), 1) + ' points ' + (d > 0 ? 'better' : 'worse') + ' a trade.') + (Math.min(A.n, B.n) < 10 ? ' Few trades, so take it lightly.' : '') : 'Needs four closed trades on each side.') + (why ? ' <span class="mut">' + esc(why) + '</span>' : '') + '</p>' + bar(la, A) + bar(lb, B) + '</div>';
  }
  function sideOf(Z) { var s = C.stats(Z); return { n: Z.length, pct: s.avgPct, win: s.win, net: s.net, edge: s.edge }; }
  function said() {
    var h = [], L = S.V.filter(function (z) { return z.x.long; }), c = S.st.list.filter(function (z) { return z.x.long; }), by = function (f) { return sideOf(c.filter(f)); }, count = function (f) { return L.filter(f).length; };
    var a = by(function (z) { return z.said === 1; }), b = by(function (z) { return z.said === -1; }), q = by(function (z) { return z.said == null; }), some = by(function (z) { return z.said != null; }), on = by(function (z) { return z.risk === 1; }), off = by(function (z) { return z.risk === 0; }), from = Object.keys(S.sig).map(function (k) { return S.sig[k].from; }).filter(Boolean).sort()[0], bad = Object.keys(S.sig).some(function (k) { return S.sig[k].bad; });
    $('tj-said-sub').textContent = 'risk call since 1990, calls on single names since ' + (from ? day(from) : '2026');
    var n1 = count(function (z) { return z.said === 1; }), n2 = count(function (z) { return z.said === -1; }), n0 = count(function (z) { return z.said == null; });
    $('tj-said-words').innerHTML = !L.length ? 'This part needs a trade that started with a buy.' : 'Of your ' + many(L.length, 'buy', 'buys') + ', ' + n1 + ' came within a week after more engines liked the name than warned about it, and ' + n2 + ' after more of them warned. ' + n0 + ' had no call on record.' + (bad ? ' Some of the record could not be read just now.' : '');
    h.push(pair('Engines on the name', 'Calls logged in the week up to the day you bought.', a, b, 'They liked it', 'They warned', a.n >= 4 && b.n >= 4));
    h.push(pair('Risk on, risk off', 'The call of that day.', on, off, 'Bought in risk on', 'Bought in risk off', on.n >= 4 && off.n >= 4));
    if (q.n && some.n) h.push(pair('With a call, or on your own', '', some, q, 'Some engine had a call', 'None had', some.n >= 4 && q.n >= 4));
    $('tj-said').innerHTML = h.join('');
    var tag = function (c) { return '<span class="tj-tag ' + (c.s > 0 ? 'on1' : 'off1') + '">' + (c.s > 0 ? '▲ ' : '▼ ') + esc(c.e) + '</span>'; }, R = L.slice().sort(newest).slice(0, 120);
    $('tj-said-t').innerHTML = R.length ? '<table class="tj-t"><thead><tr><th class="l">Symbol</th><th>Bought</th><th class="l">Risk call</th><th class="l">What was said on it in the week before</th><th>Your result</th><th>S&amp;P 500</th></tr></thead><tbody>' + R.map(function (z) {
      var k = z.t.said && z.t.said.list || [], on = live(z);
      return '<tr class="pick" data-id="' + esc(z.t.id) + '"><th class="l">' + esc(z.t.ticker) + '</th><td>' + day(z.x.from) + '</td><td class="l">' + riskTag(z.risk, 1) + '</td><td class="w">' + (z.calls.length || k.length ? z.calls.slice(0, 6).map(tag).join('') + (z.calls.length > 6 ? ' and ' + (z.calls.length - 6) + ' more' : '') + k.slice(0, z.calls.length ? 2 : 4).map(function (c) { return '<span class="tj-tag">' + esc(c.e + ': ' + c.s) + '</span>'; }).join('') : '<span class="mut">nothing on record</span>') + '</td><td class="' + cls(on ? z.b.allPct : null) + '">' + pc(on ? z.b.allPct : null) + '</td><td>' + pc(z.b.spxPct) + '</td></tr>';
    }).join('') + '</tbody></table>' : '';
  }
  function habits() {
    var H = C.habits(S.V), s = S.st, R = H.filter(function (h) { return h.ok; }).sort(function (a, b) { return Math.abs(b.A.pct - b.B.pct) - Math.abs(a.A.pct - a.B.pct); }), w = [], af = s.list.filter(function (z) { return z.b.after != null && z.b.afterSpx != null && z.x.long; }), am = af.length >= 4 ? C.mean(af.map(function (z) { return z.b.after - z.b.afterSpx; })) : null;
    if (s.daysWin != null && s.daysLoss != null && s.wins > 3 && s.losses > 3) w.push(s.daysLoss > s.daysWin * 1.3 ? 'You hold losers for ' + num(s.daysLoss, 0) + ' days and winners for ' + num(s.daysWin, 0) + '. Most people do, and it usually costs money.' : s.daysWin > s.daysLoss * 1.3 ? 'You hold winners longer than losers, ' + num(s.daysWin, 0) + ' days against ' + num(s.daysLoss, 0) + '. That is the harder and better habit.' : 'You hold winners and losers about equally long.');
    if (am != null) w.push('In the month after you sold, your names did ' + num(Math.abs(am), 1) + ' points ' + (am > 0 ? 'better than the S&amp;P 500: you tend to sell early.' : 'worse than the S&amp;P 500: your selling helped.'));
    $('tj-hab-words').innerHTML = w.join(' ') || 'Habits show once there are four closed trades on each side.';
    $('tj-hab').innerHTML = R.concat(H.filter(function (h) { return !h.ok && (h.A.n || h.B.n); })).map(function (h) { return pair(h.name, h.why, h.A, h.B, h.a, h.b, h.ok); }).join('');
  }

  /* ---------- where it comes from ---------- */
  function donut(title, P) {
    var t = C.sum(P.map(function (p) { return p[1]; })), a = -Math.PI / 2, g = '', pt = function (r, x) { return f1(60 + r * Math.cos(x)) + ' ' + f1(60 + r * Math.sin(x)); }; if (!t) return '';
    P = P.filter(function (p) { return p[1]; });
    P.forEach(function (p) { var b = a + 2 * Math.PI * Math.min(0.9999, p[1] / t), big = b - a > Math.PI ? 1 : 0; g += '<path d="M' + pt(54, a) + 'A54 54 0 ' + big + ' 1 ' + pt(54, b) + 'L' + pt(34, b) + 'A34 34 0 ' + big + ' 0 ' + pt(34, a) + 'Z" fill="' + p[2] + '" stroke="#000" stroke-width="2"/>'; a = b; });
    return '<div style="display:flex;gap:14px;align-items:center;margin:0 0 10px"><svg width="112" height="112" viewBox="0 0 120 120" aria-hidden="true" style="flex:none">' + g + '<text x="60" y="66" text-anchor="middle" style="fill:#e8ebf1;font:700 17px IBM Plex Mono,monospace">' + t + '</text></svg><div style="font-size:12.5px;line-height:1.75;color:#a6acb8"><b style="color:#e8ebf1">' + esc(title) + '</b>' + P.map(function (p) { return '<br>' + '<span class="tj-key" style="margin:0"><i style="background:' + p[2] + '"></i>' + esc(p[0]) + ': ' + p[1] + ', ' + num(100 * p[1] / t, 0) + '%</span>'; }).join('') + '</div></div>';
  }
  function where() {
    var s = S.st, L = s.list;
    if (!L.length) { starts(['tj-fall'], 'Starts with your first closed trade'); $('tj-ends').innerHTML = ''; } else {
      var gw = C.sum(L.map(function (z) { return Math.max(0, z.x.gross); })), gl = C.sum(L.map(function (z) { return Math.min(0, z.x.gross); })), fe = -C.sum(L.map(function (z) { return z.x.fees; })), end = gw + gl + fe, P = [['Gains', 0, gw, UP], ['Losses', gw, gw + gl, DN], ['Fees', gw + gl, end, GOLD], ['Left for you', 0, end, BLUE]], b = box('tj-fall', 230), W = b[1], p = pad(Math.min(0, end, gw + gl), gw || 1), Y = function (v) { return 22 + 170 * (p[1] - v) / (p[1] - p[0]); }, w = (W - 20) / 4, g = hl(Y(0), 10, W - 10, 'z');
      P.forEach(function (x, i) {
        var cx = 10 + (i + 0.5) * w, bw = Math.min(90, w * 0.62), a = Math.min(Y(x[1]), Y(x[2]));
        g += rect(cx - bw / 2, a, bw, Math.abs(Y(x[1]) - Y(x[2])), x[3], ' rx="3"' + tipA('<b>' + x[0] + '</b><br>' + usd(x[2] - x[1], 1))) + txt(cx, a - 6, usd(x[2] - x[1], 1), ' class="t" text-anchor="middle"') + txt(cx, 222, x[0], ' text-anchor="middle"');
        if (i < 3) g += '<line class="z" stroke-dasharray="2 3" x1="' + f1(cx + bw / 2) + '" x2="' + f1(cx + w - bw / 2) + '" y1="' + f1(Y(x[2])) + '" y2="' + f1(Y(x[2])) + '"/>';
      });
      b[0].innerHTML = g;
      var how = { t: 0, s: 0, m: 0 }, plan = { b: 0, s: 0, t: 0, n: 0 };
      L.forEach(function (z) { var e = z.x.exit, sg = z.x.long ? 1 : -1, st = +z.t.stop || 0, tg = +z.t.target || 0; if (tg && sg * (e - tg) >= -tg * 0.005) how.t++; else if (st && sg * (e - st) <= st * 0.005) how.s++; else how.m++; plan[st && tg ? 'b' : st ? 's' : tg ? 't' : 'n']++; });
      $('tj-ends').innerHTML = '<div style="display:flex;flex-wrap:wrap;gap:4px 26px">' + donut('Results', [['Won', s.wins, UP], ['Lost', s.losses, DN], ['Even', s.even, GREY]]) + donut('Sold at', [['your target or better', how.t, UP], ['your stop or worse', how.s, DN], ['in between, or no plan', how.m, GREY]]) + donut('Planned before', [['stop and target', plan.b, BLUE], ['only a stop', plan.s, '#4f6bc4'], ['only a target', plan.t, '#39476e'], ['neither', plan.n, GREY]]) + '</div>';
    }
    tree(); cutBy();
  }
  /* squares as large as the money put in */
  function tree() {
    var G = C.groups(S.V, function (z) { return z.t.ticker; }).map(function (g) { g.all = C.sum(g.T.map(function (z) { return z.b.all; })); g.p = g.bought ? 100 * g.all / g.bought : 0; return g; }).sort(function (a, b) { return b.bought - a.bought; }).slice(0, 60), H = Math.min(360, 130 + G.length * 14), tot = C.sum(G.map(function (g) { return g.bought; }));
    if (!G.length || !tot) return none('tj-map', 'Nothing to show', 90);
    var b = box('tj-map', H), W = b[1], k = W * H / tot, o = '', i = 0, x = 0, y = 0, w = W, h = H;
    while (i < G.length) {
      var side = Math.min(w, h), row = [], best = 1e9, a = 0;
      for (var j = i; j < G.length; j++) { var t = a + G[j].bought * k, th = t / side, worst = high(row.concat(G[j]).map(function (g) { var l = g.bought * k / th; return Math.max(l / th, th / l); })); if (worst > best && row.length) break; best = worst; a = t; row.push(G[j]); }
      var wide = w >= h, thick = Math.min(a / side, wide ? w : h), q = 0;
      row.forEach(function (g) {
        var l = g.bought * k / thick, rx = wide ? x : x + q, ry = wide ? y + q : y, rw = wide ? thick : l, rh = wide ? l : thick, sh = Math.min(1, 0.3 + Math.abs(g.p) / 25); q += l;
        o += '<g data-sym="' + esc(g.name) + '"' + tipA('<b>' + esc(g.name) + '</b><br>' + usd(g.all, 1) + ' (' + pc(g.p) + ') on ' + usd(g.bought) + '<br>' + many(g.n, 'trade')) + '>' + rect(rx + 1, ry + 1, rw - 2, rh - 2, tint(g.all), ' rx="4" opacity="' + sh.toFixed(2) + '"') + (rw > 44 && rh > 26 ? '<text x="' + f1(rx + 8) + '" y="' + f1(ry + 18) + '" style="font-weight:700;fill:#fff">' + esc(g.name) + '</text>' : '') + (rw > 60 && rh > 44 ? '<text x="' + f1(rx + 8) + '" y="' + f1(ry + 35) + '" style="fill:#fff">' + short(g.all) + '</text>' : '') + '</g>';
      });
      if (wide) { x += thick; w -= thick; } else { y += thick; h -= thick; } i += row.length;
    }
    b[0].innerHTML = o;
  }
  var CUTS = {
    symbol: ['Symbol', function (z) { return z.t.ticker; }], setup: ['Setup', function (z) { return z.t.setup || 'none written'; }], tag: ['Tag', function (z) { return z.t.tags && z.t.tags.length ? z.t.tags : 'none'; }],
    held: ['Time held', function (z) { var d = z.x.closed ? z.x.days : null; return d == null ? '9. still open' : d === 0 ? '1. same day' : d <= 7 ? '2. up to a week' : d <= 30 ? '3. up to a month' : d <= 90 ? '4. up to 3 months' : d <= 365 ? '5. up to a year' : '6. over a year'; }, 1],
    size: ['Money put in', function (z) { var b = z.x.bought; return b < 500 ? '1. under $500' : b < 2000 ? '2. $500 to $2,000' : b < 5000 ? '3. $2,000 to $5,000' : b < 20000 ? '4. $5,000 to $20,000' : '5. over $20,000'; }, 1],
    month: ['Month bought', function (z) { return z.x.from.slice(5, 7) + '. ' + MON[+z.x.from.slice(5, 7) - 1]; }, 1], kind: ['Kind', function (z) { return z.t.kind === 'coin' ? 'Coins' : 'Stocks and ETFs'; }], rating: ['Your rating', function (z) { return z.t.rating ? z.t.rating + ' of 5' : 'not rated'; }, 1],
    mistake: ['Mistake', function (z) { return z.t.mistakes && z.t.mistakes.length ? z.t.mistakes : 'none written'; }], engine: ['Signal you used', function (z) { return z.t.signals_used && z.t.signals_used.length ? z.t.signals_used : 'none written'; }], acct: ['Account', function (z) { return account(z.t); }]
  };
  function cutBy() {
    chips('tj-cut', Object.keys(CUTS).map(function (k) { return [k, CUTS[k][0]]; }), S.cut, function (k) { S.cut = k; cutBy(); });
    var c = CUTS[S.cut], G = C.groups(S.V, c[1]), s = S.st; G.sort(c[2] ? function (a, b) { return a.name < b.name ? -1 : 1; } : function (a, b) { return b.net - a.net; });
    var big = high(G.map(function (g) { return Math.abs(g.net); }).concat(1));
    $('tj-groups').innerHTML = '<table class="tj-t"><thead><tr><th class="l">' + esc(c[0]) + '</th><th>Trades</th><th>Won</th><th>Profit on sales</th><th class="l"></th><th>Average trade</th><th>Against the S&amp;P 500</th><th>Made for each $1 lost</th><th>Days held</th></tr></thead><tbody><tr class="bench"><th class="l">S&amp;P 500<small>same dollars and days</small></th><td>' + s.nSpx + '</td><td></td><td class="' + cls(s.spx) + '">' + usd(s.spx, 1) + '</td><td></td><td>' + pc(s.spxPct) + '</td><td></td><td></td><td></td></tr>' + G.map(function (g) {
      var w = 54 * Math.abs(g.net) / big;
      return '<tr><th class="l">' + esc(g.name.replace(/^\d+\. /, '')) + '</th><td>' + g.n + '</td><td>' + (g.win == null ? '–' : num(g.win, 0) + '%') + '</td><td class="' + cls(g.net) + '">' + (g.closed || g.net ? usd(g.net, 1) : '–') + '</td><td class="l"><svg width="110" height="12" aria-hidden="true">' + rect(g.net < 0 ? 55 - w : 55, 2, w, 8, tint(g.net), ' rx="2"') + '</svg></td><td class="' + cls(g.avgPct) + '">' + pc(g.avgPct) + '</td><td class="' + cls(g.edge) + '">' + pc(g.edge) + '</td><td>' + (g.pf == null ? '–' : '$' + num(g.pf, 2)) + '</td><td>' + (g.days == null ? '–' : num(g.days, 0)) + '</td></tr>';
    }).join('') + '</tbody></table>';
  }

  /* ---------- time ---------- */
  function time() {
    var L = S.st.list, s = S.st; if (L.length < 2) { starts(['tj-hold', 'tj-hist', 'tj-dow', 'tj-run'], 'Starts with two closed trades'); $('tj-run-sub').textContent = ''; return; }
    var P = L.map(function (z) { return z.x.pct; }), q = P.slice().sort(function (a, c) { return a - c; }); safe([function byHold() { byHolding(L, q); }, function spreadOf() { spread(P, q, s); }, function days() { weekdays(L); }, function order() { inOrder(L, s); }]);
  }
  function byHolding(L, q) {
    var b = box('tj-hold', 250), W = b[1], lg = function (d) { return Math.log(d + 1); }, mx = Math.max(lg(7), high(L.map(function (z) { return lg(z.x.days); }))) * 1.04, many30 = L.length > 30, p = pad(Math.min(0, many30 ? C.quant(q, 0.02) : q[0]), Math.max(0, many30 ? C.quant(q, 0.98) : q[q.length - 1])), l = 46, X = function (d) { return l + 8 + (W - l - 24) * lg(d) / mx; }, Y = function (v) { return 10 + 206 * (p[1] - Math.max(p[0], Math.min(p[1], v))) / (p[1] - p[0]); }, g = '';
    ticks(p[0], p[1], 5).forEach(function (v) { g += hl(Y(v), l, W - 10, v === 0 ? 'z' : 'g') + txt(l - 5, Y(v) + 4, num(v, 0) + '%', ' text-anchor="end"'); });
    [[0, 'same day'], [1, '1'], [7, 'week'], [30, 'month'], [90, '3 mo'], [365, 'year'], [1095, '3 yr']].forEach(function (t) { if (lg(t[0]) <= mx) g += vl(X(t[0]), 10, 216) + (t[0] === 1 ? '' : txt(X(t[0]), 236, t[1], ' text-anchor="' + (t[0] ? 'middle' : 'start') + '"')); });
    var mid = []; [[0, 0], [1, 7], [8, 30], [31, 90], [91, 365], [366, 1e9]].forEach(function (k) { var A = L.filter(function (z) { return z.x.days >= k[0] && z.x.days <= k[1]; }); if (A.length > 1) mid.push([C.median(A.map(function (z) { return z.x.days; })), C.median(A.map(function (z) { return z.x.pct; }))]); });
    L.forEach(function (z) { g += dot(X(z.x.days), Y(z.x.pct), 5, tint(z.x.net), ' fill-opacity=".8" data-id="' + esc(z.t.id) + '"' + tipA(tipOf(z) + '<br>held ' + held(z.x.days))); });
    if (mid.length > 1) g += '<path d="' + mid.map(function (m, i) { return (i ? 'L' : 'M') + f1(X(m[0])) + ' ' + f1(Y(m[1])); }).join('') + '" fill="none" stroke="' + BLUE + '" stroke-width="2.2" pointer-events="none"/>' + txt(W - 12, 22, 'blue: the middle trade', ' text-anchor="end"');
    b[0].innerHTML = g;
  }
  function spread(P, q, s) {
    var span = q[q.length - 1] - q[0], st = [0.5, 1, 2, 2.5, 5, 10, 20, 25, 50, 100, 200].filter(function (x) { return span / x <= 22; })[0] || Math.ceil(span / 22), a0 = Math.floor(q[0] / st), a1 = Math.floor(q[q.length - 1] / st), N = [], i; for (i = a0; i <= a1; i++) N.push(0); P.forEach(function (v) { N[Math.floor(v / st) - a0]++; });
    var b = box('tj-hist', 250), W = b[1], top = high(N), w = (W - 50) / N.length, X = function (v) { return 34 + (v / st - a0) * w; }, Y = function (n) { return 216 - 176 * n / top; }, g = '', dp = st % 1 ? 1 : 0;
    ticks(0, top, 4).forEach(function (v) { if (v % 1 === 0) g += hl(Y(v), 34, W - 12) + txt(28, Y(v) + 4, String(v), ' text-anchor="end"'); });
    N.forEach(function (n, i) { var v = (a0 + i) * st; if (n) g += rect(X(v) + 1, Y(n), w - 2, 216 - Y(n), v >= 0 ? UP : DN, ' rx="2"' + tipA(many(n, 'trade') + ' between ' + pc(v, dp) + ' and ' + pc(v + st, dp))); if (i % Math.ceil(N.length / (W / 62)) === 0) g += txt(X(v), 234, num(v, dp) + '%', ' text-anchor="middle"'); });
    [[s.avgWinPct, 'average win', 14], [s.avgLossPct, 'average loss', 28, 1]].forEach(function (m) { if (m[0] == null) return; var x = X(m[0]), e = x > W - 150 || m[3] && x > 150; g += vl(x, m[2] - 8, 216, 'n') + txt(x + (e ? -4 : 4), m[2], m[1] + ' ' + pc(m[0]), ' class="t" text-anchor="' + (e ? 'end' : 'start') + '"'); });
    b[0].innerHTML = g;
  }
  function weekdays(L) {
    var G = {}; C.groups(L, function (z) { return 'd' + new Date(C.ms(z.x.from)).getUTCDay(); }).forEach(function (x) { G[+x.name.slice(1)] = x; });
    var O = [1, 2, 3, 4, 5].concat(G[6] ? [6] : [], G[0] ? [0] : []), b = box('tj-dow', 210), W = b[1], mm = high(O.map(function (d) { return Math.abs(G[d] ? G[d].avgPct : 0); }).concat(1)), rw = W < 480 ? 40 : 84, zero = rw + (W - rw - 20) / 2, g = vl(zero, 6, 200, 'z');
    O.forEach(function (d, i) { var x = G[d], h = 194 / O.length, y = 6 + i * h, v = x ? x.avgPct : 0, ln = ((W - rw - 20) / 2 - 78) * Math.abs(v) / mm; g += txt(6, y + h / 2 + 4, W < 480 ? DOW[d].slice(0, 3) : DOW[d]); if (x) g += rect(v < 0 ? zero - ln : zero, y + h * 0.22, ln, h * 0.56, tint(v), ' rx="2"' + tipA('<b>' + DOW[d] + '</b><br>' + many(x.n, 'trade') + ', won ' + num(x.win, 0) + '%<br>' + usd(x.net, 1))) + txt(v < 0 ? zero - ln - 5 : zero + ln + 5, y + h / 2 + 4, pc(v) + ' (' + x.n + ')', ' class="t" text-anchor="' + (v < 0 ? 'end' : 'start') + '"'); });
    b[0].innerHTML = g;
  }
  function inOrder(L, s) {
    var cw = 18, per = Math.floor((Math.max(280, $('tj-run').clientWidth || 600) - 16) / cw), rows = Math.ceil(L.length / per), b = box('tj-run', Math.max(60, rows * cw + 16)), bg = high(L.map(function (z) { return Math.abs(z.x.net); })) || 1, r = s.run;
    b[0].innerHTML = L.map(function (z, i) { return rect(8 + (i % per) * cw, 8 + Math.floor(i / per) * cw, cw - 3, cw - 3, tint(z.x.net), ' rx="3" opacity="' + (0.35 + 0.65 * Math.sqrt(Math.abs(z.x.net) / bg)).toFixed(2) + '" data-id="' + esc(z.t.id) + '"' + tipA(tipOf(z))); }).join('');
    $('tj-run-sub').textContent = 'longest run of wins ' + r.win + ', of losses ' + r.lose + '; now ' + (r.now > 0 ? many(r.now, 'win') : r.now < 0 ? many(-r.now, 'loss', 'losses') : 'even') + ' in a row';
  }

  /* ---------- risk ---------- */
  function risk() {
    safe([openNow, falls, otherOrder, against, stopTable]);
    var V = S.st.list, R = C.orders(ended(V).map(function (z) { return z.x.net; })), W = [], Q = V.filter(function (z) { var st = +z.t.stop; return st && (z.x.entry - st) * (z.x.long ? 1 : -1) > 0; }).map(function (z) { return z.x.net / (Math.abs(z.x.entry - z.t.stop) * z.x.qty); });
    if (R) W.push('In another order the same trades would usually have fallen ' + usd(R.typical) + ' from a high at some point, and in the unlucky 1 in 20 by ' + usd(R.bad) + ' or more. Yours, counted trade by trade, fell ' + usd(R.real) + '. Be ready for the larger figure.');
    if (Q.length >= 4) W.push('Where you planned a stop, a trade made ' + num(C.mean(Q), 2) + ' times what it risked on average.');
    W.push('The stop table looks back: its best line is not a promise for the next trades. A stop is counted at the day’s opening price when the price jumped past it.');
    $('tj-risk-words').textContent = V.length >= 5 ? W.join(' ') : '';
  }
  function openNow() {
    var O = S.V.filter(function (z) { return !z.x.closed; }).sort(function (a, b) { return (b.b.value || b.x.basis) - (a.b.value || a.x.basis); }), tot = C.sum(O.map(function (z) { return z.b.value || z.x.basis; })), at = 0, no = 0;
    O.forEach(function (z) { if (z.t.stop && z.x.long) at += Math.max(0, ((z.b.price || z.x.avg) - z.t.stop) * (z.b.shares || z.x.held)); else no++; });
    $('tj-open').innerHTML = O.length ? '<h3>What is open now <span>' + usd(tot) + ' in ' + many(O.length, 'trade') + (at ? '; ' + usd(at) + ' would go if every stop was hit' : '') + (no ? '; ' + no + ' without a stop' : '') + '</span></h3><div class="tj-scroll" style="max-height:360px"><table class="tj-t"><thead><tr><th class="l">Symbol</th><th>Worth</th><th>Part of what is open</th><th>Result so far</th><th>S&amp;P 500</th><th>Price now</th><th>Stop</th><th>To the stop</th><th>To the target</th></tr></thead><tbody>' + O.map(function (z) {
      var p = z.b.price, d = function (v) { return p && v ? 100 * (v / p - 1) : null; };
      return '<tr class="pick" data-id="' + esc(z.t.id) + '"><th class="l">' + esc(z.t.ticker) + (z.x.long ? '' : '<small>sold short</small>') + '</th><td>' + usd(z.b.value || z.x.basis) + '</td><td>' + num(100 * (z.b.value || z.x.basis) / tot, 0) + '%</td><td class="' + cls(p ? z.b.all : null) + '">' + usd(p ? z.b.all : null, 1) + '<small>' + pc(p ? z.b.allPct : null) + '</small></td><td>' + pc(z.b.spxPct) + '</td><td>' + price(p) + '</td><td>' + (z.t.stop ? price(z.t.stop) : 'none') + '</td><td>' + pc(d(z.t.stop)) + '</td><td>' + pc(d(z.t.target)) + '</td></tr>';
    }).join('') + '</tbody></table></div>' : '';
  }
  function falls() {
    var s = S.st, K = s.dayKeys, run = 0, top = 0, D = s.dayVals.map(function (v) { run += v; top = Math.max(top, run); return run - top; }); if (D.length < 2) return none('tj-dd', 'Starts with two sales', 90);
    var b = box('tj-dd', 220), W = b[1], lo = Math.min(-1, low(D)), t0 = C.ms(K[0]), t1 = C.ms(K[K.length - 1]), X = function (d) { return 58 + (W - 70) * (C.ms(d) - t0) / (t1 - t0 || 1); }, Y = function (v) { return 10 + 176 * v / (lo * 1.08); }, g = '', pa = 'M' + f1(X(K[0])) + ' ' + f1(Y(0));
    ticks(lo, 0, 4).forEach(function (v) { g += hl(Y(v), 58, W - 12, v === 0 ? 'z' : 'g') + txt(53, Y(v) + 4, short(v), ' text-anchor="end"'); });
    D.forEach(function (v, i) { if (i) pa += 'L' + f1(X(K[i])) + ' ' + f1(Y(D[i - 1])); pa += 'L' + f1(X(K[i])) + ' ' + f1(Y(v)); });
    g += '<path d="' + pa + 'L' + f1(X(K[K.length - 1])) + ' ' + f1(Y(0)) + 'Z" fill="' + DN + '" opacity=".55"/>'; D.forEach(function (v, i) { g += rect(X(K[i]) - 4, 10, 8, 186, 'transparent', tipA('<b>' + day(K[i]) + '</b><br>' + (v < -0.005 ? usd(-v) + ' below the best point' : 'at a new high'))); });
    b[0].innerHTML = g + xDates(K, X, 214, W);
  }
  function otherOrder() {
    var V = S.st.list, R = C.orders(ended(V).map(function (z) { return z.x.net; })); $('tj-ord-sub').textContent = R ? '2,000 tries' : ''; if (!R) return none('tj-ord', 'Starts with eight closed trades', 90);
    var b = box('tj-ord', 220), W = b[1], F = R.fan, n = F.length - 1, me = 0, mine = [0].concat(V.map(function (z) { return me += z.x.net; })), p = pad(Math.min(low(mine), low(F.map(function (f) { return f[0]; }))), Math.max(high(mine), high(F.map(function (f) { return f[4]; })))), X = function (i) { return 58 + (W - 70) * i / n; }, Y = function (v) { return 10 + 184 * (p[1] - v) / (p[1] - p[0]); }, g = '';
    var band = function (a, c, o) { return '<path d="' + F.map(function (f, i) { return (i ? 'L' : 'M') + f1(X(i)) + ' ' + f1(Y(f[c])); }).join('') + F.map(function (_, i) { i = n - i; return 'L' + f1(X(i)) + ' ' + f1(Y(F[i][a])); }).join('') + 'Z" fill="' + BLUE + '" opacity="' + o + '"/>'; };
    ticks(p[0], p[1], 4).forEach(function (v) { g += hl(Y(v), 58, W - 12, v === 0 ? 'z' : 'g') + txt(53, Y(v) + 4, short(v).replace('+', ''), ' text-anchor="end"'); });
    b[0].innerHTML = g + band(0, 4, 0.18) + band(1, 3, 0.28) + '<path d="' + mine.map(function (v, i) { return (i ? 'L' : 'M') + f1(X(i)) + ' ' + f1(Y(v)); }).join('') + '" fill="none" stroke="' + INK + '" stroke-width="2"/>' + txt(58, 214, W < 480 ? 'white: as it happened; light: 90 of 100 tries' : 'white: as it happened; strong blue: half of all tries; light: 90 of 100');
  }
  function against() {
    var M = S.st.list.filter(function (z) { return z.b.worst != null; }); if (M.length < 3) return none('tj-mae', 'Starts with three closed trades that have prices', 90);
    var b = box('tj-mae', 260), W = b[1], w0 = Math.min(-5, Math.max(-80, low(M.map(function (z) { return z.b.worst; })))) * 1.06, r = M.map(function (z) { return z.x.pct; }).sort(function (a, c) { return a - c; }), p = pad(Math.min(0, r[0]), Math.max(0, M.length > 30 ? C.quant(r, 0.98) : r[r.length - 1])), X = function (v) { return 46 + (W - 60) * Math.min(1, Math.max(0, v / w0)); }, Y = function (v) { return 10 + 206 * (p[1] - Math.min(p[1], v)) / (p[1] - p[0]); }, g = '';
    ticks(p[0], p[1], 5).forEach(function (v) { g += hl(Y(v), 46, W - 12, v === 0 ? 'z' : 'g') + txt(41, Y(v) + 4, num(v, 0) + '%', ' text-anchor="end"'); }); ticks(w0, 0, W < 480 ? 4 : 6).forEach(function (v) { g += txt(X(v), 234, num(v, 0) + '%', ' text-anchor="middle"'); });
    M.forEach(function (z) { g += dot(X(Math.min(0, z.b.worst)), Y(z.x.pct), 5, tint(z.x.net), ' fill-opacity=".8" data-id="' + esc(z.t.id) + '"' + tipA(tipOf(z) + '<br>worst point ' + pc(z.b.worst) + ' on ' + day(z.b.worstDay))); });
    b[0].innerHTML = g + txt(W - 12, 252, 'worst point during the trade, deeper to the right', ' text-anchor="end"');
  }
  function stopTable() {
    var T = C.stops(ended(S.V), S.px);
    $('tj-stops').innerHTML = !T ? '<p class="tj-note" style="padding:12px">Starts with five closed trades that have prices.</p>' : '<table class="tj-t"><thead><tr><th class="l">Stop</th><th>Profit</th><th>Change</th><th>Trades stopped</th><th>Deepest fall, trade by trade</th></tr></thead><tbody>' + T.rows.map(function (r) { var d = r[1] - T.rows[0][1]; return '<tr' + (r[0] ? '' : ' class="bench"') + '><th class="l">' + (r[0] ? r[0] + '% below the buy' : 'As you traded') + '</th><td class="' + cls(r[1]) + '">' + usd(r[1], 1) + '</td><td class="' + cls(d) + '">' + (r[0] ? usd(d, 1) : '') + '</td><td>' + (r[0] ? r[2] + ' of ' + T.n : '') + '</td><td>' + usd(-r[3]) + '</td></tr>'; }).join('') + '</tbody></table>';
  }
  function score() {
    var r = C.score(S.V), w = $('tj-score'); if (r.need) { w.innerHTML = '<p class="tj-note" style="font-size:13px">The score starts after ten closed trades. ' + many(r.need, 'more is', 'more are') + ' needed.</p>'; return; }
    var L = C.scoreLine(S.V), W = 420, lab = r.total >= 75 ? 'strong' : r.total >= 55 ? 'good' : r.total >= 40 ? 'mixed' : 'weak', Y = function (v) { return 92 - 0.8 * v; }, xy = L.map(function (p, i) { return (i ? 'L' : 'M') + f1(30 + (W - 40) * (L.length > 1 ? i / (L.length - 1) : 1)) + ' ' + f1(Y(p[1])); }).join('');
    var shown = function (p) { return p.v == null ? (p.id === 'pf' ? 'no losses' : 'no prices') : p.id === 'pf' ? '$' + num(p.v, 2) + ' for each $1' : p.id === 'spx' ? pc(p.v) + ' a trade' : p.id === 'one' ? num(Math.max(0, p.v), 0) + '%' : num(p.v, 2) + ' times'; };
    w.innerHTML = '<div class="tj-scor"><div><span class="big" style="color:' + (r.total >= 55 ? UP : r.total >= 40 ? GOLD : DN) + '">' + r.total + '</span> <span class="mut">of 100, ' + lab + ', from ' + many(r.n, 'trade') + '</span></div>' + (L.length > 2 ? '<svg class="tj-svg" style="width:min(440px,100%);height:110px" viewBox="0 0 ' + W + ' 110">' + [0, 50, 100].map(function (v) { return hl(Y(v), 30, W - 10) + txt(25, Y(v) + 4, String(v), ' text-anchor="end"'); }).join('') + '<path d="' + xy + '" fill="none" stroke="' + BLUE + '" stroke-width="2"/>' + txt(W - 10, 107, 'after each trade, from the tenth', ' text-anchor="end"') + '</svg>' : '') + '</div>' + r.parts.map(function (p) { return '<div class="tj-part"><span>' + esc(p.name) + ' <span class="mut">' + shown(p) + '</span></span><i><u style="width:' + f1(p.pts == null ? 0 : 5 * p.pts) + '%"></u></i><b>' + (p.pts == null ? '–' : num(p.pts, 0)) + '</b></div>'; }).join('') + '<p class="tj-note">The score is JustHodl’s own, five parts of up to 20 points. A few trades can move it a lot, so watch the line more than the number.</p>';
  }
  function method() {
    $('tj-method').innerHTML = '<ul>' + [
      'Private: your trades are kept in your own account behind the sign-in, apart from the public pages, and nobody else can open them. A broker’s file is read inside your browser; only its buys and sales go into your journal, and an account number is cut to its last four digits.',
      'JustHodl never asks for your broker’s sign-in and is not connected to it. To add new trades, load a newer file: lines it already has are skipped.',
      'A trade runs from the first buy until nothing is left. Buying more or selling a part stays inside the same trade, at the average price paid. Results are after the fees you typed or the file holds.',
      'The S&P 500 beside each trade is the same dollars, in on the day you bought and out on the day you sold, at closing prices of SPY. Dividends are left out on both sides. A trade that starts and ends on one day shows no move for the index.',
      'A price that was never traded that day is pointed out when you open the trade. A later stock split is found from the price and taken into account.',
      'The worst point uses each day’s low and starts the day after you bought, because the order of prices inside that day is not known.',
      'What the engines said comes from the calls they logged at the time, never from what they would say today. Their record of single names is young. Most of them have not shown that they beat the index, so agreement is not proof.',
      'Options, dividends, interest and transfers in a file are counted, named and left out.',
      'Every save keeps the journal as it was before, so a mistake can be put right. “Save a copy” gives you the whole journal as a file.'].map(function (s) { return '<li>' + esc(s) + '</li>'; }).join('') + '</ul>';
  }
  function safe(L) { L.forEach(function (f) { try { f(); } catch (e) { if (window.console) console.error('trading journal', f.name, e); window.__tjErr = (window.__tjErr || []).concat(f.name + ': ' + e.message); } }); }
  function show() {
    var any = S.Z.length > 0; $('tj-all').hidden = !any; $('tj-do').hidden = !any; $('tj-test').hidden = !S.test;
    status(any ? many(S.Z.length, 'trade') + ' in your journal' + (S.doc.updated_at ? ', last change ' + day(String(S.doc.updated_at).slice(0, 10)) : '') + (S.spy ? '. Prices to ' + day(S.spy[S.spy.length - 1][0]) : '') : 'Your journal is open and empty.');
    if (any) { $('tj-empty').innerHTML = ''; pick(); safe([filters, results, calendar, trades, market, said, habits, where, time, risk, score]); } else empty();
    document.documentElement.setAttribute('data-tj-ready', String(S.Z.length));
  }

  /* ---------- an empty journal ---------- */
  var WHERE = [['Robinhood', 'Account, then Reports and statements, then Reports. Ask for a CSV of your account activity.'], ['Fidelity', 'Activity & Orders, then History. Pick the dates and download as CSV.'], ['Charles Schwab', 'Accounts, then History. Pick the dates and export as CSV.'], ['Webull', 'In the computer app: Account, then Orders, then Export.'], ['E*TRADE', 'Accounts, then Transactions. Pick the dates and download.'], ['Interactive Brokers', 'Performance & Reports, then Statements, Activity. Choose CSV.'], ['Coinbase', 'Your profile, then Statements or Documents. Make a CSV of all transactions.'], ['Kraken', 'Documents, then create an export of Trades as CSV.'], ['Another one', 'Look for History, Activity or Transactions, and a CSV or Export button. Any file with a date, symbol, buy or sell, quantity and price works.']];
  function places() { return '<details><summary style="cursor:pointer;color:var(--acc);font-size:13px;margin-top:10px">Where to find the file</summary><div class="tj-where">' + WHERE.map(function (w) { return '<div><b>' + esc(w[0]) + '</b>' + esc(w[1]) + '</div>'; }).join('') + '</div><p class="tj-note">Menus move around, so look for the same words nearby. Choose the longest period offered, so that every sale has its purchase.</p></details>'; }
  function empty() {
    if ($('tj-empty').firstChild) return;
    $('tj-empty').innerHTML = '<div class="tj-panel"><h3 style="font-size:18px">Your journal is empty. There are two ways to start.</h3><p class="tj-note" style="font-size:13.5px;color:var(--tx2)">With the first trade this page shows your profit beside the same dollars in the S&amp;P 500, a calendar of your days, and what JustHodl’s engines said the day you bought. Habits, risk and a score follow as trades close.</p></div><div class="tj-empty"><div class="tj-panel"><h3>1. Type a trade</h3><p class="tj-note" style="margin:0 0 12px">A symbol, a day, how many and at what price. A stop, a reason and a rating are up to you.</p><button type="button" class="tj-b main" data-do="add">Add your first trade</button></div><div class="tj-panel"><h3>2. Load a file from your broker</h3><p class="tj-note" style="margin:0 0 12px">Years of trades in one go, from any broker or crypto exchange that lets you download your history as CSV. You see everything before it is saved.</p><button type="button" class="tj-b main" data-do="file">Choose a file</button>' + places() + '</div></div>';
  }

  /* ---------- typing a trade ---------- */
  var DEC = 'inputmode="decimal" autocomplete="off"';
  function field(id, label, type, more, note, wide) { return '<label' + (wide ? ' class="' + wide + '"' : '') + '><span>' + label + '</span><input id="tj-i-' + id + '" type="' + type + '" ' + (more || '') + '><small id="tj-n-' + id + '">' + (note || '') + '</small></label>'; }
  function val(id) { var e = $('tj-i-' + id); return e ? e.value.trim() : ''; }
  function opts(id, L) { return '<datalist id="' + id + '">' + L.map(function (s) { return '<option value="' + esc(s) + '">'; }).join('') + '</datalist>'; }
  function add(t) {
    var w = $('tj-add'), L = t ? C.legs(t) : null, one = L && L[0], out = L && L.length === 2 && L[1].s !== one.s ? L[1] : null, several = L && (L.length > 2 || L.length === 2 && (!out || Math.abs(out.q - one.q) > 1e-9)), fixed = several || t && t.source === 'file', max = 'max="' + today() + '"';
    closeAll(); w.hidden = false; S.edit = t || null;
    var buy = '<label><span>What</span><select id="tj-i-kind"><option value="stock">Stock or ETF</option><option value="coin">Crypto coin</option></select><small></small></label><label><span>Direction</span><select id="tj-i-dir"><option value="LONG">Bought</option><option value="SHORT">Sold short</option></select><small></small></label>' +
      field('sym', 'Symbol', 'text', 'maxlength="20" autocapitalize="characters" autocomplete="off" spellcheck="false" placeholder="NVDA or BTC"') + field('d', 'Day', 'date', max) + field('q', 'How many', 'text', DEC + ' placeholder="10"', 'or the amount, like $500') + field('p', 'Price each', 'text', DEC) + field('f', 'Fees', 'text', DEC + ' placeholder="0"') + field('t', 'Time, if you know it', 'time') +
      '<div class="w4 tj-sell"><label class="tj-lab" style="display:flex;gap:8px;align-items:center;font-size:13.5px;color:var(--tx)"><input type="checkbox" id="tj-i-sold" style="width:20px;min-height:20px"> <span style="margin:0">I have sold it all</span></label><div class="tj-form" id="tj-soldbox" style="margin-top:10px" hidden>' + field('d2', 'Day sold', 'date', max) + field('p2', 'Price each', 'text', DEC) + field('f2', 'Fees', 'text', DEC + ' placeholder="0"') + '</div></div>';
    w.innerHTML = '<h3>' + (t ? 'Change ' + esc(t.ticker) : 'Add a trade') + '</h3><div class="tj-form">' + (fixed ? '<p class="tj-note w4" style="margin:0">' + (t.source === 'file' ? 'The buys and sales of this trade come from a file.' : 'This trade has several buys and sales.') + ' Change what you write about it here. New ones go in with “Add a sale” or “Buy more” on the trade.</p>' : buy) +
      field('stop', 'Stop', 'text', DEC, 'the price at which you get out') + field('target', 'Target', 'text', DEC, 'the price you hope for') + field('setup', 'Setup', 'text', 'maxlength="60" list="tj-dl-setup" placeholder="Breakout, dip, earnings…"') + field('tags', 'Tags', 'text', 'placeholder="AI, long term"', 'with commas between') + field('sigs', 'JustHodl signal you used', 'text', 'list="tj-dl-sig" placeholder="Buy checklist"', 'if any', 'w2') + field('mist', 'Mistakes', 'text', 'list="tj-dl-mist" placeholder="Sold too early"', 'if any, with commas between', 'w2') +
      '<label class="w4"><span>Why this trade</span><textarea id="tj-i-why" maxlength="4000"></textarea></label><label class="w4"><span>What it taught you</span><textarea id="tj-i-les" maxlength="4000"></textarea></label><div class="w4 tj-lab">Your rating of how well you traded it <span class="tj-stars" id="tj-rate" data-n="' + (t && t.rating || 0) + '">' + [1, 2, 3, 4, 5].map(function (n) { return '<button type="button" data-star="' + n + '" aria-label="' + n + ' of 5">★</button>'; }).join('') + '</span></div></div>' +
      opts('tj-dl-setup', uniq(S.Z.map(function (z) { return z.t.setup; }).concat(['Breakout', 'Buying a dip', 'Earnings', 'Trend', 'Value', 'News', 'Long-term hold']))) + opts('tj-dl-sig', ['Buy checklist', 'Best trades', 'Picking models', 'Combined score', 'Booms and busts ahead', 'Smart money footprints', 'Risk on, risk off', 'My own indicators', 'Season', 'Ways to invest']) + opts('tj-dl-mist', ['Sold too early', 'Sold too late', 'Too large', 'No plan', 'Chased a jump', 'Moved my stop', 'Listened to a tip']) +
      '<div class="tj-do"><button type="button" class="tj-b main" data-save>' + (t ? 'Save the changes' : 'Save this trade') + '</button><button type="button" class="tj-b" data-close>Close</button></div><div id="tj-add-say" class="tj-note" role="alert" style="color:#ffb86b;font-size:13px"></div>';
    var set = function (k, v) { var e = $('tj-i-' + k); if (e && v != null) e.value = v; };
    if (t) {
      if (!fixed) { set('kind', t.kind === 'coin' ? 'coin' : 'stock'); set('dir', t.direction === 'SHORT' ? 'SHORT' : 'LONG'); set('sym', t.ticker); set('d', one.d); set('q', one.q); set('p', one.p); set('f', one.f || ''); set('t', (one.t || '').slice(0, 5)); if (out) { $('tj-i-sold').checked = true; $('tj-soldbox').hidden = false; set('d2', out.d); set('p2', out.p); set('f2', out.f || ''); } }
      set('stop', t.stop); set('target', t.target); set('setup', t.setup); set('tags', (t.tags || []).join(', ')); set('sigs', (t.signals_used || []).join(', ')); set('mist', (t.mistakes || []).join(', ')); set('why', t.thesis); set('les', t.lesson);
    } else set('d', today());
    star(); w.scrollIntoView({ block: 'start' }); var f = $('tj-i-sym') || $('tj-i-why'); if (f) f.focus({ preventScroll: true });
    w.oninput = w.onchange = function (e) { var id = e.target.id; if (id === 'tj-i-sold') $('tj-soldbox').hidden = !e.target.checked; if (/-(sym|kind|d|d2|p|p2|q)$/.test(id)) check(); };
  }
  function star() { var w = $('tj-rate'); if (!w) return; var n = +w.getAttribute('data-n'); [].forEach.call(w.children, function (b, i) { b.className = i < n ? 'on' : ''; }); }
  function closeAll() { ['tj-add', 'tj-file'].forEach(function (i) { $(i).hidden = true; $(i).innerHTML = ''; }); S.file = null; }
  function typedKey() { var s = val('sym').toUpperCase(), k = val('kind') === 'coin' ? C.coinOf(s).sym + '-USD' : s.replace(/\./g, '-'); return s && /^[A-Z0-9][A-Z0-9.\-]{0,19}$/.test(k) ? k : ''; }
  /* what the symbol traded at on that day, next to the price he types */
  var ct;
  function check() {
    clearTimeout(ct); ct = setTimeout(function () {
      var k = typedKey(); if (!k) return;
      getPx(k).then(function (B) {
        var n = $('tj-n-sym'); if (!n || typedKey() !== k) return;
        n.className = B ? '' : 'warn'; n.textContent = B ? 'last close ' + price(B[B.length - 1][4]) + ', ' + day(B[B.length - 1][0]) : 'No prices found for it. Check the letters; you can still save it.';
        [['d', 'p'], ['d2', 'p2']].forEach(function (x) {
          var d = val(x[0]), e = $('tj-n-' + x[1]); if (!e || !d || !B) return;
          var i = C.at(B, d), p = C.num(val(x[1])); if (i < 0) { e.textContent = 'prices start on ' + day(B[0][0]); return; }
          var r = B[i], f = p ? C.factor(B, r[0], p) : 1; e.className = p && f == null ? 'warn' : '';
          e.textContent = (r[0] === d ? '' : day(r[0], false) + ': ') + 'traded from ' + price(r[3]) + ' to ' + price(r[2]) + (p && f == null ? '. Is your price right?' : f && f !== 1 ? ', after a later split of ' + num(f < 1 ? 1 / f : f, 0) + ' to 1' : '');
          if (!p) e.insertAdjacentHTML('beforeend', ' <button type="button" class="tj-b sm" data-use="' + x[1] + '" data-v="' + r[4] + '" style="min-height:26px;padding:2px 8px;margin-top:3px">Use the close</button>');
        });
        var q = val('q'), p = C.num(val('p')), v = C.num(q); if (p && v) $('tj-n-q').textContent = /^\$/.test(q) ? qty(v / p) + ' at that price' : usd(v * p) + ' in all';
      });
    }, 350);
  }
  function list(s, n) { var a = s.split(',').map(function (x) { return x.trim(); }); return a.filter(function (x, i) { return x && a.indexOf(x) === i; }).slice(0, n); }
  function saveForm() {
    var t = S.edit, bad = function (m, id) { $('tj-add-say').textContent = m; var e = id && $('tj-i-' + id); if (e) e.focus(); }, o = t ? fresh(t) : { source: 'typed', kind: 'stock', direction: 'LONG' };
    if ($('tj-i-sym')) {
      var coin = val('kind') === 'coin', s = val('sym').toUpperCase(), d = val('d'), p = C.num(val('p')), q = C.num(val('q')), dir = val('dir') === 'SHORT' ? 'SHORT' : 'LONG', was = t ? C.legs(t)[0].i : 'in'; if (coin) s = C.coinOf(s).sym;
      if (!/^[A-Z0-9][A-Z0-9.\-]{0,19}$/.test(s)) return bad('Type the symbol, like NVDA.', 'sym');
      if (!d || d > today()) return bad('Pick the day you bought. It can’t be in the future.', 'd');
      if (!(p > 0)) return bad('Type the price you paid for one.', 'p');
      if (!(q > 0)) return bad('Type how many you bought, or the amount with a $ in front.', 'q');
      if (/^\$/.test(val('q'))) q = +(q / p).toPrecision(12);
      if (t && (s !== t.ticker || d !== C.legs(t)[0].d)) delete o.said;
      o.ticker = s; o.kind = coin ? 'coin' : 'stock'; o.direction = dir; o.fills = [{ i: was !== 'in' ? was : 'h' + C.hash(s + d + p + q + Date.now()), d: d, s: dir === 'LONG' ? 'B' : 'S', q: q, p: p, f: Math.abs(C.num(val('f')) || 0) }]; if (val('t')) o.fills[0].t = val('t');
      if ($('tj-i-sold').checked) {
        var d2 = val('d2'), p2 = C.num(val('p2')); if (!d2 || d2 > today() || d2 < d) return bad('Pick the day you sold: on or after the day you bought, and not in the future.', 'd2');
        if (!(p2 > 0)) return bad('Type the price you sold at.', 'p2');
        o.fills.push({ i: 'h' + C.hash(s + d2 + p2 + q + Date.now() + 's'), d: d2, s: dir === 'LONG' ? 'S' : 'B', q: q, p: p2, f: Math.abs(C.num(val('f2')) || 0) });
      }
    }
    var st = val('stop'), tg = val('target'); if (st && !(C.num(st) > 0)) return bad('The stop is a price.', 'stop'); if (tg && !(C.num(tg) > 0)) return bad('The target is a price.', 'target');
    o.stop = st ? C.num(st) : null; o.target = tg ? C.num(tg) : null; o.setup = val('setup'); o.tags = list(val('tags'), 12); o.signals_used = list(val('sigs'), 20); o.mistakes = list(val('mist'), 12); o.thesis = val('why'); o.lesson = val('les'); o.rating = +$('tj-rate').getAttribute('data-n') || null;
    busy(true);
    snapshot(o).then(function () { return save({ put: [o] }); }).then(function () { closeAll(); say(esc(o.ticker) + (t ? ' is changed.' : ' is in your journal.')); window.scrollTo(0, 0); }).catch(function (e) { bad(e.message); }).then(function () { busy(false); });
  }
  function busy(on) { [].forEach.call(document.querySelectorAll('[data-save],[data-load],[data-part-go]'), function (b) { b.disabled = on; }); }
  /* a trade entered within three days of the buy also keeps what the engines say about the name right now */
  function snapshot(o) {
    var d = o.fills[0].d, T = o.ticker, got = [], one = function (u, f) { return json(u).then(f).catch(function () { }); }; if (o.said || C.days(d, today()) > 3) return Promise.resolve();
    var all = [one('/data/risk-on-off.json', function (j) { got.push({ e: 'Risk on, risk off', s: (j.call.state === 'on' ? 'risk on' : 'risk off') + ', ' + j.call.on + ' of ' + j.call.of + ' votes for risk on' }); })];
    if (o.kind !== 'coin') {
      all.push(one('/data/stock-signals/t/' + T + '.json', function (j) { (j.signals || []).slice(0, 6).forEach(function (x) { got.push({ e: String(x.label || x.key).slice(0, 40), s: String(x.line || '').slice(0, 140), g: x.tone }); }); }));
      all.push(one('/data/smart-money-footprints/t/' + T + '.json', function (j) { if (ok(j.score)) got.push({ e: 'Smart money footprints', s: 'score ' + num(j.score, 0) + (j.verdict ? ', ' + String(j.verdict).toLowerCase() : '') }); }));
    }
    return Promise.race([Promise.all(all), new Promise(function (r) { setTimeout(r, 5000); })]).then(function () { if (got.length) o.said = { at: new Date().toISOString().slice(0, 16), list: got.slice(0, 10) }; });
  }

  /* ---------- a broker's file ---------- */
  var ROLE = [['date', 'Day'], ['symbol', 'Symbol'], ['side', 'Buy or sell'], ['qty', 'How many'], ['price', 'Price each'], ['amount', 'Total amount'], ['fee', 'Fees'], ['status', 'Filled or not'], ['time', 'Time'], ['acct', 'Account']];
  function filePanel() {
    closeAll(); var w = $('tj-file'); w.hidden = false;
    w.innerHTML = '<h3>Load a file from your broker</h3><input type="file" id="tj-up" accept=".csv,.txt,.tsv,text/csv" hidden><div class="tj-drop" id="tj-drop" role="button" tabindex="0"><b>Choose the CSV file</b><br>or drop it here. It is read on your device; nothing is saved before you say so.</div>' + places() + '<div id="tj-prev"></div><div class="tj-do"><button type="button" class="tj-b" data-close>Close</button></div>';
    w.scrollIntoView({ block: 'start' }); var d = $('tj-drop'), u = $('tj-up');
    d.onclick = function () { u.click(); }; d.onkeydown = function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); u.click(); } }; u.onchange = function () { if (u.files[0]) take(u.files[0]); u.value = ''; };
    d.ondragover = function (e) { e.preventDefault(); d.className = 'tj-drop over'; }; d.ondragleave = function () { d.className = 'tj-drop'; }; d.ondrop = function (e) { e.preventDefault(); d.className = 'tj-drop'; if (e.dataTransfer.files[0]) take(e.dataTransfer.files[0]); };
  }
  function problem(s) { $('tj-prev').innerHTML = '<p class="tj-msg bad">' + esc(s) + '</p>'; }
  function take(f) { if (f.size > 25e6) return problem('This file is larger than 25 MB. Ask for a shorter period.'); var r = new FileReader(); r.onload = function () { text(String(r.result), f.name); }; r.onerror = function () { problem('The file could not be read.'); }; r.readAsText(f); }
  function broker(n) { var m = /(robinhood|fidelity|schwab|webull|e-?trade|interactive|ibkr|coinbase|kraken|binance|gemini|crypto\.com|sofi|moomoo|tastytrade|vanguard|merrill|trading ?212|etoro|bybit|okx|kucoin)/i.exec(n || ''); return m ? m[1].charAt(0).toUpperCase() + m[1].slice(1).toLowerCase() : ''; }
  function text(s, name) {
    var f = C.open(s, name); if (f.bad) return problem(f.bad);
    var k = C.hash(f.head.join('|')), m = (S.doc.prefs && S.doc.prefs.maps || {})[k]; S.file = { f: f, name: broker(name) || 'My broker', file: name, key: k };
    if (m) { f.map = m.map; f.kind = m.kind; f.order = m.order; S.file.name = m.name || S.file.name; f.sure = true; }
    preview();
  }
  function preview() {
    var F = S.file, f = F.f, r = C.fills(f, F.name), m = F.m = C.merge(S.doc.trades, r.fills), T = m.put.map(function (t) { return { t: t, x: C.derive(t) }; }), open = T.filter(function (z) { return !z.x.closed; }).length, net = C.sum(T.map(function (z) { return z.x.net; })), D = r.fills.map(function (x) { return x.d; }).sort(), L = Object.keys(r.left).sort(function (a, b) { return r.left[b] - r.left[a]; }), P = $('tj-prev'), orph = {};
    m.orphans.forEach(function (o) { orph[o.sym] = 1; }); orph = Object.keys(orph);
    var sel = function (k, l) { var v = k === 'fee' ? (f.map.fees || [])[0] : f.map[k]; return '<label><span>' + l + '</span><select data-map="' + k + '"><option value="">not in the file</option>' + f.head.map(function (h, i) { return '<option value="' + i + '"' + (v === i ? ' selected' : '') + '>' + esc(h || 'Column ' + (i + 1)) + '</option>'; }).join('') + '</select></label>'; };
    var head = !r.fills.length ? '<p class="tj-msg bad">No buys or sales were found. Check below which column is which.</p>' : '<h3 style="margin-top:16px">' + (T.length ? many(T.length, 'trade') + ' to save, from ' + many(r.fills.length, 'buy or sale', 'buys and sales') : m.known ? 'Everything in this file is already in your journal' : 'No whole trade found in this file') + ' <span>' + day(D[0]) + ' to ' + day(D[D.length - 1]) + '</span></h3><div class="tj-facts"><div>New trades<b>' + m.added + '</b></div>' + (m.grown ? '<div>Trades that go on<b>' + m.grown + '</b></div>' : '') + (m.typed ? '<div>Same as ones you typed<b>' + m.typed + '</b>your words are kept</div>' : '') + '<div>Lines already in it<b>' + m.known + '</b></div><div>Still open<b>' + open + '</b></div><div>Profit on sales<b class="' + cls(net) + '">' + usd(net, 1) + '</b></div></div>';
    P.innerHTML = head + (L.length ? '<p class="tj-note"><b style="color:var(--tx2)">Left out:</b> ' + L.map(function (k) { return esc(k) + ' ' + r.left[k]; }).join(', ') + '.</p>' : '') +
      (orph.length ? '<p class="tj-msg">' + many(m.orphans.length, 'sale has', 'sales have') + ' no purchase in this file (' + esc(orph.slice(0, 8).join(', ')) + (orph.length > 8 ? ' and ' + (orph.length - 8) + ' more' : '') + '). You bought these before the file starts. Load a file that goes back further, or type those trades.</p>' : '') + r.warn.slice(0, 4).map(function (w) { return '<p class="tj-msg">' + esc(w) + '</p>'; }).join('') +
      '<div class="tj-form" style="margin:10px 0"><label class="w2"><span>Name of this account</span><input id="tj-i-acc" maxlength="24" value="' + esc(F.name) + '"><small>Keep the same name next time, so new lines join the old ones.</small></label><label><span>This file holds</span><select data-opt="kind"><option value="stock">Stocks and ETFs</option><option value="coin"' + (f.kind === 'coin' ? ' selected' : '') + '>Crypto coins</option></select></label><label><span>A day like 3/4/2026 is</span><select data-opt="order"><option value="mdy">March 4</option><option value="dmy"' + (f.order === 'dmy' ? ' selected' : '') + '>April 3</option></select></label></div>' +
      '<details' + (f.sure && r.fills.length ? '' : ' open') + '><summary style="cursor:pointer;color:var(--acc);font-size:13px">Which column is which</summary><div class="tj-form" style="margin-top:10px">' + ROLE.map(function (x) { return sel(x[0], x[1]); }).join('') + '</div></details>' +
      (T.length ? '<div class="tj-scroll" style="max-height:320px;margin-top:10px"><table class="tj-t"><thead><tr><th class="l">Symbol</th><th>Bought</th><th>Sold</th><th>How many</th><th>Average paid</th><th>Average sold</th><th>Fees</th><th>Result</th></tr></thead><tbody>' + T.slice().sort(newest).slice(0, 200).map(function (z) { return '<tr><th class="l">' + esc(z.t.ticker) + (z.x.long ? '' : '<small>sold short</small>') + '</th><td>' + day(z.x.from) + '</td><td>' + (z.x.closed ? day(z.x.to) : 'open') + '</td><td>' + qty(z.x.qty) + '</td><td>' + price(z.x.entry) + '</td><td>' + price(z.x.exit) + '</td><td>' + usd(z.x.fees) + '</td><td class="' + cls(z.x.net) + '">' + (z.x.real.length ? usd(z.x.net, 1) : '–') + '</td></tr>'; }).join('') + '</tbody></table></div><div class="tj-do"><button type="button" class="tj-b main" data-load>Save ' + many(T.length, 'trade') + ' to my journal</button></div>' : '') + '<div id="tj-file-say" class="tj-note" role="alert" style="color:#ffb86b;font-size:13px"></div>';
    P.onchange = function (e) {
      var k = e.target.getAttribute('data-map'), o = e.target.getAttribute('data-opt'), v = e.target.value;
      if (k === 'fee') f.map.fees = v === '' ? [] : [+v]; else if (k && v === '') delete f.map[k]; else if (k) f.map[k] = +v; else if (o) f[o] = v; else if (e.target.id === 'tj-i-acc') F.name = v.trim() || 'My broker'; else return;
      f.touched = 1; preview();
    };
  }
  function load() {
    var F = S.file, m = F.m, old = {}, ch = { put: m.put, drop: m.drop }; S.doc.trades.forEach(function (t) { old[t.id] = t; });
    var was = m.put.map(function (t) { return old[t.id]; }).concat(m.drop.map(function (i) { return old[i]; })).filter(Boolean).map(fresh), now = m.put.filter(function (t) { return !old[t.id]; }).map(function (t) { return t.id; });
    if (F.f.touched) { var M = Object.assign({}, S.doc.prefs && S.doc.prefs.maps || {}), K = Object.keys(M); if (K.length > 12) delete M[K[0]]; M[F.key] = { map: F.f.map, kind: F.f.kind, order: F.f.order, name: F.name }; ch.prefs = { maps: M }; }
    busy(true);
    save(ch).then(function () { S.undo = { put: was, drop: now }; closeAll(); say(many(m.put.length, 'trade') + ' saved from ' + esc(F.file || 'the file') + '. <button type="button" class="tj-b sm" data-undo>Undo this</button>'); window.scrollTo(0, 0); }).catch(function (e) { var s = $('tj-file-say'); if (s) s.textContent = e.message; }).then(function () { busy(false); });
  }

  /* ---------- one trade, one day ---------- */
  function byId(id) { return S.Z.filter(function (z) { return z.t.id === id; })[0]; }
  function facts(L) { return '<div class="tj-facts">' + L.filter(Boolean).map(function (f) { return '<div>' + esc(f[0]) + '<b class="' + (f[2] || '') + '">' + f[1] + '</b>' + (f[3] ? esc(f[3]) : '') + '</div>'; }).join('') + '</div>'; }
  function popup(h) { var D = $('tj-pop'); D.innerHTML = h; if (!D.open) { if (D.showModal) D.showModal(); else D.setAttribute('open', ''); } D.scrollTop = 0; }
  function testLine() { return S.test ? '<div class="tj-test">TEST COPY. Made-up trades, not yours.</div>' : ''; }
  function openTrade(id) {
    var z = byId(id); if (!z) return; var t = z.t, x = z.x, b = z.b, has = live(z), e = ahead(z), k = t.said && t.said.list || [], words = [t.setup].concat(t.tags || [], t.mistakes || [], t.signals_used || []).filter(Boolean); S.at = id;
    var notes = z.other ? '<p class="tj-note">The price history under these letters doesn’t match what you paid, so it is not used. It may be something else with the same letters.</p>' : b.odd.length ? '<p class="tj-note" style="color:#ffb86b">The price on ' + b.odd.map(function (d) { return day(d); }).join(', ') + ' is outside what was traded that day. Is it typed right?</p>' : b.split !== 1 ? '<p class="tj-note">There was a later split of about ' + num(b.split < 1 ? 1 / b.split : b.split, 1) + ' to 1. Prices on the chart are in today’s shares.</p>' : '';
    var calls = z.calls.slice(0, 12).map(function (c) { return '<li><b class="' + (c.s > 0 ? 'on1">▲ ' : 'off1">▼ ') + esc(c.e) + '</b> ' + (c.s > 0 ? 'liked it' : 'warned') + ' on ' + day(c.d) + (c.r != null ? '. ' + c.w + ' days later it had moved ' + pc(c.r) + (c.x != null ? ', ' + pc(c.x) + ' against its benchmark' : '') : '') + '.</li>'; }).join('');
    popup('<div class="top"><h2>' + esc(t.ticker) + ' <span class="mut" style="font-size:13px;font-weight:400">' + (x.long ? '' : 'sold short, ') + day(x.from) + (x.closed ? ' to ' + day(x.to) : ', open') + '</span></h2><button type="button" class="tj-b sm" data-pop-close>Close</button></div><div class="in">' + testLine() +
      facts([['Result', has ? arrow(b.all) + usd(b.all, 1) : '–', cls(has ? b.all : null), has ? pc(b.allPct) + ' after fees' : 'no price yet'], ['S&P 500, same days', usd(b.spx, 1), '', pc(b.spxPct)], ['Against it', usd(e, 1), cls(e)], ['Paid', price(x.entry), '', qty(x.qty) + ', ' + usd(x.bought)], x.exit ? ['Sold at', price(x.exit), '', x.closed ? 'held ' + held(x.days) : qty(x.qty - x.held) + ' sold'] : ['Price now', price(b.price), '', b.priceDay ? day(b.priceDay) : ''], ['Worst point', pc(b.worst), '', b.worstDay ? day(b.worstDay) : ''], ['Best point', pc(b.best), '', b.bestDay ? day(b.bestDay) : ''], t.stop ? ['Stop', price(t.stop)] : null, t.target ? ['Target', price(t.target)] : null, ['Fees', usd(x.fees)]]) +
      '<div class="tj-bar">' + key(BLUE, esc(t.ticker), 1) + key(INK, 'S&amp;P 500, drawn from the same point', 1) + '<span class="tj-key"><b class="on1">▲</b> bought</span><span class="tj-key"><b class="off1">▼</b> sold</span></div><svg class="tj-svg" id="tj-one" role="img" aria-label="Price during the trade"></svg>' + notes +
      '<div class="tj-two"><div><h3>What JustHodl said the day you bought</h3><ul class="tj-said"><li>' + (z.risk == null ? 'No risk call on record for that day.' : 'Risk on, risk off said <b>' + riskTag(z.risk, 1) + '</b>.') + '</li>' + (b.ma200 != null ? '<li>The price stood ' + num(Math.abs(b.ma200), 0) + '% ' + (b.ma200 >= 0 ? 'above' : 'below') + ' its 200-day average and ' + num(Math.abs(b.offHigh), 0) + '% below its high of the year.</li>' : '') + (calls || '<li>No engine had logged a call on it in the week before.</li>') + k.map(function (c) { return '<li>' + esc(c.e) + ': ' + esc(c.s) + ' <span class="mut">(kept when you saved it)</span></li>'; }).join('') + '</ul></div>' +
      '<div><h3>Your words ' + stars(t.rating) + '</h3><p class="tj-words">' + (esc(t.thesis) || '<span class="mut">No reason written.</span>') + '</p>' + (t.lesson ? '<p class="tj-words"><b style="color:var(--tx)">It taught you:</b> ' + esc(t.lesson) + '</p>' : '') + words.map(function (g) { return '<span class="tj-tag">' + esc(g) + '</span>'; }).join('') + '</div></div>' +
      '<h3>Buys and sales</h3><div class="tj-scroll" style="max-height:220px"><table class="tj-t"><thead><tr><th class="l">Day</th><th class="l"></th><th>How many</th><th>Price</th><th>Amount</th><th>Fees</th></tr></thead><tbody>' + C.legs(t).map(function (f) { return '<tr><th class="l">' + day(f.d) + (f.t ? '<small>' + esc(f.t.slice(0, 5)) + '</small>' : '') + '</th><td class="l">' + (f.s === 'B' ? '<span class="on1">▲ bought</span>' : f.s === 'S' ? '<span class="off1">▼ sold</span>' : 'split, shares added') + '</td><td>' + qty(f.q) + '</td><td>' + (f.s === 'X' ? '–' : price(f.p)) + '</td><td>' + (f.s === 'X' ? '–' : usd(f.q * f.p)) + '</td><td>' + usd(f.f || 0) + '</td></tr>'; }).join('') + '</tbody></table></div><div id="tj-partbox"></div>' +
      '<div class="tj-do">' + (x.closed ? '' : '<button type="button" class="tj-b main" data-part="out">' + (x.long ? 'Add a sale' : 'Buy back') + '</button><button type="button" class="tj-b" data-part="in">' + (x.long ? 'Buy more' : 'Sell more short') + '</button>') + '<button type="button" class="tj-b" data-edit>Change or write notes</button><a class="tj-b" style="text-decoration:none;display:inline-flex;align-items:center" href="/chart.html?symbol=' + encodeURIComponent(t.kind === 'coin' ? t.ticker + 'USD' : t.ticker) + '">Open in the chart</a><button type="button" class="tj-b bad" data-del="1">Delete</button></div><div id="tj-pop-say" class="tj-note" role="alert" style="color:#ffb86b;font-size:13px"></div></div>');
    safe([function oneChart() { chart(z); }]);
  }
  function chart(z) {
    var B = z.other ? null : S.px[z.key], x = z.x; if (!B) return none('tj-one', S.gone[z.key] === true || z.other ? 'No price history for it' : 'Prices are being read', 100);
    var a = C.at(B, x.from), e = x.closed ? C.at(B, x.to) : B.length - 1, m = Math.max(15, Math.round((e - a) * 0.25)), i0 = Math.max(0, a - m), i1 = Math.min(B.length - 1, e + m), R = B.slice(i0, i1 + 1); if (R.length < 2) return none('tj-one', 'Too few prices', 100);
    var f = C.factor(B, x.from, x.legs[0].p) || 1, avg = x.entry / f, base = B[Math.max(0, a)][4], s0 = S.spy && C.at(S.spy, x.from) >= 0 ? S.spy[C.at(S.spy, x.from)][4] : null, I = s0 ? R.map(function (b) { var j = C.at(S.spy, b[0]); return j < 0 ? null : base * S.spy[j][4] / s0; }) : [], st = (+z.t.stop || 0) / f, tg = (+z.t.target || 0) / f, all = R.map(function (b) { return b[4]; }).concat(I.filter(ok), avg), lo = low(all), hi = high(all);
    [st, tg].forEach(function (v) { if (v && v > lo * 0.75 && v < hi * 1.25) all.push(v); });
    var p = pad(low(all), high(all)), b = box('tj-one', 300), W = b[1], X = function (i) { return 62 + (W - 76) * i / (R.length - 1); }, Y = function (v) { return 8 + 232 * (p[1] - v) / (p[1] - p[0]); }, g = '', line = function (V) { var o = '', pen = 'M'; V.forEach(function (v, i) { if (!ok(v)) { pen = 'M'; return; } o += pen + f1(X(i)) + ' ' + f1(Y(v)); pen = 'L'; }); return o; };
    g += rect(X(Math.max(0, a - i0)), 8, X(e - i0) - X(Math.max(0, a - i0)), 232, '#10182c');
    ticks(p[0], p[1], 5).forEach(function (v) { g += hl(Y(v), 62, W - 14) + txt(57, Y(v) + 4, price(v), ' text-anchor="end"'); });
    [[avg, 'paid', '#a6acb8'], [st, 'stop', DN], [tg, 'target', UP]].forEach(function (l) { if (l[0] && l[0] >= p[0] && l[0] <= p[1]) g += '<line x1="62" x2="' + (W - 14) + '" y1="' + f1(Y(l[0])) + '" y2="' + f1(Y(l[0])) + '" stroke="' + l[2] + '" stroke-dasharray="5 4"/>' + txt(W - 16, Y(l[0]) - 4, l[1], ' text-anchor="end"'); });
    if (I.length) g += '<path d="' + line(I) + '" fill="none" stroke="' + INK + '" stroke-width="1.3" opacity=".8"/>';
    g += '<path d="' + line(R.map(function (b) { return b[4]; })) + '" fill="none" stroke="' + BLUE + '" stroke-width="2.2"/>';
    /* his rule: marks never stand on a line, so they have a strip of their own under it */
    g += rect(62, 246, W - 76, 20, '#0f1116', ' rx="3"');
    x.legs.forEach(function (l) { var i = C.at(B, l.d) - i0; if (i < 0 || i >= R.length) return; var up = l.s === 'B'; g += vl(X(i), 8, 246) + '<text x="' + f1(X(i)) + '" y="261" text-anchor="middle" style="fill:' + (up ? UP : DN) + ';font-size:13px"' + tipA((up ? 'Bought ' : 'Sold ') + qty(l.q) + ' at ' + price(l.p) + '<br>' + day(l.d)) + '>' + (up ? '▲' : '▼') + '</text>'; });
    b[0].innerHTML = g + xDates(R.map(function (b) { return b[0]; }), function (d) { return X(Math.max(0, C.at(R, d))); }, 288, W);
    b[0].onpointermove = function (ev) { if (near(ev, '[data-tip]')) return; var q = b[0].getBoundingClientRect(), i = Math.max(0, Math.min(R.length - 1, Math.round(((ev.clientX - q.left) * W / q.width - 62) / (W - 76) * (R.length - 1)))); tipAt(ev, '<b>' + day(R[i][0]) + '</b><br>' + esc(z.t.ticker) + ' ' + price(R[i][4]) + ' (' + pc(100 * (R[i][4] / avg - 1)) + ' from what you paid)' + (ok(I[i]) ? '<br>S&amp;P 500 ' + pc(100 * (I[i] / base - 1)) : '')); };
  }
  function part(way) {
    var x = byId(S.at).x; S.way = way;
    $('tj-partbox').innerHTML = '<div class="tj-sell"><div class="tj-form">' + field('pd', 'Day', 'date', 'max="' + today() + '" value="' + today() + '"') + field('pq', 'How many', 'text', DEC + (way === 'out' ? ' value="' + x.held + '"' : ''), way === 'out' ? 'you hold ' + qty(x.held) : '') + field('pp', 'Price each', 'text', DEC) + field('pf', 'Fees', 'text', DEC + ' placeholder="0"') + '</div><div class="tj-do"><button type="button" class="tj-b main" data-part-go>Save</button></div></div>'; $('tj-i-pp').focus();
  }
  function partGo() {
    var z = byId(S.at), t = fresh(z.t), d = val('pd'), q = C.num(val('pq')), p = C.num(val('pp')), last = t.fills[t.fills.length - 1].d, m = function (s, i) { $('tj-pop-say').textContent = s; if (i) $('tj-i-' + i).focus(); };
    if (!d || d > today() || d < last) return m('Pick a day on or after ' + day(last) + ', not in the future.', 'pd');
    if (!(q > 0)) return m('Type how many.', 'pq');
    if (S.way === 'out' && q > z.x.held * 1.000001) return m('You hold only ' + qty(z.x.held) + '.', 'pq');
    if (!(p > 0)) return m('Type the price.', 'pp');
    t.fills = t.fills.concat([{ i: 'h' + C.hash(t.ticker + d + q + p + Date.now()), d: d, s: (S.way === 'out') === z.x.long ? 'S' : 'B', q: q, p: p, f: Math.abs(C.num(val('pf')) || 0) }]);
    busy(true); save({ put: [t] }).then(function () { openTrade(t.id); }).catch(function (e) { m(e.message); }).then(function () { busy(false); });
  }
  function openDay(d) {
    var v = S.st.byDay[d], n = (S.doc.days || {})[d] || '', B = S.V.filter(function (z) { return z.x.from === d; }), r = riskOn(d), line = function (z, w, a, c) { return '<tr class="pick" data-id="' + esc(z.t.id) + '"><th class="l">' + esc(z.t.ticker) + '</th><td class="l">' + w + '</td><td class="' + (c || '') + '">' + a + '</td></tr>'; }; S.day = d;
    popup('<div class="top"><h2>' + day(d) + '</h2><button type="button" class="tj-b sm" data-pop-close>Close</button></div><div class="in">' + testLine() + facts([['Result of the day', v ? usd(v.v, 1) : 'no sale', v ? cls(v.v) : ''], ['Sales', v ? v.n : 0], ['Trades started', B.length], ['Risk call', riskTag(r)]]) + (v || B.length ? '<div class="tj-scroll"><table class="tj-t"><tbody>' + (v ? v.l : []).map(function (z) { var s = C.sum(z.x.real.filter(function (e) { return e.d === d; }).map(function (e) { return e.v; })); return line(z, 'sold', usd(s, 1), cls(s)); }).join('') + B.map(function (z) { return line(z, z.x.long ? 'bought' : 'sold short', usd(z.x.legs[0].q * z.x.legs[0].p)); }).join('') + '</tbody></table></div>' : '') + '<h3>Your note for the day</h3><textarea class="tj-in" id="tj-i-note" maxlength="4000" placeholder="What the market did, how you felt, what you will do next time">' + esc(n) + '</textarea><div class="tj-do"><button type="button" class="tj-b main" data-note>Save the note</button></div><div id="tj-pop-say" class="tj-note" role="alert" style="color:#ffb86b;font-size:13px"></div></div>');
  }
  function closePop() { var D = $('tj-pop'); if (D.open && D.close) D.close(); else D.removeAttribute('open'); hideTip(); }
  function copy() { var b = new Blob([JSON.stringify({ about: 'JustHodl trading journal, saved ' + new Date().toISOString(), trades: S.doc.trades, days: S.doc.days || {} }, null, 1)], { type: 'application/json' }), a = document.createElement('a'); a.href = URL.createObjectURL(b); a.download = 'justhodl-trading-journal-' + today() + '.json'; document.body.appendChild(a); a.click(); a.remove(); setTimeout(function () { URL.revokeObjectURL(a.href); }, 5000); }

  /* ---------- plumbing ---------- */
  function tipAt(e, h) {
    var t = $('tj-tip'), D = $('tj-pop'), home = D.open ? D : document.body; if (t.parentNode !== home) home.appendChild(t);
    t.innerHTML = h; t.hidden = false; var w = t.offsetWidth || 200, k = t.offsetHeight || 60, x = e.clientX + 14, y = e.clientY + 14;
    if (x + w > innerWidth - 6) x = Math.max(6, e.clientX - w - 14); if (y + k > innerHeight - 6) y = Math.max(6, e.clientY - k - 14); t.style.left = x + 'px'; t.style.top = y + 'px';
  }
  /* the tip lives inside the open window while one is open, and goes back before that window is emptied */
  var TIP = document.createElement('div');
  function hideTip() { var t = $('tj-tip'); if (!t) { t = TIP; t.id = 'tj-tip'; } t.hidden = true; if (t.parentNode !== document.body) document.body.appendChild(t); }
  function tip(e) { if (!$('tj-tip')) hideTip(); var m = near(e, '[data-tip]'); if (m) return tipAt(e, m.getAttribute('data-tip')); if (!near(e, '#tj-curve,#tj-one')) $('tj-tip').hidden = true; }
  function nothing() { return { p: 'all', sym: '', side: '', st: '', tag: '', rate: '', acc: '' }; }
  function popErr(x) { var s = $('tj-pop-say'); if (s) s.textContent = x.message; }
  var ACT = {
    'data-do': function (b, v) { say(''); if (v === 'add') add(); else if (v === 'file') filePanel(); else copy(); },
    'data-save': saveForm, 'data-load': load, 'data-close': closeAll, 'data-pop-close': closePop, 'data-part-go': partGo,
    'data-more': function () { S.more = 1e9; trades(); }, 'data-f-clear': function () { S.f = nothing(); S.cal = null; show(); },
    'data-star': function (b, v) { var w = $('tj-rate'); w.setAttribute('data-n', w.getAttribute('data-n') === v ? 0 : v); star(); },
    'data-use': function (b, v) { $('tj-i-' + v).value = +(+b.getAttribute('data-v')).toPrecision(8); check(); },
    'data-cal': function (b, v) { S.cal = new Date(Date.UTC(+S.cal.slice(0, 4), +S.cal.slice(5) - 1 + +v, 1)).toISOString().slice(0, 7); calendar(); },
    'data-undo': function (b) { if (!S.undo) return; b.disabled = true; save(S.undo).then(function () { S.undo = null; say('Undone. Your journal is as it was.'); }).catch(function (x) { say(esc(x.message), 1); }); },
    'data-part': function (b, v) { part(v); }, 'data-edit': function () { var z = byId(S.at); closePop(); add(z.t); },
    'data-del': function (b, v) { if (v !== 'sure') { b.setAttribute('data-del', 'sure'); b.textContent = 'Press again to delete it'; return; } b.disabled = true; var z = byId(S.at); save({ drop: [S.at] }).then(function () { S.undo = { put: [fresh(z.t)], drop: [] }; closePop(); say(esc(z.t.ticker) + ' is deleted. <button type="button" class="tj-b sm" data-undo>Undo</button>'); window.scrollTo(0, 0); }).catch(function (x) { b.disabled = false; popErr(x); }); },
    'data-note': function () { var o = {}; o[S.day] = val('note'); save({ days: o }).then(closePop).catch(popErr); }
  }, NAMED = Object.keys(ACT);
  function click(e) {
    var b = near(e, NAMED.map(function (k) { return '[' + k + ']'; }).join(',')), z;
    if (b) { var k = NAMED.filter(function (n) { return b.hasAttribute(n); })[0]; return void ACT[k](b, b.getAttribute(k)); }
    if (near(e, 'a,select,input,textarea,summary,[data-k]')) return;
    if ((z = near(e, '[data-id]'))) return openTrade(z.getAttribute('data-id'));
    if ((z = near(e, '[data-day]'))) return openDay(z.getAttribute('data-day'));
    if ((z = near(e, '[data-sym]'))) { S.f.sym = S.f.sym ? '' : z.getAttribute('data-sym'); S.cal = null; show(); }
  }
  function first() {
    build(); show(); var h = (location.hash || '').slice(1), a = (new URLSearchParams(location.search).get('add') || '').toUpperCase();
    if (h === 'add' || a) { add(); if (/^[A-Z0-9.\-]{1,20}$/.test(a)) { $('tj-i-sym').value = a; check(); } } else if (h === 'file') filePanel(); else if (h && $(h)) $(h).scrollIntoView();
    return prices();
  }
  function go() {
    method(); document.addEventListener('click', click); document.addEventListener('pointermove', tip); document.addEventListener('pointerdown', tip);
    document.addEventListener('keydown', function (e) { var r = e.key === 'Enter' && near(e, 'tr[data-id]'); if (r) openTrade(r.getAttribute('data-id')); });
    $('tj-pop').addEventListener('close', hideTip); $('tj-pop').addEventListener('click', function (e) { if (e.target === this) closePop(); });
    $('tj-filt').addEventListener('change', function (e) { var k = e.target.getAttribute('data-f'); if (k) { S.f[k] = e.target.value; S.cal = null; show(); } });
    var t, w0 = innerWidth; window.addEventListener('resize', function () { if (innerWidth === w0) return; w0 = innerWidth; clearTimeout(t); t = setTimeout(function () { if (S.doc && S.Z.length) show(); }, 200); });
    window.addEventListener('focus', function () { if (!S.doc || S.test || !$('tj-add').hidden || !$('tj-file').hidden || $('tj-pop').open || Date.now() - (S.seen || 0) < 6e4) return; S.seen = Date.now(); var v = S.doc.version; read().then(function (d) { if (d.version !== v) { build(); show(); prices(); } }).catch(function () { }); });
    S.seen = Date.now();
    read().then(first).catch(function (e) { status(e.sign ? 'Sign in to open your journal. It is private to your account.' : 'Your journal could not be opened (' + e.message + '). Try again in a minute.'); document.documentElement.setAttribute('data-tj-ready', e.sign ? 'sign' : 'error'); });
  }
  window.JHTradeJournal = { state: S, show: show, openTrade: openTrade, openDay: openDay, text: text, filePanel: filePanel, add: add, valued: valued };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', go); else go();
})();
