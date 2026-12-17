/* jh-crypto-positioning.js 1.0.2 — crypto-positioning.html. Reads data/crypto-positioning.json (justhodl-crypto-positioning)
   and data/crypto-positioning/<COIN>.json. Bitcoin first everywhere. Year-over-year view on every history chart. */
(function () {
  'use strict';
  var BASE = (typeof location !== 'undefined' && /^https?:/.test(location.protocol || '')) ? '' : '';
  var DOC_URL = BASE + '/data/crypto-positioning.json';
  var $ = function (id) { return document.getElementById(id); };
  var S = { doc: null, coin: 'BTC', metric: 'crowding', range: 'all', view: 'level', hist: {} };
  var METRICS = [
    ['crowding', 'Crowding score', 'pts', 'chg'],
    ['oi_to_mcap_pct', 'Open interest / market value', '%', 'chg'],
    ['oi_usd', 'Open interest $', '$', 'pct'],
    ['funding_ann_pct', 'Funding, a year', '%', 'chg'],
    ['perp_premium_pct', 'Futures premium', '%', 'chg'],
    ['top_ls_pos', 'Top traders long/short', 'x', 'chg'],
    ['ls_acct', 'All accounts long/short', 'x', 'chg'],
    ['taker_ratio', 'Taker buy/sell', 'x', 'chg'],
    ['korea_premium', 'Korea premium', '%', 'chg'],
    ['coinbase_premium', 'Coinbase premium', '%', 'chg'],
    ['px', 'Price', '$', 'pct']
  ];
  var RANGES = [['1y', '1Y', 365], ['3y', '3Y', 1095], ['all', 'All', 0]];
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function num(v, d) { return v == null || !isFinite(v) ? '–' : Number(v).toFixed(d == null ? 2 : d); }
  function usd(v) {
    if (v == null || !isFinite(v)) return '–';
    var a = Math.abs(v);
    return (v < 0 ? '-' : '') + '$' + (a >= 1e12 ? (a / 1e12).toFixed(2) + 'T' : a >= 1e9 ? (a / 1e9).toFixed(2) + 'B' : a >= 1e6 ? (a / 1e6).toFixed(1) + 'M' : a.toFixed(0));
  }
  function sgn(v, d, u) { return v == null || !isFinite(v) ? '–' : (v > 0 ? '+' : '') + Number(v).toFixed(d == null ? 1 : d) + (u || ''); }
  function crowdColor(s) {
    if (s == null) return 'transparent';
    if (s >= 50) return 'rgba(255,23,68,' + (0.12 + (s - 50) / 50 * 0.6).toFixed(2) + ')';
    return 'rgba(21,101,192,' + (0.12 + (50 - s) / 50 * 0.6).toFixed(2) + ')';
  }
  function pctColor(p) { return crowdColor(p); }
  function chips(id, list, cur, cb) {
    var el = $(id); if (!el) return;
    el.innerHTML = list.map(function (x) { return '<span class="cx-chip' + (x[0] === cur ? ' on' : '') + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</span>'; }).join('');
    el.onclick = function (e) { var t = e && e.target && e.target.closest ? e.target.closest('[data-k]') : null; if (t) cb(t.getAttribute('data-k')); };
  }
  function labelColor(l) { return /CROWDED|LEANING LONG/.test(l || '') ? 'var(--dn)' : /WASHED|LEANING SHORT/.test(l || '') ? '#4da3ff' : 'var(--tx2)'; }

  function tiles() {
    var cs = S.doc.coins || [];
    $('cx-tiles').innerHTML = cs.map(function (c) {
      var L = c.latest || {};
      if (c._err) return '<div class="cx-tile" data-c="' + esc(c.coin) + '"><h3>' + esc(c.coin) + '</h3><div>' + esc(c._err) + '</div></div>';
      var s = L.crowding;
      return '<div class="cx-tile' + (c.coin === 'BTC' ? ' bench' : '') + '" data-c="' + esc(c.coin) + '"><h3>' + esc(c.coin) + ' · ' + esc(L.date || '') + '</h3>' +
        '<b>' + num(s, 0) + '</b><em style="color:' + labelColor(L.crowding_label) + '">' + esc(L.crowding_label || 'not enough history') + '</em>' +
        '<div class="cx-g">' + (s == null ? '' : '<i style="left:calc(' + Math.max(0, Math.min(100, s)) + '% - 1px)"></i>') + '</div>' +
        '<div>Open interest ' + usd(L.oi_usd) + ' · ' + num(L.oi_to_mcap_pct, 2) + '% of value</div>' +
        '<div>Funding ' + sgn(L.funding_7d_ann_pct, 1, '% a year') + (L.funding_estimated_days ? ' (est.)' : '') + ' · ' + esc(L.quadrant_7d || '') + '</div>' +
        (c.korea_premium ? '<div>Korea premium ' + sgn(c.korea_premium.pct, 2, '%') + (c.coinbase_premium ? ' · Coinbase ' + sgn(c.coinbase_premium.pct, 3, '%') : '') + '</div>' : '') +
        '</div>';
    }).join('');
    $('cx-tiles').onclick = function (e) { var t = e && e.target && e.target.closest ? e.target.closest('[data-c]') : null; if (t) pick(t.getAttribute('data-c'), true); };
  }

  function nowTable() {
    var cs = (S.doc.coins || []).filter(function (c) { return !c._err; });
    var h = '<table class="cx-t"><thead><tr><th class="cx-n">Coin</th><th>Crowding</th><th>Open interest</th><th>OI 7d</th><th>OI 30d</th><th>OI on a year</th><th>OI / value</th><th>pct</th>' +
      '<th>Top L/S</th><th>pct</th><th>Funding / yr</th><th>pct</th><th>Premium 7d</th><th>Taker 7d</th><th>Korea</th><th>Coinbase</th><th>Last 7 days</th><th>Last 30 days</th></tr></thead><tbody>';
    h += cs.map(function (c) {
      var L = c.latest || {}, k = c.korea_premium || {}, cb = c.coinbase_premium || {};
      return '<tr data-s="' + esc(c.coin) + '"' + (c.coin === 'BTC' ? ' class="bench"' : '') + '><th class="cx-n">' + esc(c.coin) + '</th>' +
        '<td class="cx-c" style="background:' + crowdColor(L.crowding) + '">' + num(L.crowding, 0) + '</td>' +
        '<td>' + usd(L.oi_usd) + '</td><td>' + sgn(L.oi_chg_7d_pct, 1, '%') + '</td><td>' + sgn(L.oi_chg_30d_pct, 1, '%') + '</td><td>' + sgn(L.oi_yoy_pct, 1, '%') + '</td>' +
        '<td>' + num(L.oi_to_mcap_pct, 2) + '%</td><td class="cx-c" style="background:' + pctColor(L.oi_to_mcap_pctile) + '">' + num(L.oi_to_mcap_pctile, 0) + '</td>' +
        '<td>' + num(L.top_ls_pos, 2) + '</td><td class="cx-c" style="background:' + pctColor(L.top_ls_pctile) + '">' + num(L.top_ls_pctile, 0) + '</td>' +
        '<td>' + sgn(L.funding_7d_ann_pct, 1, '%') + '</td><td class="cx-c" style="background:' + pctColor(L.funding_pctile) + '">' + num(L.funding_pctile, 0) + '</td>' +
        '<td>' + sgn(L.perp_premium_7d_pct, 3, '%') + '</td><td>' + num(L.taker_ratio_7d, 2) + '</td>' +
        '<td>' + (k.pct == null ? '–' : sgn(k.pct, 2, '%')) + '</td><td>' + (cb.pct == null ? '–' : sgn(cb.pct, 3, '%')) + '</td>' +
        '<td class="cx-s">' + esc(L.quadrant_7d || '–') + '</td><td class="cx-s">' + esc(L.quadrant_30d || '–') + '</td></tr>';
    }).join('');
    $('cx-now').innerHTML = h + '</tbody></table>';
    $('cx-now').onclick = function (e) { var t = e && e.target && e.target.closest ? e.target.closest('tr[data-s]') : null; if (t) pick(t.getAttribute('data-s'), true); };
  }

  function testTable() {
    var cs = (S.doc.coins || []).filter(function (c) { return c.forward_30d_by_crowding; });
    var bands = ['CROWDED LONG', 'LEANING LONG', 'BALANCED', 'LEANING SHORT', 'WASHED OUT'];
    var h = '<table class="cx-t"><thead><tr><th class="cx-n">Coin</th>' + bands.map(function (b) { return '<th>' + esc(b.toLowerCase()) + '</th>'; }).join('') + '</tr></thead><tbody>';
    h += cs.map(function (c) {
      return '<tr data-s="' + esc(c.coin) + '"' + (c.coin === 'BTC' ? ' class="bench"' : '') + '><th class="cx-n">' + esc(c.coin) + '</th>' + bands.map(function (b) {
        var t = c.forward_30d_by_crowding[b] || {};
        if (!t.days) return '<td class="mut">–</td>';
        var m = t.fwd30d_mean_pct, a = Math.min(0.7, Math.abs(m || 0) / 20 + 0.1);
        return '<td class="cx-c" style="background:' + (m >= 0 ? 'rgba(57,255,20,' + a.toFixed(2) + ')' : 'rgba(255,23,68,' + a.toFixed(2) + ')') + '" title="' + t.days + ' days, rose ' + num(t.fwd30d_hit_pct, 0) + '% of the time">' +
          sgn(m, 1, '%') + '<br><span class="mut" style="font-weight:400;font-size:10px">' + t.days + ' days · up ' + num(t.fwd30d_hit_pct, 0) + '%</span></td>';
      }).join('') + '</tr>';
    }).join('');
    $('cx-test').innerHTML = h + '</tbody></table>';
  }

  function series(coin, metric) {
    var H = S.hist[coin]; if (!H) return null;
    if (metric === 'korea_premium' || metric === 'coinbase_premium') {
      var b = H[metric]; return b && b.dates ? { d: b.dates, v: b.pct } : null;
    }
    return H.dates && H[metric] ? { d: H.dates, v: H[metric] } : null;
  }
  function yoy(s, mode) {
    var pos = {}, d = [], v = [];
    s.d.forEach(function (x, i) { pos[x] = i; });
    for (var i = 0; i < s.d.length; i++) {
      var t = new Date(s.d[i] + 'T00:00:00Z'); t.setUTCFullYear(t.getUTCFullYear() - 1);
      var j = null;
      for (var k = 0; k < 6 && j == null; k++) { var q = new Date(t.getTime() - k * 864e5).toISOString().slice(0, 10); if (pos[q] != null) j = pos[q]; }
      var a = j == null ? null : s.v[j], b = s.v[i];
      d.push(s.d[i]);
      v.push(a == null || b == null ? null : mode === 'pct' ? (a ? (b / a - 1) * 100 : null) : b - a);
    }
    return { d: d, v: v };
  }
  function draw() {
    var svg = $('cx-chart'), note = $('cx-chart-note');
    var m = METRICS.filter(function (x) { return x[0] === S.metric; })[0];
    var s = series(S.coin, S.metric);
    if (!s || !s.d.length) { svg.innerHTML = '<text x="20" y="40">No ' + esc(m[1].toLowerCase()) + ' for ' + esc(S.coin) + '</text>'; note.textContent = ''; return; }
    if (S.view === 'yoy') s = yoy(s, m[3]);
    var rng = RANGES.filter(function (r) { return r[0] === S.range; })[0][2];
    if (rng) {
      var cut = new Date(new Date(s.d[s.d.length - 1] + 'T00:00:00Z').getTime() - rng * 864e5).toISOString().slice(0, 10);
      var k0 = 0; while (k0 < s.d.length && s.d[k0] < cut) k0++;
      s = { d: s.d.slice(k0), v: s.v.slice(k0) };
    }
    var vals = s.v.filter(function (x) { return x != null && isFinite(x); });
    if (vals.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough data yet</text>'; note.textContent = ''; return; }
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (S.view === 'yoy' || /premium|funding/.test(S.metric)) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) { hi += 1; lo -= 1; }
    var W = 1000, Hh = 320, L = 8, R = 62, T = 12, B = 24, n = s.d.length;
    var X = function (i) { return L + (W - L - R) * (n === 1 ? 0 : i / (n - 1)); }, Y = function (v) { return T + (Hh - T - B) * (1 - (v - lo) / (hi - lo)); };
    var g = '';
    for (var k = 0; k <= 4; k++) {
      var v = lo + (hi - lo) * k / 4, y = Y(v);
      g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '"/><text x="' + (W - R + 4) + '" y="' + (y + 4).toFixed(1) + '">' + fmtAxis(v, m) + '</text>';
    }
    if (lo < 0 && hi > 0) g += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '"/>';
    if (S.metric === 'crowding' && S.view === 'level') {
      g += '<rect x="' + L + '" width="' + (W - L - R) + '" y="' + Y(Math.min(100, hi)).toFixed(1) + '" height="' + Math.max(0, Y(75) - Y(Math.min(100, hi))).toFixed(1) + '" fill="rgba(255,23,68,.08)"/>';
      g += '<rect x="' + L + '" width="' + (W - L - R) + '" y="' + Y(25).toFixed(1) + '" height="' + Math.max(0, Y(Math.max(0, lo)) - Y(25)).toFixed(1) + '" fill="rgba(21,101,192,.12)"/>';
    }
    var yr = null;
    for (var i = 0; i < n; i++) {
      var y4 = s.d[i].slice(0, 4);
      if (y4 !== yr) { if (yr) g += '<line class="g" x1="' + X(i).toFixed(1) + '" x2="' + X(i).toFixed(1) + '" y1="' + T + '" y2="' + (Hh - B) + '"/><text x="' + (X(i) + 3).toFixed(1) + '" y="' + (Hh - 7) + '">' + y4 + '</text>'; yr = y4; }
    }
    var p = '', on = false;
    for (i = 0; i < n; i++) {
      var val = s.v[i];
      if (val == null || !isFinite(val)) { on = false; continue; }
      p += (on ? 'L' : 'M') + X(i).toFixed(1) + ' ' + Y(val).toFixed(1); on = true;
    }
    svg.innerHTML = g + '<path d="' + p + '" fill="none" stroke="#f7931a" stroke-width="1.6" vector-effect="non-scaling-stroke"/>';
    var last = null, li = n - 1; while (li >= 0 && (s.v[li] == null)) li--; if (li >= 0) last = s.v[li];
    note.textContent = S.coin + ' · ' + m[1] + (S.view === 'yoy' ? (m[3] === 'pct' ? ' · % change on a year' : ' · change on a year') : '') + ' · ' + s.d[0] + ' to ' + s.d[n - 1] +
      ' · latest ' + fmtAxis(last, m) + '. ' + (S.metric === 'crowding' ? 'Red band 75+ = crowded long, blue band 25 and below = washed out.' : '');
  }
  function fmtAxis(v, m) {
    if (v == null || !isFinite(v)) return '–';
    if (S.view === 'yoy') return (v > 0 ? '+' : '') + (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(m[2] === 'x' ? 2 : 1)) + (m[3] === 'pct' || m[2] === '%' ? '%' : '');
    if (m[2] === '$') return usd(v);
    if (m[2] === '%') return v.toFixed(Math.abs(v) < 1 ? 3 : 2) + '%';
    if (m[2] === 'x') return v.toFixed(2);
    return v.toFixed(0);
  }
  function controls() {
    var coins = (S.doc.coins || []).filter(function (c) { return !c._err; }).map(function (c) { return [c.coin, c.coin]; });
    chips('cx-coin', coins, S.coin, function (k) { pick(k, false); });
    var have = S.hist[S.coin] || {};
    chips('cx-metric', METRICS.filter(function (x) { return x[0] !== 'korea_premium' && x[0] !== 'coinbase_premium' || have[x[0]]; }).map(function (x) { return [x[0], x[1]]; }), S.metric, function (k) { S.metric = k; controls(); draw(); });
    chips('cx-range', RANGES.map(function (r) { return [r[0], r[1]]; }), S.range, function (k) { S.range = k; controls(); draw(); });
    chips('cx-view', [['level', 'Level'], ['yoy', 'Change on a year']], S.view, function (k) { S.view = k; controls(); draw(); });
  }
  /* The engine writes {history: {dates, px, ...}, korea_premium: {dates, pct}, coinbase_premium: {...}};
     the chart reads one flat object, so lift the history block up. A flat file still works. */
  function flat(h) {
    h = h || {}; var o = {}, k;
    var inner = h.history && h.history.dates ? h.history : null;
    if (inner) for (k in inner) if (Object.prototype.hasOwnProperty.call(inner, k)) o[k] = inner[k];
    for (k in h) if (k !== 'history' && Object.prototype.hasOwnProperty.call(h, k) && !(k in o)) o[k] = h[k];
    return o;
  }
  function pick(coin, scroll) {
    S.coin = coin;
    if (!S.hist[coin]) {
      $('cx-chart-note').textContent = 'Loading ' + coin + '…';
      return fetch(BASE + '/data/crypto-positioning/' + encodeURIComponent(coin) + '.json', { cache: 'no-cache' }).then(function (r) { return r.ok ? r.json() : null; }).then(function (h) {
        S.hist[coin] = flat(h);
        if (!S.hist[coin][S.metric] && S.metric !== 'korea_premium' && S.metric !== 'coinbase_premium') S.metric = 'crowding';
        if ((S.metric === 'korea_premium' || S.metric === 'coinbase_premium') && !S.hist[coin][S.metric]) S.metric = 'crowding';
        controls(); draw(); if (scroll) jump();
      }).catch(function () { $('cx-chart-note').textContent = 'Could not load ' + coin + "'s history"; });
    }
    if ((S.metric === 'korea_premium' || S.metric === 'coinbase_premium') && !S.hist[coin][S.metric]) S.metric = 'crowding';
    controls(); draw(); if (scroll) jump();
    return Promise.resolve();
  }
  function jump() { var e = $('s-hist'); if (e && e.scrollIntoView) e.scrollIntoView({ behavior: 'smooth' }); try { window.history.replaceState(null, '', '#c=' + S.coin); } catch (e2) { /* ok */ } }
  function method() {
    var d = S.doc;
    $('cx-method').innerHTML = '<ul><li>' + esc(d.method || '') + '</li>' +
      '<li>Futures data: Binance USD-margined perpetuals, public daily archive (open interest, long/short ratios, taker volume from Sep 2020 for Bitcoin, Dec 2021 for the others; funding and premium index monthly files). One exchange, the largest, so levels are Binance\'s share, the history and turns are what count.</li>' +
      '<li>Funding after the last published monthly file' + (S.doc.coins && S.doc.coins[0] && S.doc.coins[0].latest && S.doc.coins[0].latest.funding_through ? ' (' + esc(S.doc.coins[0].latest.funding_through) + ')' : '') + ' is estimated from the daily futures premium with Binance\'s own formula: premium plus the 0.01% interest rate gap, capped at 0.05% per 8 hours.</li>' +
      '<li>Korea premium: Upbit won price against the Coin Metrics dollar close at the day\'s won rate (' + esc(d.fx_source || 'FMP') + '). Coinbase premium: Coinbase dollar close against Binance\'s USDT close.</li>' +
      '<li>Prices and market value: ' + esc(d.credit || 'Coin Metrics community data, CC BY-NC 4.0') + '.</li>' +
      '<li>Updated ' + esc(d.generated_at || '') + ' · engine justhodl-crypto-positioning ' + esc(d.version || '') + '.</li></ul>';
  }
  function boot() {
    fetch(DOC_URL, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (d) {
      S.doc = d;
      var age = d.generated_at ? Math.round((Date.now() - Date.parse(d.generated_at)) / 36e5) : null;
      $('cx-status').textContent = 'Updated ' + (d.generated_at || '?') + (age != null ? ' (' + age + ' h ago)' : '') + ' · ' + (d.coins || []).length + ' coins · Bitcoin first';
      $('cx-read').textContent = d.interpretation || '';
      tiles(); nowTable(); testTable(); method();
      var m = /c=([A-Z0-9]+)/.exec((typeof location !== 'undefined' && location.hash) || '');
      var want = m && (d.coins || []).some(function (c) { return c.coin === m[1]; }) ? m[1] : 'BTC';
      return pick(want, !!m);
    }).catch(function (e) { $('cx-status').textContent = 'Could not read the positioning document: ' + e.message; });
  }
  window.JHCryptoPositioning = { state: function () { return S; }, pick: pick, yoy: yoy, flat: flat };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
