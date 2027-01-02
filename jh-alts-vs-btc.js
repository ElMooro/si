/* jh-alts-vs-btc.js 1.1.0 — alts-vs-btc.html. Reads data/alts-vs-btc.json, /board.json, /history.json, /ratios.json (justhodl-alts-vs-btc),
   data/crypto-venues.json + /history.json (justhodl-crypto-venues) and data/dex-by-chain.json (crypto-history-bank).
   Bitcoin and ether first in every list; every history chart has a change-on-a-year view. */
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var WN = { '1d': '1 day', '7d': '7 days', '30d': '30 days', '90d': '90 days', '180d': '180 days', ytd: 'this year', '1y': '1 year' };
  var WS = ['1d', '7d', '30d', '90d', '180d', 'ytd', '1y'];
  var CAP = { '1d': 10, '7d': 20, '30d': 40, '90d': 60, '180d': 70, ytd: 80, '1y': 80 };
  var S = { doc: null, board: null, hist: null, ven: null, venBy: {}, ratios: null, dex: null, view: 'bubbles', win: '30d', vs: 'b', top: 100, theme: 'all', find: '', sort: null, coin: null,
    group: 'breadth', series: 'breadth.1y.100', range: 'all', mode: 'level', chain: null };
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"]/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]; }); }
  function ok(v) { return v != null && isFinite(v); }
  function big(v) {
    if (!ok(v)) return '–';
    var a = Math.abs(v), s = v < 0 ? '-' : '';
    return s + (a >= 1e12 ? (a / 1e12).toFixed(2) + 'T' : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + 'B' : a >= 1e6 ? (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + 'M' : a >= 1e3 ? (a / 1e3).toFixed(0) + 'K' : a.toFixed(0));
  }
  function usd(v) { return !ok(v) ? '–' : v < 0 ? '-$' + big(-v) : '$' + big(v); }
  function price(v) { return !ok(v) ? '–' : '$' + (v >= 1000 ? Math.round(v).toLocaleString('en-US') : v >= 1 ? v.toFixed(2) : v >= 0.01 ? v.toFixed(4) : Number(v).toPrecision(3)); }
  function pct(v) { return !ok(v) ? '–' : (v > 0 ? '+' : '') + (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(1)) + '%'; }
  function heat(v, cap) { if (!ok(v)) return 'transparent'; var a = Math.min(1, Math.abs(v) / cap) * 0.62 + 0.1; return v >= 0 ? 'rgba(57,255,20,' + a.toFixed(2) + ')' : 'rgba(255,23,68,' + a.toFixed(2) + ')'; }
  function solid(v, cap) { if (!ok(v)) return '#22252d'; var a = Math.min(1, Math.abs(v) / cap); return v >= 0 ? 'rgb(' + [Math.round(10 + 10 * a), Math.round(60 + 110 * a), Math.round(20 + 14 * a)] + ')' : 'rgb(' + [Math.round(80 + 130 * a), Math.round(14 + 8 * a), Math.round(30 + 22 * a)] + ')'; }
  function cls(v) { return !ok(v) ? 'mut' : v >= 0 ? 'up' : 'dn'; }
  function chips(id, list, cur, cb) {
    var el = $(id); if (!el) return;
    el.innerHTML = list.map(function (x) { return '<button type="button" class="av-chip' + (String(x[0]) === String(cur) ? ' on' : '') + '" data-k="' + esc(x[0]) + '">' + esc(x[1]) + '</button>'; }).join('');
    el.onclick = function (e) { var t = e && e.target && e.target.closest ? e.target.closest('[data-k]') : null; if (t) cb(t.getAttribute('data-k')); };
  }
  function near(e, sel) { return e && e.target && e.target.closest ? e.target.closest(sel) : null; }
  function wide(el, d) { return Math.max(320, (el && el.clientWidth) || d || 1000); }

  /* ---------- series ---------- */
  function addDays(d, n) { return new Date(Date.parse(d + 'T00:00:00Z') + n * 864e5).toISOString().slice(0, 10); }
  function unpack(s) {
    if (!s) return null;
    var d = [], v = [];
    (s.w || []).forEach(function (r) { d.push(r[0]); v.push(r[1]); });
    if (s.d0) { var t = Date.parse(s.d0 + 'T00:00:00Z'); (s.d || []).forEach(function (x, i) { d.push(new Date(t + i * 864e5).toISOString().slice(0, 10)); v.push(x); }); }
    return { d: d, v: v };
  }
  function yearBack(s, asPct) {
    var out = { d: [], v: [] }, j = 0;
    for (var i = 0; i < s.d.length; i++) {
      var want = addDays(s.d[i], -365);
      while (j + 1 < s.d.length && s.d[j + 1] <= want) j++;
      var a = s.d[j] <= want && s.d[j] >= addDays(want, -14) ? s.v[j] : null, b = s.v[i];
      if (!ok(a) && out.d.length === 0) continue;
      out.d.push(s.d[i]); out.v.push(!ok(a) || !ok(b) ? null : asPct ? (a > 0 ? (b / a - 1) * 100 : null) : b - a);
    }
    return out;
  }
  function cut(s, days) { if (!days || !s.d.length) return s; var c = addDays(s.d[s.d.length - 1], -days), k = 0; while (k < s.d.length && s.d[k] < c) k++; return { d: s.d.slice(k), v: s.v.slice(k) }; }
  function fmt(v, u, yoy, p) {
    if (!ok(v)) return '–';
    if (yoy) return (v > 0 ? '+' : '') + (p ? (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(1)) + '%' : (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(Math.abs(v) < 1 ? 2 : 1)) + (u === '%' ? ' pts' : ''));
    if (u === '$') return Math.abs(v) >= 1e6 ? usd(v) : '$' + Number(v).toPrecision(4);
    if (u === '$bn') return '$' + (v / 1000).toFixed(2) + 'T';
    if (u === 'TH/s') return big(v * 1) + ' TH/s';
    if (u === '%') return v.toFixed(Math.abs(v) >= 100 ? 0 : 1) + '%';
    return Math.abs(v) >= 1000 ? Math.round(v).toLocaleString('en-US') : Math.abs(v) >= 10 ? v.toFixed(1) : Number(v).toPrecision(3);
  }
  /* one line chart; opts {H, label(v), zero, marks: [day], color, second: {d,v}, fifty} */
  function line(svg, s, o) {
    var W = wide(svg), H = o.H || 340, L = 8, R = 66, T = 14, B = 24, n = s.d.length;
    if (svg.setAttribute) svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    var vals = s.v.filter(ok);
    if (vals.length < 2) { svg.innerHTML = '<text x="20" y="40">Not enough history yet</text>'; return null; }
    var lo = Math.min.apply(null, vals), hi = Math.max.apply(null, vals);
    if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) { hi += 1; lo -= 1; }
    var log = o.log && lo > 0 && hi / lo > 20, tr = function (v) { return log ? Math.log(v) : v; };
    var t0 = Date.parse(s.d[0]), t1 = Date.parse(s.d[n - 1]);
    var X = function (d) { return L + (W - L - R) * (t1 === t0 ? 0 : (Date.parse(d) - t0) / (t1 - t0)); };
    var Y = function (v) { return T + (H - T - B) * (1 - (tr(v) - tr(lo)) / (tr(hi) - tr(lo))); };
    var g = '';
    for (var k = 0; k <= 4; k++) { var v = log ? Math.exp(tr(lo) + (tr(hi) - tr(lo)) * k / 4) : lo + (hi - lo) * k / 4, y = Y(v); g += '<line class="g" x1="' + L + '" x2="' + (W - R) + '" y1="' + y.toFixed(1) + '" y2="' + y.toFixed(1) + '"/><text x="' + (W - R + 5) + '" y="' + (y + 4).toFixed(1) + '">' + esc(o.label(v)) + '</text>'; }
    if (lo < 0 && hi > 0) g += '<line class="z" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(0).toFixed(1) + '" y2="' + Y(0).toFixed(1) + '"/>';
    if (o.fifty && lo < 50 && hi > 50) g += '<line class="z" stroke-dasharray="4 4" x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(50).toFixed(1) + '" y2="' + Y(50).toFixed(1) + '"/>';
    var y0 = +s.d[0].slice(0, 4), y1 = +s.d[n - 1].slice(0, 4), step = Math.max(1, Math.ceil((y1 - y0 + 1) / (W / 62)));
    for (var q = y0 + 1; q <= y1; q += step) { var x = X(q + '-01-01'); g += '<line class="g" x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '"/><text x="' + (x + 3).toFixed(1) + '" y="' + (H - 7) + '">' + q + '</text>'; }
    var p = '', on = false;
    for (var i = 0; i < n; i++) { if (!ok(s.v[i])) { on = false; continue; } p += (on ? 'L' : 'M') + X(s.d[i]).toFixed(1) + ' ' + Y(s.v[i]).toFixed(1); on = true; }
    (o.marks || []).forEach(function (d) { if (d >= s.d[0] && d <= s.d[n - 1]) g += '<line x1="' + X(d).toFixed(1) + '" x2="' + X(d).toFixed(1) + '" y1="' + T + '" y2="' + (H - B) + '" stroke="#39ff14" stroke-width="1" stroke-dasharray="2 3"/>'; });
    svg.innerHTML = g + '<path d="' + p + '" fill="none" stroke="' + (o.color || '#f7931a') + '" stroke-width="1.7"/><g class="h"></g><rect x="0" y="0" width="' + W + '" height="' + H + '" fill="transparent"/>';
    var hov = svg.querySelector ? svg.querySelector('g.h') : null;
    if (hov) {
      svg.onpointermove = function (e) {
        var box = svg.getBoundingClientRect(), px = (e.clientX - box.left) * W / box.width, t = t0 + (px - L) / (W - L - R) * (t1 - t0), a = 0, b = n - 1;
        while (a < b) { var m = (a + b) >> 1; if (Date.parse(s.d[m]) < t) a = m + 1; else b = m; }
        while (a > 0 && !ok(s.v[a])) a--;
        if (!ok(s.v[a])) return;
        var hx = X(s.d[a]), hy = Y(s.v[a]), txt = s.d[a] + '  ' + o.label(s.v[a]), w = txt.length * 6.8 + 12, bx = Math.min(W - R - w, Math.max(L, hx - w / 2));
        hov.innerHTML = '<line class="z" x1="' + hx + '" x2="' + hx + '" y1="' + T + '" y2="' + (H - B) + '"/><circle cx="' + hx + '" cy="' + hy + '" r="4" fill="#fff"/><rect x="' + bx + '" y="0" width="' + w + '" height="18" rx="4" fill="#1f232c"/><text x="' + (bx + 6) + '" y="13" style="fill:#fff">' + esc(txt) + '</text>';
      };
      svg.onpointerleave = function () { hov.innerHTML = ''; };
    }
    return { lo: lo, hi: hi };
  }

  /* ---------- top ---------- */
  var TILES = ['breadth.1y.100', 'median.1y.100', 'breadth.30d.100', 'asm', 'risk', 'btc.d', 'others.d', 'altdom', 'ethbtc', 'stable.d', 'above50', 'hash.ribbon'];
  function chg(r, k) { var v = r[k]; return !ok(v) ? '–' : r.pct ? pct(v) : (v > 0 ? '+' : '') + (Math.abs(v) >= 100 ? v.toFixed(0) : v.toFixed(Math.abs(v) < 1 ? 2 : 1)) + (r.unit === '%' ? ' pts' : ''); }
  function old(r) { return r.date && S.doc.as_of && r.date < addDays(S.doc.as_of, -5) ? ' <span class="mut">(' + esc(r.date) + ')</span>' : ''; }
  function tiles() {
    var m = S.doc.summary || {};
    $('av-tiles').innerHTML = TILES.filter(function (k) { return m[k]; }).map(function (k) {
      var r = m[k];
      return '<button type="button" data-jh-chrome="1" class="av-tile' + (k === S.series ? ' on' : '') + '" data-s="' + k + '"><h3>' + esc(r.name) + '</h3><b>' + esc(fmt(r.v, r.unit)) + '</b>' + (old(r) ? '<div>as of ' + esc(r.date) + '</div>' : '') + '<div>30 days <span class="' + cls(r.d30) + '">' + chg(r, 'd30') + '</span> · year <span class="' + cls(r.y) + '">' + chg(r, 'y') + '</span></div></button>';
    }).join('');
    $('av-tiles').onclick = function (e) { var t = near(e, '[data-s]'); if (t) show(t.getAttribute('data-s'), true); };
  }
  function breadth() {
    var sz = ['20', '50', '100', '250'];
    $('av-breadth').innerHTML = '<table class="av-t"><thead><tr><th class="av-n">Over</th>' + sz.map(function (s) { return '<th>Top ' + s + ' beat</th><th>middle coin</th>'; }).join('') + '</tr></thead><tbody>' + (S.doc.breadth || []).map(function (r) {
      return '<tr data-w="' + r.w + '"><th class="av-n">' + esc(r.label) + '</th>' + sz.map(function (s) { var x = r.sizes[s] || []; return '<td class="c" style="background:' + heat(ok(x[0]) ? x[0] - 50 : null, 40) + '" title="' + (x[2] || 0) + ' coins with a price then and now">' + (ok(x[0]) ? x[0].toFixed(0) + '%' : '–') + '</td><td class="' + cls(x[1]) + '">' + pct(x[1]) + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table>';
    $('av-breadth').onclick = function (e) { var t = near(e, 'tr[data-w]'); if (t) show('breadth.' + t.getAttribute('data-w') + '.100', true); };
  }

  /* ---------- board ---------- */
  function val(r) { return (S.vs === 'b' ? r.b : r.u)[S.win]; }
  function rows() {
    var f = S.find.trim().toLowerCase(), n = 0;
    return (S.board.rows || []).filter(function (r) {
      if (f) return String(r.s).toLowerCase().indexOf(f) === 0 || String(r.n).toLowerCase().indexOf(f) >= 0;
      if (r.k === 'stable' || r.k === 'copy') return false;
      if (S.theme !== 'all' && r.t !== S.theme && r.k !== 'btc' && r.id !== '1027') return false;
      return n++ < S.top;
    });
  }
  function controls() {
    chips('av-view', [['bubbles', 'Bubbles'], ['grid', 'Grid'], ['bullseye', 'Bullseye'], ['list', 'List']], S.view, function (k) { S.view = k; board(); });
    chips('av-win', WS.map(function (w) { return [w, { '1d': '1D', '7d': '7D', '30d': '1M', '90d': '3M', '180d': '6M', ytd: 'YTD', '1y': '1Y' }[w]]; }), S.win, function (k) { S.win = k; S.sort = null; board(); });
    chips('av-vs', [['b', 'Bitcoin'], ['u', 'Dollar']], S.vs, function (k) { S.vs = k; board(); });
    chips('av-top', [[50, '50'], [100, '100'], [250, '250'], [1000, 'All']], S.top, function (k) { S.top = +k; board(); });
    var c = {}; (S.board.rows || []).forEach(function (r) { if (r.t && r.k === 'alt') c[r.t] = (c[r.t] || 0) + 1; });
    chips('av-theme', [['all', 'All']].concat(Object.keys(c).sort(function (a, b) { return c[b] - c[a]; }).slice(0, 9).map(function (k) { return [k, k]; })), S.theme, function (k) { S.theme = k; board(); });
  }
  function board() {
    if (!S.board) return;
    controls();
    var r = rows(), cap = CAP[S.win], beat = r.filter(function (x) { return x.k === 'alt' && ok(val(x)); }), up = beat.filter(function (x) { return val(x) > 0; }).length;
    $('av-board-sub').textContent = r.length + ' coins · ' + up + ' of ' + beat.length + ' altcoins ' + (S.vs === 'b' ? 'beat bitcoin' : 'rose') + ' over ' + WN[S.win] + ' · CoinMarketCap listing of ' + (S.board.listing_day || S.board.as_of);
    var el = $('av-board');
    el.innerHTML = S.view === 'list' ? list(r) : S.view === 'grid' ? grid(r, cap) : S.view === 'bullseye' ? bullseye(r.slice(0, 250), cap, wide(el)) : bubbles(r.slice(0, 250), cap, wide(el));
    el.onclick = function (e) {
      var h = near(e, 'th[data-sort]'); if (h) { var k = h.getAttribute('data-sort'); S.sort = S.sort && S.sort[0] === k ? [k, -S.sort[1]] : [k, -1]; return board(); }
      var t = near(e, '[data-c]'); if (t) openCoin(t.getAttribute('data-c'), true);
    };
  }
  function lead(r) { return r.id === '1' ? 0 : r.id === '1027' ? 1 : 2; }
  var COLS = [['mc', 'Market value', function (r) { return r.mc; }, usd], ['p', 'Price', function (r) { return r.p; }, price]].concat(WS.map(function (w) { return ['w' + w, w === 'ytd' ? 'YTD' : w.toUpperCase(), function (r) { return (S.vs === 'b' ? r.b : r.u)[w]; }, pct, CAP[w]]; }), [
    ['v', 'Volume 24h', function (r) { return r.v; }, usd], ['turn', 'Volume / value', function (r) { return r.v && r.mc ? r.v / r.mc * 100 : null; }, function (v) { return ok(v) ? v.toFixed(1) + '%' : '–'; }],
    ['oi', 'Futures open', function (r) { return (S.venBy[r.id] || {}).oi; }, usd], ['fund', 'Funding a year', function (r) { return (S.venBy[r.id] || {}).fund; }, pct], ['x', 'Futures / spot', function (r) { return (S.venBy[r.id] || {}).x; }, function (v) { return ok(v) ? v.toFixed(1) + 'x' : '–'; }],
    ['ath', 'From high', function (r) { return r.ath && r.p ? (r.p / r.ath - 1) * 100 : null; }, pct], ['fdv', 'Fully diluted', function (r) { return r.fdv; }, usd],
    ['sup', 'Supply out', function (r) { return r.max && r.sup ? r.sup / r.max * 100 : null; }, function (v) { return ok(v) ? Math.min(100, v).toFixed(0) + '%' : 'no cap'; }]]);
  function list(r) {
    if (S.sort) { var c = COLS.filter(function (x) { return x[0] === S.sort[0]; })[0]; if (c) r = r.slice().sort(function (a, b) { var la = lead(a), lb = lead(b); if (la !== lb) return la - lb; var x = c[2](a), y = c[2](b); return !ok(x) && !ok(y) ? 0 : !ok(x) ? 1 : !ok(y) ? -1 : (x - y) * S.sort[1]; }); }
    return '<div class="av-scroll"><table class="av-t"><thead><tr><th class="av-n">Coin</th>' + COLS.map(function (c) { return '<th data-sort="' + c[0] + '"' + (S.sort && S.sort[0] === c[0] || !S.sort && c[0] === 'mc' ? ' class="on"' : '') + '>' + c[1] + '</th>'; }).join('') + '</tr></thead><tbody>' + r.map(function (x) {
      return '<tr data-c="' + esc(x.id) + '"' + (lead(x) < 2 ? ' class="bench"' : '') + '><th class="av-n"><span class="mut">' + (x.r || '') + '</span> ' + esc(x.s) + ' <span class="mut">' + esc(x.n) + '</span></th>' + COLS.map(function (c) { var v = c[2](x); return c[4] ? '<td class="c" style="background:' + heat(v, c[4]) + '">' + pct(v) + '</td>' : '<td>' + c[3](v) + '</td>'; }).join('') + '</tr>';
    }).join('') + '</tbody></table></div>';
  }
  function grid(r, cap) {
    return '<div class="av-grid">' + r.map(function (x) { var v = val(x); return '<div class="av-cell" data-c="' + esc(x.id) + '" title="' + esc(x.n) + '" style="background:' + solid(x.k === 'btc' && S.vs === 'b' ? null : v, cap) + (lead(x) < 2 ? ';outline:1px solid #f7931a' : '') + '"><b>' + esc(x.s) + '</b><i>' + (x.k === 'btc' && S.vs === 'b' ? 'base' : pct(v)) + '</i></div>'; }).join('') + '</div>';
  }
  /* circles packed around the middle: each is put on the first free spot of a widening spiral */
  function pack(rad, W, gap, squash) {
    var put = [], out = [];
    rad.forEach(function (r) {
      var a = 0, d = 0, x = 0, y = 0, hit = true, guard = 0;
      while (hit && guard++ < 9000) {
        x = Math.cos(a) * d; y = Math.sin(a) * d * squash; hit = false;
        if (Math.abs(x) + r > W / 2) hit = true;
        for (var i = 0; !hit && i < put.length; i++) { var q = put[i], dx = q[0] - x, dy = q[1] - y, s = q[2] + r + gap; if (dx * dx + dy * dy < s * s) hit = true; }
        if (hit) { a += Math.max(0.05, 3 / (d + 6)); d += 0.22; }
      }
      put.push([x, y, r]); out.push([x, y, r]);
    });
    return out;
  }
  function bubbles(r, cap, W) {
    var most = Math.max.apply(null, r.map(function (x) { return x.mc || 0; }).concat([1])), n = r.length, base = Math.min(W * 0.115, 92), scale = n > 150 ? 0.72 : n > 70 ? 0.88 : 1;
    var rad = r.map(function (x) { var size = Math.pow((x.mc || 0) / most, 0.27), mv = Math.min(1, Math.abs(val(x) || 0) / cap); return Math.max(W < 600 ? 9 : 12, base * scale * (0.5 * size + 0.38 * mv * Math.pow(size, 0.35) + 0.04)); });
    var ord = r.map(function (_, i) { return i; }).sort(function (a, b) { return rad[b] - rad[a]; });
    var P = pack(ord.map(function (i) { return rad[i]; }), W - 8, 2, W < 700 ? 1.3 : 0.4), lo = 0, hi = 0, most2 = 1, big1 = 1;
    P.forEach(function (p) { most2 = Math.max(most2, Math.abs(p[0]) + p[2]); big1 = Math.max(big1, p[2]); });
    var fit = Math.max(1, Math.min((W - 8) / 2 / most2, 130 / big1));                       // the cluster grows to the width it has
    P = P.map(function (p) { return [p[0] * fit, p[1] * fit, p[2] * fit]; });
    P.forEach(function (p) { lo = Math.min(lo, p[1] - p[2]); hi = Math.max(hi, p[1] + p[2]); });
    var H = hi - lo + 16;
    return '<svg viewBox="0 0 ' + W + ' ' + H.toFixed(0) + '" role="img" aria-label="Coins as bubbles">' + P.map(function (p, k) {
      var x = r[ord[k]], v = val(x), cx = W / 2 + p[0], cy = p[1] - lo + 8, R = p[2], f = Math.max(7, Math.min(20, R * 0.46)), b = x.k === 'btc' && S.vs === 'b', c = solid(b ? null : v, cap);
      return '<g class="b" data-c="' + esc(x.id) + '"><title>' + esc(x.n + ' ' + (b ? 'the base' : pct(v)) + (S.vs === 'b' && !b ? ' against bitcoin' : '') + ' over ' + WN[S.win]) + '</title><circle cx="' + cx.toFixed(1) + '" cy="' + cy.toFixed(1) + '" r="' + R.toFixed(1) + '" fill="' + c + '" stroke="' + (lead(x) < 2 ? '#f7931a' : ok(v) ? (v >= 0 ? '#39ff14' : '#ff1744') : '#555') + '" stroke-width="' + (lead(x) < 2 ? 2 : 0.8) + '"/>' +
        (R > 11 ? '<text x="' + cx.toFixed(1) + '" y="' + (cy + (R > 17 ? 0 : 3)).toFixed(1) + '" text-anchor="middle" font-weight="700" style="font-size:' + Math.min(f, R * 2.9 / Math.max(3, String(x.s).length)).toFixed(1) + 'px">' + esc(x.s) + '</text>' : '') +
        (R > 17 ? '<text x="' + cx.toFixed(1) + '" y="' + (cy + f * 0.95).toFixed(1) + '" text-anchor="middle" style="font-size:' + (f * 0.72).toFixed(1) + 'px">' + (b ? 'base' : pct(v)) + '</text>' : '') + '</g>';
    }).join('') + '</svg>';
  }
  /* strongest in the middle: distance from the centre is how far the coin trails the best; the orange ring is bitcoin itself */
  function bullseye(r, cap, W) {
    var H = Math.min(W, 760), cx = W / 2, cy = H / 2, M = H / 2 - 14, g = '';
    var rr = function (v) { var t = Math.max(-1, Math.min(1, v / cap)); return M * (1 - t) / 2 * 0.94 + M * 0.05; };
    [[cap, '+' + cap + '%'], [cap / 2, '+' + cap / 2 + '%'], [0, 'level with ' + (S.vs === 'b' ? 'bitcoin' : 'the dollar')], [-cap / 2, '-' + cap / 2 + '%'], [-cap, '-' + cap + '%']].forEach(function (z) {
      g += '<circle cx="' + cx + '" cy="' + cy + '" r="' + rr(z[0]).toFixed(1) + '" fill="none" stroke="' + (z[0] === 0 ? '#f7931a' : '#262a34') + '" stroke-width="' + (z[0] === 0 ? 1.8 : 1) + '"/><text x="' + cx + '" y="' + (cy - rr(z[0]) - 3).toFixed(1) + '" text-anchor="middle" style="font-size:10px;fill:' + (z[0] === 0 ? '#f7931a' : '#7a8190') + '">' + z[1] + '</text>';
    });
    var alts = r.filter(function (x) { return x.k !== 'btc' && ok(val(x)); }), names = [];
    function room(x, y, w) { for (var i = 0; i < names.length; i++) { var q = names[i]; if (x < q[0] + q[2] + 3 && q[0] < x + w + 3 && Math.abs(y - q[1]) < 11) return false; } names.push([x, y, w]); return true; }
    alts.forEach(function (x, i) {
      var v = val(x), a = i * 2.399963, d = rr(v), X = cx + Math.cos(a) * d, Y = cy + Math.sin(a) * d, s = x.id === '1027' ? 7 : i < 40 ? 5 : 3.6;
      g += '<g class="b" data-c="' + esc(x.id) + '"><title>' + esc(x.n + ' ' + pct(v)) + '</title><circle cx="' + X.toFixed(1) + '" cy="' + Y.toFixed(1) + '" r="' + s + '" fill="' + (v >= 0 ? '#39ff14' : '#ff1744') + '"' + (x.id === '1027' ? ' stroke="#f7931a" stroke-width="2"' : '') + '/>' + (room(X + s + 2, Y, String(x.s).length * 5.8) ? '<text x="' + (X + s + 2).toFixed(1) + '" y="' + (Y + 3).toFixed(1) + '" style="font-size:9.5px">' + esc(x.s) + '</text>' : '') + '</g>';
    });
    return '<svg viewBox="0 0 ' + W + ' ' + H + '" role="img" aria-label="Coins by strength, the strongest in the middle">' + g + '</svg><p class="av-note">The middle is the strongest. Inside the orange ring a coin is ahead of ' + (S.vs === 'b' ? 'bitcoin' : 'where it started') + ', outside it is behind.</p>';
  }

  /* ---------- one coin ---------- */
  function openCoin(id, jump) {
    var r = (S.board.rows || []).filter(function (x) { return x.id === String(id); })[0]; if (!r) return Promise.resolve();
    S.coin = r.id;
    var v = S.venBy[r.id] || {}, el = $('av-coin');
    var F = [['Price', price(r.p)], ['Market value', usd(r.mc) + ' · rank ' + (r.r || '–')], ['Volume, 24 hours', usd(r.v) + (r.v && r.mc ? ' · ' + (r.v / r.mc * 100).toFixed(1) + '% of value' : '')], ['On DEXs, CoinMarketCap count', r.dex && r.v ? usd(r.dex) + ' · ' + (r.dex / r.v * 100).toFixed(1) + '%' : '–'],
      ['Supply in circulation', big(r.sup) + (r.max ? ' of ' + big(r.max) : ', no cap')], ['Fully diluted value', usd(r.fdv)], ['Highest price', price(r.ath) + ' · ' + (r.athd || '')], ['From the high', r.ath ? pct((r.p / r.ath - 1) * 100) : '–'],
      ['Lowest price', price(r.atl) + ' · ' + (r.atld || '')], ['Listed since', r.add || '–']];
    if (v.m) F.push(['Spot volume, exchanges asked', usd(v.spot)], ['Futures volume', usd(v.perp) + (v.x ? ' · ' + v.x.toFixed(1) + 'x spot' : '')], ['Futures open interest', usd(v.oi) + (v.oi && r.mc ? ' · ' + (v.oi / r.mc * 100).toFixed(1) + '% of value' : '')], ['Funding, a year', pct(v.fund)]);
    if (v.liq) F.push(['Longs wiped out, last full day', usd(v.liq[0])], ['Shorts wiped out', usd(v.liq[1])], ['Accounts long / short', ok(v.ls) ? v.ls.toFixed(2) : '–'], ['Top traders long / short', ok(v.top) ? v.top.toFixed(2) : '–']);
    var k = 1000 * (1 + (r.u['1y'] || 0) / 100), btc = (S.board.rows[0].u || {})['1y'];
    el.innerHTML = '<button type="button" class="x" data-x="1">Close</button><h3>' + esc(r.n) + ' <span class="mut">' + esc(r.s) + (r.t ? ' · ' + esc(r.t) : '') + '</span></h3>' +
      '<div class="av-scroll"><table class="av-t"><thead><tr><th class="av-n">Return</th>' + WS.map(function (w) { return '<th>' + WN[w] + '</th>'; }).join('') + '</tr></thead><tbody><tr><th class="av-n">Against bitcoin</th>' + WS.map(function (w) { return '<td class="c" style="background:' + heat(r.b[w], CAP[w]) + '">' + pct(r.b[w]) + '</td>'; }).join('') + '</tr><tr><th class="av-n">In dollars</th>' + WS.map(function (w) { return '<td class="c" style="background:' + heat(r.u[w], CAP[w]) + '">' + pct(r.u[w]) + '</td>'; }).join('') + '</tr></tbody></table></div>' +
      '<div class="av-facts">' + F.map(function (f) { return '<div><span>' + esc(f[0]) + '</span>' + esc(f[1]) + '</div>'; }).join('') + '</div>' +
      (ok(r.u['1y']) && ok(btc) && r.id !== '1' ? '<p class="av-note">$1,000 a year ago is ' + price(k) + ' in ' + esc(r.s) + ' and ' + price(1000 * (1 + btc / 100)) + ' in bitcoin.</p>' : '') +
      '<svg class="av-svg" id="av-coinchart" viewBox="0 0 1000 240" preserveAspectRatio="none" role="img" aria-label="Price in bitcoin" style="height:220px"></svg><p class="av-note" id="av-coinnote"></p>' +
      (v.m ? '<div class="av-scroll" style="max-height:320px"><table class="av-t"><thead><tr><th class="av-n">Exchange</th><th>Market</th><th>Price</th><th>Volume 24h</th><th>Open interest</th><th>Funding a year</th></tr></thead><tbody>' + v.m.map(function (m) { return '<tr><th class="av-n">' + esc(m[0]) + '</th><td>' + (m[1] === 'perp' ? 'Futures' : 'Spot') + ' ' + esc(m[2]) + '</td><td>' + price(m[3]) + '</td><td>' + usd(m[4]) + '</td><td>' + (m[1] === 'perp' ? usd(m[5]) : '') + '</td><td class="' + cls(m[6]) + '">' + (m[1] === 'perp' ? pct(m[6]) : '') + '</td></tr>'; }).join('') + '</tbody></table></div>' : '<p class="av-note">None of the eleven exchanges asked lists this coin under a price that matches.</p>') +
      '<p class="av-note"><a href="/chart.html?s=' + encodeURIComponent(r.s + 'USD') + '">Open ' + esc(r.s) + ' on the main chart</a> · <a href="/crypto-pressure.html#c=' + encodeURIComponent(r.s) + '">Buying and selling pressure</a></p>';
    el.className = 'open';
    el.onclick = function (e) { if (near(e, '[data-x]')) { el.className = ''; el.innerHTML = ''; S.coin = null; } };
    if (jump && el.scrollIntoView) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
    return get('ratios', '/data/alts-vs-btc/ratios.json').then(function (R) {
      var x = R && R.r && R.r[r.id], svg = $('av-coinchart'), note = $('av-coinnote'); if (S.coin !== r.id || !svg) return;
      if (!x) { svg.innerHTML = '<text x="20" y="40">Weekly history is kept for the 300 largest coins</text>'; return; }
      line(svg, { d: R.dates.slice(x[0]), v: x[1] }, { H: 220, log: true, label: function (z) { return r.id === '1' ? price(z) : Number(z).toPrecision(3); } });
      note.textContent = r.id === '1' ? 'Bitcoin in dollars, weekly.' : r.s + ' priced in bitcoin, weekly. A rising line means it is beating bitcoin.';
    });
  }

  /* ---------- history ---------- */
  var GROUPS = [['breadth', 'Breadth'], ['gauges', 'Gauges'], ['dominance', 'Dominance'], ['totals', 'Market value'], ['ratios', 'Crypto ratios'], ['macro', 'Macro']];
  function show(id, jump) {
    var r = (S.doc.summary || {})[id]; if (!r) return;
    S.series = id; S.group = r.g; tiles(); history();
    if (jump && $('s-hist').scrollIntoView) $('s-hist').scrollIntoView({ behavior: 'smooth' });
  }
  function picker(m) {
    var ids = Object.keys(m).filter(function (k) { return m[k].g === S.group; }), go = function (k) { S.series = k; tiles(); history(); }, box = $('av-series');
    if (S.group === 'breadth') {
      var cur = S.series.split('.'), other = ids.filter(function (k) { return !/^(breadth|median)\./.test(k); }), kind = other.indexOf(S.series) >= 0 ? S.series : cur[0], w = cur[1], z = cur[2];
      var has = function (a, b, c) { return !!m[a + '.' + b + '.' + c]; }, k2 = kind === 'median' ? 'median' : 'breadth', grp = kind === 'breadth' || kind === 'median';
      var btn = function (k, t, on) { return '<button type="button" class="av-chip' + (on ? ' on' : '') + '" data-k="' + esc(k) + '">' + esc(t) + '</button>'; };
      var ww = WS.filter(function (x) { return has(k2, x, '100'); }), zz = grp ? ['20', '50', '100', '250'].filter(function (x) { return has(k2, w, x); }) : [];
      box.innerHTML = '<div class="av-chips">' + btn('breadth.' + (grp ? w + '.' + (has('breadth', w, z) ? z : '100') : '1y.100'), 'How many beat bitcoin', kind === 'breadth') + btn('median.' + (grp ? w + '.' + (has('median', w, z) ? z : '100') : '1y.100'), 'The middle altcoin', kind === 'median') + other.map(function (k) { return btn(k, m[k].name, k === S.series); }).join('') + '</div>' +
        (grp ? '<div class="av-chips"><label>Over</label>' + ww.map(function (x) { return btn(k2 + '.' + x + '.' + (has(k2, x, z) ? z : '100'), WN[x], x === w); }).join('') + '<label>Largest</label>' + zz.map(function (x) { return btn(k2 + '.' + w + '.' + x, x, x === z); }).join('') + '</div>' : '');
      box.onclick = function (e) { var t = near(e, '[data-k]'); if (t) go(t.getAttribute('data-k')); };
    } else if (ids.length > 12) {
      box.innerHTML = '<select class="av-pick" id="av-pick" aria-label="Series">' + ids.map(function (k) { return '<option value="' + esc(k) + '"' + (k === S.series ? ' selected' : '') + '>' + esc(m[k].name) + ' · ' + esc(fmt(m[k].v, m[k].unit)) + '</option>'; }).join('') + '</select>';
      box.onclick = null;
      box.onchange = function (e) { if (e && e.target && e.target.value && m[e.target.value]) go(e.target.value); };
    } else chips('av-series', ids.map(function (k) { return [k, m[k].name]; }), S.series, go);
  }
  function history() {
    var m = S.doc.summary || {};
    chips('av-group', GROUPS, S.group, function (k) { S.group = k; var f = Object.keys(m).filter(function (x) { return m[x].g === k; }); S.series = f[0]; tiles(); history(); });
    picker(m);
    chips('av-range', [['1y', '1Y'], ['3y', '3Y'], ['5y', '5Y'], ['all', 'All']], S.range, function (k) { S.range = k; history(); });
    chips('av-mode', [['level', 'Level'], ['yoy', 'Change on a year']], S.mode, function (k) { S.mode = k; history(); });
    if (!S.hist) { $('av-chart-note').textContent = 'Loading the history…'; return; }
    var h = S.hist.s[S.series], r = m[S.series]; if (!h || !r) return;
    var s = unpack(h), yoy = S.mode === 'yoy'; if (yoy) s = yearBack(s, h.pct);
    s = cut(s, { '1y': 365, '3y': 1096, '5y': 1827, all: 0 }[S.range]);
    line($('av-chart'), s, { H: $('av-chart').clientHeight || 340, zero: yoy || /^(median|hash\.rib|t10)/.test(S.series), log: !yoy && h.pct, fifty: !yoy && /^(breadth|above)/.test(S.series), marks: S.series === 'hash.ribbon' && !yoy ? S.doc.hash_buys : null, label: function (v) { return fmt(v, h.u, yoy, h.pct); } });
    var cov = (S.doc.coverage || {}).basket_by_year || {};
    $('av-chart-note').textContent = r.name + (yoy ? (h.pct ? ', % change on a year' : ', change on a year') : '') + ' · ' + (s.d[0] || '') + ' to ' + (s.d[s.d.length - 1] || '') + ' · latest ' + fmt(r.v, r.unit) + ', change on a year ' + chg(r, 'y') + '.' +
      (/^(breadth|median)/.test(S.series) ? ' Coins counted in the one-year top 100: ' + Object.keys(cov).map(function (y) { return y + ' ' + cov[y]; }).join(', ') + '. Before ' + (S.doc.listed_from || '') + ' the ranking uses Coin Metrics market values.' : '') +
      (/^btc\.(d\d|c2)|^others|^altdom|^asm|^risk/.test(S.series) ? ' Before ' + (S.doc.listed_from || '') + ' the largest coins\' values are estimated from Coin Metrics supply scaled to CoinMarketCap\'s.' : '') + (S.series === 'hash.ribbon' ? ' Green marks: miners recovered while bitcoin\'s 10-day average stood above its 20-day average.' : '');
  }
  function markets() {
    var m = S.doc.summary || {}, h = '<table class="av-t"><thead><tr><th class="av-n">Reading</th><th>Now</th><th>30 days</th><th>90 days</th><th>1 year</th><th>Place in its past</th><th>Since</th></tr></thead><tbody>';
    GROUPS.slice(1).concat([GROUPS[0]]).forEach(function (g) {
      h += '<tr><th class="av-n mut">' + g[1] + '</th><td colspan="6"></td></tr>' + Object.keys(m).filter(function (k) { return m[k].g === g[0]; }).map(function (k) {
        var r = m[k];
        return '<tr data-s="' + k + '"><th class="av-n av-long">' + esc(r.name) + '</th><td><b>' + esc(fmt(r.v, r.unit)) + '</b>' + old(r) + '</td><td class="' + cls(r.d30) + '">' + chg(r, 'd30') + '</td><td class="' + cls(r.d90) + '">' + chg(r, 'd90') + '</td><td class="' + cls(r.y) + '">' + chg(r, 'y') + '</td><td class="c" style="background:' + heat(ok(r.rank) ? r.rank - 50 : null, 50) + '">' + (ok(r.rank) ? r.rank.toFixed(0) : '–') + '</td><td class="mut">' + String(r.from).slice(0, 7) + '</td></tr>';
      }).join('');
    });
    $('av-markets').innerHTML = h + '</tbody></table>';
    $('av-markets').onclick = function (e) { var t = near(e, 'tr[data-s]'); if (t) show(t.getAttribute('data-s'), true); };
  }

  /* ---------- exchanges and DEXs ---------- */
  function venues() {
    var d = S.ven; if (!d) return;
    var t = d.totals || {};
    $('av-ven-sub').textContent = 'spot ' + usd(t.spot) + ' and futures ' + usd(t.perp) + ' in 24 hours, ' + usd(t.oi) + ' of futures open, funding ' + pct(t.fund) + ' a year · ' + d.as_of;
    $('av-venues').innerHTML = '<table class="av-t"><thead><tr><th class="av-n">Exchange</th><th>Spot 24h</th><th>Futures 24h</th><th>Open interest</th><th>Markets</th></tr></thead><tbody>' + (d.venues || []).slice().sort(function (a, b) { return (b.spot + b.perp) - (a.spot + a.perp); }).map(function (v) { return '<tr><th class="av-n">' + esc(v.v) + '</th><td>' + usd(v.spot) + '</td><td>' + (v.perp ? usd(v.perp) : '–') + '</td><td>' + (v.oi ? usd(v.oi) : '–') + '</td><td>' + ((v.spot_markets || 0) + (v.perp_markets || 0)) + '</td></tr>'; }).join('') + '</tbody></table>';
    var c = (d.coins || []).filter(function (x) { return x.liq && (x.r <= 300); }), top = c.filter(function (x) { return lead(x) < 2; }).concat(c.filter(function (x) { return lead(x) === 2; }).sort(function (a, b) { return (b.liq[0] + b.liq[1]) - (a.liq[0] + a.liq[1]); })).slice(0, 30);
    $('av-liq').innerHTML = '<table class="av-t"><thead><tr><th class="av-n">Wiped out on ' + esc(d.liq_day || '') + '</th><th>Longs</th><th>Shorts</th><th>7 days</th><th>Long / short</th><th>Funding a year</th></tr></thead><tbody>' + top.map(function (x) { return '<tr data-c="' + esc(x.id) + '"' + (lead(x) < 2 ? ' class="bench"' : '') + '><th class="av-n">' + esc(x.s) + '</th><td class="dn">' + usd(x.liq[0]) + '</td><td class="up">' + usd(x.liq[1]) + '</td><td>' + (x.liq7 ? usd(x.liq7[0] + x.liq7[1]) : '–') + '</td><td>' + (ok(x.ls) ? x.ls.toFixed(2) : '–') + '</td><td class="' + cls(x.fund) + '">' + pct(x.fund) + '</td></tr>'; }).join('') + '</tbody></table>';
    $('av-liq').onclick = function (e) { var q = near(e, '[data-c]'); if (q) openCoin(q.getAttribute('data-c'), true); };
    $('av-ven-note').textContent = (d.notes || []).join(' ');
  }
  function liqChart(h) {
    var svg = $('av-liqchart'), r = (h && h.liq) || []; if (!r.length) return;
    var W = wide(svg), H = 230, m = Math.max.apply(null, r.map(function (x) { return Math.max(x[1], x[2]); })), w = (W - 70) / r.length, mid = H / 2, g = '';
    svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);
    r.forEach(function (x, i) { var a = x[1] / m * (mid - 16), b = x[2] / m * (mid - 16), X = (4 + i * w).toFixed(1), ww = Math.max(1, w - 1).toFixed(1); g += '<g><title>' + x[0] + ': longs ' + usd(x[1]) + ', shorts ' + usd(x[2]) + '</title><rect x="' + X + '" y="' + mid + '" width="' + ww + '" height="' + a.toFixed(1) + '" fill="#ff1744"/><rect x="' + X + '" y="' + (mid - b).toFixed(1) + '" width="' + ww + '" height="' + b.toFixed(1) + '" fill="#39ff14"/></g>'; if (x[0].slice(8) === '01') g += '<text x="' + X + '" y="' + (H - 4) + '">' + x[0].slice(0, 7) + '</text>'; });
    svg.innerHTML = g + '<line class="z" x1="0" x2="' + (W - 60) + '" y1="' + mid + '" y2="' + mid + '"/><text x="' + (W - 6) + '" y="20" text-anchor="end">shorts ' + usd(m) + '</text><text x="' + (W - 6) + '" y="' + (H - 18) + '" text-anchor="end">longs ' + usd(m) + '</text>';
  }
  function dex() {
    var d = S.dex; if (!d) return;
    var c = d.chains || [];
    $('av-dex-sub').textContent = usd(d.total30) + ' in 30 days over ' + c.length + ' blockchains · DefiLlama';
    $('av-dex').innerHTML = '<table class="av-t"><thead><tr><th class="av-n">Blockchain</th><th>Last day</th><th>7 days</th><th>30 days</th><th>30d change</th><th>On a year</th><th>Share</th></tr></thead><tbody>' + c.map(function (x) { return '<tr data-h="' + esc(x.chain) + '"><th class="av-n">' + esc(x.chain) + '</th><td>' + usd(x.d1) + '</td><td>' + usd(x.d7) + '</td><td>' + usd(x.d30) + '</td><td class="' + cls(x.p30 ? x.d30 / x.p30 - 1 : null) + '">' + (x.p30 ? pct((x.d30 / x.p30 - 1) * 100) : '–') + '</td><td class="' + cls(x.y30 ? x.d30 / x.y30 - 1 : null) + '">' + (x.y30 ? pct((x.d30 / x.y30 - 1) * 100) : '–') + '</td><td>' + (x.d30 / d.total30 * 100).toFixed(1) + '%</td></tr>'; }).join('') + '</tbody></table>';
    $('av-dex').onclick = function (e) { var t = near(e, 'tr[data-h]'); if (t) { S.chain = t.getAttribute('data-h'); dexChart(); } };
    dexChart();
  }
  function dexChart() {
    var c = (S.dex.chains || []).filter(function (x) { return x.w && x.w.length > 2; }), x = c.filter(function (y) { return y.chain === S.chain; })[0] || c[0]; if (!x) return;
    line($('av-dexchart'), { d: x.w.map(function (r) { return r[0]; }), v: x.w.map(function (r) { return r[1]; }) }, { H: $('av-dexchart').clientHeight || 340, zero: true, label: usd });
    $('av-dex-note').textContent = x.chain + ': DEX volume over 7 days, each week since ' + x.w[0][0] + '. Press a blockchain in the table to see its history (kept for the 40 largest).';
  }
  function method() {
    var d = S.doc, a = d.asm_parts || {};
    $('av-method').innerHTML = '<ul><li>Return against bitcoin = (1 + the coin\'s return) / (1 + bitcoin\'s return) - 1. Breadth is the percent of the largest altcoins, ranked by market value on that same day, that beat bitcoin over the window. The middle coin is the median of those returns.</li>' +
      '<li>Ranks and prices since ' + esc(d.listed_from) + ' come from CoinMarketCap\'s daily listings, the source altvsbtc.com names for its own breadth. Before that they come from Coin Metrics, which covers fewer coins the further back it goes; the count is shown under the chart.</li>' +
      '<li>Stablecoins and wrapped, staked or tokenized copies never count as altcoins.</li>' +
      '<li>Altcoin risk gauge = (others share / bitcoin share x 100 + ISM manufacturing + Brent / gold x 1,000 + ether in bitcoin x 1,000 + copper / gold x 10,000 + Brent / silver x 10) / 6.</li>' +
      '<li>Altcoin super metric: each part is ranked against its own past only, 75% on its level and 25% on its three-month change, then averaged. Parts now: ' + Object.keys(a).map(function (k) { return esc(k) + ' ' + (ok(a[k][3]) ? a[k][3].toFixed(0) : '–'); }).join(', ') + '.</li>' +
      '<li>Sources: ' + (d.credits || []).map(esc).join('; ') + '; exchanges\' own public market data; <a href="https://defillama.com/dexs/chains" target="_blank" rel="noopener">DefiLlama</a>.</li>' +
      '<li>Updated ' + esc(d.generated_at) + ', once a day.</li></ul>';
  }

  /* ---------- load ---------- */
  var W8 = {};
  function get(k, url) { if (S[k]) return Promise.resolve(S[k]); if (!W8[k]) W8[k] = fetch(url, { cache: 'no-cache' }).then(function (r) { if (!r.ok) throw new Error('HTTP ' + r.status); return r.json(); }).then(function (d) { S[k] = d; return d; }).catch(function () { W8[k] = null; return null; }); return W8[k]; }
  function boot() {
    var q = /c=([A-Za-z0-9]+)/.exec((typeof location !== 'undefined' && location.hash) || ''), v = /view=(bubbles|grid|bullseye|list)/.exec((typeof location !== 'undefined' && location.hash) || ''), s = /s=([a-z0-9.]+)/.exec((typeof location !== 'undefined' && location.hash) || '');
    if (v) S.view = v[1];
    return get('doc', '/data/alts-vs-btc.json').then(function (d) {
      if (!d) { $('av-status').textContent = 'Could not read the document. It is written once a day.'; return null; }
      var age = d.generated_at ? Math.round((Date.now() - Date.parse(d.generated_at)) / 36e5) : null;
      $('av-status').textContent = 'Updated ' + String(d.generated_at).slice(0, 16).replace('T', ' ') + ' UTC' + (age != null ? ' (' + age + ' h ago)' : '') + ' · ' + (d.coverage || {}).coins + ' coins · bitcoin and ether first';
      $('av-read').textContent = d.read || '';
      if (s && d.summary[s[1]]) { S.series = s[1]; S.group = d.summary[s[1]].g; }
      tiles(); breadth(); markets(); method(); history();
      return Promise.all([get('board', '/data/alts-vs-btc/board.json').then(function (b) { if (b) board(); else $('av-board').innerHTML = '<p class="av-note">Could not read the coins.</p>'; }),
        get('hist', '/data/alts-vs-btc/history.json').then(function () { history(); }),
        get('ven', '/data/crypto-venues.json').then(function (x) { if (!x) { $('av-ven-note').textContent = 'Exchange data not read.'; return; } (x.coins || []).forEach(function (c) { S.venBy[c.id] = c; }); venues(); method(); }),
        get('venh', '/data/crypto-venues/history.json').then(liqChart), get('dex', '/data/dex-by-chain.json').then(dex)]).then(function () {
          if (S.view === 'list') board();
          if (q && S.board) { var r = S.board.rows.filter(function (x) { return String(x.s).toUpperCase() === q[1].toUpperCase(); })[0]; if (r) return openCoin(r.id, true); }
          if (document.documentElement) document.documentElement.setAttribute('data-av-ready', '1');
          if (s && $('s-hist').scrollIntoView) $('s-hist').scrollIntoView();
          return null;
        });
    });
  }
  var f = $('av-find'); if (f) f.oninput = function () { S.find = f.value || ''; board(); };
  if (typeof window !== 'undefined' && window.addEventListener) { var lastW = window.innerWidth; window.addEventListener('resize', function () { if (window.innerWidth === lastW) return; lastW = window.innerWidth; clearTimeout(S.rz); S.rz = setTimeout(function () { board(); history(); if (S.venh) liqChart(S.venh); if (S.dex) dexChart(); }, 200); }); }
  window.JHAltsVsBtc = { state: function () { return S; }, show: show, openCoin: openCoin, setView: function (v) { S.view = v; board(); }, setWindow: function (w) { S.win = w; board(); }, setMode: function (m) { S.mode = m; history(); }, unpack: unpack, yearBack: yearBack, pack: pack, find: function (t) { S.find = t; board(); } };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
